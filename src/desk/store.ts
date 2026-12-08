import { join } from 'node:path';
import { Worker } from 'node:worker_threads';
import { InputError, WireError } from '../model';
import { Journal, Ledger } from './journal';
import { ReceiveResult } from './import';
import { Scan } from '../wire/archive';
import type { SerializedError } from './worker';

interface PendingCall {
  resolve: (value: unknown) => void;
  reject: (error: Error) => void;
}

interface WorkerReply {
  id: number;
  ok: boolean;
  result?: ReceiveResult;
  scan?: Scan;
  snapshot?: ArrayBuffer;
  error?: SerializedError;
}

function reviveError(error: SerializedError): Error {
  if (error.name === 'WireError') return new WireError(error.code ?? 'wire', error.message);
  if (error.name === 'InputError') return new InputError(error.message);
  return new Error(error.message);
}

/**
 * 主线程侧的交接台门面：
 * - 解码（含 inflate）和台账磁盘事务全部在单个 worker 线程内完成，
 *   主事件循环不再被同步 zlib / fs 阻塞，查询延迟保持稳定；
 * - 已提交台账以内存快照形式保留在主线程，brief / receipts 查询只读快照；
 * - 单 worker 串行化所有写入，配合文件锁保证同一归档不会被重复写入。
 */
export class DeskStore {
  private worker?: Worker;
  private readonly pending = new Map<number, PendingCall>();
  private nextId = 1;
  private snapshot: Ledger;
  private terminated = false;
  private ready?: Promise<void>;

  constructor(private readonly directory: string) {
    // 初始快照直接读盘；进程首次启动时通常是空白台账，成本固定且只发生一次。
    this.snapshot = new Journal(directory).view();
  }

  view(): Ledger {
    return this.snapshot;
  }

  private attachWorker(): Worker {
    const worker = new Worker(join(__dirname, 'worker.js'));
    worker.on('message', (reply: WorkerReply) => {
      const call = this.pending.get(reply.id);
      if (!call) return;
      this.pending.delete(reply.id);
      if (!reply.ok) {
        call.reject(reviveError(reply.error ?? { name: 'Error', message: '工作线程无错误详情' }));
        return;
      }
      if (reply.snapshot) {
        // worker 转移的是独立 ArrayBuffer；解析后即成为后续查询使用的已提交快照。
        this.snapshot = JSON.parse(Buffer.from(reply.snapshot).toString('utf8')) as Ledger;
      }
      call.resolve(reply.result ?? reply.scan);
    });
    worker.on('error', error => this.failAll(error));
    worker.on('exit', code => {
      if (this.worker === worker) this.worker = undefined;
      if (code !== 0) this.failAll(new Error('桌面事务工作线程异常退出 (code ' + code + ')'));
    });
    this.worker = worker;
    return worker;
  }

  private failAll(error: Error): void {
    const calls = [...this.pending.values()];
    this.pending.clear();
    for (const call of calls) call.reject(error);
  }

  start(): Promise<void> {
    if (this.ready) return this.ready;
    const worker = this.attachWorker();
    const id = this.nextId++;
    this.ready = new Promise<void>((resolve, reject) => {
      this.pending.set(id, { resolve: () => resolve(), reject });
      worker.postMessage({ id, kind: 'init', directory: this.directory });
    });
    // 启动失败后允许后续重试，而不是停留在永久失败的就绪态。
    this.ready.catch(() => {
      this.ready = undefined;
    });
    return this.ready;
  }

  private async call(message: Record<string, unknown>, transfer: ArrayBuffer[] = []): Promise<unknown> {
    if (this.terminated) throw new Error('交接台已关闭');
    // 所有请求都等初始化完成，避免首个归档承担 worker 启动竞态或投递到已终止线程。
    await this.start();
    const worker = this.worker;
    if (!worker) throw new Error('桌面事务工作线程尚未就绪');
    const id = this.nextId++;
    const delivery = new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      worker.postMessage({ id, ...message }, transfer);
    });
    return delivery;
  }

  private toTransferable(bytes: Buffer): ArrayBuffer {
    // 只复制一次到独立 ArrayBuffer，避免把 Node Buffer 池的底层内存整体转移给 worker。
    const buffer = new ArrayBuffer(bytes.byteLength);
    Buffer.from(buffer).set(bytes);
    return buffer;
  }

  inspect(bytes: Buffer): Promise<Scan> {
    return this.call({ kind: 'scan', bytes: this.toTransferable(bytes) }) as Promise<Scan>;
  }

  receive(bytes: Buffer): Promise<ReceiveResult> {
    const payload = this.toTransferable(bytes);
    return this.call({ kind: 'receive', bytes: payload }, [payload]) as Promise<ReceiveResult>;
  }

  close(): void {
    this.terminated = true;
    this.failAll(new Error('交接台已关闭'));
    const worker = this.worker;
    this.worker = undefined;
    void worker?.terminate();
  }
}