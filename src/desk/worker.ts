import { parentPort } from 'node:worker_threads';
import { InputError, WireError } from '../model';
import { Journal } from './journal';
import { receiveScanned } from './import';
import { scanArchive } from '../wire/archive';

interface WorkerRequest {
  id: number;
  kind: 'init' | 'scan' | 'receive';
  directory?: string;
  bytes?: ArrayBuffer;
}

interface SerializedError {
  name: string;
  message: string;
  code?: string;
}

function serializeError(error: unknown): SerializedError {
  if (error instanceof WireError) return { name: 'WireError', message: error.message, code: error.code };
  if (error instanceof InputError) return { name: 'InputError', message: error.message };
  if (error instanceof Error) return { name: error.name, message: error.message };
  return { name: 'Error', message: String(error) };
}

if (!parentPort) {
  throw new Error('桌面事务工作线程只能由主线程创建');
}

let journal: Journal | undefined;

parentPort.on('message', (request: WorkerRequest) => {
  if (request.kind === 'init') {
    journal = new Journal(request.directory ?? '');
    parentPort?.postMessage({ id: request.id, ok: true });
    return;
  }
  try {
    if (!journal) throw new Error('工作线程尚未初始化台账目录');
    // 结构化克隆送达的 ArrayBuffer 是独立内存，转换为 Buffer 不会与主线程共享。
    const bytes = Buffer.from(request.bytes ?? new ArrayBuffer(0));
    if (request.kind === 'scan') {
      parentPort?.postMessage({ id: request.id, ok: true, scan: scanArchive(bytes) });
      return;
    }
    const outcome = receiveScanned(journal, bytes, new Date());
    if (!outcome.changed || !outcome.ledger) {
      parentPort?.postMessage({ id: request.id, ok: true, result: outcome.result });
      return;
    }
    // 序列化台账并转移底层 ArrayBuffer，主线程零拷贝得到最新已提交快照。
    // 直接分配 ArrayBuffer：Buffer.alloc/allocUnsafe 在小体积时可能落在共享池上，
    // 池化 ArrayBuffer 不能作为 transfer 对象，会抛出 unsupported type。
    const serialized = JSON.stringify(outcome.ledger) + '\n';
    const owned = new ArrayBuffer(Buffer.byteLength(serialized, 'utf8'));
    Buffer.from(owned).write(serialized, 'utf8');
    parentPort?.postMessage(
      { id: request.id, ok: true, result: outcome.result, snapshot: owned },
      [owned],
    );
  } catch (error) {
    parentPort?.postMessage({ id: request.id, ok: false, error: serializeError(error) });
  }
});

export type { SerializedError };
