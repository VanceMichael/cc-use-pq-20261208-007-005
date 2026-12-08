import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { once } from 'node:events';
import test from 'node:test';
import { CYCLE, DISTRICT, handover, manifest, tile, track, advisory } from '../src/fixtures';
import { encodeArchive } from '../src/wire/archive';
import { expansionBomb } from './helpers';

// 压测时长（毫秒）：高峰开始、高峰持续、高峰结束后同一周期。
const PHASE_START = 1500;
const PHASE_SUSTAINED = 3500;
const PHASE_AFTER = 1500;
const TOTAL_MS = PHASE_START + PHASE_SUSTAINED + PHASE_AFTER;
const UPLOAD_PACING_MS = 60;
const QUERY_PACING_MS = 8;
const P95_BUDGET_MS = 150;

interface Sample {
  phase: 'start' | 'sustained' | 'after';
  latency: number;
  path: string;
}

function phaseAt(elapsedMs: number): Sample['phase'] {
  if (elapsedMs < PHASE_START) return 'start';
  if (elapsedMs < PHASE_START + PHASE_SUSTAINED) return 'sustained';
  return 'after';
}

function percentile(values: number[], p: number): number {
  if (!values.length) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const index = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[index];
}

function uniqueArchive(issuer: 'station' | 'survey' | 'dispatch', serial: number): Buffer {
  const key = 100 + serial;
  if (issuer === 'station') {
    return encodeArchive(manifest('station'), [tile({}, key)]);
  }
  if (issuer === 'survey') {
    // 航迹引用预先入账的稳定网格 11，坐标始终在 4x3 网格范围内。
    return encodeArchive(manifest('survey'), [track({ tileKey: 11 }, key)]);
  }
  // 通告引用稳定网格 11 与稳定航迹 22，截止时间在当前周期之后。
  return encodeArchive(manifest('dispatch'), [advisory({ tileKey: 11, trackKey: 22, expires: CYCLE + 60 }, key)]);
}

async function postWithRetry(base: URL, bytes: Buffer): Promise<{ status: number; body: { state?: string } }> {
  let last: { status: number; body: { state?: string } } | undefined;
  for (let attempt = 0; attempt < 4; attempt += 1) {
    const response = await fetch(new URL('/archive', base), {
      method: 'POST',
      headers: { 'Content-Type': 'application/octet-stream' },
      body: new Uint8Array(bytes),
    });
    last = { status: response.status, body: await response.json() as { state?: string } };
    if (last.status !== 503) return last;
    await new Promise(resolve => setTimeout(resolve, 25));
  }
  return last ?? { status: 0, body: {} };
}

test('单核三路持续上传与并发查询：正常归档入账、超限单件退回、查询 p95 不超过 150ms', { timeout: 30000 }, async () => {
  // taskset 把服务进程钉在单个 CPU 上，模拟一核本地服务；测试客户端仍可使用其他核。
  const pinAvailable = spawnSync('taskset', ['-c', '0', 'true']).status === 0;
  if (!pinAvailable) {
    process.stdout.write('跳过单核压测：当前环境没有 taskset\n');
    return;
  }
  const directory = mkdtempSync(join(tmpdir(), 'ice-load-'));
  const port = 4400 + Math.floor(Math.random() * 400);
  const base = new URL('http://127.0.0.1:' + port);
  const command = ['-c', '0', process.execPath, join(process.cwd(), 'dist/src/http.js')];  const server = spawn('taskset', command, {
    env: { ...process.env, PORT: String(port), ICE_DESK_DIRECTORY: directory },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  let startup = '';
  server.stdout.on('data', chunk => { startup += chunk.toString(); });
  server.stderr.on('data', chunk => { startup += chunk.toString(); });
  try {
    // 等待端口监听与健康检查就绪。
    const deadline = Date.now() + 8000;
    for (;;) {
      try {
        const health = await fetch(new URL('/health', base));
        if (health.ok) break;
      } catch {
        // 服务尚未开始监听，继续轮询。
      }
      if (Date.now() > deadline) throw new Error('压测服务启动超时：' + startup);
      await new Promise(resolve => setTimeout(resolve, 50));
    }

    // 先入账一组稳定基线，后续航迹与通告都引用其中的网格 11 / 航迹 22。
    for (const fixture of handover()) {
      const seeded = await postWithRetry(base, fixture.bytes);
      assert.equal(seeded.status, 201);
      assert.equal(seeded.body.state, 'committed');
    }

    const sent: Buffer[] = [];
    // 三次投放使用不同帧数，保证是三个不同指纹的归档而不是同件重投。
    const bombs = [expansionBomb(65), expansionBomb(67), expansionBomb(69)];
    const samples: Sample[] = [];
    const failures: string[] = [];
    const started = Date.now();
    const elapsed = () => Date.now() - started;
    let serial = 0;

    async function uploader(issuer: 'station' | 'survey' | 'dispatch'): Promise<void> {
      while (elapsed() < TOTAL_MS) {
        const bytes = uniqueArchive(issuer, serial++);
        sent.push(bytes);
        const outcome = await postWithRetry(base, bytes);
        if (outcome.status !== 201 || outcome.body.state !== 'committed') {
          failures.push(issuer + ' 归档未正常入账：' + outcome.status + ' ' + JSON.stringify(outcome.body));
        }
        await new Promise(resolve => setTimeout(resolve, UPLOAD_PACING_MS));
      }
    }

    // 炸弹在高峰开始、持续和结束后三个时刻各投一件，覆盖同一周期的全部阶段。
    async function bomber(): Promise<void> {
      const marks = [0, PHASE_START, PHASE_START + PHASE_SUSTAINED];
      for (let index = 0; index < marks.length; index += 1) {
        const wait = marks[index] - elapsed();
        if (wait > 0) await new Promise(resolve => setTimeout(resolve, wait));
        const bytes = bombs[index % bombs.length];
        const outcome = await postWithRetry(base, bytes);
        if (outcome.status !== 422 || outcome.body.state !== 'blocked') {
          failures.push('超限归档未被整包退回：' + outcome.status + ' ' + JSON.stringify(outcome.body));
        }
      }
    }

    async function queryer(): Promise<void> {
      while (elapsed() < TOTAL_MS) {
        const phase = phaseAt(elapsed());
        const path = samples.length % 2 === 0
          ? '/districts/' + DISTRICT + '/brief?cycle=' + CYCLE
          : '/receipts?limit=25';
        const begin = performance.now();
        try {
          const response = await fetch(new URL(path, base));
          await response.arrayBuffer();
          if (response.status !== 200) failures.push('查询返回异常状态 ' + response.status);
          samples.push({ phase, latency: performance.now() - begin, path });
        } catch (error) {
          failures.push('查询失败：' + (error instanceof Error ? error.message : String(error)));
        }
        await new Promise(resolve => setTimeout(resolve, QUERY_PACING_MS));
      }
    }

    await Promise.all([
      uploader('station'),
      uploader('survey'),
      uploader('dispatch'),
      bomber(),
      queryer(),
    ]);

    // 1. 正常归档在整个高峰期间都能按来源得到正确回执。
    assert.deepEqual(failures, []);
    assert.ok(sent.length > 100, '压测应产生足够数量的正常归档，实际 ' + sent.length);

    // 2. 查询第九十五百分位响应时间，分阶段与总体均不超过 150ms。
    for (const phase of ['start', 'sustained', 'after'] as const) {
      const values = samples.filter(s => s.phase === phase).map(s => s.latency);
      const p95 = percentile(values, 95);
      assert.ok(values.length >= 20, phase + ' 阶段查询样本不足：' + values.length);
      assert.ok(p95 <= P95_BUDGET_MS, phase + ' 阶段查询 p95=' + p95.toFixed(1) + 'ms 超过预算');
    }
    const overall = percentile(samples.map(s => s.latency), 95);
    assert.ok(overall <= P95_BUDGET_MS, '总体查询 p95=' + overall.toFixed(1) + 'ms 超过预算');

    // 3. 待办结束后没有重复写入：台账序号先记录，再把全部正常归档与炸弹重投一遍。
    const ledgerPath = join(directory, 'ice-desk.json');
    const before = JSON.parse(readFileSync(ledgerPath, 'utf8')) as {
      sequence: number;
      receipts: Array<{ digest: string; state: string }>;
    };
    const uniqueDigests = new Set(before.receipts.map(r => r.digest));
    assert.equal(uniqueDigests.size, before.receipts.length, '台账中出现重复回执指纹');
    assert.ok(before.receipts.length < 512, '压测规模应低于回执存储上限');

    for (const bytes of sent) {
      const again = await postWithRetry(base, bytes);
      assert.equal(again.status, 200);
      assert.equal(again.body.state, 'duplicate');
    }
    for (const bytes of bombs) {
      const again = await postWithRetry(base, bytes);
      assert.equal(again.status, 200);
      assert.equal(again.body.state, 'duplicate');
    }
    const after = JSON.parse(readFileSync(ledgerPath, 'utf8')) as {
      sequence: number;
      receipts: Array<{ digest: string; state: string }>;
    };
    assert.equal(after.sequence, before.sequence, '重投后台账序号变化，存在重复写入');
    assert.equal(after.receipts.length, before.receipts.length, '重投后回执数量变化，存在重复写入');

    // 4. 三个来源都有 committed 回执，被退回的炸弹各有一条 blocked 回执且不影响其他来源。
    // 按指纹逐个回查，避免回执分页把早期的 blocked 记录挤出首页。
    for (const bytes of bombs) {
      const digest = createHash('sha256').update(bytes).digest('hex');
      const listing = await (await fetch(new URL('/receipts?digest=' + digest, base))).json() as {
        items: Array<{ digest: string; state: string; district: string }>;
        total: number;
      };
      assert.equal(listing.total, 1);
      assert.equal(listing.items[0].state, 'blocked');
      assert.equal(listing.items[0].district, DISTRICT);
      assert.ok(listing.items[0].digest === digest);
    }
    const committedListing = await (await fetch(new URL('/receipts?state=committed&limit=100', base))).json() as {
      total: number;
    };
    assert.ok(committedListing.total >= sent.length, '三路正常归档都应留下 committed 回执');

    // 5. 高峰结束后简报仍可查询，且包含三路来源合并后的记录。
    const brief = await (await fetch(new URL('/districts/' + DISTRICT + '/brief?cycle=' + CYCLE, base))).json() as {
      counts: Record<string, number>;
    };
    assert.ok(brief.counts.tile >= 1);
    assert.ok(brief.counts.track >= 1);
    assert.ok(brief.counts.advisory >= 1);

    const report = {
      正常归档: sent.length,
      查询样本: samples.length,
      总体p95毫秒: Number(overall.toFixed(2)),
      开始阶段p95: Number(percentile(samples.filter(s => s.phase === 'start').map(s => s.latency), 95).toFixed(2)),
      持续阶段p95: Number(percentile(samples.filter(s => s.phase === 'sustained').map(s => s.latency), 95).toFixed(2)),
      结束后p95: Number(percentile(samples.filter(s => s.phase === 'after').map(s => s.latency), 95).toFixed(2)),
      退回炸弹: bombs.length,
      台账序号: after.sequence,
    };
    process.stdout.write('\n压测结果：' + JSON.stringify(report) + '\n');
  } finally {
    server.kill('SIGTERM');
    await once(server, 'exit').catch(() => undefined);
    rmSync(directory, { recursive: true, force: true });
  }
});
