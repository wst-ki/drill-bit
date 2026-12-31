// Real HTTP requests to local workerd and its R2 emulator. No external accounts or network.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { Miniflare, Response, convertV4MiniflareOptions } from 'miniflare';

const root = fileURLToPath(new URL('../../../', import.meta.url));
const run = promisify(execFile);
const clients = [
  ['stdlib', process.env.DRILL_PYTHON || 'python3', [join(root, 'scripts/drill.py'), 'pull', '--engine', 'stdlib']],
  ['curl', process.env.DRILL_PYTHON || 'python3', [join(root, 'scripts/drill.py'), 'pull', '--engine', 'curl']],
];
if (process.env.DRILL_RUST_BIN) clients.push(['rust', resolve(process.env.DRILL_RUST_BIN), ['pull']]);

test('workerd proxy and R2 transfers, shared R2 window and recovery', async t => {
  const tmp = await mkdtemp(join(tmpdir(), 'drill-worker-'));
  t.after(() => rm(tmp, { recursive: true, force: true }));
  const payload = Buffer.alloc(2 * 1024 * 1024);
  for (let i = 0; i < payload.length; i++) payload[i] = i % 251;
  const digest = createHash('sha256').update(payload).digest('hex');
  const items = ['a.bin', 'b.bin'].map(name => ({
    url: 'https://data.example.org/' + name, size: payload.length, sha256: digest,
  }));
  const path = join(tmp, 'manifest.json');
  await writeFile(path, JSON.stringify({ items }));
  let active = 0;
  let peak = 0;
  let slices = 0;
  let pinned = 0;
  let changeSecondPart = false;
  const options = await convertV4MiniflareOptions({
    cf: false,
    host: '127.0.0.1', port: 0, modules: true, scriptPath: resolve('worker.bundle.js'),
    compatibilityDate: '2026-12-18', compatibilityFlags: ['nodejs_compat'],
    r2Buckets: ['TRANSIT'],
    bindings: { TRANSIT_TOKEN: 'offline-runtime', ALLOWED_HOSTS: 'data.example.org' },
    outboundService: async request => {
      assert.equal(new URL(request.url).hostname, 'data.example.org');
      const [, first, last] = /^bytes=(\d+)-(\d+)$/.exec(request.headers.get('range'));
      const data = payload.subarray(Number(first), Number(last) + 1);
      if (data.length > 1) {
        slices++;
        if (request.headers.get('if-match') === '"v1"') pinned++;
        peak = Math.max(peak, ++active);
        await delay(35);
        active--;
      }
      // Simulate an origin ignoring If-Match and sending bytes from a newer file.
      const changed = changeSecondPart && Number(first) >= 1024 * 1024;
      return new Response(changed ? Buffer.alloc(data.length, 42) : data, { status: 206, headers: {
        'content-range': `bytes ${first}-${last}/${payload.length}`,
        'content-length': String(data.length), etag: changed ? '"v2"' : '"v1"',
      } });
    },
  });
  const worker = new Miniflare({ ...options, telemetry: { enabled: false }, enableDevRegistry: false });
  t.after(() => worker.dispose());
  const url = await worker.ready;
  const bucket = await worker.getR2Bucket('TRANSIT');
  const commandOptions = {
    cwd: tmp, timeout: 30000,
    env: { ...process.env, DRILL_CF_TOKEN: 'offline-runtime', DRILL_NO_DEFAULT_CONFIG: '1',
      NO_PROXY: '127.0.0.1', no_proxy: '127.0.0.1' },
  };
  for (const [name, bin, args] of clients) {
    for (const relay of ['cf-proxy', 'cf-r2']) {
      await t.test(name + ' / ' + relay, async () => {
        peak = slices = pinned = 0;
        const out = join(tmp, name + '-' + relay);
        const result = await run(bin, [
          ...args, '--relay', relay, '--worker-url', url.origin, '--allow-http', '--no-edge-race',
          '--list', path, '--out-dir', out, '--concurrency', '4', '--file-concurrency', '2',
          '--retries', '0', '--timeout', '10', '--max-inflight-gib', '0.0009765625',
          '--chunk-mib', relay === 'cf-proxy' ? '1' : 'auto',
        ], commandOptions);
        const summary = JSON.parse(result.stdout);
        assert.equal(summary.completed.length, 2);
        for (const file of summary.completed) {
          assert.equal(file.expected_sha256_verified, true);
          assert.equal(file.sha256, digest);
          assert.ok((await readFile(file.output)).equals(payload));
        }
        assert.equal(slices, 4);
        assert.equal(pinned, 4);
        if (relay === 'cf-r2') assert.equal(peak, 1);
        assert.equal((await bucket.list()).objects.length, 0);
      });
    }
  }
  for (const [index, [name, bin, args]] of clients.entries()) {
    const [next, nextBin, nextArgs] = clients[(index + 1) % clients.length];
    for (const relay of ['cf-proxy', 'cf-r2']) {
      await t.test(name + ' to ' + next + ' / ' + relay + ' rejects a changed part then resumes', async () => {
        const file = 'recover-' + name + '-' + relay + '.bin';
        const out = join(tmp, file);
        const common = ['--relay', relay, '--worker-url', url.origin, '--allow-http', '--no-edge-race',
          '--target', items[0].url, '--output', out, '--concurrency', '1', '--retries', '0',
          '--timeout', '10', '--chunk-mib', '1'];
        changeSecondPart = true;
        try {
          await assert.rejects(run(bin, [...args, ...common], commandOptions), { code: 1 });
        } finally {
          changeSecondPart = false;
        }
        await assert.rejects(readFile(out), { code: 'ENOENT' });
        const state = JSON.parse(await readFile(join(tmp, '.' + file + '.drill-parts', 'state.json')));
        assert.deepEqual(Object.keys(state.completed), ['0']);
        assert.deepEqual(state.identity.http_validator, { header: 'etag', value: '"v1"' });
        assert.equal((await bucket.list()).objects.length, 0);
        slices = pinned = 0;
        const res = await run(nextBin, [...nextArgs, ...common, '--expected-sha256', digest], commandOptions);
        const report = JSON.parse(res.stdout);
        assert.equal(report.resumed_bytes, 1024 * 1024);
        assert.equal(report.new_completed_bytes, 1024 * 1024);
        assert.equal(report.sha256, digest);
        assert.equal(slices, 1);
        assert.equal(pinned, 1);
        assert.equal((await bucket.list()).objects.length, 0);
      });
    }
  }
});
