import assert from 'node:assert/strict';
import { timingSafeEqual } from 'node:crypto';
import test from 'node:test';
import worker from '../worker.bundle.js';

// Workers exposes this on SubtleCrypto. Node exposes the same operation on node:crypto.
if (!crypto.subtle.timingSafeEqual) crypto.subtle.timingSafeEqual = timingSafeEqual;

const source = 'https://data.example.org/scene.tif';
const etag = '"scene-v1"';
const payload = new Uint8Array(1024 * 1024 + 19).fill(41);

function fixture(t, options = {}) {
  const requests = [];
  const stored = new Map();
  const deletes = [];
  const bucket = {
    async put(key, body) {
      assert.ok(body instanceof ReadableStream);
      const bytes = new Uint8Array(await new Response(body).arrayBuffer());
      stored.set(key, bytes);
      return { size: bytes.length };
    },
    async get(key) {
      const bytes = stored.get(key);
      return bytes && { size: bytes.length, body: new Response(bytes).body };
    },
    async list({ prefix, cursor, limit }) {
      const keys = [...stored.keys()].filter(k => k.startsWith(prefix) && (!cursor || k > cursor)).sort();
      const objects = keys.slice(0, limit).map(key => ({ key }));
      return { objects, truncated: keys.length > limit, cursor: objects.at(-1)?.key };
    },
    async delete(keys) {
      const batch = Array.isArray(keys) ? keys : [keys];
      deletes.push(batch.length);
      for (const key of batch) stored.delete(key);
    },
  };
  const env = { TRANSIT: bucket, TRANSIT_TOKEN: 'offline-fixture', ALLOWED_HOSTS: 'data.example.org,cdn.example.org' };
  t.mock.method(globalThis, 'fetch', async (url, { headers, redirect }) => {
    assert.equal(redirect, 'manual');
    const range = headers.get('range');
    requests.push(headers);
    if (options.redirect && url === source) {
      return new Response(null, { status: 302, headers: { location: options.redirect } });
    }
    assert.equal(url, options.redirect || source);
    const [, first, last] = /^bytes=(\d+)-(\d+)$/.exec(range);
    const isProbe = range === 'bytes=0-0';
    const bytes = payload.subarray(Number(first), Number(last) + 1);
    const responseHeaders = {
      'content-range': `bytes ${first}-${last}/${payload.length}`,
      'content-length': String(bytes.length),
      etag,
    };
    if (options.modified) {
      responseHeaders.etag = 'W/"weak"';
      responseHeaders['last-modified'] = options.modified;
    }
    if (isProbe && options.badProbe) responseHeaders['content-range'] = 'bytes 1-1/20';
    if (isProbe && options.probeBytes !== undefined) {
      delete responseHeaders['content-length'];
      return new Response(new Uint8Array(options.probeBytes), { status: 206, headers: responseHeaders });
    }
    if (!isProbe) Object.assign(responseHeaders, options.partHeaders);
    return new Response(!isProbe && options.truncate ? bytes.subarray(1) : bytes, {
      status: 206, headers: responseHeaders,
    });
  });
  const call = (path, method = 'GET', body, extraHeaders) => worker.fetch(new Request(
    'https://relay.example.org' + path,
    { method, headers: { authorization: 'Bearer offline-fixture', 'content-type': 'application/json',
      ...extraHeaders }, body: body && JSON.stringify(body) },
  ), env);
  const plan = async () => {
    const res = await call('/transfer', 'POST', { url: source, chunk_size_mb: 1 });
    assert.equal(res.status, 200);
    return res.json();
  };
  return { requests, stored, deletes, call, plan };
}

test('R2 plans are isolated and a short final range is streamed only once', async t => {
  const { requests, stored, call, plan } = fixture(t);
  const a = await plan();
  const b = await plan();
  assert.notEqual(a.job_id, b.job_id);
  assert.deepEqual(a.http_validator, { header: 'etag', value: etag });
  assert.equal(a.parts, 2);
  const path = '/transfer/' + a.job_id + '/part/1';
  const stage = await call(path, 'POST', {});
  assert.equal(stage.status, 200);
  assert.equal((await stage.json()).size, 19);
  assert.equal(requests.length, 3);
  assert.equal(requests.at(-1).get('if-match'), etag);
  assert.equal(requests.at(-1).get('range'), 'bytes=1048576-1048594');
  await call('/transfer/' + b.job_id, 'DELETE');
  const result = await call(path);
  assert.deepEqual(new Uint8Array(await result.arrayBuffer()), payload.subarray(1024 * 1024));
  assert.equal((await call(path, 'DELETE')).status, 200);
  assert.equal(stored.size, 0);
});

for (const [label, opts, status] of [
  ['different object', { partHeaders: { etag: '"other"' } }, 412],
  ['shifted range', { partHeaders: { 'content-range': 'bytes 0-18/1048595' } }, 502],
  ['wrong length', { partHeaders: { 'content-length': '18' } }, 502],
  ['truncated stream', { truncate: true }, 502],
]) {
  test('R2 refuses ' + label + ' and leaves no object behind', async t => {
    const { call, plan, stored } = fixture(t, opts);
    const { job_id } = await plan();
    const res = await call('/transfer/' + job_id + '/part/1', 'POST', {});
    assert.equal(res.status, status);
    assert.equal(stored.size, 0);
  });
}

test('an unrelated probe range cannot establish file size', async t => {
  const { call } = fixture(t, { badProbe: true });
  assert.notEqual((await call('/transfer', 'POST', { url: source })).status, 200);
});

for (const probeBytes of [0, 2]) {
  test(`probe rejects ${probeBytes} bytes without Content-Length`, async t => {
    const { call } = fixture(t, { probeBytes });
    assert.equal((await call('/transfer', 'POST', { url: source })).status, 502);
  });
}

test('only bounded JSON objects are accepted for transfer plans', async t => {
  const { call, requests } = fixture(t);
  assert.equal((await call('/transfer', 'POST', [])).status, 400);
  assert.equal((await call('/transfer', 'POST', { url: source, padding: 'x'.repeat(65536) })).status, 413);
  assert.equal(requests.length, 0);
});

test('a configured CDN receives byte conditions without origin-specific headers', async t => {
  const { call, requests } = fixture(t, { redirect: 'https://cdn.example.org/scene.tif' });
  const res = await call('/proxy?url=' + encodeURIComponent(source), 'GET', undefined, {
    range: 'bytes=12-20', 'x-drill-upstream-headers': JSON.stringify({ 'If-Match': etag, 'X-Source-Only': 'fixture' }),
  });
  assert.equal(res.status, 206);
  assert.equal(requests.length, 2);
  assert.equal(requests[0].get('x-source-only'), 'fixture');
  assert.equal(requests[1].get('x-source-only'), null);
  assert.equal(requests[1].get('range'), 'bytes=12-20');
  assert.equal(requests[1].get('if-match'), etag);
});

test('weak ETag falls back to Last-Modified and old jobs are re-probed', async t => {
  const modified = 'Wed, 21 Oct 2015 07:28:00 GMT';
  const { call, plan, requests } = fixture(t, { modified });
  const info = await plan();
  assert.deepEqual(info.http_validator, { header: 'last-modified', value: modified });
  const legacy = Buffer.from(JSON.stringify({ u: source, c: 1048576 })).toString('base64url');
  assert.equal((await call('/transfer/' + legacy + '/part/1', 'POST', {})).status, 200);
  assert.equal(requests.at(-1).get('if-unmodified-since'), modified);
  assert.equal(requests.at(-1).get('if-match'), null);
});

test('cleanup bounds each page and only deletes the current job', async t => {
  const { call, plan, stored, deletes } = fixture(t);
  const { job_id } = await plan();
  const path = '/transfer/' + job_id;
  const { key } = await (await call(path + '/part/1', 'POST', {})).json();
  const prefix = key.slice(0, key.lastIndexOf('/') + 1);
  for (let i = 0; i < 2011; i++) stored.set(prefix + String(i).padStart(6, '0'), null);
  stored.set('another-job/000000', null);
  assert.equal((await (await call(path, 'DELETE')).json()).deleted, 2011);
  assert.deepEqual(deletes, [1000, 1000, 11]);
  assert.deepEqual([...stored.keys()], ['another-job/000000']);
});

test('zero-storage proxy preserves the upstream validator and byte range', async t => {
  const { call, requests, stored } = fixture(t);
  const res = await call('/proxy?url=' + encodeURIComponent(source), 'GET', undefined, {
    range: 'bytes=12-20', 'x-drill-upstream-headers': JSON.stringify({ 'If-Match': etag }),
  });
  assert.equal(res.status, 206);
  assert.equal(res.headers.get('etag'), etag);
  assert.equal(requests[0].get('if-match'), etag);
  assert.equal(res.headers.get('content-range'), 'bytes 12-20/1048595');
  assert.equal((await res.arrayBuffer()).byteLength, 9);
  assert.equal(stored.size, 0);
});
