// Auto-generated from relays/cf-worker/src/index.ts by `npm run build:bundle`.
// Zero-Node.js deployment: paste this file directly into Cloudflare Dashboard
// (Workers & Pages -> Create Worker -> Edit code, ES Module format).
/**
 * drill-bit Cloudflare Worker Relay (`cf-r2` + `cf-proxy`)
 *
 * Run `npx wrangler types` after editing wrangler.jsonc bindings to keep Env in sync.
 *
 * Endpoints (all except /health require `Authorization: Bearer <TRANSIT_TOKEN>`):
 *   GET    /health                    -> liveness check
 *   GET    /probe?bytes=1048576       -> authenticated 1 MiB micro-speed test stream (no R2)
 *   GET    /proxy?url=...             -> Range-transparent streaming proxy (no R2)
 *   POST   /transfer                  -> probe upstream & build stateless chunk plan
 *   GET    /transfer/:id              -> idempotent plan re-probe
 *   POST   /transfer/:id/part/:n      -> Range GET upstream -> stream into R2
 *   GET    /transfer/:id/part/:n      -> stream part from R2
 *   DELETE /transfer/:id/part/:n      -> delete single part after consumption
 *   DELETE /transfer/:id              -> cleanup all parts for job_id
 */
const MB = 1024 * 1024;
const DEFAULT_CHUNK_MB = 128;
const MAX_CHUNK_MB = 2048;
const DEFAULT_PROBE_BYTES = 1048576;
const MIN_PROBE_BYTES = 64 * 1024;
const MAX_PROBE_BYTES = 4 * 1024 * 1024;
const PROBE_STREAM_CHUNK = 64 * 1024;
function json(data, status = 200) {
    return new Response(JSON.stringify(data, null, 2), {
        status,
        headers: { 'content-type': 'application/json; charset=utf-8' },
    });
}
function logEvent(event, detail) {
    console.log(JSON.stringify({ ts: new Date().toISOString(), event, ...detail }));
}
function b64urlEncode(s) {
    const bytes = new TextEncoder().encode(s);
    let bin = '';
    for (const b of bytes)
        bin += String.fromCharCode(b);
    return btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}
function b64urlDecode(s) {
    let t = s.replace(/-/g, '+').replace(/_/g, '/');
    while (t.length % 4)
        t += '=';
    const bin = atob(t);
    const bytes = Uint8Array.from(bin, (ch) => ch.charCodeAt(0));
    return new TextDecoder().decode(bytes);
}
async function constantTimeBearerMatch(authHeader, expectedToken) {
    if (!expectedToken)
        return false;
    if (!authHeader || !authHeader.startsWith('Bearer '))
        return false;
    const candidate = authHeader.slice('Bearer '.length);
    const enc = new TextEncoder();
    const [h1, h2] = await Promise.all([
        crypto.subtle.digest('SHA-256', enc.encode(candidate)),
        crypto.subtle.digest('SHA-256', enc.encode(expectedToken)),
    ]);
    return crypto.subtle.timingSafeEqual(h1, h2);
}
function isBlockedHostnameOrIp(hostname) {
    const host = hostname.toLowerCase().replace(/^\[|\]$/g, '');
    if (!host || host === 'localhost' || host.endsWith('.localhost') || host.endsWith('.local') || host.endsWith('.internal')) {
        return true;
    }
    const ipv4 = host.match(/^(\d+)\.(\d+)\.(\d+)\.(\d+)$/);
    if (ipv4) {
        const [a, b] = [Number(ipv4[1]), Number(ipv4[2])];
        if (a === 0 || a === 10 || a === 127)
            return true;
        if (a === 169 && b === 254)
            return true;
        if (a === 172 && b >= 16 && b <= 31)
            return true;
        if (a === 192 && b === 168)
            return true;
        if (a === 100 && b >= 64 && b <= 127)
            return true;
    }
    if (host === '::1' || host === '::' || host.startsWith('fe80:') || host.startsWith('fc') || host.startsWith('fd')) {
        return true;
    }
    return false;
}
function hostMatchesRule(hostname, rule) {
    const h = hostname.toLowerCase();
    const r = rule.trim().toLowerCase();
    if (!r)
        return false;
    if (r === '*')
        return true;
    if (r.startsWith('*.')) {
        const suffix = r.slice(1); // ".example.com"
        return h.endsWith(suffix) && h.length > suffix.length;
    }
    return h === r;
}
function validateUpstreamUrl(rawUrl, env) {
    let parsed;
    try {
        parsed = new URL(rawUrl);
    }
    catch {
        throw new Error('invalid upstream url');
    }
    const allowHttp = env.ALLOW_INSECURE_UPSTREAM === 'true';
    if (parsed.protocol !== 'https:' && !(allowHttp && parsed.protocol === 'http:')) {
        throw new Error('upstream protocol not allowed');
    }
    if (parsed.username || parsed.password) {
        throw new Error('embedded URL credentials are forbidden');
    }
    if (isBlockedHostnameOrIp(parsed.hostname)) {
        throw new Error('blocked private or local upstream host');
    }
    const rules = (env.ALLOWED_HOSTS ?? '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
    if (rules.length === 0 || !rules.some((rule) => hostMatchesRule(parsed.hostname, rule))) {
        throw new Error('upstream host is not in ALLOWED_HOSTS');
    }
    return parsed;
}
function sanitizeUpstreamHeaders(raw) {
    const out = new Headers();
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
        return out;
    }
    const forbidden = new Set(['host', 'content-length', 'transfer-encoding', 'connection', 'range']);
    for (const [k, v] of Object.entries(raw)) {
        if (typeof v !== 'string')
            continue;
        const key = k.trim();
        if (!key || forbidden.has(key.toLowerCase()) || /[\r\n]/.test(v))
            continue;
        out.set(key, v);
    }
    return out;
}
async function chunkKeyPrefix(id) {
    const buf = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(id));
    const hex = [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, '0')).join('');
    return `jobs/${hex.slice(0, 32)}`;
}
async function probeUpstream(url, extraHeaders) {
    const headers = new Headers(extraHeaders);
    headers.set('Range', 'bytes=0-0');
    const res = await fetch(url.toString(), { headers, redirect: 'follow' });
    const cr = res.headers.get('content-range') ?? '';
    const cl = res.headers.get('content-length') ?? '';
    await res.body?.cancel();
    if (!res.ok && res.status !== 206) {
        throw new Error(`upstream probe failed: HTTP ${res.status}`);
    }
    if (res.status === 206 && cr.includes('/')) {
        const total = parseInt(cr.split('/').pop() ?? '', 10);
        if (Number.isFinite(total) && total > 0) {
            return { size: total, ranged: true };
        }
    }
    const fallbackSize = parseInt(cl, 10);
    if (Number.isFinite(fallbackSize) && fallbackSize > 0) {
        return { size: fallbackSize, ranged: false };
    }
    throw new Error('upstream did not report total size via Content-Range or Content-Length');
}
function buildPlan(id, job, size, ranged) {
    return {
        job_id: id,
        url: job.u,
        size,
        ranged,
        chunk_size: job.c,
        parts: Math.ceil(size / job.c),
    };
}
export default {
    async fetch(req, env) {
        const reqUrl = new URL(req.url);
        const path = reqUrl.pathname;
        if (path === '/health') {
            return json({
                ok: true,
                service: 'drill-bit-cf-worker',
                r2_enabled: Boolean(env.TRANSIT),
                probe_endpoint: '/probe',
            });
        }
        if (!(await constantTimeBearerMatch(req.headers.get('authorization'), env.TRANSIT_TOKEN))) {
            return json({ error: 'unauthorized' }, 401);
        }
        try {
            // 0) Authenticated micro-speed probe stream (zero upstream fetch, zero R2)
            if (path === '/probe' && req.method === 'GET') {
                const rawBytes = reqUrl.searchParams.get('bytes');
                const parsed = rawBytes !== null ? Number(rawBytes) : NaN;
                const requested = Number.isFinite(parsed) && parsed > 0 ? Math.trunc(parsed) : DEFAULT_PROBE_BYTES;
                const totalBytes = Math.min(Math.max(requested, MIN_PROBE_BYTES), MAX_PROBE_BYTES);
                const block = new Uint8Array(PROBE_STREAM_CHUNK);
                block.fill(0x44);
                let remaining = totalBytes;
                const stream = new ReadableStream({
                    pull(controller) {
                        if (remaining <= 0) {
                            controller.close();
                            return;
                        }
                        const nextSize = Math.min(remaining, PROBE_STREAM_CHUNK);
                        controller.enqueue(nextSize === PROBE_STREAM_CHUNK ? block : block.subarray(0, nextSize));
                        remaining -= nextSize;
                    },
                });
                return new Response(stream, {
                    status: 200,
                    headers: {
                        'content-type': 'application/octet-stream',
                        'content-length': String(totalBytes),
                        'cache-control': 'no-store',
                        'x-drill-probe-bytes': String(totalBytes),
                    },
                });
            }
            // 1) Direct streaming proxy (cf-proxy): Source -> Worker -> Client (no R2)
            if (path === '/proxy' && req.method === 'GET') {
                const targetRaw = reqUrl.searchParams.get('url');
                if (!targetRaw)
                    return json({ error: 'missing ?url' }, 400);
                const target = validateUpstreamUrl(targetRaw, env);
                let extraObj = null;
                const encodedHdrs = req.headers.get('x-drill-upstream-headers');
                if (encodedHdrs) {
                    try {
                        extraObj = JSON.parse(encodedHdrs);
                    }
                    catch {
                        return json({ error: 'invalid x-drill-upstream-headers' }, 400);
                    }
                }
                const headers = sanitizeUpstreamHeaders(extraObj);
                const range = req.headers.get('range');
                if (range)
                    headers.set('range', range);
                const upstream = await fetch(target.toString(), { headers, redirect: 'follow' });
                const out = new Headers();
                for (const k of ['content-type', 'content-length', 'content-range', 'accept-ranges', 'etag', 'last-modified']) {
                    const v = upstream.headers.get(k);
                    if (v)
                        out.set(k, v);
                }
                return new Response(upstream.body, { status: upstream.status, headers: out });
            }
            // 2) Create stateless transfer plan (requires R2 binding TRANSIT)
            if (path === '/transfer' && req.method === 'POST') {
                if (!env.TRANSIT) {
                    return json({
                        error: 'R2 bucket binding TRANSIT is not configured; use /proxy (cf-proxy) or bind an R2 bucket in wrangler.jsonc',
                    }, 501);
                }
                const body = (await req.json());
                if (!body.url)
                    return json({ error: 'missing url' }, 400);
                const target = validateUpstreamUrl(body.url, env);
                const mb = Math.min(Math.max(Math.trunc(body.chunk_size_mb ?? DEFAULT_CHUNK_MB), 1), MAX_CHUNK_MB);
                const job = { u: target.toString(), c: mb * MB };
                const extraHeaders = sanitizeUpstreamHeaders(body.upstream_headers);
                const { size, ranged } = await probeUpstream(target, extraHeaders);
                const id = b64urlEncode(JSON.stringify(job));
                logEvent('transfer_plan', { job_id: id.slice(0, 16), size, ranged, chunk_mb: mb });
                return json(buildPlan(id, job, size, ranged));
            }
            // 3) Job-level & part-level R2 transit operations
            const match = path.match(/^\/transfer\/([A-Za-z0-9_-]+)(?:\/part\/(\d+))?$/);
            if (match) {
                if (!env.TRANSIT) {
                    return json({
                        error: 'R2 bucket binding TRANSIT is not configured; use /proxy (cf-proxy) or bind an R2 bucket in wrangler.jsonc',
                    }, 501);
                }
                const id = match[1];
                let job;
                try {
                    job = JSON.parse(b64urlDecode(id));
                }
                catch {
                    return json({ error: 'bad job id' }, 400);
                }
                const target = validateUpstreamUrl(job.u, env);
                const part = match[2] !== undefined ? parseInt(match[2], 10) : null;
                if (part === null) {
                    if (req.method === 'GET') {
                        const { size, ranged } = await probeUpstream(target, new Headers());
                        return json(buildPlan(id, job, size, ranged));
                    }
                    if (req.method === 'DELETE') {
                        const prefix = await chunkKeyPrefix(id);
                        let cursor;
                        const keys = [];
                        do {
                            const listed = await env.TRANSIT.list({ prefix: `${prefix}/`, cursor });
                            keys.push(...listed.objects.map((o) => o.key));
                            cursor = listed.truncated ? listed.cursor : undefined;
                        } while (cursor);
                        if (keys.length)
                            await env.TRANSIT.delete(keys);
                        logEvent('transfer_cleanup', { job_id: id.slice(0, 16), deleted: keys.length });
                        return json({ job_id: id, deleted: keys.length });
                    }
                    return json({ error: 'method not supported' }, 405);
                }
                const key = `${await chunkKeyPrefix(id)}/${String(part).padStart(6, '0')}`;
                if (req.method === 'POST') {
                    let extraObj = null;
                    const contentType = req.headers.get('content-type') ?? '';
                    if (contentType.includes('application/json')) {
                        try {
                            const body = (await req.json());
                            extraObj = body?.upstream_headers;
                        }
                        catch {
                            return json({ error: 'invalid JSON body' }, 400);
                        }
                    }
                    const extraHeaders = sanitizeUpstreamHeaders(extraObj);
                    const { size, ranged } = await probeUpstream(target, extraHeaders);
                    if (!ranged) {
                        return json({ error: 'upstream does not support HTTP 206 Range' }, 502);
                    }
                    const parts = Math.ceil(size / job.c);
                    if (part < 0 || part >= parts) {
                        return json({ error: 'part out of range', parts }, 400);
                    }
                    const start = part * job.c;
                    const end = Math.min(start + job.c, size) - 1;
                    const expectedBytes = end - start + 1;
                    const rangeHeaders = new Headers(extraHeaders);
                    rangeHeaders.set('Range', `bytes=${start}-${end}`);
                    const upstream = await fetch(target.toString(), { headers: rangeHeaders, redirect: 'follow' });
                    if (upstream.status !== 206) {
                        await upstream.body?.cancel();
                        return json({ error: `upstream returned ${upstream.status}, expected 206` }, 502);
                    }
                    await env.TRANSIT.put(key, upstream.body, {
                        httpMetadata: { contentType: 'application/octet-stream' },
                    });
                    return json({ part, of: parts, key, size: expectedBytes, stored: true });
                }
                if (req.method === 'GET') {
                    const obj = await env.TRANSIT.get(key);
                    if (!obj)
                        return json({ error: 'chunk not found' }, 404);
                    return new Response(obj.body, {
                        status: 200,
                        headers: {
                            'content-type': 'application/octet-stream',
                            'content-length': String(obj.size),
                        },
                    });
                }
                if (req.method === 'DELETE') {
                    await env.TRANSIT.delete(key);
                    return json({ deleted: key });
                }
                return json({ error: 'method not supported' }, 405);
            }
            return json({
                service: 'drill-bit-cf-worker',
                endpoints: [
                    'GET /health',
                    'GET /probe?bytes=1048576',
                    'GET /proxy?url=',
                    'POST /transfer',
                    'GET|DELETE /transfer/:id',
                    'POST|GET|DELETE /transfer/:id/part/:n',
                ],
            });
        }
        catch (err) {
            const message = err instanceof Error ? err.message : String(err);
            logEvent('worker_error', { path, message });
            return json({ error: message }, 400);
        }
    },
};
