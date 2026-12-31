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
const MAX_PLAN_BYTES = 64 * 1024;
class RelayError extends Error {
    status;
    constructor(message, status = 400) {
        super(message);
        this.status = status;
    }
}
function sourceValidator(headers) {
    const etag = headers.get('etag');
    if (etag && /^"[!#-~]*"$/.test(etag))
        return { header: 'etag', value: etag };
    const modified = headers.get('last-modified');
    if (modified && /^[ -~]+$/.test(modified))
        return { header: 'last-modified', value: modified };
    return undefined;
}
function validJob(job) {
    return !!job && typeof job.u === 'string'
        && Number.isSafeInteger(job.c) && job.c >= MB && job.c <= MAX_CHUNK_MB * MB && job.c % MB === 0
        && (job.s === undefined || (Number.isSafeInteger(job.s) && job.s > 0))
        && (job.ranged === undefined || typeof job.ranged === 'boolean')
        && (job.v === undefined || (!!job.v && ['etag', 'last-modified'].includes(job.v.header)
            && typeof job.v.value === 'string' && /^[ -~]+$/.test(job.v.value)));
}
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
        throw new RelayError('invalid upstream url');
    }
    const allowHttp = env.ALLOW_INSECURE_UPSTREAM === 'true';
    if (parsed.protocol !== 'https:' && !(allowHttp && parsed.protocol === 'http:')) {
        throw new RelayError('upstream protocol not allowed');
    }
    if (parsed.username || parsed.password) {
        throw new RelayError('embedded URL credentials are forbidden');
    }
    if (isBlockedHostnameOrIp(parsed.hostname)) {
        throw new RelayError('blocked private or local upstream host');
    }
    const rules = (env.ALLOWED_HOSTS ?? '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
    if (rules.length === 0 || !rules.some((rule) => hostMatchesRule(parsed.hostname, rule))) {
        throw new RelayError('upstream host is not in ALLOWED_HOSTS');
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
// Read only small control messages here. Data transfers stay streaming.
async function readLimited(body, limit, status) {
    if (!body)
        return new Uint8Array();
    const reader = body.getReader();
    const bytes = new Uint8Array(limit);
    let length = 0;
    try {
        while (true) {
            const { done, value } = await reader.read();
            if (done)
                return bytes.subarray(0, length);
            if (value.byteLength > limit - length) {
                await reader.cancel();
                throw new RelayError('control message exceeds size limit', status);
            }
            bytes.set(value, length);
            length += value.byteLength;
        }
    }
    finally {
        reader.releaseLock();
    }
}
async function readPlanRequest(req) {
    const bytes = await readLimited(req.body, MAX_PLAN_BYTES, 413);
    try {
        const body = JSON.parse(new TextDecoder('utf-8', { fatal: true, ignoreBOM: false }).decode(bytes));
        if (body && typeof body === 'object' && !Array.isArray(body))
            return body;
    }
    catch {
        // Keep malformed payloads (which may contain upstream credentials) out of logs.
    }
    throw new RelayError('expected a JSON object');
}
async function fetchUpstream(url, headers, env) {
    let current = url;
    const forwarded = new Headers(headers);
    forwarded.set('accept-encoding', 'identity');
    for (let hop = 0; hop <= 10; hop++) {
        const res = await fetch(current.toString(), { headers: new Headers(forwarded), redirect: 'manual' });
        const location = res.headers.get('location');
        if (!location || ![301, 302, 303, 307, 308].includes(res.status))
            return res;
        await res.body?.cancel();
        const next = validateUpstreamUrl(new URL(location, current).toString(), env);
        if (next.origin !== current.origin) {
            const keep = new Set(['range', 'if-match', 'if-unmodified-since', 'accept', 'accept-encoding']);
            for (const key of [...forwarded.keys()]) {
                if (!keep.has(key))
                    forwarded.delete(key);
            }
        }
        current = next;
    }
    throw new RelayError('too many upstream redirects', 502);
}
async function probeUpstream(url, extraHeaders, env) {
    const headers = new Headers(extraHeaders);
    headers.set('Range', 'bytes=0-0');
    const res = await fetchUpstream(url, headers, env);
    const cr = res.headers.get('content-range') ?? '';
    const cl = res.headers.get('content-length') ?? '';
    const validator = sourceValidator(res.headers);
    if (res.status === 206) {
        const total = Number(/^bytes 0-0\/([0-9]+)$/.exec(cr)?.[1]);
        if (!Number.isSafeInteger(total) || total <= 0 || (cl && cl !== '1')) {
            await res.body?.cancel();
            throw new RelayError('invalid upstream 0-0 Range response', 502);
        }
        if ((await readLimited(res.body, 1, 502)).length !== 1) {
            throw new RelayError('upstream returned an empty probe', 502);
        }
        return { size: total, ranged: true, validator };
    }
    await res.body?.cancel();
    if (res.status !== 200)
        throw new RelayError(`upstream probe failed: HTTP ${res.status}`, res.status === 429 ? 429 : res.status >= 500 ? 502 : 400);
    const fallbackSize = Number(cl);
    if (/^[0-9]+$/.test(cl) && Number.isSafeInteger(fallbackSize) && fallbackSize > 0) {
        return { size: fallbackSize, ranged: false, validator };
    }
    throw new RelayError('upstream did not report total size via Content-Range or Content-Length', 502);
}
function buildPlan(id, job, size, ranged) {
    return {
        job_id: id,
        url: job.u,
        size,
        ranged,
        http_validator: job.v,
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
                const upstream = await fetchUpstream(target, headers, env);
                const out = new Headers();
                for (const k of ['content-type', 'content-length', 'content-range', 'accept-ranges', 'etag', 'last-modified', 'retry-after']) {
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
                const body = await readPlanRequest(req);
                if (typeof body.url !== 'string' || !body.url)
                    return json({ error: 'missing url' }, 400);
                const target = validateUpstreamUrl(body.url, env);
                const mb = body.chunk_size_mb ?? DEFAULT_CHUNK_MB;
                if (typeof mb !== 'number' || !Number.isSafeInteger(mb) || mb < 1 || mb > MAX_CHUNK_MB) {
                    return json({ error: 'invalid chunk size' }, 400);
                }
                const extraHeaders = sanitizeUpstreamHeaders(body.upstream_headers);
                const { size, ranged, validator } = await probeUpstream(target, extraHeaders, env);
                // Two clients downloading the same URL must never delete one another's R2 objects.
                const job = { u: target.toString(), c: mb * MB, s: size, ranged, v: validator, nonce: crypto.randomUUID() };
                const id = b64urlEncode(JSON.stringify(job));
                logEvent('transfer_plan', { job: await chunkKeyPrefix(id), size, ranged, chunk_mb: mb });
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
                if (!validJob(job))
                    return json({ error: 'bad job parameters' }, 400);
                const target = validateUpstreamUrl(job.u, env);
                const part = match[2] !== undefined ? parseInt(match[2], 10) : null;
                if (part !== null && !Number.isSafeInteger(part))
                    return json({ error: 'bad part index' }, 400);
                if (part === null) {
                    if (req.method === 'GET') {
                        const { size, ranged, validator } = await probeUpstream(target, new Headers(), env);
                        if ((job.s !== undefined && job.s !== size)
                            || (job.ranged !== undefined && ranged !== job.ranged)
                            || (job.v && (job.v.header !== validator?.header || job.v.value !== validator?.value))) {
                            return json({ error: 'upstream representation changed' }, 412);
                        }
                        return json(buildPlan(id, job, size, ranged));
                    }
                    if (req.method === 'DELETE') {
                        const prefix = await chunkKeyPrefix(id);
                        let cursor;
                        let deleted = 0;
                        do {
                            const listed = await env.TRANSIT.list({ prefix: `${prefix}/`, cursor, limit: 1000 });
                            const keys = listed.objects.map((o) => o.key);
                            if (keys.length)
                                await env.TRANSIT.delete(keys);
                            deleted += keys.length;
                            cursor = listed.truncated ? listed.cursor : undefined;
                        } while (cursor);
                        logEvent('transfer_cleanup', { job: prefix, deleted });
                        return json({ job_id: id, deleted });
                    }
                    return json({ error: 'method not supported' }, 405);
                }
                const key = `${await chunkKeyPrefix(id)}/${String(part).padStart(6, '0')}`;
                if (req.method === 'POST') {
                    let extraObj = null;
                    const contentType = req.headers.get('content-type') ?? '';
                    if (contentType.includes('application/json')) {
                        extraObj = (await readPlanRequest(req)).upstream_headers;
                    }
                    const extraHeaders = sanitizeUpstreamHeaders(extraObj);
                    const { size, ranged, validator } = job.s === undefined
                        ? await probeUpstream(target, extraHeaders, env)
                        : { size: job.s, ranged: job.ranged ?? true, validator: job.v };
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
                    if (validator) {
                        rangeHeaders.set(validator.header === 'etag' ? 'If-Match' : 'If-Unmodified-Since', validator.value);
                    }
                    rangeHeaders.set('Range', `bytes=${start}-${end}`);
                    const upstream = await fetchUpstream(target, rangeHeaders, env);
                    if (upstream.status === 412 || (upstream.status === 206 && validator
                        && upstream.headers.get(validator.header) !== validator.value)) {
                        await upstream.body?.cancel();
                        return json({ error: 'upstream representation changed' }, 412);
                    }
                    const cl = upstream.headers.get('content-length');
                    if (upstream.status !== 206 || !upstream.body
                        || upstream.headers.get('content-range') !== `bytes ${start}-${end}/${size}`
                        || (cl !== null && cl !== String(expectedBytes))) {
                        await upstream.body?.cancel();
                        return json({ error: 'upstream did not return the planned byte range' }, 502);
                    }
                    const stored = await env.TRANSIT.put(key, upstream.body, {
                        httpMetadata: { contentType: 'application/octet-stream' },
                    });
                    if (!stored || stored.size !== expectedBytes) {
                        await env.TRANSIT.delete(key);
                        return json({ error: 'stored chunk size mismatch' }, 502);
                    }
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
            const problem = err instanceof RelayError ? err : new RelayError('relay request failed', 502);
            logEvent('worker_error', { endpoint: path.startsWith('/transfer') ? 'transfer' : 'proxy', status: problem.status });
            return json({ error: problem.message }, problem.status);
        }
    },
};
