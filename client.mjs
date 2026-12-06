/**
 * client.mjs — shared Infinall chat client for the CLI, the OpenAI shim
 * and the harness runner. Implements the send/stream protocol discovered
 * from the web bundles (see API-NOTES.md):
 *
 *   POST {base}/api/v1/auth/refresh          cookie -> { data: { accessToken } }
 *                                            (rotates refresh_token; the new
 *                                             value is persisted back into the
 *                                             cookies file, 0600, never printed)
 *   POST {base}/api/v1/chat/api/chat         multipart FormData -> { run_id }
 *   GET  {base}/api/v1/chat/api/runs/{id}/events?after={seq}   SSE, resumable
 *   GET  {base}/api/v1/chat/api/runs         live-run registry
 *   POST {base}/api/v1/chat/api/runs/{id}/stop
 *   GET  {base}/api/v1/chat/api/conversations[/{id}]
 *   Attachments: files ride the send POST as `files` parts plus an
 *   `attachments_meta` JSON field (no pre-upload endpoint exists);
 *   type/size rules mirror the web app's classifier (see below).
 *   GET  {base}/api/v1/chat/api/artifacts    artifact-bearing messages;
 *   artifacts are ```artifact blocks parsed out of message content.
 *
 * Base URL resolution: explicit baseUrl > INFINALL_BASE_URL env >
 * https://api.infinall.ai. The egress proxy is used only for non-local
 * https bases. Cookie/token values are never printed or logged.
 */
import { fetch, FormData, ProxyAgent } from 'undici';
import { chmodSync, closeSync, openSync, readFileSync, statSync, unlinkSync, writeFileSync, writeSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { basename } from 'node:path';

const UA =
  'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36';
const RETRY_DELAYS_MS = [600, 1500];

// ---- fast reconnect for the events stream (measured 2026-12-06) ----
// Today's five live rounds logged 199 stream reconnects. The split of
// the event-silence around them (harness logs): detection is almost
// never the 120 s stall watchdog (1 stall in 199) — the server cycles
// an eventless events stream at ~27 s (62/65 empty-resume spacings fell
// in 20–35 s), so a drop usually means "the model is mid-think and the
// stream cycled", not "wait and see". The old backoff —
// sleep(min(300 * reconnects, 3000)) with a counter that NEVER reset
// inside a turn — made every late-turn resume pay the full 3 s and
// burned the 60-reconnect budget on healthy turns. The fast curve:
// first resume is immediate (the server replays from the cursor, so
// an instant re-GET loses nothing), consecutive failures escalate
// 250 ms → 500 ms → 1 s → 2 s → 3 s cap, and the counter resets
// whenever a connection advances the cursor (real progress), so each
// new outage starts instant again and the budget counts consecutive
// failures, not lifetime drops. 401/403/429 still throw immediately —
// this curve only ever applies to drops, network errors and 5xx.
const RECONNECT_DELAYS_MS = [0, 250, 500, 1000, 2000];
const RECONNECT_DELAY_CAP_MS = 3000;
export function reconnectDelayMs(consecutive) {
  if (consecutive <= 1) return RECONNECT_DELAYS_MS[0];
  return RECONNECT_DELAYS_MS[consecutive - 1] ?? RECONNECT_DELAY_CAP_MS;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/**
 * Error taxonomy: every failure the client raises carries a `kind` so
 * callers (CLI, harness) can surface a plain, distinct message:
 *   auth_dead     401 — the session has expired; a fresh cookie export
 *                 is needed. Never retried.
 *   waf_block     403 — the request was refused, likely a WAF block.
 *   run_gone      404 on a run's events — the run is no longer available.
 *   not_found     other 404s.
 *   rate_limited  429 — stop entirely; never retried.
 *   transient     5xx / network after the backoff retries.
 *   effort_refused — an effort below the Medium floor was requested.
 *   attach_refused — an attachment the web app itself would refuse
 *                 (unsupported type, or over the size cap). Raised
 *                 before any network call.
 */
export class InfinallError extends Error {
  constructor(kind, message, status = null) {
    super(message);
    this.kind = kind;
    this.status = status;
  }
}

export function errorForStatus(status, what) {
  if (status === 401) {
    return new InfinallError(
      'auth_dead',
      'auth dead (401): the Infinall session has expired — a fresh cookie export is needed',
      401,
    );
  }
  if (status === 403) {
    return new InfinallError(
      'waf_block',
      `blocked (403) while ${what}: the request was refused — likely a WAF block`,
      403,
    );
  }
  if (status === 404) {
    return new InfinallError('not_found', `not found (404) while ${what}`, 404);
  }
  if (status === 429) {
    return new InfinallError(
      'rate_limited',
      `rate limited (429) while ${what}: stopping without retries`,
      429,
    );
  }
  if (status >= 500) {
    return new InfinallError(
      'transient',
      `transient server error (${status}) while ${what}`,
      status,
    );
  }
  return new InfinallError('http_error', `request failed (${status}) while ${what}`, status);
}

/**
 * The user's standing rule: Fable work never runs below Medium.
 * Allowed: medium | high | max. Unset defaults to 'high' (the harness
 * default). An explicit low/off (or anything unknown) is refused.
 */
export const EFFORTS = ['medium', 'high', 'max'];
export function clampEffort(effort) {
  if (effort === undefined || effort === null || effort === '') return 'high';
  const e = String(effort).toLowerCase();
  if (EFFORTS.includes(e)) return e;
  throw new InfinallError(
    'effort_refused',
    `effort "${effort}" refused: Fable work never runs below Medium (allowed: medium, high, max)`,
  );
}

// ---- attachments (files ride the send; there is no pre-upload) ----
//
// Reverse-engineered from the web app's composer + send code (chunk
// 023-vtu0hb5t9.js; evidence in API-NOTES.md): picking a file creates
// {id: crypto.randomUUID(), kind, name, file} locally — nothing is
// uploaded ahead of time. On send, each file is appended to the same
// multipart POST /api/chat as a `files` part (with its filename), and
// one `attachments_meta` JSON field lists {id, kind, name} per file.
// (`doc_ids` on the send is a different thing: project docs.)
// The kind table and size caps below mirror the app's classifier
// exactly: kinds image/pdf/docx/video/text, xls/xlsx rejected
// outright, video ≤ 200 MiB, everything else ≤ 20 MiB. Those caps are
// enforced client-side by the app; server-side enforcement is
// unverified, so the client enforces them too, before any network
// call, with kind `attach_refused`.

export const ATTACHMENT_KINDS = {
  image: {
    exts: ['png', 'jpg', 'jpeg', 'webp', 'gif'],
    mimes: ['image/png', 'image/jpeg', 'image/webp', 'image/gif'],
  },
  pdf: { exts: ['pdf'], mimes: ['application/pdf'] },
  docx: {
    exts: ['docx'],
    mimes: ['application/vnd.openxmlformats-officedocument.wordprocessingml.document'],
  },
  video: {
    exts: ['mp4', 'mov', 'm4v', 'webm', 'mkv', 'avi'],
    mimes: ['video/mp4', 'video/quicktime', 'video/webm', 'video/x-matroska', 'video/x-msvideo'],
  },
  text: {
    exts: ['txt', 'md', 'markdown', 'csv', 'tsv', 'json', 'html', 'htm', 'xml', 'yaml', 'yml', 'log', 'py', 'js', 'ts', 'tsx', 'sql'],
    mimes: [
      'text/plain', 'text/markdown', 'text/csv', 'application/json', 'application/xml',
      'text/html', 'text/xml', 'text/yaml', 'text/x-yaml', 'application/vnd.ms-excel',
      'application/csv', 'text/comma-separated-values', 'application/x-yaml',
      'application/rss+xml', 'application/atom+xml',
    ],
  },
};

export const ATTACHMENT_SIZE_LIMIT = 0x1400000; // 20 MiB, every kind but video
export const ATTACHMENT_VIDEO_SIZE_LIMIT = 0xc800000; // 200 MiB

const MIME_BY_EXT = {
  png: 'image/png', jpg: 'image/jpeg', jpeg: 'image/jpeg', webp: 'image/webp',
  gif: 'image/gif', pdf: 'application/pdf',
  docx: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
  mp4: 'video/mp4', mov: 'video/quicktime', m4v: 'video/mp4', webm: 'video/webm',
  mkv: 'video/x-matroska', avi: 'video/x-msvideo',
  txt: 'text/plain', md: 'text/markdown', markdown: 'text/markdown', csv: 'text/csv',
  tsv: 'text/tab-separated-values', json: 'application/json', html: 'text/html',
  htm: 'text/html', xml: 'application/xml', yaml: 'text/yaml', yml: 'text/yaml',
  log: 'text/plain', py: 'text/x-python', js: 'text/javascript', ts: 'text/typescript',
  tsx: 'text/typescript', sql: 'text/x-sql',
};

export function classifyAttachment(name, mime = '') {
  const ext = String(name ?? '').toLowerCase().split('.').pop() ?? '';
  // The app rejects spreadsheets by extension before any mime match.
  if (ext === 'xls' || ext === 'xlsx') return null;
  const t = String(mime ?? '').toLowerCase();
  for (const [kind, { exts, mimes }] of Object.entries(ATTACHMENT_KINDS)) {
    if ((t && mimes.includes(t)) || exts.includes(ext)) return kind;
  }
  return null;
}

function attachmentSizeLimit(kind) {
  return kind === 'video' ? ATTACHMENT_VIDEO_SIZE_LIMIT : ATTACHMENT_SIZE_LIMIT;
}

/**
 * Normalizes one attachment spec — {path} or {name, data, kind?, id?,
 * type?} — into {id, kind, name, size, type, data:Buffer}, enforcing
 * the app's type/size rules. Throws InfinallError kind attach_refused.
 */
export function prepareAttachment(spec) {
  let name;
  let data;
  let type = spec?.type ?? '';
  if (spec?.path) {
    name = basename(spec.path);
    try {
      data = readFileSync(spec.path);
    } catch (e) {
      throw new InfinallError('attach_refused', `attachment refused: cannot read ${spec.path}: ${e.message}`);
    }
  } else if (spec?.name && spec?.data !== undefined) {
    name = String(spec.name);
    data = Buffer.isBuffer(spec.data) ? spec.data : Buffer.from(spec.data);
  } else {
    throw new InfinallError('attach_refused', 'attachment refused: an attachment needs a path or {name, data}');
  }
  const kind = spec?.kind ?? classifyAttachment(name, type);
  if (!kind || !ATTACHMENT_KINDS[kind]) {
    throw new InfinallError('attach_refused', `attachment refused: ${name} is not a supported file type`);
  }
  const limit = attachmentSizeLimit(kind);
  if (data.length > limit) {
    throw new InfinallError(
      'attach_refused',
      `attachment refused: ${name} is larger than ${limit / 1048576} MB`,
    );
  }
  if (!type) {
    const ext = name.toLowerCase().split('.').pop() ?? '';
    type = MIME_BY_EXT[ext] ?? 'application/octet-stream';
  }
  return { id: spec?.id ?? randomUUID(), kind, name, size: data.length, type, data };
}

export function prepareAttachments(specs) {
  return (specs ?? []).map((s) => prepareAttachment(s));
}

// ---- artifacts (```artifact blocks inside message content) ----
//
// GET {chat}/api/artifacts returns {messages} — every message whose
// content carries artifacts, across conversations. The artifact
// itself lives in the message text as a fenced block:
//
//   ```artifact
//   <!-- title: Quarterly plan -->
//   <!-- type: doc -->
//   …body…
//   ```
//
// Ported from the app's parser (chunk 24czm4gt-ke7a.js): title/type
// come from the leading HTML comments; the id is "a_" + slug(title);
// versions count repeated bodies per title within one conversation.
// Types: doc | html | slides | image | video | audio | visual
// (unknown → doc). For media types the body is a URL, not content.

const ARTIFACT_TYPES = new Set(['doc', 'html', 'slides', 'image', 'video', 'audio', 'visual']);

function scanArtifactBlocks(content) {
  // Faithful port of the app's fence scanner for artifact blocks,
  // including its nested-fence handling (a ``` block inside the body
  // does not close the artifact).
  const OPEN = /^(`{3,})(artifact(?:-patch)?)\s*$/;
  const BARE = /^(`{3,})\s*$/;
  const INFO = /^`{3,}[A-Za-z0-9][^\s`]*.*$/;
  const blocks = [];
  if (typeof content !== 'string' || !content.includes('``')) return blocks;
  const lines = content.split('\n');
  let cur = null;
  let offset = 0;
  const lineStarts = [];
  for (const line of lines) {
    lineStarts.push(offset);
    offset += line.length + 1;
  }
  lines.forEach((rawLine, idx) => {
    const line = rawLine.replace(/\r$/, '');
    const start = lineStarts[idx];
    if (cur) {
      if (cur.inner) {
        if (BARE.test(line)) cur.inner = false;
      } else {
        const close = BARE.exec(line);
        if (close && close[1].length >= cur.fence) {
          blocks.push({
            kind: cur.kind,
            body: content.slice(cur.bodyStart, start).replace(/\r?\n$/, ''),
            complete: true,
          });
          cur = null;
        } else if (INFO.test(line)) {
          cur.inner = true;
        }
      }
    } else {
      const open = OPEN.exec(line);
      if (open) {
        cur = {
          kind: open[2],
          fence: open[1].length,
          inner: false,
          bodyStart: start + rawLine.length + 1,
        };
      }
    }
  });
  if (cur) {
    blocks.push({
      kind: cur.kind,
      body: content.slice(cur.bodyStart).replace(/\r?\n$/, ''),
      complete: false,
    });
  }
  return blocks;
}

function parseArtifactBody(rawBody) {
  const title = rawBody.match(/<!--\s*title:\s*([\s\S]*?)\s*-->/)?.[1]?.trim() || 'Document';
  const typeRaw = rawBody.match(/<!--\s*type:\s*([\w-]+)\s*-->/)?.[1]?.toLowerCase() ?? 'doc';
  const type = ARTIFACT_TYPES.has(typeRaw) ? typeRaw : 'doc';
  const body = rawBody
    .replace(/^(\s*<!--\s*(title|type):[\s\S]*?-->\s*)+/, '')
    .replace(/^\n+/, '');
  return { title, type, body };
}

export function extractArtifacts(content) {
  const out = [];
  for (const block of scanArtifactBlocks(content)) {
    if (block.kind !== 'artifact') continue;
    const { title, type, body } = parseArtifactBody(block.body);
    out.push({
      id: `a_${title.toLowerCase().replace(/[^a-z0-9]+/g, '-')}`,
      title,
      type,
      body,
      complete: block.complete,
    });
  }
  return out;
}

export function resolveBaseUrl(baseUrl) {
  const b = baseUrl ?? process.env.INFINALL_BASE_URL ?? 'https://api.infinall.ai';
  return b.replace(/\/+$/, '');
}

function isLocalBase(base) {
  try {
    const u = new URL(base);
    return u.hostname === '127.0.0.1' || u.hostname === 'localhost' || u.hostname === '::1';
  } catch {
    return false;
  }
}

export class InfinallClient {
  constructor({ baseUrl, cookiesPath } = {}) {
    this.base = resolveBaseUrl(baseUrl);
    this.cookiesPath = cookiesPath ?? null;
    this._jar = null;
    this._token = null;
    this.dispatcher =
      process.env.HTTPS_PROXY && !isLocalBase(this.base)
        ? new ProxyAgent(process.env.HTTPS_PROXY)
        : undefined;
  }

  // ---- cookie jar (values kept in memory, persisted only on rotation) ----

  loadCookies() {
    if (this._jar !== null) return this._jar;
    if (!this.cookiesPath) {
      this._jar = [];
      return this._jar;
    }
    try {
      this._jar = JSON.parse(readFileSync(this.cookiesPath, 'utf8'));
    } catch {
      this._jar = [];
    }
    if (!Array.isArray(this._jar)) this._jar = [];
    return this._jar;
  }

  cookieHeader() {
    return this.loadCookies()
      .map((c) => `${c.name}=${c.value}`)
      .join('; ');
  }

  persistRotatedCookies(response) {
    if (!this.cookiesPath) return;
    let setCookies = [];
    try {
      setCookies = response.headers.getSetCookie?.() ?? [];
    } catch {}
    if (!setCookies.length) {
      const raw = response.headers.get('set-cookie');
      if (raw) setCookies = [raw];
    }
    if (!setCookies.length) return;
    const jar = this.loadCookies();
    let changed = false;
    for (const header of setCookies) {
      const pair = header.split(';', 1)[0];
      const eq = pair.indexOf('=');
      if (eq <= 0) continue;
      const name = pair.slice(0, eq).trim();
      const value = pair.slice(eq + 1).trim();
      if (!name || !value) continue;
      const entry = jar.find((c) => c.name === name);
      if (entry && entry.value !== value) {
        entry.value = value;
        changed = true;
      } else if (!entry) {
        jar.push({ name, value });
        changed = true;
      }
    }
    if (!changed) return;
    try {
      writeFileSync(this.cookiesPath, JSON.stringify(jar, null, 2), { mode: 0o600 });
      chmodSync(this.cookiesPath, 0o600);
    } catch {
      // A failed write-back must not fail the call that succeeded.
    }
  }

  // ---- transport ----

  async fetchWithRetry(url, options) {
    let lastError = null;
    for (let attempt = 0; attempt <= RETRY_DELAYS_MS.length; attempt += 1) {
      if (attempt > 0) await sleep(RETRY_DELAYS_MS[attempt - 1]);
      try {
        const r = await fetch(url, { dispatcher: this.dispatcher, ...options });
        if (r.status >= 500 && attempt < RETRY_DELAYS_MS.length) {
          await r.text().catch(() => '');
          continue;
        }
        return r;
      } catch (e) {
        lastError = e;
      }
    }
    throw lastError ?? new Error(`request failed: ${url}`);
  }

  // ---- cross-process refresh serialisation ----
  // Refresh ROTATES the refresh_token and the family keeps one live
  // token, so two processes refreshing the same session file
  // concurrently can rotate past each other and kill the family
  // (the 2026-12-06 double session death). Every process that
  // shares a cookies file — a lead harness, its subagent harnesses,
  // supervisor pre-flights — therefore refreshes under one lockfile
  // (<cookies>.refresh.lock) and RELOADS the jar from disk inside
  // the lock, so it always presents the freshest on-disk token.
  // A lock older than the stale threshold belongs to a dead holder
  // (a refresh takes seconds) and is stolen; if the lock cannot be
  // taken at all, the refresh proceeds unlocked rather than fail —
  // the grace window still covers a single rotation of lag.
  async acquireRefreshLock() {
    if (!this.cookiesPath) return null;
    const lockPath = `${this.cookiesPath}.refresh.lock`;
    const staleMs = 120000;
    const deadline = Date.now() + 150000;
    for (;;) {
      try {
        const fd = openSync(lockPath, 'wx');
        try {
          writeSync(fd, JSON.stringify({ pid: process.pid, at: Date.now() }));
        } catch {}
        return { fd, lockPath };
      } catch (e) {
        if (e?.code !== 'EEXIST') return null;
        try {
          if (Date.now() - statSync(lockPath).mtimeMs > staleMs) {
            unlinkSync(lockPath);
            continue;
          }
        } catch {}
        if (Date.now() > deadline) return null;
        await sleep(75);
      }
    }
  }

  releaseRefreshLock(lock) {
    if (!lock) return;
    try {
      closeSync(lock.fd);
    } catch {}
    try {
      unlinkSync(lock.lockPath);
    } catch {}
  }

  async refresh() {
    const lock = await this.acquireRefreshLock();
    try {
      // Reload under the lock: another holder may have rotated the
      // token since this process loaded its jar.
      if (this.cookiesPath) this._jar = null;
      const r = await this.fetchWithRetry(`${this.base}/api/v1/auth/refresh`, {
        method: 'POST',
        headers: {
          Cookie: this.cookieHeader(),
          'User-Agent': UA,
          'Content-Type': 'application/json',
          Accept: 'application/json',
          Origin: 'https://app.infinall.ai',
          Referer: 'https://app.infinall.ai/chat',
        },
        body: '{}',
        signal: AbortSignal.timeout(30000),
      });
      this.persistRotatedCookies(r);
      const j = await r.json().catch(() => null);
      const token = j?.data?.accessToken;
      if (r.status !== 200) throw errorForStatus(r.status, 'auth refresh');
      if (typeof token !== 'string') {
        throw new InfinallError('transient', 'auth refresh returned no access token', r.status);
      }
      this._token = token;
      return token;
    } finally {
      this.releaseRefreshLock(lock);
    }
  }

  async token() {
    return this._token ?? (await this.refresh());
  }

  async apiGet(path) {
    const token = await this.token();
    const r = await this.fetchWithRetry(`${this.base}${path}`, {
      headers: {
        Cookie: this.cookieHeader(),
        'User-Agent': UA,
        Accept: 'application/json',
        Authorization: `Bearer ${token}`,
      },
      signal: AbortSignal.timeout(30000),
    });
    const text = await r.text();
    let json = null;
    try {
      json = JSON.parse(text);
    } catch {}
    if (r.status !== 200) throw errorForStatus(r.status, `GET ${path}`);
    if (json === null) {
      throw new InfinallError('transient', `GET ${path} returned a non-JSON body`, r.status);
    }
    return json;
  }

  chatPath(suffix) {
    return `/api/v1/chat/api${suffix}`;
  }

  async getConversation(id) {
    const j = await this.apiGet(
      this.chatPath(`/conversations/${encodeURIComponent(id)}`),
    );
    return { ...j, messages: Array.isArray(j.messages) ? j.messages : [] };
  }

  async listRuns() {
    const j = await this.apiGet(this.chatPath('/runs'));
    return Array.isArray(j?.runs) ? j.runs : [];
  }

  async stopRun(runId) {
    const token = await this.token();
    const r = await this.fetchWithRetry(
      `${this.base}${this.chatPath(`/runs/${encodeURIComponent(runId)}/stop`)}`,
      {
        method: 'POST',
        headers: {
          Cookie: this.cookieHeader(),
          'User-Agent': UA,
          Accept: 'application/json',
          Authorization: `Bearer ${token}`,
          'Content-Type': 'application/json',
        },
        body: '{}',
        signal: AbortSignal.timeout(30000),
      },
    );
    if (r.status !== 200) throw errorForStatus(r.status, 'stop run');
    return r.json().catch(() => ({}));
  }

  // ---- send: POST /api/chat (multipart) -> { run_id } ----

  /**
   * Mirrors the web app: history = non-error, non-empty prior messages as
   * {role, content, pinned}; user_seq = local message count. On a
   * retryable POST failure, first checks GET /api/runs and adopts a run
   * already started for this conversation instead of double-sending.
   */
  async startRun({ conversationId, text, model = 'claude-fable-5-2', effort, history, userSeq, title, summary, onRunStart, webSearch = true, attachments }) {
    effort = clampEffort(effort);
    let hist = history;
    let seq = userSeq;
    let convTitle = title;
    let summaryToSend = summary;
    if (hist === undefined || seq === undefined) {
      let conv = { messages: [], title: null };
      try {
        conv = await this.getConversation(conversationId);
      } catch (e) {
        if (e.status !== 404) throw e;
      }
      const msgs = (conv.messages ?? []).filter(
        (m) => !m.error && typeof m.content === 'string' && m.content.length > 0,
      );
      hist = msgs.map((m) => ({ role: m.role, content: m.content, pinned: Boolean(m.pinned) }));
      seq = (conv.messages ?? []).length;
      convTitle = conv.title ?? null;
      // The app echoes the server-generated conversation summary back on
      // every send; do the same when the stored record carries one.
      if (summaryToSend === undefined && conv.summary) summaryToSend = conv.summary;
    }

    const form = new FormData();
    form.append('message', text);
    form.append('conversation_id', conversationId);
    form.append('model', model);
    form.append('history', JSON.stringify(hist ?? []));
    if (summaryToSend) form.append('summary', JSON.stringify(summaryToSend));
    form.append('doc_ids', JSON.stringify([]));
    // Attachments ride this same POST (no pre-upload exists): one
    // `files` part per file, then one attachments_meta JSON field —
    // exactly the app's construction. prepareAttachments enforces the
    // app's type/size rules before anything reaches the network.
    const atts = prepareAttachments(attachments);
    for (const a of atts) {
      form.append('files', new Blob([a.data], { type: a.type }), a.name);
    }
    if (atts.length) {
      form.append(
        'attachments_meta',
        JSON.stringify(atts.map(({ id, kind, name }) => ({ id, kind, name }))),
      );
    }
    form.append('user_seq', String(seq ?? 0));
    form.append('brand_id', '');
    // Web search is opt-out per send: the harness disables it so Fable
    // works from its jailed file tools instead of Infinall's built-in
    // browsing (a harness run drifted into web research on 2026-12-06).
    if (webSearch) form.append('web_search', 'true');
    form.append('thinking', 'true');
    form.append('effort', effort);
    form.append('title', convTitle || text.split(/\s+/).slice(0, 6).join(' '));
    try {
      form.append('time_zone', Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC');
    } catch {
      form.append('time_zone', 'UTC');
    }

    const token = await this.token();
    const doPost = () =>
      fetch(`${this.base}${this.chatPath('/chat')}`, {
        method: 'POST',
        dispatcher: this.dispatcher,
        headers: {
          Cookie: this.cookieHeader(),
          'User-Agent': UA,
          Accept: 'application/json',
          Authorization: `Bearer ${token}`,
        },
        body: form,
        signal: AbortSignal.timeout(60000),
      });

    const adopt = (id) => {
      if (typeof id === 'string' && id) onRunStart?.(id);
      return id;
    };
    let r;
    try {
      r = await doPost();
    } catch (e) {
      // Idempotent recovery: the POST may have landed despite the error.
      const runs = await this.listRuns().catch(() => []);
      const existing = runs.find((x) => x.conversation_id === conversationId || x.conversationId === conversationId);
      if (existing) return adopt(existing.id ?? existing.run_id);
      throw new InfinallError('transient', `start run failed: ${e?.message ?? e}`);
    }
    if (r.status >= 500) {
      await r.text().catch(() => '');
      const runs = await this.listRuns().catch(() => []);
      const existing = runs.find((x) => x.conversation_id === conversationId || x.conversationId === conversationId);
      if (existing) return adopt(existing.id ?? existing.run_id);
      r = await doPost();
    }
    const j = await r.json().catch(() => null);
    // The live API answers 201 Created; the stub answers 200. Both are fine.
    if (r.status !== 200 && r.status !== 201) throw errorForStatus(r.status, 'start run');
    if (typeof j?.run_id !== 'string') {
      throw new InfinallError('transient', 'start run returned no run_id', r.status);
    }
    return adopt(j.run_id);
  }

  // ---- events: GET /api/runs/{id}/events?after={seq} with resume loop ----

  /**
   * Consumes the SSE stream until run_end. onEvent receives
   *   { id, kind: 'text', text }            for JSON-string payloads
   *   { id, kind: 'control', event }        for JSON-object payloads
   * If the stream ends without run_end, reconnects with backoff from the
   * last seen id (the server replays everything after it).
   *
   * Stall tuning (measured live, see API-NOTES): an 11+ second gap with
   * zero events between thinking_start and the first delta is normal,
   * healthy event-silence on a live connection reaches ~88 s, and any
   * bytes at all mean the connection is alive — so the watchdog stays
   * at 120 s and resets on every chunk read, exactly like the web
   * app's. (In today's 199 measured reconnects the watchdog fired
   * once; drops are overwhelmingly clean stream ends — the server
   * cycles an eventless stream at ~27 s — so a shorter watchdog would
   * manufacture reconnects, not cure them.) onCursor({runId, lastId})
   * fires whenever the cursor advances (and once at the start), so a
   * caller can persist it and a replacement consumer can re-attach
   * later with `after`. onStall / onReconnect are liveness callbacks
   * for run logs; onReconnect receives the CONSECUTIVE failure count
   * (it restarts at 1 after any connection that advanced the cursor).
   *
   * Reconnects are fast (see reconnectDelayMs): the first resume is
   * immediate, consecutive failures escalate to a 3 s cap, and the
   * token is the cached one — no refresh happens on the reconnect
   * path; a 401 throws auth_dead as before.
   *
   * Throws InfinallError: 404 → run_gone; 401/403/429 → classified and
   * never retried; exhausted reconnects on 5xx → transient.
   */
  async streamEvents(runId, { onEvent, maxReconnects = 60, stallMs = 120000, after = 0, onCursor, onStall, onReconnect } = {}) {
    let lastId = after;
    let consecutive = 0;
    await onCursor?.({ runId, lastId });
    // One failed/ended connection: count it, enforce the
    // consecutive-failure budget, report it, wait the fast delay.
    // Returns false when the budget is exhausted (caller throws).
    const backoff = async () => {
      consecutive += 1;
      if (consecutive > maxReconnects) return false;
      await onReconnect?.(consecutive);
      const delay = reconnectDelayMs(consecutive);
      if (delay > 0) await sleep(delay);
      return true;
    };
    for (;;) {
      const token = await this.token();
      const url = `${this.base}${this.chatPath(`/runs/${encodeURIComponent(runId)}/events`)}?after=${lastId}`;
      const controller = new AbortController();
      let stallTimer = null;
      let stalled = false;
      const armStall = () => {
        clearTimeout(stallTimer);
        stallTimer = setTimeout(() => {
          stalled = true;
          controller.abort();
        }, stallMs);
      };
      let res;
      try {
        res = await fetch(url, {
          dispatcher: this.dispatcher,
          headers: {
            Cookie: this.cookieHeader(),
            'User-Agent': UA,
            Accept: 'text/event-stream',
            Authorization: `Bearer ${token}`,
          },
          signal: controller.signal,
        });
      } catch (e) {
        clearTimeout(stallTimer);
        if (!(await backoff())) {
          throw new InfinallError('transient', `events stream unreachable: ${e?.message ?? e}`);
        }
        continue;
      }
      if (res.status === 404) {
        clearTimeout(stallTimer);
        throw new InfinallError(
          'run_gone',
          'run gone (404): this run is no longer available — its reply cannot be recovered',
          404,
        );
      }
      if (res.status === 401 || res.status === 403 || res.status === 429) {
        clearTimeout(stallTimer);
        throw errorForStatus(res.status, 'events stream');
      }
      if (res.status !== 200 || !res.body) {
        clearTimeout(stallTimer);
        const status = res.status;
        await res.text().catch(() => '');
        if (!(await backoff())) throw errorForStatus(status, 'events stream');
        continue;
      }

      const idAtConnect = lastId;
      armStall();
      const reader = res.body.getReader();
      const decoder = new TextDecoder();
      let buffer = '';
      let runEnd = null;
      let sawDone = false;
      try {
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          armStall();
          buffer += decoder.decode(value, { stream: true });
          let idx;
          while ((idx = buffer.indexOf('\n\n')) >= 0) {
            const block = buffer.slice(0, idx);
            buffer = buffer.slice(idx + 2);
            let id = null;
            const dataLines = [];
            for (const line of block.split('\n')) {
              if (line.startsWith('id:')) id = Number(line.slice(3).trim());
              else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
            }
            const raw = dataLines.join('\n');
            if (raw === '[DONE]') {
              sawDone = true;
              continue;
            }
            if (!raw) continue;
            let parsed;
            try {
              parsed = JSON.parse(raw);
            } catch {
              continue;
            }
            if (typeof id === 'number' && Number.isFinite(id) && id !== lastId) {
              lastId = id;
              await onCursor?.({ runId, lastId });
            }
            if (typeof parsed === 'string') {
              await onEvent?.({ id, kind: 'text', text: parsed });
            } else if (parsed && typeof parsed === 'object') {
              await onEvent?.({ id, kind: 'control', event: parsed });
              if (parsed.type === 'run_end') runEnd = parsed;
            }
          }
        }
      } catch {
        // Aborted (stall) or dropped mid-stream: fall through to resume.
      } finally {
        clearTimeout(stallTimer);
        try {
          await reader.cancel();
        } catch {}
      }
      if (runEnd) return { runEnd, lastId };
      if (sawDone) return { runEnd: { type: 'run_end', status: 'done' }, lastId };
      if (stalled) await onStall?.({ runId, lastId });
      // A connection that advanced the cursor made real progress: the
      // next drop is a NEW outage, so its first resume is immediate
      // again and the consecutive budget restarts with it.
      if (lastId > idAtConnect) consecutive = 0;
      if (!(await backoff())) {
        throw new InfinallError(
          'transient',
          'event stream ended without run_end and reconnects were exhausted',
        );
      }
    }
  }

  /**
   * Consumes one run to run_end and accumulates the reply. Shared by
   * runReply (fresh send) and attachRun (re-attach to a run started by
   * an earlier, possibly dead, consumer — with `after`, only the events
   * after that cursor are accumulated).
   */
  async _consume(runId, { onText, onControl, onEvent, onCursor, onStall, onReconnect, after = 0, stallMs } = {}) {
    let content = '';
    let thinking = '';
    let todo = null;
    let context = null;
    let credits = null;
    const creditsEvents = [];
    let summary = null;
    let routedModel = null;
    const { runEnd, lastId } = await this.streamEvents(runId, {
      after,
      stallMs,
      onCursor,
      onStall,
      onReconnect,
      onEvent: async (ev) => {
        await onEvent?.(ev);
        if (ev.kind === 'text') {
          content += ev.text;
          await onText?.(ev.text, ev);
        } else {
          const e = ev.event;
          if (e.type === 'thinking' && typeof e.text === 'string') thinking += e.text;
          else if (e.type === 'todo') todo = e.items ?? e;
          else if (e.type === 'context') context = e;
          else if (e.type === 'credits') {
            creditsEvents.push(e);
            if (typeof e.used === 'number') credits = e.used;
          } else if (e.type === 'summary') {
            summary = { text: e.text, through: e.through, hash: e.hash };
          } else if (e.type === 'replace' && typeof e.find === 'string' && typeof e.with === 'string') {
            // In-place edit of already-streamed content; apply it to the
            // accumulated text so it matches the final stored message.
            const at = content.indexOf(e.find);
            if (at >= 0) content = content.slice(0, at) + e.with + content.slice(at + e.find.length);
          } else if (e.type === 'model') routedModel = e.model ?? null;
          await onControl?.(e, ev);
        }
      },
    });
    return {
      runId,
      content,
      thinking,
      todo,
      context,
      credits,
      creditsEvents,
      summary,
      routedModel,
      status: runEnd?.status ?? 'done',
      lastId,
    };
  }

  /**
   * Full round trip: start a run and consume it to run_end.
   * Callbacks: onText(text), onControl(event), onEvent(raw stream
   * event), onRunStart(runId), onCursor({runId, lastId}), onStall,
   * onReconnect. Returns the accumulated { content, thinking, status,
   * todo, context, credits, creditsEvents, summary, routedModel,
   * runId, lastId }.
   */
  async runReply({ conversationId, text, model, effort, summary, onText, onControl, onEvent, onRunStart, onCursor, onStall, onReconnect, stallMs, webSearch, attachments }) {
    const runId = await this.startRun({ conversationId, text, model, effort, summary, onRunStart, webSearch, attachments });
    return this._consume(runId, { onText, onControl, onEvent, onCursor, onStall, onReconnect, stallMs });
  }

  // ---- artifacts ----

  /**
   * Lists every artifact on the account: GET /api/artifacts returns
   * the artifact-bearing messages across conversations; the artifacts
   * are parsed out of message content (see extractArtifacts). Each
   * entry: {id, title, type, version, complete, conversationId, body,
   * chars}. Versions follow the app: per conversation and title, the
   * body's position among that title's bodies (1-based).
   */
  async listArtifacts() {
    const j = await this.apiGet(this.chatPath('/artifacts'));
    const messages = Array.isArray(j?.messages) ? j.messages : [];
    const byConversation = new Map();
    for (const m of messages) {
      const cid = m?.conversation_id ?? m?.conversationId ?? null;
      if (!byConversation.has(cid)) byConversation.set(cid, []);
      byConversation.get(cid).push(m);
    }
    const out = [];
    for (const [cid, msgs] of byConversation) {
      const bodiesById = new Map();
      const parsed = [];
      for (const m of msgs) {
        for (const a of extractArtifacts(messageText(m))) {
          if (!bodiesById.has(a.id)) bodiesById.set(a.id, []);
          bodiesById.get(a.id).push(a.body);
          parsed.push(a);
        }
      }
      for (const a of parsed) {
        const bodies = bodiesById.get(a.id);
        out.push({
          ...a,
          version: Math.max(1, bodies.indexOf(a.body) + 1),
          conversationId: cid,
          chars: a.body.length,
        });
      }
    }
    return out;
  }

  /** Finds one artifact by its id (a_<slug>) or exact title. */
  async getArtifact(idOrTitle) {
    const all = await this.listArtifacts();
    const found =
      all.find((a) => a.id === idOrTitle) ?? all.find((a) => a.title === idOrTitle);
    if (!found) {
      throw new InfinallError('not_found', `artifact not found: ${idOrTitle}`);
    }
    return found;
  }

  /**
   * Re-attach to a run that already exists (e.g. started by a harness
   * process that was killed mid-stream) and consume it to run_end.
   * With `after` set, only events after that cursor are accumulated.
   */
  async attachRun(runId, { onText, onControl, onEvent, onCursor, onStall, onReconnect, after = 0, stallMs } = {}) {
    return this._consume(runId, { onText, onControl, onEvent, onCursor, onStall, onReconnect, after, stallMs });
  }
}

export function messageText(m) {
  if (typeof m?.content === 'string') return m.content;
  if (typeof m?.text === 'string') return m.text;
  if (Array.isArray(m?.parts)) {
    return m.parts.map((p) => (typeof p === 'string' ? p : (p?.text ?? ''))).join('');
  }
  return '';
}
