/**
 * login.mjs — email-OTP login for Infinall (built 2026-12-06, at
 * the user's own idea: "you have my Gmail access and its login
 * needs my email and OTP on my Gmail — can't you build something
 * for that?").
 *
 * The flow (the web app's own, mapped from its bundles and proven
 * end-to-end in the cloud browser on 2026-12-06 — a hands-free
 * sign-in as the account email, code read from the Gmail tab,
 * accepted first try):
 *
 *   POST {base}/api/v1/auth/identify   {email}
 *        -> a 6-digit code is emailed; the response envelope's
 *           data carries the sessionId (the challenge handle a
 *           verify needs).
 *   POST {base}/api/v1/auth/verify     {sessionId, code}
 *        -> 200 + Set-Cookie: the fresh session (refresh_token…),
 *           which this module installs as the cookies file.
 *
 * The exact request contract was re-derived from the app's
 * production bundle on 2026-12-06 (see API-NOTES (j)): the
 * verify body is {sessionId, code} — NO email (an earlier build
 * sent one; four live verifies were refused 400) — and the web
 * client sends an X-Device-Id header (a persistent UUID) on
 * BOTH stages, with the origin's cookies riding along
 * (withCredentials). Stage 1 therefore mints a device id,
 * stores it — plus any cookies identify sets — in the pending
 * file, and stage 2 replays both, so the pair of requests
 * matches the browser's pair exactly. The one bundle element
 * not reproduced is the opportunistic x-aws-waf-token (it
 * needs the AWS WAF JS challenge in a real browser; the web
 * client itself omits it whenever the SDK yields none, and
 * identify answers without it).
 *
 * TWO DOORS, ONE RULE (measured 2026-12-06): the APP host's auth
 * endpoints were the flaky ones — the machine-side identify on
 * app.infinall.ai returned HTTP 504 (gateway timeout, no
 * sessionId) and /auth/methods 504'd too, while api.infinall.ai
 * answered cleanly throughout. So the API host is PRIMARY and the
 * app host is only a fallback for a door that never really
 * answered: a network failure (fetch threw / timed out) or a
 * gateway status (502/503/504 — the gateway speaking, not the
 * app). A REAL answer from the primary — success, a refusal
 * (400/401/422), a WAF block (403), a rate limit (429) — is final:
 * never fallen back from, never retried. One attempt per stage
 * per invocation; any denial, lockout or rate limit stops the
 * login cold and is reported by kind.
 *
 * OVERRIDE (INFINALL_LOGIN_HOST=api|app): pins BOTH stages to
 * that single host with the cross-host fallback disabled — a
 * clean single-host test of the hypothesis that verify must
 * happen on the same host the real app uses (the app identifies
 * on the APP host; every machine-side verify so far ran against
 * an API-host challenge and was refused). A challenge issued
 * under the override is recorded single-host in the pending
 * file, and stage 2 then honours the recorded host alone,
 * whatever the env says at verify time. Unset, everything
 * above is unchanged.
 *
 * The two stages are separate invocations by design (the code
 * has to be fetched from the mailbox in between):
 *   infinall login --email <addr>            stage 1: identify —
 *        requests the code and stores the pending challenge in
 *        <cookies>.login-pending.json (0600, deleted by stage 2
 *        whatever happens; a challenge is single-use and expires
 *        after 30 min).
 *   infinall login --code-stdin              stage 2: verify with
 *        the code piped on stdin — or --code-env <VAR> to read it
 *        from an environment variable. There is deliberately NO
 *        --code <value> flag: argv is world-visible in a process
 *        list. The code value is never printed, never logged and
 *        never written to any file by this module or its callers;
 *        it flows from the one-shot input into the verify call
 *        and nowhere else.
 *
 * On a successful verify the session cookies are merged into the
 * cookies file (existing entries keep their metadata; values are
 * replaced in place; the write is atomic — tmp + rename — at
 * 0600) and the session is PROVEN in-process with a real refresh
 * before success is reported.
 */
import { randomUUID } from 'node:crypto';
import { fetch, ProxyAgent } from 'undici';
import {
  chmodSync,
  readFileSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { InfinallClient, InfinallError } from './client.mjs';

const UA =
  'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36';

/** API host primary, app host fallback (the 504 evidence above). */
export const LOGIN_HOSTS = ['https://api.infinall.ai', 'https://app.infinall.ai'];
/** Door URLs by name — the INFINALL_LOGIN_HOST override values. */
export const LOGIN_HOST_URLS = { api: LOGIN_HOSTS[0], app: LOGIN_HOSTS[1] };

/**
 * The INFINALL_LOGIN_HOST override: 'api' | 'app' pins the
 * login to that ONE host (both stages, no cross-host fallback).
 * Unset/empty returns null — today's doors, unchanged. Any
 * other value is a caller error, reported before any request.
 */
export function loginHostOverride(env = process.env) {
  const v = env.INFINALL_LOGIN_HOST;
  if (!v) return null;
  const url = LOGIN_HOST_URLS[v];
  if (!url) {
    throw new InfinallError(
      'usage',
      `INFINALL_LOGIN_HOST must be "api" or "app" (got ${JSON.stringify(v)})`,
    );
  }
  return url;
}
/** A pending challenge older than this is dead; codes expire fast. */
export const PENDING_TTL_MS = 30 * 60 * 1000;
/** Statuses where the GATEWAY answered, not the app — fallback class. */
const GATEWAY_STATUSES = new Set([502, 503, 504]);

export function pendingPathFor(cookiesPath) {
  return `${cookiesPath}.login-pending.json`;
}

function isLocalBase(base) {
  try {
    const h = new URL(base).hostname;
    return h === '127.0.0.1' || h === 'localhost' || h === '::1';
  } catch {
    return false;
  }
}

function dispatcherFor(base) {
  return process.env.HTTPS_PROXY && !isLocalBase(base)
    ? new ProxyAgent(process.env.HTTPS_PROXY)
    : undefined;
}

function readJsonFile(path) {
  try {
    return JSON.parse(readFileSync(path, 'utf8'));
  } catch {
    return null;
  }
}

/** Atomic 0600 write (tmp in the same directory + rename). */
function writeJsonAtomic(path, obj) {
  const tmp = `${path}.tmp-${process.pid}`;
  writeFileSync(tmp, JSON.stringify(obj, null, 2), { mode: 0o600 });
  chmodSync(tmp, 0o600);
  renameSync(tmp, path);
  chmodSync(path, 0o600);
}

/**
 * Classify a REAL answer from an auth stage (network-class
 * failures never reach here — they fall back or exhaust first).
 * Every kind stops the login cold; nothing here is retried.
 */
function loginErrorForStatus(status, stage) {
  if (status === 429) {
    return new InfinallError(
      'rate_limited',
      `rate limited (429) during login ${stage}: stopping without retries`,
      429,
    );
  }
  if (status === 403) {
    return new InfinallError(
      'waf_block',
      `blocked (403) during login ${stage}: the request was refused — likely a WAF block`,
      403,
    );
  }
  if (status === 401 || status === 400 || status === 404 || status === 409 || status === 422) {
    return new InfinallError(
      'login_refused',
      `login refused (${status}) during ${stage}: the server rejected the attempt — stopping without retries`,
      status,
    );
  }
  return new InfinallError(
    'transient',
    `login ${stage} failed with status ${status}`,
    status,
  );
}

/**
 * POST one auth stage through the doors in order. Returns
 * { response, base, via } on a REAL answer (any status). Throws
 * only when every door failed network-class. Exactly one request
 * per door — no transport retries anywhere in the login.
 */
async function postAuthStage(stage, path, body, bases, fetchImpl, headers = {}) {
  let lastNetworkError = null;
  for (let i = 0; i < bases.length; i += 1) {
    const base = bases[i].replace(/\/+$/, '');
    const doFetch =
      fetchImpl ??
      ((url, options) => fetch(url, { dispatcher: dispatcherFor(base), ...options }));
    let r;
    try {
      r = await doFetch(`${base}${path}`, {
        method: 'POST',
        headers: {
          'User-Agent': UA,
          'Content-Type': 'application/json',
          Accept: 'application/json',
          Origin: 'https://app.infinall.ai',
          Referer: 'https://app.infinall.ai/',
          ...headers,
        },
        body: JSON.stringify(body),
        signal: AbortSignal.timeout(30000),
      });
    } catch (e) {
      // The door never answered (DNS/connect/timeout): fall
      // through to the next door; only the LAST door's failure
      // is the stage's result.
      lastNetworkError = e;
      continue;
    }
    if (GATEWAY_STATUSES.has(r.status) && i < bases.length - 1) {
      // The gateway spoke for a dead upstream — not a real
      // answer. Drain and try the next door.
      await r.text().catch(() => '');
      continue;
    }
    return { response: r, base, via: i === 0 ? 'primary' : 'fallback' };
  }
  throw new InfinallError(
    'transient',
    `login ${stage} unreachable on every door (network/gateway failure): ${lastNetworkError?.message ?? 'no response'}`,
  );
}

function sessionIdFrom(json) {
  const candidates = [
    json?.data?.sessionId,
    json?.sessionId,
    json?.data?.challengeId,
    json?.challengeId,
  ];
  for (const c of candidates) {
    if (typeof c === 'string' && c) return c;
  }
  return null;
}

/**
 * Stage 1 — identify: ask Infinall to email a code to `email`
 * and store the pending challenge beside the cookies file.
 * Returns { ok, stage: 'code_requested', via, host } — the
 * sessionId itself is NOT returned to the caller surface (it
 * lives only in the pending file). Doors: explicit `bases`
 * win; else the single INFINALL_LOGIN_HOST host when that
 * override is set; else LOGIN_HOSTS. A challenge issued on
 * the override host is recorded `singleHost` so stage 2
 * stays on the recorded host alone.
 */
export async function requestLoginCode({ email, cookiesPath, bases, fetchImpl } = {}) {
  if (!email || !String(email).includes('@')) {
    throw new InfinallError('usage', 'login needs an account email (--email or INFINALL_LOGIN_EMAIL)');
  }
  if (!cookiesPath) throw new InfinallError('usage', 'login needs a cookies path');
  const override = loginHostOverride();
  const doors = bases ?? (override ? [override] : LOGIN_HOSTS);
  const pinned = override !== null && doors.length === 1 && doors[0] === override;
  // The web client sends a persistent device id (its
  // localStorage UUID) on every auth request; the challenge is
  // issued in that device context, so one id is minted here
  // and replayed by stage 2 from the pending file.
  const deviceId = randomUUID();
  const { response, base, via } = await postAuthStage(
    'identify',
    '/api/v1/auth/identify',
    { email: String(email) },
    doors,
    fetchImpl,
    { 'X-Device-Id': deviceId },
  );
  const json = await response.json().catch(() => null);
  if (response.status < 200 || response.status >= 300) {
    throw loginErrorForStatus(response.status, 'identify');
  }
  const sessionId = sessionIdFrom(json);
  if (!sessionId) {
    throw new InfinallError(
      'transient',
      'identify answered success but returned no session id — the challenge cannot be completed',
      response.status,
    );
  }
  // Any cookies identify sets ride to verify in the browser
  // (withCredentials); capture them so stage 2 — a separate
  // process — can replay them exactly.
  const cookies = parseSetCookies(response);
  writeJsonAtomic(pendingPathFor(cookiesPath), {
    email: String(email),
    sessionId,
    base,
    deviceId,
    ...(cookies.length ? { cookies } : {}),
    ...(pinned ? { singleHost: true } : {}),
    requestedAt: new Date().toISOString(),
  });
  return { ok: true, stage: 'code_requested', via, host: new URL(base).hostname };
}

/** Parse Set-Cookie headers into bare {name, value} pairs. */
export function parseSetCookies(response) {
  let headers = [];
  try {
    headers = response.headers?.getSetCookie?.() ?? [];
  } catch {}
  if (!headers.length) {
    const raw = response.headers?.get?.('set-cookie');
    if (raw) headers = [raw];
  }
  const pairs = [];
  for (const header of headers) {
    const pair = String(header).split(';', 1)[0];
    const eq = pair.indexOf('=');
    if (eq <= 0) continue;
    const name = pair.slice(0, eq).trim();
    const value = pair.slice(eq + 1).trim();
    if (name && value) pairs.push({ name, value });
  }
  return pairs;
}

/**
 * Merge session cookies into the cookies file: an existing entry
 * keeps its export metadata and only its value is replaced; a
 * new name is appended in Cookie-Editor shape. Atomic, 0600.
 * Returns the installed cookie NAMES (never values).
 */
export function installSessionCookies(cookiesPath, pairs, domain = 'app.infinall.ai') {
  const jar = readJsonFile(cookiesPath);
  const out = Array.isArray(jar) ? jar : [];
  for (const { name, value } of pairs) {
    const entry = out.find((c) => c.name === name);
    if (entry) {
      entry.value = value;
    } else {
      out.push({
        domain,
        hostOnly: true,
        httpOnly: name === 'refresh_token',
        name,
        path: '/',
        sameSite: 'lax',
        secure: true,
        session: false,
        storeId: '0',
        value,
      });
    }
  }
  writeJsonAtomic(cookiesPath, out);
  return pairs.map((p) => p.name);
}

/**
 * Stage 2 — verify: submit the one-shot code against the pending
 * challenge, install the session it sets, and prove the session
 * with a real refresh. The pending file is deleted on EVERY
 * outcome — a challenge is single-use. The code is used in the
 * verify call only; it appears in no return value, log or file.
 * `bases` defaults to the identify door first (the challenge
 * lives where it was issued), then the remaining login doors —
 * unless the challenge was issued single-host (the
 * INFINALL_LOGIN_HOST override), in which case the recorded
 * host is the ONLY door, whatever the env or `bases` says now.
 */
export async function completeLogin({ code, cookiesPath, bases, fetchImpl } = {}) {
  if (!cookiesPath) throw new InfinallError('usage', 'login needs a cookies path');
  const pendingPath = pendingPathFor(cookiesPath);
  const pending = readJsonFile(pendingPath);
  if (!pending?.sessionId || !pending?.email) {
    throw new InfinallError(
      'login_no_pending',
      'no pending login challenge — request a code first (infinall login --email <addr>)',
    );
  }
  const finish = (fn) => {
    try {
      rmSync(pendingPath, { force: true });
    } catch {}
    return fn();
  };
  const requestedAt = Date.parse(pending.requestedAt ?? '');
  if (!Number.isFinite(requestedAt) || Date.now() - requestedAt > PENDING_TTL_MS) {
    return finish(() => {
      throw new InfinallError(
        'login_expired',
        'the pending login challenge has expired — request a fresh code',
      );
    });
  }
  const cleanCode = String(code ?? '').trim();
  if (!cleanCode) {
    // A caller error, not a spent challenge: keep the pending
    // file so the real code can still be supplied.
    throw new InfinallError('usage', 'login verify needs the one-time code (--code-stdin or --code-env)');
  }
  const doors = pending.singleHost
    ? [pending.base]
    : (bases ?? [pending.base, ...LOGIN_HOSTS.filter((h) => h !== pending.base)]);
  // The bundle's verify contract, exactly: body {sessionId,
  // code} (no email — the challenge handle already names the
  // account), the SAME X-Device-Id identify was issued under,
  // and the cookies identify set, replayed from the pending
  // file (the browser sends them automatically; a fresh
  // process must carry them itself).
  const verifyHeaders = {};
  if (pending.deviceId) verifyHeaders['X-Device-Id'] = pending.deviceId;
  if (Array.isArray(pending.cookies) && pending.cookies.length) {
    verifyHeaders.Cookie = pending.cookies.map((c) => `${c.name}=${c.value}`).join('; ');
  }
  let outcome;
  try {
    outcome = await postAuthStage(
      'verify',
      '/api/v1/auth/verify',
      { sessionId: pending.sessionId, code: cleanCode },
      doors,
      fetchImpl,
      verifyHeaders,
    );
  } catch (e) {
    return finish(() => {
      throw e;
    });
  }
  const { response, base, via } = outcome;
  if (response.status < 200 || response.status >= 300) {
    const err = loginErrorForStatus(response.status, 'verify');
    await response.text().catch(() => '');
    return finish(() => {
      throw err;
    });
  }
  const pairs = parseSetCookies(response);
  await response.text().catch(() => '');
  if (!pairs.some((p) => p.name === 'refresh_token')) {
    return finish(() => {
      throw new InfinallError(
        'transient',
        'verify answered success but set no session cookie — nothing was installed',
        response.status,
      );
    });
  }
  const installed = finish(() =>
    installSessionCookies(cookiesPath, pairs, new URL(base).hostname),
  );
  // Prove it before reporting success: a real refresh against the
  // door that verified, with the freshly installed jar (the
  // refresh also persists the rotated token back, as always).
  const client = new InfinallClient({ baseUrl: base, cookiesPath });
  try {
    await client.refresh();
  } catch (e) {
    throw new InfinallError(
      e?.kind ?? 'transient',
      `login installed the session but the proof refresh failed: ${e?.message ?? e}`,
      e?.status ?? null,
    );
  }
  return { ok: true, stage: 'verified', via, host: new URL(base).hostname, cookiesInstalled: installed };
}
