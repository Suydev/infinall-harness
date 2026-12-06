#!/usr/bin/env node
/**
 * infinall — agent-native CLI for Infinall (app.infinall.ai), CLI-Anything style.
 *
 * What this is: the durable combination of API Anything (session import +
 * endpoint discovery) with a small harness CLI. API Anything's `login
 * --cookies` imported the user's session, and its learn-by-traffic method
 * identified the chat API; the browser capture tier cannot run on this VM
 * (Chromium cannot traverse the egress proxy), so the learned operations
 * live here as direct tier-1 HTTP calls (undici + the egress proxy — the
 * same transport API Anything tier 1 uses).
 *
 * Learned API (api.infinall.ai, base /api/v1):
 *   POST /api/v1/auth/refresh            cookie: refresh_token -> { data: { accessToken } }
 *                                        (ROTATES the refresh_token cookie: the new value
 *                                         arrives in the response's Set-Cookie headers.
 *                                         The exported copy went stale on 2026-12-06
 *                                         precisely because the web app refreshed and
 *                                         rotated it. This CLI now persists the rotated
 *                                         token back into the cookies file after every
 *                                         successful refresh, so a CLI-only session is
 *                                         self-sustaining. Values are never printed.)
 *   GET  /api/v1/chat/api/conversations           Bearer -> { conversations: [...] }
 *   GET  /api/v1/chat/api/conversations/{id}      Bearer -> { id, title, updatedAt,
 *                                        messages: [...], docs, projectId, brandBrainId }
 *
 * Reads retry transient network errors and 5xx responses with backoff
 * (3 attempts); 401 and other 4xx are never retried.
 *
 * Send/stream protocol (discovered from the web bundles 2026-12-06):
 * POST /api/chat (FormData) -> { run_id }, then SSE
 * GET /api/runs/{id}/events?after={seq}. Full notes: API-NOTES.md.
 * The send path (send/runs/stop), the OpenAI shim (serve) and the
 * harness runner (harness.mjs) are BUILT and verified offline against
 * stub.mjs (test/run-all.mjs, 25/25). The send path is also verified
 * LIVE (2026-12-06, fresh cookie export): a streamed Fable reply on a
 * new conversation, terminated by run_end; the live send POST answers
 * 201 Created, which the client accepts. Shim + harness live runs and
 * the MCP server (design (c) in API-NOTES.md) are still outstanding.
 *
 * The cookie values are read from the cookies file at runtime, kept in
 * memory only, and never printed. The access token is never printed either.
 *
 * Usage:
 *   infinall auth [--host api|app]
 *   infinall login --email <addr>            request an email-OTP code
 *                    (stage 1: identify; stores the pending challenge)
 *   infinall login --code-stdin              verify with the code piped
 *   infinall login --code-env <VAR>          on stdin / read from $VAR
 *                    (stage 2: installs the session as the cookies
 *                    file and proves it; the code is never printed)
 *   infinall list [--host api|app] [--limit n]
 *   infinall read <conversation-id> [--host api|app] [--out <file>] [--full]
 *   infinall messages <conversation-id> [--out <file>]   full texts, in order
 *   infinall thinking <conversation-id> [--index n] [--summary] [--out <file>]
 *   infinall state <conversation-id> [--poll <seconds, default 5>]
 *   infinall send <conversation-id> --text "…" [--model id] [--effort medium]
 *                    [--attach <file>]… [--json] [--log <file>]
 *                                        stream a reply (true SSE);
 *                                        attachments ride the send POST
 *   infinall runs                              live-run registry
 *   infinall stop <run-id>                     stop a generation
 *   infinall artifacts                         list artifacts (parsed from
 *                                        artifact-bearing messages)
 *   infinall artifacts-get <id> [--out f]      download an artifact's body
 *   infinall serve [--port 8787]               OpenAI-compatible shim (localhost)
 * Global: --cookies <file> (default ~/.infinall/cookies.json)
 *         --base-url <url> (or INFINALL_BASE_URL) — point at a stub/local API
 * Output is JSON on stdout (messages/thinking print readable text). Exit 0/1.
 *
 * Payload facts (verified against a real conversation):
 *   messages carry: role, content (complete text, code blocks intact),
 *   thinking (full reasoning string), thinkingParts [{at,text,after}],
 *   thinkingEffort, activity {items, startedAt}, todo [{text,status}],
 *   error (boolean), routedModel, context, versions (on edited user msgs).
 *   There are NO per-message timestamps or status fields; generation state
 *   is read from the conversation's updatedAt, the last message's todo
 *   statuses, and poll stability (see the state command).
 */
import { fetch, ProxyAgent } from 'undici';
import { appendFileSync, chmodSync, readFileSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { InfinallClient, prepareAttachments } from './client.mjs';
import { completeLogin, requestLoginCode, LOGIN_HOSTS, loginHostOverride } from './login.mjs';
import { analyzeLog, renderTimings } from './timings.mjs';

const HOSTS = {
  api: 'https://api.infinall.ai',
  app: 'https://app.infinall.ai',
};
const UA =
  'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/140.0.0.0 Safari/537.36';
const TIMEOUT_MS = 30000;

function parseArgs(argv) {
  const args = { _: [] };
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a.startsWith('--')) {
      const key = a.slice(2);
      if (key === 'full' || key === 'summary' || key === 'json' || key === 'request-code' || key === 'code-stdin') args[key] = true;
      else if (key === 'attach') (args.attach ??= []).push(argv[(i += 1)]);
      else args[key] = argv[(i += 1)];
    } else args._.push(a);
  }
  return args;
}

function fail(error, extra = {}) {
  console.log(JSON.stringify({ ok: false, error, ...extra }, null, 2));
  process.exit(1);
}

const args = parseArgs(process.argv.slice(2));
const cmd = args._[0];
const hostName = args.host ?? 'api';
const baseOverride = args['base-url'] ?? process.env.INFINALL_BASE_URL;
const base = baseOverride ? baseOverride.replace(/\/+$/, '') : HOSTS[hostName];
if (!base) fail(`unknown --host ${hostName} (use api or app)`);
const cookiesPath =
  args.cookies ?? join(homedir(), '.infinall/cookies.json');

const baseIsLocal = (() => {
  try {
    const h = new URL(base).hostname;
    return h === '127.0.0.1' || h === 'localhost' || h === '::1';
  } catch {
    return false;
  }
})();
const dispatcher =
  process.env.HTTPS_PROXY && !baseIsLocal
    ? new ProxyAgent(process.env.HTTPS_PROXY)
    : undefined;

// The cookie jar is loaded once and kept in memory. Refresh ROTATES the
// refresh_token: the replacement arrives in the refresh response's
// Set-Cookie headers. persistRotatedCookies() writes the new value back
// into the cookies file (same Cookie-Editor JSON format, 0600 perms), so
// the file never goes stale while the CLI is the only client. Cookie
// values are never printed or logged anywhere.
let cookieJar = null;

function loadCookies() {
  if (cookieJar !== null) return cookieJar;
  try {
    cookieJar = JSON.parse(readFileSync(cookiesPath, 'utf8'));
  } catch {
    fail(`cannot read cookies file ${cookiesPath}`);
  }
  if (!Array.isArray(cookieJar)) fail(`cookies file ${cookiesPath} is not a JSON array`);
  return cookieJar;
}

function cookieHeader() {
  return loadCookies()
    .map((c) => `${c.name}=${c.value}`)
    .join('; ');
}

function persistRotatedCookies(response) {
  let setCookies = [];
  try {
    setCookies = response.headers.getSetCookie?.() ?? [];
  } catch {}
  if (!setCookies.length) {
    const raw = response.headers.get('set-cookie');
    if (raw) setCookies = [raw];
  }
  if (!setCookies.length) return;
  const jar = loadCookies();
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
    }
  }
  if (!changed) return;
  try {
    writeFileSync(cookiesPath, JSON.stringify(jar, null, 2), { mode: 0o600 });
    chmodSync(cookiesPath, 0o600);
  } catch {
    // A failed write-back must not fail the read that succeeded; the
    // in-memory jar is already updated for this process. The stale file
    // will surface as a 401 on a later run, which is reported cleanly.
  }
}

// Retry transient failures only: network errors and 5xx responses,
// with backoff. 401 (stale session) and other 4xx return immediately —
// retrying them cannot help and would hammer a dead token.
const RETRY_DELAYS_MS = [600, 1500];

async function fetchWithRetry(url, options) {
  let lastError = null;
  for (let attempt = 0; attempt <= RETRY_DELAYS_MS.length; attempt += 1) {
    if (attempt > 0) {
      await new Promise((r) => setTimeout(r, RETRY_DELAYS_MS[attempt - 1]));
    }
    try {
      const r = await fetch(url, options);
      if (r.status >= 500 && attempt < RETRY_DELAYS_MS.length) {
        // Drain the body so the connection can be reused, then retry.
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

// Error taxonomy (mirrors client.mjs): every failure carries a plain
// message plus a `kind` — auth_dead (401: fresh cookie export needed),
// waf_block (403), rate_limited (429: never retried), transient (5xx),
// not_found (404), run_gone (404 on a run's events, from client.mjs).
function kindForStatus(status) {
  if (status === 401) return 'auth_dead';
  if (status === 403) return 'waf_block';
  if (status === 429) return 'rate_limited';
  if (status === 404) return 'not_found';
  if (status >= 500) return 'transient';
  return 'http_error';
}

function statusMessage(status, what) {
  switch (kindForStatus(status)) {
    case 'auth_dead':
      return 'auth dead (401): the Infinall session has expired — a fresh cookie export is needed';
    case 'waf_block':
      return `blocked (403) while ${what}: the request was refused — likely a WAF block`;
    case 'rate_limited':
      return `rate limited (429) while ${what}: stopping without retries`;
    case 'transient':
      return `transient server error (${status}) while ${what}`;
    case 'not_found':
      return `not found (404) while ${what}`;
    default:
      return `request failed (${status}) while ${what}`;
  }
}

async function refresh() {
  const r = await fetchWithRetry(`${base}/api/v1/auth/refresh`, {
    method: 'POST',
    dispatcher,
    headers: {
      Cookie: cookieHeader(),
      'User-Agent': UA,
      'Content-Type': 'application/json',
      Accept: 'application/json',
      Origin: 'https://app.infinall.ai',
      Referer: 'https://app.infinall.ai/chat',
    },
    body: '{}',
    signal: AbortSignal.timeout(TIMEOUT_MS),
  });
  persistRotatedCookies(r);
  const j = await r.json().catch(() => null);
  const token = j?.data?.accessToken;
  if (r.status !== 200 || typeof token !== 'string') {
    fail(statusMessage(r.status, 'auth refresh'), {
      status: r.status,
      kind: kindForStatus(r.status),
    });
  }
  return token;
}

async function apiGet(token, path) {
  const r = await fetchWithRetry(`${base}${path}`, {
    dispatcher,
    headers: {
      Cookie: cookieHeader(),
      'User-Agent': UA,
      Accept: 'application/json',
      Authorization: `Bearer ${token}`,
    },
    signal: AbortSignal.timeout(TIMEOUT_MS),
  });
  const text = await r.text();
  let json = null;
  try {
    json = JSON.parse(text);
  } catch {}
  if (r.status !== 200 || json === null) {
    fail(statusMessage(r.status, `GET ${path}`), {
      status: r.status,
      kind: kindForStatus(r.status),
    });
  }
  return json;
}

function messageText(m) {
  if (typeof m?.content === 'string') return m.content;
  if (typeof m?.text === 'string') return m.text;
  if (Array.isArray(m?.parts)) {
    return m.parts
      .map((p) => (typeof p === 'string' ? p : (p?.text ?? '')))
      .join('');
  }
  return '';
}

async function getConversation(id) {
  const token = await refresh();
  const j = await apiGet(
    token,
    `/api/v1/chat/api/conversations/${encodeURIComponent(id)}`,
  );
  return { ...j, messages: Array.isArray(j.messages) ? j.messages : [] };
}

function stateSnapshot(j) {
  const messages = j.messages;
  const last = messages[messages.length - 1] ?? {};
  // The newest message that carries each signal wins: Fable's todo list and
  // activity log ride on the generation's own messages, not always the last.
  let todo = null;
  let todoIndex = null;
  let activityStartedAt = null;
  for (let i = messages.length - 1; i >= 0; i -= 1) {
    const m = messages[i];
    if (todo === null && Array.isArray(m.todo)) {
      todo = m.todo;
      todoIndex = i;
    }
    if (activityStartedAt === null && m.activity?.startedAt) {
      activityStartedAt = m.activity.startedAt;
    }
    if (todo !== null && activityStartedAt !== null) break;
  }
  return {
    updatedAt: j.updatedAt ?? null,
    updatedAtISO: j.updatedAt ? new Date(j.updatedAt).toISOString() : null,
    messageCount: messages.length,
    lastMessage: {
      index: messages.length - 1,
      role: last.role ?? null,
      contentChars: messageText(last).length,
      hasThinking: typeof last.thinking === 'string',
      error: last.error ?? null,
    },
    lastActivityStartedAt: activityStartedAt,
    todo:
      todo === null
        ? null
        : {
            fromMessage: todoIndex,
            total: todo.length,
            done: todo.filter((t) => /done|complete/i.test(t.status ?? ''))
              .length,
            items: todo.map((t) => ({ text: t.text, status: t.status })),
          },
  };
}

try {
  if (cmd === 'timings') {
    // Local-only view over a harness JSONL log: no session, no network.
    const logFile = args._[1];
    if (!logFile) fail('usage: infinall timings <log.jsonl> [--json]');
    const analysis = analyzeLog(readFileSync(logFile, 'utf8'));
    if (args.json) console.log(JSON.stringify({ ok: true, log: logFile, ...analysis }, null, 2));
    else console.log(renderTimings(analysis, logFile));
  } else if (cmd === 'login') {
    // Email-OTP login (login.mjs). Two stages, separate
    // invocations: --request-code (or no code input) runs
    // identify and stores the pending challenge; supplying the
    // code (--code-stdin, or --code-env <VAR>) runs verify,
    // installs the session as the cookies file and proves it
    // with a refresh. The code value is never printed. Doors:
    // --base-url pins a single door (tests); INFINALL_LOGIN_HOST
    // (api|app) pins the login to that one host with no
    // cross-host fallback; otherwise the API host is primary
    // and the app host the network-failure fallback (--host
    // app flips the order). Stage 2 ignores all of this and
    // follows the host recorded in the pending challenge.
    const hostPin = loginHostOverride();
    const loginBases = baseOverride
      ? [base]
      : hostPin
        ? [hostPin]
        : hostName === 'app'
          ? [HOSTS.app, HOSTS.api]
          : [...LOGIN_HOSTS];
    let code = null;
    if (args['code-stdin']) {
      const raw = readFileSync(0, 'utf8');
      code = raw.match(/\d{4,8}/)?.[0] ?? raw.trim();
    } else if (args['code-env']) {
      code = process.env[args['code-env']] ?? null;
    }
    if (args['request-code'] || !code) {
      const email = args.email ?? process.env.INFINALL_LOGIN_EMAIL;
      if (!email) {
        fail('usage: infinall login --email <addr> [--request-code] | infinall login --code-stdin | infinall login --code-env <VAR>');
      }
      const res = await requestLoginCode({ email, cookiesPath, bases: loginBases });
      console.log(JSON.stringify({ ok: true, ...res }, null, 2));
    } else {
      const res = await completeLogin({
        code,
        cookiesPath,
        // --base-url pins the verify door too (tests); otherwise
        // completeLogin defaults to the identify door first.
        bases: baseOverride ? loginBases : undefined,
      });
      console.log(JSON.stringify({ ok: true, ...res }, null, 2));
    }
  } else if (cmd === 'auth') {
    const token = await refresh();
    console.log(
      JSON.stringify(
        { ok: true, host: hostName, accessTokenLength: token.length },
        null,
        2,
      ),
    );
  } else if (cmd === 'list') {
    const token = await refresh();
    const j = await apiGet(token, '/api/v1/chat/api/conversations');
    const convs = Array.isArray(j) ? j : (j.conversations ?? []);
    const limit = args.limit ? Number(args.limit) : convs.length;
    console.log(
      JSON.stringify(
        {
          ok: true,
          host: hostName,
          count: convs.length,
          conversations: convs.slice(0, limit).map((c) => ({
            id: c.id,
            title: c.title ?? null,
            updatedAt: c.updatedAt ?? null,
            messages: Array.isArray(c.messages) ? c.messages.length : null,
          })),
        },
        null,
        2,
      ),
    );
  } else if (cmd === 'read' || cmd === 'messages' || cmd === 'thinking' || cmd === 'state') {
    const id = args._[1];
    if (!id) fail(`usage: infinall ${cmd} <conversation-id> [options]`);
    const j = await getConversation(id);
    const messages = j.messages;

    if (cmd === 'read') {
      if (args.out) writeFileSync(args.out, JSON.stringify(j, null, 2));
      console.log(
        JSON.stringify(
          {
            ok: true,
            host: hostName,
            id: j.id,
            title: j.title ?? null,
            updatedAt: j.updatedAt ?? null,
            messageCount: messages.length,
            totalChars: messages.reduce((n, m) => n + messageText(m).length, 0),
            roles: messages.map((m) => m.role ?? m.sender ?? 'unknown'),
            savedTo: args.out ?? null,
          },
          null,
          2,
        ),
      );
      if (args.full) {
        for (const [i, m] of messages.entries()) {
          console.log(`\n===== [${i}] ${m.role ?? 'unknown'} =====\n${messageText(m)}`);
        }
      }
    } else if (cmd === 'messages') {
      if (args.out) writeFileSync(args.out, JSON.stringify(j, null, 2));
      for (const [i, m] of messages.entries()) {
        console.log(`\n===== [${i}] ${m.role ?? 'unknown'} =====\n${messageText(m)}`);
      }
    } else if (cmd === 'thinking') {
      const withThinking = messages
        .map((m, i) => ({ m, i }))
        .filter(({ m }) => typeof m.thinking === 'string');
      if (args.out) {
        writeFileSync(
          args.out,
          JSON.stringify(
            withThinking.map(({ m, i }) => ({
              index: i,
              role: m.role,
              thinkingEffort: m.thinkingEffort ?? null,
              thinking: m.thinking,
              thinkingParts: m.thinkingParts ?? null,
            })),
            null,
            2,
          ),
        );
      }
      const only =
        args.index !== undefined
          ? withThinking.filter(({ i }) => i === Number(args.index))
          : withThinking;
      console.log(
        JSON.stringify(
          {
            ok: true,
            host: hostName,
            id: j.id,
            messagesWithThinking: withThinking.length,
            savedTo: args.out ?? null,
            entries: only.map(({ m, i }) => ({
              index: i,
              thinkingEffort: m.thinkingEffort ?? null,
              thinkingChars: m.thinking.length,
              thinkingParts: Array.isArray(m.thinkingParts)
                ? m.thinkingParts.length
                : 0,
            })),
          },
          null,
          2,
        ),
      );
      if (!args.summary) {
        for (const { m, i } of only) {
          console.log(`\n===== thinking [${i}] effort=${m.thinkingEffort ?? '-'} =====\n${m.thinking}`);
        }
      }
    } else if (cmd === 'state') {
      const pollSeconds = args.poll !== undefined ? Number(args.poll) : 5;
      const first = stateSnapshot(j);
      let verdict = 'single sample — rerun with --poll to compare';
      let second = null;
      if (pollSeconds > 0) {
        await new Promise((r) => setTimeout(r, pollSeconds * 1000));
        second = stateSnapshot(await getConversation(id));
        const changed =
          second.updatedAt !== first.updatedAt ||
          second.messageCount !== first.messageCount ||
          second.lastMessage.contentChars !== first.lastMessage.contentChars;
        verdict = changed
          ? 'WRITING — the conversation changed between polls'
          : 'STABLE — nothing changed between polls; generation appears finished';
      }
      console.log(
        JSON.stringify(
          { ok: true, host: hostName, id: j.id, verdict, first, second },
          null,
          2,
        ),
      );
    }
  } else if (cmd === 'send' || cmd === 'runs' || cmd === 'stop' || cmd === 'serve' || cmd === 'artifacts' || cmd === 'artifacts-get') {
    const client = new InfinallClient({ baseUrl: base, cookiesPath });
    if (cmd === 'artifacts') {
      const all = await client.listArtifacts();
      console.log(
        JSON.stringify(
          {
            ok: true,
            base,
            count: all.length,
            artifacts: all.map(({ body, ...rest }) => rest),
          },
          null,
          2,
        ),
      );
    } else if (cmd === 'artifacts-get') {
      const id = args._[1];
      if (!id) fail('usage: infinall artifacts-get <artifact-id> [--out <file>]');
      const art = await client.getArtifact(id);
      const MEDIA_TYPES = new Set(['image', 'video', 'audio']);
      const EXT_BY_TYPE = { doc: '.md', html: '.html', slides: '.html', visual: '.md' };
      const slug = art.id.replace(/^a_/, '');
      let savedTo;
      let bytes;
      if (MEDIA_TYPES.has(art.type) && /^https?:\/\//.test(art.body.trim())) {
        // Media artifacts carry a URL as their body (bundle behaviour);
        // fetch the bytes it points at. Unverified live — this account
        // currently has no artifacts at all.
        const mediaRes = await fetch(art.body.trim(), { dispatcher });
        if (!mediaRes.ok) {
          fail(`artifact media download failed (${mediaRes.status}) for ${art.body.trim()}`);
        }
        const buf = Buffer.from(await mediaRes.arrayBuffer());
        savedTo = args.out ?? `${slug}${EXT_BY_TYPE[art.type] ?? '.bin'}`;
        writeFileSync(savedTo, buf);
        bytes = buf.length;
      } else {
        savedTo = args.out ?? `${slug}${EXT_BY_TYPE[art.type] ?? '.md'}`;
        writeFileSync(savedTo, art.body);
        bytes = Buffer.byteLength(art.body);
      }
      console.log(
        JSON.stringify(
          {
            ok: true,
            base,
            id: art.id,
            title: art.title,
            type: art.type,
            version: art.version,
            complete: art.complete,
            conversationId: art.conversationId,
            savedTo,
            bytes,
          },
          null,
          2,
        ),
      );
    } else if (cmd === 'runs') {
      const runs = await client.listRuns();
      console.log(JSON.stringify({ ok: true, base, count: runs.length, runs }, null, 2));
    } else if (cmd === 'stop') {
      const runId = args._[1];
      if (!runId) fail('usage: infinall stop <run-id>');
      await client.stopRun(runId);
      console.log(JSON.stringify({ ok: true, stopped: runId }, null, 2));
    } else if (cmd === 'send') {
      const conversationId = args._[1];
      if (!conversationId || !args.text) {
        fail('usage: infinall send <conversation-id> --text "…" [--model id] [--effort medium] [--attach <file>]… [--json] [--log <file>]');
      }
      if (args.log) writeFileSync(args.log, '');
      const logLine = (entry) => {
        if (args.log) {
          appendFileSync(args.log, JSON.stringify({ t: new Date().toISOString(), ...entry }) + '\n');
        }
      };
      // Attachments are validated (type/size, the app's own rules)
      // before the send; a refusal throws kind attach_refused.
      const attachments = prepareAttachments((args.attach ?? []).map((path) => ({ path })));
      if (attachments.length) {
        const meta = attachments.map(({ id, kind, name, size }) => ({ id, kind, name, size }));
        logLine({ kind: 'attachments', files: meta });
        if (!args.json) {
          process.stderr.write(JSON.stringify({ kind: 'attachments', files: meta }) + '\n');
        }
      }
      const result = await client.runReply({
        conversationId,
        text: args.text,
        model: args.model ?? 'claude-fable-5-2',
        effort: args.effort ?? 'medium',
        attachments: attachments.map(({ id, kind, name, type, data }) => ({ id, kind, name, type, data })),
        onText: (text) => {
          logLine({ kind: 'text', text });
          if (!args.json) process.stdout.write(text);
        },
        onControl: (event) => {
          logLine({ kind: 'control', event });
          if (!args.json) {
            process.stderr.write(JSON.stringify({ kind: 'control', event }) + '\n');
          }
        },
      });
      logLine({ kind: 'run_end', status: result.status, runId: result.runId });
      if (args.json) {
        console.log(
          JSON.stringify(
            {
              ok: true,
              base,
              ...result,
              attachments: attachments.map(({ id, kind, name, size }) => ({ id, kind, name, size })),
            },
            null,
            2,
          ),
        );
      } else {
        process.stdout.write('\n');
        process.stderr.write(
          JSON.stringify({ kind: 'done', status: result.status, runId: result.runId }) + '\n',
        );
      }
    } else if (cmd === 'serve') {
      const port = args.port ? Number(args.port) : 8787;
      const MODEL_MAP = {
        'fable-5.2': 'claude-fable-5-2',
        'claude-fable-5-2': 'claude-fable-5-2',
        'claude-opus-5-5': 'claude-opus-5-5',
        'claude-sonnet-5-5': 'claude-sonnet-5-5',
      };
      const server = createServer(async (req, res) => {
        const url = new URL(req.url, 'http://127.0.0.1');
        const sendJson = (status, obj) => {
          res.writeHead(status, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(obj));
        };
        try {
          if (req.method === 'GET' && url.pathname === '/v1/models') {
            return sendJson(200, {
              object: 'list',
              data: Object.keys(MODEL_MAP).map((id) => ({
                id,
                object: 'model',
                created: 0,
                owned_by: 'infinall',
              })),
            });
          }
          if (req.method === 'POST' && url.pathname === '/v1/chat/completions') {
            const chunks = [];
            for await (const c of req) chunks.push(c);
            const body = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}');
            const messages = Array.isArray(body.messages) ? body.messages : [];
            const lastUser = [...messages].reverse().find((m) => m.role === 'user');
            if (!lastUser) {
              return sendJson(400, { error: { message: 'no user message', type: 'invalid_request_error' } });
            }
            const model = MODEL_MAP[body.model] ?? 'claude-fable-5-2';
            const conversationId =
              req.headers['x-infinall-conversation'] ||
              body.user ||
              `shim-${Date.now()}-${Math.floor(Math.random() * 1e6)}`;
            const prior = messages.slice(0, messages.lastIndexOf(lastUser));
            const history = prior
              .filter((m) => typeof m.content === 'string' && m.content.length > 0)
              .map((m) => ({ role: m.role, content: m.content, pinned: false }));
            const runId = await client.startRun({
              conversationId,
              text: lastUser.content,
              model,
              effort: 'medium',
              history,
              userSeq: messages.length - 1,
            });
            const completionId = `chatcmpl-${runId}`;
            const created = Math.floor(Date.now() / 1000);
            if (body.stream) {
              res.writeHead(200, {
                'Content-Type': 'text/event-stream',
                'Cache-Control': 'no-cache',
                Connection: 'keep-alive',
              });
              const chunk = (delta, finish = null) =>
                `data: ${JSON.stringify({
                  id: completionId,
                  object: 'chat.completion.chunk',
                  created,
                  model: body.model ?? 'fable-5.2',
                  choices: [{ index: 0, delta, finish_reason: finish }],
                })}\n\n`;
              res.write(chunk({ role: 'assistant' }));
              let status = 'done';
              await client.streamEvents(runId, {
                onEvent: async (ev) => {
                  if (ev.kind === 'text') res.write(chunk({ content: ev.text }));
                  else if (ev.event?.type === 'thinking' && typeof ev.event.text === 'string') {
                    res.write(chunk({ reasoning_content: ev.event.text }));
                  }
                },
              }).then(({ runEnd }) => {
                status = runEnd?.status ?? 'done';
              });
              res.write(chunk({}, status === 'interrupted' ? 'stop' : 'stop'));
              return res.end('data: [DONE]\n\n');
            }
            let content = '';
            let credits = null;
            const { runEnd } = await client.streamEvents(runId, {
              onEvent: async (ev) => {
                if (ev.kind === 'text') content += ev.text;
                else if (ev.event?.type === 'credits') credits = ev.event.used ?? null;
              },
            });
            if (runEnd?.status === 'error') {
              return sendJson(502, { error: { message: 'upstream generation error', type: 'upstream_error' } });
            }
            return sendJson(200, {
              id: completionId,
              object: 'chat.completion',
              created,
              model: body.model ?? 'fable-5.2',
              choices: [
                {
                  index: 0,
                  message: { role: 'assistant', content },
                  finish_reason: 'stop',
                },
              ],
              ...(typeof credits === 'number'
                ? { usage: { prompt_tokens: 0, completion_tokens: 0, total_tokens: 0, credits_used: credits } }
                : {}),
            });
          }
          return sendJson(404, { error: { message: 'not found', type: 'invalid_request_error' } });
        } catch (e) {
          if (!res.headersSent) {
            return sendJson(502, { error: { message: String(e?.message ?? e), type: 'upstream_error' } });
          }
          return res.end();
        }
      });
      await new Promise((resolvePromise) => {
        server.listen(port, '127.0.0.1', () => {
          console.log(
            JSON.stringify({ ok: true, shim: `http://127.0.0.1:${port}/v1`, base }, null, 2),
          );
          // Serve until killed; resolve never settles on its own.
        });
      });
    }
  } else {
    console.log(
      'usage:\n  infinall auth\n  infinall login --email <addr> | infinall login --code-stdin | infinall login --code-env <VAR>\n  infinall list [--limit n]\n  infinall read <conversation-id> [--out <file>] [--full]\n  infinall messages <conversation-id> [--out <file>]\n  infinall thinking <conversation-id> [--index n] [--summary] [--out <file>]\n  infinall state <conversation-id> [--poll <seconds>]\n  infinall send <conversation-id> --text "…" [--model id] [--effort medium] [--attach <file>]… [--json] [--log <file>]\n  infinall runs\n  infinall stop <run-id>\n  infinall artifacts\n  infinall artifacts-get <artifact-id> [--out <file>]\n  infinall timings <log.jsonl> [--json]\n  infinall serve [--port 8787]\n  global: --host api|app (default api), --cookies <file>, --base-url <url>',
    );
    process.exit(cmd ? 1 : 0);
  }
} catch (e) {
  fail(String(e?.message ?? e).split('\n')[0], {
    ...(e?.kind ? { kind: e.kind } : {}),
    ...(e?.status ? { status: e.status } : {}),
  });
}
