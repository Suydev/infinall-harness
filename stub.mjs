#!/usr/bin/env node
/**
 * stub.mjs — a local stub of the Infinall chat API, faithful to the
 * protocol in API-NOTES.md, for offline testing of the CLI / shim /
 * harness. Its "Fable" is scripted: tests queue replies per conversation
 * via POST /__queue; each POST /api/chat pops the next queued reply.
 *
 * Protocol surface:
 *   POST /api/v1/auth/refresh                  -> { data: { accessToken } }
 *                                                 + Set-Cookie: rotated refresh_token
 *   GET  /api/v1/chat/api/conversations        -> { conversations: [...] }
 *   GET  /api/v1/chat/api/conversations/{id}   -> { id, title, messages, ... }
 *   POST /api/v1/chat/api/chat                 multipart -> { run_id }
 *   GET  /api/v1/chat/api/runs                 -> { runs: [{ id, conversation_id }] }
 *   GET  /api/v1/chat/api/runs/{id}            -> run detail
 *   POST /api/v1/chat/api/runs/{id}/stop       -> ends the run as interrupted
 *   GET  /api/v1/chat/api/runs/{id}/events?after=n
 *        SSE: id:/data: blocks; JSON string = text delta, JSON object =
 *        control event (thinking_start, thinking, status, todo, run_end).
 *        Honours the after cursor. A reply spec may set dropAfterEvent: k
 *        to kill the FIRST connection after k events (resume testing),
 *        or dropEveryConnection: k to kill EVERY connection after k
 *        events (fast-reconnect / counter-reset testing).
 *
 * Test controls (not part of the real API):
 *   POST /__family { strict, graceMs }        enable the refresh-token
 *        family model (below) and reset the chain
 *   POST /__rotate                            simulate an EXTERNAL holder
 *        (the user's browser) refreshing: the family token rotates and
 *        the previous one starts its grace countdown
 *   POST /__queue  { conversation_id, replies: [replySpec, ...] }
 *     replySpec: { text }                       full text, split into deltas
 *              | { deltas: [...], control?: [objects inserted before text],
 *                  delayMs?: per-event delay, dropAfterEvent?: k }
 *   POST /__queue_default { replies: [...] }    script for conversations
 *        with no queue of their own (e.g. harness subagents, whose
 *        conversation ids are generated at launch): each such
 *        conversation gets a FRESH copy of the list on its first send.
 *        POST { replies: [] } (or null) clears the default.
 *   POST /__artifacts { messages: [...] }       seed GET …/api/artifacts
 *   GET  /api/v1/chat/api/artifacts          -> { messages: [...] }
 *        Send attachments are captured per run: /__state runs carry
 *        `files` ([{name, size, type}]) and parsed `attachments_meta`.
 *   POST /__login  { email, code }             seed the email-OTP
 *        login: identify issues a sessionId, records the
 *        X-Device-Id it was issued under and sets an
 *        otp_challenge cookie; verify enforces the production
 *        bundle's contract — body exactly {sessionId, code}
 *        (an extra key such as email -> 400), the same
 *        X-Device-Id (missing/mismatched -> 400) and the
 *        challenge cookie replayed (missing -> 400) — then
 *        accepts only the seeded code against the issued
 *        sessionId and answers 200 + Set-Cookie (refresh_token
 *        + login_marker). Wrong code -> 401, unknown session
 *        -> 400. Failure injection works with match
 *        "identify" / "verify".
 *   POST /api/v1/auth/identify                 -> { data: { sessionId } } + Set-Cookie otp_challenge
 *   POST /api/v1/auth/verify                   -> 200 + Set-Cookie
 *   GET  /__state  -> { conversations, runs }  (debugging)
 *
 * Run standalone: node stub.mjs [--port 8899]  (default 8899, 127.0.0.1)
 */
import { createServer } from 'node:http';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function createStub() {
  const conversations = new Map(); // id -> {id,title,messages:[]}
  const queues = new Map(); // conversation_id -> [replySpec]
  let defaultReplies = null; // seeded (fresh copy) into unqueued conversations
  const runs = new Map(); // run_id -> run record
  const failures = []; // injected failures: {match, status, remaining}
  const counts = { refresh: 0, chat: 0, conversations: 0, events: 0, artifacts: 0, identify: 0, verify: 0 };
  // Email-OTP login state: /__login seeds the expected {email,
  // code}; identify issues the sessionId a verify must present,
  // bound to the X-Device-Id and otp_challenge cookie it issued.
  const login = { expected: null, sessionId: null, email: null, counter: 0, deviceId: null, challengeCookie: null };
  let artifactMessages = []; // seeded via POST /__artifacts
  let runCounter = 0;
  let refreshCounter = 0;
  let accessCounter = 0;
  // Refresh-token family model (opt-in via POST /__family; default off =
  // the historical behaviour: every refresh succeeds and rotates). When
  // strict, the stub mirrors the real server's rotation semantics as
  // diagnosed on 2026-12-06: ONE live token per session family; a
  // refresh presenting the current token rotates it (the presented one
  // becomes "previous"); presenting the previous token within graceMs
  // converges (200 + the current token, no rotation); presenting
  // anything else is a 401. This is what strands a parked cookie copy:
  // once the family has rotated twice past its token, it is dead.
  const family = { strict: false, graceMs: 0, current: null, previous: null, rotatedAt: 0 };
  const nextRotatedToken = () => `stub-rotated-${(refreshCounter += 1)}`;
  function familyRotate() {
    family.previous = family.current;
    family.current = nextRotatedToken();
    family.rotatedAt = Date.now();
  }
  function presentedRefreshToken(req) {
    const header = req.headers.cookie ?? '';
    for (const part of header.split(';')) {
      const eq = part.indexOf('=');
      if (eq > 0 && part.slice(0, eq).trim() === 'refresh_token') return part.slice(eq + 1).trim();
    }
    return null;
  }

  function consumeFailure(match) {
    const f = failures.find((x) => x.match === match && (x.skip > 0 || x.remaining > 0));
    if (!f) return null;
    if (f.skip > 0) {
      f.skip -= 1;
      return null;
    }
    f.remaining -= 1;
    return f.status;
  }

  function getConv(id) {
    if (!conversations.has(id)) {
      conversations.set(id, { id, title: null, messages: [], docs: [], projectId: null });
    }
    return conversations.get(id);
  }

  function buildEvents(spec) {
    const events = [];
    let id = 0;
    const push = (data) => events.push({ id: (id += 1), data });
    push({ type: 'thinking_start', effort: 'medium' });
    push({ type: 'thinking', text: 'stub thinking: planning the reply. ' });
    push({ type: 'status', message: 'working' });
    for (const c of spec.control ?? []) push(c);
    const deltas =
      spec.deltas ??
      String(spec.text ?? 'Stub reply.').match(/.{1,7}/gs) ??
      [];
    for (const d of deltas) push(d);
    push({ type: 'run_end', status: 'done' });
    return events;
  }

  function readBody(req) {
    return new Promise((resolve, reject) => {
      const chunks = [];
      req.on('data', (c) => chunks.push(c));
      req.on('end', () => resolve(Buffer.concat(chunks)));
      req.on('error', reject);
    });
  }

  function parseMultipart(body, contentType) {
    // Buffer-based so binary `files` parts survive. Text fields land in
    // fields[name] as strings (last wins, as before); every `files`
    // part lands in fields.files as {name, size, type}.
    const fields = { files: [] };
    const m = /boundary=(.+)$/.exec(contentType ?? '');
    if (!m) return fields;
    const boundary = Buffer.from(`--${m[1].trim()}`);
    let pos = 0;
    for (;;) {
      const at = body.indexOf(boundary, pos);
      if (at < 0) break;
      let start = at + boundary.length;
      if (body[start] === 0x2d && body[start + 1] === 0x2d) break; // closing --
      if (body[start] === 0x0d && body[start + 1] === 0x0a) start += 2;
      const headEnd = body.indexOf('\r\n\r\n', start);
      if (headEnd < 0) break;
      const head = body.slice(start, headEnd).toString('utf8');
      const next = body.indexOf(boundary, headEnd + 4);
      if (next < 0) break;
      let data = body.slice(headEnd + 4, next);
      if (data.length >= 2 && data[data.length - 2] === 0x0d && data[data.length - 1] === 0x0a) {
        data = data.slice(0, data.length - 2);
      }
      const nameMatch = /name="([^"]+)"/.exec(head);
      if (nameMatch) {
        const name = nameMatch[1];
        const fileMatch = /filename="([^"]*)"/.exec(head);
        const typeMatch = /Content-Type:\s*([^\r\n]+)/i.exec(head);
        if (name === 'files' || fileMatch) {
          fields.files.push({
            name: fileMatch ? fileMatch[1] : name,
            size: data.length,
            type: typeMatch ? typeMatch[1].trim() : null,
          });
        } else {
          fields[name] = data.toString('utf8');
        }
      }
      pos = next;
    }
    return fields;
  }

  function json(res, status, obj) {
    const body = JSON.stringify(obj);
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(body);
  }

  const server = createServer(async (req, res) => {
    const url = new URL(req.url, 'http://127.0.0.1');
    const path = url.pathname;
    try {
      // ---- test controls ----
      if (req.method === 'POST' && path === '/__queue') {
        const body = JSON.parse((await readBody(req)).toString('utf8'));
        const convId = body.conversation_id;
        getConv(convId);
        queues.set(convId, [...(body.replies ?? [])]);
        return json(res, 200, { ok: true, queued: (body.replies ?? []).length });
      }
      if (req.method === 'POST' && path === '/__queue_default') {
        const body = JSON.parse((await readBody(req)).toString('utf8'));
        defaultReplies = Array.isArray(body.replies) && body.replies.length ? [...body.replies] : null;
        return json(res, 200, { ok: true, queued: defaultReplies?.length ?? 0 });
      }
      if (req.method === 'POST' && path === '/__login') {
        const body = JSON.parse((await readBody(req)).toString('utf8'));
        login.expected = { email: body.email ?? null, code: body.code ?? null };
        login.sessionId = null;
        login.email = null;
        login.deviceId = null;
        login.challengeCookie = null;
        return json(res, 200, { ok: true, seeded: true });
      }
      if (req.method === 'POST' && path === '/__artifacts') {
        const body = JSON.parse((await readBody(req)).toString('utf8'));
        artifactMessages = Array.isArray(body.messages) ? body.messages : [];
        return json(res, 200, { ok: true, seeded: artifactMessages.length });
      }
      if (req.method === 'POST' && path === '/__family') {
        const body = JSON.parse((await readBody(req)).toString('utf8'));
        family.strict = Boolean(body.strict);
        family.graceMs = Number(body.graceMs) || 0;
        family.current = null;
        family.previous = null;
        family.rotatedAt = 0;
        return json(res, 200, { ok: true, strict: family.strict, graceMs: family.graceMs });
      }
      if (req.method === 'POST' && path === '/__rotate') {
        await readBody(req).catch(() => {});
        if (family.current === null) return json(res, 400, { error: 'no family established yet' });
        familyRotate();
        return json(res, 200, { ok: true, rotations: refreshCounter });
      }
      if (req.method === 'POST' && path === '/__inject') {
        const body = JSON.parse((await readBody(req)).toString('utf8'));
        failures.push({
          match: body.match,
          status: Number(body.status) || 500,
          remaining: Number(body.count) || 1,
          skip: Number(body.skip) || 0, // let this many matching calls pass first
        });
        return json(res, 200, { ok: true, injected: failures.length });
      }
      if (req.method === 'GET' && path === '/__state') {
        return json(res, 200, {
          counts,
          conversations: [...conversations.values()].map((c) => ({
            id: c.id,
            title: c.title,
            messages: c.messages.map((m) => ({ role: m.role, content: m.content })),
          })),
          runs: [...runs.values()].map((r) => ({
            id: r.id,
            conversation_id: r.conversation_id,
            stopped: r.stopped,
            delivered: r.delivered,
            connections: r.connections,
            effort: r.fields?.effort ?? null,
            summary: r.fields?.summary ?? null,
            files: r.fields?.files ?? [],
            attachments_meta: (() => {
              try {
                return r.fields?.attachments_meta ? JSON.parse(r.fields.attachments_meta) : null;
              } catch {
                return null;
              }
            })(),
          })),
        });
      }

      // ---- auth ----
      if (req.method === 'POST' && path === '/api/v1/auth/refresh') {
        await readBody(req).catch(() => {});
        counts.refresh += 1;
        const failStatus = consumeFailure('refresh');
        if (failStatus) return json(res, failStatus, { error: 'injected failure' });
        if (family.strict) {
          const presented = presentedRefreshToken(req);
          if (family.current === null) {
            // First refresh of the family: adopt the presented token
            // as the previous one and issue the current one.
            family.previous = presented;
            family.current = nextRotatedToken();
            family.rotatedAt = Date.now();
          } else if (presented === family.current) {
            familyRotate();
          } else if (
            presented !== null &&
            presented === family.previous &&
            Date.now() - family.rotatedAt <= family.graceMs
          ) {
            // Convergence within the grace window: hand back the
            // current token WITHOUT rotating (the morning parallel
            // test's observed behaviour on the real server).
          } else {
            return json(res, 401, { error: 'invalid refresh token' });
          }
          res.writeHead(200, {
            'Content-Type': 'application/json',
            'Set-Cookie': `refresh_token=${family.current}; Path=/; HttpOnly`,
          });
          return res.end(JSON.stringify({ data: { accessToken: `stub-access-${(accessCounter += 1)}` } }));
        }
        refreshCounter += 1;
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Set-Cookie': `refresh_token=stub-rotated-${refreshCounter}; Path=/; HttpOnly`,
        });
        return res.end(JSON.stringify({ data: { accessToken: `stub-access-${refreshCounter}` } }));
      }

      // ---- email-OTP login (identify -> verify) ----
      if (req.method === 'POST' && path === '/api/v1/auth/identify') {
        counts.identify += 1;
        const failStatus = consumeFailure('identify');
        if (failStatus) return json(res, failStatus, { error: 'injected failure' });
        const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
        login.counter += 1;
        login.sessionId = `stub-session-${login.counter}`;
        login.email = body.email ?? null;
        login.deviceId = req.headers['x-device-id'] ?? null;
        login.challengeCookie = `stub-challenge-${login.counter}`;
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Set-Cookie': `otp_challenge=${login.challengeCookie}; Path=/; HttpOnly`,
        });
        return res.end(JSON.stringify({ data: { sessionId: login.sessionId } }));
      }
      if (req.method === 'POST' && path === '/api/v1/auth/verify') {
        counts.verify += 1;
        const failStatus = consumeFailure('verify');
        if (failStatus) return json(res, failStatus, { error: 'injected failure' });
        const body = JSON.parse((await readBody(req)).toString('utf8') || '{}');
        // The production bundle's contract, enforced in the
        // order a strict server would: body shape first (the
        // real body is {sessionId, code} plus an optional
        // referralCode — an email key is a 400), then the
        // challenge handle, then the device the challenge was
        // issued under, then the challenge cookie's replay.
        const VERIFY_KEYS = new Set(['sessionId', 'code', 'referralCode']);
        if (Object.keys(body).some((k) => !VERIFY_KEYS.has(k)) || !body.sessionId || !body.code) {
          return json(res, 400, { error: 'bad verify shape', errorCode: 'BAD_REQUEST' });
        }
        if (!login.sessionId || body.sessionId !== login.sessionId) {
          return json(res, 400, { error: 'unknown session' });
        }
        if (!login.deviceId || req.headers['x-device-id'] !== login.deviceId) {
          return json(res, 400, { error: 'device mismatch', errorCode: 'DEVICE_MISMATCH' });
        }
        const cookiePairs = (req.headers.cookie ?? '').split(';').map((s) => s.trim());
        if (!login.challengeCookie || !cookiePairs.includes(`otp_challenge=${login.challengeCookie}`)) {
          return json(res, 400, { error: 'missing challenge cookie', errorCode: 'CHALLENGE_COOKIE_MISSING' });
        }
        if (!login.expected || body.code !== login.expected.code) {
          return json(res, 401, { error: 'invalid code' });
        }
        res.writeHead(200, {
          'Content-Type': 'application/json',
          'Set-Cookie': [
            `refresh_token=stub-login-${login.counter}; Path=/; HttpOnly`,
            'login_marker=stub-login-ok; Path=/',
          ],
        });
        return res.end(JSON.stringify({ data: { ok: true } }));
      }

      // ---- conversations ----
      if (req.method === 'GET' && path === '/api/v1/chat/api/conversations') {
        counts.conversations += 1;
        const failStatus = consumeFailure('conversations');
        if (failStatus) return json(res, failStatus, { error: 'injected failure' });
        return json(res, 200, {
          conversations: [...conversations.values()].map((c) => ({
            id: c.id,
            title: c.title,
            updatedAt: Date.now(),
            messages: c.messages,
          })),
        });
      }
      const convMatch = /^\/api\/v1\/chat\/api\/conversations\/(.+)$/.exec(path);
      if (req.method === 'GET' && convMatch) {
        const conv = getConv(decodeURIComponent(convMatch[1]));
        return json(res, 200, {
          id: conv.id,
          title: conv.title,
          updatedAt: Date.now(),
          messages: conv.messages,
          docs: conv.docs,
          projectId: conv.projectId,
          brandBrainId: null,
        });
      }

      // ---- artifacts ----
      if (req.method === 'GET' && path === '/api/v1/chat/api/artifacts') {
        counts.artifacts += 1;
        const failStatus = consumeFailure('artifacts');
        if (failStatus) return json(res, failStatus, { error: 'injected failure' });
        return json(res, 200, { messages: artifactMessages });
      }

      // ---- start a run ----
      if (req.method === 'POST' && path === '/api/v1/chat/api/chat') {
        counts.chat += 1;
        const failStatus = consumeFailure('chat');
        if (failStatus) return json(res, failStatus, { error: 'injected failure' });
        const body = await readBody(req);
        const fields = parseMultipart(body, req.headers['content-type']);
        const convId = fields.conversation_id || 'conversation-stub';
        const conv = getConv(convId);
        if (fields.title && !conv.title) conv.title = fields.title;
        conv.messages.push({ role: 'user', content: fields.message ?? '', error: false });
        if (!queues.has(convId) && defaultReplies) queues.set(convId, [...defaultReplies]);
        const queue = queues.get(convId) ?? [];
        const spec = queue.length > 0 ? queue.shift() : { text: 'Stub reply (no script queued).' };
        runCounter += 1;
        const runId = `run-${runCounter}`;
        runs.set(runId, {
          id: runId,
          conversation_id: convId,
          spec,
          fields,
          events: buildEvents(spec),
          stopped: false,
          delivered: false,
          connections: 0,
          fullText:
            spec.deltas?.join('') ??
            String(spec.text ?? 'Stub reply.'),
        });
        return json(res, 200, { run_id: runId });
      }

      // ---- runs registry / detail / stop ----
      if (req.method === 'GET' && path === '/api/v1/chat/api/runs') {
        return json(res, 200, {
          runs: [...runs.values()]
            .filter((r) => !r.delivered && !r.stopped)
            .map((r) => ({ id: r.id, conversation_id: r.conversation_id })),
        });
      }
      const stopMatch = /^\/api\/v1\/chat\/api\/runs\/(.+)\/stop$/.exec(path);
      if (req.method === 'POST' && stopMatch) {
        await readBody(req).catch(() => {});
        const run = runs.get(decodeURIComponent(stopMatch[1]));
        if (!run) return json(res, 404, { error: 'run not found' });
        run.stopped = true;
        return json(res, 200, { ok: true });
      }
      const detailMatch = /^\/api\/v1\/chat\/api\/runs\/(.+)$/.exec(path);
      if (req.method === 'GET' && detailMatch && !path.endsWith('/events')) {
        const run = runs.get(decodeURIComponent(detailMatch[1]));
        if (!run) return json(res, 404, { error: 'run not found' });
        return json(res, 200, { id: run.id, conversation_id: run.conversation_id, council: null });
      }

      // ---- events stream ----
      const eventsMatch = /^\/api\/v1\/chat\/api\/runs\/(.+)\/events$/.exec(path);
      if (req.method === 'GET' && eventsMatch) {
        counts.events += 1;
        const failStatus = consumeFailure('events');
        if (failStatus) return json(res, failStatus, { error: 'injected failure' });
        const run = runs.get(decodeURIComponent(eventsMatch[1]));
        if (!run) return json(res, 404, { error: 'run not found' });
        const after = Number(url.searchParams.get('after') ?? 0);
        run.connections += 1;
        const firstConnection = run.connections === 1;
        res.writeHead(200, {
          'Content-Type': 'text/event-stream',
          'Cache-Control': 'no-cache',
          Connection: 'keep-alive',
        });
        const delay = run.spec.delayMs ?? 8;
        const pending = run.events.filter((e) => e.id > after);
        let sent = 0;
        let closed = false;
        res.on('close', () => {
          closed = true;
        });
        for (const ev of pending) {
          if (closed) return;
          if (run.stopped) {
            res.write(`id: ${ev.id}\ndata: ${JSON.stringify({ type: 'run_end', status: 'interrupted' })}\n\n`);
            run.delivered = true;
            const conv = getConv(run.conversation_id);
            conv.messages.push({ role: 'assistant', content: run.fullText, error: false });
            return res.end();
          }
          if (
            firstConnection &&
            typeof run.spec.gapAtEvent === 'number' &&
            ev.id === run.spec.gapAtEvent
          ) {
            // Simulate a long silent gap mid-stream (stall testing).
            await sleep(run.spec.gapMs ?? 1000);
            if (closed) return;
          }
          res.write(`id: ${ev.id}\ndata: ${JSON.stringify(ev.data)}\n\n`);
          sent += 1;
          const dropLimit =
            firstConnection && typeof run.spec.dropAfterEvent === 'number'
              ? run.spec.dropAfterEvent
              : typeof run.spec.dropEveryConnection === 'number'
                ? run.spec.dropEveryConnection
                : null;
          if (dropLimit !== null && sent >= dropLimit && ev.data?.type !== 'run_end') {
            // Simulate a dropped stream: kill the socket with no run_end.
            await sleep(delay);
            return res.destroy();
          }
          if (ev.data?.type === 'run_end') {
            run.delivered = true;
            const conv = getConv(run.conversation_id);
            conv.messages.push({ role: 'assistant', content: run.fullText, error: false });
          }
          await sleep(delay);
        }
        return res.end();
      }

      return json(res, 404, { error: `no stub route for ${req.method} ${path}` });
    } catch (e) {
      return json(res, 500, { error: String(e?.message ?? e) });
    }
  });

  return { server, conversations, runs, queues };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const portIdx = process.argv.indexOf('--port');
  const port = portIdx >= 0 ? Number(process.argv[portIdx + 1]) : 8899;
  const { server } = createStub();
  server.listen(port, '127.0.0.1', () => {
    console.log(JSON.stringify({ ok: true, stub: `http://127.0.0.1:${port}` }));
  });
}
