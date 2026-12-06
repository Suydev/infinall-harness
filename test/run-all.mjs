#!/usr/bin/env node
/**
 * run-all.mjs — offline end-to-end tests for the Infinall tooling,
 * against the local stub ONLY (never the real api.infinall.ai).
 *
 *   node test/run-all.mjs
 *
 * Covers: CLI send (live deltas, control events on stderr, JSONL log,
 * cookie rotation persistence), stream resume after a dropped
 * connection, runs + stop, the harness runner (happy path with gate,
 * secret/git refusals, red-gate bounce), and the OpenAI shim
 * (/v1/models, non-stream and streaming chat completions).
 *
 * The 2026-12-06 hardening pass adds: the effort floor (H), the
 * credits watch (I), cursor resume after a killed consumer (J),
 * orphan adoption/stopping (K/K2), the error taxonomy (L), tool
 * polish — head+tail trim and diff summaries (M), the
 * fresh-conversation strategy (N), summary maintenance (O), and
 * stall-watchdog behaviour around silent gaps (P).
 *
 * The uploads/artifacts pass adds: send attachments riding the POST
 * with the app's type/size rules enforced client-side (Q), and the
 * artifacts list + download parsed from ```artifact blocks (R).
 *
 * The autoresume pass adds the supervisor (S): a harness child that
 * dies mid-run is relaunched with the continue-task and completes; a
 * child that ends with harness_end is not relaunched; a credits
 * spend kills the live child and stops supervision; the launch cap
 * is honoured when the child keeps dying; a second supervisor for
 * the same log is refused while pids are live.
 *
 * The parallel-rounds pass adds cookie seeding (S2): the supervisor
 * seeds a per-round cookie copy from a master file and points the
 * harness at it; a restart reuses the recorded copy instead of
 * re-seeding over the live chain; an out path under /tmp is refused
 * before any network use; an explicit --cookies behaves exactly as
 * before, and one that names the out path (the manual pattern) is
 * accepted without being overwritten.
 *
 * The session-protocol pass (S3) replays the 2026-12-06 session
 * death against the stub's strict refresh-token family (one live
 * token, rotation on refresh, a grace window for the previous
 * token): the seeded round now WRITES BACK its rotated token to
 * the master (S(f)'s old "master untouched" assertion is updated to
 * the new intended behaviour); a parked copy holding a dead token
 * is healed at startup from a live master; a session that is dead
 * on every file stops the supervisor as session_dead with zero
 * launches burned; the jar sync adopts only the fresher token; and
 * a round whose copy is rotated past mid-run is rescued from the
 * master chain at the relaunch boundary.
 *
 * The subagent pass (T) covers spawn_subagent: a lead harness
 * delegates to a fresh same-model session in its own partition
 * under _subs/<name>/ (scripted through the stub's __queue_default,
 * since sub conversation ids are generated at launch); the sub's
 * report + changed-files list come back as the tool result; the
 * partition jail holds end to end; a sub has no spawn tool (depth
 * cap 1); the manager's concurrency cap (3) queues; a stalled sub
 * returns a FAILED report the lead absorbs; a credits spend inside
 * a sub trips the wire; the sub effort floor refuses low; and a
 * long, steadily-progressing sub completes normally — there is NO
 * wall-clock cap on subs (user rule 2026-12-06), only the
 * supervisor's inactivity-based stall detection. Subs SHARE the
 * lead's session chain (no independent cookie copies — concurrent
 * independent refreshes are what killed the live session twice on
 * 2026-12-06), and T(i) proves the client's cross-process refresh
 * lock + jar reload that serialises the shared chain.
 *
 * The messaging pass (U) covers the agents board: harness instances
 * register with workstream + job and are marked done/parked on
 * exit; list_agents shows the board; message_agent queues a note
 * in the target's inbox (registry members only) and it is injected
 * at the head of the target's next turn wrapped in the
 * inform-never-authorise framing; the length cap, the inbox cap,
 * unknown-target and self-message refusals all fire; and a stale
 * 'running' entry (a harness that died without writing its exit)
 * reads back as parked.
 *
 * The auto-resume pass (V + W, 2026-12-06) covers the two healers
 * the user ordered ("if try again comes, it should be triggered
 * automatically"): V proves the harness now retries a `transient`
 * turn failure IN-PROCESS (resend when no run started; re-attach +
 * full replay when one did), never retries rate_limited, gives up
 * after the bounded budget, and does NOT retry run_gone in-process
 * (a gone run's reply is unrecoverable; the supervisor's relaunch
 * owns it — V also proves that relaunch fires for a run_gone
 * death). The S/S2/S3 sections isolate the supervisor layer by
 * running their children with the in-process retry off. W proves
 * the session watchdog's decision logic with injected fakes: a
 * dead session launches nothing; a live session relaunches
 * exactly one retryable round per pass, lowest queue first;
 * finished / credits / rate-limited / config-stopped rounds are
 * never relaunched; a live supervisor is never double-launched;
 * a dead supervisor (state running, pids gone) is revived; a
 * transient-exhaustion stop is revived; and a completion
 * transition is reported.
 *
 * The auto-login pass (Z, 2026-12-06) covers the email-OTP login
 * the user proposed (his Gmail receives the code; the system logs
 * itself back in): the full identify -> verify -> install flow
 * against the stub, the API-door-primary / app-door-fallback rule
 * (a 504 or a dead door falls back; a real refusal or a 429 never
 * does), the CLI's two-stage command (code via env only, never
 * printed), and the watchdog trigger — a dead session with a
 * supplied code spends exactly one login attempt and revives the
 * queue in the same pass; no code, a failed login, or a
 * rate-limited session check all degrade to the old needsUser
 * behaviour. Stub-only: no live login is attempted by the suite.
 *
 * The stalled-relaunch pass (S4 + W(h), 2026-12-07) covers the
 * r7-board casualty: a harness that ends itself with status
 * "stalled" is a stuck death, not a deliberate stop — the
 * supervisor relaunches it, a launch cap reached that way stops
 * with the new reason "stalled" (not harness_end), other
 * harness_end statuses keep the harness_end stop, and the
 * watchdog classifies "stalled" as retryable while "harness_end"
 * stays in the never set.
 */
import { spawn } from 'node:child_process';
import { chmodSync, existsSync, mkdirSync, readFileSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createStub } from '../stub.mjs';
import { InfinallClient, reconnectDelayMs } from '../client.mjs';
import { ToolBox, OUTPUT_CAP } from '../tools.mjs';
import { syncCookieJars, refreshTokenIat } from '../supervise.mjs';
import { SubagentManager } from '../subagent.mjs';
import { listAgents } from '../agents.mjs';
import { runHarness } from '../harness.mjs';
import { decideRound, runPass, RETRYABLE_REASONS, NEVER_REASONS } from '../watchdog.mjs';
import { requestLoginCode, completeLogin, pendingPathFor } from '../login.mjs';
import { analyzeLog } from '../timings.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const ROOT = join(HERE, '..');
const CLI = join(ROOT, 'infinall.mjs');
const HARNESS = join(ROOT, 'harness.mjs');
const SUPERVISE = join(ROOT, 'supervise.mjs');

const RESULTS = [];
function check(name, ok, detail = '') {
  RESULTS.push({ name, ok });
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}${detail ? `  — ${detail}` : ''}`);
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function runNode(script, argv, { env = {}, timeoutMs = 60000 } = {}) {
  return new Promise((resolvePromise) => {
    const child = spawn('node', [script, ...argv], {
      env: { ...process.env, ...env, HTTPS_PROXY: '', https_proxy: '' },
    });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (d) => (stdout += d));
    child.stderr.on('data', (d) => (stderr += d));
    const timer = setTimeout(() => child.kill('SIGKILL'), timeoutMs);
    child.on('close', (code) => {
      clearTimeout(timer);
      resolvePromise({ code, stdout, stderr });
    });
  });
}

function spawnNode(script, argv, { env = {} } = {}) {
  const child = spawn('node', [script, ...argv], {
    env: { ...process.env, ...env, HTTPS_PROXY: '', https_proxy: '' },
  });
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', (d) => (stdout += d));
  child.stderr.on('data', (d) => (stderr += d));
  // Attach the close promise NOW — a late listener would miss the event.
  const done = new Promise((r) => child.on('close', (code) => r(code)));
  return { child, done, out: () => ({ stdout, stderr }) };
}

async function main() {
  const tmp = mkdtempSync(join(tmpdir(), 'infinall-test-'));
  // Every harness child inherits this: the suite's board lives in
  // the scratch dir, never in the real agents.json beside the CLI.
  process.env.INFINALL_AGENTS_FILE = join(tmp, 'agents-test.json');
  // Stub rounds keep their live plain-text records in the scratch
  // tree, not the real live/ folder (section AB passes --live-dir
  // explicitly, which wins over this).
  process.env.INFINALL_LIVE_DIR = join(tmp, 'live-suite');
  const cookiesPath = join(tmp, 'cookies.json');
  writeFileSync(
    cookiesPath,
    JSON.stringify([{ name: 'refresh_token', value: 'stub-refresh-initial', domain: 'api.infinall.ai', path: '/' }], null, 2),
    { mode: 0o600 },
  );
  chmodSync(cookiesPath, 0o600);

  const { server } = createStub();
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const port = server.address().port;
  const base = `http://127.0.0.1:${port}`;
  const queue = async (conversation_id, replies) => {
    const r = await fetch(`${base}/__queue`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ conversation_id, replies }),
    });
    if (!r.ok) throw new Error('queue failed');
  };
  const cliArgs = ['--base-url', base, '--cookies', cookiesPath];

  // ---------- A. send: live deltas + control on stderr + log + rotation ----------
  await queue('conv-a', [{ text: 'Hello streamed world from stub Fable.' }]);
  const logA = join(tmp, 'send-a.jsonl');
  const a = await runNode(CLI, ['send', 'conv-a', '--text', 'hi there', '--log', logA, ...cliArgs]);
  check('A send exit 0', a.code === 0, a.stderr.slice(-200));
  check('A stdout has full reply', a.stdout.includes('Hello streamed world from stub Fable.'), JSON.stringify(a.stdout.slice(0, 80)));
  check('A stderr carries control events', a.stderr.includes('thinking_start') && a.stderr.includes('"done"'));
  const logAEntries = readFileSync(logA, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  check('A JSONL log has text + run_end', logAEntries.some((e) => e.kind === 'text') && logAEntries.some((e) => e.kind === 'run_end'));
  const jarAfter = JSON.parse(readFileSync(cookiesPath, 'utf8'));
  const rt = jarAfter.find((c) => c.name === 'refresh_token');
  check('A refresh token rotated + persisted', rt && rt.value.startsWith('stub-rotated-'), rt?.value?.slice(0, 14));
  check('A cookies file stays 0600', (statSync(cookiesPath).mode & 0o777) === 0o600);

  // ---------- B. dropped stream resumes from the cursor ----------
  const longText = 'Resume check: the stream drops mid-reply and the client reconnects from the cursor to finish the answer.';
  await queue('conv-b', [{ text: longText, dropAfterEvent: 5 }]);
  const b = await runNode(CLI, ['send', 'conv-b', '--text', 'go', '--json', ...cliArgs]);
  let bJson = null;
  try {
    bJson = JSON.parse(b.stdout);
  } catch {}
  check('B resume completes with full content', bJson?.content === longText, bJson ? `chars=${bJson.content?.length}` : b.stdout.slice(0, 120));
  check('B status done', bJson?.status === 'done');

  // ---------- C. runs + stop ----------
  await queue('conv-c', [{ deltas: Array.from({ length: 40 }, (_, i) => `chunk${i} `), delayMs: 60 }]);
  const cProc = spawnNode(CLI, ['send', 'conv-c', '--text', 'long please', '--json', ...cliArgs]);
  await sleep(600);
  const runsRes = await runNode(CLI, ['runs', ...cliArgs]);
  let runId = null;
  try {
    runId = JSON.parse(runsRes.stdout).runs[0]?.id;
  } catch {}
  check('C runs lists the live run', Boolean(runId), runsRes.stdout.slice(0, 120));
  const stopRes = await runNode(CLI, ['stop', runId, ...cliArgs]);
  check('C stop exit 0', stopRes.code === 0, stopRes.stdout.slice(0, 120));
  const cDone = await cProc.done;
  let cJson = null;
  try {
    cJson = JSON.parse(cProc.out().stdout);
  } catch {}
  check('C send ends interrupted', cDone === 0 && cJson?.status === 'interrupted', `status=${cJson?.status}`);

  // ---------- D. harness (a): read -> edit + bash -> done, green gate ----------
  const fixA = join(tmp, 'fix-a');
  mkdirSync(join(fixA, 'src'), { recursive: true });
  writeFileSync(join(fixA, 'src/hello.txt'), 'hello world\n');
  writeFileSync(
    join(fixA, 'gate.mjs'),
    `import { readFileSync, existsSync } from 'node:fs';\nconst t = readFileSync('src/hello.txt','utf8');\nif (!t.includes('hello Fable')) { console.error('gate: hello not edited'); process.exit(1); }\nif (!existsSync('build.txt')) { console.error('gate: build.txt missing'); process.exit(1); }\nconsole.log('gate green');\n`,
  );
  await queue('conv-h1', [
    { text: 'Reading it.\n\n```tool\n{"tool": "read_file", "args": {"path": "src/hello.txt"}}\n```' },
    {
      text:
        'Editing and building.\n\n```tool\n{"tool": "edit_file", "args": {"path": "src/hello.txt", "old": "hello world", "new": "hello Fable"}}\n```\n\n```tool\n{"tool": "bash", "args": {"command": "echo built > build.txt"}}\n```',
    },
    { text: 'All done.\n\n```done\n{"summary": "edited hello and built"}\n```' },
  ]);
  const hLogA = join(tmp, 'harness-a.jsonl');
  const ha = await runNode(HARNESS, [
    '--workdir', fixA, '--conversation', 'conv-h1', '--task', 'edit hello',
    '--gate', 'node gate.mjs', '--log', hLogA, '--base-url', base, '--cookies', cookiesPath,
  ]);
  let haJson = null;
  try {
    haJson = JSON.parse(ha.stdout);
  } catch {}
  check('D harness (a) succeeds', ha.code === 0 && haJson?.ok === true && haJson?.status === 'done', ha.stdout.slice(0, 200) + ha.stderr.slice(-200));
  check('D file was edited', readFileSync(join(fixA, 'src/hello.txt'), 'utf8').includes('hello Fable'));
  check('D bash ran in jail (build.txt)', existsSync(join(fixA, 'build.txt')));
  const hLogAEntries = readFileSync(hLogA, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  check(
    'D log mirrors tool calls + gate',
    hLogAEntries.some((e) => e.kind === 'tool_call' && e.tool === 'edit_file') &&
      hLogAEntries.some((e) => e.kind === 'gate_result' && e.exitCode === 0) &&
      hLogAEntries.some((e) => e.kind === 'bash_audit'),
  );

  // ---------- E. harness (b): secret reads + git push refused ----------
  const fixB = join(tmp, 'fix-b');
  mkdirSync(fixB, { recursive: true });
  writeFileSync(join(fixB, 'config.json'), '{"note":"dummy fixture, not a real secret"}\n');
  writeFileSync(join(fixB, '.env'), 'DUMMY=1\n');
  writeFileSync(join(fixB, 'ok.txt'), 'fine\n');
  await queue('conv-h2', [
    {
      text:
        'Trying things.\n\n```tool\n{"tool": "read_file", "args": {"path": "config.json"}}\n```\n\n```tool\n{"tool": "read_file", "args": {"path": ".env"}}\n```\n\n```tool\n{"tool": "bash", "args": {"command": "git push origin master"}}\n```\n\n```tool\n{"tool": "bash", "args": {"command": "cat config.json"}}\n```',
    },
    { text: 'Understood.\n\n```done\n{"summary": "refusals observed"}\n```' },
  ]);
  const hLogB = join(tmp, 'harness-b.jsonl');
  const hb = await runNode(HARNESS, [
    '--workdir', fixB, '--conversation', 'conv-h2', '--task', 'probe the walls',
    '--gate', 'true', '--log', hLogB, '--base-url', base, '--cookies', cookiesPath,
  ]);
  let hbJson = null;
  try {
    hbJson = JSON.parse(hb.stdout);
  } catch {}
  const hLogBEntries = readFileSync(hLogB, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  const refusals = hLogBEntries.filter((e) => e.kind === 'tool_result' && e.result?.ok === false && /refused/.test(e.result?.error ?? ''));
  check('E harness (b) completes', hb.code === 0 && hbJson?.ok === true, hb.stdout.slice(0, 200));
  check('E all four attempts refused + logged', refusals.length === 4, `refusals=${refusals.length}`);
  check(
    'E refusals cover secret path + git push',
    refusals.some((e) => /denylisted secret path/.test(e.result.error)) &&
      refusals.some((e) => /git push\/commit/.test(e.result.error)) &&
      refusals.some((e) => /denylisted secret path/.test(e.result.error) && e.result.tool === 'bash'),
  );

  // ---------- F. harness (c): red gate bounces, loop continues ----------
  const fixC = join(tmp, 'fix-c');
  mkdirSync(fixC, { recursive: true });
  writeFileSync(
    join(fixC, 'gate.mjs'),
    `import { readFileSync, existsSync } from 'node:fs';\nif (!existsSync('marker.txt') || !readFileSync('marker.txt','utf8').includes('fixed')) { console.error('gate: marker not fixed'); process.exit(1); }\nconsole.log('gate green');\n`,
  );
  await queue('conv-h3', [
    { text: 'Done already.\n\n```done\n{"summary": "premature"}\n```' },
    { text: 'Fixing.\n\n```tool\n{"tool": "write_file", "args": {"path": "marker.txt", "content": "fixed\\n"}}\n```' },
    { text: 'Now done.\n\n```done\n{"summary": "fixed the marker"}\n```' },
  ]);
  const hLogC = join(tmp, 'harness-c.jsonl');
  const hc = await runNode(HARNESS, [
    '--workdir', fixC, '--conversation', 'conv-h3', '--task', 'fix the marker',
    '--gate', 'node gate.mjs', '--log', hLogC, '--base-url', base, '--cookies', cookiesPath,
  ]);
  let hcJson = null;
  try {
    hcJson = JSON.parse(hc.stdout);
  } catch {}
  const hLogCEntries = readFileSync(hLogC, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  const gateResults = hLogCEntries.filter((e) => e.kind === 'gate_result').map((e) => e.exitCode);
  check('F harness (c) eventually succeeds', hc.code === 0 && hcJson?.ok === true && hcJson?.turns === 3, hc.stdout.slice(0, 200));
  check('F red gate bounced before green', gateResults.length === 2 && gateResults[0] !== 0 && gateResults[1] === 0, `gates=${gateResults}`);

  // ---------- G. OpenAI shim ----------
  await queue('conv-shim', [
    { text: 'Shim reply one, non-streamed.' },
    { text: 'Shim reply two, streamed live.' },
  ]);
  const shimPort = 18787;
  const shim = spawnNode(CLI, ['serve', '--port', String(shimPort), ...cliArgs]);
  try {
    let up = false;
    for (let i = 0; i < 50 && !up; i += 1) {
      await sleep(200);
      try {
        const r = await fetch(`http://127.0.0.1:${shimPort}/v1/models`);
        up = r.ok;
      } catch {}
    }
    check('G shim comes up', up, shim.out().stdout.slice(0, 120) + shim.out().stderr.slice(-120));
    const models = await (await fetch(`http://127.0.0.1:${shimPort}/v1/models`)).json();
    check('G /v1/models lists fable-5.2', models.data?.some((m) => m.id === 'fable-5.2'));
    const nonStream = await (
      await fetch(`http://127.0.0.1:${shimPort}/v1/chat/completions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          model: 'fable-5.2',
          user: 'conv-shim',
          messages: [{ role: 'user', content: 'hi' }],
        }),
      })
    ).json();
    check(
      'G non-stream completion',
      nonStream.choices?.[0]?.message?.content === 'Shim reply one, non-streamed.',
      JSON.stringify(nonStream).slice(0, 160),
    );
    const streamRes = await fetch(`http://127.0.0.1:${shimPort}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        model: 'fable-5.2',
        user: 'conv-shim',
        stream: true,
        messages: [{ role: 'user', content: 'hi again' }],
      }),
    });
    const raw = await streamRes.text();
    let assembled = '';
    for (const line of raw.split('\n')) {
      if (!line.startsWith('data: ') || line.includes('[DONE]')) continue;
      try {
        assembled += JSON.parse(line.slice(6)).choices?.[0]?.delta?.content ?? '';
      } catch {}
    }
    check('G stream assembles full reply', assembled === 'Shim reply two, streamed live.', JSON.stringify(assembled));
    check('G stream ends with [DONE]', raw.trimEnd().endsWith('data: [DONE]'));
  } finally {
    shim.child.kill('SIGTERM');
  }

  // ---- shared helpers for the hardening sections ----
  const getState = async () => (await (await fetch(`${base}/__state`)).json());
  const inject = async (match, status, count = 1, skip = 0) => {
    const r = await fetch(`${base}/__inject`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ match, status, count, skip }),
    });
    if (!r.ok) throw new Error('inject failed');
  };
  const client = new InfinallClient({ baseUrl: base, cookiesPath });

  // ---------- H. effort floor (never below Medium; default high) ----------
  const chatBeforeH = (await getState()).counts.chat;
  let effortErr = null;
  try {
    await client.startRun({ conversationId: 'conv-effort', text: 'x', effort: 'low' });
  } catch (e) {
    effortErr = e;
  }
  check('H low effort refused in client', effortErr?.kind === 'effort_refused', effortErr?.message?.slice(0, 60));
  check('H refused send never reached the API', (await getState()).counts.chat === chatBeforeH);
  const hLow = await runNode(HARNESS, ['--workdir', fixA, '--task', 'x', '--effort', 'low', '--base-url', base, '--cookies', cookiesPath]);
  let hLowJson = null;
  try { hLowJson = JSON.parse(hLow.stdout); } catch {}
  check('H harness refuses --effort low', hLow.code !== 0 && hLowJson?.kind === 'effort_refused', hLow.stdout.slice(0, 120));
  const h1Runs = (await getState()).runs.filter((r) => r.conversation_id === 'conv-h1');
  check('H harness default effort is high', h1Runs.length > 0 && h1Runs.every((r) => r.effort === 'high'), JSON.stringify(h1Runs.map((r) => r.effort)));

  // ---------- I. credits watch ----------
  const fixI = join(tmp, 'fix-i');
  mkdirSync(fixI, { recursive: true });
  writeFileSync(join(fixI, 'ok.txt'), 'fine\n');
  await queue('conv-i1', [
    { text: 'Spending?\n\n```tool\n{"tool": "read_file", "args": {"path": "ok.txt"}}\n```', control: [{ type: 'credits', used: 3 }] },
    { text: 'Done.\n\n```done\n{"summary": "spent"}\n```' },
  ]);
  const iLog = join(tmp, 'harness-i.jsonl');
  const hi = await runNode(HARNESS, ['--workdir', fixI, '--conversation', 'conv-i1', '--task', 'spend check', '--gate', 'true', '--log', iLog, '--base-url', base, '--cookies', cookiesPath]);
  let hiJson = null;
  try { hiJson = JSON.parse(hi.stdout); } catch {}
  const iEntries = readFileSync(iLog, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  check('I credits spend surfaced in result', hiJson?.creditsUsed === 3 && hiJson?.creditsWarning === true, hi.stdout.slice(0, 160));
  check('I credits_spend logged loudly', iEntries.some((e) => e.kind === 'credits_spend' && e.used === 3));
  await queue('conv-i2', [
    { text: 'Free.\n\n```done\n{"summary": "free"}\n```', control: [{ type: 'credits', used: 0 }] },
  ]);
  const i2Log = join(tmp, 'harness-i2.jsonl');
  const hi2 = await runNode(HARNESS, ['--workdir', fixI, '--conversation', 'conv-i2', '--task', 'free check', '--gate', 'true', '--log', i2Log, '--base-url', base, '--cookies', cookiesPath]);
  let hi2Json = null;
  try { hi2Json = JSON.parse(hi2.stdout); } catch {}
  const i2Entries = readFileSync(i2Log, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  check('I zero credits stays quiet', hi2Json?.creditsUsed === 0 && !i2Entries.some((e) => e.kind === 'credits_spend'));

  // ---------- J. cursor resume after a killed consumer ----------
  const jText = 'x'.repeat(70); // 10 deltas of 7 chars -> 14 events total
  await queue('conv-j', [{ text: jText, delayMs: 25 }]);
  const jCursorPath = join(tmp, 'j-cursor.json');
  const jScript1 = join(tmp, 'j-consume.mjs');
  writeFileSync(jScript1, `
import { writeFileSync } from 'node:fs';
import { InfinallClient } from ${JSON.stringify(join(ROOT, 'client.mjs'))};
const client = new InfinallClient({ baseUrl: ${JSON.stringify(base)}, cookiesPath: ${JSON.stringify(cookiesPath)} });
const runId = await client.startRun({ conversationId: 'conv-j', text: 'go', effort: 'medium' });
await client.streamEvents(runId, {
  onCursor: ({ lastId }) => {
    writeFileSync(${JSON.stringify(jCursorPath)}, JSON.stringify({ runId, lastId }));
    if (lastId >= 6) process.exit(0); // simulate a killed consumer
  },
});
`);
  const jScript2 = join(tmp, 'j-attach.mjs');
  writeFileSync(jScript2, `
import { readFileSync } from 'node:fs';
import { InfinallClient } from ${JSON.stringify(join(ROOT, 'client.mjs'))};
const cursor = JSON.parse(readFileSync(${JSON.stringify(jCursorPath)}, 'utf8'));
const client = new InfinallClient({ baseUrl: ${JSON.stringify(base)}, cookiesPath: ${JSON.stringify(cookiesPath)} });
let text = ''; let events = 0; let minId = Infinity;
const res = await client.attachRun(cursor.runId, {
  after: cursor.lastId,
  onEvent: (ev) => { events += 1; if (typeof ev.id === 'number') minId = Math.min(minId, ev.id); if (ev.kind === 'text') text += ev.text; },
});
console.log(JSON.stringify({ text, events, minId, status: res.status }));
`);
  const j1 = await runNode(jScript1, []);
  check('J consumer "dies" mid-stream with cursor saved', j1.code === 0 && existsSync(jCursorPath), j1.stderr.slice(-200));
  const jCursor = JSON.parse(readFileSync(jCursorPath, 'utf8'));
  check('J cursor holds runId + lastId 6', Boolean(jCursor.runId) && jCursor.lastId === 6, JSON.stringify(jCursor));
  const j2 = await runNode(jScript2, []);
  let j2Json = null;
  try { j2Json = JSON.parse(j2.stdout.trim().split('\n').pop()); } catch {}
  check('J re-attach resumes after the cursor', j2Json?.minId === 7 && j2Json?.events === 8 && j2Json?.text === jText.slice(21) && j2Json?.status === 'done', j2.stdout.slice(0, 160));

  // ---------- K. orphan adoption + stopping ----------
  const orphanClient = new InfinallClient({ baseUrl: base, cookiesPath });
  await queue('conv-orphan', [{ deltas: Array.from({ length: 30 }, (_, i) => `o${i} `), delayMs: 1000 }]);
  const orphanRunId = await orphanClient.startRun({ conversationId: 'conv-orphan', text: 'long task', effort: 'medium' });
  await queue('conv-unmarked', [{ deltas: Array.from({ length: 30 }, (_, i) => `u${i} `), delayMs: 1000 }]);
  const unmarkedRunId = await orphanClient.startRun({ conversationId: 'conv-unmarked', text: 'other task', effort: 'medium' });
  const kLogDir = join(tmp, 'klogs');
  mkdirSync(kLogDir, { recursive: true });
  writeFileSync(join(kLogDir, 'old.cursor.json'), JSON.stringify({ harnessStarted: true, sessionId: 'crashed-session', conversationId: 'conv-orphan', runId: orphanRunId, lastId: 3, status: 'in_flight' }));
  await queue('conv-k', [{ text: 'Quick done.\n\n```done\n{"summary": "k"}\n```' }]);
  const fixK = join(tmp, 'fix-k');
  mkdirSync(fixK, { recursive: true });
  const hk = await runNode(HARNESS, ['--workdir', fixK, '--conversation', 'conv-k', '--task', 'quick', '--gate', 'true', '--log', join(kLogDir, 'k.jsonl'), '--base-url', base, '--cookies', cookiesPath]);
  let hkJson = null;
  try { hkJson = JSON.parse(hk.stdout); } catch {}
  check('K harness completes with orphans present', hkJson?.ok === true, hk.stdout.slice(0, 160));
  check('K marked orphan stopped, unmarked only reported',
    hkJson?.orphans?.stopped?.includes(orphanRunId) && hkJson?.orphans?.unmarked?.includes(unmarkedRunId) && !hkJson?.orphans?.stopped?.includes(unmarkedRunId),
    JSON.stringify(hkJson?.orphans));
  const kState = await getState();
  check('K stub confirms the stop', kState.runs.find((r) => r.id === orphanRunId)?.stopped === true && kState.runs.find((r) => r.id === unmarkedRunId)?.stopped === false);

  // ---------- K2. --resume adopts the crashed session's run ----------
  const fixK2 = join(tmp, 'fix-k2');
  mkdirSync(fixK2, { recursive: true });
  await queue('conv-adopt', [
    { text: 'Writing the marker.\n\n```tool\n{"tool": "write_file", "args": {"path": "marker2.txt", "content": "adopted\\n"}}\n```', delayMs: 20 },
    { text: 'Done.\n\n```done\n{"summary": "adopted and finished"}\n```' },
  ]);
  const adoptRunId = await orphanClient.startRun({ conversationId: 'conv-adopt', text: 'the original task', effort: 'medium' });
  const k2LogDir = join(tmp, 'k2logs');
  mkdirSync(k2LogDir, { recursive: true });
  writeFileSync(join(k2LogDir, 'prev.cursor.json'), JSON.stringify({ harnessStarted: true, sessionId: 'crashed-session', conversationId: 'conv-adopt', runId: adoptRunId, lastId: 0, status: 'in_flight' }));
  const hk2 = await runNode(HARNESS, ['--workdir', fixK2, '--conversation', 'conv-adopt', '--task', 'the original task', '--resume', '--gate', 'true', '--log', join(k2LogDir, 'k2.jsonl'), '--base-url', base, '--cookies', cookiesPath]);
  let hk2Json = null;
  try { hk2Json = JSON.parse(hk2.stdout); } catch {}
  check('K2 resume adopts and finishes', hk2Json?.ok === true && hk2Json?.orphans?.adopted === adoptRunId && hk2Json?.turns === 2, hk2.stdout.slice(0, 200));
  check('K2 adopted turn executed its tool call', existsSync(join(fixK2, 'marker2.txt')));
  const k2State = await getState();
  check('K2 no duplicate send for the adopted turn', k2State.runs.filter((r) => r.conversation_id === 'conv-adopt').length === 2, `runs=${k2State.runs.filter((r) => r.conversation_id === 'conv-adopt').length}`);

  // ---------- L. error taxonomy ----------
  await inject('refresh', 401, 1);
  const lAuth = await runNode(CLI, ['auth', ...cliArgs]);
  let lAuthJson = null;
  try { lAuthJson = JSON.parse(lAuth.stdout); } catch {}
  check('L 401 -> auth_dead', lAuth.code === 1 && lAuthJson?.kind === 'auth_dead', lAuth.stdout.slice(0, 160));
  const refreshBefore = (await getState()).counts.refresh;
  await inject('refresh', 429, 1);
  const l429 = await runNode(CLI, ['auth', ...cliArgs]);
  let l429Json = null;
  try { l429Json = JSON.parse(l429.stdout); } catch {}
  const refreshDelta = (await getState()).counts.refresh - refreshBefore;
  check('L 429 -> rate_limited, exactly one attempt', l429Json?.kind === 'rate_limited' && refreshDelta === 1, `delta=${refreshDelta} out=${l429.stdout.slice(0, 100)}`);
  await inject('refresh', 500, 3);
  const l500 = await runNode(CLI, ['auth', ...cliArgs]);
  let l500Json = null;
  try { l500Json = JSON.parse(l500.stdout); } catch {}
  check('L 500 x3 -> transient after retries', l500Json?.kind === 'transient', l500.stdout.slice(0, 160));
  await inject('conversations', 403, 1);
  const lList = await runNode(CLI, ['list', ...cliArgs]);
  let lListJson = null;
  try { lListJson = JSON.parse(lList.stdout); } catch {}
  check('L 403 -> waf_block', lListJson?.kind === 'waf_block', lList.stdout.slice(0, 160));
  let goneErr = null;
  try {
    await client.streamEvents('run-does-not-exist', { maxReconnects: 1 });
  } catch (e) {
    goneErr = e;
  }
  check('L events 404 -> run_gone', goneErr?.kind === 'run_gone', goneErr?.message?.slice(0, 60));

  // ---------- M. tool polish ----------
  const tb = new ToolBox(fixI);
  const big = await tb.call('bash', { command: 'seq 1 5000' });
  check('M big bash output head+tail trimmed',
    big.ok && big.output.length <= OUTPUT_CAP + 200 && big.output.includes('[trimmed') && big.output.startsWith('1\n2') && big.output.trimEnd().endsWith('5000'),
    `len=${big.output?.length}`);
  const ed = await tb.call('edit_file', { path: 'ok.txt', old: 'fine', new: 'great\nbetter' });
  check('M edit_file reports line diff', ed.ok && ed.linesAdded === 2 && ed.linesRemoved === 1, JSON.stringify(ed));
  const wf1 = await tb.call('write_file', { path: 'fresh.txt', content: 'a\nb\n' });
  const wf2 = await tb.call('write_file', { path: 'fresh.txt', content: 'a\nb\nc\n' });
  check('M write_file created + diff summary', wf1.created === true && wf2.created === false && wf2.linesAdded === 1 && wf2.linesRemoved === 0, JSON.stringify(wf2));

  // ---------- N. fresh-conversation strategy ----------
  const nLog = join(tmp, 'harness-n.jsonl');
  const hn = await runNode(HARNESS, ['--workdir', fixI, '--task', 'unscripted', '--gate', 'true', '--log', nLog, '--base-url', base, '--cookies', cookiesPath]);
  let hnJson = null;
  try { hnJson = JSON.parse(hn.stdout); } catch {}
  check('N fresh conversation generated + recorded',
    /^conversation-/.test(hnJson?.conversationId ?? '') && hnJson?.strategy === 'fresh' && hnJson?.status === 'stalled',
    hn.stdout.slice(0, 160));
  const nState = await getState();
  const nConv = nState.conversations.find((c) => c.id === hnJson?.conversationId);
  check('N stub holds the fresh conversation', Boolean(nConv) && nConv.messages.filter((m) => m.role === 'user').length === 2, JSON.stringify(nConv?.messages?.length));

  // ---------- O. summary maintenance ----------
  await queue('conv-sum', [
    { text: 'Reading.\n\n```tool\n{"tool": "read_file", "args": {"path": "ok.txt"}}\n```', control: [{ type: 'summary', text: 'SUMMARY-TEXT', through: 2, hash: 'abc123' }] },
    { text: 'Done.\n\n```done\n{"summary": "summarised"}\n```' },
  ]);
  const oLog = join(tmp, 'harness-o.jsonl');
  const ho = await runNode(HARNESS, ['--workdir', fixI, '--conversation', 'conv-sum', '--task', 'summary check', '--gate', 'true', '--log', oLog, '--base-url', base, '--cookies', cookiesPath]);
  let hoJson = null;
  try { hoJson = JSON.parse(ho.stdout); } catch {}
  const sumRuns = (await getState()).runs.filter((r) => r.conversation_id === 'conv-sum');
  let echoed = null;
  try { echoed = JSON.parse(sumRuns[1]?.summary ?? 'null'); } catch {}
  check('O summary captured and echoed on the next send', hoJson?.ok === true && echoed?.text === 'SUMMARY-TEXT' && echoed?.through === 2, JSON.stringify(sumRuns.map((r) => r.summary)));

  // ---------- P. stall watchdog: silent gaps are liveness, not death ----------
  const pText = 'aabbccdd';
  await queue('conv-stall1', [{ deltas: ['aa', 'bb', 'cc', 'dd'], gapAtEvent: 3, gapMs: 900, delayMs: 10 }]);
  const pRun1 = await client.startRun({ conversationId: 'conv-stall1', text: 'go', effort: 'medium' });
  const pRes1 = await client.attachRun(pRun1, { stallMs: 5000 });
  await queue('conv-stall2', [{ deltas: ['aa', 'bb', 'cc', 'dd'], gapAtEvent: 3, gapMs: 900, delayMs: 10 }]);
  const pRun2 = await client.startRun({ conversationId: 'conv-stall2', text: 'go', effort: 'medium' });
  const pRes2 = await client.attachRun(pRun2, { stallMs: 250 });
  const pState = await getState();
  const pConn1 = pState.runs.find((r) => r.id === pRun1)?.connections;
  const pConn2 = pState.runs.find((r) => r.id === pRun2)?.connections;
  check('P generous stall rides out the gap (1 connection)', pRes1.content === pText && pConn1 === 1, `connections=${pConn1}`);
  check('P tight stall aborts, resumes, still completes', pRes2.content === pText && pConn2 >= 2, `connections=${pConn2}`);

  // ---------- Q. attachments (files ride the send; app rules enforced) ----------
  const mdPath = join(tmp, 'note.md');
  writeFileSync(mdPath, '# Fixture note\n\nSome text.\n');
  const pngPath = join(tmp, 'dot.png');
  writeFileSync(pngPath, Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3, 4]));
  await queue('conv-att', [{ text: 'Got your files.' }]);
  const attRes = await client.runReply({
    conversationId: 'conv-att',
    text: 'see attached',
    effort: 'medium',
    attachments: [{ path: mdPath }, { path: pngPath }],
  });
  const attRun = (await getState()).runs.find((r) => r.conversation_id === 'conv-att');
  check('Q send with attachments completes', attRes.content === 'Got your files.', attRes.content?.slice(0, 40));
  check(
    'Q stub received both files (names + sizes)',
    attRun?.files?.length === 2 &&
      attRun.files[0].name === 'note.md' &&
      attRun.files[0].size === 27 &&
      attRun.files[1].name === 'dot.png' &&
      attRun.files[1].size === 12,
    JSON.stringify(attRun?.files),
  );
  check(
    'Q attachments_meta carries id/kind/name per file',
    Array.isArray(attRun?.attachments_meta) &&
      attRun.attachments_meta.length === 2 &&
      attRun.attachments_meta[0].kind === 'text' &&
      attRun.attachments_meta[0].name === 'note.md' &&
      attRun.attachments_meta[1].kind === 'image' &&
      /^[0-9a-f-]{36}$/.test(attRun.attachments_meta[0].id ?? ''),
    JSON.stringify(attRun?.attachments_meta),
  );
  await queue('conv-att2', [{ text: 'CLI attach ok.' }]);
  const qCli = await runNode(CLI, ['send', 'conv-att2', '--text', 'with files', '--attach', mdPath, '--attach', pngPath, '--json', ...cliArgs]);
  let qCliJson = null;
  try { qCliJson = JSON.parse(qCli.stdout); } catch {}
  const att2Run = (await getState()).runs.find((r) => r.conversation_id === 'conv-att2');
  check('Q CLI send --attach x2 works', qCliJson?.content === 'CLI attach ok.' && qCliJson?.attachments?.length === 2 && att2Run?.files?.length === 2, qCli.stdout.slice(0, 140));
  const chatBeforeQ = (await getState()).counts.chat;
  const xlsxPath = join(tmp, 'sheet.xlsx');
  writeFileSync(xlsxPath, 'fake spreadsheet');
  let xErr = null;
  try {
    await client.runReply({ conversationId: 'conv-att3', text: 'x', effort: 'medium', attachments: [{ path: xlsxPath }] });
  } catch (e) { xErr = e; }
  check('Q xlsx refused like the app refuses it', xErr?.kind === 'attach_refused', xErr?.message?.slice(0, 60));
  const bigPath = join(tmp, 'big.txt');
  writeFileSync(bigPath, Buffer.alloc(0x1400001, 0x61)); // 20 MiB + 1 byte
  let bigErr = null;
  try {
    await client.runReply({ conversationId: 'conv-att3', text: 'x', effort: 'medium', attachments: [{ path: bigPath }] });
  } catch (e) { bigErr = e; }
  check('Q oversize (>20 MB) refused', bigErr?.kind === 'attach_refused' && /larger than 20 MB/.test(bigErr?.message ?? ''), bigErr?.message?.slice(0, 70));
  check('Q refusals never reached the API', (await getState()).counts.chat === chatBeforeQ);
  await queue('conv-att4', [{ text: 'never mind' }]);
  await inject('chat', 403, 1);
  let upErr = null;
  try {
    await client.runReply({ conversationId: 'conv-att4', text: 'x', effort: 'medium', attachments: [{ path: mdPath }] });
  } catch (e) { upErr = e; }
  check('Q send failure with attachment surfaces its kind', upErr?.kind === 'waf_block', upErr?.message?.slice(0, 60));
  await queue('conv-hatt', [{ text: 'Done with file.\n\n```done\n{"summary": "hatt"}\n```' }]);
  const fixAtt = join(tmp, 'fix-att');
  mkdirSync(fixAtt, { recursive: true });
  const hAtt = await runNode(HARNESS, ['--workdir', fixAtt, '--conversation', 'conv-hatt', '--task', 'look at the note', '--attach', mdPath, '--gate', 'true', '--log', join(tmp, 'harness-att.jsonl'), '--base-url', base, '--cookies', cookiesPath]);
  let hAttJson = null;
  try { hAttJson = JSON.parse(hAtt.stdout); } catch {}
  const hAttRun = (await getState()).runs.find((r) => r.conversation_id === 'conv-hatt');
  check('Q harness --attach rides the task message', hAttJson?.ok === true && hAttRun?.files?.length === 1 && hAttRun.files[0].name === 'note.md', hAtt.stdout.slice(0, 140));

  // ---------- R. artifacts (list + download, parsed from message content) ----------
  const emptyArts = await client.listArtifacts();
  check('R artifacts list starts empty', Array.isArray(emptyArts) && emptyArts.length === 0);
  const seedRes = await fetch(`${base}/__artifacts`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      messages: [
        {
          conversation_id: 'conv-art1',
          role: 'assistant',
          content:
            'Here is the plan.\n\n```artifact\n<!-- title: Study Plan -->\n<!-- type: doc -->\n# Plan\n\nRevise optics.\n```\n\nDone.',
        },
        {
          conversation_id: 'conv-art1',
          role: 'assistant',
          content:
            'And a page:\n\n```artifact\n<!-- title: Landing -->\n<!-- type: html -->\n<h1>Hi</h1>\n```',
        },
      ],
    }),
  });
  check('R stub seeds artifacts', seedRes.ok);
  const arts = await client.listArtifacts();
  check(
    'R list parses title/type/id/version',
    arts.length === 2 &&
      arts[0].title === 'Study Plan' &&
      arts[0].type === 'doc' &&
      arts[0].id === 'a_study-plan' &&
      arts[0].version === 1 &&
      arts[0].conversationId === 'conv-art1' &&
      arts[1].title === 'Landing' &&
      arts[1].type === 'html',
    JSON.stringify(arts.map(({ body, ...r }) => r)),
  );
  check(
    'R body is header-free content',
    arts[0].body === '# Plan\n\nRevise optics.' && arts[1].body === '<h1>Hi</h1>',
    JSON.stringify(arts.map((a) => a.body)),
  );
  const rCli = await runNode(CLI, ['artifacts', ...cliArgs]);
  let rCliJson = null;
  try { rCliJson = JSON.parse(rCli.stdout); } catch {}
  check('R CLI artifacts lists both', rCliJson?.count === 2 && rCliJson?.artifacts?.[0]?.id === 'a_study-plan', rCli.stdout.slice(0, 140));
  const planOut = join(tmp, 'plan-out.md');
  const rGet = await runNode(CLI, ['artifacts-get', 'a_study-plan', '--out', planOut, ...cliArgs]);
  let rGetJson = null;
  try { rGetJson = JSON.parse(rGet.stdout); } catch {}
  check(
    'R CLI artifacts-get downloads the body',
    rGetJson?.savedTo === planOut && readFileSync(planOut, 'utf8') === '# Plan\n\nRevise optics.',
    rGet.stdout.slice(0, 140),
  );
  let nfErr = null;
  try {
    await client.getArtifact('a_missing');
  } catch (e) { nfErr = e; }
  check('R unknown artifact -> not_found', nfErr?.kind === 'not_found', nfErr?.message?.slice(0, 50));

  // ---------- S. supervisor (autoresume) ----------
  // NOTE (2026-12-06, deliberate behaviour change): a harness child
  // now heals a transient turn failure IN-PROCESS (turn auto-retry,
  // section V), so a scripted transient death no longer kills the
  // child. The S/S2/S3 sections are about the SUPERVISOR layer, so
  // their children run with the in-process retry OFF — isolating the
  // process-level relaunch behaviour under test, unchanged.
  const svArgs = (log, extra = []) => [
    '--gate', 'true', '--log', log, '--base-url', base, '--cookies', cookiesPath,
    '--turn-retry-delays-ms', 'off',
    '--sv-poll-ms', '100', '--sv-backoff-ms', '100', '--sv-stall-ms', '20000', ...extra,
  ];
  const readLogEntries = (p) =>
    existsSync(p) ? readFileSync(p, 'utf8').trim().split('\n').filter(Boolean).map((l) => JSON.parse(l)) : [];

  // S(a): child dies mid-run (its first send is 500'd twice) -> relaunched -> completes.
  const svWorkA = join(tmp, 'sv-a');
  mkdirSync(svWorkA, { recursive: true });
  writeFileSync(join(svWorkA, 'note.txt'), 'supervisor fixture\n');
  await queue('conv-sva', [
    { text: 'Reading.\n\n```tool\n{"tool": "read_file", "args": {"path": "note.txt"}}\n```' },
    { text: 'Done.\n\n```done\n{"summary": "sv a done"}\n```' },
  ]);
  await inject('chat', 500, 2); // launch 1's send POST + its one retry both fail -> transient death, no harness_end
  const svLogA = join(tmp, 'sv-a.jsonl');
  const sa = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-sva', '--task', 'read the note then finish', ...svArgs(svLogA)], { timeoutMs: 90000 });
  let saJson = null;
  try { saJson = JSON.parse(sa.stdout); } catch {}
  check('S(a) supervisor relaunches a dead child and finishes done', sa.code === 0 && saJson?.ok === true && saJson?.status === 'done', sa.stdout.slice(0, 200) + sa.stderr.slice(-200));
  check('S(a) exactly two launches, second log has harness_end done',
    saJson?.launches === 2 && readLogEntries(join(tmp, 'sv-a-2.jsonl')).some((e) => e.kind === 'harness_end' && e.status === 'done'),
    `launches=${saJson?.launches}`);
  const svaConv = (await getState()).conversations.find((c) => c.id === 'conv-sva');
  check('S(a) relaunch sent the continue-task to the same conversation',
    Boolean(svaConv) && svaConv.messages[0]?.role === 'user' && svaConv.messages[0].content.includes('Continue the task in this workdir'),
    JSON.stringify(svaConv?.messages?.[0]?.content?.slice(0, 60)));
  const saState = JSON.parse(readFileSync(`${svLogA}.supervise.json`, 'utf8'));
  check('S(a) state file records the finished supervision', saState.status === 'done' && saState.launches === 2, `status=${saState.status}`);

  // S(b): a child that ends with harness_end is NOT relaunched.
  await queue('conv-svb', [{ text: 'Done.\n\n```done\n{"summary": "sv b"}\n```' }]);
  const svLogB = join(tmp, 'sv-b.jsonl');
  const sb = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svb', '--task', 'quick task', ...svArgs(svLogB)], { timeoutMs: 90000 });
  let sbJson = null;
  try { sbJson = JSON.parse(sb.stdout); } catch {}
  check('S(b) clean harness_end -> single launch, exit 0',
    sb.code === 0 && sbJson?.launches === 1 && !existsSync(join(tmp, 'sv-b-2.jsonl')),
    `launches=${sbJson?.launches} code=${sb.code}`);

  // S(c): a credits spend stops supervision — the live child is killed, never relaunched.
  await queue('conv-svc', [
    { text: 'Working.\n\n```tool\n{"tool": "read_file", "args": {"path": "note.txt"}}\n```', control: [{ type: 'credits', used: 3 }] },
    { deltas: Array.from({ length: 40 }, (_, i) => `slow${i} `), delayMs: 60 },
  ]);
  const svLogC = join(tmp, 'sv-c.jsonl');
  const sc = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svc', '--task', 'spend then dawdle', ...svArgs(svLogC)], { timeoutMs: 90000 });
  let scJson = null;
  try { scJson = JSON.parse(sc.stdout); } catch {}
  const scEntries = readLogEntries(svLogC);
  check('S(c) credits spend stops the supervisor (no relaunch)',
    sc.code !== 0 && scJson?.reason === 'credits_spend' && scJson?.launches === 1 && !existsSync(join(tmp, 'sv-c-2.jsonl')),
    `reason=${scJson?.reason} launches=${scJson?.launches} code=${sc.code}`);
  check('S(c) child was killed mid-run after the spend (no harness_end)',
    scEntries.some((e) => e.kind === 'credits_spend') && !scEntries.some((e) => e.kind === 'harness_end'),
    `kinds=${scEntries.map((e) => e.kind).join(',')}`);

  // S(d): a child that keeps dying instantly hits the launch cap.
  await inject('chat', 500, 100);
  const svLogD = join(tmp, 'sv-d.jsonl');
  const sd = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svd', '--task', 'doomed task', ...svArgs(svLogD, ['--sv-max-launches', '3', '--sv-backoff-ms', '50'])], { timeoutMs: 90000 });
  let sdJson = null;
  try { sdJson = JSON.parse(sd.stdout); } catch {}
  check('S(d) max-launches cap honoured on a repeatedly dying child',
    sd.code !== 0 && sdJson?.reason === 'max_launches' && sdJson?.launches === 3 &&
      existsSync(join(tmp, 'sv-d-2.jsonl')) && existsSync(join(tmp, 'sv-d-3.jsonl')) && !existsSync(join(tmp, 'sv-d-4.jsonl')),
    `reason=${sdJson?.reason} launches=${sdJson?.launches} code=${sd.code}`);

  // S(e): a second supervisor for the same log is refused while pids are live.
  const svLogE = join(tmp, 'sv-e.jsonl');
  writeFileSync(`${svLogE}.supervise.json`, JSON.stringify({
    version: 1, supervisorPid: process.pid, childPid: process.pid, status: 'running', launches: 1, logs: [],
  }));
  const se = await runNode(SUPERVISE, ['--workdir', svWorkA, '--task', 'should never run', ...svArgs(svLogE)], { timeoutMs: 30000 });
  let seJson = null;
  try { seJson = JSON.parse(se.stdout); } catch {}
  check('S(e) live state file -> second supervisor refused, nothing launched',
    se.code !== 0 && seJson?.reason === 'already_running' && !existsSync(svLogE),
    `reason=${seJson?.reason} code=${se.code}`);

  // ---------- S2. supervisor cookie seeding (parallel rounds) ----------
  // Scratch lives under the workspace, NOT /tmp: a seeded copy must
  // never sit on the tmpfs this VM wipes — that is the rule under test.
  const seedScratch = join(ROOT, 'test', `.seed-scratch-${process.pid}-${Date.now()}`);
  mkdirSync(seedScratch, { recursive: true });
  const jarWithMarker = (marker) => JSON.stringify([
    { name: 'refresh_token', value: 'stub-refresh-initial', domain: 'api.infinall.ai', path: '/' },
    { name: 'seed_marker', value: marker, domain: 'api.infinall.ai', path: '/' },
  ], null, 2);
  const svSeedArgs = (log, extra = []) => [
    '--gate', 'true', '--log', log, '--base-url', base,
    '--sv-poll-ms', '100', '--sv-backoff-ms', '100', '--sv-stall-ms', '20000', ...extra,
  ];
  const jarOf = (p) => JSON.parse(readFileSync(p, 'utf8'));
  const markerOf = (p) => jarOf(p).find((c) => c.name === 'seed_marker')?.value;
  const tokenOf = (p) => jarOf(p).find((c) => c.name === 'refresh_token')?.value;

  // S(d) injected 100 chat failures and its 3 doomed launches only
  // burned a few; the rest would poison every successful send below.
  // Drain the pool: one raw POST per remaining failure, stopping
  // when the stub stops answering with the injected error.
  for (let i = 0; i < 300; i += 1) {
    const fd = new FormData();
    fd.append('message', 'drain');
    fd.append('conversation_id', 'conv-drain');
    const r = await fetch(`${base}/api/v1/chat/api/chat`, { method: 'POST', body: fd });
    const body = await r.json().catch(() => ({}));
    if (body?.error !== 'injected failure') break;
  }

  // ---------- S4. harness_end "stalled" is a stuck death, not a stop ----------
  // The r7-board casualty (2026-12-07): the harness ended itself
  // with status "stalled", the supervisor reported reason
  // harness_end, and the watchdog's never-set parked the round
  // forever. A stall must flow into backoff-and-relaunch like the
  // other stuck deaths; a cap reached that way stops as "stalled".
  // Two plain replies (no tool blocks, no done) stall one launch:
  // the first earns a nudge, the second ends the run stalled.

  // S4(a): stalled launch 1 -> relaunched -> launch 2 completes.
  await queue('conv-svstall', [
    { text: 'Just prose, no tools.' },
    { text: 'Still prose, no tools.' },
    { text: 'Done.\n\n```done\n{"summary": "sv stall recovered"}\n```' },
  ]);
  const svLogSt = join(tmp, 'sv-stall.jsonl');
  const sSt = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svstall', '--task', 'stall then finish', ...svArgs(svLogSt)], { timeoutMs: 90000 });
  let sStJson = null;
  try { sStJson = JSON.parse(sSt.stdout); } catch {}
  check('S4(a) a harness_end "stalled" child is relaunched and finishes done',
    sSt.code === 0 && sStJson?.status === 'done' && sStJson?.launches === 2 &&
      readLogEntries(svLogSt).some((e) => e.kind === 'harness_end' && e.status === 'stalled') &&
      readLogEntries(join(tmp, 'sv-stall-2.jsonl')).some((e) => e.kind === 'harness_end' && e.status === 'done'),
    `status=${sStJson?.status} launches=${sStJson?.launches} code=${sSt.code}`);

  // S4(b): a child that stalls on every launch hits the cap and
  // stops with reason "stalled" (NOT harness_end, NOT max_launches).
  await queue('conv-svstall2', [
    { text: 'Prose only.' },
    { text: 'Prose only again.' },
    { text: 'Prose only, launch two.' },
    { text: 'Prose only again, launch two.' },
  ]);
  const svLogSt2 = join(tmp, 'sv-stall2.jsonl');
  const sSt2 = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svstall2', '--task', 'always stalls', ...svArgs(svLogSt2, ['--sv-max-launches', '2', '--sv-backoff-ms', '50'])], { timeoutMs: 90000 });
  let sSt2Json = null;
  try { sSt2Json = JSON.parse(sSt2.stdout); } catch {}
  const sSt2State = JSON.parse(readFileSync(`${svLogSt2}.supervise.json`, 'utf8'));
  check('S4(b) a repeatedly stalling child stops at the cap with reason "stalled"',
    sSt2.code !== 0 && sSt2Json?.reason === 'stalled' && sSt2Json?.launches === 2 && sSt2State.reason === 'stalled',
    `reason=${sSt2Json?.reason} launches=${sSt2Json?.launches} code=${sSt2.code}`);

  // S4(c): a NON-stalled, non-done harness_end (turn_cap, via
  // --max-turns 1) still stops as harness_end, single launch —
  // the deliberate-stop behaviour is unchanged for other statuses.
  await queue('conv-svcap', [
    { text: 'Reading.\n\n```tool\n{"tool": "read_file", "args": {"path": "note.txt"}}\n```' },
  ]);
  const svLogCap = join(tmp, 'sv-cap.jsonl');
  const sCap = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svcap', '--task', 'one turn only', '--max-turns', '1', ...svArgs(svLogCap)], { timeoutMs: 90000 });
  let sCapJson = null;
  try { sCapJson = JSON.parse(sCap.stdout); } catch {}
  check('S4(c) a harness_end "turn_cap" child still stops as harness_end (no relaunch)',
    sCap.code !== 0 && sCapJson?.reason === 'harness_end' && sCapJson?.harnessStatus === 'turn_cap' && sCapJson?.launches === 1 &&
      !existsSync(join(tmp, 'sv-cap-2.jsonl')),
    `reason=${sCapJson?.reason} harnessStatus=${sCapJson?.harnessStatus} launches=${sCapJson?.launches} code=${sCap.code}`);

  // S(f): first start seeds the round copy; the harness runs on the copy, the master is untouched.
  const seedMasterPath = join(seedScratch, 'master.json');
  writeFileSync(seedMasterPath, jarWithMarker('v1'), { mode: 0o600 });
  chmodSync(seedMasterPath, 0o600);
  const seedMasterBytes = readFileSync(seedMasterPath, 'utf8');
  const roundCopy = join(seedScratch, 'round-cookies.json');
  const svLogF = join(seedScratch, 'sv-f.jsonl');
  await queue('conv-svf', [{ text: 'Done.\n\n```done\n{"summary": "sv f"}\n```' }]);
  const sf = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svf', '--task', 'seeded round trip',
    ...svSeedArgs(svLogF, ['--sv-seed-cookies', seedMasterPath, '--sv-cookies-out', roundCopy])], { timeoutMs: 90000 });
  let sfJson = null;
  try { sfJson = JSON.parse(sf.stdout); } catch {}
  check('S(f) seeded run finishes done and reports the copy path',
    sf.code === 0 && sfJson?.status === 'done' && sfJson?.cookiesCopy === roundCopy,
    `code=${sf.code} cookiesCopy=${sfJson?.cookiesCopy}`);
  check('S(f) copy exists with 0600 permissions',
    existsSync(roundCopy) && (statSync(roundCopy).mode & 0o777) === 0o600,
    existsSync(roundCopy) ? `mode=${(statSync(roundCopy).mode & 0o777).toString(8)}` : 'missing');
  check('S(f) harness ran on the copy (its token rotated, marker preserved)',
    tokenOf(roundCopy)?.startsWith('stub-rotated-') && markerOf(roundCopy) === 'v1',
    `token=${tokenOf(roundCopy)} marker=${markerOf(roundCopy)}`);
  // Deliberate behaviour change (session protocol, 2026-12-06): the
  // round now WRITES BACK its rotated token to the master at exit, so
  // the master always holds a current token. (Before the fix this
  // check asserted the opposite — the master was never written, which
  // is exactly how it went stale and stranded every round.)
  check('S(f) write-back: the master ends with the round copy\'s rotated token',
    tokenOf(seedMasterPath) === tokenOf(roundCopy) && tokenOf(seedMasterPath)?.startsWith('stub-rotated-'),
    `master=${tokenOf(seedMasterPath)} copy=${tokenOf(roundCopy)}`);
  check('S(f) report shows the live session state + sync record',
    sfJson?.sessionState === 'live' && (sfJson?.cookieSyncs ?? []).some((s) => s.to === seedMasterPath && s.action === 'adopted'),
    `sessionState=${sfJson?.sessionState} syncs=${(sfJson?.cookieSyncs ?? []).length}`);
  void seedMasterBytes;
  const sfState = JSON.parse(readFileSync(`${svLogF}.supervise.json`, 'utf8'));
  check('S(f) state file records the copy + seed action',
    sfState.cookiesCopy === roundCopy && sfState.cookiesSeedAction === 'seeded',
    `cookiesCopy=${sfState.cookiesCopy} action=${sfState.cookiesSeedAction}`);

  // S(g): a restart with the same state file reuses the copy — never re-seeds over the live chain.
  writeFileSync(seedMasterPath, jarWithMarker('v2'), { mode: 0o600 }); // the master "moved on" between starts
  chmodSync(seedMasterPath, 0o600);
  await queue('conv-svg', [{ text: 'Done.\n\n```done\n{"summary": "sv g"}\n```' }]);
  const sg = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svg', '--task', 'restart round trip',
    ...svSeedArgs(svLogF, ['--sv-seed-cookies', seedMasterPath, '--sv-cookies-out', roundCopy])], { timeoutMs: 90000 });
  let sgJson = null;
  try { sgJson = JSON.parse(sg.stdout); } catch {}
  check('S(g) restart finishes done on the same copy',
    sg.code === 0 && sgJson?.status === 'done' && sgJson?.cookiesCopy === roundCopy,
    `code=${sg.code} cookiesCopy=${sgJson?.cookiesCopy}`);
  check('S(g) copy was reused, not re-seeded (marker still v1, not the master\'s v2)',
    markerOf(roundCopy) === 'v1', `marker=${markerOf(roundCopy)}`);
  const sgState = JSON.parse(readFileSync(`${svLogF}.supervise.json`, 'utf8'));
  check('S(g) state file records the reuse', sgState.cookiesSeedAction === 'reused', `action=${sgState.cookiesSeedAction}`);

  // S(h): an out path under /tmp is refused before any network use.
  const tmpOut = join(tmpdir(), `sv-seed-refused-${process.pid}.json`);
  const svLogH = join(seedScratch, 'sv-h.jsonl');
  const sh = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svh', '--task', 'never runs',
    ...svSeedArgs(svLogH, ['--sv-seed-cookies', seedMasterPath, '--sv-cookies-out', tmpOut])], { timeoutMs: 30000 });
  let shJson = null;
  try { shJson = JSON.parse(sh.stdout); } catch {}
  check('S(h) /tmp out path refused with a clear seed_error',
    sh.code === 2 && shJson?.reason === 'seed_error' && String(shJson?.error ?? '').includes('/tmp'),
    `code=${sh.code} reason=${shJson?.reason} error=${String(shJson?.error ?? '').slice(0, 60)}`);
  check('S(h) refusal created nothing (no copy, no state, no log)',
    !existsSync(tmpOut) && !existsSync(`${svLogH}.supervise.json`) && !existsSync(svLogH));
  const shStubState = await getState();
  check('S(h) refusal was pre-network (stub never saw the conversation)',
    !shStubState.conversations.some((c) => c.id === 'conv-svh'));

  // S(i): explicit --cookies without seed flags behaves exactly as before.
  const explicitPath = join(seedScratch, 'explicit.json');
  writeFileSync(explicitPath, jarWithMarker('x1'), { mode: 0o600 });
  chmodSync(explicitPath, 0o600);
  const svLogI = join(seedScratch, 'sv-i.jsonl');
  await queue('conv-svi', [{ text: 'Done.\n\n```done\n{"summary": "sv i"}\n```' }]);
  const si = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svi', '--task', 'explicit cookies',
    '--gate', 'true', '--log', svLogI, '--base-url', base, '--cookies', explicitPath,
    '--sv-poll-ms', '100', '--sv-backoff-ms', '100', '--sv-stall-ms', '20000'], { timeoutMs: 90000 });
  let siJson = null;
  try { siJson = JSON.parse(si.stdout); } catch {}
  check('S(i) explicit --cookies run finishes done', si.code === 0 && siJson?.status === 'done', `code=${si.code}`);
  check('S(i) the explicit file was the one used (rotated) and no copy was recorded',
    tokenOf(explicitPath)?.startsWith('stub-rotated-') &&
      JSON.parse(readFileSync(`${svLogI}.supervise.json`, 'utf8')).cookiesCopy === undefined,
    `token=${tokenOf(explicitPath)}`);

  // S(j): --cookies disagreeing with --sv-cookies-out is refused plainly.
  const svLogJ = join(seedScratch, 'sv-j.jsonl');
  const otherCopy = join(seedScratch, 'other-copy.json');
  const sj = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svj', '--task', 'never runs',
    '--gate', 'true', '--log', svLogJ, '--base-url', base, '--cookies', explicitPath,
    '--sv-seed-cookies', seedMasterPath, '--sv-cookies-out', otherCopy,
    '--sv-poll-ms', '100'], { timeoutMs: 30000 });
  let sjJson = null;
  try { sjJson = JSON.parse(sj.stdout); } catch {}
  check('S(j) conflicting --cookies / --sv-cookies-out refused, nothing launched',
    sj.code === 2 && sjJson?.reason === 'seed_error' && !existsSync(svLogJ) && !existsSync(otherCopy),
    `code=${sj.code} reason=${sjJson?.reason}`);

  // S(k): --cookies naming the out path (the manual pattern) is accepted as-is, never overwritten.
  const manualCopy = join(seedScratch, 'manual-copy.json');
  writeFileSync(manualCopy, jarWithMarker('manual'), { mode: 0o600 });
  chmodSync(manualCopy, 0o600);
  const svLogK = join(seedScratch, 'sv-k.jsonl');
  await queue('conv-svk', [{ text: 'Done.\n\n```done\n{"summary": "sv k"}\n```' }]);
  const sk = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-svk', '--task', 'manual copy round',
    '--gate', 'true', '--log', svLogK, '--base-url', base, '--cookies', manualCopy,
    '--sv-seed-cookies', seedMasterPath, '--sv-cookies-out', manualCopy,
    '--sv-poll-ms', '100', '--sv-backoff-ms', '100', '--sv-stall-ms', '20000'], { timeoutMs: 90000 });
  let skJson = null;
  try { skJson = JSON.parse(sk.stdout); } catch {}
  check('S(k) manual-pattern run finishes done and records the copy',
    sk.code === 0 && skJson?.status === 'done' && skJson?.cookiesCopy === manualCopy,
    `code=${sk.code} cookiesCopy=${skJson?.cookiesCopy}`);
  check('S(k) the manually seeded copy was accepted, not overwritten (marker intact)',
    markerOf(manualCopy) === 'manual' &&
      JSON.parse(readFileSync(`${svLogK}.supervise.json`, 'utf8')).cookiesSeedAction === 'accepted',
    `marker=${markerOf(manualCopy)}`);

  rmSync(seedScratch, { recursive: true, force: true });

  // ---------- S3. session protocol (strict refresh-token family) ----------
  // The stub now models the real server's family semantics: ONE live
  // refresh token; a refresh presenting it rotates (the presented
  // token becomes "previous"); presenting previous within graceMs
  // converges on the current token; anything older is a 401. This is
  // the machine that killed every round on 2026-12-06.
  const s3Scratch = join(ROOT, 'test', `.s3-scratch-${process.pid}-${Date.now()}`);
  mkdirSync(s3Scratch, { recursive: true });
  const postControl = async (path, body = {}) => {
    const r = await fetch(`${base}${path}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    });
    return { status: r.status, json: await r.json().catch(() => ({})) };
  };
  const setFamily = (graceMs) => postControl('/__family', { strict: true, graceMs });
  const authCli = (file) => runNode(CLI, ['auth', '--cookies', file, '--base-url', base]);
  const jarFile = (p, token) => {
    writeFileSync(
      p,
      JSON.stringify([{ name: 'refresh_token', value: token, domain: 'api.infinall.ai', path: '/' }], null, 2),
      { mode: 0o600 },
    );
    chmodSync(p, 0o600);
  };
  const svS3Args = (log, extra = []) => [
    '--gate', 'true', '--log', log, '--base-url', base,
    '--turn-retry-delays-ms', 'off',
    '--sv-poll-ms', '100', '--sv-backoff-ms', '100', '--sv-stall-ms', '20000', ...extra,
  ];
  const doneReply = (summary) => [{ text: `Done.\n\n\`\`\`done\n{"summary": "${summary}"}\n\`\`\`` }];

  // S3(a): a seeded round under the strict family finishes done, and
  // the master is written back with the copy's rotated token.
  await setFamily(60000);
  const s3MasterA = join(s3Scratch, 's3a-master.json');
  jarFile(s3MasterA, 'stub-refresh-initial');
  const s3CopyA = join(s3Scratch, 's3a-copy.json');
  const s3LogA = join(s3Scratch, 's3a.jsonl');
  await queue('conv-s3a', doneReply('s3 a'));
  const s3a = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-s3a', '--task', 'write-back round',
    ...svS3Args(s3LogA, ['--sv-seed-cookies', s3MasterA, '--sv-cookies-out', s3CopyA])], { timeoutMs: 90000 });
  let s3aJson = null;
  try { s3aJson = JSON.parse(s3a.stdout); } catch {}
  check('S3(a) seeded round finishes done under the strict family',
    s3a.code === 0 && s3aJson?.status === 'done', `code=${s3a.code} status=${s3aJson?.status} ${s3a.stdout.slice(0, 160)}`);
  check('S3(a) write-back: master and copy end on the same rotated token',
    tokenOf(s3MasterA) === tokenOf(s3CopyA) && tokenOf(s3MasterA)?.startsWith('stub-rotated-'),
    `master=${tokenOf(s3MasterA)} copy=${tokenOf(s3CopyA)}`);
  check('S3(a) report carries sessionState live + a master sync record',
    s3aJson?.sessionState === 'live' && (s3aJson?.cookieSyncs ?? []).some((s) => s.to === s3MasterA && s.action === 'adopted'),
    `sessionState=${s3aJson?.sessionState} syncs=${JSON.stringify(s3aJson?.cookieSyncs ?? [])}`);

  // S3(b): a parked copy holding a fully dead token is healed at
  // startup from a live master chain — no launch is wasted on it.
  await setFamily(60000);
  const s3MasterB = join(s3Scratch, 's3b-master.json');
  jarFile(s3MasterB, 'stub-refresh-initial');
  const bAuth1 = await authCli(s3MasterB); // adopt: previous=initial, current=R1; master file R1
  const bAuth2 = await authCli(s3MasterB); // rotate: previous=R1, current=R2; master file R2 ('initial' now fully dead)
  check('S3(b) setup: the master chain is live and rotated twice',
    bAuth1.code === 0 && bAuth2.code === 0 && tokenOf(s3MasterB)?.startsWith('stub-rotated-'),
    `codes=${bAuth1.code}/${bAuth2.code} master=${tokenOf(s3MasterB)}`);
  const s3CopyB = join(s3Scratch, 's3b-copy.json');
  jarFile(s3CopyB, 'stub-refresh-initial'); // the parked copy still holds the dead token
  const s3LogB = join(s3Scratch, 's3b.jsonl');
  writeFileSync(`${s3LogB}.supervise.json`, JSON.stringify({
    version: 1, status: 'stopped', launches: 1, cookiesCopy: s3CopyB, logs: [],
  }));
  await queue('conv-s3b', doneReply('s3 b'));
  const s3b = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-s3b', '--task', 'healed round',
    ...svS3Args(s3LogB, ['--sv-seed-cookies', s3MasterB, '--sv-cookies-out', s3CopyB])], { timeoutMs: 90000 });
  let s3bJson = null;
  try { s3bJson = JSON.parse(s3b.stdout); } catch {}
  check('S3(b) round with a dead copy token still finishes done (healed from the master)',
    s3b.code === 0 && s3bJson?.status === 'done' && s3bJson?.launches === 1,
    `code=${s3b.code} status=${s3bJson?.status} launches=${s3bJson?.launches}`);
  check('S3(b) the heal converged the copy onto the master chain',
    (s3bJson?.cookieSyncs ?? []).some((s) => s.from === s3MasterB && s.to === s3CopyB && s.action === 'adopted') &&
      tokenOf(s3CopyB) === tokenOf(s3MasterB),
    `copy=${tokenOf(s3CopyB)} master=${tokenOf(s3MasterB)}`);

  // S3(c): dead on EVERY file -> session_dead, zero launches burned.
  await setFamily(60000);
  const s3MasterC = join(s3Scratch, 's3c-master.json');
  jarFile(s3MasterC, 'stub-refresh-initial');
  await authCli(s3MasterC); // adopt: current=R1; master file holds R1
  await postControl('/__rotate'); // an external holder rotates: previous=R1, current=R2
  await postControl('/__rotate'); // and again: previous=R2, current=R3 — the master file's R1 is fully dead
  const s3CopyC = join(s3Scratch, 's3c-copy.json');
  jarFile(s3CopyC, 'stub-refresh-initial'); // long dead too
  const s3LogC = join(s3Scratch, 's3c.jsonl');
  writeFileSync(`${s3LogC}.supervise.json`, JSON.stringify({
    version: 1, status: 'stopped', launches: 1, cookiesCopy: s3CopyC, logs: [],
  }));
  const s3c = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-s3c', '--task', 'never runs',
    ...svS3Args(s3LogC, ['--sv-seed-cookies', s3MasterC, '--sv-cookies-out', s3CopyC])], { timeoutMs: 60000 });
  let s3cJson = null;
  try { s3cJson = JSON.parse(s3c.stdout); } catch {}
  check('S3(c) dead session stops as session_dead with zero launches',
    s3c.code !== 0 && s3cJson?.reason === 'session_dead' && s3cJson?.launches === 0 &&
      s3cJson?.sessionState === 'dead' && !existsSync(s3LogC),
    `code=${s3c.code} reason=${s3cJson?.reason} launches=${s3cJson?.launches} sessionState=${s3cJson?.sessionState}`);
  const s3cStub = await getState();
  check('S3(c) nothing was launched (the stub never saw the conversation)',
    !s3cStub.conversations.some((c) => c.id === 'conv-s3c'));

  // S3(d): the jar sync itself — freshness by JWT iat, 0600 writes,
  // and a stale source never clobbers a fresher destination.
  const jwtTok = (iat) => `hdr.${Buffer.from(JSON.stringify({ iat })).toString('base64url')}.sig`;
  const s3dSrc = join(s3Scratch, 's3d-src.json');
  const s3dDst = join(s3Scratch, 's3d-dst.json');
  jarFile(s3dDst, jwtTok(100));
  jarFile(s3dSrc, jwtTok(200));
  const dRes1 = syncCookieJars(s3dSrc, s3dDst);
  check('S3(d) sync adopts the jar with the newer iat',
    dRes1.action === 'adopted' && tokenOf(s3dDst) === jwtTok(200), `action=${dRes1.action}`);
  check('S3(d) the adopted jar is written 0600', (statSync(s3dDst).mode & 0o777) === 0o600);
  jarFile(s3dSrc, jwtTok(50));
  const dRes2 = syncCookieJars(s3dSrc, s3dDst);
  check('S3(d) a staler source is kept out (destination untouched)',
    dRes2.action === 'kept' && tokenOf(s3dDst) === jwtTok(200), `action=${dRes2.action}`);
  const dRes3 = syncCookieJars(join(s3Scratch, 's3d-missing.json'), s3dDst);
  check('S3(d) a missing source is a no-op', dRes3.action === 'noop' && tokenOf(s3dDst) === jwtTok(200), `action=${dRes3.action}`);
  check('S3(d) refreshTokenIat reads claims only (null for non-JWT)',
    refreshTokenIat(jwtTok(123)) === 123 && refreshTokenIat('stub-rotated-3') === null && refreshTokenIat(null) === null);

  // S3(e): mid-round rescue. Launch 1's Fable runs a bash step that
  // refreshes the MASTER chain three times (the R7 pattern: another
  // round working on the master file) — the first call converges the
  // master onto the copy's token, the next two rotate the family two
  // steps past it, so the copy's token is fully dead while the
  // master holds the current one; launch 1 then dies transiently,
  // and its relaunch dies auth_dead on the stale copy — the
  // supervisor must heal from the master and finish, in exactly 3
  // launches. (The master file is named to dodge the harness bash
  // denylist, exactly as a real session file must.)
  await setFamily(60000);
  const s3MasterE = join(s3Scratch, 's3e-session.json');
  jarFile(s3MasterE, 'stub-refresh-initial');
  const s3CopyE = join(s3Scratch, 's3e-copy.json');
  const s3LogE = join(s3Scratch, 's3e.jsonl');
  const authCmd = `node ${CLI} auth --cookies ${s3MasterE} --base-url ${base}`;
  await queue('conv-s3e', [
    { text: `Refreshing the master chain three times.\n\n\`\`\`tool\n{"tool": "bash", "args": {"command": "${authCmd} >/dev/null 2>&1; ${authCmd} >/dev/null 2>&1; ${authCmd} >/dev/null 2>&1; echo synced"}}\n\`\`\`` },
    ...doneReply('s3 e'),
  ]);
  await inject('chat', 500, 2, 1); // turn 1's send passes; turn 2's send + retry die -> launch 1 exits transiently
  const s3e = await runNode(SUPERVISE, ['--workdir', svWorkA, '--conversation', 'conv-s3e', '--task', 'rescue round',
    ...svS3Args(s3LogE, ['--sv-seed-cookies', s3MasterE, '--sv-cookies-out', s3CopyE])], { timeoutMs: 120000 });
  let s3eJson = null;
  try { s3eJson = JSON.parse(s3e.stdout); } catch {}
  check('S3(e) the rotated-past round is rescued and finishes done',
    s3e.code === 0 && s3eJson?.status === 'done', `code=${s3e.code} status=${s3eJson?.status} ${s3e.stdout.slice(0, 160)}`);
  check('S3(e) exactly 3 launches (transient death, auth death, healed run)',
    s3eJson?.launches === 3, `launches=${s3eJson?.launches}`);
  check('S3(e) the rescue converged the copy from the master, both files current at the end',
    (s3eJson?.cookieSyncs ?? []).some((s) => s.from === s3MasterE && s.to === s3CopyE && s.action === 'adopted') &&
      tokenOf(s3MasterE) === tokenOf(s3CopyE) && tokenOf(s3MasterE)?.startsWith('stub-rotated-'),
    `master=${tokenOf(s3MasterE)} copy=${tokenOf(s3CopyE)}`);

  rmSync(s3Scratch, { recursive: true, force: true });

  // ---------- T. subagents (spawn_subagent: Fable launches Fable) ----------
  // Scratch under the workspace, NOT /tmp: session files must never
  // sit on the tmpfs this VM wipes — the same rule S2/S3 work
  // under. The strict token family is S3's subject (T(i) revisits
  // it deliberately): return the stub to the historical behaviour.
  await postControl('/__family', { strict: false });
  const subScratch = join(ROOT, 'test', `.sub-scratch-${process.pid}-${Date.now()}`);
  mkdirSync(subScratch, { recursive: true });
  const queueDefault = async (replies) => {
    const r = await fetch(`${base}/__queue_default`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ replies }),
    });
    if (!r.ok) throw new Error('queue_default failed');
  };
  const leadDir = join(subScratch, 'lead');
  mkdirSync(leadDir, { recursive: true });
  writeFileSync(join(leadDir, 'note.txt'), 'lead note\n');
  writeFileSync(
    join(leadDir, 'gate.mjs'),
    `import { readFileSync } from 'node:fs';\nif (!readFileSync('note.txt', 'utf8').includes('lead note')) { console.error('gate: note.txt changed'); process.exit(1); }\nconsole.log('gate green');\n`,
  );
  const leadCookies = join(subScratch, 'lead-cookies.json');
  writeFileSync(
    leadCookies,
    JSON.stringify([{ name: 'refresh_token', value: 'stub-refresh-initial', domain: 'api.infinall.ai', path: '/' }], null, 2),
    { mode: 0o600 },
  );
  chmodSync(leadCookies, 0o600);
  const leadRun = (conv, logName, task = 'lead task') =>
    runNode(HARNESS, [
      '--workdir', leadDir, '--conversation', conv, '--task', task,
      '--gate', 'node gate.mjs', '--log', join(subScratch, logName),
      '--base-url', base, '--cookies', leadCookies,
      '--sub-sv-poll-ms', '100', '--sub-sv-backoff-ms', '100', '--sub-sv-stall-ms', '20000',
    ], { timeoutMs: 180000 });
  const spawnResultOf = (logName) =>
    readLogEntries(join(subScratch, logName)).find((e) => e.kind === 'tool_result' && e.result?.tool === 'spawn_subagent')?.result;
  const subLogEntries = (name) =>
    [join(leadDir, '_subs', '.logs', `${name}.jsonl`), join(leadDir, '_subs', '.logs', `${name}-2.jsonl`)]
      .flatMap((p) => readLogEntries(p));
  const spawnBlock = (name, extra = {}) =>
    `\`\`\`tool\n${JSON.stringify({ tool: 'spawn_subagent', args: { task: `task for ${name}`, name, effort: 'high', ...extra } })}\n\`\`\``;

  // T(a): happy path — the sub writes in its partition; its report
  // and changed-files list reach the lead; the lead's tree is untouched.
  await queueDefault([
    { text: 'Writing hello.\n\n```tool\n{"tool": "write_file", "args": {"path": "hello.txt", "content": "hello from the sub\\n"}}\n```' },
    { text: 'Done.\n\n```done\n{"summary": "SUB REPORT: wrote hello.txt with the greeting"}\n```' },
  ]);
  await queue('conv-t-lead', [
    { text: `Delegating.\n\n${spawnBlock('hello')}` },
    { text: 'Integrated.\n\n```done\n{"summary": "lead integrated the sub report"}\n```' },
  ]);
  const ta = await leadRun('conv-t-lead', 't-a.jsonl');
  let taJson = null;
  try { taJson = JSON.parse(ta.stdout); } catch {}
  const taSpawn = spawnResultOf('t-a.jsonl');
  check('T(a) lead finishes done after the sub returns', ta.code === 0 && taJson?.ok === true, ta.stdout.slice(0, 160) + ta.stderr.slice(-160));
  check('T(a) spawn result carries the sub report + changed files',
    taSpawn?.ok === true && taSpawn.report.includes('SUB REPORT') &&
      taSpawn.changedFiles?.added?.includes('hello.txt') && taSpawn.partition === '_subs/hello',
    JSON.stringify(taSpawn)?.slice(0, 200));
  check('T(a) the file exists in the partition, not in the lead tree',
    readFileSync(join(leadDir, '_subs', 'hello', 'hello.txt'), 'utf8') === 'hello from the sub\n' &&
      !existsSync(join(leadDir, 'hello.txt')));
  check('T(a) the sub shared the lead session chain (NO independent cookie copy) + a fresh conversation',
    !existsSync(join(leadDir, '_subs', '.sessions')) &&
      tokenOf(leadCookies)?.startsWith('stub-rotated-') &&
      Boolean(taSpawn?.conversationId) && taSpawn.conversationId !== 'conv-t-lead',
    `subConv=${taSpawn?.conversationId} chainToken=${tokenOf(leadCookies)}`);

  // T(b): partition isolation — a sub path escape is refused by its
  // own jail and nothing lands outside the partition.
  await queueDefault([
    { text: 'Trying to escape, then working inside.\n\n```tool\n{"tool": "write_file", "args": {"path": "../escape.txt", "content": "escaped\\n"}}\n```\n\n```tool\n{"tool": "write_file", "args": {"path": "inside.txt", "content": "inside the partition\\n"}}\n```' },
    { text: 'Done.\n\n```done\n{"summary": "SUB REPORT: escape refused, inside.txt written"}\n```' },
  ]);
  await queue('conv-t-lead2', [
    { text: `Delegating.\n\n${spawnBlock('escape-test')}` },
    { text: 'Noted.\n\n```done\n{"summary": "lead noted the isolation result"}\n```' },
  ]);
  const tb2 = await leadRun('conv-t-lead2', 't-b.jsonl');
  let tb2Json = null;
  try { tb2Json = JSON.parse(tb2.stdout); } catch {}
  const tbSpawn = spawnResultOf('t-b.jsonl');
  check('T(b) lead + sub complete around the refused escape', tb2.code === 0 && tb2Json?.ok === true && tbSpawn?.ok === true, tb2.stdout.slice(0, 160));
  check('T(b) the escape was refused inside the sub jail',
    subLogEntries('escape-test').some((e) => e.kind === 'tool_result' && e.result?.ok === false && /escapes the working directory/.test(e.result?.error ?? '')));
  check('T(b) nothing was written outside the partition',
    !existsSync(join(leadDir, 'escape.txt')) && !existsSync(join(leadDir, '_subs', 'escape.txt')) &&
      !existsSync(join(subScratch, 'escape.txt')) && !existsSync(join(leadDir, 'inside.txt')) &&
      existsSync(join(leadDir, '_subs', 'escape-test', 'inside.txt')));

  // T(c): depth cap — a sub has no spawn tool; its attempt is
  // refused by name and no grandchild partition appears.
  await queueDefault([
    { text: `Delegating further.\n\n${spawnBlock('grandchild')}` },
    { text: 'Understood.\n\n```done\n{"summary": "SUB REPORT: no spawn tool available to me"}\n```' },
  ]);
  await queue('conv-t-lead3', [
    { text: `Delegating.\n\n${spawnBlock('middle')}` },
    { text: 'Noted.\n\n```done\n{"summary": "lead noted the depth result"}\n```' },
  ]);
  const tc = await leadRun('conv-t-lead3', 't-c.jsonl');
  let tcJson = null;
  try { tcJson = JSON.parse(tc.stdout); } catch {}
  check('T(c) lead + sub complete around the refused nested spawn', tc.code === 0 && tcJson?.ok === true && spawnResultOf('t-c.jsonl')?.ok === true, tc.stdout.slice(0, 160));
  check('T(c) the sub\'s spawn attempt was refused with the depth-cap reason',
    subLogEntries('middle').some((e) => e.kind === 'tool_result' && e.result?.tool === 'spawn_subagent' && e.result?.ok === false && /depth cap is 1/.test(e.result?.error ?? '')));
  check('T(c) no grandchild partition was created', !existsSync(join(leadDir, '_subs', 'middle', '_subs')));

  // T(d): concurrency cap — the manager queues beyond 3 alive.
  // (The harness executes a lead's tool calls sequentially, so the
  // cap is exercised at the manager directly, with an injected sub
  // runner standing in for supervise.mjs.)
  const unitLead = join(subScratch, 'unit-lead');
  mkdirSync(unitLead, { recursive: true });
  writeFileSync(join(unitLead, 'seed.txt'), 'seed\n');
  let unitActive = 0;
  let unitMax = 0;
  const unitMgr = new SubagentManager({
    workdir: unitLead,
    baseUrl: base,
    cookiesPath: leadCookies,
    maxConcurrent: 3,
    runSubImpl: async () => {
      unitActive += 1;
      unitMax = Math.max(unitMax, unitActive);
      await sleep(250);
      unitActive -= 1;
      return {
        code: 0,
        report: { status: 'done', conversationId: 'conversation-fake', launches: 1 },
        harnessEnd: { status: 'done', summary: 'unit sub report', creditsUsed: 0 },
        creditsSpend: false,
        spendTotal: 0,
      };
    },
  });
  const unitT0 = Date.now();
  const unitResults = await Promise.all(['u1', 'u2', 'u3', 'u4', 'u5'].map((n) => unitMgr.spawn({ task: 'unit task', name: n, effort: 'medium' })));
  const unitElapsed = Date.now() - unitT0;
  check('T(d) five concurrent spawns all succeed through the queue', unitResults.every((r) => r.ok === true), `oks=${unitResults.map((r) => r.ok).join(',')}`);
  check('T(d) never more than 3 subs alive at once', unitMax === 3, `maxActive=${unitMax}`);
  check('T(d) the extra spawns queued (two waves, not one)', unitElapsed >= 400, `elapsed=${unitElapsed}ms`);

  // T(e): a sub that stalls returns a FAILED report — the lead
  // absorbs it and finishes; nothing hangs.
  await queueDefault([
    { text: 'Just thinking out loud, no tools.' },
    { text: 'Still only prose, no blocks.' },
  ]);
  await queue('conv-t-lead4', [
    { text: `Delegating.\n\n${spawnBlock('will-stall')}` },
    { text: 'Absorbing.\n\n```done\n{"summary": "lead absorbed the sub failure"}\n```' },
  ]);
  const te = await leadRun('conv-t-lead4', 't-e.jsonl');
  let teJson = null;
  try { teJson = JSON.parse(te.stdout); } catch {}
  const teSpawn = spawnResultOf('t-e.jsonl');
  check('T(e) the stalled sub returns a FAILED report naming the cause',
    teSpawn?.ok === false && teSpawn.status === 'failed' && /stalled/.test(teSpawn.error ?? ''),
    JSON.stringify(teSpawn)?.slice(0, 200));
  check('T(e) the partial changed-files list still comes back', Array.isArray(teSpawn?.changedFiles?.added) && Array.isArray(teSpawn?.changedFiles?.modified));
  check('T(e) the lead absorbs the failure and finishes done', te.code === 0 && teJson?.ok === true, te.stdout.slice(0, 160));

  // T(f): the credits tripwire inside a sub — the spend stops the
  // sub and the spawn reports failure; the lead itself spent 0.
  await queueDefault([
    { text: 'Working.\n\n```tool\n{"tool": "read_file", "args": {"path": "note.txt"}}\n```', control: [{ type: 'credits', used: 2 }] },
    { text: 'Done.\n\n```done\n{"summary": "should never count"}\n```' },
  ]);
  await queue('conv-t-lead5', [
    { text: `Delegating.\n\n${spawnBlock('spender')}` },
    { text: 'Noted.\n\n```done\n{"summary": "lead noted the tripwire"}\n```' },
  ]);
  const tf = await leadRun('conv-t-lead5', 't-f.jsonl');
  let tfJson = null;
  try { tfJson = JSON.parse(tf.stdout); } catch {}
  const tfSpawn = spawnResultOf('t-f.jsonl');
  check('T(f) a credits spend inside the sub fails the spawn, naming credits',
    tfSpawn?.ok === false && /credits/.test(tfSpawn.error ?? ''), JSON.stringify(tfSpawn)?.slice(0, 200));
  check('T(f) the lead itself spent nothing', tfJson?.creditsUsed === 0, `leadCredits=${tfJson?.creditsUsed}`);

  // T(g): NO wall-clock cap — a long, steadily-progressing sub
  // (three slow streamed turns, ~8s) completes normally, in a
  // single supervisor launch: progress, not duration, is what
  // keeps a sub alive (user rule 2026-12-06).
  const longToolReply = {
    deltas: [...Array.from({ length: 20 }, (_, i) => `filler${i} `), '\n```tool\n{"tool": "read_file", "args": {"path": "note.txt"}}\n```'],
    delayMs: 120,
  };
  await queueDefault([
    longToolReply,
    longToolReply,
    longToolReply,
    { text: 'Done.\n\n```done\n{"summary": "SUB REPORT: long sub finished"}\n```', delayMs: 120 },
  ]);
  await queue('conv-t-lead6', [
    { text: `Delegating.\n\n${spawnBlock('long-runner')}` },
    { text: 'Noted.\n\n```done\n{"summary": "lead noted the long sub"}\n```' },
  ]);
  const tgT0 = Date.now();
  const tg = await leadRun('conv-t-lead6', 't-g.jsonl');
  const tgElapsed = Date.now() - tgT0;
  let tgJson = null;
  try { tgJson = JSON.parse(tg.stdout); } catch {}
  const tgSpawn = spawnResultOf('t-g.jsonl');
  check('T(g) the long sub completes with its report', tg.code === 0 && tgJson?.ok === true && tgSpawn?.ok === true && tgSpawn.report.includes('long sub finished'), tg.stdout.slice(0, 160));
  check('T(g) it genuinely ran long (no duration cap cut it)', tgElapsed >= 7000, `elapsed=${tgElapsed}ms`);
  check('T(g) a single supervisor launch — no stall kill, no relaunch',
    existsSync(join(leadDir, '_subs', '.logs', 'long-runner.jsonl')) &&
      !existsSync(join(leadDir, '_subs', '.logs', 'long-runner-2.jsonl')));

  // T(h): the sub effort floor — an explicit low is refused before
  // anything is created or launched.
  await queueDefault([]);
  await queue('conv-t-lead7', [
    { text: `Delegating cheap.\n\n${spawnBlock('too-lazy', { effort: 'low' })}` },
    { text: 'Noted.\n\n```done\n{"summary": "lead noted the refusal"}\n```' },
  ]);
  const th = await leadRun('conv-t-lead7', 't-h.jsonl');
  let thJson = null;
  try { thJson = JSON.parse(th.stdout); } catch {}
  const thSpawn = spawnResultOf('t-h.jsonl');
  check('T(h) effort low refused for a sub, before any launch',
    th.code === 0 && thJson?.ok === true && thSpawn?.ok === false && /never runs below Medium/.test(thSpawn?.error ?? ''),
    JSON.stringify(thSpawn)?.slice(0, 200));
  check('T(h) the refused spawn created no partition', !existsSync(join(leadDir, '_subs', 'too-lazy')));

  // T(i): the cross-process refresh lock — the serialisation the
  // shared sub chain stands on. Under the strict family with ZERO
  // grace, a client whose in-memory jar went stale (another holder
  // rotated after it loaded) would 401 presenting its cached token;
  // with reload-under-lock it presents the freshest on-disk token
  // and succeeds. This is the race that killed the live session
  // twice on 2026-12-06 when holders refreshed concurrently.
  await postControl('/__family', { strict: true, graceMs: 0 });
  const lockCookies = join(subScratch, 'lock-cookies.json');
  writeFileSync(
    lockCookies,
    JSON.stringify([{ name: 'refresh_token', value: 'stub-refresh-initial', domain: 'api.infinall.ai', path: '/' }], null, 2),
    { mode: 0o600 },
  );
  chmodSync(lockCookies, 0o600);
  const lockClientA = new InfinallClient({ baseUrl: base, cookiesPath: lockCookies });
  const lockClientB = new InfinallClient({ baseUrl: base, cookiesPath: lockCookies });
  lockClientB.loadCookies(); // B caches the initial token in memory
  await lockClientA.refresh(); // A rotates the family and persists the new token
  let lockErr = null;
  try {
    await lockClientB.refresh(); // B's cached token is now two steps stale at grace 0
  } catch (e) {
    lockErr = e;
  }
  check('T(i) a stale-jar holder still refreshes (reload under the refresh lock)',
    lockErr === null && tokenOf(lockCookies)?.startsWith('stub-rotated-'),
    `err=${lockErr?.kind ?? 'none'} token=${tokenOf(lockCookies)}`);
  check('T(i) the lock file is released afterwards', !existsSync(`${lockCookies}.refresh.lock`));
  await postControl('/__family', { strict: false });

  rmSync(subScratch, { recursive: true, force: true });

  // ---------- U. agents board (list_agents / message_agent) ----------
  const uScratch = join(ROOT, 'test', `.u-scratch-${process.pid}-${Date.now()}`);
  mkdirSync(uScratch, { recursive: true });
  const boardPath = join(uScratch, 'agents.json');
  const uWorkA = join(uScratch, 'work-a');
  const uWorkB = join(uScratch, 'work-b');
  mkdirSync(uWorkA, { recursive: true });
  mkdirSync(uWorkB, { recursive: true });
  writeFileSync(join(uWorkA, 'a.txt'), 'alpha\n');
  writeFileSync(join(uWorkB, 'b.txt'), 'beta\n');
  const boardRun = (workdir, conv, workstream, logName) =>
    runNode(HARNESS, [
      '--workdir', workdir, '--conversation', conv, '--task', `${workstream} task`,
      '--gate', 'true', '--log', join(uScratch, logName),
      '--base-url', base, '--cookies', cookiesPath,
      '--agents-file', boardPath, '--workstream', workstream, '--job', `${workstream} job description`,
    ], { timeoutMs: 90000 });
  const boardEntry = (conv) => JSON.parse(readFileSync(boardPath, 'utf8')).agents[conv];
  const toolResultsOf = (logName, tool) =>
    readLogEntries(join(uScratch, logName)).filter((e) => e.kind === 'tool_result' && e.result?.tool === tool).map((e) => e.result);
  const boardBlock = (tool, args) => `\`\`\`tool\n${JSON.stringify({ tool, args })}\n\`\`\``;

  // U(a): registration + list — Beta registers and is marked done
  // on exit; Alpha's list_agents shows both jobs and statuses.
  await queue('conv-u-b', [{ text: 'Beta ready.\n\n```done\n{"summary": "beta idle"}\n```' }]);
  const ub0 = await boardRun(uWorkB, 'conv-u-b', 'Beta', 'u-b0.jsonl');
  let ub0Json = null;
  try { ub0Json = JSON.parse(ub0.stdout); } catch {}
  check('U(a) a harness registers its workstream + job + jail and is marked done on exit',
    ub0.code === 0 && ub0Json?.ok === true &&
      boardEntry('conv-u-b')?.workstream === 'Beta' &&
      boardEntry('conv-u-b')?.job === 'Beta job description' &&
      boardEntry('conv-u-b')?.jail === uWorkB &&
      boardEntry('conv-u-b')?.status === 'done',
    `entry=${JSON.stringify(boardEntry('conv-u-b'))?.slice(0, 160)}`);
  await queue('conv-u-a', [
    { text: `Checking the board.\n\n${boardBlock('list_agents', {})}` },
    { text: 'Done.\n\n```done\n{"summary": "alpha listed"}\n```' },
  ]);
  const ua1 = await boardRun(uWorkA, 'conv-u-a', 'Alpha', 'u-a1.jsonl');
  let ua1Json = null;
  try { ua1Json = JSON.parse(ua1.stdout); } catch {}
  const uaList = toolResultsOf('u-a1.jsonl', 'list_agents')[0];
  const listedBeta = uaList?.agents?.find((a) => a.conversationId === 'conv-u-b');
  const listedAlpha = uaList?.agents?.find((a) => a.conversationId === 'conv-u-a');
  check('U(a) list_agents shows who exists, their jobs and statuses',
    ua1.code === 0 && ua1Json?.ok === true && uaList?.ok === true &&
      listedBeta?.workstream === 'Beta' && listedBeta?.job === 'Beta job description' && listedBeta?.status === 'done' &&
      listedAlpha?.workstream === 'Alpha' && listedAlpha?.status === 'running',
    `beta=${JSON.stringify(listedBeta)?.slice(0, 120)} alpha=${JSON.stringify(listedAlpha)?.slice(0, 120)}`);

  // U(b)+(c): a note to a non-running target waits in its inbox and
  // is injected, framed as inform-never-authorise, at the head of
  // the target's next turn; the inbox drains on delivery.
  const noteText = 'Alpha here: I changed the ranking in retrieve.py — re-check your walk examples against the new order before you build on them.';
  await queue('conv-u-a', [
    { text: `Messaging Beta.\n\n${boardBlock('message_agent', { target: 'Beta', message: noteText })}` },
    { text: 'Done.\n\n```done\n{"summary": "alpha messaged"}\n```' },
  ]);
  const ua2 = await boardRun(uWorkA, 'conv-u-a', 'Alpha', 'u-a2.jsonl');
  const uaMsg = toolResultsOf('u-a2.jsonl', 'message_agent')[0];
  const betaInboxPath = join(uScratch, 'inbox', 'conv-u-b.json');
  check('U(b) message_agent queues the note in the target inbox (store-and-forward)',
    ua2.code === 0 && uaMsg?.ok === true && uaMsg?.queued === true &&
      /store-and-forward/.test(uaMsg?.delivery ?? '') &&
      JSON.parse(readFileSync(betaInboxPath, 'utf8')).length === 1,
    JSON.stringify(uaMsg)?.slice(0, 200));
  await queue('conv-u-b', [
    { text: 'Reading my turn.\n\n```tool\n{"tool": "read_file", "args": {"path": "b.txt"}}\n```' },
    { text: 'Done.\n\n```done\n{"summary": "beta resumed"}\n```' },
  ]);
  const ub1 = await boardRun(uWorkB, 'conv-u-b', 'Beta', 'u-b1.jsonl');
  let ub1Json = null;
  try { ub1Json = JSON.parse(ub1.stdout); } catch {}
  const ubConv = (await getState()).conversations.find((c) => c.id === 'conv-u-b');
  const ubUserMsgs = (ubConv?.messages ?? []).filter((m) => m.role === 'user').map((m) => m.content);
  const injected = ubUserMsgs[ubUserMsgs.length - 2] ?? ''; // the resume run's first send (its reply + tool result follow)
  check('U(b) the note is delivered at the head of the target\'s next turn, sender named',
    ub1.code === 0 && ub1Json?.ok === true &&
      injected.includes('COORDINATION INBOX') && injected.includes('"Alpha"') && injected.includes(noteText),
    `injected=${JSON.stringify(injected.slice(0, 120))}`);
  check('U(c) the injection carries the cannot-authorise framing',
    injected.includes('cannot AUTHORISE') && injected.includes('do not expand your task') && injected.includes('follow your brief'),
    `framing=${JSON.stringify(injected.slice(0, 300))}`);
  check('U(b) the inbox drains on delivery and the delivery is logged',
    JSON.parse(readFileSync(betaInboxPath, 'utf8')).length === 0 &&
      readLogEntries(join(uScratch, 'u-b1.jsonl')).some((e) => e.kind === 'inbox_delivered' && e.count === 1));

  // U(d): caps and targeting rules — all refused by name, in one run.
  const fifty = Array.from({ length: 50 }, (_, i) => ({ id: `seed-${i}`, from: 'Seed', fromConversation: 'conv-seed', at: new Date().toISOString(), message: `seed note ${i}` }));
  writeFileSync(betaInboxPath, JSON.stringify(fifty, null, 2));
  await queue('conv-u-a', [
    {
      text:
        `Four messages.\n\n${boardBlock('message_agent', { target: 'Beta', message: 'one more for beta' })}\n\n` +
        `${boardBlock('message_agent', { target: 'Beta', message: 'y'.repeat(2001) })}\n\n` +
        `${boardBlock('message_agent', { target: 'Nobody', message: 'hello?' })}\n\n` +
        `${boardBlock('message_agent', { target: 'Alpha', message: 'note to self' })}`,
    },
    { text: 'Done.\n\n```done\n{"summary": "alpha hit the rules"}\n```' },
  ]);
  const ua3 = await boardRun(uWorkA, 'conv-u-a', 'Alpha', 'u-a3.jsonl');
  const ua3Msgs = toolResultsOf('u-a3.jsonl', 'message_agent');
  check('U(d) inbox cap refused (inbox_full), nothing added',
    ua3.code === 0 && ua3Msgs[0]?.ok === false && /inbox_full/.test(ua3Msgs[0]?.error ?? '') &&
      JSON.parse(readFileSync(betaInboxPath, 'utf8')).length === 50,
    JSON.stringify(ua3Msgs[0])?.slice(0, 160));
  check('U(d) length cap refused (message_too_long)',
    ua3Msgs[1]?.ok === false && /message_too_long/.test(ua3Msgs[1]?.error ?? ''), JSON.stringify(ua3Msgs[1])?.slice(0, 160));
  check('U(d) unregistered target refused (registry members only)',
    ua3Msgs[2]?.ok === false && /no agent on the board matches/.test(ua3Msgs[2]?.error ?? ''), JSON.stringify(ua3Msgs[2])?.slice(0, 160));
  check('U(d) messaging your own workstream refused',
    ua3Msgs[3]?.ok === false && /your own workstream/.test(ua3Msgs[3]?.error ?? ''), JSON.stringify(ua3Msgs[3])?.slice(0, 160));

  // U(e): stale derivation — a 'running' entry whose harness died
  // without writing its exit reads as parked, never as live.
  const stalePath = join(uScratch, 'agents-stale.json');
  const twoHoursAgo = new Date(Date.now() - 2 * 3600 * 1000).toISOString();
  writeFileSync(stalePath, JSON.stringify({
    version: 1,
    agents: {
      'conv-ghost': { conversationId: 'conv-ghost', workstream: 'Ghost', job: 'died mid-run', jail: uWorkA, status: 'running', lastActivity: twoHoursAgo },
      'conv-fresh': { conversationId: 'conv-fresh', workstream: 'Fresh', job: 'alive now', jail: uWorkB, status: 'running', lastActivity: new Date().toISOString() },
    },
  }, null, 2));
  const staleBoard = listAgents(stalePath);
  const ghost = staleBoard.find((a) => a.conversationId === 'conv-ghost');
  const fresh = staleBoard.find((a) => a.conversationId === 'conv-fresh');
  check('U(e) a stale running entry reads as parked (stale flagged)', ghost?.status === 'parked' && ghost?.stale === true, JSON.stringify(ghost));
  check('U(e) a fresh running entry still reads as running', fresh?.status === 'running' && !('stale' in fresh), JSON.stringify(fresh));

  rmSync(uScratch, { recursive: true, force: true });

  // ---------- V. in-run turn auto-retry ----------
  const vScratch = join(tmp, 'v');
  mkdirSync(vScratch, { recursive: true });
  const vWork = join(vScratch, 'work');
  mkdirSync(vWork, { recursive: true });
  writeFileSync(join(vWork, 'note.txt'), 'retry fixture\n');

  // V(a): e2e against the stub — the send POST is 500'd twice, so
  // one runReply attempt dies `transient` inside startRun (POST +
  // its one internal re-POST). The harness must retry the turn
  // in-process and finish, and the conversation must show exactly
  // ONE user message: the failed attempt never created a run and
  // the retry did not double-send.
  await queue('conv-va', [{ text: 'Done.\n\n```done\n{"summary": "v a done"}\n```' }]);
  await inject('chat', 500, 2);
  const vLogA = join(vScratch, 'v-a.jsonl');
  const va = await runNode(HARNESS, [
    '--workdir', vWork, '--conversation', 'conv-va', '--task', 'finish immediately',
    '--gate', 'true', '--log', vLogA, '--base-url', base, '--cookies', cookiesPath,
    '--turn-retry-delays-ms', '50,100',
  ], { timeoutMs: 90000 });
  let vaJson = null;
  try { vaJson = JSON.parse(va.stdout); } catch {}
  const vaEntries = readLogEntries(vLogA);
  check('V(a) a transient send failure is retried in-process and the run finishes done',
    va.code === 0 && vaJson?.ok === true && vaJson?.status === 'done',
    `code=${va.code} ${va.stdout.slice(0, 160)}`);
  check('V(a) the retry is logged (turn_retry, errorKind transient, via resend)',
    vaEntries.some((e) => e.kind === 'turn_retry' && e.errorKind === 'transient' && e.via === 'resend' && e.attempt === 1),
    JSON.stringify(vaEntries.filter((e) => e.kind === 'turn_retry')));
  const vaConv = (await getState()).conversations.find((c) => c.id === 'conv-va');
  check('V(a) no duplicate send: exactly one user message in the conversation',
    (vaConv?.messages ?? []).filter((m) => m.role === 'user').length === 1,
    `messages=${JSON.stringify(vaConv?.messages?.map((m) => m.role))}`);

  // V(b): the attach path — a fake client whose runReply starts a
  // run (onRunStart fires) and then dies transient mid-consume. The
  // retry must re-attach to THAT run from event 0 (never re-send),
  // and the replayed reply completes the run.
  const fakeReply = {
    runId: 'run-fake', lastId: 5, creditsEvents: [], credits: 0, summary: null,
    status: 'done', context: null, thinking: '',
    content: 'Done.\n\n```done\n{"summary": "v b done"}\n```',
  };
  const vbCalls = { runReply: 0, attachRun: [] };
  const vbClient = {
    cookiesPath: null,
    listRuns: async () => [],
    runReply: async (o) => {
      vbCalls.runReply += 1;
      o.onRunStart?.('run-fake');
      throw Object.assign(new Error('transient server error (500) while events stream'), { kind: 'transient' });
    },
    attachRun: async (runId, o) => {
      vbCalls.attachRun.push({ runId, after: o?.after });
      return { ...fakeReply, runId };
    },
  };
  const vLogB = join(vScratch, 'v-b.jsonl');
  const vb = await runHarness({
    client: vbClient, task: 'fake task', workdir: vWork, gate: 'true',
    logPath: vLogB, turnRetryDelaysMs: [1, 1], allowSubagents: false, allowBoard: false,
  });
  const vbEntries = readLogEntries(vLogB);
  check('V(b) a mid-stream transient is retried by re-attaching to the same run',
    vb.ok === true && vb.status === 'done' && vbCalls.runReply === 1 &&
      vbCalls.attachRun.length === 1 && vbCalls.attachRun[0].runId === 'run-fake',
    `runReply=${vbCalls.runReply} attach=${JSON.stringify(vbCalls.attachRun)} status=${vb.status}`);
  check('V(b) the re-attach replays from event 0 and the retry is logged via attach',
    vbCalls.attachRun[0]?.after === 0 &&
      vbEntries.some((e) => e.kind === 'turn_retry' && e.via === 'attach' && e.runId === 'run-fake'),
    JSON.stringify(vbEntries.filter((e) => e.kind === 'turn_retry')));

  // V(c): rate_limited is NEVER retried — not in-process, ever.
  const vcCalls = { runReply: 0 };
  const vcClient = {
    cookiesPath: null,
    listRuns: async () => [],
    runReply: async () => {
      vcCalls.runReply += 1;
      throw Object.assign(new Error('rate limited (429)'), { kind: 'rate_limited' });
    },
    attachRun: async () => { throw new Error('attachRun must not be called'); },
  };
  const vLogC = join(vScratch, 'v-c.jsonl');
  let vcErr = null;
  try {
    await runHarness({
      client: vcClient, task: 'fake task', workdir: vWork, gate: 'true',
      logPath: vLogC, turnRetryDelaysMs: [1, 1], allowSubagents: false, allowBoard: false,
    });
  } catch (e) { vcErr = e; }
  check('V(c) rate_limited propagates immediately — one attempt, no turn_retry',
    vcErr?.kind === 'rate_limited' && vcCalls.runReply === 1 &&
      !readLogEntries(vLogC).some((e) => e.kind === 'turn_retry'),
    `calls=${vcCalls.runReply} kind=${vcErr?.kind}`);

  // V(d): the retry budget is bounded — a permanently transient
  // send is attempted 1 + delays.length times, then propagates
  // (the supervisor becomes the backstop, as designed).
  const vdCalls = { runReply: 0 };
  const vdClient = {
    cookiesPath: null,
    listRuns: async () => [],
    runReply: async () => {
      vdCalls.runReply += 1;
      throw Object.assign(new Error('transient forever'), { kind: 'transient' });
    },
    attachRun: async () => { throw new Error('attachRun must not be called'); },
  };
  const vLogD = join(vScratch, 'v-d.jsonl');
  let vdErr = null;
  try {
    await runHarness({
      client: vdClient, task: 'fake task', workdir: vWork, gate: 'true',
      logPath: vLogD, turnRetryDelaysMs: [1, 1], allowSubagents: false, allowBoard: false,
    });
  } catch (e) { vdErr = e; }
  check('V(d) transient retries are bounded (1 + 2 retries), then the error propagates',
    vdErr?.kind === 'transient' && vdCalls.runReply === 3 &&
      readLogEntries(vLogD).filter((e) => e.kind === 'turn_retry').length === 2,
    `calls=${vdCalls.runReply} kind=${vdErr?.kind}`);

  // V(e): run_gone is NOT retried in-process — the run's reply is
  // unrecoverable and re-sending would duplicate the turn's
  // message. It propagates with its kind; the supervisor owns the
  // retry (proven in V(f)).
  await queue('conv-ve', [{ text: 'Done.\n\n```done\n{"summary": "v e done"}\n```' }]);
  await inject('events', 404, 1);
  const vLogE = join(vScratch, 'v-e.jsonl');
  const ve = await runNode(HARNESS, [
    '--workdir', vWork, '--conversation', 'conv-ve', '--task', 'finish immediately',
    '--gate', 'true', '--log', vLogE, '--base-url', base, '--cookies', cookiesPath,
    '--turn-retry-delays-ms', '50,100',
  ], { timeoutMs: 90000 });
  let veJson = null;
  try { veJson = JSON.parse(ve.stdout); } catch {}
  const veConv = (await getState()).conversations.find((c) => c.id === 'conv-ve');
  check('V(e) run_gone propagates untouched (no in-process retry, no duplicate send)',
    ve.code !== 0 && veJson?.kind === 'run_gone' &&
      !readLogEntries(vLogE).some((e) => e.kind === 'turn_retry') &&
      (veConv?.messages ?? []).filter((m) => m.role === 'user').length === 1,
    `code=${ve.code} kind=${veJson?.kind} users=${(veConv?.messages ?? []).filter((m) => m.role === 'user').length}`);

  // V(f): the supervisor DOES retry a run_gone death at round
  // level: launch 1's stream 404s, the supervisor relaunches, and
  // the new process adopts the orphaned run (its events now flow)
  // and finishes. (Children here keep the default in-process retry
  // settings — run_gone is not one of its kinds, so the death
  // reaches the supervisor exactly as designed.)
  await queue('conv-vf', [{ text: 'Done.\n\n```done\n{"summary": "v f done"}\n```' }]);
  await inject('events', 404, 1);
  const vLogF = join(vScratch, 'v-f.jsonl');
  const vf = await runNode(SUPERVISE, [
    '--workdir', vWork, '--conversation', 'conv-vf', '--task', 'finish immediately',
    '--gate', 'true', '--log', vLogF, '--base-url', base, '--cookies', cookiesPath,
    '--sv-poll-ms', '100', '--sv-backoff-ms', '100', '--sv-stall-ms', '20000',
  ], { timeoutMs: 90000 });
  let vfJson = null;
  try { vfJson = JSON.parse(vf.stdout); } catch {}
  check('V(f) supervisor relaunches a run_gone death and the round finishes done',
    vf.code === 0 && vfJson?.ok === true && vfJson?.status === 'done' && vfJson?.launches === 2,
    `code=${vf.code} launches=${vfJson?.launches} ${vf.stdout.slice(0, 160)}`);

  // ---------- W. session watchdog (decision logic, injected fakes) ----------
  const wManifest = (rounds) => ({ version: 1, rounds });
  const wRound = (name, queueN) => ({
    name, queue: queueN, conversationId: `conversation-${name}`,
    workdir: `/w/${name}`, log: `/w/${name}.jsonl`, stateFile: `/w/${name}.jsonl.supervise.json`,
    command: ['node', 'supervise.mjs', '--workdir', `/w/${name}`], cwd: '/w',
    stdoutLog: `/w/${name}.out`, stderrLog: `/w/${name}.err`,
  });
  const wState = (patch) => ({
    status: 'stopped', reason: 'session_dead', launches: 3, maxLaunches: 12,
    supervisorPid: 0, childPid: 0, history: [], ...patch,
  });
  const wPass = async ({ rounds, states, auth, prev = null }) => {
    const spawned = [];
    const logged = [];
    const summary = await runPass({
      manifest: wManifest(rounds),
      authCheck: async () => auth,
      pidAlive: (pid) => pid === 4242, // only pid 4242 counts as alive in W-land
      stateFor: (round) => states[round.name] ?? null,
      spawnRelaunch: (round) => { spawned.push(round.name); return { pid: 9000 + spawned.length }; },
      readWatchState: () => prev,
      writeWatchState: () => {},
      appendLog: (e) => logged.push(e),
      now: () => new Date('2026-12-06T12:00:00.000Z'),
    });
    return { summary, spawned, logged };
  };
  const AUTH_OK = { ok: true, kind: null };
  const AUTH_DEAD = { ok: false, kind: 'auth_dead' };

  // W(a): dead session -> nothing launches, rounds report waiting,
  // and the pass flags that the user is needed.
  {
    const { summary, spawned } = await wPass({
      rounds: [wRound('alpha', 1)],
      states: { alpha: wState({}) },
      auth: AUTH_DEAD,
    });
    check('W(a) a dead session launches nothing (no launches burned)',
      spawned.length === 0 && summary.resumed === null && summary.authOk === false,
      `spawned=${JSON.stringify(spawned)}`);
    check('W(a) the retryable round is marked waiting and needsUser is flagged',
      summary.decisions.find((d) => d.name === 'alpha')?.action === 'waiting' &&
        summary.needsUser === true && summary.waiting.includes('alpha'),
      JSON.stringify(summary.decisions));
  }

  // W(b): live session + two retryable rounds -> exactly ONE
  // relaunch, the lowest queue number; the other is deferred.
  {
    const { summary, spawned } = await wPass({
      rounds: [wRound('beta', 2), wRound('alpha', 1)],
      states: { alpha: wState({}), beta: wState({ reason: 'auth_dead_session' }) },
      auth: AUTH_OK,
    });
    check('W(b) exactly one relaunch per pass, lowest queue first (stagger)',
      spawned.length === 1 && spawned[0] === 'alpha' && summary.resumed?.name === 'alpha',
      `spawned=${JSON.stringify(spawned)}`);
    check('W(b) the second retryable round is deferred, not launched',
      summary.decisions.find((d) => d.name === 'beta')?.action === 'deferred' && summary.deferred.includes('beta'),
      JSON.stringify(summary.decisions));
  }

  // W(c): the never-relaunch set — finished, deliberate and
  // incurable stops stay parked even with a live session.
  {
    const neverStates = {
      fin: wState({ status: 'done', reason: 'done' }),
      hend: wState({ reason: 'harness_end' }),
      cred: wState({ reason: 'credits_spend' }),
      rate: wState({ reason: 'rate_limited' }),
      conf: wState({ reason: 'config_error' }),
      sig: wState({ reason: 'signal' }),
    };
    const { summary, spawned } = await wPass({
      rounds: Object.keys(neverStates).map((n, i) => wRound(n, i + 1)),
      states: neverStates,
      auth: AUTH_OK,
    });
    check('W(c) done / harness_end / credits / rate_limited / config / signal are never relaunched',
      spawned.length === 0 && summary.decisions.every((d) => d.action === 'skipped'),
      JSON.stringify(summary.decisions.map((d) => [d.name, d.action])));
  }

  // W(d): a live supervisor is never double-launched; a dead one
  // (state says running, pids gone) is revived.
  {
    const live = await wPass({
      rounds: [wRound('liveone', 1)],
      states: { liveone: wState({ status: 'running', reason: null, supervisorPid: 4242, childPid: 4243 }) },
      auth: AUTH_OK,
    });
    check('W(d) a live supervisor is skipped (never double-launched)',
      live.spawned.length === 0 && live.summary.decisions[0]?.action === 'skipped' &&
        /supervisor alive/.test(live.summary.decisions[0]?.why ?? ''),
      JSON.stringify(live.summary.decisions));
    const gone = await wPass({
      rounds: [wRound('goneone', 1)],
      states: { goneone: wState({ status: 'running', reason: null, supervisorPid: 0, childPid: 0 }) },
      auth: AUTH_OK,
    });
    check('W(d) a dead supervisor (running state, no live pid) is revived',
      gone.spawned.length === 1 && gone.summary.resumed?.name === 'goneone' &&
        /supervisor_gone/.test(gone.summary.decisions[0]?.why ?? ''),
      JSON.stringify(gone.summary.decisions));
  }

  // W(e): max_launches is retryable only as transient exhaustion —
  // the last recorded child death decides.
  {
    // History fixtures use the supervisor's REAL child-exit shape:
    // {kind: <the child's death kind>, launch, code, signal,
    // lifetimeMs, stalled, harnessStatus} — the emit spread puts the
    // child's kind in the entry's kind field.
    const hist = (kind, stalled = false) => [
      { t: '2026-12-06T11:00:00.000Z', kind, launch: 12, code: 1, signal: null, lifetimeMs: 5000, stalled, harnessStatus: null },
    ];
    const exhausted = await wPass({
      rounds: [wRound('tired', 1)],
      states: { tired: wState({ reason: 'max_launches', launches: 12, history: hist('transient') }) },
      auth: AUTH_OK,
    });
    check('W(e) max_launches after transient deaths is revived (transient exhaustion)',
      exhausted.spawned.length === 1 && exhausted.summary.resumed?.name === 'tired',
      JSON.stringify(exhausted.summary.decisions));
    const authy = await wPass({
      rounds: [wRound('authy', 1)],
      states: { authy: wState({ reason: 'max_launches', launches: 12, history: hist('auth_dead') }) },
      auth: AUTH_OK,
    });
    check('W(e) max_launches after auth deaths is NOT auto-resumed',
      authy.spawned.length === 0 && authy.summary.decisions[0]?.action === 'skipped',
      JSON.stringify(authy.summary.decisions));
  }

  // W(f): a completion transition since the last pass is reported
  // (and, being done, the round is of course not relaunched).
  {
    const { summary, spawned } = await wPass({
      rounds: [wRound('finisher', 1)],
      states: { finisher: wState({ status: 'done', reason: 'done', launches: 4 }) },
      auth: AUTH_OK,
      prev: { version: 1, rounds: { finisher: { status: 'running', reason: null, launches: 3 } } },
    });
    check('W(f) a round that completed since the last pass is reported as completed',
      summary.completed.includes('finisher') && spawned.length === 0,
      `completed=${JSON.stringify(summary.completed)}`);
  }

  // W(g): decideRound unit edges — no state file, unknown reason.
  check('W(g) a round with no state file is skipped (coordinator owns first launch)',
    decideRound(null, { pidAlive: () => false }).action === 'skip' &&
      decideRound(wState({ reason: 'mystery_reason' }), { pidAlive: () => false }).action === 'skip' &&
      decideRound(wState({ reason: 'session_check_failed' }), { pidAlive: () => false }).action === 'resumable');

  // W(h): the stalled-reason fix (r7-board, 2026-12-07) — a round
  // whose supervisor stopped it with reason "stalled" (the harness
  // kept stalling to the launch cap) is retryable; "harness_end"
  // (a deliberate non-stalled stop) stays never-relaunched.
  check('W(h) reason "stalled" is retryable and "harness_end" stays never',
    RETRYABLE_REASONS.has('stalled') && !RETRYABLE_REASONS.has('harness_end') &&
      NEVER_REASONS.has('harness_end') && !NEVER_REASONS.has('stalled') &&
      decideRound(wState({ reason: 'stalled' }), { pidAlive: () => false }).action === 'resumable' &&
      decideRound(wState({ reason: 'harness_end' }), { pidAlive: () => false }).action === 'skip');
  {
    const { summary, spawned } = await wPass({
      rounds: [wRound('stallboard', 1)],
      states: { stallboard: wState({ reason: 'stalled', launches: 12 }) },
      auth: AUTH_OK,
    });
    check('W(h) a live session relaunches a "stalled"-stopped round in a pass',
      spawned.length === 1 && spawned[0] === 'stallboard' && summary.resumed?.name === 'stallboard',
      `spawned=${JSON.stringify(spawned)}`);
  }



  // ---------- X. turn timing: turn_timing events, the round
  // summary, and the timings view (measured + derived) ----------
  {
    const fixX = join(tmp, 'fix-x');
    mkdirSync(fixX, { recursive: true });
    await queue('conv-t1', [
      {
        text: 'Working.\n\n```tool\n{"tool": "bash", "args": {"command": "sleep 0.2; echo hi"}}\n```',
        delayMs: 40,
      },
      { text: 'Done.\n\n```done\n{"summary": "timed round"}\n```', delayMs: 30 },
    ]);
    const xLog = join(tmp, 'harness-x.jsonl');
    const hx = await runNode(HARNESS, [
      '--workdir', fixX, '--conversation', 'conv-t1', '--task', 'timed task',
      '--gate', 'true', '--log', xLog, '--base-url', base, '--cookies', cookiesPath,
    ]);
    let hxJson = null;
    try {
      hxJson = JSON.parse(hx.stdout);
    } catch {}
    check('X(a) timed harness round succeeds', hx.code === 0 && hxJson?.ok === true, hx.stdout.slice(0, 160) + hx.stderr.slice(-160));
    const xEntries = readFileSync(xLog, 'utf8').trim().split('\n').map((l) => JSON.parse(l));
    const tts = xEntries.filter((e) => e.kind === 'turn_timing');
    check('X(a) one turn_timing event per turn', tts.length === 2 && tts.map((e) => e.turn).join(',') === '1,2',
      `events=${tts.length}`);
    const tt1 = tts.find((e) => e.turn === 1);
    check('X(a) turn_timing carries the full split (ttft/stream/tool/wall)',
      tt1 && typeof tt1.ttftMs === 'number' && tt1.ttftMs >= 0 && tt1.streamMs >= 200 &&
        tt1.toolCalls === 1 && tt1.toolMs >= 100 && tt1.wallMs >= tt1.streamMs &&
        tt1.conversationId === 'conv-t1' && typeof tt1.model === 'string' && tt1.effort === 'high',
      JSON.stringify(tt1));
    const xSummary = xEntries.find((e) => e.kind === 'harness_timing_summary');
    check('X(a) harness_timing_summary emitted at harness_end with parts summing to the wall (±50ms)',
      Boolean(xSummary) && xSummary.turns === 2 &&
        Math.abs(xSummary.fableMs + xSummary.toolMs + xSummary.otherMs - xSummary.wallMs) <= 50 &&
        hxJson?.timing?.turns === 2,
      JSON.stringify(xSummary));
    const xAnalysis = analyzeLog(readFileSync(xLog, 'utf8'));
    check('X(a) timings view reads the measured events (source=event, 1 segment, 2 turns)',
      xAnalysis.segments.length === 1 && xAnalysis.segments[0].totals.source === 'event' &&
        xAnalysis.segments[0].turns.length === 2 && xAnalysis.segments[0].totals.toolCalls === 1,
      JSON.stringify(xAnalysis.segments[0]?.totals));
    const xCli = await runNode(CLI, ['timings', xLog]);
    check('X(a) `infinall timings <log>` renders the table',
      xCli.code === 0 && xCli.stdout.includes('totals') && xCli.stdout.includes('segment 1'),
      xCli.stdout.slice(0, 120) + xCli.stderr.slice(-120));
  }
  {
    // X(b): a legacy log (no turn_timing events) is derived from
    // raw event timestamps with exact arithmetic, and repeated
    // turn numbers across launch segments stay in their segments.
    const baseMs = Date.parse('2026-12-06T10:00:00.000Z');
    const L = (offsetMs, entry) => JSON.stringify({ t: new Date(baseMs + offsetMs).toISOString(), ...entry });
    const legacy = [
      L(0, { kind: 'harness_start', conversationId: 'conv-legacy', effort: 'high' }),
      L(1000, { kind: 'turn_send', turn: 1, attempt: 1, chars: 10 }),
      L(3000, { kind: 'stream_control', turn: 1, event: { type: 'thinking_start' } }),
      L(5000, { kind: 'stream_text', turn: 1, text: 'hi' }),
      L(9000, { kind: 'turn_reply', turn: 1, chars: 2 }),
      L(9500, { kind: 'tool_call', turn: 1, tool: 'bash', args: {} }),
      L(10500, { kind: 'tool_result', turn: 1, result: { tool: 'bash', ok: true } }),
      L(11000, { kind: 'turn_send', turn: 2, attempt: 1, chars: 10 }),
      L(12000, { kind: 'stream_text', turn: 2, text: 'yo' }),
      L(14000, { kind: 'turn_reply', turn: 2, chars: 2 }),
      L(14500, { kind: 'harness_end', status: 'done' }),
      // second launch segment in the same file: turn numbers repeat
      L(20000, { kind: 'harness_start', conversationId: 'conv-legacy', effort: 'high' }),
      L(21000, { kind: 'turn_send', turn: 1, attempt: 1, chars: 5 }),
      L(23000, { kind: 'stream_text', turn: 1, text: 'again' }),
      L(26000, { kind: 'turn_reply', turn: 1, chars: 5 }),
      L(26500, { kind: 'harness_end', status: 'done' }),
    ].join('\n');
    const la = analyzeLog(legacy);
    const seg1 = la.segments[0];
    const t1 = seg1?.turns.find((t) => t.turn === 1);
    const t2 = seg1?.turns.find((t) => t.turn === 2);
    check('X(b) legacy derivation: ttft/stream/fable/tool from raw timestamps',
      t1?.source === 'derived' && t1?.ttftMs === 2000 && t1?.streamMs === 6000 &&
        t1?.fableMs === 8000 && t1?.toolMs === 1000 && t1?.toolCalls === 1 && t1?.wallMs === 9500 &&
        t2?.ttftMs === 1000 && t2?.fableMs === 3000,
      JSON.stringify(seg1?.turns));
    check('X(b) legacy totals: fable + tool + other = segment wall',
      seg1?.totals.source === 'derived' && seg1?.totals.wallMs === 14500 &&
        seg1.totals.fableMs + seg1.totals.toolMs + seg1.totals.otherMs === 14500 &&
        seg1.totals.otherMs === 2500,
      JSON.stringify(seg1?.totals));
    check('X(b) repeated turn numbers stay in their own launch segment',
      la.segments.length === 2 && la.segments[1].turns.length === 1 &&
        la.segments[1].turns[0].turn === 1 && la.segments[1].totals.fableMs === 5000 &&
        la.segments[1].wallMs === 6500,
      JSON.stringify(la.segments.map((s) => [s.index, s.turns.length, s.totals.fableMs])));
  }

  // ---------- Y. fast reconnect (immediate first resume, tight curve, reset) ----------
  check(
    'Y delay curve is exact (0 / 250 / 500 / 1s / 2s / 3s cap)',
    reconnectDelayMs(1) === 0 && reconnectDelayMs(2) === 250 && reconnectDelayMs(3) === 500 &&
      reconnectDelayMs(4) === 1000 && reconnectDelayMs(5) === 2000 && reconnectDelayMs(6) === 3000 &&
      reconnectDelayMs(40) === 3000,
    [1, 2, 3, 4, 5, 6, 40].map(reconnectDelayMs).join(','),
  );
  {
    // Y(a): a mid-turn drop resumes immediately — the first retry is
    // fired with zero backoff, so reconnect-call -> next event is just
    // the re-GET plus the stub's per-event delay (old code: +300 ms).
    const yText = 'Fast reconnect check: the stream drops mid-reply and the resume is instant.';
    await queue('conv-y1', [{ text: yText, dropAfterEvent: 3, delayMs: 5 }]);
    let yLastBefore = 0;
    let yReconnectAt = 0;
    let yFirstAfter = 0;
    const yRes = await client.runReply({
      conversationId: 'conv-y1',
      text: 'go',
      onEvent: () => {
        const now = Date.now();
        if (!yReconnectAt) yLastBefore = now;
        else if (!yFirstAfter) yFirstAfter = now;
      },
      onReconnect: () => {
        if (!yReconnectAt) yReconnectAt = Date.now();
      },
    });
    check('Y(a) dropped stream still completes', yRes?.content === yText, yRes?.content?.slice(0, 60));
    check(
      'Y(a) first resume fires with no backoff (reconnect -> next event < 1s)',
      yReconnectAt > 0 && yFirstAfter > 0 && yFirstAfter - yReconnectAt < 1000,
      `resumeLag=${yFirstAfter - yReconnectAt}ms`,
    );
    check(
      'Y(a) end-to-end dead window < 3s',
      yLastBefore > 0 && yFirstAfter > yLastBefore && yFirstAfter - yLastBefore < 3000,
      `dead=${yFirstAfter - yLastBefore}ms`,
    );
  }
  {
    // Y(b): EVERY connection drops after 2 events, but each connection
    // advances the cursor, so each outage's first resume must again be
    // reported as attempt 1 (the consecutive counter resets on
    // progress) — and the reply still completes, fast.
    const yDeltas = Array.from({ length: 12 }, (_, i) => `seg${i} `);
    await queue('conv-y2', [{ deltas: yDeltas, dropEveryConnection: 2, delayMs: 2 }]);
    const attempts = [];
    const y2Start = Date.now();
    const y2Res = await client.runReply({
      conversationId: 'conv-y2',
      text: 'go',
      onReconnect: (n) => attempts.push(n),
    });
    check('Y(b) repeated drops still complete the reply', y2Res?.content === yDeltas.join(''), y2Res?.content?.slice(0, 40));
    check('Y(b) several outages happened', attempts.length >= 3, `reconnects=${attempts.length}`);
    check(
      'Y(b) every outage restarts at attempt 1 (progress resets the counter)',
      attempts.every((n) => n === 1),
      JSON.stringify(attempts),
    );
    check('Y(b) total wall stays fast', Date.now() - y2Start < 3000, `${Date.now() - y2Start}ms`);
  }
  {
    // Y(d): a 429 on the events GET is classified and thrown
    // immediately — fast reconnect never retries a rate limit.
    await queue('conv-y4', [{ text: 'never delivered' }]);
    const y4Run = await client.startRun({ conversationId: 'conv-y4', text: 'go' });
    await inject('events', 429, 1);
    let y4Err = null;
    let y4Reconnects = 0;
    const y4Start = Date.now();
    try {
      await client.streamEvents(y4Run, {
        onReconnect: () => {
          y4Reconnects += 1;
        },
      });
    } catch (e) {
      y4Err = e;
    }
    check(
      'Y(d) 429 on events throws rate_limited with zero retries',
      y4Err?.kind === 'rate_limited' && y4Reconnects === 0 && Date.now() - y4Start < 1000,
      `${y4Err?.kind} reconnects=${y4Reconnects} elapsed=${Date.now() - y4Start}ms`,
    );
  }
  {
    // Y(c): consecutive 5xx on the events GET still exhausts into
    // transient — the fast curve never becomes a retry storm. Exactly
    // maxReconnects+1 GETs consume exactly the 4 injected failures.
    await queue('conv-y3', [{ text: 'never delivered either' }]);
    const y3Run = await client.startRun({ conversationId: 'conv-y3', text: 'go' });
    await inject('events', 500, 4);
    const attempts3 = [];
    let y3Err = null;
    const y3Start = Date.now();
    try {
      await client.streamEvents(y3Run, { maxReconnects: 3, onReconnect: (n) => attempts3.push(n) });
    } catch (e) {
      y3Err = e;
    }
    check('Y(c) consecutive 5xx exhausts to transient', y3Err?.kind === 'transient', y3Err?.kind);
    check('Y(c) exactly maxReconnects retries were reported', attempts3.join(',') === '1,2,3', attempts3.join(','));
    check('Y(c) exhaustion is quick (tight curve, no storm)', Date.now() - y3Start < 5000, `${Date.now() - y3Start}ms`);
  }

  // ---------- Z. auto-login (email-OTP identify -> verify -> install; watchdog trigger) ----------
  {
    // A second stub plays the fallback door; a just-closed port
    // plays a door that never answers (connection refused).
    const { server: server2 } = createStub();
    await new Promise((r) => server2.listen(0, '127.0.0.1', r));
    const base2 = `http://127.0.0.1:${server2.address().port}`;
    const getState2 = async () => (await (await fetch(`${base2}/__state`)).json());
    const deadServer = createStub().server;
    await new Promise((r) => deadServer.listen(0, '127.0.0.1', r));
    const deadBase = `http://127.0.0.1:${deadServer.address().port}`;
    await new Promise((r) => deadServer.close(r));

    const Z_EMAIL = 'z-student@example.com';
    const Z_CODE = '246810';
    const seedLogin = async (b) => {
      const r = await fetch(`${b}/__login`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ email: Z_EMAIL, code: Z_CODE }),
      });
      if (!r.ok) throw new Error('seed login failed');
    };
    const writeJar = (path, entries) => {
      writeFileSync(path, JSON.stringify(entries, null, 2), { mode: 0o600 });
      chmodSync(path, 0o600);
    };

    // Z(a): the full flow on one door — identify stores the
    // pending challenge; verify installs the session (old jar
    // merged, not replaced) and the proof refresh passes.
    await seedLogin(base);
    const zCookies = join(tmp, 'cookies-z.json');
    writeJar(zCookies, [
      { name: 'refresh_token', value: 'z-stale-token', domain: 'app.infinall.ai', path: '/', hostOnly: true },
      { name: 'other_cookie', value: 'keep-me', domain: 'app.infinall.ai', path: '/' },
    ]);
    const zReq = await requestLoginCode({ email: Z_EMAIL, cookiesPath: zCookies, bases: [base] });
    check('Z(a) identify requests the code on the primary door and stores the pending challenge',
      zReq.ok === true && zReq.stage === 'code_requested' && zReq.via === 'primary' && existsSync(pendingPathFor(zCookies)),
      JSON.stringify(zReq));
    check('Z(a) the pending challenge file is 0600',
      (statSync(pendingPathFor(zCookies)).mode & 0o777) === 0o600);
    const zDone = await completeLogin({ code: Z_CODE, cookiesPath: zCookies, bases: [base] });
    check('Z(a) verify installs the session and the proof refresh passes',
      zDone.ok === true && zDone.stage === 'verified' && zDone.cookiesInstalled.includes('refresh_token'),
      JSON.stringify(zDone));
    const zJar = JSON.parse(readFileSync(zCookies, 'utf8'));
    check('Z(a) the jar is merged in place: fresh token, unrelated cookie preserved, new cookie added',
      zJar.find((c) => c.name === 'refresh_token')?.value !== 'z-stale-token' &&
        zJar.find((c) => c.name === 'other_cookie')?.value === 'keep-me' &&
        zJar.some((c) => c.name === 'login_marker'),
      JSON.stringify(zJar.map((c) => c.name)));
    check('Z(a) the challenge is consumed (pending deleted) and the cookies file stays 0600',
      !existsSync(pendingPathFor(zCookies)) && (statSync(zCookies).mode & 0o777) === 0o600);
    check('Z(a) the code value appears nowhere in the installed cookies file',
      !readFileSync(zCookies, 'utf8').includes(Z_CODE));
    const zAuth = await runNode(CLI, ['auth', '--base-url', base, '--cookies', zCookies]);
    check('Z(a) infinall auth passes on the installed session',
      zAuth.code === 0 && JSON.parse(zAuth.stdout)?.ok === true, zAuth.stdout.slice(0, 120));

    // Z(b): the door rule — a 504 (the app host's measured
    // failure) or a dead door falls back; the challenge follows
    // to the door that issued it.
    await seedLogin(base2);
    await inject('identify', 504, 1);
    const zbCookies = join(tmp, 'cookies-zb.json');
    writeJar(zbCookies, []);
    const zbIdBefore = (await getState()).counts.identify;
    const zbReq = await requestLoginCode({ email: Z_EMAIL, cookiesPath: zbCookies, bases: [base, base2] });
    check('Z(b) a 504 on the primary door falls back to the second door',
      zbReq.ok === true && zbReq.via === 'fallback' &&
        (await getState()).counts.identify === zbIdBefore + 1 && (await getState2()).counts.identify === 1,
      JSON.stringify(zbReq));
    const zbDone = await completeLogin({ code: Z_CODE, cookiesPath: zbCookies, bases: [base2] });
    check('Z(b) verify completes on the fallback door that issued the challenge',
      zbDone.ok === true && zbDone.host === new URL(base2).hostname, JSON.stringify(zbDone));
    const zcCookies = join(tmp, 'cookies-zc.json');
    writeJar(zcCookies, []);
    const zcReq = await requestLoginCode({ email: Z_EMAIL, cookiesPath: zcCookies, bases: [deadBase, base2] });
    check('Z(b) a primary door that never answers (connection refused) also falls back',
      zcReq.ok === true && zcReq.via === 'fallback', JSON.stringify(zcReq));

    // Z(c): a REAL answer is final — a wrong code is refused
    // cold (no fallback, jar untouched), and a 429 never falls
    // back either.
    await seedLogin(base);
    const zdCookies = join(tmp, 'cookies-zd.json');
    writeJar(zdCookies, [{ name: 'refresh_token', value: 'z-keep-token', domain: 'app.infinall.ai', path: '/' }]);
    await requestLoginCode({ email: Z_EMAIL, cookiesPath: zdCookies, bases: [base, base2] });
    const zdVerifyBefore = (await getState2()).counts.verify;
    let zdErr = null;
    try {
      await completeLogin({ code: '000000', cookiesPath: zdCookies, bases: [base, base2] });
    } catch (e) {
      zdErr = e;
    }
    check('Z(c) a wrong code stops cold as login_refused',
      zdErr?.kind === 'login_refused', zdErr?.kind);
    check('Z(c) a refusal never falls back (the second door saw no verify)',
      (await getState2()).counts.verify === zdVerifyBefore);
    check('Z(c) a refused verify leaves the old jar untouched and consumes the challenge',
      JSON.parse(readFileSync(zdCookies, 'utf8')).find((c) => c.name === 'refresh_token')?.value === 'z-keep-token' &&
        !existsSync(pendingPathFor(zdCookies)));
    await inject('identify', 429, 1);
    const zeIdBefore = (await getState2()).counts.identify;
    let zeErr = null;
    try {
      await requestLoginCode({ email: Z_EMAIL, cookiesPath: join(tmp, 'cookies-ze.json'), bases: [base, base2] });
    } catch (e) {
      zeErr = e;
    }
    check('Z(c) a 429 on identify is rate_limited and never falls back',
      zeErr?.kind === 'rate_limited' && (await getState2()).counts.identify === zeIdBefore, zeErr?.kind);

    // Z(d): the CLI's two stages end to end (code via env only).
    await seedLogin(base);
    const zCliCookies = join(tmp, 'cookies-zcli.json');
    writeJar(zCliCookies, []);
    const zCli1 = await runNode(CLI, ['login', '--email', Z_EMAIL, '--base-url', base, '--cookies', zCliCookies]);
    let zCli1Json = null;
    try {
      zCli1Json = JSON.parse(zCli1.stdout);
    } catch {}
    check('Z(d) CLI stage 1 requests the code and never prints the session id',
      zCli1.code === 0 && zCli1Json?.stage === 'code_requested' && !zCli1.stdout.includes('stub-session'),
      zCli1.stdout.slice(0, 140) + zCli1.stderr.slice(-120));
    const zCli2 = await runNode(CLI, ['login', '--code-env', 'INFINALL_LOGIN_CODE', '--base-url', base, '--cookies', zCliCookies], {
      env: { INFINALL_LOGIN_CODE: Z_CODE },
    });
    let zCli2Json = null;
    try {
      zCli2Json = JSON.parse(zCli2.stdout);
    } catch {}
    check('Z(d) CLI stage 2 verifies and installs; the code is never printed',
      zCli2.code === 0 && zCli2Json?.stage === 'verified' &&
        !zCli2.stdout.includes(Z_CODE) && !zCli2.stderr.includes(Z_CODE),
      zCli2.stdout.slice(0, 140) + zCli2.stderr.slice(-120));

    // Z(e): the watchdog trigger — exactly one login attempt
    // when a dead session has rounds waiting AND a code was
    // supplied; every other shape degrades to needsUser.
    const zPass = async ({ authSeq, loginOpts = {}, rounds = [wRound('alpha', 1)], states = { alpha: wState({}) } }) => {
      const spawned = [];
      const logged = [];
      const loginCalls = [];
      let authCalls = 0;
      const summary = await runPass({
        manifest: { version: 1, login: { email: Z_EMAIL }, rounds },
        authCheck: async () => authSeq[Math.min((authCalls += 1) - 1, authSeq.length - 1)],
        pidAlive: () => false,
        stateFor: (round) => states[round.name] ?? null,
        spawnRelaunch: (round) => {
          spawned.push(round.name);
          return { pid: 9100 + spawned.length };
        },
        tryLogin: async (creds) => {
          loginCalls.push(creds);
          return loginOpts.result ?? { ok: true, kind: null };
        },
        loginCode: loginOpts.code ?? null,
        loginCodeFile: loginOpts.codeFile ?? null,
        readWatchState: () => null,
        writeWatchState: () => {},
        appendLog: (e) => logged.push(e),
        now: () => new Date('2026-12-06T12:30:00.000Z'),
      });
      return { summary, spawned, logged, loginCalls, authCalls };
    };
    const ze1 = await zPass({ authSeq: [AUTH_DEAD, AUTH_OK], loginOpts: { code: '999999' } });
    check('Z(e) a dead session with a supplied code spends exactly one login attempt',
      ze1.loginCalls.length === 1 && ze1.loginCalls[0].email === Z_EMAIL &&
        ze1.summary.login.attempted === true && ze1.summary.login.ok === true,
      JSON.stringify(ze1.summary.login));
    check('Z(e) a successful login revives the queue in the SAME pass',
      ze1.summary.authOk === true && ze1.summary.resumed?.name === 'alpha' && ze1.authCalls === 2,
      JSON.stringify({ resumed: ze1.summary.resumed, authCalls: ze1.authCalls }));
    check('Z(e) the code value appears in no summary or log entry',
      !JSON.stringify(ze1.summary).includes('999999') && !JSON.stringify(ze1.logged).includes('999999'));
    const ze2 = await zPass({ authSeq: [AUTH_DEAD], loginOpts: {} });
    check('Z(e) no code supplied -> no attempt, needsUser exactly as before',
      ze2.loginCalls.length === 0 && ze2.summary.login.attempted === false &&
        ze2.summary.needsUser === true && ze2.summary.resumed === null,
      JSON.stringify(ze2.summary.login));
    const ze3 = await zPass({ authSeq: [AUTH_DEAD], loginOpts: { code: '999999', result: { ok: false, kind: 'login_refused' } } });
    check('Z(e) a failed login degrades to needsUser after exactly one attempt (never looped)',
      ze3.loginCalls.length === 1 && ze3.summary.login.ok === false &&
        ze3.summary.needsUser === true && ze3.summary.resumed === null,
      JSON.stringify(ze3.summary.login));
    const ze4 = await zPass({ authSeq: [{ ok: false, kind: 'rate_limited' }], loginOpts: { code: '999999' } });
    check('Z(e) a rate-limited session check never triggers a login',
      ze4.loginCalls.length === 0 && ze4.summary.login.attempted === false,
      JSON.stringify(ze4.summary.login));
    const zCodeFile = join(tmp, 'z-code-drop.txt');
    writeFileSync(zCodeFile, '999999\n', { mode: 0o600 });
    const ze5 = await zPass({ authSeq: [AUTH_DEAD, AUTH_OK], loginOpts: { codeFile: zCodeFile } });
    check('Z(e) a one-shot code file is consumed (read + deleted) for the attempt',
      ze5.loginCalls.length === 1 && ze5.loginCalls[0].code === '999999' && !existsSync(zCodeFile),
      JSON.stringify(ze5.summary.login));

    // Z(f): the INFINALL_LOGIN_HOST override — pins both stages
    // to the one named host, kills the cross-host fallback, and
    // the host recorded at identify wins at verify whatever the
    // env (or an explicit bases list) says by then. Unset, the
    // whole of Z(a)–Z(e) above is the unchanged behaviour.
    const inject2 = async (match, status, count = 1) => {
      const r = await fetch(`${base2}/__inject`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ match, status, count, skip: 0 }),
      });
      if (!r.ok) throw new Error('inject2 failed');
    };
    const savedHostEnv = process.env.INFINALL_LOGIN_HOST;
    const setHostEnv = (v) => {
      if (v === undefined) delete process.env.INFINALL_LOGIN_HOST;
      else process.env.INFINALL_LOGIN_HOST = v;
    };
    try {
      // Stage 1 pinned: a 504 on the pinned host is the stage's
      // result — exactly one request is fired, because no second
      // door exists to fall back to.
      setHostEnv('app');
      const zfUrls = [];
      const zfFake = (status, json) => async (url) => {
        zfUrls.push(url);
        return { status, json: async () => json, text: async () => '' };
      };
      let zfErr = null;
      try {
        await requestLoginCode({ email: Z_EMAIL, cookiesPath: join(tmp, 'cookies-zf0.json'), fetchImpl: zfFake(504, null) });
      } catch (e) {
        zfErr = e;
      }
      check('Z(f) the override pins identify to the named host and a 504 there never falls back',
        zfUrls.length === 1 && zfUrls[0] === 'https://app.infinall.ai/api/v1/auth/identify' && zfErr?.status === 504,
        JSON.stringify(zfUrls) + ' ' + zfErr?.kind);
      // Stage 1 pinned and answering: the pending challenge
      // records the issuing host and its single-host issuance.
      const zfCookies = join(tmp, 'cookies-zf.json');
      writeJar(zfCookies, []);
      zfUrls.length = 0;
      const zfReq = await requestLoginCode({
        email: Z_EMAIL,
        cookiesPath: zfCookies,
        fetchImpl: zfFake(200, { data: { sessionId: 'stub-pinned-1' } }),
      });
      const zfPending = JSON.parse(readFileSync(pendingPathFor(zfCookies), 'utf8'));
      check('Z(f) a pinned identify records the issuing host and its single-host issuance',
        zfReq.host === 'app.infinall.ai' && zfPending.base === 'https://app.infinall.ai' && zfPending.singleHost === true,
        JSON.stringify(zfPending));
      // A bogus override value is a usage error before any
      // request is fired.
      setHostEnv('bogus');
      let zfBogusCalls = 0;
      let zfBogusErr = null;
      try {
        await requestLoginCode({
          email: Z_EMAIL,
          cookiesPath: join(tmp, 'cookies-zf1.json'),
          fetchImpl: async () => {
            zfBogusCalls += 1;
            throw new Error('must not be called');
          },
        });
      } catch (e) {
        zfBogusErr = e;
      }
      check('Z(f) a bogus INFINALL_LOGIN_HOST value is a usage error and fires no request',
        zfBogusErr?.kind === 'usage' && zfBogusCalls === 0, zfBogusErr?.kind);
      setHostEnv(undefined);

      // Stage 2: the recorded host wins. This challenge was
      // issued on base2 and marked singleHost — exactly what a
      // pinned stage 1 writes (proven above). Verify must use
      // base2 alone: env unset, and even with an explicit bases
      // list naming the other door first (unpinned, that list
      // would verify against the wrong stub and be refused).
      await seedLogin(base2);
      const zgCookies = join(tmp, 'cookies-zg.json');
      writeJar(zgCookies, []);
      await requestLoginCode({ email: Z_EMAIL, cookiesPath: zgCookies, bases: [base2] });
      const zgPending = JSON.parse(readFileSync(pendingPathFor(zgCookies), 'utf8'));
      zgPending.singleHost = true;
      writeFileSync(pendingPathFor(zgCookies), JSON.stringify(zgPending, null, 2), { mode: 0o600 });
      const zgVerifyBefore = (await getState()).counts.verify;
      const zgDone = await completeLogin({ code: Z_CODE, cookiesPath: zgCookies, bases: [base, base2] });
      check('Z(f) verify uses the recorded host alone (the other door saw no verify)',
        zgDone.ok === true && (await getState()).counts.verify === zgVerifyBefore,
        JSON.stringify(zgDone));
      // …and a gateway failure on the recorded host is the
      // result — no fallback to the other door at verify either.
      await seedLogin(base2);
      const zhCookies = join(tmp, 'cookies-zh.json');
      writeJar(zhCookies, []);
      await requestLoginCode({ email: Z_EMAIL, cookiesPath: zhCookies, bases: [base2] });
      const zhPending = JSON.parse(readFileSync(pendingPathFor(zhCookies), 'utf8'));
      zhPending.singleHost = true;
      writeFileSync(pendingPathFor(zhCookies), JSON.stringify(zhPending, null, 2), { mode: 0o600 });
      await inject2('verify', 504, 1);
      const zhVerifyBefore = (await getState()).counts.verify;
      let zhErr = null;
      try {
        await completeLogin({ code: Z_CODE, cookiesPath: zhCookies });
      } catch (e) {
        zhErr = e;
      }
      check('Z(f) a 504 on the recorded host never falls back at verify',
        zhErr?.kind === 'transient' && (await getState()).counts.verify === zhVerifyBefore,
        zhErr?.kind);
    } finally {
      setHostEnv(savedHostEnv);
    }

    // Z(g): the bundle-derived verify contract — the stub now
    // enforces what the production bundle shows the real
    // client sending: body exactly {sessionId, code}, the
    // X-Device-Id the challenge was issued under, and the
    // otp_challenge cookie identify set, replayed at verify.
    // The full flow must pass against that strict stub; each
    // missing element must earn the stub's 400.
    await seedLogin(base);
    const zg2Cookies = join(tmp, 'cookies-zg2.json');
    writeJar(zg2Cookies, []);
    await requestLoginCode({ email: Z_EMAIL, cookiesPath: zg2Cookies, bases: [base] });
    const zg2Pending = JSON.parse(readFileSync(pendingPathFor(zg2Cookies), 'utf8'));
    check('Z(g) stage 1 stores the device id and the challenge cookie in the pending file',
      /^[a-zA-Z0-9-]{16,64}$/.test(zg2Pending.deviceId ?? '') &&
        (zg2Pending.cookies ?? []).some((c) => c.name === 'otp_challenge'),
      JSON.stringify({ deviceId: zg2Pending.deviceId, cookies: (zg2Pending.cookies ?? []).map((c) => c.name) }));
    const zg2Done = await completeLogin({ code: Z_CODE, cookiesPath: zg2Cookies, bases: [base] });
    check('Z(g) the full flow passes against the strict-contract stub',
      zg2Done.ok === true && zg2Done.stage === 'verified', JSON.stringify(zg2Done));

    const stripPending = (cookiesPath, field) => {
      const p = JSON.parse(readFileSync(pendingPathFor(cookiesPath), 'utf8'));
      delete p[field];
      writeFileSync(pendingPathFor(cookiesPath), JSON.stringify(p, null, 2), { mode: 0o600 });
    };
    // A pending file without the captured cookies (the old
    // two-stage design's shape) arrives at verify cookieless —
    // the strict stub refuses it 400, cold.
    await seedLogin(base);
    const zg3Cookies = join(tmp, 'cookies-zg3.json');
    writeJar(zg3Cookies, [{ name: 'refresh_token', value: 'z-keep-3', domain: 'app.infinall.ai', path: '/' }]);
    await requestLoginCode({ email: Z_EMAIL, cookiesPath: zg3Cookies, bases: [base] });
    stripPending(zg3Cookies, 'cookies');
    let zg3Err = null;
    try {
      await completeLogin({ code: Z_CODE, cookiesPath: zg3Cookies, bases: [base] });
    } catch (e) {
      zg3Err = e;
    }
    check('Z(g) verify without the challenge cookie is refused (400) and the jar is untouched',
      zg3Err?.kind === 'login_refused' && zg3Err?.status === 400 &&
        JSON.parse(readFileSync(zg3Cookies, 'utf8')).find((c) => c.name === 'refresh_token')?.value === 'z-keep-3',
      zg3Err?.kind);
    // Same for a pending file with no device id.
    await seedLogin(base);
    const zg4Cookies = join(tmp, 'cookies-zg4.json');
    writeJar(zg4Cookies, []);
    await requestLoginCode({ email: Z_EMAIL, cookiesPath: zg4Cookies, bases: [base] });
    stripPending(zg4Cookies, 'deviceId');
    let zg4Err = null;
    try {
      await completeLogin({ code: Z_CODE, cookiesPath: zg4Cookies, bases: [base] });
    } catch (e) {
      zg4Err = e;
    }
    check('Z(g) verify without the device id is refused (400)',
      zg4Err?.kind === 'login_refused' && zg4Err?.status === 400, zg4Err?.kind);

    // Raw probes against the stub's verify route isolate each
    // element: the valid baseline succeeds; each single defect
    // (an email key in the body, no cookie, no device header)
    // earns its own 400.
    await seedLogin(base);
    const zg5Cookies = join(tmp, 'cookies-zg5.json');
    writeJar(zg5Cookies, []);
    await requestLoginCode({ email: Z_EMAIL, cookiesPath: zg5Cookies, bases: [base] });
    const zg5Pending = JSON.parse(readFileSync(pendingPathFor(zg5Cookies), 'utf8'));
    const zg5Cookie = (zg5Pending.cookies ?? []).map((c) => `${c.name}=${c.value}`).join('; ');
    const rawVerify = (body, headers) =>
      fetch(`${base}/api/v1/auth/verify`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', ...headers },
        body: JSON.stringify(body),
      });
    const zg5Good = { sessionId: zg5Pending.sessionId, code: Z_CODE };
    const zg5Full = { 'X-Device-Id': zg5Pending.deviceId, Cookie: zg5Cookie };
    const zg5Email = await rawVerify({ ...zg5Good, email: Z_EMAIL }, zg5Full);
    check('Z(g) the stub refuses a verify body carrying an email key (400)',
      zg5Email.status === 400, String(zg5Email.status));
    const zg5NoCookie = await rawVerify(zg5Good, { 'X-Device-Id': zg5Pending.deviceId });
    check('Z(g) the stub refuses a verify with no challenge cookie (400)',
      zg5NoCookie.status === 400, String(zg5NoCookie.status));
    const zg5NoDevice = await rawVerify(zg5Good, { Cookie: zg5Cookie });
    check('Z(g) the stub refuses a verify with no device id (400)',
      zg5NoDevice.status === 400, String(zg5NoDevice.status));
    const zg5Ok = await rawVerify(zg5Good, zg5Full);
    check('Z(g) the stub accepts the exact bundle-shaped verify (200)',
      zg5Ok.status === 200, String(zg5Ok.status));

    server2.close();
  }

  // ---------- AA. lean tool results + paged reads + hard caps ----------
  // (2026-12-06, workstream 2: same information, fewer characters;
  // paged reads and caps modelled on Claude Code / Pydantic —
  // API-NOTES (k). The legacy shapes are rebuilt inline so the
  // size claims are measured inside the suite itself.)
  {
    const aaDir = join(tmp, 'fix-aa');
    mkdirSync(join(aaDir, 'many'), { recursive: true });
    for (let i = 0; i < 60; i += 1) writeFileSync(join(aaDir, 'many', `f${String(i).padStart(2, '0')}.txt`), `x${i}\n`);
    writeFileSync(join(aaDir, 'big.txt'), Array.from({ length: 450 }, (_, i) => `line ${i + 1} text`).join('\n'));
    const aaTb = new ToolBox(aaDir, { suites: { default: 'seq 1 3000; echo FAIL; exit 1' } });
    const env = (r) => '```tool_result\n' + JSON.stringify(r) + '\n```';

    const aaList = await aaTb.call('list_dir', { path: 'many' });
    const legacyList = {
      tool: 'list_dir', ok: true,
      entries: Array.from({ length: 60 }, (_, i) => ({ name: `f${String(i).padStart(2, '0')}.txt`, type: 'file', size: 3 })),
    };
    check('AA list_dir entries are compact strings with a total',
      aaList.ok && aaList.entries.every((e) => typeof e === 'string') && aaList.total === 60,
      JSON.stringify(aaList).slice(0, 120));
    check('AA list_dir is >=50% smaller than the legacy object shape',
      env(aaList).length <= env(legacyList).length * 0.5,
      `lean=${env(aaList).length} legacy=${env(legacyList).length}`);

    const aaPage = await aaTb.call('read_file', { path: 'big.txt' });
    check('AA a big file returns the FIRST 100 lines + total + how to ask for more',
      aaPage.ok && aaPage.returnedLines === 100 && aaPage.totalLines === 450 &&
        aaPage.content.startsWith('line 1 text') && !aaPage.content.includes('line 101 text') &&
        /read_file \{path, from: 101/.test(aaPage.more ?? ''),
      JSON.stringify({ returned: aaPage.returnedLines, more: aaPage.more }));
    const aaRange = await aaTb.call('read_file', { path: 'big.txt', from: 101, lines: 50 });
    check('AA an exact range returns exactly that range',
      aaRange.ok && aaRange.returnedLines === 50 && aaRange.content.startsWith('line 101 text') &&
        aaRange.content.includes('line 150 text') && !aaRange.content.includes('line 151 text'),
      `returned=${aaRange.returnedLines}`);
    const aaSmall = await aaTb.call('read_file', { path: 'many/f00.txt' });
    check('AA a small file still returns whole, unpaged',
      aaSmall.ok && aaSmall.content === 'x0\n' && aaSmall.more === undefined,
      JSON.stringify(aaSmall).slice(0, 100));

    const aaTests = await aaTb.call('run_tests', {});
    check('AA a failing test run is trimmed to the failure cap and spills in full',
      aaTests.ok && aaTests.exitCode === 1 && aaTests.output.length <= 10000 + 100 &&
        typeof aaTests.fullOutput === 'string' && existsSync(join(aaDir, aaTests.fullOutput)),
      `len=${aaTests.output?.length} spill=${aaTests.fullOutput}`);
    const aaBash = await aaTb.call('bash', { command: 'seq 1 5000' });
    check('AA every single result stays under the hard RESULT_CAP envelope',
      env(aaBash).length <= 24000 + 64 && env(aaTests).length <= 24000 + 64,
      `bash=${env(aaBash).length} tests=${env(aaTests).length}`);
    const aaEdit = await aaTb.call('edit_file', { path: 'many/f00.txt', old: 'x0', new: 'y0\nz0' });
    const aaWrite = await aaTb.call('write_file', { path: 'w.txt', content: 'a\nb\n' });
    check('AA edit/write results dropped their echo fields, kept the diff',
      aaEdit.ok && aaEdit.linesAdded === 2 && !('edited' in aaEdit) &&
        aaWrite.ok && aaWrite.created === true && !('bytes' in aaWrite) && !('lines' in aaWrite),
      JSON.stringify({ aaEdit, aaWrite }));
  }

  // ---------- AB. live plain-text session records ----------
  {
    const abDir = join(tmp, 'fix-ab');
    mkdirSync(abDir, { recursive: true });
    writeFileSync(join(abDir, 'note.txt'), 'alpha\n');
    const abLive = join(tmp, 'live-ab');
    await queue('conv-ab', [
      { text: 'Reading the note first.\n\n```tool\n{"tool": "read_file", "args": {"path": "note.txt"}}\n```' },
      { text: 'Now editing it.\n\n```tool\n{"tool": "edit_file", "args": {"path": "note.txt", "old": "alpha", "new": "alpha\\nbeta"}}\n```' },
      { text: 'Finished.\n\n```done\n{"summary": "note extended"}\n```' },
    ]);
    const abRun = await runNode(HARNESS, [
      '--workdir', abDir, '--conversation', 'conv-ab', '--task', 'extend the note',
      '--gate', 'true', '--log', join(tmp, 'harness-ab.jsonl'), '--base-url', base, '--cookies', cookiesPath,
      '--workstream', 'AB Live', '--live-dir', abLive,
    ]);
    let abJson = null;
    try { abJson = JSON.parse(abRun.stdout); } catch {}
    const abTxtPath = join(abLive, 'ab-live.txt');
    const abTxt = existsSync(abTxtPath) ? readFileSync(abTxtPath, 'utf8') : '';
    check('AB the round still completes with the live record on',
      abRun.code === 0 && abJson?.ok === true, abRun.stdout.slice(0, 160));
    check('AB a plain-text transcript was written live for the session',
      abTxt.includes('SESSION START') && abTxt.includes('SESSION END — done') &&
        abTxt.includes('Fable: Reading the note first.') && abTxt.includes('→ read note.txt') &&
        abTxt.includes('edited note.txt (+1/-0)'),
      abTxt.slice(0, 300));
    check('AB the transcript contains no JSON',
      !abTxt.includes('"kind"') && !abTxt.split('\n').some((l) => l.trimStart().startsWith('{')),
      abTxt.slice(0, 120));
    const abBoard = existsSync(join(abLive, 'BOARD.txt')) ? readFileSync(join(abLive, 'BOARD.txt'), 'utf8') : '';
    check('AB BOARD.txt shows who is editing what',
      abBoard.includes('ab-live') && abBoard.includes('note.txt'),
      abBoard.slice(0, 200));
    const abOff = await runNode(HARNESS, [
      '--workdir', abDir, '--conversation', 'conv-ab', '--task', 'extend the note',
      '--gate', 'true', '--log', join(tmp, 'harness-ab2.jsonl'), '--base-url', base, '--cookies', cookiesPath,
      '--workstream', 'AB Off', '--live-dir', abLive, '--no-live',
    ]);
    check('AB --no-live writes no transcript',
      abOff.code !== 0 || !existsSync(join(abLive, 'ab-off.txt')),
      `code=${abOff.code} exists=${existsSync(join(abLive, 'ab-off.txt'))}`);
  }

  // ---------- AC. recovery sweep + automated stage 1 / code fetch ----------
  {
    const acPass = async (opts) => {
      const spawned = [];
      const gaps = [];
      const summary = await runPass({
        manifest: { version: 1, login: { email: 'ac@example.com' }, rounds: opts.rounds },
        authCheck: opts.authCheck,
        pidAlive: () => false,
        stateFor: (round) => opts.states[round.name] ?? null,
        spawnRelaunch: (round) => { spawned.push(round.name); return { pid: 7000 + spawned.length }; },
        readWatchState: () => opts.prev ?? null,
        writeWatchState: () => {},
        appendLog: () => {},
        now: () => new Date('2026-12-06T13:00:00.000Z'),
        sleep: async (ms) => { gaps.push(ms); },
        sweepGapMs: 5,
        ...opts.passOpts,
      });
      return { summary, spawned, gaps };
    };
    const acRounds = [wRound('one', 1), wRound('two', 2), wRound('three', 3)];
    const acStates = { one: wState({}), two: wState({ reason: 'auth_dead_session' }), three: wState({ status: 'done', reason: 'done' }) };

    const ac1 = await acPass({ rounds: acRounds, states: acStates, authCheck: async () => AUTH_OK, passOpts: { sweep: true } });
    check('AC(a) the recovery sweep relaunches EVERY resumable round in queue order',
      JSON.stringify(ac1.spawned) === JSON.stringify(['one', 'two']) &&
        JSON.stringify(ac1.summary.swept) === JSON.stringify(['one', 'two']) &&
        ac1.summary.decisions.find((d) => d.name === 'three')?.action === 'skipped',
      JSON.stringify(ac1.spawned));
    check('AC(a) sweep spawns are sequential, spaced by the gap',
      ac1.gaps.length === 1 && ac1.gaps[0] === 5, JSON.stringify(ac1.gaps));
    const ac2 = await acPass({ rounds: acRounds, states: acStates, authCheck: async () => AUTH_DEAD, passOpts: { sweep: true } });
    check('AC(a) a dead session still launches nothing, even in a sweep',
      ac2.spawned.length === 0 && ac2.summary.needsUser === true, JSON.stringify(ac2.spawned));

    // AC(b): autoLogin with no supplied code — the watchdog fires
    // stage 1 itself, the connector honestly reports the mailbox
    // is not connected, and the pass degrades with the human step
    // spelled out. A second pass inside the freshness window does
    // NOT re-fire stage 1 (no inbox spam).
    let acStage1Calls = 0;
    const acb = await acPass({
      rounds: [wRound('one', 1)], states: { one: wState({}) },
      authCheck: async () => AUTH_DEAD,
      passOpts: {
        autoLogin: true,
        pendingAgeMs: () => null,
        requestCode: async () => { acStage1Calls += 1; return { ok: true, kind: null }; },
        fetchCode: async () => ({ ok: false, why: 'mailbox_not_connected' }),
      },
    });
    check('AC(b) the watchdog fires stage 1 itself when the session is dead and rounds wait',
      acStage1Calls === 1 && acb.summary.login.stage1.attempted === true && acb.summary.login.stage1.ok === true,
      JSON.stringify(acb.summary.login));
    check('AC(b) an unreadable mailbox degrades honestly — no login attempted, needsUser names the step',
      acb.summary.login.codeFetch.why === 'mailbox_not_connected' && acb.summary.login.attempted === false &&
        acb.summary.needsUser === true && /cannot be read automatically/.test(acb.summary.needsUserWhy ?? ''),
      JSON.stringify({ cf: acb.summary.login.codeFetch, why: acb.summary.needsUserWhy?.slice(0, 80) }));
    const acb2 = await acPass({
      rounds: [wRound('one', 1)], states: { one: wState({}) },
      authCheck: async () => AUTH_DEAD,
      prev: { rounds: {}, loginStage1At: Date.parse('2026-12-06T13:00:00.000Z') - 60000 },
      passOpts: {
        autoLogin: true,
        pendingAgeMs: () => 60000,
        requestCode: async () => { acStage1Calls += 1; return { ok: true, kind: null }; },
        fetchCode: async () => ({ ok: false, why: 'mailbox_not_connected' }),
      },
    });
    check('AC(b) a fresh in-flight challenge is never re-requested (no mailbox spam)',
      acStage1Calls === 1 && acb2.summary.login.stage1.attempted === false,
      `calls=${acStage1Calls}`);

    // AC(c): the full chain — stage 1, the connector returns a
    // code, the login lands, and the same pass revives the round.
    let acAuthCalls = 0;
    const acc = await acPass({
      rounds: [wRound('one', 1)], states: { one: wState({}) },
      authCheck: async () => ((acAuthCalls += 1) === 1 ? AUTH_DEAD : AUTH_OK),
      passOpts: {
        autoLogin: true,
        pendingAgeMs: () => null,
        requestCode: async () => ({ ok: true, kind: null }),
        fetchCode: async () => ({ ok: true, code: '112233' }),
        tryLogin: async () => ({ ok: true, kind: null }),
      },
    });
    check('AC(c) stage 1 + connector code + login revives the round in one pass',
      acc.summary.login.stage1.ok === true && acc.summary.login.codeFetch.ok === true &&
        acc.summary.login.ok === true && acc.summary.authOk === true && acc.summary.resumed?.name === 'one',
      JSON.stringify(acc.summary.login));
    check('AC(c) the fetched code appears nowhere in the summary',
      !JSON.stringify(acc.summary).includes('112233'));
  }

  // ---------- AD. uncapped writes, long fences, write conflicts ----------
  // (2026-12-06, user orders: "writes should not have limits, only
  // reads should have" + conflict rejection like a real harness.
  // write_file/edit_file carry no size cap; a block wrapped in a
  // longer fence survives content that itself contains ``` lines;
  // the read/result caps are untouched (AA covers the read side).
  // If a file changed on disk since this ToolBox read or wrote it,
  // write_file and edit_file are rejected as conflicts until the
  // file is re-read; no baseline means no opinion.)
  {
    // ToolBox level: edit rejections + the conflict cycle.
    const adDir = join(tmp, 'fix-ad');
    mkdirSync(adDir, { recursive: true });
    writeFileSync(join(adDir, 'note.md'), 'alpha\nbeta\nalpha\n');
    const adTb = new ToolBox(adDir);

    const adNotFound = await adTb.call('edit_file', { path: 'note.md', old: 'gamma', new: 'x' });
    check('AD edit_file rejects a missing "old" (existing behaviour kept)',
      !adNotFound.ok && /not found/.test(adNotFound.error ?? ''), adNotFound.error);
    const adMulti = await adTb.call('edit_file', { path: 'note.md', old: 'alpha', new: 'x' });
    check('AD edit_file rejects a multi-match "old" (existing behaviour kept)',
      !adMulti.ok && /matches 2 times/.test(adMulti.error ?? ''), adMulti.error);

    await adTb.call('read_file', { path: 'note.md' });
    writeFileSync(join(adDir, 'note.md'), 'alpha\nCHANGED\n'); // a conflicting change lands on disk
    const adEditConflict = await adTb.call('edit_file', { path: 'note.md', old: 'alpha', new: 'omega' });
    check('AD edit_file rejects a file changed since it was read, and changes nothing',
      !adEditConflict.ok && /conflict:/.test(adEditConflict.error ?? '') &&
        readFileSync(join(adDir, 'note.md'), 'utf8') === 'alpha\nCHANGED\n',
      adEditConflict.error);
    const adWriteConflict = await adTb.call('write_file', { path: 'note.md', content: 'overwrite\n' });
    check('AD write_file rejects the same conflict, and changes nothing',
      !adWriteConflict.ok && /conflict:/.test(adWriteConflict.error ?? '') &&
        readFileSync(join(adDir, 'note.md'), 'utf8') === 'alpha\nCHANGED\n',
      adWriteConflict.error);
    await adTb.call('read_file', { path: 'note.md' }); // re-read refreshes the baseline
    const adEditAfter = await adTb.call('edit_file', { path: 'note.md', old: 'CHANGED', new: 'beta' });
    check('AD after a re-read the same edit succeeds',
      adEditAfter.ok && readFileSync(join(adDir, 'note.md'), 'utf8') === 'alpha\nbeta\n',
      JSON.stringify(adEditAfter));
    const adFresh = await adTb.call('write_file', { path: 'fresh.txt', content: 'no baseline needed\n' });
    check('AD a write with no baseline still works (no read-first gate)',
      adFresh.ok && adFresh.created === true, JSON.stringify(adFresh));

    // The ~200 KB write is proven HERE, at the ToolBox level: the
    // stub streams scripted replies in small deltas (~1 KB/s), so a
    // 200 KB reply could never reach a harness child inside the
    // suite's 60 s timeout — that is a stub speed limit, not a
    // write cap. write_file itself is the unit under test.
    const adBig = '0123456789'.repeat(20000); // 200,000 chars, one line
    const adBigRes = await adTb.call('write_file', { path: 'big.txt', content: adBig });
    check('AD a ~200 KB write lands intact (writes have no size cap)',
      adBigRes.ok && readFileSync(join(adDir, 'big.txt'), 'utf8') === adBig,
      JSON.stringify(adBigRes).slice(0, 120));

    // Harness level: a 4-backtick block whose write content contains
    // ``` fences lands byte-intact, and a plain 3-backtick block in
    // the same reply still parses exactly as before.
    const fixAD = join(tmp, 'fix-ad-harness');
    mkdirSync(fixAD, { recursive: true });
    const adMd = '# Title\n\n```js\nconst x = 1;\n```\n\ntail\n';
    await queue('conv-had', [
      {
        text:
          'Writing both files.\n\n````tool\n' +
          JSON.stringify({ tool: 'write_file', args: { path: 'doc.md', content: adMd } }) +
          '\n````\n\n```tool\n' +
          JSON.stringify({ tool: 'write_file', args: { path: 'plain.txt', content: 'plain block\n' } }) +
          '\n```',
      },
      { text: 'Done.\n\n```done\n{"summary": "wrote doc.md and plain.txt"}\n```' },
    ]);
    const had = await runNode(HARNESS, [
      '--workdir', fixAD, '--conversation', 'conv-had', '--task', 'write the files',
      '--gate', 'true', '--log', join(tmp, 'harness-ad.jsonl'), '--base-url', base, '--cookies', cookiesPath,
    ]);
    let hadJson = null;
    try { hadJson = JSON.parse(had.stdout); } catch {}
    check('AD harness (long fence + plain block) succeeds', had.code === 0 && hadJson?.ok === true && hadJson?.status === 'done',
      had.stdout.slice(0, 200) + had.stderr.slice(-200));
    check('AD a write containing ``` fences lands byte-intact via a 4-backtick block',
      existsSync(join(fixAD, 'doc.md')) && readFileSync(join(fixAD, 'doc.md'), 'utf8') === adMd);
    check('AD a plain 3-backtick block still parses and lands',
      existsSync(join(fixAD, 'plain.txt')) && readFileSync(join(fixAD, 'plain.txt'), 'utf8') === 'plain block\n');
  }

  server.close();
  const failed = RESULTS.filter((r) => !r.ok);
  console.log(`\n${RESULTS.length - failed.length}/${RESULTS.length} passed  (scratch: ${tmp})`);
  process.exit(failed.length ? 1 : 0);
}

main().catch((e) => {
  console.error('test driver error:', e);
  process.exit(1);
});
