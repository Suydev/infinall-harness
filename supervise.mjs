#!/usr/bin/env node
/**
 * supervise.mjs — autoresume supervisor for the Fable harness.
 *
 * Long harness runs die silently: the Infinall session hits auth_dead
 * about one access-token lifetime (~15 min) in, and a harness process
 * can also vanish mid-turn with no harness_end in its log. The harness
 * itself already supports safe resumption (stream cursor re-attach,
 * orphan adoption, fresh-process token refresh) — what was missing is
 * the watcher that relaunches it. That is this file. (Rounds needed
 * up to 5 hand launches before this existed.)
 *
 * The supervisor runs harness.mjs as a child process and watches two
 * things: child liveness, and growth of the child's JSONL log (the
 * cursor file counts too). STUCK means:
 *   - the child exited without a harness_end event in its log, or
 *   - the child is alive but its log has not grown for the stall
 *     window (--sv-stall-ms, default 6 min — the harness's own 120 s
 *     stream watchdog handles stalls inside a healthy process; the
 *     supervisor is only for process-level death/silence).
 * On stuck it relaunches the harness against the SAME workdir and
 * SAME conversation with a short continue-task and --resume (so the
 * new process adopts the crashed run when it is still live server-
 * side instead of re-sending), after a backoff (--sv-backoff-ms).
 * Each launch gets its own log file — <log>, <log>-2.jsonl,
 * <log>-3.jsonl, … — because the harness truncates its log at
 * startup; this mirrors the manual relaunch pattern.
 *
 * STOP conditions (no relaunch; the supervisor exits and reports):
 *   - a harness_end event appears (status done = success; any other
 *     status is the harness's own deliberate stop and is reported)
 *     — EXCEPT status "stalled": a stall is not a deliberate stop,
 *     so it flows into the backoff-and-relaunch path like the other
 *     stuck deaths, and a launch cap reached that way stops with
 *     reason "stalled" (retryable by the watchdog);
 *   - a credits_spend entry appears in any launch log (the standing
 *     zero-spend rule: surface it, don't keep burning — a live child
 *     is terminated the moment a spend is seen);
 *   - the child died with kind rate_limited (never retried);
 *   - the child died with a pre-network config refusal
 *     (effort_refused / attach_refused — a relaunch can never cure
 *     those);
 *   - 3 CONSECUTIVE launches die within --sv-quick-death-ms
 *     (default 60 s) with auth errors — the fresh-process refresh is
 *     not curing auth_dead, so the session is truly dead (e.g. the
 *     user signed out of Infinall) and a fresh cookie export is
 *     needed. A launch that lives longer before dying auth_dead is
 *     the normal ~15 min expiry and relaunches normally;
 *   - max launches reached (--sv-max-launches, default 12);
 *   - SIGINT/SIGTERM (forwarded to the child; clean stop).
 *
 * One supervisor = one run: a state file (<log>.supervise.json)
 * records supervisor/child pids, launch count and history. Starting
 * a supervisor whose state file names a live supervisor or child pid
 * is refused (the double-run / session-race guard). If both pids are
 * dead, the new supervisor takes over WITHOUT losing the launch
 * count, so a supervisor restart neither double-launches nor resets
 * the cap.
 *
 * Parallel rounds: with --sv-seed-cookies <master> and
 * --sv-cookies-out <copy>, the supervisor seeds the round's OWN
 * cookie copy from the master session file on first start (0600,
 * never overwriting a copy it does not own) and points every harness
 * launch at the copy; a restart reuses the recorded copy — a live
 * chain is never re-seeded over. Live-verified 2026-12-06: parallel
 * runs on separate copies are safe (simultaneous sends plus
 * post-refresh second sends all passed, master unharmed), so the
 * operating rule is one fresh copy per round, seeded from the
 * master, stored under ~/workspace — NEVER /tmp, which this VM
 * wipes without warning (an out path under /tmp is refused).
 *
 * Session protocol (added 2026-12-06, after the day the whole
 * session died — full diagnosis in API-NOTES.md): refresh ROTATES
 * the refresh_token and the family keeps one live token, so a copy
 * that stops refreshing silently goes stale while other holders
 * (another round, the user's browser) rotate past it; copies never
 * wrote back, so the master went stale for everyone. Now:
 *   - PRE-FLIGHT: before the first launch the supervisor runs
 *     `infinall auth` against the chain file(s) — for a seeded round
 *     the master on a fresh seed, the round copy on a reuse (the
 *     copy's chain is the live one; refreshing the master first
 *     could rotate past it) — and syncs the live jar to the other
 *     file. A pre-flight that fails for a non-auth reason stops the
 *     run as session_check_failed instead of launching blind.
 *   - WRITE-BACK: after every child exit (and once more at finish)
 *     the fresher jar wins: if the round copy's refresh_token is
 *     fresher than the master's (JWT iat, else file mtime), the
 *     copy's jar replaces the master's (0600, atomic) — and the
 *     reverse when the master is fresher, so a stale copy can never
 *     clobber a live master. The master therefore always holds a
 *     current token after any round runs.
 *   - RESCUE: when a child dies auth_dead, the supervisor re-checks
 *     the other file before counting a quick death: if either file
 *     still authenticates, the live jar is synced to both and the
 *     round relaunches healed. If BOTH files are auth_dead the
 *     session is truly dead and the supervisor stops immediately
 *     with reason session_dead — distinct from a round failure, and
 *     no launches are burned discovering it. (For rounds with no
 *     seed flags and no explicit --cookies there is no chain file
 *     to check and the legacy 3-quick-death rule applies.)
 *
 * Usage:
 *   node supervise.mjs --workdir <dir> --task "…" [harness flags…]
 *     [--sv-max-launches 12] [--sv-stall-ms 360000]
 *     [--sv-backoff-ms 25000] [--sv-poll-ms 5000]
 *     [--sv-quick-death-ms 60000] [--sv-state <file>]
 *     [--sv-continue-task "…"] [--sv-task-file <file>]
 *     [--sv-seed-cookies <master>] [--sv-cookies-out <copy>]
 * Every non --sv-* argument is forwarded to harness.mjs verbatim
 * (--gate, --suite, --effort, --model, --attach, --base-url,
 * --cookies, --max-turns, --max-ms, …). If --conversation is absent
 * the supervisor pins a fresh conversation id for all launches (a
 * relaunch can only continue the SAME conversation), and --log
 * defaults to the harness default (<workdir>/.harness-log.jsonl).
 * --sv-task-file reads the task text from a file instead of --task.
 *
 * Output: progress events as JSONL on stderr; one JSON report on
 * stdout ({ok, status, reason, launches, conversationId, logs, …}).
 * Exit 0 only when the run ends with harness_end status "done".
 */
import { spawn } from 'node:child_process';
import {
  chmodSync,
  constants as fsConstants,
  copyFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';

const HERE = dirname(fileURLToPath(import.meta.url));
const HARNESS = join(HERE, 'harness.mjs');
const INFINALL = join(HERE, 'infinall.mjs');
const CONTINUE_TASK =
  'Continue the task in this workdir from where the previous run stopped; ' +
  'check the current state of the files and your gate before writing more code.';
const BOOL_FLAGS = new Set(['resume', 'no-protocol', 'no-subagents', 'no-board']);
const CONFIG_KINDS = new Set(['effort_refused', 'attach_refused']);

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function pidAlive(pid) {
  if (!pid || typeof pid !== 'number') return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return e?.code === 'EPERM'; // exists, just not ours to signal
  }
}

// ---- forwarded-arg surgery -------------------------------------------------
// The harness's parseArgs treats every --flag as value-taking except
// --resume / --no-protocol; mirror that exactly so tokens can be
// found, replaced and removed without eating a neighbour's value.
function parseFwd(tokens) {
  const entries = [];
  for (let i = 0; i < tokens.length; i += 1) {
    const t = tokens[i];
    if (t.startsWith('--')) {
      const name = t.slice(2);
      if (BOOL_FLAGS.has(name)) entries.push({ flag: name });
      else entries.push({ flag: name, value: tokens[(i += 1)] });
    } else {
      entries.push({ flag: null, value: t });
    }
  }
  return entries;
}
function serializeFwd(entries) {
  const out = [];
  for (const e of entries) {
    if (e.flag) {
      out.push(`--${e.flag}`);
      if (e.value !== undefined) out.push(e.value);
    } else out.push(e.value);
  }
  return out;
}
const getFlag = (entries, name) => entries.find((e) => e.flag === name)?.value;
const hasFlag = (entries, name) => entries.some((e) => e.flag === name);
function setFlag(entries, name, value) {
  const e = entries.find((x) => x.flag === name);
  if (e) e.value = value;
  else entries.push({ flag: name, value });
}
function removeFlag(entries, name) {
  for (let i = entries.length - 1; i >= 0; i -= 1) {
    if (entries[i].flag === name) entries.splice(i, 1);
  }
}

function launchLogPath(base, n) {
  if (n === 1) return base;
  if (base.endsWith('.jsonl')) return `${base.slice(0, -'.jsonl'.length)}-${n}.jsonl`;
  return `${base}-${n}`;
}
const cursorPathFor = (logPath) => logPath.replace(/\.jsonl$/, '') + '.cursor.json';

function fileSig(path) {
  try {
    const s = statSync(path);
    return `${s.size}:${s.mtimeMs}`;
  } catch {
    return 'absent';
  }
}

/**
 * Scan a harness JSONL log for the two entries the supervisor acts
 * on. Incremental: pass a state object to resume where the last scan
 * stopped (a partial trailing line is held over). Returns
 * { harnessEnd: entry|null, creditsSpend: boolean, spendTotal: n }.
 */
function scanLog(path, state = { offset: 0, pending: '' }) {
  const out = { harnessEnd: null, creditsSpend: false, spendTotal: 0 };
  let text;
  try {
    text = readFileSync(path, 'utf8');
  } catch {
    return out;
  }
  // A relaunched harness never truncates THIS launch's file (each
  // launch has its own), so offsets only move forward; if the file
  // somehow shrank, rescan from the start.
  if (text.length < state.offset) {
    state.offset = 0;
    state.pending = '';
  }
  const chunk = state.pending + text.slice(state.offset);
  state.offset = text.length;
  const lines = chunk.split('\n');
  state.pending = lines.pop() ?? '';
  for (const line of lines) {
    if (!line.trim()) continue;
    let e;
    try {
      e = JSON.parse(line);
    } catch {
      continue;
    }
    if (e.kind === 'harness_end') out.harnessEnd = e;
    if (e.kind === 'credits_spend') {
      out.creditsSpend = true;
      if (typeof e.totalSoFar === 'number') out.spendTotal = Math.max(out.spendTotal, e.totalSoFar);
    }
    if (e.kind === 'harness_end' && typeof e.creditsUsed === 'number') {
      out.spendTotal = Math.max(out.spendTotal, e.creditsUsed);
    }
  }
  return out;
}

// ---- session cookie sync ---------------------------------------------------
// The Infinall refresh_token ROTATES on every refresh and the token
// family keeps one live token (diagnosis in API-NOTES.md): whichever
// file a process refreshed with holds the current token afterwards,
// and every other copy of the session silently goes stale. These
// helpers keep the master file holding a current token by adopting
// the fresher jar across files. Freshness is the refresh_token's JWT
// iat when both tokens carry one (claims only — values are never
// printed or logged); otherwise the files' mtimes (a cookie file is
// rewritten on every rotation persist, so the freshest chain has the
// newest mtime). The source wins ties: at a sync point the source is
// the chain that was used most recently by construction.
function readJarFile(path) {
  try {
    const jar = JSON.parse(readFileSync(path, 'utf8'));
    return Array.isArray(jar) ? jar : null;
  } catch {
    return null;
  }
}
function refreshTokenOf(jar) {
  return jar?.find((c) => c.name === 'refresh_token')?.value ?? null;
}
function refreshTokenIat(token) {
  if (typeof token !== 'string') return null;
  const parts = token.split('.');
  if (parts.length !== 3) return null;
  try {
    const claims = JSON.parse(Buffer.from(parts[1], 'base64url').toString('utf8'));
    return typeof claims.iat === 'number' ? claims.iat : null;
  } catch {
    return null;
  }
}
function writeJarAtomic(path, jar) {
  mkdirSync(dirname(path), { recursive: true });
  const tmpPath = `${path}.tmp-${process.pid}-${randomUUID().slice(0, 8)}`;
  writeFileSync(tmpPath, JSON.stringify(jar, null, 2), { mode: 0o600 });
  renameSync(tmpPath, path);
  chmodSync(path, 0o600);
}
/**
 * Adopt the source file's cookie jar into the destination when the
 * source's refresh_token is fresher. Returns {action, reason} with
 * action 'adopted' | 'kept' | 'noop'. Never throws.
 */
function syncCookieJars(sourcePath, destPath) {
  try {
    if (resolve(sourcePath) === resolve(destPath)) return { action: 'noop', reason: 'same file' };
    const srcJar = readJarFile(sourcePath);
    if (!srcJar) return { action: 'noop', reason: 'source unreadable' };
    const srcToken = refreshTokenOf(srcJar);
    if (!srcToken) return { action: 'noop', reason: 'source has no refresh_token' };
    const dstJar = readJarFile(destPath);
    const dstToken = dstJar ? refreshTokenOf(dstJar) : null;
    if (dstToken === srcToken) return { action: 'kept', reason: 'already in sync' };
    const srcIat = refreshTokenIat(srcToken);
    const dstIat = refreshTokenIat(dstToken);
    let sourceFresher;
    if (srcIat !== null && dstIat !== null) {
      sourceFresher = srcIat >= dstIat;
    } else {
      const mtime = (p) => {
        try {
          return statSync(p).mtimeMs;
        } catch {
          return 0;
        }
      };
      sourceFresher = mtime(sourcePath) >= mtime(destPath);
    }
    if (!sourceFresher) return { action: 'kept', reason: 'destination token is fresher' };
    writeJarAtomic(destPath, srcJar);
    return { action: 'adopted', reason: 'source refresh_token is fresher' };
  } catch (e) {
    return { action: 'noop', reason: `sync failed: ${e?.message ?? e}` };
  }
}

/**
 * Pre-flight session check: run `infinall auth` against one cookie
 * file (the CLI refreshes and persists any rotation back into that
 * file). Resolves {ok:true} or {ok:false, kind, error} — the kind is
 * the CLI's own taxonomy (auth_dead / waf_block / transient / …).
 */
function runPreflight(cookiesPath, baseUrl, timeoutMs = 90000) {
  return new Promise((resolvePromise) => {
    const argv = [INFINALL, 'auth', '--cookies', cookiesPath];
    if (baseUrl) argv.push('--base-url', baseUrl);
    let out = '';
    let settled = false;
    const done = (v) => {
      if (!settled) {
        settled = true;
        resolvePromise(v);
      }
    };
    let child;
    try {
      child = spawn(process.execPath, argv, { cwd: HERE, env: process.env, stdio: ['ignore', 'pipe', 'pipe'] });
    } catch (e) {
      done({ ok: false, kind: 'spawn_error', error: String(e?.message ?? e) });
      return;
    }
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {}
      done({ ok: false, kind: 'timeout', error: `pre-flight auth timed out after ${timeoutMs} ms` });
    }, timeoutMs);
    child.stdout.on('data', (d) => {
      out = (out + d).slice(-65536);
    });
    child.stderr.on('data', () => {});
    child.on('error', (e) => {
      clearTimeout(timer);
      done({ ok: false, kind: 'spawn_error', error: String(e?.message ?? e) });
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      let j = null;
      try {
        j = JSON.parse(out.trim());
      } catch {}
      if (j?.ok === true) {
        done({ ok: true });
        return;
      }
      done({ ok: false, kind: j?.kind ?? 'unknown', error: j?.error ?? `infinall auth exited ${code}` });
    });
  });
}

function parseSupervisorArgs(argv) {
  const sv = {
    maxLaunches: 12,
    stallMs: 360000,
    backoffMs: 25000,
    pollMs: 5000,
    quickDeathMs: 60000,
    killGraceMs: 3000,
    state: null,
    continueTask: null,
    taskFile: null,
    seedCookies: null,
    cookiesOut: null,
  };
  const fwd = [];
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (!a.startsWith('--sv-')) {
      fwd.push(a);
      continue;
    }
    const key = a.slice('--sv-'.length);
    const val = argv[(i += 1)];
    switch (key) {
      case 'max-launches': sv.maxLaunches = Number(val); break;
      case 'stall-ms': sv.stallMs = Number(val); break;
      case 'backoff-ms': sv.backoffMs = Number(val); break;
      case 'poll-ms': sv.pollMs = Number(val); break;
      case 'quick-death-ms': sv.quickDeathMs = Number(val); break;
      case 'kill-grace-ms': sv.killGraceMs = Number(val); break;
      case 'state': sv.state = val; break;
      case 'continue-task': sv.continueTask = val; break;
      case 'task-file': sv.taskFile = val; break;
      case 'seed-cookies': sv.seedCookies = val; break;
      case 'cookies-out': sv.cookiesOut = val; break;
      default: throw new Error(`unknown supervisor flag --sv-${key}`);
    }
  }
  return { sv, fwd };
}

async function main() {
  const { sv, fwd } = parseSupervisorArgs(process.argv.slice(2));
  const entries = parseFwd(fwd);

  const fail = (reason, error, code = 2) => {
    console.log(JSON.stringify({ ok: false, status: 'stopped', reason, error }, null, 2));
    process.exit(code);
  };

  const workdir = getFlag(entries, 'workdir');
  if (!workdir) fail('usage', 'supervise.mjs needs the harness invocation: --workdir <dir> --task "…" [harness flags]');
  if (sv.taskFile) {
    let text;
    try {
      text = readFileSync(sv.taskFile, 'utf8');
    } catch (e) {
      fail('usage', `cannot read --sv-task-file ${sv.taskFile}: ${e.message}`);
    }
    setFlag(entries, 'task', text);
  }
  if (!getFlag(entries, 'task')) fail('usage', 'missing --task "…" (or --sv-task-file <file>)');

  // Pin a conversation: a relaunch can only continue the SAME
  // conversation, so a fresh-per-launch id would defeat autoresume.
  let conversationId = getFlag(entries, 'conversation');
  if (!conversationId) {
    conversationId = `conversation-${randomUUID()}`;
    setFlag(entries, 'conversation', conversationId);
  }

  const baseLog = getFlag(entries, 'log') ?? join(workdir, '.harness-log.jsonl');
  const statePath = sv.state ?? `${baseLog}.supervise.json`;

  // ---- per-round cookie seeding: pure validation (no writes, no
  // network) — unsafe combos are refused before anything launches.
  const seedMaster = sv.seedCookies ? resolve(sv.seedCookies) : null;
  const seedOut = sv.cookiesOut ? resolve(sv.cookiesOut) : null;
  if ((seedMaster === null) !== (seedOut === null)) {
    fail('usage', '--sv-seed-cookies and --sv-cookies-out must be given together');
  }
  const explicitCookies = getFlag(entries, 'cookies');
  if (seedMaster) {
    if (seedMaster === seedOut) {
      fail('seed_error', `--sv-cookies-out must differ from the seed master (${seedMaster}); a round never writes the master session file`);
    }
    const tmpRoots = ['/tmp', resolve(tmpdir())];
    if (tmpRoots.some((r) => seedOut === r || seedOut.startsWith(`${r}/`))) {
      fail('seed_error', `--sv-cookies-out ${seedOut} is under /tmp, which this VM wipes without warning; put the round copy under ~/workspace`);
    }
    if (explicitCookies && resolve(explicitCookies) !== seedOut) {
      fail('seed_error', `--cookies (${explicitCookies}) disagrees with --sv-cookies-out (${seedOut}); pass one or the other`);
    }
  }

  // ---- one supervisor = one run: state-file takeover check ----
  let launches = 0;
  let tookOver = false;
  let prior = null;
  if (existsSync(statePath)) {
    try {
      prior = JSON.parse(readFileSync(statePath, 'utf8'));
    } catch {
      prior = null;
    }
  }
  if (prior && (prior.status === 'running' || prior.status === 'backoff')) {
    if (pidAlive(prior.childPid) || pidAlive(prior.supervisorPid)) {
      console.log(
        JSON.stringify(
          {
            ok: false,
            status: 'stopped',
            reason: 'already_running',
            error:
              `another supervisor (pid ${prior.supervisorPid}) / harness child (pid ${prior.childPid}) ` +
              `is live for ${baseLog}; refusing to double-launch`,
            state: statePath,
          },
          null,
          2,
        ),
      );
      process.exit(2);
    }
    // Both dead: take over, keeping the launch count (and the cap).
    launches = Number(prior.launches) || 0;
    tookOver = true;
  }

  // ---- seed or reuse the round's cookie copy. Runs only when the
  // seed flags were given, and only after the already-running
  // refusal above: a live supervision's files are never touched.
  let cookiesCopy = null;
  let cookiesSeedAction = null;
  if (seedMaster) {
    const priorCopy = prior?.cookiesCopy ? resolve(prior.cookiesCopy) : null;
    if (priorCopy && priorCopy !== seedOut) {
      fail('seed_error', `the state file for ${baseLog} records a different round copy (${prior.cookiesCopy}); refusing to mix rounds`);
    }
    const outExists = existsSync(seedOut);
    const doSeed = (action) => {
      if (!existsSync(seedMaster)) fail('seed_error', `seed master not found: ${seedMaster}`);
      try {
        mkdirSync(dirname(seedOut), { recursive: true });
        copyFileSync(seedMaster, seedOut, fsConstants.COPYFILE_EXCL);
        chmodSync(seedOut, 0o600);
      } catch (e) {
        fail('seed_error', `cannot seed the round cookie copy: ${e.message}`);
      }
      cookiesSeedAction = action;
    };
    if (explicitCookies) {
      // --cookies already names the out path (the manual pattern):
      // accept the file as the round copy; seed only if missing.
      if (outExists) cookiesSeedAction = 'accepted';
      else doSeed('seeded');
    } else if (priorCopy === seedOut) {
      // Our own copy from an earlier supervision of this log: reuse
      // the live chain — never re-seed over it.
      if (outExists) cookiesSeedAction = 'reused';
      else doSeed('reseeded'); // the copy vanished; its chain is gone, start fresh from the master
    } else if (outExists) {
      fail('seed_error', `${seedOut} already exists and no state file records it as this round's copy; refusing to overwrite it`);
    } else {
      doSeed('seeded');
    }
    cookiesCopy = seedOut;
    if (!explicitCookies) setFlag(entries, 'cookies', seedOut);
  }

  const state = {
    version: 1,
    supervisorPid: process.pid,
    childPid: null,
    status: 'running',
    reason: null,
    launches,
    maxLaunches: sv.maxLaunches,
    conversationId,
    workdir,
    baseLog,
    logs: prior && tookOver ? (prior.logs ?? []) : [],
    history: prior && tookOver ? (prior.history ?? []).slice(-50) : [],
    startedAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  };
  state.sessionState = 'unknown'; // 'live' | 'dead' | 'unknown' — set by the pre-flight checks
  state.cookieSyncs = []; // [{t, from, to, action}] — the write-back/adoption record
  if (cookiesCopy) {
    state.cookiesCopy = cookiesCopy;
    state.cookiesSeedFrom = seedMaster;
    state.cookiesSeedAction = cookiesSeedAction;
  } else if (prior?.cookiesCopy) {
    // Keep the record when a later supervision of the same log runs
    // without the seed flags.
    state.cookiesCopy = prior.cookiesCopy;
  }
  const saveState = () => {
    state.updatedAt = new Date().toISOString();
    try {
      mkdirSync(dirname(statePath), { recursive: true });
      const tmpPath = `${statePath}.tmp-${process.pid}`;
      writeFileSync(tmpPath, JSON.stringify(state, null, 2));
      renameSync(tmpPath, statePath);
    } catch {}
  };
  const emit = (event, extra = {}) => {
    const line = { t: new Date().toISOString(), kind: `supervise_${event}`, ...extra };
    console.error(JSON.stringify(line));
    state.history.push(line);
    if (state.history.length > 100) state.history = state.history.slice(-100);
    saveState();
  };

  let signalReceived = null;
  for (const sig of ['SIGINT', 'SIGTERM']) {
    process.on(sig, () => {
      if (!signalReceived) signalReceived = sig;
    });
  }

  const killChild = async (child, isAlive) => {
    if (!isAlive()) return;
    try {
      child.kill('SIGTERM');
    } catch {}
    const deadline = Date.now() + sv.killGraceMs;
    while (isAlive() && Date.now() < deadline) await sleep(50);
    if (isAlive()) {
      try {
        child.kill('SIGKILL');
      } catch {}
      const hard = Date.now() + 5000;
      while (isAlive() && Date.now() < hard) await sleep(50);
    }
  };

  const finish = (status, reason, extra = {}) => {
    // Last write-back: whatever chain this round leaves behind, the
    // master should hold the fresher token (a no-op when the exit
    // sync already ran, or when the master is the fresher file).
    if (seedMaster && cookiesCopy) {
      const r = syncCookieJars(cookiesCopy, seedMaster);
      if (r.action === 'adopted') {
        state.cookieSyncs.push({ t: new Date().toISOString(), from: cookiesCopy, to: seedMaster, action: 'adopted' });
      }
    }
    state.status = status === 'done' ? 'done' : 'stopped';
    state.reason = reason;
    state.childPid = null;
    saveState();
    const report = {
      ok: status === 'done',
      status,
      reason,
      launches: state.launches,
      maxLaunches: sv.maxLaunches,
      conversationId,
      workdir,
      log: state.logs[state.logs.length - 1] ?? baseLog,
      logs: state.logs,
      state: statePath,
      ...(state.cookiesCopy ? { cookiesCopy: state.cookiesCopy } : {}),
      sessionState: state.sessionState ?? 'unknown',
      ...(state.cookieSyncs?.length ? { cookieSyncs: state.cookieSyncs } : {}),
      ...extra,
    };
    emit('end', { status, reason, launches: state.launches });
    console.log(JSON.stringify(report, null, 2));
    process.exit(status === 'done' ? 0 : reason === 'signal' ? (signalReceived === 'SIGINT' ? 130 : 143) : 1);
  };

  emit('start', {
    launchesCarried: launches,
    tookOver,
    conversationId,
    stallMs: sv.stallMs,
    backoffMs: sv.backoffMs,
    maxLaunches: sv.maxLaunches,
    ...(cookiesCopy ? { cookiesCopy, cookiesSeedAction } : {}),
  });

  // ---- session protocol: pre-flight, write-back, rescue ----
  // chainFile is the single session file for non-seeded rounds that
  // named one explicitly; seeded rounds have the master + copy pair.
  const baseUrlFwd = getFlag(entries, 'base-url') ?? null;
  const chainFile = !seedMaster && explicitCookies ? resolve(explicitCookies) : null;
  const sessionInPlay = Boolean(seedMaster || chainFile);
  const recordSync = (from, to) => {
    const r = syncCookieJars(from, to);
    const rec = { t: new Date().toISOString(), from, to, action: r.action };
    state.cookieSyncs.push(rec);
    if (state.cookieSyncs.length > 50) state.cookieSyncs = state.cookieSyncs.slice(-50);
    emit('cookie_sync', rec);
    return r;
  };
  const checkAuth = async (path) => {
    const pf = await runPreflight(path, baseUrlFwd);
    emit('session_check', { target: path, ok: pf.ok, kind: pf.ok ? null : pf.kind, error: pf.ok ? null : pf.error });
    return pf;
  };
  /**
   * Verify the session is live on at least one reachable cookie
   * file, and converge both files onto the live jar. `prefer` picks
   * the file checked first ('master' | 'copy' | 'chain'): the file
   * whose chain is most likely current, because a successful check
   * ROTATES that chain — checking a stale file first is harmless
   * (a 401 rotates nothing), but checking the wrong live file first
   * in a two-file round is avoided where the state tells us better.
   * Returns 'live' | 'dead' | 'check_failed'.
   */
  const ensureSession = async (prefer) => {
    if (!sessionInPlay) return 'live';
    if (chainFile) {
      const pf = await checkAuth(chainFile);
      if (pf.ok) {
        state.sessionState = 'live';
        saveState();
        return 'live';
      }
      state.sessionState = pf.kind === 'auth_dead' ? 'dead' : 'unknown';
      saveState();
      return pf.kind === 'auth_dead' ? 'dead' : 'check_failed';
    }
    const files = prefer === 'copy' ? [cookiesCopy, seedMaster] : [seedMaster, cookiesCopy];
    for (let i = 0; i < files.length; i += 1) {
      const pf = await checkAuth(files[i]);
      if (pf.ok) {
        state.sessionState = 'live';
        recordSync(files[i], files[1 - i]); // converge the other file onto the live jar
        saveState();
        return 'live';
      }
      if (pf.kind !== 'auth_dead') {
        state.sessionState = 'unknown';
        saveState();
        return 'check_failed';
      }
      // auth_dead on this file: fall through and try the other one.
    }
    state.sessionState = 'dead';
    saveState();
    return 'dead';
  };

  // Pre-flight before the first launch: never burn a launch on a
  // session that is already dead, and start the round on the
  // freshest token either file holds.
  if (sessionInPlay) {
    const prefer = chainFile
      ? 'chain'
      : cookiesSeedAction === 'reused' || cookiesSeedAction === 'accepted'
        ? 'copy'
        : 'master';
    const s = await ensureSession(prefer);
    if (s === 'dead') {
      finish('stopped', 'session_dead', {
        detail:
          'pre-flight `infinall auth` returned auth_dead for every cookie file this round can reach; ' +
          'the session is truly dead and no launch was burned on it — a fresh cookie export is needed',
      });
    }
    if (s === 'check_failed') {
      finish('stopped', 'session_check_failed', {
        detail:
          'the pre-flight session check failed for a reason other than auth_dead ' +
          '(see the supervise_session_check events); not launching blind',
      });
    }
  }

  let consecutiveQuickAuthDeaths = 0;

  for (;;) {
    if (signalReceived) finish('stopped', 'signal', { signal: signalReceived });
    if (state.launches >= sv.maxLaunches) {
      finish('stopped', 'max_launches', {
        detail: `launch cap reached (${sv.maxLaunches}); the run still has no harness_end`,
      });
    }
    state.launches += 1;
    const n = state.launches;
    const isRelaunch = n > 1;
    const logPath = launchLogPath(baseLog, n);
    if (!state.logs.includes(logPath)) state.logs.push(logPath);

    // Build this launch's harness argv.
    const launchEntries = entries.map((e) => ({ ...e }));
    if (isRelaunch) {
      setFlag(launchEntries, 'task', sv.continueTask ?? CONTINUE_TASK);
      removeFlag(launchEntries, 'attach'); // files rode the original task message only
      if (!hasFlag(launchEntries, 'resume')) launchEntries.push({ flag: 'resume' });
    }
    setFlag(launchEntries, 'log', logPath);
    setFlag(launchEntries, 'conversation', conversationId);
    const childArgs = serializeFwd(launchEntries);

    try {
      mkdirSync(dirname(logPath), { recursive: true });
    } catch {}
    const startedAt = Date.now();
    const child = spawn(process.execPath, [HARNESS, ...childArgs], {
      cwd: HERE,
      env: process.env,
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    state.childPid = child.pid;
    state.status = 'running';
    emit('launch', { launch: n, pid: child.pid, log: logPath, relaunch: isRelaunch });

    let outBuf = '';
    child.stdout.on('data', (d) => {
      outBuf = (outBuf + d).slice(-262144);
    });
    child.stderr.on('data', (d) => process.stderr.write(d));
    let exitInfo = null;
    child.on('exit', (code, signal) => {
      exitInfo = { code, signal };
    });
    child.on('error', (e) => {
      exitInfo = { code: -1, signal: null, error: String(e?.message ?? e) };
    });
    const isAlive = () => exitInfo === null;

    // ---- watch: liveness + log growth + live credits tripwire ----
    const cursorPath = cursorPathFor(logPath);
    let lastSig = `${fileSig(logPath)}|${fileSig(cursorPath)}`;
    let lastGrowthAt = Date.now();
    const scanState = { offset: 0, pending: '' };
    let stopRequest = null; // 'credits_spend' | 'signal'
    let deathByStall = false;
    while (isAlive()) {
      await sleep(sv.pollMs);
      if (signalReceived && !stopRequest) {
        stopRequest = 'signal';
        emit('signal_forward', { launch: n, signal: signalReceived });
        await killChild(child, isAlive);
        break;
      }
      const sig = `${fileSig(logPath)}|${fileSig(cursorPath)}`;
      if (sig !== lastSig) {
        lastSig = sig;
        lastGrowthAt = Date.now();
      }
      const scan = scanLog(logPath, scanState);
      if (scan.creditsSpend && !stopRequest) {
        stopRequest = 'credits_spend';
        emit('credits_kill', { launch: n, spendTotal: scan.spendTotal });
        await killChild(child, isAlive);
        break;
      }
      if (!stopRequest && Date.now() - lastGrowthAt > sv.stallMs) {
        deathByStall = true;
        emit('stall_kill', { launch: n, silentMs: Date.now() - lastGrowthAt });
        await killChild(child, isAlive);
        break;
      }
    }
    // The exit event can lag the kill by a tick; make sure it landed.
    const exitDeadline = Date.now() + 5000;
    while (isAlive() && Date.now() < exitDeadline) await sleep(25);
    state.childPid = null;
    const lifetimeMs = Date.now() - startedAt;

    // Write-back: the child's rotations landed in the round copy;
    // adopt them into the master before anything else reads it (the
    // freshness rule inside syncCookieJars keeps a fresher master
    // safe from a stale copy).
    if (seedMaster && cookiesCopy) recordSync(cookiesCopy, seedMaster);

    // What did the child leave behind? stdout carries one JSON object
    // (the harness result, or {ok:false, error, kind} on a fatal).
    let childJson = null;
    try {
      childJson = JSON.parse(outBuf.trim());
    } catch {
      const m = /"kind":\s*"([a-z_]+)"/.exec(outBuf);
      if (m) childJson = { kind: m[1] };
    }
    const kind = childJson?.kind ?? null;

    // Full scans: this launch's log for harness_end, every launch's
    // log for the cumulative credits tripwire.
    const finalScan = scanLog(logPath, { offset: 0, pending: '' });
    let anySpend = finalScan.creditsSpend;
    let spendTotal = finalScan.spendTotal;
    for (const p of state.logs) {
      if (p === logPath) continue;
      const s = scanLog(p, { offset: 0, pending: '' });
      anySpend = anySpend || s.creditsSpend;
      spendTotal = Math.max(spendTotal, s.spendTotal);
    }

    emit('child_exit', {
      launch: n,
      code: exitInfo?.code ?? null,
      signal: exitInfo?.signal ?? null,
      kind,
      lifetimeMs,
      stalled: deathByStall,
      harnessStatus: finalScan.harnessEnd?.status ?? null,
    });

    if (stopRequest === 'signal') finish('stopped', 'signal', { signal: signalReceived, launches: n });
    if (stopRequest === 'credits_spend' || anySpend) {
      finish('stopped', 'credits_spend', {
        creditsUsed: spendTotal,
        detail: 'a launch log shows a credits spend > 0; not relaunching (zero-spend rule)',
      });
    }
    const harnessStalled = finalScan.harnessEnd?.status === 'stalled';
    if (finalScan.harnessEnd) {
      const hs = finalScan.harnessEnd.status;
      if (hs === 'done') {
        finish('done', 'done', { harnessStatus: hs, creditsUsed: finalScan.harnessEnd.creditsUsed ?? spendTotal });
      }
      if (!harnessStalled) {
        finish('stopped', 'harness_end', {
          harnessStatus: hs,
          creditsUsed: finalScan.harnessEnd.creditsUsed ?? spendTotal,
          detail: `the harness ended itself with status "${hs}"; not relaunching`,
        });
      }
      // status "stalled": the harness produced no tool blocks after
      // a nudge — a stuck death, not a deliberate stop. Fall through
      // to the backoff-and-relaunch path below.
    }
    if (kind === 'rate_limited') {
      finish('stopped', 'rate_limited', { detail: 'the child died rate_limited (429); never retried' });
    }
    if (kind && CONFIG_KINDS.has(kind)) {
      finish('stopped', 'config_error', { kind, detail: childJson?.error ?? kind });
    }
    if (kind === 'auth_dead' && sessionInPlay) {
      // Rescue before accounting: the child may have died because
      // ANOTHER holder rotated the family past the copy's token
      // while the master (or the copy itself, on a fresh check)
      // still holds a live one. ensureSession converges both files
      // onto whichever jar still authenticates.
      const s = await ensureSession(seedMaster ? 'master' : 'chain');
      if (s === 'dead') {
        finish('stopped', 'session_dead', {
          detail:
            'the child died auth_dead and the pre-flight check confirms every reachable cookie file ' +
            'is auth_dead too; the session is truly dead — a fresh cookie export is needed',
        });
      }
      if (s === 'live') {
        emit('session_healed', { launch: n });
        consecutiveQuickAuthDeaths = 0;
      } else if (lifetimeMs < sv.quickDeathMs) {
        // check_failed: fall back to the legacy quick-death accounting.
        consecutiveQuickAuthDeaths += 1;
        if (consecutiveQuickAuthDeaths >= 3) {
          finish('stopped', 'auth_dead_session', {
            detail:
              '3 consecutive launches died within the quick-death window with auth errors; ' +
              'a fresh process is not curing auth_dead — the session is truly dead ' +
              '(a fresh cookie export is needed)',
          });
        }
      } else {
        consecutiveQuickAuthDeaths = 0;
      }
    } else if (kind === 'auth_dead' && lifetimeMs < sv.quickDeathMs) {
      consecutiveQuickAuthDeaths += 1;
      if (consecutiveQuickAuthDeaths >= 3) {
        finish('stopped', 'auth_dead_session', {
          detail:
            '3 consecutive launches died within the quick-death window with auth errors; ' +
            'a fresh process is not curing auth_dead — the session is truly dead ' +
            '(a fresh cookie export is needed)',
        });
      }
    } else {
      // Any other outcome proves the session worked at least partly.
      consecutiveQuickAuthDeaths = 0;
    }

    // Stuck (silent death, stall kill, transient failure, late
    // auth_dead, …): back off, then relaunch — unless the cap hit.
    if (state.launches >= sv.maxLaunches) {
      if (harnessStalled) {
        finish('stopped', 'stalled', {
          detail: `launch cap reached (${sv.maxLaunches}); the harness kept stalling (harness_end status "stalled" on the last launch)`,
          harnessStatus: 'stalled',
          kind,
        });
      }
      finish('stopped', 'max_launches', {
        detail: `launch cap reached (${sv.maxLaunches}); last death: kind=${kind ?? 'none'}, stalled=${deathByStall}`,
        kind,
      });
    }
    state.status = 'backoff';
    emit('backoff', { launch: n, backoffMs: sv.backoffMs, nextLaunch: n + 1, kind, stalled: deathByStall });
    const backoffEnd = Date.now() + sv.backoffMs;
    while (Date.now() < backoffEnd) {
      if (signalReceived) finish('stopped', 'signal', { signal: signalReceived });
      await sleep(Math.min(250, sv.pollMs));
    }
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((e) => {
    console.log(JSON.stringify({ ok: false, status: 'stopped', reason: 'supervisor_error', error: String(e?.message ?? e) }, null, 2));
    process.exit(2);
  });
}

export { CONTINUE_TASK, launchLogPath, scanLog, parseSupervisorArgs, syncCookieJars, refreshTokenIat };
