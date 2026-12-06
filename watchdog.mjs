#!/usr/bin/env node
/**
 * watchdog.mjs — session watchdog for the Infinall round system
 * (built 2026-12-06, at the user's direct order: "we need auto
 * resume — if try again comes, it should be triggered automatically
 * to try again").
 *
 * The supervisor (supervise.mjs) already relaunches a harness that
 * dies mid-round, and stops — deliberately — when the SESSION is
 * dead (reason session_dead / auth_dead_session): no local process
 * can cure a dead session, so the round parks until a human exports
 * fresh cookies. What was missing is the reverse trip: when the
 * session comes BACK, nobody relaunched the parked rounds — a human
 * (Muse, by hand, round by round) had to notice and restart each
 * supervisor. This watchdog is that notice-and-restart, automated.
 *
 * One pass (run every ~10 min by a cron agent job):
 *   1. `infinall auth` against the master cookie file. Dead →
 *      log the pass and exit quietly: NOTHING is launched against a
 *      dead session (burning launches is how rounds got stranded).
 *      One cure is attempted first, when it can help — see 1a.
 *   1a. AUTO-LOGIN (login.mjs, added later the same day at the
 *      user's own suggestion): if the session is dead, at least
 *      one round is parked waiting on it, and the operator layer
 *      has supplied a one-time code (env INFINALL_LOGIN_CODE, or
 *      a one-shot code file via INFINALL_LOGIN_CODE_FILE — read
 *      and deleted before the attempt), the watchdog invokes
 *      `infinall login` ONCE to complete the pending email-OTP
 *      challenge (the operator ran stage 1 and fetched the code
 *      from the mailbox via the cloud-browser route). Success →
 *      auth is re-checked and the pass proceeds with the revival
 *      queue. Failure, no code, or a rate-limited session check
 *      → degrade to exactly the old behaviour: needsUser, a
 *      fresh cookie export. A login is never looped or stacked.
 *   2. For each round in rounds.json (manifest order = queue
 *      order), read its supervisor state file and decide:
 *        - supervisor/child pid alive        → skip (never
 *          double-launch a live supervision);
 *        - status done / reason harness_end,
 *          credits_spend, rate_limited,
 *          config_error, signal, seed_error,
 *          usage, supervisor_error            → skip FOREVER (a
 *          finished round, a deliberate stop, or a problem a
 *          relaunch cannot cure);
 *        - status running/backoff but no live
 *          pid                                → RESUMABLE (the
 *          supervisor itself died; a fresh supervisor takes over
 *          the state file and keeps the launch count);
 *        - stopped: session_dead,
 *          auth_dead_session,
 *          session_check_failed, stalled      → RESUMABLE (the
 *          session was the blocker; auth just proved it back —
 *          or, for stalled, the harness kept stalling until the
 *          launch cap and a fresh supervisor may do better);
 *        - stopped: max_launches whose last
 *          recorded child death was transient-
 *          class (kind transient / run_gone,
 *          or a stall kill)                   → RESUMABLE
 *          (transient exhaustion);
 *        - anything else                      → skip, reason named.
 *   3. STAGGER: at most ONE resumable round is relaunched per
 *      pass, the lowest queue number first; the rest are logged
 *      as deferred to a later pass. Simultaneous relaunches are
 *      what forked the refresh-token family twice on 2026-12-06.
 *      The relaunch spawns the round's recorded supervisor
 *      command detached, with --resume semantics inherited from
 *      the supervisor itself (same conversation, state-file
 *      takeover), stdout/stderr appended to the round's own
 *      supervise logs.
 *   4. Every decision is appended to watchdog.log (JSONL) and a
 *      one-line JSON summary goes to stdout for the caller (the
 *      cron agent reports to the user only when something was
 *      resumed, a round completed since the last pass, or rounds
 *      are waiting on a dead session — the one state that needs
 *      the user: a fresh cookie export). Completion transitions
 *      are tracked in watchdog-state.json.
 *
 * Usage:
 *   node watchdog.mjs [--manifest rounds.json] [--log watchdog.log]
 *                     [--state watchdog-state.json] [--dry-run]
 *                     [--recover [--gap-ms n]]
 * --dry-run evaluates and reports but never spawns a relaunch.
 * --recover is the recovery sweep: every resumable round is
 * relaunched in the one pass, sequentially (gap between spawns),
 * instead of the usual one-per-pass stagger — the mass-restart
 * case. Real passes also run the full login automation (1b in
 * API-NOTES (k)): on a dead session with rounds waiting, the
 * watchdog fires stage 1 itself and tries the connected Gmail
 * for the code before degrading to needsUser.
 * Exit 0 on any completed pass (a dead session is a normal,
 * quiet outcome); 2 on usage/manifest errors.
 */
import { spawn } from 'node:child_process';
import {
  appendFileSync,
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { homedir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { pendingPathFor } from './login.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const INFINALL = join(HERE, 'infinall.mjs');
const MASTER_COOKIES = join(homedir(), '.infinall/cookies.json');
const DEFAULT_MANIFEST = join(HERE, 'rounds.json');
const DEFAULT_LOG = join(HERE, 'watchdog.log');
const DEFAULT_STATE = join(HERE, 'watchdog-state.json');

/** Stop reasons a returned session can cure — relaunch when auth is live. */
export const RETRYABLE_REASONS = new Set(['session_dead', 'auth_dead_session', 'session_check_failed', 'stalled']);
/** Stop reasons that must NEVER be auto-resumed. */
export const NEVER_REASONS = new Set([
  'done',
  'harness_end',
  'credits_spend',
  'rate_limited',
  'config_error',
  'signal',
  'seed_error',
  'usage',
  'supervisor_error',
  'already_running',
]);
/** Child-death kinds that make a max_launches stop "transient exhaustion". */
const TRANSIENT_DEATH_KINDS = new Set(['transient', 'run_gone']);

function pidAlive(pid) {
  if (!pid || typeof pid !== 'number') return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (e) {
    return e?.code === 'EPERM'; // exists, just not ours to signal
  }
}

function readJson(path) {
  try {
    return JSON.parse(readFileSync(path, 'utf8'));
  } catch {
    return null;
  }
}

/**
 * Decide one round from its supervisor state. Pure (pid liveness is
 * injected) so the suite can drive every branch offline.
 * Returns {action: 'resumable' | 'skip', why}.
 */
export function decideRound(state, { pidAlive: alive = pidAlive } = {}) {
  if (!state) {
    return {
      action: 'skip',
      why: 'no supervisor state file — the round was never launched (or its state is lost); its coordinator owns the first launch',
    };
  }
  if (alive(state.supervisorPid) || alive(state.childPid)) {
    return { action: 'skip', why: `supervisor alive (supervisor pid ${state.supervisorPid}, child pid ${state.childPid})` };
  }
  if (state.status === 'done' || state.reason === 'done') {
    return { action: 'skip', why: 'round finished (done)' };
  }
  if (state.status === 'running' || state.status === 'backoff') {
    return {
      action: 'resumable',
      why: `supervisor_gone: state says "${state.status}" but neither pid is alive — the supervisor itself died; a fresh supervisor takes over the state file`,
    };
  }
  if (state.status === 'stopped') {
    const reason = state.reason ?? 'unknown';
    if (RETRYABLE_REASONS.has(reason)) {
      return { action: 'resumable', why: `stopped: ${reason} — retryable once the session is back` };
    }
    if (reason === 'max_launches') {
      // Child-exit entries in the supervisor's history are the ones
      // carrying lifetimeMs + harnessStatus (their `kind` field is
      // the CHILD's death kind — the emit spread overwrites the
      // event name; verified against real state files 2026-12-06).
      const exits = (state.history ?? []).filter(
        (h) => h && typeof h.lifetimeMs === 'number' && 'harnessStatus' in h,
      );
      const last = exits[exits.length - 1];
      if (last && (TRANSIENT_DEATH_KINDS.has(last.kind) || last.stalled === true)) {
        return {
          action: 'resumable',
          why: `stopped: max_launches after transient-class deaths (last death kind=${last.kind ?? 'none'}, stalled=${Boolean(last.stalled)}) — transient exhaustion`,
        };
      }
      return {
        action: 'skip',
        why: `stopped: max_launches (last recorded death kind=${last?.kind ?? 'none'} — not transient exhaustion)`,
      };
    }
    if (NEVER_REASONS.has(reason)) {
      return { action: 'skip', why: `stopped: ${reason} — never auto-resumed` };
    }
    return { action: 'skip', why: `stopped: ${reason} — not in the retryable set` };
  }
  return { action: 'skip', why: `unknown supervisor status "${state.status}"` };
}

/** The real auth check: `infinall auth` against the master file. */
export function realAuthCheck(timeoutMs = 90000) {
  return new Promise((resolvePromise) => {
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
      child = spawn(process.execPath, [INFINALL, 'auth', '--cookies', MASTER_COOKIES], {
        cwd: HERE,
        env: process.env,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
    } catch (e) {
      done({ ok: false, kind: 'spawn_error', error: String(e?.message ?? e) });
      return;
    }
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {}
      done({ ok: false, kind: 'timeout', error: `auth check timed out after ${timeoutMs} ms` });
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
      if (j?.ok === true) done({ ok: true, kind: null });
      else done({ ok: false, kind: j?.kind ?? 'unknown', error: j?.error ?? `infinall auth exited ${code}` });
    });
  });
}

/**
 * The real auto-login: the CLI's verify stage as a child process.
 * The code reaches it through the child's ENVIRONMENT only
 * (--code-env) — never argv, never a file, never a log line.
 * Resolves {ok, kind} from the CLI's JSON stdout.
 */
export function realTryLogin({ email, code }, timeoutMs = 120000) {
  return new Promise((resolvePromise) => {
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
      child = spawn(process.execPath, [INFINALL, 'login', '--email', email, '--code-env', 'INFINALL_LOGIN_CODE'], {
        cwd: HERE,
        env: { ...process.env, INFINALL_LOGIN_CODE: code },
        stdio: ['ignore', 'pipe', 'pipe'],
      });
    } catch (e) {
      done({ ok: false, kind: 'spawn_error', error: String(e?.message ?? e) });
      return;
    }
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {}
      done({ ok: false, kind: 'timeout', error: `login timed out after ${timeoutMs} ms` });
    }, timeoutMs);
    child.stdout.on('data', (d) => {
      out = (out + d).slice(-65536);
    });
    child.stderr.on('data', () => {});
    child.on('error', (e) => {
      clearTimeout(timer);
      done({ ok: false, kind: 'spawn_error', error: String(e?.message ?? e) });
    });
    child.on('exit', (code_) => {
      clearTimeout(timer);
      let j = null;
      try {
        j = JSON.parse(out.trim());
      } catch {}
      if (j?.ok === true) done({ ok: true, kind: null });
      else done({ ok: false, kind: j?.kind ?? 'unknown', error: j?.error ?? `infinall login exited ${code_}` });
    });
  });
}

/**
 * The real stage 1: `infinall login --email …` as a child — it
 * requests the OTP and stores the pending challenge; no code is
 * involved at this stage. Resolves {ok, kind} from its JSON stdout.
 */
export function realRequestCode({ email }, timeoutMs = 120000) {
  return new Promise((resolvePromise) => {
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
      child = spawn(process.execPath, [INFINALL, 'login', '--email', email], {
        cwd: HERE,
        env: process.env,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
    } catch (e) {
      done({ ok: false, kind: 'spawn_error', error: String(e?.message ?? e) });
      return;
    }
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {}
      done({ ok: false, kind: 'timeout', error: `stage 1 timed out after ${timeoutMs} ms` });
    }, timeoutMs);
    child.stdout.on('data', (d) => {
      out = (out + d).slice(-65536);
    });
    child.stderr.on('data', () => {});
    child.on('error', (e) => {
      clearTimeout(timer);
      done({ ok: false, kind: 'spawn_error', error: String(e?.message ?? e) });
    });
    child.on('exit', (code_) => {
      clearTimeout(timer);
      let j = null;
      try {
        j = JSON.parse(out.trim());
      } catch {}
      if (j?.ok === true && j?.stage === 'code_requested') done({ ok: true, kind: null });
      else done({ ok: false, kind: j?.kind ?? 'unknown', error: j?.error ?? `infinall login exited ${code_}` });
    });
  });
}

const GMAIL_CLI = '/opt/hatch/bin/hatch_gws_cli';

function runGmailCli(args, timeoutMs = 60000) {
  return new Promise((resolvePromise) => {
    let out = '';
    let child;
    try {
      child = spawn(GMAIL_CLI, args, { env: process.env, stdio: ['ignore', 'pipe', 'pipe'] });
    } catch (e) {
      resolvePromise({ code: -1, out: '', error: String(e?.message ?? e) });
      return;
    }
    const timer = setTimeout(() => {
      try {
        child.kill('SIGKILL');
      } catch {}
      resolvePromise({ code: -1, out, error: 'gmail cli timed out' });
    }, timeoutMs);
    child.stdout.on('data', (d) => {
      out = (out + d).slice(-262144);
    });
    child.stderr.on('data', () => {});
    child.on('error', (e) => {
      clearTimeout(timer);
      resolvePromise({ code: -1, out, error: String(e?.message ?? e) });
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      resolvePromise({ code: code ?? -1, out });
    });
  });
}

/**
 * The real OTP fetch through the connected Gmail connector — used
 * ONLY when the Infinall mailbox itself is one of the connected
 * accounts. Today the connector holds a different mailbox of the
 * user's (the Infinall codes land in a mailbox that is signed into
 * the cloud browser, not connected here), so this honestly reports
 * mailbox_not_connected and the pass degrades — it activates by
 * itself the day that mailbox is connected. The code, when found,
 * is returned to the caller only: never logged, never filed.
 */
export async function realFetchCode({ email, sinceMs = 0 }) {
  const acc = await runGmailCli(['gmail', 'accounts']);
  let accounts = [];
  try {
    accounts = JSON.parse(acc.out)?.accounts ?? [];
  } catch {}
  const mine = accounts.find((a) => String(a.display_name ?? '').toLowerCase() === String(email).toLowerCase());
  if (!mine) {
    return {
      ok: false,
      why: 'mailbox_not_connected',
      detail: `the Gmail connector holds ${accounts.map((a) => a.display_name).join(', ') || 'no account'} — not ${email}`,
    };
  }
  const triage = await runGmailCli([
    'gmail', '+triage', '--query', 'infinall newer_than:1d', '--max', '5',
    '--format', 'json', '--account', mine.account_id,
  ]);
  let messages = [];
  try {
    const j = JSON.parse(triage.out);
    messages = j?.messages ?? j?.results ?? (Array.isArray(j) ? j : []);
  } catch {}
  const fresh = messages.filter((m) => {
    const t = Date.parse(m.date ?? m.internalDate ?? 0);
    return Number.isNaN(t) || t >= sinceMs - 120000;
  });
  for (const m of fresh.slice(0, 3)) {
    const id = m.id ?? m.message_id;
    if (!id) continue;
    const read = await runGmailCli(['gmail', '+read', '--id', id, '--format', 'json', '--account', mine.account_id]);
    const code = read.out.match(/(?<!\d)(\d{6})(?!\d)/)?.[1];
    if (code) return { ok: true, code };
  }
  return { ok: false, why: 'code_not_found', detail: 'no fresh Infinall code in the connected mailbox yet' };
}

/** Age of the pending login challenge for the master jar, or null. */
export function realPendingAgeMs(cookiesPath = MASTER_COOKIES) {
  try {
    return Date.now() - statSync(pendingPathFor(cookiesPath)).mtimeMs;
  } catch {
    return null;
  }
}

/** A stage-1 challenge younger than this counts as "in flight" —
 *  re-requesting would just spam the mailbox with new codes. */
export const STAGE1_FRESH_MS = 25 * 60 * 1000;

/** The real relaunch: the round's supervisor command, detached. */
export function realSpawnRelaunch(round) {
  mkdirSync(dirname(round.stdoutLog), { recursive: true });
  mkdirSync(dirname(round.stderrLog), { recursive: true });
  const outFd = openSync(round.stdoutLog, 'a');
  const errFd = openSync(round.stderrLog, 'a');
  try {
    const child = spawn(round.command[0], round.command.slice(1), {
      cwd: round.cwd ?? HERE,
      env: process.env,
      detached: true,
      stdio: ['ignore', outFd, errFd],
    });
    child.unref();
    return { pid: child.pid };
  } finally {
    closeSync(outFd);
    closeSync(errFd);
  }
}

/**
 * One watchdog pass. All side effects are injectable for the suite:
 *   { manifest, authCheck, pidAlive, spawnRelaunch, stateFor,
 *     readWatchState, writeWatchState, appendLog, now, dryRun,
 *     tryLogin, loginCode, loginCodeFile, loginEmail }
 * Resolves the pass summary (also the CLI's stdout JSON).
 */
export async function runPass(opts = {}) {
  const now = opts.now ?? (() => new Date());
  const t = now().toISOString();
  const manifest = opts.manifest ?? readJson(opts.manifestPath ?? DEFAULT_MANIFEST);
  if (!manifest || !Array.isArray(manifest.rounds)) {
    throw new Error(`watchdog manifest missing or malformed: ${opts.manifestPath ?? DEFAULT_MANIFEST}`);
  }
  const authCheck = opts.authCheck ?? (() => realAuthCheck());
  const alive = opts.pidAlive ?? pidAlive;
  const spawnRelaunch = opts.spawnRelaunch ?? realSpawnRelaunch;
  const stateFor = opts.stateFor ?? ((round) => readJson(round.stateFile ?? `${round.log}.supervise.json`));
  const logPath = opts.logPath ?? DEFAULT_LOG;
  const appendLog =
    opts.appendLog ??
    ((entry) => {
      try {
        appendFileSync(logPath, JSON.stringify(entry) + '\n');
      } catch {}
    });
  const wdStatePath = opts.wdStatePath ?? DEFAULT_STATE;
  const prevWatch = opts.readWatchState ? opts.readWatchState() : readJson(wdStatePath);
  const prevRounds = prevWatch?.rounds ?? {};
  const writeWatchState =
    opts.writeWatchState ??
    ((s) => {
      try {
        const tmp = `${wdStatePath}.tmp-${process.pid}`;
        writeFileSync(tmp, JSON.stringify(s, null, 2));
        renameSync(tmp, wdStatePath);
      } catch {}
    });

  let auth = await authCheck();
  const rounds = [...manifest.rounds].sort((a, b) => (a.queue ?? 99) - (b.queue ?? 99));
  const decisions = [];
  const completed = [];
  const nextWatchRounds = {};
  let resumed = null;
  const swept = [];

  // Pre-read every round's state and decision: the auto-login
  // step below may only spend its single attempt when at least
  // one round is genuinely parked waiting on the session.
  const roundInfo = rounds.map((round) => {
    const state = stateFor(round);
    return { round, state, decision: decideRound(state, { pidAlive: alive }) };
  });

  // ---- auto-login: ONE attempt, only when it can help ----
  // The operator layer (the cron agent) runs stage 1
  // (`infinall login --email …`), fetches the emailed code via
  // the cloud-browser Gmail route, and supplies it to this pass
  // as opts.loginCode / env INFINALL_LOGIN_CODE, or as a one-shot
  // code file (opts.loginCodeFile / env INFINALL_LOGIN_CODE_FILE)
  // that is read and deleted BEFORE the attempt. The code is
  // passed to the login child through its environment only and
  // appears in no log, summary or file. No code, no email, a
  // rate-limited session check, or a dry run → no attempt: the
  // pass degrades to the pre-login behaviour (needsUser).
  const login = {
    attempted: false,
    ok: null,
    why: null,
    stage1: { attempted: false, ok: null, why: null },
    codeFetch: { attempted: false, ok: null, why: null },
  };
  const anyWaiting = roundInfo.some((i) => i.decision.action === 'resumable');
  // One login attempt, shared by the supplied-code path below and
  // the fully automated path (stage 1 + connector code fetch).
  const attemptLogin = async (code, email) => {
    login.attempted = true;
    const tryLogin = opts.tryLogin ?? realTryLogin;
    const res = await tryLogin({ email, code }).catch((e) => ({
      ok: false,
      kind: 'login_error',
      error: String(e?.message ?? e),
    }));
    login.ok = Boolean(res?.ok);
    login.why = res?.ok
      ? 'auto-login restored the session — the revival queue proceeds in this same pass'
      : `auto-login failed (${res?.kind ?? 'unknown'}) — degraded to needsUser`;
    appendLog({ t, kind: 'watchdog_login', attempted: true, ok: login.ok, kind: res?.kind ?? null });
    if (res?.ok) auth = await authCheck();
    return res;
  };
  let stage1At = prevWatch?.loginStage1At ?? null;
  if (!auth.ok && anyWaiting) {
    if (opts.dryRun) {
      login.why = 'dry run — auto-login is never attempted';
    } else if (auth.kind === 'rate_limited') {
      login.why = 'the session check itself was rate limited — a login attempt cannot help and is never stacked on a rate limit';
      appendLog({ t, kind: 'watchdog_login', attempted: false, ok: null, why: login.why });
    } else {
      let code = opts.loginCode ?? process.env.INFINALL_LOGIN_CODE ?? null;
      const codeFile = opts.loginCodeFile ?? process.env.INFINALL_LOGIN_CODE_FILE ?? null;
      if (!code && codeFile) {
        try {
          code = readFileSync(codeFile, 'utf8').match(/\d{4,8}/)?.[0] ?? null;
        } catch {}
        try {
          rmSync(codeFile, { force: true });
        } catch {}
      }
      const email = opts.loginEmail ?? manifest.login?.email ?? process.env.INFINALL_LOGIN_EMAIL ?? null;
      if (code && email) {
        await attemptLogin(code, email);
      } else {
        login.why = !email
          ? 'no login email configured (manifest login.email or INFINALL_LOGIN_EMAIL) — degraded to needsUser'
          : 'no login code supplied this pass — degraded to needsUser';
        appendLog({ t, kind: 'watchdog_login', attempted: false, ok: null, why: login.why });
      }
    }
  }

  // ---- full automation (opts.autoLogin — the CLI enables it;
  // unit fakes opt in explicitly): no code was supplied, so the
  // watchdog runs stage 1 itself and tries to read the code from
  // the connected Gmail. Every step degrades honestly: a step that
  // cannot complete names why, and the pass falls back to
  // needsUser with the one remaining human action spelled out.
  if (!auth.ok && anyWaiting && !login.attempted && opts.autoLogin) {
    const email = opts.loginEmail ?? manifest.login?.email ?? process.env.INFINALL_LOGIN_EMAIL ?? null;
    if (opts.dryRun) {
      login.stage1.why = 'dry run — stage 1 is never fired';
    } else if (auth.kind === 'rate_limited') {
      login.stage1.why = 'the session check itself was rate limited — stage 1 is never stacked on a rate limit';
    } else if (process.env.INFINALL_WATCHDOG_AUTOLOGIN === 'off' && !opts.requestCode) {
      login.stage1.why = 'disabled by INFINALL_WATCHDOG_AUTOLOGIN=off';
    } else if (!email) {
      login.stage1.why = 'no login email configured (manifest login.email or INFINALL_LOGIN_EMAIL)';
    } else {
      const pendingAge = opts.pendingAgeMs ? opts.pendingAgeMs() : realPendingAgeMs();
      const lastStage1Age = stage1At ? now().getTime() - stage1At : null;
      if ((pendingAge !== null && pendingAge < STAGE1_FRESH_MS) || (lastStage1Age !== null && lastStage1Age < STAGE1_FRESH_MS)) {
        login.stage1.why = 'a login code was already requested recently — the challenge is still in flight (re-requesting would spam the mailbox)';
        appendLog({ t, kind: 'watchdog_login_stage1', attempted: false, ok: null, why: login.stage1.why });
      } else {
        login.stage1.attempted = true;
        const requestCode = opts.requestCode ?? realRequestCode;
        const s1 = await requestCode({ email }).catch((e) => ({
          ok: false,
          kind: 'stage1_error',
          error: String(e?.message ?? e),
        }));
        login.stage1.ok = Boolean(s1?.ok);
        login.stage1.why = s1?.ok
          ? 'stage 1 done by the watchdog — a fresh code was emailed'
          : `stage 1 failed (${s1?.kind ?? 'unknown'})`;
        appendLog({ t, kind: 'watchdog_login_stage1', attempted: true, ok: login.stage1.ok, kind: s1?.kind ?? null });
        if (s1?.ok) {
          stage1At = now().getTime();
          login.codeFetch.attempted = true;
          const fetchCode = opts.fetchCode ?? realFetchCode;
          const fc = await fetchCode({ email, sinceMs: stage1At }).catch((e) => ({
            ok: false,
            why: 'connector_error',
            detail: String(e?.message ?? e),
          }));
          login.codeFetch.ok = Boolean(fc?.ok);
          login.codeFetch.why = fc?.ok
            ? 'code read from the connected Gmail'
            : (fc?.why ?? 'unknown');
          appendLog({
            t,
            kind: 'watchdog_login_code_fetch',
            attempted: true,
            ok: login.codeFetch.ok,
            why: fc?.why ?? null,
          });
          if (fc?.ok && fc.code) await attemptLogin(fc.code, email);
        }
      }
    }
  }

  for (const { round, state, decision } of roundInfo) {
    const prev = prevRounds[round.name];
    const curStatus = state?.status ?? null;
    if (prev && prev.status !== 'done' && curStatus === 'done') completed.push(round.name);
    nextWatchRounds[round.name] = {
      status: curStatus,
      reason: state?.reason ?? null,
      launches: state?.launches ?? null,
      seenAt: t,
    };

    let action;
    let why = decision.why;
    if (decision.action !== 'resumable') {
      action = 'skipped';
    } else if (!auth.ok) {
      action = 'waiting';
      why += `; session is ${auth.kind === 'auth_dead' ? 'dead' : `unavailable (${auth.kind ?? 'unknown'})`} — nothing can resume until it returns`;
    } else if (resumed && !opts.sweep) {
      action = 'deferred';
      why += `; stagger: ${resumed.name} was relaunched this pass — at most one relaunch per pass`;
    } else if (opts.dryRun) {
      action = 'would_resume';
    } else {
      // Recovery-sweep mode (--recover): every resumable round is
      // relaunched in this pass, sequentially — a spacing gap
      // between spawns lets each supervisor's pre-flight settle
      // its jar before the next starts (the refresh lock in
      // client.mjs serialises the family the rest of the way).
      if (resumed && opts.sweep) {
        const sleepFn = opts.sleep ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
        await sleepFn(opts.sweepGapMs ?? 15000);
      }
      const { pid } = spawnRelaunch(round);
      if (!resumed) {
        resumed = { name: round.name, queue: round.queue ?? null, conversationId: round.conversationId, pid };
      }
      swept.push(round.name);
      action = 'resumed';
      why += `; relaunched detached (supervisor pid ${pid}) with --resume in ${round.conversationId}`;
      // Keep the pre-relaunch status as the transition baseline: the
      // new supervisor rewrites the state file under us, and the
      // completion detector should compare against what this pass saw.
      nextWatchRounds[round.name] = { ...nextWatchRounds[round.name] };
    }
    const entry = { t, kind: 'watchdog_decision', round: round.name, queue: round.queue ?? null, action, why };
    decisions.push({ name: round.name, queue: round.queue ?? null, action, why });
    appendLog(entry);
  }

  writeWatchState({ version: 1, updatedAt: t, rounds: nextWatchRounds, loginStage1At: stage1At });

  const waiting = decisions.filter((d) => d.action === 'waiting').map((d) => d.name);
  const deferred = decisions.filter((d) => d.action === 'deferred').map((d) => d.name);
  const summary = {
    t,
    kind: 'watchdog_pass',
    authOk: Boolean(auth.ok),
    authKind: auth.ok ? null : (auth.kind ?? 'unknown'),
    resumed,
    swept,
    deferred,
    waiting,
    completed,
    needsUser: !auth.ok && waiting.length > 0,
    needsUserWhy:
      !auth.ok && waiting.length > 0
        ? `the Infinall session is dead (${auth.kind ?? 'unknown'}) and ${waiting.length} round(s) are parked waiting for it: ${waiting.join(', ')} — ${
            login.attempted
              ? `auto-login was attempted once and failed (${login.why}); a fresh cookie export from the user is the remaining cure`
              : login.stage1.ok
                ? `the watchdog already requested a fresh login code by email, but the code cannot be read automatically (${login.codeFetch.why ?? 'fetch not attempted'}: the Infinall mailbox is not one of the Gmail connector's connected accounts) — the remaining human step is ONE of: supply the emailed code once (INFINALL_LOGIN_CODE_FILE for the next pass, or \`infinall login --code-stdin\`), connect that mailbox to the Gmail connector, or export fresh cookies`
                : 'a fresh cookie export from the user is the only cure'
          }`
        : null,
    login,
    decisions,
  };
  appendLog({ ...summary });
  return summary;
}

/**
 * The recovery sweep: one pass that relaunches EVERY round whose
 * supervisor is dead but whose state says it should be running —
 * the mass-restart case (a VM reboot kills every supervisor at
 * once, and the staggered pass would take one pass per round to
 * bring the army back). Sequential spawns with a spacing gap;
 * the never-relaunch set and the dead-session rule are unchanged.
 */
export async function runRecoverySweep(opts = {}) {
  return runPass({ ...opts, sweep: true, autoLogin: opts.autoLogin ?? true });
}

function parseArgs(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    if (a === '--dry-run') args.dryRun = true;
    else if (a === '--recover') args.recover = true;
    else if (a.startsWith('--')) args[a.slice(2)] = argv[(i += 1)];
    else args._ = a;
  }
  return args;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const args = parseArgs(process.argv.slice(2));
  try {
    const summary = await runPass({
      manifestPath: args.manifest ?? DEFAULT_MANIFEST,
      logPath: args.log ?? DEFAULT_LOG,
      wdStatePath: args.state ?? DEFAULT_STATE,
      dryRun: Boolean(args.dryRun),
      // Real passes run the full automation (stage 1 + connector
      // code fetch + login); INFINALL_WATCHDOG_AUTOLOGIN=off is
      // the operator's kill-switch, honoured inside the pass.
      autoLogin: true,
      sweep: Boolean(args.recover),
      ...(args['gap-ms'] ? { sweepGapMs: Number(args['gap-ms']) } : {}),
    });
    console.log(JSON.stringify(summary, null, 2));
    process.exit(0);
  } catch (e) {
    console.log(JSON.stringify({ ok: false, kind: 'watchdog_error', error: String(e?.message ?? e) }, null, 2));
    process.exit(2);
  }
}
