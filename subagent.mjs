/**
 * subagent.mjs — the spawn_subagent tool: Fable launches Fable.
 *
 * Ordered by the user 2026-12-06: the lead model in a harness run can
 * delegate a self-contained task to a SUBAGENT — a fresh session of
 * the same model — and the sub's report flows back as the tool
 * result, so a lead and its subs work "in army coordination"
 * (sub -> lead -> the round's own report -> Muse).
 *
 * How a spawn works:
 *   1. PARTITION. The sub gets its own jail at <workdir>/_subs/<name>/,
 *      pre-populated with a copy of the lead's tree (the _subs tree
 *      itself and any session cookie files are never copied). The
 *      sub NEVER writes outside its partition — the harness jail
 *      enforces that exactly as it does for the lead — and nothing
 *      flows back automatically: when the sub ends, the manager
 *      diffs the partition against the post-copy baseline and
 *      returns the changed-files list; the LEAD merges what it
 *      wants into its own tree itself, with its own tools.
 *   2. SESSION. The sub SHARES the lead's session chain: its
 *      supervisor is launched with --cookies naming the lead's own
 *      session file (the supervisor's chain-file mode — pre-flight
 *      and rescue operate on that one file). A sub deliberately
 *      gets NO independent cookie copy: the refresh_token family
 *      keeps one live token, and independent copies refreshing
 *      concurrently rotate past each other and kill the family
 *      (the 2026-12-06 double session death). Instead, every
 *      process on the shared file — lead harness, sub harnesses,
 *      supervisor pre-flights — serialises its refreshes through
 *      the client's cross-process refresh lock, reloading the jar
 *      from disk inside the lock so it always presents the
 *      freshest token. The sub's conversation is FRESH (the
 *      supervisor pins one).
 *   3. SUPERVISION. supervise.mjs semantics apply unchanged:
 *      relaunch on stall / auth death with --resume in the sub's
 *      conversation, the session rescue/write-back protocol on the
 *      sub's cookie chain, and the credits tripwire — a spend in
 *      the sub stops it and the spawn returns a FAILED report.
 *   4. REPORT. The tool call BLOCKS until the sub finishes. On
 *      success the result carries the sub's own ```done summary
 *      (its report to the lead) plus the changed-files list. On any
 *      failure — auth death, credits, the sub ending stalled /
 *      capped / interrupted, a supervisor error — the result is a
 *      FAILED report naming the cause; nothing hangs and nothing
 *      is silently lost, and the changed-files list is still
 *      returned so the lead can salvage partial work.
 *
 * Army limits (hard, here and in harness.mjs):
 *   - DEPTH = 1: the sub harness is launched with --no-subagents;
 *     its spawn_subagent calls are refused in its runner. A manager
 *     is only ever constructed for a lead.
 *   - CONCURRENCY: at most `maxConcurrent` subs alive per lead
 *     (default 3). Further spawns QUEUE inside the tool call on a
 *     FIFO semaphore until a slot frees.
 *   - NO WALL-CLOCK CAP (user rule, 2026-12-06): a sub that is
 *     making progress runs until its work is done. The sub harness
 *     is launched with an effectively disabled --max-ms; the only
 *     time-based guard is the supervisor's stall detection, which
 *     fires on INACTIVITY (no log growth), never on duration. The
 *     sub's --max-turns is set high (100) purely as an
 *     infinite-loop guard, not a schedule.
 *   - EFFORT FLOOR: the sub's effort goes through clampEffort —
 *     medium|high|max, never below Medium.
 *
 * The lead's rules are untouched: the sub gets the lead's gate and
 * suites (run inside its partition), the same denylist / env
 * scrubbing (its own ToolBox), and git push/commit stays refused
 * in every jail.
 */
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  copyFileSync,
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  readlinkSync,
  symlinkSync,
} from 'node:fs';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { clampEffort } from './client.mjs';
import { trimOutput } from './tools.mjs';
import { scanLog } from './supervise.mjs';

const HERE = dirname(fileURLToPath(import.meta.url));
const SUPERVISE = join(HERE, 'supervise.mjs');

export const SUB_MAX_TURNS = 100;
// One week in ms: the harness requires a number, and the user's rule
// is "no wall-clock cap" — this value exists only so the harness's
// duration check never fires in practice. Stall detection (the
// supervisor's, on inactivity) is the real guard.
export const SUB_MAX_MS = 7 * 24 * 60 * 60 * 1000;
export const DEFAULT_MAX_CONCURRENT = 3;
const REPORT_CAP = 16000;

export const SUB_PROTOCOL = `
You are a SUBAGENT launched by a lead agent through the spawn_subagent tool.
You work alone in this working directory — a private copy of the lead's tree.
Nothing you write here reaches the lead's tree automatically: when you
finish, the runner sends your done summary plus the list of files you
changed back to the lead, and the lead merges what it wants itself.
- Your \`\`\`done summary IS your report to the lead. Make it complete and
  concrete: what you did, what you changed and why, what you ran
  (builds/tests) and their results, and anything unfinished or uncertain.
- You have NO spawn_subagent tool — the delegation depth cap is 1. If the
  task needs more hands, say so in your report instead of delegating.
- You are not a member of the agents board (no list_agents / message_agent):
  coordination with other workstreams flows through your lead.
- Stay inside this working directory and inside the task you were given.
`;

export function normalizeSubName(name) {
  const slug = String(name ?? '')
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9-_]+/g, '-')
    .replace(/^[-_]+|[-_]+$/g, '');
  if (!slug) throw new Error('spawn_subagent: "name" must be a non-empty slug (letters, digits, - or _)');
  if (slug.length > 40) throw new Error('spawn_subagent: "name" is too long (max 40 chars)');
  return slug;
}

/** Recursive content snapshot: relpath -> sha256 (files) / link target. */
export function snapshotTree(root) {
  const out = new Map();
  const walk = (dir) => {
    let entries;
    try {
      entries = readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const e of entries) {
      const abs = join(dir, e.name);
      const rel = relative(root, abs).split(sep).join('/');
      if (e.isDirectory()) {
        walk(abs);
      } else if (e.isSymbolicLink()) {
        try {
          out.set(rel, `link:${readlinkSync(abs)}`);
        } catch {}
      } else if (e.isFile()) {
        try {
          out.set(rel, createHash('sha256').update(readFileSync(abs)).digest('hex'));
        } catch {}
      }
    }
  };
  walk(root);
  return out;
}

export function diffSnapshots(before, after) {
  const added = [];
  const modified = [];
  const deleted = [];
  for (const [rel, hash] of after) {
    if (!before.has(rel)) added.push(rel);
    else if (before.get(rel) !== hash) modified.push(rel);
  }
  for (const rel of before.keys()) {
    if (!after.has(rel)) deleted.push(rel);
  }
  added.sort();
  modified.sort();
  deleted.sort();
  return { added, modified, deleted };
}

export class SubagentManager {
  /**
   * @param opts.workdir     the LEAD's jail root; partitions live under it
   * @param opts.baseUrl     API base (the stub in tests, live otherwise)
   * @param opts.cookiesPath the lead's session file — the seed master for subs
   * @param opts.model       model id; subs run the same model as the lead
   * @param opts.gate        the lead's gate command (forwarded; runs in the partition)
   * @param opts.suites      the lead's named suites (forwarded)
   * @param opts.maxConcurrent  army cap per lead (default 3)
   * @param opts.svOpts      {pollMs, backoffMs, stallMs} supervisor tuning overrides
   * @param opts.log         (entry) => void — the lead's run log
   * @param opts.runSubImpl  test seam: replaces the supervise.mjs child process
   */
  constructor({
    workdir,
    baseUrl = null,
    cookiesPath = null,
    model = 'claude-fable-5-2',
    gate = null,
    suites = {},
    maxConcurrent = DEFAULT_MAX_CONCURRENT,
    svOpts = {},
    log = () => {},
    runSubImpl = null,
  }) {
    this.root = resolve(workdir);
    this.baseUrl = baseUrl;
    this.cookiesPath = cookiesPath;
    this.model = model;
    this.gate = gate;
    this.suites = suites;
    this.maxConcurrent = Math.max(1, Number(maxConcurrent) || DEFAULT_MAX_CONCURRENT);
    this.svOpts = svOpts;
    this.log = log;
    this.runSubImpl = runSubImpl;
    this.inFlight = 0;
    this.waiters = [];
    this.usedNames = new Set();
  }

  subsRoot() {
    return join(this.root, '_subs');
  }
  partitionFor(name) {
    return join(this.subsRoot(), name);
  }
  logFor(name) {
    return join(this.subsRoot(), '.logs', `${name}.jsonl`);
  }

  async acquireSlot(name) {
    if (this.inFlight < this.maxConcurrent) {
      this.inFlight += 1;
      return;
    }
    this.log({ kind: 'subagent_queued', name, inFlight: this.inFlight, cap: this.maxConcurrent });
    await new Promise((r) => this.waiters.push(r));
    this.inFlight += 1;
  }
  releaseSlot() {
    this.inFlight -= 1;
    const next = this.waiters.shift();
    if (next) next();
  }

  /**
   * Copy the lead's tree into the partition (never _subs, never
   * session files). A hand walk, not cpSync: the partition lives
   * INSIDE the tree being copied, which cpSync refuses outright
   * ("cannot copy to a subdirectory of self").
   */
  preparePartition(name) {
    const partition = this.partitionFor(name);
    mkdirSync(partition, { recursive: true });
    const walk = (srcDir, dstDir) => {
      for (const e of readdirSync(srcDir, { withFileTypes: true })) {
        if (dstDir === partition && e.name === '_subs') continue;
        if (e.name.endsWith('infinall-cookies.json')) continue;
        const src = join(srcDir, e.name);
        const dst = join(dstDir, e.name);
        if (e.isDirectory()) {
          mkdirSync(dst, { recursive: true });
          walk(src, dst);
        } else if (e.isSymbolicLink()) {
          try {
            symlinkSync(readlinkSync(src), dst);
          } catch {}
        } else if (e.isFile()) {
          copyFileSync(src, dst);
        }
      }
    };
    walk(this.root, partition);
    return partition;
  }

  /**
   * The default sub runner: one supervise.mjs child process. Resolves
   * { code, report } where report is the supervisor's stdout JSON (or
   * null when unparseable). Never rejects on a non-zero exit — a dead
   * sub is a report, not an exception.
   */
  runSubProcess(ctx) {
    return new Promise((resolvePromise) => {
      const args = [
        SUPERVISE,
        '--workdir', ctx.partition,
        '--task', ctx.subTask,
        '--log', ctx.logPath,
        '--model', this.model,
        '--effort', ctx.effort,
        '--max-turns', String(SUB_MAX_TURNS),
        '--max-ms', String(SUB_MAX_MS),
        '--no-subagents',
        '--no-board',
        // The SHARED chain: the sub supervisor and its harness use
        // the lead's own session file (supervisor chain-file mode),
        // never an independent copy — see the header, point 2.
        '--cookies', this.cookiesPath,
      ];
      if (this.baseUrl) args.push('--base-url', this.baseUrl);
      if (this.gate) args.push('--gate', this.gate);
      for (const [k, v] of Object.entries(this.suites)) args.push('--suite', `${k}=${v}`);
      if (this.svOpts.pollMs) args.push('--sv-poll-ms', String(this.svOpts.pollMs));
      if (this.svOpts.backoffMs) args.push('--sv-backoff-ms', String(this.svOpts.backoffMs));
      if (this.svOpts.stallMs) args.push('--sv-stall-ms', String(this.svOpts.stallMs));
      let stdout = '';
      let stderrTail = '';
      const child = spawn(process.execPath, args, {
        cwd: HERE,
        env: process.env,
        stdio: ['ignore', 'pipe', 'pipe'],
      });
      child.stdout.on('data', (d) => {
        stdout = (stdout + d).slice(-262144);
      });
      child.stderr.on('data', (d) => {
        stderrTail = (stderrTail + d).slice(-8192);
      });
      child.on('error', (e) => resolvePromise({ code: -1, report: null, stderrTail: String(e?.message ?? e) }));
      child.on('exit', (code) => {
        let report = null;
        try {
          report = JSON.parse(stdout.trim());
        } catch {
          const m = /\{[\s\S]*\}/.exec(stdout);
          if (m) {
            try {
              report = JSON.parse(m[0]);
            } catch {}
          }
        }
        resolvePromise({ code: code ?? -1, report, stderrTail });
      });
    });
  }

  /** Read the sub's launch logs: last harness_end + the credits tripwire state. */
  inspectLogs(logPaths) {
    let harnessEnd = null;
    let creditsSpend = false;
    let spendTotal = 0;
    for (const p of logPaths) {
      if (!p || !existsSync(p)) continue;
      const s = scanLog(p, { offset: 0, pending: '' });
      if (s.harnessEnd) harnessEnd = s.harnessEnd;
      if (s.creditsSpend) creditsSpend = true;
      spendTotal = Math.max(spendTotal, s.spendTotal);
    }
    return { harnessEnd, creditsSpend, spendTotal };
  }

  /**
   * Spawn one subagent and block until it finishes. Returns the tool
   * result object the lead sees. Throws only for pre-launch refusals
   * (bad name, duplicate name, missing task) — the harness turns
   * those into a tool error the lead can act on.
   */
  async spawn(args = {}) {
    const name = normalizeSubName(args.name);
    const task = typeof args.task === 'string' ? args.task.trim() : '';
    if (!task) throw new Error('spawn_subagent: "task" must be a non-empty, self-contained brief for the sub');
    // The effort floor is the client's clamp — an explicit low is
    // refused before anything is created or launched.
    const effort = clampEffort(args.effort ?? 'high');
    if (this.usedNames.has(name)) {
      throw new Error(`spawn_subagent: a sub named "${name}" was already launched in this run — pick a different name`);
    }
    this.usedNames.add(name);

    await this.acquireSlot(name);
    try {
      return await this.runSub(name, task, effort);
    } finally {
      this.releaseSlot();
    }
  }

  async runSub(name, task, effort) {
    const partition = this.preparePartition(name);
    const baseline = snapshotTree(partition);
    const logPath = this.logFor(name);
    mkdirSync(dirname(logPath), { recursive: true });
    const subTask = `${SUB_PROTOCOL}\n---\n\n${task}`;
    const ctx = { name, partition, logPath, subTask, effort };
    this.log({ kind: 'subagent_launch', name, partition, effort });

    let outcome;
    if (this.runSubImpl) {
      outcome = await this.runSubImpl(ctx);
    } else {
      const { code, report, stderrTail } = await this.runSubProcess(ctx);
      const logs = report?.logs?.length ? report.logs : [logPath];
      const seen = this.inspectLogs(logs);
      outcome = { code, report, stderrTail, ...seen };
    }

    const changedFiles = diffSnapshots(baseline, snapshotTree(partition));
    const base = {
      tool: 'spawn_subagent',
      name,
      partition: `_subs/${name}`,
      changedFiles,
      conversationId: outcome.report?.conversationId ?? null,
      launches: outcome.report?.launches ?? null,
    };

    // The credits tripwire outranks every other outcome: a spend
    // anywhere in the sub's logs is a FAILED report, always.
    const creditsUsed = Math.max(
      outcome.spendTotal ?? 0,
      typeof outcome.harnessEnd?.creditsUsed === 'number' ? outcome.harnessEnd.creditsUsed : 0,
    );
    if (outcome.creditsSpend || outcome.report?.reason === 'credits_spend' || creditsUsed > 0) {
      const error = `subagent "${name}" FAILED: credits tripwire — the sub spent ${creditsUsed} credit(s); it was stopped and its work was NOT integrated`;
      this.log({ kind: 'subagent_failed', name, cause: 'credits_spend', creditsUsed });
      return { ...base, ok: false, status: 'failed', creditsUsed, error, report: trimOutput(outcome.harnessEnd?.summary ?? error, REPORT_CAP) };
    }
    if (outcome.report?.status === 'done' && outcome.harnessEnd?.status === 'done') {
      const report = trimOutput(String(outcome.harnessEnd.summary ?? '(the sub finished without a summary)'), REPORT_CAP);
      this.log({ kind: 'subagent_done', name, creditsUsed: 0, changedFiles });
      return { ...base, ok: true, status: 'done', creditsUsed: 0, report };
    }
    // Failure honesty: name the cause, keep the partial work visible.
    let cause;
    if (outcome.report?.reason === 'session_dead' || outcome.report?.reason === 'auth_dead_session') {
      cause = 'the shared Infinall session died (auth_dead) — a fresh cookie export is needed before any sub can run';
    } else if (outcome.harnessEnd) {
      cause = `the sub ended itself with status "${outcome.harnessEnd.status}" instead of finishing`;
    } else if (outcome.report?.reason) {
      cause = `the supervisor stopped the sub: ${outcome.report.reason}${outcome.report.detail ? ` — ${outcome.report.detail}` : ''}`;
    } else if (outcome.report === null || outcome.report === undefined) {
      cause = `the sub supervisor exited (code ${outcome.code}) without a parseable report`;
    } else {
      cause = `the sub did not finish (supervisor status "${outcome.report?.status ?? 'unknown'}")`;
    }
    const error = `subagent "${name}" FAILED: ${cause}. Any files it changed are listed in changedFiles and remain in its partition (${base.partition}) for salvage; nothing was merged into your tree.`;
    this.log({ kind: 'subagent_failed', name, cause, creditsUsed: 0 });
    return {
      ...base,
      ok: false,
      status: 'failed',
      creditsUsed: 0,
      error,
      report: trimOutput(outcome.harnessEnd?.summary ?? error, REPORT_CAP),
    };
  }
}
