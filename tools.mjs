/**
 * tools.mjs — the harness runner's hands (API-NOTES.md section (d)).
 *
 * Every file tool is jailed to ONE working directory: paths are resolved
 * against it and anything escaping (absolute paths, `..`) is refused
 * before a file is touched. Secret paths are refused to every tool,
 * including bash, whose command string is scanned against the same
 * denylist before it runs. bash is cwd-jailed, runs with a scrubbed
 * environment (no proxy credentials, no tokens), refuses git push /
 * git commit, and is timeout- and output-capped; every command is
 * reported through the onBash callback for the run log.
 */
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, readdirSync, statSync, writeFileSync } from 'node:fs';
import { dirname, resolve, sep } from 'node:path';

// ---- Context-protection constants (ONE place — API-NOTES (k)) ----
// Modelled on the established harnesses (research pass 2026-12-06):
// Claude Code pages its Read tool (offset/limit, a line cap, a
// per-line char cap), caps bash at ~30k chars on success and ~10k
// on failure (head+tail), and spills oversized output to a file
// with a preview + path; Pydantic's harness keeps one named
// MAX_OUTPUT_CHARS with an explicit omitted-count marker.
//   READ_PAGE_LINES  default read_file page (first N lines + total
//                    + how to ask for more); explicit from/lines
//                    still page exactly as asked.
//   LIST_PAGE_SIZE   default list_dir page, same shape.
//   LINE_CAP         one line longer than this is cut mid-line.
//   OUTPUT_CAP       inline cap for a SUCCESSFUL bash/test output.
//   FAIL_OUTPUT_CAP  inline cap for a FAILED one (failures carry
//                    less context — the tail still survives).
//   RESULT_CAP       the HARD cap on any single serialized tool
//                    result, whatever produced it (~32k-token
//                    results are what poison a context).
export const READ_PAGE_LINES = 100;
export const LIST_PAGE_SIZE = 100;
export const LINE_CAP = 2000;
export const READ_CAP = 20000;
export const OUTPUT_CAP = 20000;
export const FAIL_OUTPUT_CAP = 10000;
export const RESULT_CAP = 24000;

// Rule 1 denylist: a path is secret if any segment matches one of these,
// or the basename matches. Applied to file tools and to bash command
// strings alike.
const DENY_SEGMENT =
  /(^\.env($|\.)|credentials|secret|\.pem$|\.key$|id_rsa|\.ssh|\.aws|\.gnupg|\.netrc)/i;
const DENY_BASENAME = /^(config\.json|infinall-cookies\.json|\.env.*|credentials.*|.*secret.*|.*\.pem|.*\.key|id_rsa.*)$/i;

export function isDeniedPath(p) {
  const parts = String(p).split(/[\\/]+/).filter(Boolean);
  return parts.some((seg) => DENY_SEGMENT.test(seg) || DENY_BASENAME.test(seg));
}

const BASH_DENY =
  /(\.env\b|credentials|secret|\.pem\b|\.key\b|id_rsa|\.ssh|\.aws|\.gnupg|\.netrc|infinall-cookies|config\.json)/i;
const GIT_DENY = /\bgit\s+(push|commit)\b/;

export function bashRefusal(command) {
  if (GIT_DENY.test(command)) {
    return 'refused: git push/commit are not available to the harness — landing (commit + push) stays with the runner after a green gate';
  }
  const m = BASH_DENY.exec(command);
  if (m) {
    return `refused: command names a denylisted secret path ("${m[0]}") — secrets are unreadable to every tool, bash included`;
  }
  return null;
}

/**
 * Head+tail trim: an oversized result keeps its beginning AND its end
 * (test summaries and error tails live at the end) with an explicit
 * marker naming how much was cut from the middle.
 */
export function trimOutput(text, cap = OUTPUT_CAP) {
  const s = String(text ?? '');
  if (s.length <= cap) return s;
  const head = Math.ceil(cap * 0.55);
  const tail = cap - head;
  return s.slice(0, head) + `\n…[trimmed ${s.length - cap} chars]…\n` + s.slice(-tail);
}

/** Cut one over-long line mid-line (minified files, data URIs). */
export function capLine(line, cap = LINE_CAP) {
  const s = String(line);
  return s.length <= cap ? s : s.slice(0, cap) + `…[line trimmed, ${s.length - cap} chars cut]`;
}

const trim = trimOutput;

/** sha256 of a file's text content — the conflict baseline unit. */
function contentHash(text) {
  return createHash('sha256').update(String(text)).digest('hex');
}

/** Cheap line-diff summary: common prefix/suffix lines are unchanged;
 *  everything between them counts as removed/added. */
export function lineDiff(oldText, newText) {
  const A = String(oldText).split('\n');
  const B = String(newText).split('\n');
  let p = 0;
  while (p < A.length && p < B.length && A[p] === B[p]) p += 1;
  let s = 0;
  while (s < A.length - p && s < B.length - p && A[A.length - 1 - s] === B[B.length - 1 - s]) s += 1;
  return { linesAdded: B.length - p - s, linesRemoved: A.length - p - s };
}

export class ToolBox {
  /**
   * @param workdir  the jail root (must exist)
   * @param opts.suites  { name: command } fixed run_tests suites; 'default' required for suite-less calls
   * @param opts.onBash  ({command, exitCode, output}) audit callback (run log)
   */
  constructor(workdir, { suites = {}, onBash = null } = {}) {
    this.root = resolve(workdir);
    this.suites = suites;
    this.onBash = onBash;
    this.spillCount = 0;
    // Conflict baselines (abs path -> content hash): a path enters
    // this map only when THIS instance reads or writes it, so the
    // check in checkConflict is pure conflict detection (the file
    // moved under us — another process, a bash command, a merge),
    // never a read-first workflow gate.
    this.baselines = new Map();
  }

  /** Reject a write/edit when the file changed on disk since this
   *  instance last read or wrote it. No baseline -> no opinion. */
  checkConflict(abs, path) {
    const base = this.baselines.get(abs);
    if (base === undefined) return;
    const current = existsSync(abs) ? contentHash(readFileSync(abs, 'utf8')) : null;
    if (current !== base) {
      throw new Error(
        `conflict: "${path}" changed on disk since you last read or wrote it — re-read the file, then redo the edit`,
      );
    }
  }

  /**
   * Spill an oversized shell output to a file inside the jail
   * (Claude Code's persisted-output pattern): the model gets the
   * trimmed inline text plus the path, and can page the full text
   * back with read_file. Returns the jail-relative path.
   */
  spill(text) {
    this.spillCount += 1;
    const rel = `.tool-output/out-${this.spillCount}.txt`;
    const abs = resolve(this.root, rel);
    mkdirSync(dirname(abs), { recursive: true });
    writeFileSync(abs, String(text ?? ''));
    return rel;
  }

  /** Inline shape for a shell result: success and failure carry
   *  different caps; oversized output spills to a file. */
  shellResult(r) {
    const failed = r.exitCode !== 0;
    const cap = failed ? FAIL_OUTPUT_CAP : OUTPUT_CAP;
    const out = { exitCode: r.exitCode, output: trimOutput(r.output, cap) };
    if (String(r.output ?? '').length > cap) out.fullOutput = this.spill(r.output);
    return out;
  }

  jail(p) {
    if (typeof p !== 'string' || p.length === 0) throw new Error('path must be a non-empty string');
    if (isDeniedPath(p)) throw new Error(`refused: "${p}" is a denylisted secret path`);
    const abs = resolve(this.root, p);
    if (abs !== this.root && !abs.startsWith(this.root + sep)) {
      throw new Error(`refused: "${p}" escapes the working directory`);
    }
    return abs;
  }

  async call(name, args = {}) {
    try {
      const result = await this.dispatch(name, args ?? {});
      // Per-tool result size guard: no single result may flood the next
      // Fable turn. Trim the largest string field(s) head+tail to fit.
      if (JSON.stringify(result).length > RESULT_CAP) {
        const stringKeys = Object.keys(result)
          .filter((k) => typeof result[k] === 'string')
          .sort((a, b) => result[b].length - result[a].length);
        for (const k of stringKeys) {
          const excess = JSON.stringify(result).length - RESULT_CAP;
          if (excess <= 0) break;
          result[k] = trimOutput(result[k], Math.max(500, result[k].length - excess - 100));
        }
      }
      return { tool: name, ok: true, ...result };
    } catch (e) {
      return { tool: name, ok: false, error: String(e?.message ?? e) };
    }
  }

  async dispatch(name, args) {
    switch (name) {
      case 'list_dir': {
        // Paged + compact: entries are strings — "name/" for a
        // directory, "name:size" for a file — one page of
        // LIST_PAGE_SIZE, the total, and how to page further.
        const abs = this.jail(args.path ?? '.');
        const all = readdirSync(abs, { withFileTypes: true });
        const offset = Math.max(0, Number(args.offset ?? 0));
        const page = all.slice(offset, offset + LIST_PAGE_SIZE);
        const entries = page.map((e) => {
          if (e.isDirectory()) return `${e.name}/`;
          let size = null;
          try {
            size = statSync(resolve(abs, e.name)).size;
          } catch {}
          return size === null ? e.name : `${e.name}:${size}`;
        });
        const out = { entries, total: all.length };
        if (offset + page.length < all.length) {
          out.more = `${all.length - offset - page.length} more — list_dir {path, offset: ${offset + page.length}}`;
        }
        return out;
      }
      case 'read_file': {
        // Paged: with no explicit window, a file over
        // READ_PAGE_LINES comes back as its first page + the total
        // + how to ask for the rest; small files return whole.
        const abs = this.jail(args.path);
        const raw = readFileSync(abs, 'utf8');
        this.baselines.set(abs, contentHash(raw));
        const lines = raw.split('\n');
        const paged = args.from === undefined && args.lines === undefined && lines.length > READ_PAGE_LINES;
        const from = Math.max(1, Number(args.from ?? 1));
        const count = Math.max(1, Number(args.lines ?? (paged ? READ_PAGE_LINES : lines.length)));
        const returned = Math.max(0, Math.min(count, lines.length - from + 1));
        const slice = lines.slice(from - 1, from - 1 + returned).map((l) => capLine(l)).join('\n');
        const out = {
          content: trimOutput(slice, READ_CAP),
          totalLines: lines.length,
          returnedLines: returned,
        };
        if (from > 1) out.from = from;
        if (from - 1 + returned < lines.length) {
          out.more = `lines ${from + returned}-${lines.length} remain — read_file {path, from: ${from + returned}, lines: ${READ_PAGE_LINES}}`;
        }
        return out;
      }
      case 'write_file': {
        const abs = this.jail(args.path);
        if (typeof args.content !== 'string') throw new Error('content must be a string');
        this.checkConflict(abs, args.path);
        const prev = existsSync(abs) ? readFileSync(abs, 'utf8') : null;
        mkdirSync(dirname(abs), { recursive: true });
        writeFileSync(abs, args.content);
        this.baselines.set(abs, contentHash(args.content));
        return {
          created: prev === null,
          ...(prev === null
            ? { linesAdded: args.content.split('\n').length, linesRemoved: 0 }
            : lineDiff(prev, args.content)),
        };
      }
      case 'edit_file': {
        const abs = this.jail(args.path);
        if (typeof args.old !== 'string' || typeof args.new !== 'string') {
          throw new Error('old and new must be strings');
        }
        this.checkConflict(abs, args.path);
        const raw = readFileSync(abs, 'utf8');
        const occurrences = raw.split(args.old).length - 1;
        if (occurrences === 0) throw new Error('edit_file: "old" not found — no change made');
        if (occurrences > 1) {
          throw new Error(`edit_file: "old" matches ${occurrences} times — it must match exactly once`);
        }
        const next = raw.replace(args.old, args.new);
        writeFileSync(abs, next);
        this.baselines.set(abs, contentHash(next));
        return { ...lineDiff(args.old, args.new) };
      }
      case 'run_tests': {
        const suiteName = args.suite ?? 'default';
        const command = this.suites[suiteName];
        if (!command) {
          throw new Error(
            `unknown test suite "${suiteName}" — fixed suites: ${Object.keys(this.suites).join(', ') || '(none configured)'}`,
          );
        }
        const r = await this.runShell(command, args.timeout_s);
        return this.shellResult(r);
      }
      case 'bash': {
        if (typeof args.command !== 'string' || !args.command.trim()) {
          throw new Error('command must be a non-empty string');
        }
        const refusal = bashRefusal(args.command);
        if (refusal) throw new Error(refusal);
        const r = await this.runShell(args.command, args.timeout_s);
        this.onBash?.({ command: args.command, exitCode: r.exitCode, output: trim(r.output) });
        return this.shellResult(r);
      }
      default:
        throw new Error(`unknown tool "${name}"`);
    }
  }

  /**
   * Runs a command with cwd jailed to the working directory and a
   * scrubbed environment: only a small whitelist survives, HOME points
   * at the jail, and no proxy variables or tokens are passed through.
   */
  runShell(command, timeoutS) {
    const timeoutMs = Math.min(Math.max(Number(timeoutS ?? 60), 1), 300) * 1000;
    const env = {
      PATH: process.env.PATH ?? '/usr/local/bin:/usr/bin:/bin',
      LANG: process.env.LANG ?? 'C.UTF-8',
      TERM: 'dumb',
      HOME: this.root,
      INFINALL_HARNESS: '1',
    };
    return new Promise((resolvePromise) => {
      const child = spawn('bash', ['-lc', command], {
        cwd: this.root,
        env,
        timeout: timeoutMs,
      });
      let out = '';
      const take = (d) => {
        out += d.toString('utf8');
        if (out.length > OUTPUT_CAP * 4) out = out.slice(-OUTPUT_CAP * 4);
      };
      child.stdout.on('data', take);
      child.stderr.on('data', take);
      child.on('error', (e) => resolvePromise({ exitCode: -1, output: String(e?.message ?? e) }));
      child.on('close', (code) => resolvePromise({ exitCode: code ?? -1, output: out }));
    });
  }
}

export function fileExists(p) {
  return existsSync(p);
}
