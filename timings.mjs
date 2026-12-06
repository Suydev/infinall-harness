#!/usr/bin/env node
/**
 * timings.mjs — per-turn timing view for harness logs.
 *
 * Answers "is the harness slow, or is Fable slow?" from any harness
 * JSONL log, at a glance:
 *
 *   node timings.mjs <log.jsonl> [--json]
 *   infinall timings <log.jsonl>
 *
 * Two data sources, in order of trust:
 *  1. The `turn_timing` / `harness_timing_summary` events the
 *     harness now emits (harness.mjs, 2026-12-06) — measured in
 *     process, exact.
 *  2. Derivation from the raw events older logs already carry
 *     (turn_send / stream_* / turn_reply / tool_call / tool_result,
 *     all timestamped): ttft = first stream event - send, stream =
 *     reply end - first token, tool time = tool_result - tool_call
 *     pairs, turn wall = last turn activity - send. Marked
 *     `derived` per row so nobody mistakes it for the measured kind.
 *
 * Launch segments: turn numbers repeat across supervisor launches
 * (each launch is its own log file, but a file can hold several
 * harness_start boundaries when logs were concatenated, and the
 * caller's question is per round). Every `harness_start` opens a
 * new segment; turns are keyed inside their segment, never merged
 * across one.
 */

export function fmtMs(ms) {
  if (ms === null || ms === undefined || !Number.isFinite(ms)) return '—';
  const v = Math.max(0, Math.round(ms));
  if (v < 1000) return `${v}ms`;
  if (v < 60000) return `${(v / 1000).toFixed(1)}s`;
  const m = Math.floor(v / 60000);
  const s = Math.round((v % 60000) / 1000);
  return s === 60 ? `${m + 1}m00s` : `${m}m${String(s).padStart(2, '0')}s`;
}

function newTurn(turn) {
  return {
    turn,
    sendAt: null,
    firstTokenAt: null,
    replyEndAt: null,
    lastActivityAt: null,
    toolQueue: [],
    toolMs: 0,
    toolCalls: 0,
    reconnects: 0,
    retries: 0,
    event: null, // the turn_timing event, when the log carries one
  };
}

function finalizeTurn(t, segEndAt) {
  if (t.event) {
    return {
      turn: t.turn,
      source: 'event',
      ttftMs: t.event.ttftMs ?? null,
      streamMs: t.event.streamMs ?? 0,
      fableMs: t.event.fableMs ?? 0,
      toolMs: t.event.toolMs ?? 0,
      toolCalls: t.event.toolCalls ?? 0,
      reconnects: t.event.reconnects ?? 0,
      retries: t.event.retries ?? 0,
      wallMs: t.event.wallMs ?? 0,
    };
  }
  const start = t.sendAt ?? t.firstTokenAt;
  const end = t.lastActivityAt ?? t.replyEndAt ?? segEndAt ?? start;
  return {
    turn: t.turn,
    source: 'derived',
    ttftMs: t.sendAt !== null && t.firstTokenAt !== null ? t.firstTokenAt - t.sendAt : null,
    streamMs:
      t.firstTokenAt !== null && t.replyEndAt !== null ? Math.max(0, t.replyEndAt - t.firstTokenAt) : 0,
    fableMs: t.sendAt !== null && t.replyEndAt !== null ? Math.max(0, t.replyEndAt - t.sendAt) : 0,
    toolMs: t.toolMs,
    toolCalls: t.toolCalls,
    reconnects: t.reconnects,
    retries: t.retries,
    wallMs: start !== null && end !== null ? Math.max(0, end - start) : 0,
  };
}

export function analyzeLog(text) {
  const segments = [];
  let seg = null;
  const openSegment = (e, at) => {
    seg = {
      index: segments.length + 1,
      conversationId: e?.conversationId ?? seg?.conversationId ?? null,
      effort: e?.effort ?? null,
      startedAt: at,
      endedAt: null,
      endStatus: null,
      summary: null,
      turns: new Map(),
      lastAt: at,
    };
    segments.push(seg);
  };
  const turnOf = (n) => {
    if (!seg) openSegment(null, null);
    if (!seg.turns.has(n)) seg.turns.set(n, newTurn(n));
    return seg.turns.get(n);
  };

  for (const line of String(text).split('\n')) {
    const s = line.trim();
    if (!s) continue;
    let e;
    try {
      e = JSON.parse(s);
    } catch {
      continue;
    }
    const at = e.t ? Date.parse(e.t) : null;
    if (at !== null && seg) seg.lastAt = at;
    switch (e.kind) {
      case 'harness_start':
        openSegment(e, at);
        break;
      case 'turn_send':
      case 'adopted_run':
      case 'turn_reattach': {
        const t = turnOf(e.turn ?? 0);
        if (t.sendAt === null) t.sendAt = at;
        break;
      }
      case 'stream_text':
      case 'stream_control': {
        const t = turnOf(e.turn ?? 0);
        if (t.firstTokenAt === null) t.firstTokenAt = at;
        t.lastActivityAt = at;
        break;
      }
      case 'stream_reconnect': {
        turnOf(e.turn ?? 0).reconnects += 1;
        break;
      }
      case 'turn_retry': {
        turnOf(e.turn ?? 0).retries += 1;
        break;
      }
      case 'turn_reply': {
        const t = turnOf(e.turn ?? 0);
        t.replyEndAt = at;
        t.lastActivityAt = at;
        break;
      }
      case 'tool_call': {
        turnOf(e.turn ?? 0).toolQueue.push(at);
        break;
      }
      case 'tool_result': {
        const t = turnOf(e.turn ?? 0);
        const callAt = t.toolQueue.shift();
        if (callAt !== null && callAt !== undefined && at !== null) t.toolMs += Math.max(0, at - callAt);
        t.toolCalls += 1;
        t.lastActivityAt = at;
        break;
      }
      case 'turn_timing': {
        turnOf(e.turn ?? 0).event = e;
        break;
      }
      case 'harness_timing_summary': {
        if (!seg) openSegment(null, at);
        seg.summary = e;
        break;
      }
      case 'harness_end': {
        if (!seg) openSegment(null, at);
        seg.endedAt = at;
        seg.endStatus = e.status ?? null;
        break;
      }
      default:
        break;
    }
  }

  return {
    segments: segments.map((s) => {
      const turns = [...s.turns.values()]
        .sort((a, b) => a.turn - b.turn)
        .map((t) => finalizeTurn(t, s.endedAt ?? s.lastAt));
      const sum = (k) => turns.reduce((n, t) => n + (t[k] ?? 0), 0);
      const derivedWall =
        s.startedAt !== null && (s.endedAt ?? s.lastAt) !== null
          ? Math.max(0, (s.endedAt ?? s.lastAt) - s.startedAt)
          : sum('wallMs');
      const totals = s.summary
        ? {
            turns: s.summary.turns ?? turns.length,
            wallMs: s.summary.wallMs ?? derivedWall,
            ttftMs: s.summary.ttftMs ?? sum('ttftMs'),
            streamMs: s.summary.streamMs ?? sum('streamMs'),
            fableMs: s.summary.fableMs ?? sum('fableMs'),
            toolMs: s.summary.toolMs ?? sum('toolMs'),
            toolCalls: s.summary.toolCalls ?? sum('toolCalls'),
            otherMs: s.summary.otherMs ?? 0,
            reconnects: s.summary.reconnects ?? sum('reconnects'),
            retries: s.summary.retries ?? sum('retries'),
            source: 'event',
          }
        : {
            turns: turns.length,
            wallMs: derivedWall,
            ttftMs: sum('ttftMs'),
            streamMs: sum('streamMs'),
            fableMs: sum('fableMs'),
            toolMs: sum('toolMs'),
            toolCalls: sum('toolCalls'),
            otherMs: Math.max(0, derivedWall - sum('fableMs') - sum('toolMs')),
            reconnects: sum('reconnects'),
            retries: sum('retries'),
            source: 'derived',
          };
      return {
        index: s.index,
        conversationId: s.conversationId,
        effort: s.effort,
        endStatus: s.endStatus,
        wallMs: totals.wallMs,
        turns,
        totals,
      };
    }),
  };
}

export function renderTimings(analysis, sourceName = 'log') {
  const out = [];
  const pct = (part, whole) => (whole > 0 ? ` ${Math.round((part / whole) * 100)}%` : '');
  out.push(`timings — ${sourceName}: ${analysis.segments.length} launch segment(s)`);
  for (const seg of analysis.segments) {
    out.push('');
    out.push(
      `segment ${seg.index} · ${seg.conversationId ?? 'unknown conversation'} · wall ${fmtMs(seg.wallMs)}` +
        (seg.endStatus ? ` · ended ${seg.endStatus}` : ' · (no harness_end — still running or died)'),
    );
    out.push('  turn   ttft     stream   fable    tools        tool-t  wall');
    for (const t of seg.turns) {
      out.push(
        `  ${String(t.turn).padEnd(5)} ${fmtMs(t.ttftMs).padEnd(8)} ${fmtMs(t.streamMs).padEnd(8)} ${fmtMs(t.fableMs).padEnd(8)} ` +
          `${String(t.toolCalls).padEnd(5)} ${fmtMs(t.toolMs).padEnd(8)} ${fmtMs(t.wallMs).padEnd(8)} ${t.source === 'derived' ? '~' : ''}`,
      );
    }
    const T = seg.totals;
    out.push(
      `  totals (${T.source}): fable ${fmtMs(T.fableMs)}${pct(T.fableMs, T.wallMs)} · tools ${fmtMs(T.toolMs)} (${T.toolCalls} calls)${pct(T.toolMs, T.wallMs)} · ` +
        `other ${fmtMs(T.otherMs)}${pct(T.otherMs, T.wallMs)} · ttft total ${fmtMs(T.ttftMs)} · stream total ${fmtMs(T.streamMs)} · reconnects ${T.reconnects} · retries ${T.retries}`,
    );
  }
  out.push('');
  out.push('~ = derived from raw event timestamps (log predates turn_timing events)');
  return out.join('\n');
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const { readFileSync } = await import('node:fs');
  const file = process.argv[2];
  if (!file) {
    console.error('usage: timings.mjs <log.jsonl> [--json]');
    process.exit(1);
  }
  const analysis = analyzeLog(readFileSync(file, 'utf8'));
  if (process.argv.includes('--json')) {
    console.log(JSON.stringify(analysis, null, 2));
  } else {
    console.log(renderTimings(analysis, file));
  }
}
