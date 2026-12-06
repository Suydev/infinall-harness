# infinall-harness

Agent-native CLI + supervised harness for **Infinall**
(app.infinall.ai / Fable chat) — reads conversations as typed,
structured data, sends with true streaming, serves Fable behind an
OpenAI-compatible shim, and runs Fable as a tool-using agent through
the harness runner: jailed file/bash tools, quality gates, a
supervisor that relaunches stalled rounds, and a watchdog that
auto-resumes parked rounds when the session returns. No
screen-reading, no browser.

## Install

Requirements: Node.js ≥ 20, an Infinall account.

```bash
git clone https://github.com/Suydev/infinall-harness.git
cd infinall-harness
npm install
```

Then give it a session:

1. Sign in to [app.infinall.ai](https://app.infinall.ai) in your
   browser and export the site's cookies as JSON (e.g. with the
   Cookie-Editor extension) — or use the built-in login flow:
   `node infinall.mjs login` (email code; see `login.mjs`).
2. Save the cookie JSON to `~/.infinall/cookies.json` (permissions
   0600). Cookie *values* are never printed or logged; the CLI
   persists rotated refresh tokens back to this file after every
   refresh, so a CLI-only session is self-sustaining.
3. Check it works:

```bash
./infinall auth        # who the session belongs to
./infinall list        # your conversations
node test/run-all.mjs  # offline stub suite (no network, no session needed)
```

## Uninstall

```bash
rm -rf infinall-harness   # the clone
rm -rf ~/.infinall        # the session file — this signs the CLI out
```

To revoke the session completely, also sign out of Infinall in your
browser (that rotates the refresh-token family and kills every
copy). Nothing is installed globally; there are no services, daemons
or background jobs to remove — the supervisor/watchdog only run when
you start them.

## Docs

- This README — the learned API, send/stream protocol, the harness,
  the supervisor and the watchdog.
- [API-NOTES.md](API-NOTES.md) — the full protocol notes: endpoints,
  payload shapes, streaming/SSE behaviour, attachment upload,
  harness jail and gate design, and the session-rotation rules,
  all verified against the live service.
- `node test/run-all.mjs` — the executable spec: the stub suite
  covers the client, harness, supervisor and watchdog offline.

## How this was built

**API Anything** supplied the session bootstrap (cookie import) and
the endpoint-discovery method; this package is the
**CLI-Anything-style harness** that wraps the learned operations.

## Setup state

- Session: API Anything imported the cookies from
  `~/.infinall/cookies.json` (names only ever printed:
  `refresh_token`, `aws-waf-token`, `g_state`, PostHog). This CLI reads
  the same file at runtime; values stay in memory and are never printed.
- Transport: plain HTTPS via undici through the VM egress proxy
  (`HTTPS_PROXY`). API Anything's browser capture tier cannot run here —
  Chromium cannot CONNECT through the egress proxy (verified against
  example.com; curl/undici pass fine) — so the learned ops are direct
  tier-1 calls, the same transport API Anything tier 1 uses.

## Learned API (base `https://api.infinall.ai/api/v1`, `--host app` also works)

| Op | Call |
| --- | --- |
| Refresh | `POST /auth/refresh` with the `refresh_token` cookie → `{data:{accessToken}}`; **rotates** the cookie — the CLI persists the rotated value from the response's Set-Cookie headers back into the cookies file (0600), so a CLI-only session is self-sustaining. (The 2026-12-05 export went stale on 2026-12-06 because the web app refreshed and rotated it first.) Reads retry network errors / 5xx with backoff; 401 is never retried |
| List | `GET /chat/api/conversations` (Bearer) → `{conversations:[{id,title,updatedAt,...}]}` |
| Read | `GET /chat/api/conversations/{id}` (Bearer) → `{id,title,updatedAt,messages,docs,projectId,brandBrainId}` |

Message payloads carry: `role`, `content` (complete, code blocks
intact), `thinking` (full reasoning string), `thinkingParts`
(`{at,text,after}`), `thinkingEffort`, `activity` (`{items,startedAt}`),
`todo` (`[{text,status}]`), `error` (boolean), `routedModel`,
`context`, `versions`. There are **no** per-message timestamps/status
fields — generation state comes from the conversation `updatedAt`, the
newest `todo` list, and poll stability.

## Send / stream (built 2026-12-06, send verified live)

The web app sends via `POST /api/chat` (multipart FormData: message,
conversation_id, model, history, thinking/effort, …) → `{run_id}`, then
streams the reply over SSE: `GET /api/runs/{runId}/events?after={seq}`
(JSON-string events are text deltas; typed JSON objects are control
events; `run_end` terminates; the `after` cursor makes the stream
resumable). Full evidence is in **API-NOTES.md**. Built on top of it:

- `infinall send` — true streaming (deltas to stdout as they arrive,
  control events as JSONL on stderr, `--json` for one accumulated
  object, `--log <file>` for a JSONL live log), with the resumable
  events loop and the GET /api/runs recovery on a failed POST.
  **Verified live 2026-12-06**: fresh cookie export → new conversation →
  streamed Fable reply ("ok"), `run_end` status done. Live correction:
  the send POST answers **201**, not 200 (client accepts both).
- `infinall runs` / `infinall stop <run-id>` — the live-run registry
  and generation stop.
- **Attachments** (2026-12-06): files ride the send POST itself —
  there is no upload endpoint. Each file goes as a multipart `files`
  part plus one `attachments_meta` JSON field (`{id, kind, name}`,
  client-generated UUID ids), exactly as the web app builds it.
  `infinall send … --attach <file>` (repeatable) and
  `harness.mjs --attach <file>` (repeatable; rides the first turn's
  task message only). Every type the app accepts works — images
  (png/jpg/webp/gif), pdf, docx, video (mp4/mov/m4v/webm/mkv/avi) and
  text/code (txt/md/csv/json/html/xml/yaml/log/py/js/ts/tsx/sql/…);
  xls/xlsx are refused, caps are 20 MB (200 MB for video) — the app's
  own classifier, enforced client-side before any network call
  (error kind `attach_refused`). **Verified live 2026-12-06**: an
  app screenshot sent to a throwaway conversation; Fable's reply
  described the image's real contents; credits unchanged (1,000).
- **Artifacts** (2026-12-06): `infinall artifacts` lists the
  account's artifacts and `infinall artifacts-get <id> [--out file]`
  downloads one. There is no content endpoint — artifacts are
  ` ```artifact ` blocks inside message content, returned by
  `GET /api/artifacts` as artifact-bearing messages; the CLI parses
  them out (title/type header comments, `a_<slug>` ids, versions).
  The account currently has **no** artifacts (live list is empty), so
  the download path is stub-verified only.
- `infinall serve [--port 8787]` — OpenAI-compatible shim on localhost:
  `GET /v1/models`, `POST /v1/chat/completions` (stream → OpenAI SSE
  ending in `[DONE]`; non-stream → one completion JSON). Pin a
  conversation with the `x-infinall-conversation` header or `user`.
- `node harness.mjs` — the agent harness (API-NOTES.md section (d)):
  Fable emits ```tool blocks; the runner executes them in one jailed
  working directory (list_dir, read_file, write_file, edit_file,
  run_tests, bash — cwd-jailed, env-scrubbed, secret paths and
  git push/commit refused, everything logged to a per-run JSONL) and
  returns ```tool_result blocks; on ```done the runner's own gate must
  pass or the failure bounces back and the loop continues. The runner
  never pushes. Hardened 2026-12-06: `--conversation` is optional
  (absent = a fresh conversation per task, the default; present =
  continue it); `--effort` is clamped to medium|high|max with default
  high (an explicit low is refused — Fable never runs below Medium);
  `--resume` adopts a crashed session's in-flight run instead of
  re-sending the task; a stream cursor (`<log>.cursor.json`) is
  persisted so a killed runner can re-attach; harness-marked orphaned
  runs are stopped at startup, unmarked ones only reported; `credits`
  stream events are watched — any spend > 0 is logged as
  `credits_spend` and flagged in the result (`creditsWarning`).
- `spawn_subagent` tool (API-NOTES.md section (e), `subagent.mjs`):
  the lead model can delegate a self-contained task to a fresh
  session of the same model. The sub runs supervised in its own
  partition (`<workdir>/_subs/<name>/`, pre-filled with a copy of
  the lead's tree) and the blocking call returns its report + the
  list of files it changed; the lead merges what it wants itself.
  Army limits in code: depth 1 (subs are launched `--no-subagents`
  and their spawn calls are refused), at most 3 subs alive per lead
  (further spawns queue), the Medium effort floor, the credits
  tripwire per sub, and **no wall-clock cap** — a progressing sub
  runs until done; only the supervisor's inactivity-based stall
  detection guards it. Subs share the lead's session chain (no
  independent cookie copies): every process on the shared file
  serialises refreshes through the client's cross-process refresh
  lock and reloads the jar inside it, so concurrent holders cannot
  rotate past each other and kill the token family.
- The agents board (API-NOTES.md section (f), `agents.mjs`):
  every non-sub harness registers into `agents.json` beside the CLI
  (`--workstream` / `--job` name its job; `--agents-file` /
  `INFINALL_AGENTS_FILE` relocate the board; `--no-board` opts
  out) — entry per workstream with job, jail, status
  (running/parked/done; a silent 'running' entry older than 15 min
  reads back as parked) and last activity. Two more tools ride on
  it: `list_agents` (see who exists and what each is doing) and
  `message_agent` (leave a coordination note in a registered
  workstream's inbox; it is injected, wrapped in an
  inform-never-authorise framing, at the head of the target's next
  turn — store-and-forward, since launches are serialised. Caps:
  2,000 chars per note, 50 pending per inbox, both refused by name;
  no self-messaging; unregistered conversations unreachable).
- `node supervise.mjs` — **autoresume supervisor** for the harness
  (2026-12-06): runs `harness.mjs` as a child and relaunches it when
  it dies silently (session `auth_dead` ~15 min in, or a process that
  vanishes mid-turn with no `harness_end`) or goes quiet past the
  stall window (default 6 min). Relaunches use the same workdir +
  conversation, a short continue-task and `--resume` (the new process
  adopts the crashed run when it is still live), each in its own log
  file (`<log>`, `<log>-2.jsonl`, …). It stops instead of
  relaunching on: any `harness_end`, a `credits_spend` in any launch
  log (a live child is killed the moment a spend is seen),
  `rate_limited`, a pre-network config refusal
  (`effort_refused`/`attach_refused`), 3 consecutive sub-minute
  auth deaths (session truly dead — fresh cookie export needed), or
  the launch cap (default 12). A state file
  (`<log>.supervise.json`) records pids + launch count: a second
  supervisor for the same log is refused while pids are live, and a
  restarted supervisor takes over without losing the count. All
  non-`--sv-*` args forward to the harness verbatim; progress events
  go to stderr as JSONL, the final report is one JSON on stdout.
  **Parallel rounds**: `--sv-seed-cookies <master>
  --sv-cookies-out <copy>` makes the supervisor seed the round's own
  cookie copy from the master session file on first start (0600,
  never overwriting a copy it does not own) and point every launch
  at the copy; a restart reuses the recorded copy — a live chain is
  never re-seeded over. The copy path is recorded in the state file
  and the final report (`cookiesCopy`). Parallel runs on separate
  copies are live-verified safe (2026-12-06), so the operating rule
  is: one fresh copy per round, seeded from the master, stored under
  the home directory — an out path under `/tmp` is refused (some
  environments wipe /tmp), and the seed source must differ from the out path. Without
  the seed flags (or with an explicit `--cookies`), the round runs
  on the file it was given; an explicit `--cookies` that names the
  out path is accepted as the round copy without being overwritten.
  **Session protocol** (2026-12-06, after the day the whole session
  died — diagnosis in API-NOTES.md): refresh rotates the
  refresh_token and the family keeps one live token, so a copy that
  stops refreshing goes stale while other holders rotate past it.
  The supervisor now (1) pre-flights the session with
  `infinall auth` before the first launch and converges the master
  and the round copy onto whichever jar is live, (2) writes the
  copy's rotations back into the master after every child exit
  (fresher jar wins, by JWT `iat` else mtime; 0600, atomic — a
  fresher master is never clobbered by a stale copy), and
  (3) rescues a child that dies `auth_dead` from the other file
  when one still authenticates — or stops immediately with reason
  `session_dead` when every reachable file is dead, instead of
  burning launches on a dead session. The state file and the final
  report carry `sessionState` and the `cookieSyncs` record.
- `stub.mjs` + `test/run-all.mjs` — a local stub of the whole protocol
  and the offline suite (**247/247 passing**): send/resume/stop, cookie
  rotation, harness happy path + refusals + red-gate bounce, shim
  stream + non-stream, plus the hardening behaviours (effort floor,
  credits watch, cursor resume, orphan handling, error taxonomy,
  tool trim/diff polish, fresh conversations, summary echo, stall
  gaps), the uploads/artifacts pass (attachments on the send with
  the app's type/size rules, harness --attach, artifacts list +
  download), the supervisor pass (relaunch-to-done, no relaunch
  on harness_end, credits stop, launch cap, double-supervisor
  refusal), the parallel-rounds pass (cookie seeding: the copy
  is created 0600 and used by the harness, restart reuse, /tmp refusal,
  explicit-`--cookies` compatibility), the session-protocol pass
  (the stub's strict refresh-token family: write-back to the
  master, startup heal of a dead copy, `session_dead` fast stop,
  fresher-jar sync, mid-round rescue), the subagent pass (spawn
  report flow, partition isolation, depth cap, concurrency queue,
  FAILED-report absorption, sub credits tripwire, no wall-clock
  cap, the cross-process refresh lock) and the messaging pass
  (register/list, inbox delivery with the cannot-authorise
  framing, both caps, registry-only targeting, stale-entry
  derivation), the in-run retry pass (a `transient` turn failure
  heals inside the harness — re-attach or re-send, never a
  duplicate message; `rate_limited` and `run_gone` never retried
  in-process) and the watchdog pass (dead session → no launches;
  live session → exactly one relaunch per pass in queue order;
  finished/credits/rate-limited rounds never relaunched; a dead
  supervisor revived). Run it with `node test/run-all.mjs`.
- `watchdog.mjs` + `rounds.json` — auto-resume for parked rounds
  (built 2026-12-06). `rounds.json` is the manifest: one entry per
  registered workstream (name, queue order, conversation, jail,
  log/state paths, the exact supervisor launch command).
  **Coordinators add their round's entry at launch time** — a
  round with no entry is invisible to the watchdog. A cron job
  runs one pass every ~10 minutes: `infinall auth` first (dead
  session → exit quietly, zero launches burned); otherwise at
  most ONE parked round is relaunched, lowest queue first
  (simultaneous relaunches fork the refresh-token family).
  Decisions land in `watchdog.log`; the pass summary goes to
  stdout. Full protocol: API-NOTES.md section (g).
  **Recovery sweep + login automation (2026-12-06 evening,
  section (k)):** `node watchdog.mjs --recover` relaunches EVERY
  resumable round in one pass, sequentially with a spacing gap —
  the mass-restart case (a VM reboot kills every supervisor at
  once). Real passes also automate the login's stage 1: on a
  dead session with rounds waiting, the watchdog requests the
  OTP itself (never twice inside the challenge's freshness
  window; `INFINALL_WATCHDOG_AUTOLOGIN=off` disables) and tries
  to read the code from the connected Gmail. Honest limit: the
  Infinall mailbox is not one of the connector's connected
  accounts today, so the fetch reports `mailbox_not_connected`
  and the pass degrades to needsUser naming the one remaining
  human step — the fetch activates by itself if that mailbox is
  ever connected.
- **Lean tool results + live records (2026-12-06 evening,
  section (k)):** tool results are token-lean — `read_file`
  pages (first 100 lines of a big file + total + a `more`
  pointer; exact `from`/`lines` ranges on request), `list_dir`
  pages compact string entries, echo fields are dropped, failed
  shell output carries a smaller cap than successful output,
  oversized output spills in full to `.tool-output/` inside the
  jail (`fullOutput` path), and one named hard cap
  (`RESULT_CAP`, 24k chars, in `tools.mjs`) bounds every result.
  Battery-measured: −34% tool-response characters. And every
  harness session keeps a live PLAIN-TEXT transcript at
  `live/<round-name>.txt` (appended as events happen — what the
  agent said, each tool call, each edit, test/gate outcomes;
  no JSON), with `live/BOARD.txt` showing one line per round —
  state + the files it edited in the last 15 minutes
  (`node live.mjs` re-renders it; `--no-live` opts a run out).
- `login.mjs` — email-OTP auto-login (built 2026-12-06, the
  user's own idea: the code lands in his Gmail, so the system
  logs itself back in). Two stages (`infinall login`): identify
  requests the code and stores the pending challenge; verify
  (code via stdin/env only — never argv, never printed) installs
  the session as the cookies file and proves it with a refresh.
  API host is the primary door, app host the network-failure
  fallback (the app host's auth endpoints 504'd while the API
  host answered). The watchdog spends ONE login attempt when a
  dead session has rounds waiting and the operator layer has
  supplied a code; every other shape degrades to needsUser.
  Full protocol + honest live status: API-NOTES.md section (j).
- Not built yet: the MCP server (API-NOTES.md design (c)).

## Commands

```sh
infinall auth                                   # test the session (prints token length only)
infinall login --email <addr>                   # email-OTP stage 1: request the code (identify)
infinall login --code-stdin                     # email-OTP stage 2: verify the piped code, install the session
infinall login --code-env <VAR>                 # stage 2, code read from $VAR (never printed; no --code flag on purpose)
infinall list [--limit n]                       # conversations: id, title, updatedAt
infinall read <id> [--out file] [--full]        # summary, optionally save/print everything
infinall messages <id> [--out file]             # every message text, in order
infinall thinking <id> [--index n] [--summary] [--out file]
infinall state <id> [--poll seconds]            # updatedAt + todo + WRITING/STABLE verdict
infinall send <id> --text "…" [--model claude-fable-5-2] [--effort medium] [--attach <file>]… [--json] [--log file]
infinall runs                                   # live-run registry
infinall stop <run-id>                          # stop a generation
infinall artifacts                              # list artifacts (id, title, type, version)
infinall artifacts-get <id> [--out file]        # download an artifact's body to a file
infinall serve [--port 8787]                    # OpenAI-compatible shim (localhost only)
node harness.mjs --workdir <dir> --task "…" [--conversation <id>] [--effort high] [--resume] [--gate "cmd"] [--log file] [--attach <file>]… [--workstream <name>] [--job "one-line job"] [--agents-file <file>] [--no-board] [--no-subagents] [--turn-retry-delays-ms "10000,25000,60000"|off]  # a turn dying `transient` is retried in-process (re-attach if a run started, else re-send); rate_limited/auth/run_gone never retried in-process
node supervise.mjs --workdir <dir> --task "…" [harness flags…] [--sv-max-launches 12] [--sv-stall-ms 360000] [--sv-backoff-ms 25000] [--sv-seed-cookies <master> --sv-cookies-out <copy>]  # autoresume wrapper: same invocation as harness.mjs, relaunches it when it dies stuck; seed flags give the round its own cookie copy
node watchdog.mjs [--manifest rounds.json] [--cookies <master>] [--dry-run] [--recover [--gap-ms n]]  # one auto-resume pass: if the session is back, revive ONE parked round (queue order) from rounds.json; --recover sweeps EVERY resumable round in the pass (sequential, spaced); real passes auto-run login stage 1 on a dead session
node stub.mjs [--port 8899]                     # local protocol stub for offline tests
# global: --host api|app (default api), --cookies <file>,
#         --base-url <url> (or INFINALL_BASE_URL) — point at the stub/local API
```

Run it as `./infinall …` (or `node infinall.mjs …`) from the repo root.

## Verified 2026-12-05

Against a real, long-running conversation: 36 messages, ~187K chars
of message text, 74 code fences all closed, final message complete;
15 messages carry thinking (largest 117,385 chars); `state` reported
STABLE across a 5-second poll.
