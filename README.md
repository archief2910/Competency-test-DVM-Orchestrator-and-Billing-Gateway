# nostream-dvm-ipc-poc

Small TypeScript + Python PoC for the Summer of Bitcoin 2026 **Nostream — Project 4 (Autonomous DVM Orchestrator & Billing Gateway)** competency check: a Node host spawns a Python child, they exchange length-prefixed JSON over stdio, and the host verifies correct behaviour across normal, crash, timeout, oversize, concurrent, and invalid-reply scenarios.

**Aryan Gautam** — [github.com/archief2910](https://github.com/archief2910)

The competency brief asks for a Node app that spawns a Python child, sends JSON over stdin, reads JSON back over stdout, parses it asynchronously, and handles simulated crashes + timeouts. This PoC ships exactly that, with the same framing (`u32 BE length || UTF-8 JSON`), the same SIGTERM → SIGKILL escalation pattern, and the same output-cap discipline the production `StdioWorkerRunner` commits to in Section 8.3 of the project proposal. The goal is that the reviewer can open `poc-dvm-ipc.ts`, read it as a scaled-down version of the runner described in the proposal, and see the same primitives in both.

---

## What it does

- **Selftest** (`npm run selftest`): no child process — 13 assertions that exercise the framing encoder, the streaming `FrameParser` (partial-header, partial-body, multi-frame, oversize, malformed JSON), the `Deferred` primitive, typed-error names, and a non-ASCII round-trip.
- **Normal** (`npm run normal`): spawn one `worker.py`, exercise every happy-path op (`upper`, `reverse`, `word_count`, `hash`, `echo`, `slow`), then an unknown op (surfaced as `WorkerProtocolError`) followed by a sanity request that confirms the worker keeps serving after an op-level error.
- **Crash** (`npm run crash`): request `op=crash, code=99`; the child exits 99 without replying. Host must surface `WorkerCrashError` with the right exit code and the `waitExit()` promise must resolve with `{code: 99, signal: null}`. A post-crash `invoke()` call must fail fast (not deadlock on the request timeout).
- **Timeout** (`npm run timeout`): request `op=hang, ms=60000` with a 1 s per-request timeout. Host must throw `WorkerTimeoutError` within `timeout + killGrace` and take the child down (`signal=SIGTERM` on POSIX; non-zero exit code on Windows from `TerminateProcess`).
- **Oversize** (`npm run oversize`): host stdout cap set to 64 KiB; worker asked for 256 KiB. Host must trip `OutputCapError` and terminate the child before host memory is exhausted.
- **Concurrent** (`npm run concurrent`): 4 workers, 12 round-robin requests. Every result must map to the correct worker and the expected upper-case value. This is the happy-path shape the production orchestrator's bounded worker pool rests on.
- **Invalid reply** (`npm run invalid-reply`): worker emits a frame whose body is not valid JSON; host must surface a typed `FrameError` (or, if the parser blows past the worker's exit, a `WorkerCrashError` / `WorkerTimeoutError`) — in every case a *typed* error, never a hang.

Both sides of the protocol use exactly `u32 BE length || UTF-8 JSON bytes`, the same framing the Project 1 multicast competency test uses over UDP. Fixing one framing across all three transports is a deliberate maintenance choice documented in the proposal.

---

## Requirements

- Node **20+** (I use 22 on Windows; Linux/macOS work the same)
- Python **3.9+** — the worker is a single file (`worker.py`) with zero pip dependencies (it only touches `hashlib`, `json`, `os`, `struct`, `sys`, `time`, `typing`)
- On Windows the default Python launcher is `python`; on Linux/macOS it's `python3`. The PoC auto-picks based on `process.platform`; override with `--worker-command=...` if your layout differs.

**Runtime:** Node stdlib only (`child_process`, `crypto`, `util.parseArgs`, `assert`, `fs`, `path`, `url`, `timers/promises`, `events`). `tsx` and `typescript` are dev-only so you don't have to build before running.

---

## Run it

```bash
npm install

npm run selftest         # 13 pure-function assertions — no child process spawned
npm run normal           # happy-path ops end-to-end
npm run crash            # bonus: simulated crash in the Python child
npm run timeout          # bonus: simulated hang + SIGTERM escalation
npm run oversize         # runaway worker trips the output cap
npm run concurrent       # 4 workers, 12 requests round-robin
npm run invalid-reply    # malformed frame surfaces as FrameError

npm test                 # typecheck + selftest + normal + crash + timeout + concurrent
```

`npm run help` (or `npx tsx poc-dvm-ipc.ts --help`) lists every flag — `--timeout-ms`, `--kill-grace-ms`, `--max-output-bytes`, `--workers`, `--requests`, `--json` for structured logs, etc.

Exit codes: `0` ok, `1` runtime failure (assertion or I/O), `2` usage error.

---

## What's in `results/`

I checked in the captured output from each scenario so a reviewer can inspect them without running anything:

| File | Notes |
|------|--------|
| `selftest-run.txt` | `npm run selftest` — 13 passing pure-function cases |
| `normal-run.txt` | `npm run normal` — every happy-path op + protocol error + post-error sanity |
| `crash-run.txt` | Simulated Python crash (exit 99); host surfaces `WorkerCrashError` |
| `timeout-run.txt` | Simulated Python hang; host kills the child via SIGTERM after 1 s |
| `oversize-run.txt` | Worker emits > 64 KiB; host trips `OutputCapError` |
| `concurrent-run.txt` | 4 workers, 12 requests — all results correct in ~2 ms of host time |
| `invalid-reply-run.txt` | Worker emits non-JSON bytes; host surfaces typed `FrameError` |
| `demo-session.txt` | `scripts/record-demo.ps1` captures typecheck + all 7 scenarios into one transcript |

Regenerate any of them at any time:

```powershell
# Windows
./scripts/capture-all.ps1
./scripts/record-demo.ps1
```

```bash
# Linux / macOS / WSL
bash scripts/capture-all.sh
bash scripts/record-demo.sh        # uses asciinema if available, else plain tee
```

---

## Nostream setup (first bullet of the brief)

I've been working in the Nostream tree too — [issues / PRs I touched](https://github.com/cameri/nostream/issues) include [68](https://github.com/cameri/nostream/issues/68) / [PR 534](https://github.com/cameri/nostream/pull/534), [35](https://github.com/cameri/nostream/issues/35) / [499](https://github.com/cameri/nostream/pull/499), [261](https://github.com/cameri/nostream/issues/261) / [463](https://github.com/cameri/nostream/pull/463), and [105](https://github.com/cameri/nostream/issues/105) / [515](https://github.com/cameri/nostream/pull/515). A clean clone plus unit tests takes about a minute:

```bash
git clone https://github.com/cameri/nostream.git
cd nostream
nvm use    # or match engines in package.json
npm install
# optional: migrate against Postgres if you use the DB
npx mocha 'test/**/*.spec.ts'   # on Windows, single quotes; use .mocharc or npx mocha if npm script is picky
```

The Project 1 evidence folder (`../competency-test/`) already ships a `results/nostream-tests.txt` showing 1037 passing on my box after `npm install`, so I haven't reproduced that file here — it applies verbatim.

---

## `poc-dvm-ipc.ts` in short

The Node host is laid out in eleven clearly-numbered sections:

1. **Wire constants** — must match `worker.py` exactly (frame header bytes, max frame size, protocol version).
2. **Exit codes** — one source of truth; `main()` is the only `process.exit` site.
3. **Typed errors** — `FrameError`, `WorkerCrashError`, `WorkerTimeoutError`, `WorkerProtocolError`, `OutputCapError`, `UsageError`. Makes failure modes grep-able in logs.
4. **Framing** — `frameValue(value)` encodes; `FrameParser` is a streaming decoder (stateful) because Node's `'data'` events are not aligned to frame boundaries.
5. **Deferred** — the minimal Promise controller `WorkerHandle` uses to multiplex many `invoke()` calls over one worker.
6. **Logger** — text + JSON modes; stdout for info, stderr for warn/error. JSON mode is one self-describing record per line so a reviewer can `jq '.'` it.
7. **WorkerHandle** — owns spawn lifecycle, awaits the one-shot ready frame, multiplexes requests by correlation id, enforces per-request timeouts with SIGTERM → SIGKILL escalation, caps stdout+stderr byte counts, exposes `.shutdown()` for clean exit.
8. **CLI parsing** — `parseArgs` with strict=true; every option has a sensible default and a validation step; unknown flags exit with code 2.
9. **Scenarios** — one `runX()` per `--role`, each with explicit asserts.
10. **`main`** — the only entry point to `process.exit`. Installs SIGINT/SIGTERM handlers so Ctrl-C doesn't orphan the child. Times every scenario.
11. **Exports** — types + classes are re-exported so future unit tests can import them without changing the runtime shape.

Key production-grade details worth calling out:

- **Process-group detach on POSIX** (`detached: true`) + kill via negative pid (`process.kill(-child.pid, 'SIGKILL')`) so fork-bomb grandchildren go down with the parent. On Windows `child.kill()` uses `TerminateProcess`, which is enough for this PoC.
- **Bounded output caps** — stdout *and* stderr are capped; a chatty worker can't exhaust host memory.
- **Ready-timeout watchdog** — if the worker doesn't announce itself within `readyTimeoutMs`, the host terminates it and rejects `waitReady()`.
- **Closed-on-exit flag** — `#onExit` sets `#closed=true` before resolving, so any post-exit `invoke()` call fails fast with `WorkerCrashError` instead of waiting out the request timeout against a dead stdin. This is the specific fix that took the crash scenario from 6 s back down to < 100 ms.
- **Protocol version handshake** — the ready frame carries `{ protocol: 1 }`; a mismatched version fails the handshake, not a later assertion.
- **Correlation IDs** — every request gets a `r-<uuid>`; responses map back via `id`. Orphan responses are logged, not crashed on.

`worker.py` is a single file, std-lib-only Python, with the same section layout: framing helpers, op dispatch table, main loop, and a top-level try/except so unhandled exceptions exit 2 rather than hang the host. The failure-injection ops (`crash`, `hang`, `invalid_json_reply`) are the Python half of the contract the Node scenarios assert against.

---

## Troubleshooting

| You see | Try |
|---|---|
| `worker script not found: .../worker.py` | You're running tsx from the wrong cwd. `cd competency-test-dvm && npm run <role>`. |
| `Python 3.x` not found in PATH | Pass `--worker-command=py` on Windows, or `--worker-command=python3` on Linux/macOS. |
| Timeout scenario exits with `signal: null, code: 1` | Normal on Windows — `TerminateProcess` doesn't raise POSIX signals. The test accepts either shape. |
| PowerShell 5 says "A parameter cannot be found that matches parameter name 'Encoding'" | You ran an older `capture-all.ps1`; pull the current one, it uses `Add-Content -Encoding utf8` instead of `Tee-Object -Encoding`. |

---

## License

MIT — see `LICENSE`.

---

## Contact

- **Email:** [archief117@gmail.com](mailto:archief117@gmail.com)  
- **Phone:** +91 91314 22020  
- **GitHub:** [@archief2910](https://github.com/archief2910)  
- **LinkedIn:** [aryan-gautam-51a4a3253](https://www.linkedin.com/in/aryan-gautam-51a4a3253/)  

B.Tech, Electronics & Communication — IIIT Allahabad
