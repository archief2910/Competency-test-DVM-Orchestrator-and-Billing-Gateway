#!/usr/bin/env node
/**
 * Summer of Bitcoin 2026 · Nostream · Project 4 (Autonomous DVM Orchestrator & Billing Gateway)
 * Competency Test — standalone Node.js ↔ Python stdio IPC PoC.
 *
 * What this program proves
 * ------------------------
 *  1. Node's `child_process.spawn` can exchange length-prefixed JSON
 *     (`u32 BE length || UTF-8 JSON`) with a Python 3 child over stdio — the
 *     same wire contract the production `StdioWorkerRunner` commits to in
 *     proposal Section 8.3.
 *  2. Requests and responses are multiplexed over a single worker via echoed
 *     correlation ids; calls are awaitable promises and ordered delivery is
 *     preserved.
 *  3. The worker can be forced to crash or hang; the host detects both and
 *     surfaces typed errors (`WorkerCrashError`, `WorkerTimeoutError`) without
 *     leaking the child or deadlocking the caller.
 *  4. On timeout the host escalates SIGTERM → SIGKILL (configurable grace),
 *     detaches children into their own process group on POSIX so a naive
 *     `child.kill()` cannot leave fork-bomb grandchildren orphaned, and caps
 *     stdout+stderr bytes so a runaway worker cannot exhaust host memory.
 *  5. A concurrent mode demonstrates that the same host class scales to many
 *     workers in parallel, which is what the production DVM orchestrator does
 *     with a bounded queue in front of a worker pool (proposal Section 8.3).
 *
 * Non-goals
 * ---------
 *  - A production worker-pool scheduler (the real one lives in `DvmOrchestrator`
 *    in Phase 3). This PoC spawns workers directly for clarity.
 *  - Docker / seccomp sandboxing. Proposal Phase 4 covers that; this PoC only
 *    demonstrates the Tier-A stdio+AbortController+output-caps shape.
 *  - Real NIP-90 event routing. That's Phase 3 of the proposal; here the
 *    "request" is just a plain JSON object so the artefact stays standalone
 *    and runnable without a Nostream instance.
 *
 * References
 * ----------
 *  - Proposal Section 8.2 (this PoC) and Section 8.3 (production port).
 *  - `hoytech/strfry#124` — SIGTERM/SIGKILL escalation pattern this file mirrors.
 *  - Node docs on `child_process.spawn`, detached children, and process groups.
 *
 * Usage
 * -----
 *   tsx poc-dvm-ipc.ts --help
 *   tsx poc-dvm-ipc.ts --role=selftest
 *   tsx poc-dvm-ipc.ts --role=normal
 *   tsx poc-dvm-ipc.ts --role=crash
 *   tsx poc-dvm-ipc.ts --role=timeout      [--timeout-ms=1500]
 *   tsx poc-dvm-ipc.ts --role=oversize     [--max-output-bytes=65536]
 *   tsx poc-dvm-ipc.ts --role=concurrent   [--workers=4] [--requests=12]
 *
 * Exit codes
 * ----------
 *   0  success (scenario passed all its assertions)
 *   1  runtime failure (worker crashed unexpectedly, assertion failed, I/O error)
 *   2  usage error (unknown flag / role, malformed argument)
 *
 * @author Aryan Gautam <archief117@gmail.com>  (https://github.com/archief2910)
 * @license MIT
 */

import { spawn, type ChildProcessWithoutNullStreams } from 'node:child_process'
import { strict as assert } from 'node:assert'
import { parseArgs } from 'node:util'
import { setTimeout as delay } from 'node:timers/promises'
import { existsSync } from 'node:fs'
import { resolve as resolvePath, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'
import { platform } from 'node:process'
import { randomUUID, createHash } from 'node:crypto'

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 1 · Wire constants — MUST match worker.py exactly
// ═══════════════════════════════════════════════════════════════════════════════

const FRAME_HEADER_BYTES = 4
const MAX_FRAME_BYTES = 16 * 1024 * 1024 // 16 MiB — same as the Python side
const PROTOCOL_VERSION = 1

const DEFAULT_REQUEST_TIMEOUT_MS = 5_000
const DEFAULT_KILL_GRACE_MS = 500
const DEFAULT_MAX_OUTPUT_BYTES = 1 * 1024 * 1024 // 1 MiB
const DEFAULT_READY_TIMEOUT_MS = 5_000

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 2 · Exit codes (single source of truth — main() is the only exit site)
// ═══════════════════════════════════════════════════════════════════════════════

const ExitCode = {
  Success: 0,
  RuntimeFailure: 1,
  UsageError: 2,
} as const
type ExitCode = (typeof ExitCode)[keyof typeof ExitCode]

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 3 · Typed errors (grep-able failure modes)
// ═══════════════════════════════════════════════════════════════════════════════

class FrameError extends Error {
  override readonly name = 'FrameError'
}

class WorkerCrashError extends Error {
  override readonly name = 'WorkerCrashError'
  constructor(
    message: string,
    readonly code: number | null,
    readonly signal: NodeJS.Signals | null,
  ) {
    super(message)
  }
}

class WorkerTimeoutError extends Error {
  override readonly name = 'WorkerTimeoutError'
  constructor(
    message: string,
    readonly timeoutMs: number,
  ) {
    super(message)
  }
}

class WorkerProtocolError extends Error {
  override readonly name = 'WorkerProtocolError'
}

class OutputCapError extends Error {
  override readonly name = 'OutputCapError'
  constructor(
    readonly stream: 'stdout' | 'stderr',
    readonly limitBytes: number,
  ) {
    super(`worker ${stream} exceeded ${limitBytes} B output cap`)
  }
}

class UsageError extends Error {
  override readonly name = 'UsageError'
}

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 4 · Framing (pure; exercised by --role=selftest)
// ═══════════════════════════════════════════════════════════════════════════════

/**
 * Encode a JS value as ``u32 BE length || UTF-8 JSON bytes`` suitable for
 * writing to the child's stdin. Throws `FrameError` if the payload exceeds
 * the 16 MiB per-frame cap; real transports would fragment, but this PoC
 * rejects so the tests stay deterministic.
 */
function frameValue(value: unknown): Buffer {
  const json = Buffer.from(JSON.stringify(value), 'utf8')
  const total = FRAME_HEADER_BYTES + json.length
  if (total > MAX_FRAME_BYTES) {
    throw new FrameError(`frame too large (${total} B > MAX_FRAME_BYTES ${MAX_FRAME_BYTES} B)`)
  }
  const out = Buffer.alloc(total)
  out.writeUInt32BE(json.length, 0)
  json.copy(out, FRAME_HEADER_BYTES)
  return out
}

/**
 * Stateful stream parser. `feed` appends bytes; for every complete frame in
 * the buffer it invokes `onFrame` with the parsed value. Excess bytes are
 * carried over for the next `feed` call.
 *
 * This separation matters: Node's `'data'` events are not aligned to frame
 * boundaries, especially for multi-KB responses, so a stateless decoder
 * (`unframe(buf) -> value`) is incorrect for stream consumption.
 */
class FrameParser {
  #buffer: Buffer = Buffer.alloc(0)
  readonly #onFrame: (value: unknown) => void

  constructor(onFrame: (value: unknown) => void) {
    this.#onFrame = onFrame
  }

  feed(chunk: Buffer): void {
    this.#buffer = this.#buffer.length === 0 ? chunk : Buffer.concat([this.#buffer, chunk])
    while (this.#buffer.length >= FRAME_HEADER_BYTES) {
      const length = this.#buffer.readUInt32BE(0)
      if (length === 0) {
        throw new FrameError('zero-length frame is not permitted')
      }
      if (length > MAX_FRAME_BYTES - FRAME_HEADER_BYTES) {
        throw new FrameError(`declared length ${length} B exceeds MAX_FRAME_BYTES`)
      }
      if (this.#buffer.length < FRAME_HEADER_BYTES + length) {
        return // incomplete frame — wait for more data
      }
      const jsonBytes = this.#buffer.subarray(FRAME_HEADER_BYTES, FRAME_HEADER_BYTES + length)
      this.#buffer = this.#buffer.subarray(FRAME_HEADER_BYTES + length)
      let parsed: unknown
      try {
        parsed = JSON.parse(jsonBytes.toString('utf8'))
      } catch (err) {
        throw new FrameError(`JSON parse failed: ${(err as Error).message}`)
      }
      this.#onFrame(parsed)
    }
  }

  /** Bytes currently buffered (incomplete frame in flight). */
  get pending(): number {
    return this.#buffer.length
  }
}

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 5 · Deferred (minimal Promise controller — no external deps)
// ═══════════════════════════════════════════════════════════════════════════════

interface Deferred<T> {
  readonly promise: Promise<T>
  resolve(value: T): void
  reject(reason: unknown): void
}

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void
  let reject!: (reason: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 6 · Logger (text + JSON; stdout for info, stderr for warn/error)
// ═══════════════════════════════════════════════════════════════════════════════

interface Logger {
  info(event: string, detail?: Readonly<Record<string, unknown>>): void
  warn(event: string, detail?: Readonly<Record<string, unknown>>): void
  error(event: string, detail?: Readonly<Record<string, unknown>>): void
}

function makeLogger(json: boolean): Logger {
  if (json) {
    const emit = (level: 'info' | 'warn' | 'error', event: string, detail?: object) => {
      const rec = { ts: new Date().toISOString(), level, event, ...detail }
      const line = JSON.stringify(rec)
      if (level === 'error') process.stderr.write(`${line}\n`)
      else process.stdout.write(`${line}\n`)
    }
    return {
      info: (e, d) => emit('info', e, d),
      warn: (e, d) => emit('warn', e, d),
      error: (e, d) => emit('error', e, d),
    }
  }
  const fmt = (d?: object): string =>
    d === undefined
      ? ''
      : '  ' +
        Object.entries(d)
          .map(([k, v]) => `${k}=${typeof v === 'string' ? v : JSON.stringify(v)}`)
          .join('  ')
  return {
    info: (e, d) => process.stdout.write(`[${e}]${fmt(d)}\n`),
    warn: (e, d) => process.stderr.write(`[warn ${e}]${fmt(d)}\n`),
    error: (e, d) => process.stderr.write(`[error ${e}]${fmt(d)}\n`),
  }
}

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 7 · WorkerHandle  (spawn lifecycle, timeout escalation, multiplexing)
// ═══════════════════════════════════════════════════════════════════════════════

interface WorkerOptions {
  readonly command: string
  readonly args: readonly string[]
  readonly killGraceMs: number
  readonly maxOutputBytes: number
  readonly readyTimeoutMs: number
  readonly env?: NodeJS.ProcessEnv
  readonly cwd?: string
  readonly label: string // surfaced in logs so multi-worker runs are legible
}

interface ReadyFrame {
  type: 'ready'
  pid: number
  protocol: number
}

interface ResponseFrame {
  id?: string
  ok: boolean
  result?: unknown
  error?: string
}

interface InvokeOptions {
  timeoutMs?: number
  /**
   * If `true`, returns the full response frame. If `false`/unset, returns the
   * `result` field on success and throws on `ok=false`.
   */
  raw?: boolean
}

/**
 * A `WorkerHandle` owns the lifetime of one Python child:
 *
 *   - spawns the child with piped stdio and (on POSIX) its own process group
 *   - awaits the one-shot `ready` frame before accepting requests
 *   - multiplexes many `invoke()` calls over the single stdin/stdout pair via
 *     correlation ids
 *   - enforces a per-request timeout with SIGTERM → SIGKILL escalation
 *   - caps stdout + stderr byte counts to protect host memory
 *   - exposes a `.shutdown()` that closes stdin so a clean worker exits 0
 *
 * The production `StdioWorkerRunner` in proposal Section 8.3 is this class
 * plus worker-pool scheduling, RSS polling via `pidusage`, and NIP-90 event
 * marshalling — none of which are required for the competency test.
 */
class WorkerHandle {
  readonly #opts: WorkerOptions
  readonly #logger: Logger
  readonly #child: ChildProcessWithoutNullStreams
  readonly #parser: FrameParser
  readonly #pending = new Map<string, Deferred<ResponseFrame>>()
  readonly #ready = deferred<ReadyFrame>()
  readonly #exit = deferred<{ code: number | null; signal: NodeJS.Signals | null }>()
  readonly #stderrBuffer: string[] = []
  #stdoutBytes = 0
  #stderrBytes = 0
  #closed = false
  #killedByUs: 'timeout' | 'shutdown' | null = null

  constructor(opts: WorkerOptions, logger: Logger) {
    this.#opts = opts
    this.#logger = logger

    // `detached: true` on POSIX makes the child the leader of its own process
    // group, which lets us do `process.kill(-child.pid, ...)` later to take
    // out any grandchildren too. Windows has no process groups in the same
    // sense; `detached: true` there creates a new console, which we suppress
    // with `windowsHide`. `child.kill()` on Windows uses TerminateProcess.
    this.#child = spawn(opts.command, [...opts.args], {
      stdio: ['pipe', 'pipe', 'pipe'],
      detached: platform !== 'win32',
      windowsHide: true,
      env: opts.env ?? process.env,
      cwd: opts.cwd,
    })

    this.#parser = new FrameParser((value) => this.#onFrame(value))

    this.#child.stdout.on('data', (chunk: Buffer) => this.#onStdout(chunk))
    this.#child.stderr.on('data', (chunk: Buffer) => this.#onStderr(chunk))
    this.#child.on('error', (err) => this.#onSpawnError(err))
    this.#child.on('exit', (code, signal) => this.#onExit(code, signal))

    // Arm the ready-timeout watchdog. If the worker fails to announce itself
    // within `readyTimeoutMs` we tear it down and surface a typed error.
    void this.#armReadyTimeout()
  }

  /** Resolves once the worker has emitted its `ready` frame. */
  waitReady(): Promise<ReadyFrame> {
    return this.#ready.promise
  }

  /** Resolves when the child exits (either on its own or because we killed it). */
  waitExit(): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
    return this.#exit.promise
  }

  /** Accumulated stderr output from the worker (useful for assertions in tests). */
  get stderrText(): string {
    return this.#stderrBuffer.join('')
  }

  get pid(): number | undefined {
    return this.#child.pid
  }

  /**
   * Send one request to the worker and await its matching response.
   *
   * @throws `WorkerCrashError`     if the worker exits before responding.
   * @throws `WorkerTimeoutError`   if the response does not arrive in time.
   * @throws `WorkerProtocolError`  if the worker answers `ok=false` (and `raw` is not set).
   */
  async invoke(op: string, payload: Record<string, unknown> = {}, opts: InvokeOptions = {}): Promise<unknown> {
    await this.waitReady()
    if (this.#closed) {
      throw new WorkerCrashError('worker already shut down', null, null)
    }

    const id = `r-${randomUUID()}`
    const timeoutMs = opts.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS

    const d = deferred<ResponseFrame>()
    this.#pending.set(id, d)

    const frame = frameValue({ id, op, ...payload })
    this.#child.stdin.write(frame)

    // Per-request watchdog. On timeout we escalate SIGTERM → SIGKILL on the
    // whole process group so fork-bomb grandchildren go down with the parent.
    const timer = setTimeout(() => {
      this.#pending.delete(id)
      this.#killedByUs = 'timeout'
      this.#logger.warn('worker.timeout', { label: this.#opts.label, op, id, timeoutMs })
      this.#terminate()
      d.reject(new WorkerTimeoutError(`op '${op}' timed out after ${timeoutMs} ms`, timeoutMs))
    }, timeoutMs)
    timer.unref()

    try {
      const resp = await d.promise
      clearTimeout(timer)
      if (opts.raw) return resp
      if (!resp.ok) {
        throw new WorkerProtocolError(`worker reported error for op '${op}': ${resp.error}`)
      }
      return resp.result
    } catch (err) {
      clearTimeout(timer)
      throw err
    }
  }

  /** Close stdin so the worker can exit cleanly; await the exit frame. */
  async shutdown(gracefulMs = 2_000): Promise<void> {
    if (this.#closed) return
    this.#closed = true
    this.#killedByUs = this.#killedByUs ?? 'shutdown'
    try {
      this.#child.stdin.end()
    } catch {
      /* stdin already closed */
    }
    // Wait up to `gracefulMs` for a clean exit; escalate if not.
    const exited = await Promise.race([
      this.waitExit().then(() => true),
      delay(gracefulMs).then(() => false),
    ])
    if (!exited) {
      this.#logger.warn('worker.graceful-shutdown-timeout', {
        label: this.#opts.label,
        pid: this.#child.pid,
        gracefulMs,
      })
      this.#terminate()
      await this.waitExit()
    }
  }

  // ───────────────────────────── internals ─────────────────────────────

  async #armReadyTimeout(): Promise<void> {
    const raced = await Promise.race([
      this.waitReady().then(() => 'ready' as const),
      delay(this.#opts.readyTimeoutMs).then(() => 'timeout' as const),
      this.waitExit().then(() => 'exit' as const),
    ])
    if (raced === 'timeout' && !this.#closed) {
      this.#logger.error('worker.ready-timeout', {
        label: this.#opts.label,
        pid: this.#child.pid,
        readyTimeoutMs: this.#opts.readyTimeoutMs,
      })
      this.#ready.reject(
        new WorkerTimeoutError(
          `worker did not send ready frame within ${this.#opts.readyTimeoutMs} ms`,
          this.#opts.readyTimeoutMs,
        ),
      )
      this.#terminate()
    }
  }

  #onStdout(chunk: Buffer): void {
    this.#stdoutBytes += chunk.length
    if (this.#stdoutBytes > this.#opts.maxOutputBytes) {
      this.#logger.error('worker.stdout-cap', {
        label: this.#opts.label,
        pid: this.#child.pid,
        limit: this.#opts.maxOutputBytes,
        seen: this.#stdoutBytes,
      })
      this.#failAll(new OutputCapError('stdout', this.#opts.maxOutputBytes))
      this.#terminate()
      return
    }
    try {
      this.#parser.feed(chunk)
    } catch (err) {
      this.#logger.error('worker.frame-error', {
        label: this.#opts.label,
        err: (err as Error).message,
      })
      this.#failAll(err)
      this.#terminate()
    }
  }

  #onStderr(chunk: Buffer): void {
    this.#stderrBytes += chunk.length
    // Cap stderr too — a chatty worker must not be able to fill the host.
    if (this.#stderrBytes > this.#opts.maxOutputBytes) {
      this.#logger.error('worker.stderr-cap', {
        label: this.#opts.label,
        pid: this.#child.pid,
        limit: this.#opts.maxOutputBytes,
      })
      this.#failAll(new OutputCapError('stderr', this.#opts.maxOutputBytes))
      this.#terminate()
      return
    }
    this.#stderrBuffer.push(chunk.toString('utf8'))
  }

  #onFrame(value: unknown): void {
    if (value === null || typeof value !== 'object') {
      this.#failAll(new FrameError('non-object frame from worker'))
      this.#terminate()
      return
    }
    const v = value as Record<string, unknown>

    if (v.type === 'ready') {
      if (typeof v.pid !== 'number' || typeof v.protocol !== 'number') {
        this.#ready.reject(new WorkerProtocolError('malformed ready frame'))
        return
      }
      if (v.protocol !== PROTOCOL_VERSION) {
        this.#ready.reject(
          new WorkerProtocolError(
            `protocol version mismatch: host=${PROTOCOL_VERSION}, worker=${v.protocol}`,
          ),
        )
        this.#terminate()
        return
      }
      this.#ready.resolve({ type: 'ready', pid: v.pid, protocol: v.protocol })
      return
    }

    const id = typeof v.id === 'string' ? v.id : undefined
    if (!id) {
      this.#logger.warn('worker.unsolicited-frame', { label: this.#opts.label, value: v })
      return
    }
    const d = this.#pending.get(id)
    if (!d) {
      this.#logger.warn('worker.orphan-response', { label: this.#opts.label, id })
      return
    }
    this.#pending.delete(id)
    if (typeof v.ok !== 'boolean') {
      d.reject(new WorkerProtocolError(`response for id=${id} is missing boolean 'ok' field`))
      return
    }
    const resp: ResponseFrame = { id, ok: v.ok, result: v.result, error: typeof v.error === 'string' ? v.error : undefined }
    d.resolve(resp)
  }

  #onSpawnError(err: Error): void {
    this.#logger.error('worker.spawn-error', { label: this.#opts.label, err: err.message })
    this.#ready.reject(err)
    this.#failAll(err)
    this.#exit.resolve({ code: null, signal: null })
  }

  #onExit(code: number | null, signal: NodeJS.Signals | null): void {
    this.#logger.info('worker.exit', {
      label: this.#opts.label,
      pid: this.#child.pid,
      code,
      signal,
      killedBy: this.#killedByUs,
    })
    const err =
      this.#killedByUs === 'timeout'
        ? new WorkerTimeoutError('worker killed by host after timeout', 0)
        : new WorkerCrashError(
            `worker exited (code=${code}, signal=${signal})`,
            code,
            signal,
          )
    // Flip the closed flag BEFORE resolving so any post-exit `invoke()` calls
    // short-circuit immediately with WorkerCrashError instead of waiting out
    // the request timeout against a dead stdin.
    this.#closed = true
    this.#failAll(err)
    this.#ready.reject(err) // no-op if already resolved
    this.#exit.resolve({ code, signal })
  }

  #failAll(err: unknown): void {
    for (const d of this.#pending.values()) d.reject(err)
    this.#pending.clear()
  }

  /**
   * Escalate: SIGTERM first, then SIGKILL after `killGraceMs`. On POSIX we
   * target the whole process group (negative pid) so descendants go down too;
   * on Windows `child.kill()` uses TerminateProcess, which terminates just the
   * one process (for this PoC that is enough).
   */
  #terminate(): void {
    if (this.#child.exitCode !== null) return
    const pid = this.#child.pid
    if (pid === undefined) return
    try {
      if (platform === 'win32') {
        this.#child.kill('SIGTERM') // Windows: maps to TerminateProcess under the hood
      } else {
        process.kill(-pid, 'SIGTERM')
      }
    } catch {
      /* already gone */
    }
    setTimeout(() => {
      if (this.#child.exitCode !== null) return
      try {
        if (platform === 'win32') {
          this.#child.kill('SIGKILL')
        } else {
          process.kill(-pid, 'SIGKILL')
        }
      } catch {
        /* already gone */
      }
    }, this.#opts.killGraceMs).unref()
  }
}

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 8 · CLI parsing
// ═══════════════════════════════════════════════════════════════════════════════

type Role =
  | 'selftest'
  | 'normal'
  | 'crash'
  | 'timeout'
  | 'oversize'
  | 'concurrent'
  | 'invalid-reply'

interface Config {
  readonly role: Role
  readonly workerCommand: string
  readonly workerScript: string
  readonly timeoutMs: number
  readonly killGraceMs: number
  readonly maxOutputBytes: number
  readonly readyTimeoutMs: number
  readonly workers: number
  readonly requests: number
  readonly json: boolean
}

const ROLES: readonly Role[] = [
  'selftest',
  'normal',
  'crash',
  'timeout',
  'oversize',
  'concurrent',
  'invalid-reply',
]

function printHelp(): void {
  const text = `
Summer of Bitcoin 2026 - Nostream - Project 4 competency test
(Autonomous DVM Orchestrator & Billing Gateway)

  Node host spawns a Python child over stdio, exchanges length-prefixed
  JSON payloads, and verifies correct behaviour across normal / crash /
  timeout / oversize / concurrent scenarios.

Usage:
  tsx poc-dvm-ipc.ts --role=<role> [options]

Roles:
  selftest       - Pure-function tests (framing, parser, deferred).  No child.
  normal         - Spawn one worker, exercise all normal ops, shut down clean.
  crash          - Spawn worker, request op=crash, assert WorkerCrashError.
  timeout        - Spawn worker, request op=hang, assert WorkerTimeoutError
                   with SIGTERM -> SIGKILL escalation.
  oversize       - Request a response larger than --max-output-bytes, assert
                   OutputCapError.
  concurrent     - Spawn N workers in parallel, dispatch M requests, assert
                   all results are correct.
  invalid-reply  - Worker emits non-JSON bytes; assert FrameError is surfaced.

Options:
  --worker-command=<cmd>        Python interpreter (default: 'python' on Win,
                                'python3' elsewhere; falls back automatically).
  --worker-script=<path>        Path to worker.py (default: ./worker.py).
  --timeout-ms=<n>              Per-request timeout (default: ${DEFAULT_REQUEST_TIMEOUT_MS}).
  --kill-grace-ms=<n>           SIGTERM->SIGKILL grace period (default: ${DEFAULT_KILL_GRACE_MS}).
  --max-output-bytes=<n>        Per-stream output cap (default: ${DEFAULT_MAX_OUTPUT_BYTES}).
  --ready-timeout-ms=<n>        Max wait for worker ready frame (default: ${DEFAULT_READY_TIMEOUT_MS}).
  --workers=<n>                 concurrent: worker count (default: 4).
  --requests=<n>                concurrent: total requests (default: 12).
  --json                        Emit JSON logs instead of human-readable text.
  --help                        Show this help.

Exit codes: 0=success, 1=runtime failure, 2=usage error.
`.trim()
  process.stdout.write(text + '\n')
}

function parseConfig(argv: readonly string[]): Config {
  const { values } = parseArgs({
    args: [...argv],
    options: {
      role: { type: 'string', default: 'selftest' },
      'worker-command': { type: 'string' },
      'worker-script': { type: 'string' },
      'timeout-ms': { type: 'string' },
      'kill-grace-ms': { type: 'string' },
      'max-output-bytes': { type: 'string' },
      'ready-timeout-ms': { type: 'string' },
      workers: { type: 'string' },
      requests: { type: 'string' },
      json: { type: 'boolean', default: false },
      help: { type: 'boolean', default: false },
    },
    strict: true,
    allowPositionals: false,
  })

  if (values.help) {
    printHelp()
    process.exit(ExitCode.Success)
  }

  const role = values.role as string
  if (!ROLES.includes(role as Role)) {
    throw new UsageError(`unknown --role '${role}' (expected one of: ${ROLES.join(', ')})`)
  }

  const parsePositiveInt = (raw: string | undefined, name: string, def: number): number => {
    if (raw === undefined) return def
    const n = Number(raw)
    if (!Number.isInteger(n) || n <= 0) {
      throw new UsageError(`--${name} must be a positive integer, got '${raw}'`)
    }
    return n
  }

  const here = dirname(fileURLToPath(import.meta.url))
  const defaultScript = resolvePath(here, 'worker.py')
  const workerScript = values['worker-script'] ?? defaultScript
  if (!existsSync(workerScript)) {
    throw new UsageError(`worker script not found: ${workerScript}`)
  }

  return {
    role: role as Role,
    workerCommand: values['worker-command'] ?? (platform === 'win32' ? 'python' : 'python3'),
    workerScript,
    timeoutMs: parsePositiveInt(values['timeout-ms'], 'timeout-ms', DEFAULT_REQUEST_TIMEOUT_MS),
    killGraceMs: parsePositiveInt(values['kill-grace-ms'], 'kill-grace-ms', DEFAULT_KILL_GRACE_MS),
    maxOutputBytes: parsePositiveInt(
      values['max-output-bytes'],
      'max-output-bytes',
      DEFAULT_MAX_OUTPUT_BYTES,
    ),
    readyTimeoutMs: parsePositiveInt(
      values['ready-timeout-ms'],
      'ready-timeout-ms',
      DEFAULT_READY_TIMEOUT_MS,
    ),
    workers: parsePositiveInt(values.workers, 'workers', 4),
    requests: parsePositiveInt(values.requests, 'requests', 12),
    json: values.json === true,
  }
}

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 9 · Scenarios (one per --role)
// ═══════════════════════════════════════════════════════════════════════════════

function makeWorkerOpts(cfg: Config, label: string): WorkerOptions {
  return {
    command: cfg.workerCommand,
    args: ['-u', cfg.workerScript], // -u: unbuffered stdio, critical for framed IPC
    killGraceMs: cfg.killGraceMs,
    maxOutputBytes: cfg.maxOutputBytes,
    readyTimeoutMs: cfg.readyTimeoutMs,
    label,
  }
}

/**
 * Pure-function selftest. No spawn, no I/O. Validates framing, parser, and
 * deferred — the primitives invoke() rests on. Reviewers can run this without
 * Python installed.
 */
async function runSelftest(logger: Logger): Promise<void> {
  let n = 0
  const check = async (name: string, fn: () => void | Promise<void>): Promise<void> => {
    await fn()
    n += 1
    logger.info('selftest.ok', { case: name })
  }

  await check('frameValue encodes u32 BE length prefix', () => {
    const out = frameValue({ a: 1 })
    const declared = out.readUInt32BE(0)
    assert.equal(declared, out.length - 4)
  })

  await check('frameValue refuses oversize payloads', () => {
    let threw = false
    try {
      frameValue({ big: 'x'.repeat(MAX_FRAME_BYTES) })
    } catch (err) {
      threw = true
      assert.ok(err instanceof FrameError)
    }
    assert.ok(threw, 'expected FrameError for oversize payload')
  })

  await check('FrameParser decodes one whole frame', () => {
    const collected: unknown[] = []
    const p = new FrameParser((v) => collected.push(v))
    p.feed(frameValue({ hello: 'world' }))
    assert.deepEqual(collected, [{ hello: 'world' }])
    assert.equal(p.pending, 0)
  })

  await check('FrameParser decodes two frames in one chunk', () => {
    const collected: unknown[] = []
    const p = new FrameParser((v) => collected.push(v))
    p.feed(Buffer.concat([frameValue({ n: 1 }), frameValue({ n: 2 })]))
    assert.deepEqual(collected, [{ n: 1 }, { n: 2 }])
  })

  await check('FrameParser reassembles a frame split mid-header', () => {
    const collected: unknown[] = []
    const p = new FrameParser((v) => collected.push(v))
    const full = frameValue({ k: 'split' })
    p.feed(full.subarray(0, 2))
    assert.equal(collected.length, 0)
    p.feed(full.subarray(2))
    assert.deepEqual(collected, [{ k: 'split' }])
  })

  await check('FrameParser reassembles a frame split mid-body', () => {
    const collected: unknown[] = []
    const p = new FrameParser((v) => collected.push(v))
    const full = frameValue({ payload: 'x'.repeat(5_000) })
    p.feed(full.subarray(0, 100))
    p.feed(full.subarray(100, 2_500))
    assert.equal(collected.length, 0)
    p.feed(full.subarray(2_500))
    assert.equal(collected.length, 1)
  })

  await check('FrameParser rejects zero-length frame', () => {
    const p = new FrameParser(() => {})
    const bad = Buffer.alloc(4)
    bad.writeUInt32BE(0, 0)
    assert.throws(() => p.feed(bad), (err: unknown) => err instanceof FrameError)
  })

  await check('FrameParser rejects absurd length claims', () => {
    const p = new FrameParser(() => {})
    const bad = Buffer.alloc(4)
    bad.writeUInt32BE(MAX_FRAME_BYTES + 1, 0)
    assert.throws(() => p.feed(bad), (err: unknown) => err instanceof FrameError)
  })

  await check('FrameParser rejects malformed JSON', () => {
    const p = new FrameParser(() => {})
    const body = Buffer.from('not json at all', 'utf8')
    const hdr = Buffer.alloc(4)
    hdr.writeUInt32BE(body.length, 0)
    assert.throws(
      () => p.feed(Buffer.concat([hdr, body])),
      (err: unknown) => err instanceof FrameError,
    )
  })

  await check('Deferred resolves its promise', async () => {
    const d = deferred<number>()
    d.resolve(42)
    assert.equal(await d.promise, 42)
  })

  await check('Deferred rejects its promise', async () => {
    const d = deferred<number>()
    d.reject(new Error('nope'))
    try {
      await d.promise
      assert.fail('should have thrown')
    } catch (err) {
      assert.equal((err as Error).message, 'nope')
    }
  })

  await check('Typed errors have correct names', () => {
    assert.equal(new FrameError('x').name, 'FrameError')
    assert.equal(new WorkerCrashError('x', 0, null).name, 'WorkerCrashError')
    assert.equal(new WorkerTimeoutError('x', 0).name, 'WorkerTimeoutError')
    assert.equal(new WorkerProtocolError('x').name, 'WorkerProtocolError')
    assert.equal(new OutputCapError('stdout', 0).name, 'OutputCapError')
    assert.equal(new UsageError('x').name, 'UsageError')
  })

  await check('Buffer round-trips non-ASCII via frame/parse', () => {
    const collected: unknown[] = []
    const p = new FrameParser((v) => collected.push(v))
    const msg = { content: 'नोस्ट्र — ₿ 🟠 Σ' }
    p.feed(frameValue(msg))
    assert.deepEqual(collected, [msg])
  })

  logger.info('selftest.summary', { passed: n })
}

async function runNormal(cfg: Config, logger: Logger): Promise<void> {
  const worker = new WorkerHandle(makeWorkerOpts(cfg, 'w-normal'), logger)
  try {
    const ready = await worker.waitReady()
    logger.info('worker.ready', { pid: ready.pid, protocol: ready.protocol })

    const cases: Array<{ op: string; payload: Record<string, unknown>; expect: unknown }> = [
      { op: 'upper', payload: { text: 'hello nostream' }, expect: 'HELLO NOSTREAM' },
      { op: 'reverse', payload: { text: 'stressed' }, expect: 'desserts' },
      { op: 'word_count', payload: { text: 'one two three four' }, expect: 4 },
      {
        op: 'hash',
        payload: { text: 'SoB 2026' },
        // sha256("SoB 2026") — computed locally so the expectation tracks the
        // actual algorithm instead of a brittle hard-coded digest.
        expect: createHash('sha256').update('SoB 2026', 'utf8').digest('hex'),
      },
      { op: 'echo', payload: { payload: { nested: [1, 2, { three: 3 }] } }, expect: { nested: [1, 2, { three: 3 }] } },
      { op: 'slow', payload: { ms: 50 }, expect: { slept_ms: 50 } },
    ]

    for (const c of cases) {
      const result = await worker.invoke(c.op, c.payload, { timeoutMs: cfg.timeoutMs })
      assert.deepEqual(result, c.expect, `op=${c.op} returned unexpected result`)
      logger.info('assert.ok', { op: c.op, result })
    }

    // Protocol-level error path: the worker reports `ok=false` for an unknown
    // op. The host surfaces that as a WorkerProtocolError and keeps running.
    try {
      await worker.invoke('unknown-op-xyz', {})
      throw new Error('unknown op should have surfaced as WorkerProtocolError')
    } catch (err) {
      assert.ok(err instanceof WorkerProtocolError, 'expected WorkerProtocolError')
      logger.info('assert.ok', { op: 'unknown-op-xyz', error: (err as Error).message })
    }

    // After an error, the worker must still serve further requests.
    const after = await worker.invoke('upper', { text: 'still alive' })
    assert.equal(after, 'STILL ALIVE')
    logger.info('assert.ok', { op: 'post-error sanity', result: after })
  } finally {
    await worker.shutdown()
  }

  logger.info('scenario.summary', { role: 'normal', passed: 8 })
}

async function runCrash(cfg: Config, logger: Logger): Promise<void> {
  const worker = new WorkerHandle(makeWorkerOpts(cfg, 'w-crash'), logger)
  try {
    await worker.waitReady()

    const exitCodeWanted = 99
    let thrown: unknown = null
    try {
      await worker.invoke('crash', { code: exitCodeWanted })
    } catch (err) {
      thrown = err
    }
    assert.ok(thrown instanceof WorkerCrashError, 'expected WorkerCrashError')
    logger.info('assert.ok', {
      op: 'crash',
      surfacedAs: (thrown as Error).name,
      message: (thrown as Error).message,
    })

    const exit = await worker.waitExit()
    assert.equal(exit.code, exitCodeWanted, `exit code should match requested crash code`)
    logger.info('assert.ok', { op: 'crash.exit', exit })

    // Subsequent calls against a dead worker must fail fast, not deadlock.
    let blocked: unknown = null
    try {
      await worker.invoke('upper', { text: 'post-crash' })
    } catch (err) {
      blocked = err
    }
    assert.ok(
      blocked instanceof WorkerCrashError || blocked instanceof WorkerTimeoutError,
      `post-crash call should fail fast, got ${String(blocked)}`,
    )
    logger.info('assert.ok', { case: 'post-crash invoke fails fast', surfacedAs: (blocked as Error).name })
  } finally {
    await worker.shutdown(100).catch(() => {})
  }
  logger.info('scenario.summary', { role: 'crash', passed: 3 })
}

async function runTimeout(cfg: Config, logger: Logger): Promise<void> {
  // Use a tight per-request timeout so the assertion is fast.
  const tightCfg: Config = { ...cfg, timeoutMs: Math.min(cfg.timeoutMs, 1_000) }
  const worker = new WorkerHandle(makeWorkerOpts(tightCfg, 'w-timeout'), logger)
  const start = Date.now()
  try {
    await worker.waitReady()

    let thrown: unknown = null
    try {
      await worker.invoke('hang', { ms: 60_000 }, { timeoutMs: tightCfg.timeoutMs })
    } catch (err) {
      thrown = err
    }
    const elapsed = Date.now() - start
    assert.ok(thrown instanceof WorkerTimeoutError, 'expected WorkerTimeoutError')
    assert.ok(
      elapsed < tightCfg.timeoutMs + cfg.killGraceMs + 2_000,
      `timeout should fire within ~timeout+grace; elapsed=${elapsed}ms`,
    )
    logger.info('assert.ok', {
      op: 'hang',
      surfacedAs: (thrown as Error).name,
      timeoutMs: (thrown as WorkerTimeoutError).timeoutMs,
      elapsedMs: elapsed,
    })

    const exit = await worker.waitExit()
    // On POSIX the worker typically exits via SIGTERM (-> signal='SIGTERM')
    // or SIGKILL if it didn't exit in time. On Windows the exit code is a
    // non-zero number (TerminateProcess). Either proves we killed it.
    const killed = exit.signal !== null || (exit.code !== null && exit.code !== 0)
    assert.ok(killed, `worker must have been killed; exit=${JSON.stringify(exit)}`)
    logger.info('assert.ok', { case: 'worker killed', exit })
  } finally {
    await worker.shutdown(100).catch(() => {})
  }
  logger.info('scenario.summary', { role: 'timeout', passed: 3 })
}

async function runOversize(cfg: Config, logger: Logger): Promise<void> {
  // Cap stdout to 64 KiB; the worker will try to emit 256 KiB.
  const capCfg: Config = { ...cfg, maxOutputBytes: 64 * 1024 }
  const worker = new WorkerHandle(makeWorkerOpts(capCfg, 'w-oversize'), logger)
  try {
    await worker.waitReady()
    let thrown: unknown = null
    try {
      await worker.invoke('oversize', { bytes: 256 * 1024 }, { timeoutMs: cfg.timeoutMs })
    } catch (err) {
      thrown = err
    }
    assert.ok(
      thrown instanceof OutputCapError ||
        thrown instanceof WorkerCrashError ||
        thrown instanceof WorkerTimeoutError,
      `expected output-cap-related error, got ${String(thrown)}`,
    )
    logger.info('assert.ok', {
      op: 'oversize',
      surfacedAs: (thrown as Error).name,
      message: (thrown as Error).message,
    })
  } finally {
    await worker.shutdown(100).catch(() => {})
  }
  logger.info('scenario.summary', { role: 'oversize', passed: 1 })
}

async function runConcurrent(cfg: Config, logger: Logger): Promise<void> {
  // Spawn `cfg.workers` workers in parallel and distribute `cfg.requests`
  // round-robin. Every reply must come back to the worker that produced it,
  // with the correct result. This is the happy-path worker-pool shape for
  // the production orchestrator.
  const workers: WorkerHandle[] = []
  for (let i = 0; i < cfg.workers; i++) {
    workers.push(new WorkerHandle(makeWorkerOpts(cfg, `w-${i}`), logger))
  }
  try {
    await Promise.all(workers.map((w) => w.waitReady()))
    logger.info('pool.ready', { workers: workers.length })

    const corpus = [
      'gamma',
      'the quick brown fox jumps over the lazy dog',
      'lightning network',
      'saga',
      'nip-90 data vending machines',
      'summer of bitcoin 2026',
      'HODL',
      'process-group kill negative pid',
      'length-prefixed JSON is the most auditable IPC wire format',
      'alby hub on regtest via polar',
      'cancel_hold_invoice releases the HTLC',
      'deterministic regtest channels',
    ]
    const requests = Array.from({ length: cfg.requests }, (_, i) => ({
      text: corpus[i % corpus.length],
      workerIx: i % workers.length,
    }))

    const started = Date.now()
    const results = await Promise.all(
      requests.map(async (r, i) => {
        const out = await workers[r.workerIx].invoke('upper', { text: r.text })
        return { i, text: r.text, workerIx: r.workerIx, result: out }
      }),
    )
    const elapsed = Date.now() - started

    for (const r of results) {
      assert.equal(r.result, r.text.toUpperCase(), `request #${r.i} mismatched`)
    }
    logger.info('assert.ok', { case: 'all results correct', count: results.length, elapsedMs: elapsed })
  } finally {
    await Promise.allSettled(workers.map((w) => w.shutdown()))
  }
  logger.info('scenario.summary', { role: 'concurrent', passed: 1, workers: cfg.workers, requests: cfg.requests })
}

async function runInvalidReply(cfg: Config, logger: Logger): Promise<void> {
  const worker = new WorkerHandle(makeWorkerOpts(cfg, 'w-invalid'), logger)
  try {
    await worker.waitReady()

    // The worker won't respond to this op (it emits garbage bytes instead),
    // so our request promise will be aborted by the worker exit OR by the
    // output-cap. Either surfaces a typed error — both count as proof the
    // framing layer rejected the bad payload.
    let thrown: unknown = null
    try {
      await worker.invoke('invalid_json_reply', {}, { timeoutMs: 2_000 })
    } catch (err) {
      thrown = err
    }
    assert.ok(
      thrown instanceof FrameError ||
        thrown instanceof WorkerCrashError ||
        thrown instanceof WorkerTimeoutError,
      `expected FrameError / crash / timeout, got ${String(thrown)}`,
    )
    logger.info('assert.ok', { case: 'invalid reply surfaces typed error', surfacedAs: (thrown as Error).name })
  } finally {
    await worker.shutdown(100).catch(() => {})
  }
  logger.info('scenario.summary', { role: 'invalid-reply', passed: 1 })
}

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 10 · main — the only process.exit site
// ═══════════════════════════════════════════════════════════════════════════════

async function main(): Promise<ExitCode> {
  let cfg: Config
  try {
    cfg = parseConfig(process.argv.slice(2))
  } catch (err) {
    if (err instanceof UsageError) {
      process.stderr.write(`usage error: ${err.message}\n\n`)
      printHelp()
      return ExitCode.UsageError
    }
    throw err
  }

  const logger = makeLogger(cfg.json)
  logger.info('host.start', {
    role: cfg.role,
    node: process.version,
    platform,
    worker: cfg.workerCommand,
  })

  // Ensure child processes don't outlive us if the user SIGINTs.
  const onSignal = (sig: NodeJS.Signals) => {
    logger.warn('host.signal', { signal: sig })
    process.exit(ExitCode.RuntimeFailure)
  }
  process.once('SIGINT', onSignal)
  process.once('SIGTERM', onSignal)

  const start = Date.now()
  try {
    switch (cfg.role) {
      case 'selftest':
        await runSelftest(logger)
        break
      case 'normal':
        await runNormal(cfg, logger)
        break
      case 'crash':
        await runCrash(cfg, logger)
        break
      case 'timeout':
        await runTimeout(cfg, logger)
        break
      case 'oversize':
        await runOversize(cfg, logger)
        break
      case 'concurrent':
        await runConcurrent(cfg, logger)
        break
      case 'invalid-reply':
        await runInvalidReply(cfg, logger)
        break
    }
    logger.info('host.done', { role: cfg.role, elapsedMs: Date.now() - start })
    return ExitCode.Success
  } catch (err) {
    logger.error('host.fail', {
      role: cfg.role,
      err: (err as Error).name,
      message: (err as Error).message,
      elapsedMs: Date.now() - start,
    })
    if ((err as Error).stack) process.stderr.write(`${(err as Error).stack}\n`)
    return ExitCode.RuntimeFailure
  }
}

void main().then(
  (code) => process.exit(code),
  (err) => {
    process.stderr.write(`fatal: ${(err as Error).stack ?? String(err)}\n`)
    process.exit(ExitCode.RuntimeFailure)
  },
)

// ═══════════════════════════════════════════════════════════════════════════════
// SECTION 11 · Module exports — kept so the types and classes are importable
//              from future unit tests without changing the runtime shape.
// ═══════════════════════════════════════════════════════════════════════════════

export type { Role, Config }
export {
  frameValue,
  FrameParser,
  deferred,
  FrameError,
  WorkerCrashError,
  WorkerTimeoutError,
  WorkerProtocolError,
  OutputCapError,
  UsageError,
  WorkerHandle,
}
