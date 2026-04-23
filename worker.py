#!/usr/bin/env python3
"""
Summer of Bitcoin 2026 · Nostream · Project 4 (Autonomous DVM Orchestrator & Billing Gateway)
Competency Test — Python child worker.

This process is spawned by `poc-dvm-ipc.ts` via `child_process.spawn` with piped
stdio. It implements the **same wire contract** Phase 2 of the proposal commits
to for the production `StdioWorkerRunner`:

    frame := u32_BE_length || UTF-8 JSON bytes

Exactly the framing the Project 1 multicast competency test uses over UDP, and
exactly the framing `strfry sync` uses over WebSocket. Fixing one framing across
all three transports is a deliberate maintenance choice.

Protocol
--------
Worker starts by sending a single unsolicited ready frame so the host knows the
worker is alive and speaking protocol version 1:

    host  <--  { "type": "ready", "pid": <int>, "protocol": 1 }

Then the worker reads framed request objects from stdin and writes framed
response objects to stdout in the same order.  The ``id`` field is echoed back
so the host can multiplex many concurrent requests over a single worker.

    host  -->  { "id": "r-42", "op": "upper", "text": "hello" }
    host  <--  { "id": "r-42", "ok": true, "result": "HELLO" }

Failure is reported as a structured response, not by crashing the process:

    host  <--  { "id": "r-42", "ok": false, "error": "unknown op 'foo'" }

Supported ops
-------------
    { op: "upper",      text: str }     -> str
    { op: "reverse",    text: str }     -> str
    { op: "word_count", text: str }     -> int
    { op: "hash",       text: str }     -> 64-char lowercase sha256 hex
    { op: "echo",       payload: any }  -> payload (identity — used by --selftest)

Bonus ops (simulated failure injection for the host's error-path tests)
-----------------------------------------------------------------------
    { op: "crash",      code: int = 42 }        -> process exits with that code
                                                   BEFORE writing a response.
    { op: "hang",       ms: int = 60000 }       -> sleeps; host must SIGTERM.
    { op: "slow",       ms: int }               -> sleeps, then replies normally.
    { op: "oversize",   bytes: int }            -> returns `bytes` of ASCII 'x'
                                                   so the host's output caps
                                                   can be exercised.
    { op: "invalid_json_reply" }                -> writes raw bytes that are
                                                   NOT valid JSON so the host's
                                                   FrameError path is hit.

Discipline
----------
* stdout carries ONLY framed protocol bytes. All human-facing log output goes to
  stderr, prefixed `[worker pid=<pid>]`, so it never corrupts the wire.
* The main loop is deliberately simple (single-threaded, one request at a time)
  because the host demonstrates concurrency by spawning multiple workers — not
  by multi-threading a single worker. This matches the architecture in
  proposal Section 8.3.

Exit codes
----------
    0  clean EOF on stdin (host closed cleanly)
    1  unrecoverable protocol error (framing, encoding)
    2  unhandled Python exception
    N  `op=crash` with `code=N` (default 42)

Author : Aryan Gautam  <archief117@gmail.com>  (https://github.com/archief2910)
License: MIT
"""

from __future__ import annotations

import hashlib
import json
import os
import struct
import sys
import time
from typing import Any, Dict

PROTOCOL_VERSION = 1
FRAME_HEADER_BYTES = 4
MAX_FRAME_BYTES = 16 * 1024 * 1024  # 16 MiB, matches the host's default cap


def _log(msg: str) -> None:
    """All human-readable output goes to stderr — stdout is reserved for framed bytes."""
    sys.stderr.write(f"[worker pid={os.getpid()}] {msg}\n")
    sys.stderr.flush()


def _read_exact(stream, n: int) -> bytes:
    """Read exactly ``n`` bytes from a binary stream, or return b'' on clean EOF."""
    chunks = bytearray()
    while len(chunks) < n:
        buf = stream.read(n - len(chunks))
        if not buf:
            # Clean EOF only if we haven't started a frame. Mid-frame truncation
            # is a protocol error the caller will surface.
            if not chunks:
                return b""
            raise ConnectionError(
                f"stdin truncated mid-frame (wanted {n} B, got {len(chunks)} B)"
            )
        chunks.extend(buf)
    return bytes(chunks)


def read_frame(stream) -> Dict[str, Any] | None:
    """Read one framed JSON object from ``stream``. Return ``None`` on clean EOF."""
    header = _read_exact(stream, FRAME_HEADER_BYTES)
    if not header:
        return None
    (length,) = struct.unpack(">I", header)
    if length == 0:
        raise ValueError("zero-length frame is not permitted")
    if length > MAX_FRAME_BYTES - FRAME_HEADER_BYTES:
        raise ValueError(
            f"declared frame length {length} B exceeds MAX_FRAME_BYTES {MAX_FRAME_BYTES}"
        )
    body = _read_exact(stream, length)
    if len(body) != length:
        raise ConnectionError(
            f"stdin truncated mid-frame (wanted {length} B, got {len(body)} B)"
        )
    try:
        return json.loads(body.decode("utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(f"malformed JSON in frame: {exc}") from exc


def write_frame(stream, obj: Any) -> None:
    """Encode ``obj`` as a framed JSON payload and flush."""
    body = json.dumps(obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    total = FRAME_HEADER_BYTES + len(body)
    if total > MAX_FRAME_BYTES:
        raise ValueError(
            f"outgoing frame {total} B exceeds MAX_FRAME_BYTES {MAX_FRAME_BYTES}"
        )
    stream.write(struct.pack(">I", len(body)))
    stream.write(body)
    stream.flush()


def write_raw_garbage(stream) -> None:
    """Write bytes that are NOT a valid frame — used by op=invalid_json_reply."""
    body = b"<<< NOT JSON >>>"
    stream.write(struct.pack(">I", len(body)))
    stream.write(body)
    stream.flush()


# ═════════════════════════════════════════════════════════════════════════════
# Operations
# ═════════════════════════════════════════════════════════════════════════════


def _require_str(req: Dict[str, Any], field: str) -> str:
    value = req.get(field)
    if not isinstance(value, str):
        raise ValueError(f"field '{field}' must be a string")
    return value


def _require_nonneg_int(req: Dict[str, Any], field: str, default: int | None = None) -> int:
    value = req.get(field, default)
    if value is None:
        raise ValueError(f"field '{field}' is required")
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"field '{field}' must be a non-negative integer")
    return value


def op_upper(req: Dict[str, Any]) -> str:
    return _require_str(req, "text").upper()


def op_reverse(req: Dict[str, Any]) -> str:
    return _require_str(req, "text")[::-1]


def op_word_count(req: Dict[str, Any]) -> int:
    return len(_require_str(req, "text").split())


def op_hash(req: Dict[str, Any]) -> str:
    return hashlib.sha256(_require_str(req, "text").encode("utf-8")).hexdigest()


def op_echo(req: Dict[str, Any]) -> Any:
    return req.get("payload")


def op_slow(req: Dict[str, Any]) -> Dict[str, Any]:
    ms = _require_nonneg_int(req, "ms")
    time.sleep(ms / 1000.0)
    return {"slept_ms": ms}


def op_oversize(req: Dict[str, Any]) -> str:
    n = _require_nonneg_int(req, "bytes")
    return "x" * n


# Dispatch table — keeps `handle_request` a single line.
OPS = {
    "upper": op_upper,
    "reverse": op_reverse,
    "word_count": op_word_count,
    "hash": op_hash,
    "echo": op_echo,
    "slow": op_slow,
    "oversize": op_oversize,
}


def handle_request(req: Dict[str, Any]) -> Dict[str, Any]:
    """Dispatch a single request. ``op=crash`` / ``op=hang`` are handled earlier."""
    req_id = req.get("id")
    op = req.get("op")
    if not isinstance(op, str):
        return {"id": req_id, "ok": False, "error": "missing or non-string 'op' field"}
    handler = OPS.get(op)
    if handler is None:
        return {"id": req_id, "ok": False, "error": f"unknown op '{op}'"}
    try:
        result = handler(req)
    except ValueError as exc:
        return {"id": req_id, "ok": False, "error": str(exc)}
    return {"id": req_id, "ok": True, "result": result}


# ═════════════════════════════════════════════════════════════════════════════
# Main loop
# ═════════════════════════════════════════════════════════════════════════════


def main() -> int:
    # On Windows, CPython opens stdin/stdout in text mode by default. Force binary
    # so framed bytes survive the round-trip regardless of platform line endings.
    stdin = sys.stdin.buffer
    stdout = sys.stdout.buffer

    try:
        write_frame(stdout, {"type": "ready", "pid": os.getpid(), "protocol": PROTOCOL_VERSION})
    except OSError as exc:
        # Host closed stdout before we could announce — nothing to do.
        _log(f"could not write ready frame: {exc}")
        return 1

    _log(f"ready (protocol v{PROTOCOL_VERSION}); waiting for requests")

    while True:
        try:
            req = read_frame(stdin)
        except (ValueError, ConnectionError) as exc:
            _log(f"protocol error: {exc}")
            return 1

        if req is None:
            _log("stdin EOF; exiting cleanly")
            return 0

        op = req.get("op")

        # Failure-injection ops are handled before normal dispatch so they can
        # skip the response write (crash) or sleep before responding (hang).
        if op == "crash":
            code = req.get("code", 42)
            if not isinstance(code, int) or isinstance(code, bool):
                code = 42
            _log(f"simulated crash; exit({code})")
            # Deliberately do NOT write a response: the host must observe the
            # unexpected exit via the child_process 'exit' event.
            return int(code)

        if op == "hang":
            ms = req.get("ms", 60_000)
            if not isinstance(ms, int) or isinstance(ms, bool) or ms < 0:
                ms = 60_000
            _log(f"simulated hang for {ms} ms (host should SIGTERM)")
            # Sleep in small slices so SIGTERM is serviced promptly on platforms
            # that deliver it. On Windows this still exits on `terminate()`.
            deadline = time.monotonic() + ms / 1000.0
            while time.monotonic() < deadline:
                time.sleep(0.05)
            # If we ever wake up, write a late response — useful for tests that
            # WANT to verify the host kills us before we get here.
            try:
                write_frame(stdout, {"id": req.get("id"), "ok": True, "result": "woke up late"})
            except OSError:
                pass
            continue

        if op == "invalid_json_reply":
            _log("sending malformed bytes so the host's FrameError path is exercised")
            try:
                write_raw_garbage(stdout)
            except OSError as exc:
                _log(f"write failed: {exc}")
                return 1
            continue

        resp = handle_request(req)
        try:
            write_frame(stdout, resp)
        except OSError as exc:
            _log(f"write failed: {exc}")
            return 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        _log("KeyboardInterrupt; exiting")
        sys.exit(0)
    except Exception as exc:  # noqa: BLE001 - top-level guard, last line of defence
        _log(f"unhandled exception: {type(exc).__name__}: {exc}")
        sys.exit(2)
