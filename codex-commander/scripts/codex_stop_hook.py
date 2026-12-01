#!/usr/bin/env python3
"""
Codex Desktop Stop Hook -> Unix Domain Socket push forwarder.

Invoked automatically by Codex when a turn finishes (`hooks.json` -> `Stop`).
Reads the Stop hook JSON payload from stdin, checks if a listener socket exists
for `session_id` (the Codex thread ID), and pushes the payload immediately over
the Unix domain socket. Zero polling, zero stdout interference, never blocks Codex.
"""

from __future__ import annotations

import json
import os
import socket
import sys
import time
from pathlib import Path

SOCK_DIR = Path(os.environ.get("CODEX_COMMANDER_SOCK_DIR", "/tmp/codex-commander"))
CONNECT_TIMEOUT_SEC = 2.0


def socket_path_for(thread_id: str) -> Path:
    safe_id = "".join(c for c in thread_id if c.isalnum() or c in ("-", "_"))
    return SOCK_DIR / f"thread-{safe_id}.sock"


def main() -> int:
    raw_stdin = sys.stdin.read()
    if not raw_stdin.strip():
        return 0

    try:
        payload = json.loads(raw_stdin)
    except json.JSONDecodeError:
        # Be resilient to any malformed stdin; never break Codex turn completion.
        return 0

    if not isinstance(payload, dict):
        return 0

    thread_id = (
        payload.get("session_id")
        or payload.get("thread_id")
        or payload.get("thread-id")
    )
    if not thread_id or not isinstance(thread_id, str):
        return 0

    sock_path = socket_path_for(thread_id)
    if not sock_path.exists():
        # Nobody is actively waiting on this thread; exit fast (<5ms).
        return 0

    envelope = {
        "source": "codex_stop_hook",
        "event": payload.get("hook_event_name", "Stop"),
        "thread_id": thread_id,
        "turn_id": payload.get("turn_id"),
        "cwd": payload.get("cwd"),
        "model": payload.get("model"),
        "transcript_path": payload.get("transcript_path"),
        "stop_hook_active": payload.get("stop_hook_active", False),
        "last_assistant_message": payload.get("last_assistant_message", ""),
        "received_at_ms": int(time.time() * 1000),
    }

    encoded = (json.dumps(envelope, ensure_ascii=False) + "\n").encode("utf-8")

    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.settimeout(CONNECT_TIMEOUT_SEC)
            client.connect(str(sock_path))
            client.sendall(encoded)
            client.shutdown(socket.SHUT_WR)
            # Best-effort ACK read (non-fatal if listener closes early).
            try:
                client.recv(256)
            except OSError:
                pass
    except OSError:
        # Listener may have exited or timed out; never fail the Codex Stop hook.
        return 0

    return 0


if __name__ == "__main__":
    sys.exit(main())
