#!/usr/bin/env python3
"""
codex_bridge.py — Event-driven, zero-polling message bridge between Antigravity (Gemini)
and Codex Desktop (GPT) via `codex queue` + Unix Domain Sockets + Codex `Stop` hook.

Outbound (Gemini -> Codex Desktop):
  Runs `codex queue --thread <ID> --message <TEXT> --resume` to enqueue work into an
  existing Codex Desktop thread and wake it up immediately.

Inbound (Codex Desktop -> Gemini, ZERO polling):
  Binds an AF_UNIX stream socket at `/tmp/codex-commander/thread-<ID>.sock` BEFORE
  queueing the task, then blocks in kernel `selectors` (kqueue on macOS) waiting for
  a push message from either:
    1. Codex's automatic `Stop` hook (`codex_stop_hook.py`), or
    2. An explicit `codex_bridge.py reply --thread <ID> --message ...` push.
"""

from __future__ import annotations

import argparse
import json
import os
import selectors
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
STOP_HOOK_SCRIPT = SCRIPT_DIR / "codex_stop_hook.py"
CODEX_HOME = Path(os.environ.get("CODEX_HOME", str(Path.home() / ".codex")))
HOOKS_JSON_PATH = CODEX_HOME / "hooks.json"
STATE_DB_PATH = CODEX_HOME / "state_5.sqlite"
SOCK_DIR = Path(os.environ.get("CODEX_COMMANDER_SOCK_DIR", "/tmp/codex-commander"))
DEFAULT_CODEX_APP_BIN = Path(
    "/Applications/ChatGPT.app/Contents/Resources/codex-cli/CodexCLI.app/Contents/MacOS/codex"
)


def resolve_codex_bin() -> str:
    env_bin = os.environ.get("CODEX_BIN")
    if env_bin and Path(env_bin).is_file():
        return env_bin
    which_bin = shutil.which("codex")
    if which_bin:
        return which_bin
    if DEFAULT_CODEX_APP_BIN.is_file():
        return str(DEFAULT_CODEX_APP_BIN)
    raise FileNotFoundError(
        "Could not locate `codex` binary. Checked CODEX_BIN, PATH, and "
        f"{DEFAULT_CODEX_APP_BIN}."
    )


def socket_path_for(thread_id: str) -> Path:
    safe_id = "".join(c for c in thread_id if c.isalnum() or c in ("-", "_"))
    if not safe_id:
        raise ValueError(f"Invalid thread_id: {thread_id!r}")
    return SOCK_DIR / f"thread-{safe_id}.sock"


def ensure_sock_dir() -> None:
    SOCK_DIR.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(SOCK_DIR, 0o700)
    except OSError:
        pass


def is_hook_installed() -> bool:
    if not HOOKS_JSON_PATH.is_file():
        return False
    try:
        data = json.loads(HOOKS_JSON_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return False
    stop_entries = data.get("hooks", {}).get("Stop", [])
    marker = str(STOP_HOOK_SCRIPT)
    for group in stop_entries:
        for hook in group.get("hooks", []):
            cmd = hook.get("command", "")
            if marker in cmd or "codex_stop_hook.py" in cmd:
                return True
    return False


def bind_listener(sock_path: Path) -> socket.socket:
    ensure_sock_dir()
    if sock_path.exists():
        # Check whether another live listener is actively bound.
        probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        probe.settimeout(0.5)
        try:
            probe.connect(str(sock_path))
            probe.close()
            raise RuntimeError(
                f"Another listener is already active on {sock_path}. "
                "Wait for it to finish or terminate it before listening on the same thread."
            )
        except OSError:
            probe.close()
            try:
                sock_path.unlink()
            except FileNotFoundError:
                pass

    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    server.bind(str(sock_path))
    try:
        os.chmod(sock_path, 0o600)
    except OSError:
        pass
    server.listen(8)
    server.setblocking(False)
    return server


def wait_for_push_message(
    server: socket.socket, sock_path: Path, timeout_sec: float | None
) -> dict[str, Any]:
    """
    Block in kernel selectors (kqueue/epoll) with ZERO polling until a push
    message arrives on `server`, or until `timeout_sec` elapses.
    """
    sel = selectors.DefaultSelector()
    sel.register(server, selectors.EVENT_READ)

    interrupted = False

    def _handle_signal(_signum: int, _frame: Any) -> None:
        nonlocal interrupted
        interrupted = True
        raise KeyboardInterrupt()

    prev_sigint = signal.signal(signal.SIGINT, _handle_signal)
    prev_sigterm = signal.signal(signal.SIGTERM, _handle_signal)

    try:
        events = sel.select(timeout=timeout_sec)
        if not events:
            raise TimeoutError(
                f"Timed out after {timeout_sec}s waiting for push message on {sock_path}"
            )

        conn, _ = server.accept()
        with conn:
            conn.settimeout(5.0)
            chunks: list[bytes] = []
            while True:
                data = conn.recv(65536)
                if not data:
                    break
                chunks.append(data)
            try:
                conn.sendall(b'{"ok":true}\n')
            except OSError:
                pass

        raw = b"".join(chunks).decode("utf-8", errors="replace").strip()
        if not raw:
            return {"source": "unknown", "message": ""}
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return {"source": "raw_text", "message": raw}
    finally:
        signal.signal(signal.SIGINT, prev_sigint)
        signal.signal(signal.SIGTERM, prev_sigterm)
        sel.close()
        try:
            server.close()
        except OSError:
            pass
        try:
            sock_path.unlink()
        except FileNotFoundError:
            pass


def build_message(
    body: str,
    thread_id: str,
    mode: str,
    task_id: str,
) -> str:
    if mode == "hook":
        return body

    reply_cmd = (
        f"python3 {SCRIPT_DIR / 'codex_bridge.py'} reply "
        f"--thread {thread_id} --task-id {task_id} --status done --message '<简明交付摘要>'"
    )
    if mode == "explicit":
        footer = (
            "\n\n---\n"
            f"[Codex Bridge Task ID: {task_id}]\n"
            "完成本轮任务（或遇到阻塞需要确认）时，请务必执行以下命令把结果推送回审查端（禁止等待人工复制）：\n"
            f"```bash\n{reply_cmd}\n```"
        )
        return body + footer

    # dual mode: GPT pushes structured reply explicitly (works even if Codex Desktop hasn't
    # restarted to reload hooks.json), while Stop hook acts as automatic backup if GPT forgets.
    footer = (
        "\n\n---\n"
        f"[Codex Bridge Task ID: {task_id}]\n"
        "完成本轮任务（或中途遇到阻塞需要确认）时，请务必在最终回复前执行以下命令把交付摘要推送回审查端：\n"
        f"```bash\n{reply_cmd}\n```"
    )
    return body + footer


def format_result(payload: dict[str, Any], fmt: str, task_id: str | None = None) -> str:
    if fmt == "json":
        out = dict(payload)
        if task_id and "task_id" not in out:
            out["task_id"] = task_id
        return json.dumps(out, ensure_ascii=False, indent=2)

    source = payload.get("source", "unknown")
    thread_id = payload.get("thread_id", "")
    status = payload.get("status", "completed")
    model = payload.get("model", "")
    turn_id = payload.get("turn_id", "")
    body = payload.get("last_assistant_message") or payload.get("message") or ""

    lines = [
        f"### Codex Push Reply ({source})",
        f"- **Thread**: `{thread_id}`",
    ]
    if task_id or payload.get("task_id"):
        lines.append(f"- **Task ID**: `{payload.get('task_id') or task_id}`")
    if status:
        lines.append(f"- **Status**: `{status}`")
    if model:
        lines.append(f"- **Model**: `{model}`")
    if turn_id:
        lines.append(f"- **Turn**: `{turn_id}`")
    lines.append("")
    lines.append(body.strip() if body.strip() else "(empty message)")
    return "\n".join(lines)


def cmd_send(args: argparse.Namespace) -> int:
    if args.stdin:
        body = sys.stdin.read()
    elif args.message_file:
        body = Path(args.message_file).read_text(encoding="utf-8")
    elif args.message is not None:
        body = args.message
    else:
        print("Error: provide --message, --message-file, or --stdin", file=sys.stderr)
        return 2

    codex_bin = resolve_codex_bin()
    task_id = args.task_id or uuid.uuid4().hex[:8]

    mode = args.mode
    if mode == "auto":
        mode = "hook" if is_hook_installed() else "explicit"

    full_message = build_message(body, args.thread, mode, task_id)

    server: socket.socket | None = None
    sock_path = socket_path_for(args.thread)

    # Bind Unix socket BEFORE queueing to eliminate any race condition.
    if args.wait:
        server = bind_listener(sock_path)

    queue_cmd = [
        codex_bin,
        "queue",
        "--thread",
        args.thread,
        "--message",
        full_message,
    ]
    if not args.no_resume:
        queue_cmd.append("--resume")
    if args.cd:
        queue_cmd.extend(["-C", args.cd])

    proc = subprocess.run(queue_cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        if server is not None:
            server.close()
            try:
                sock_path.unlink()
            except FileNotFoundError:
                pass
        print(
            f"Error: `codex queue` failed (exit {proc.returncode}):\n"
            f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}",
            file=sys.stderr,
        )
        return proc.returncode

    if not args.wait:
        out = {
            "ok": True,
            "queued": True,
            "thread_id": args.thread,
            "task_id": task_id,
            "mode": mode,
            "codex_stdout": proc.stdout.strip(),
            "codex_stderr": proc.stderr.strip(),
        }
        print(json.dumps(out, ensure_ascii=False, indent=2))
        return 0

    print(
        f"[codex-bridge] Queued task {task_id} to thread {args.thread} "
        f"(mode={mode}). Waiting on push socket {sock_path} (zero polling)...",
        file=sys.stderr,
        flush=True,
    )

    timeout = None if args.timeout <= 0 else float(args.timeout)
    assert server is not None
    try:
        payload = wait_for_push_message(server, sock_path, timeout)
    except TimeoutError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 124
    except KeyboardInterrupt:
        print("\n[codex-bridge] Cancelled.", file=sys.stderr)
        return 130

    print(format_result(payload, args.format, task_id=task_id))
    return 0


def cmd_wait(args: argparse.Namespace) -> int:
    sock_path = socket_path_for(args.thread)
    server = bind_listener(sock_path)
    print(
        f"[codex-bridge] Listening on {sock_path} for thread {args.thread} (zero polling)...",
        file=sys.stderr,
        flush=True,
    )
    timeout = None if args.timeout <= 0 else float(args.timeout)
    try:
        payload = wait_for_push_message(server, sock_path, timeout)
    except TimeoutError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 124
    except KeyboardInterrupt:
        print("\n[codex-bridge] Cancelled.", file=sys.stderr)
        return 130

    print(format_result(payload, args.format))
    return 0


def cmd_reply(args: argparse.Namespace) -> int:
    if args.stdin:
        msg = sys.stdin.read()
    elif args.message_file:
        msg = Path(args.message_file).read_text(encoding="utf-8")
    elif args.message is not None:
        msg = args.message
    else:
        print("Error: provide --message, --message-file, or --stdin", file=sys.stderr)
        return 2

    sock_path = socket_path_for(args.thread)
    if not sock_path.exists():
        print(
            f"Error: No active listener socket for thread {args.thread} at {sock_path}",
            file=sys.stderr,
        )
        return 1

    envelope = {
        "source": "explicit_reply",
        "thread_id": args.thread,
        "task_id": args.task_id,
        "status": args.status,
        "message": msg,
        "received_at_ms": int(time.time() * 1000),
    }
    encoded = (json.dumps(envelope, ensure_ascii=False) + "\n").encode("utf-8")

    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(5.0)
        client.connect(str(sock_path))
        client.sendall(encoded)
        client.shutdown(socket.SHUT_WR)
        ack = client.recv(256).decode("utf-8", errors="replace").strip()

    print(json.dumps({"ok": True, "thread_id": args.thread, "ack": ack}, ensure_ascii=False))
    return 0


def cmd_list(args: argparse.Namespace) -> int:
    if not STATE_DB_PATH.is_file():
        print(f"Error: Codex state DB not found at {STATE_DB_PATH}", file=sys.stderr)
        return 1

    uri = f"file:{STATE_DB_PATH}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    try:
        cur = conn.cursor()
        params: list[Any] = []
        where = ["archived = 0"]
        if args.cwd:
            where.append("cwd LIKE ?")
            params.append(f"%{args.cwd}%")
        sql = (
            "SELECT id, title, cwd, model, updated_at "
            f"FROM threads WHERE {' AND '.join(where)} "
            "ORDER BY updated_at DESC LIMIT ?"
        )
        params.append(args.limit)
        rows = cur.execute(sql, params).fetchall()
    finally:
        conn.close()

    if args.format == "json":
        items = [
            {
                "id": r[0],
                "title": r[1],
                "cwd": r[2],
                "model": r[3],
                "updated_at": datetime.fromtimestamp(r[4]).isoformat(timespec="seconds"),
            }
            for r in rows
        ]
        print(json.dumps(items, ensure_ascii=False, indent=2))
        return 0

    for r in rows:
        ts = datetime.fromtimestamp(r[4]).strftime("%Y-%m-%d %H:%M:%S")
        title = (r[1] or "").replace("\n", " ").strip()[:60]
        print(f"{r[0]}  |  {ts}  |  {r[2]}  |  {title}")
    return 0


def cmd_install_hook(_args: argparse.Namespace) -> int:
    CODEX_HOME.mkdir(parents=True, exist_ok=True)
    if HOOKS_JSON_PATH.is_file():
        data = json.loads(HOOKS_JSON_PATH.read_text(encoding="utf-8"))
        backup = HOOKS_JSON_PATH.with_suffix(".json.bak")
        shutil.copy2(HOOKS_JSON_PATH, backup)
    else:
        data = {}

    hooks_root = data.setdefault("hooks", {})
    stop_list = hooks_root.setdefault("Stop", [])

    hook_cmd = f"python3 {STOP_HOOK_SCRIPT}"
    # Remove any older entry pointing to codex_stop_hook.py before adding fresh one.
    cleaned = []
    for group in stop_list:
        inner = [
            h
            for h in group.get("hooks", [])
            if "codex_stop_hook.py" not in h.get("command", "")
        ]
        if inner:
            new_group = dict(group)
            new_group["hooks"] = inner
            cleaned.append(new_group)

    cleaned.append(
        {
            "hooks": [
                {
                    "type": "command",
                    "command": hook_cmd,
                    "timeout": 5,
                }
            ]
        }
    )
    hooks_root["Stop"] = cleaned

    tmp_path = HOOKS_JSON_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    tmp_path.replace(HOOKS_JSON_PATH)
    print(f"Installed Codex Stop hook in {HOOKS_JSON_PATH}")
    print(f"Command: {hook_cmd}")
    return 0


def cmd_uninstall_hook(_args: argparse.Namespace) -> int:
    if not HOOKS_JSON_PATH.is_file():
        print(f"No {HOOKS_JSON_PATH} found; nothing to remove.")
        return 0
    data = json.loads(HOOKS_JSON_PATH.read_text(encoding="utf-8"))
    stop_list = data.get("hooks", {}).get("Stop", [])
    cleaned = []
    for group in stop_list:
        inner = [
            h
            for h in group.get("hooks", [])
            if "codex_stop_hook.py" not in h.get("command", "")
        ]
        if inner:
            new_group = dict(group)
            new_group["hooks"] = inner
            cleaned.append(new_group)
    if "hooks" in data:
        data["hooks"]["Stop"] = cleaned
    tmp_path = HOOKS_JSON_PATH.with_suffix(".json.tmp")
    tmp_path.write_text(
        json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    tmp_path.replace(HOOKS_JSON_PATH)
    print(f"Removed codex_stop_hook.py from {HOOKS_JSON_PATH}")
    return 0


def cmd_doctor(_args: argparse.Namespace) -> int:
    status: dict[str, Any] = {
        "codex_home": str(CODEX_HOME),
        "sock_dir": str(SOCK_DIR),
        "stop_hook_script_exists": STOP_HOOK_SCRIPT.is_file(),
        "stop_hook_installed": is_hook_installed(),
        "state_db_exists": STATE_DB_PATH.is_file(),
    }
    try:
        codex_bin = resolve_codex_bin()
        status["codex_bin"] = codex_bin
        ver = subprocess.run([codex_bin, "--version"], capture_output=True, text=True)
        status["codex_version"] = ver.stdout.strip() or ver.stderr.strip()
    except Exception as exc:
        status["codex_bin_error"] = str(exc)

    ensure_sock_dir()
    status["active_sockets"] = sorted(p.name for p in SOCK_DIR.glob("thread-*.sock"))
    print(json.dumps(status, ensure_ascii=False, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="codex_bridge.py",
        description="Event-driven, zero-polling bridge to command Codex Desktop via `codex queue`.",
    )
    sub = p.add_subparsers(dest="subcmd", required=True)

    p_send = sub.add_parser("send", help="Queue a message to a Codex thread and optionally wait for push reply.")
    p_send.add_argument("--thread", required=True, help="Codex thread UUID or exact session name.")
    p_send.add_argument("--message", help="Prompt text to send.")
    p_send.add_argument("--message-file", help="Read prompt text from file.")
    p_send.add_argument("--stdin", action="store_true", help="Read prompt text from stdin.")
    p_send.add_argument("--wait", action="store_true", help="Bind Unix socket and block (zero polling) until push reply.")
    p_send.add_argument("--timeout", type=int, default=1800, help="Wait timeout in seconds (0 = infinite, default 1800).")
    p_send.add_argument(
        "--mode",
        choices=["auto", "hook", "explicit", "dual"],
        default="auto",
        help="Reply push channel mode (default: auto).",
    )
    p_send.add_argument("--task-id", help="Optional task ID for correlation.")
    p_send.add_argument("--no-resume", action="store_true", help="Do not pass --resume to `codex queue`.")
    p_send.add_argument("-C", "--cd", help="Optional working directory passed to `codex queue`.")
    p_send.add_argument("--format", choices=["markdown", "json"], default="markdown")
    p_send.set_defaults(func=cmd_send)

    p_wait = sub.add_parser("wait", help="Listen on a thread's push socket without queueing a new message.")
    p_wait.add_argument("--thread", required=True, help="Codex thread UUID.")
    p_wait.add_argument("--timeout", type=int, default=1800, help="Wait timeout in seconds (0 = infinite).")
    p_wait.add_argument("--format", choices=["markdown", "json"], default="markdown")
    p_wait.set_defaults(func=cmd_wait)

    p_reply = sub.add_parser("reply", help="Push a reply message to a waiting listener's Unix socket.")
    p_reply.add_argument("--thread", required=True, help="Codex thread UUID.")
    p_reply.add_argument("--message", help="Reply text.")
    p_reply.add_argument("--message-file", help="Read reply text from file.")
    p_reply.add_argument("--stdin", action="store_true", help="Read reply text from stdin.")
    p_reply.add_argument("--task-id", help="Optional task ID.")
    p_reply.add_argument("--status", default="done", help="Status label (e.g. done, blocked, need_input).")
    p_reply.set_defaults(func=cmd_reply)

    p_list = sub.add_parser("list", help="List recent non-archived Codex Desktop threads.")
    p_list.add_argument("--cwd", help="Filter threads whose cwd contains this substring.")
    p_list.add_argument("--limit", type=int, default=15, help="Max threads to list.")
    p_list.add_argument("--format", choices=["table", "json"], default="table")
    p_list.set_defaults(func=cmd_list)

    p_inst = sub.add_parser("install-hook", help="Install Stop hook into ~/.codex/hooks.json.")
    p_inst.set_defaults(func=cmd_install_hook)

    p_uninst = sub.add_parser("uninstall-hook", help="Remove Stop hook from ~/.codex/hooks.json.")
    p_uninst.set_defaults(func=cmd_uninstall_hook)

    p_doc = sub.add_parser("doctor", help="Check Codex binary, hook status, and socket health.")
    p_doc.set_defaults(func=cmd_doctor)

    return p


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
