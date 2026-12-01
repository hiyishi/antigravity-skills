# Codex Commander Protocol & Troubleshooting

## Architecture (Zero-Polling Push Messaging)

```text
Antigravity (Gemini)
  │
  │ 1. run_command (WaitMsBeforeAsync=500, BypassSandbox=true)
  ▼
codex_bridge.py send --thread <ID> --wait
  │
  ├─► 2. Bind AF_UNIX socket: /tmp/codex-commander/thread-<ID>.sock
  ├─► 3. Run: codex queue --thread <ID> --message <BRIEF> --resume
  └─► 4. Block in kernel selectors.DefaultSelector().select(timeout)  [0% CPU, NO polling]
             ▲
             │ 5. Push JSON over AF_UNIX socket (instant wakeup)
             │
       ┌─────┴─────────────────────────────┐
       │ Channel A: Codex `Stop` Hook      │  (~/.codex/hooks.json -> codex_stop_hook.py)
       │ Channel B: Explicit `reply` push  │  (codex_bridge.py reply --thread <ID> ...)
       └───────────────────────────────────┘
```

When the push message arrives:
1. `codex_bridge.py` sends `{"ok": true}` ACK, unlinks the socket, prints the formatted reply to `stdout`, and exits `0`.
2. Antigravity's reactive background-task notification wakes Gemini immediately with the full output.

## Push Envelope Schema

### From `codex_stop_hook.py` (`source: "codex_stop_hook"`)
```json
{
  "source": "codex_stop_hook",
  "event": "Stop",
  "thread_id": "01900000-0000-7000-8000-000000000001",
  "turn_id": "...",
  "cwd": "/path/to/your-project",
  "model": "gpt-5.4",
  "transcript_path": "...",
  "stop_hook_active": false,
  "last_assistant_message": "...",
  "received_at_ms": 1796020000000
}
```

### From `codex_bridge.py reply` (`source: "explicit_reply"`)
```json
{
  "source": "explicit_reply",
  "thread_id": "01900000-0000-7000-8000-000000000001",
  "task_id": "a1b2c3d4",
  "status": "done",
  "message": "...",
  "received_at_ms": 1796020000000
}
```

## Troubleshooting

- **Codex finished the turn, but `send --wait` did not wake up**:
  - Check `python3 ~/.gemini/config/skills/codex-commander/scripts/codex_bridge.py doctor`.
  - If Codex Desktop was launched *before* `~/.codex/hooks.json` was created, restart Codex Desktop once so `app-server` picks up the new `Stop` hook — or use `--mode explicit` / `--mode dual` until restart.
- **`Another listener is already active`**:
  - Only one `send --wait` / `wait` listener may bind a given `thread_id` at a time. Wait for the previous task on that thread to finish, or use a different `thread_id` for parallel work.
- **`codex queue` reports thread not found**:
  - Run `codex_bridge.py list` to confirm the exact UUID and that the thread is not archived.
