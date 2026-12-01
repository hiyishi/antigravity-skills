---
name: codex-commander
description: >-
  Orchestrate Codex Desktop (GPT) workers from Antigravity (Gemini) using `codex queue`
  and zero-polling event-driven push messaging (Unix domain sockets + Codex Stop hook).
  Use whenever the user provides one or more Codex thread IDs and wants Gemini to assign
  tasks, review, verify, and optimize while GPT in Codex Desktop executes the implementation.
---

# Codex Commander (Gemini 审查验收优化 + GPT 干活)

Use this skill to command any existing **Codex Desktop** thread by its `thread_id` using `codex queue` and pure push-based message passing (**strictly zero polling**).

## Role Division

- **Gemini (You / Antigravity) — 审查、验收、优化、指挥**:
  - Break down requirements into crisp, scoped task briefs with explicit acceptance criteria.
  - Dispatch tasks to the user-specified Codex `thread_id`(s).
  - Independently verify GPT's work (`git diff`, reading modified files, running tests/builds).
  - Request targeted fixes or optimizations until quality meets the bar.
  - Do not silently take over implementation unless the user asks or a tiny surgical edit is faster than a round-trip.
- **GPT (Codex Desktop) — 干活执行**:
  - Executes coding, refactoring, file edits, and local checks inside the target Codex Desktop thread.

## Hard Rule: Zero Polling (禁止轮询通信)

1. **Never** poll `manage_task(status)`, `sqlite3`, log files, or `sleep` loops to check if Codex is done.
2. Always use [codex_bridge.py](./scripts/codex_bridge.py) with `--wait`, which binds a per-thread Unix domain socket (`/tmp/codex-commander/thread-<THREAD_ID>.sock`) **before** calling `codex queue --resume`, then blocks in kernel `selectors` (`kqueue`) until Codex pushes its completion message.
3. Launch `codex_bridge.py send --wait` via `run_command` with `BypassSandbox: true`, `WaitMsBeforeAsync: 500`, and `NotificationTimeoutSeconds: 1800` — then **stop calling tools** and let Antigravity's reactive wakeup notify you when the command exits.

## Quick Commands

Bridge script path:
`~/.gemini/config/skills/codex-commander/scripts/codex_bridge.py`

### 1. Preflight / Discover Thread IDs (if needed)

```bash
python3 ~/.gemini/config/skills/codex-commander/scripts/codex_bridge.py doctor
python3 ~/.gemini/config/skills/codex-commander/scripts/codex_bridge.py list --cwd "<project-name>"
```

If `stop_hook_installed` is `false`, install it once:

```bash
python3 ~/.gemini/config/skills/codex-commander/scripts/codex_bridge.py install-hook
```

### 2. Dispatch Task & Wait for Push Reply

For multi-line task briefs, write the brief to a temp file in your conversation scratch dir or pass `--stdin` via heredoc, then run:

```bash
python3 ~/.gemini/config/skills/codex-commander/scripts/codex_bridge.py send \
  --thread "<THREAD_ID>" \
  --wait \
  --timeout 1800 \
  --mode dual \
  --message-file "/path/to/task_brief.md"
```

- `--mode auto` (or `hook`): relies purely on the `~/.codex/hooks.json` `Stop` hook push (zero extra tool calls for GPT).
- `--mode dual` (recommended for first run in a session): `Stop` hook pushes automatically when GPT finishes, AND gives GPT the `reply` command so it can push mid-turn blockers or work even if Codex Desktop has not reloaded `hooks.json` since installation.
- `--mode explicit`: forces GPT to call `codex_bridge.py reply` when done (use if Codex Desktop hooks are disabled).

> **Multi-thread parallelism**: Each `thread_id` has its own Unix socket. You can launch multiple `run_command` calls in parallel for different `thread_id`s, then end your turn and reactively handle each completion as it arrives.

## Review -> Verify -> Optimize Loop

1. **Craft the Brief**: Include (a) Goal, (b) Exact files/scope, (c) Constraints & non-goals, (d) Acceptance criteria & required local checks.
2. **Dispatch & Yield**: Run `codex_bridge.py send --thread <ID> --wait ...` in background (`WaitMsBeforeAsync: 500`) and end your turn.
3. **Independent Verification**: When the background task completes with Codex's push reply:
   - Inspect `git status` and `git diff` in the workspace.
   - Read changed code carefully for correctness, edge cases, architecture, and unintended side effects.
   - Run relevant build / unit test / lint commands yourself (do not rely solely on GPT's claim).
4. **Gate Decision**:
   - **Needs Fix / Optimization**: Queue a focused follow-up to the same `<THREAD_ID>` listing exact file/line findings, expected behavior, and optimization targets. Repeat from Step 2.
   - **Accepted**: Report the verified summary (changes, test results, and any remaining follow-ups) to the user.

## Reference

See [protocol.md](./references/protocol.md) for the Unix socket message schema, Stop hook mechanics, and troubleshooting.
