# Antigravity Skills

Custom skills for [Google Antigravity](https://antigravity.google/).

## Skills

### [`codex-commander`](./codex-commander/)

Orchestrate **Codex Desktop (GPT)** workers from **Antigravity (Gemini)** using `codex queue` and zero-polling event-driven push messaging (`AF_UNIX` domain sockets + Codex `Stop` hook).

- **Role division**: Gemini scopes tasks, reviews diffs, runs independent verification, and gates quality; GPT in Codex Desktop executes the implementation.
- **Strictly zero polling**: Binds a per-thread Unix domain socket (`/tmp/codex-commander/thread-<THREAD_ID>.sock`) before enqueueing, then blocks in kernel `selectors` (`kqueue`/`epoll`) until Codex pushes completion.
- **Multi-thread parallelism**: Dispatch multiple Codex threads concurrently and reactively handle each completion as it arrives.

#### Installation

Clone or copy `codex-commander` into your Antigravity skills directory:

```bash
git clone https://github.com/hiyishi/antigravity-skills.git
mkdir -p ~/.gemini/config/skills
cp -R antigravity-skills/codex-commander ~/.gemini/config/skills/codex-commander
```

Install the Codex `Stop` hook once and verify setup:

```bash
python3 ~/.gemini/config/skills/codex-commander/scripts/codex_bridge.py install-hook
python3 ~/.gemini/config/skills/codex-commander/scripts/codex_bridge.py doctor
```

> If Codex Desktop was already running before `install-hook`, restart Codex Desktop once so it loads `~/.codex/hooks.json` (or use `--mode dual` / `--mode explicit`).

See [`codex-commander/SKILL.md`](./codex-commander/SKILL.md) and [`codex-commander/references/protocol.md`](./codex-commander/references/protocol.md) for full usage and protocol details.
