# AGENTS.md

Navigation guide for AI coding agents working in **`octop-gateway`** (import package `octop_gateway`): a multi-platform IM channel bridge with a unified message abstraction for AI agents and bots. A `MessageProcessor` (async generator) feeds events through a `BaseChannel` managed by `ChannelManager`. Python 3.12+, Pydantic v2, asyncio; built-in channels: Discord, QQ, Feishu, DingTalk, WeCom, WeChat iLink, Yuanbao, Xiaoyi, MQTT, Telegram.

## Hard Boundaries & Non-Negotiables

- Core modules never import `channels/*`; channel adapters never import each other. `channels/__init__.py` is the only registration point (`_CHANNEL_MAP` + `_CLASS_NAMES` + `ChannelKind`) and loads SDKs lazily.
- Never override `handle_inbound`; use `_preprocess_inbound` (normalize/decrypt) or `_process_inbound` (custom delivery).
- Inside subclass methods call `self._send_*` only — never `self.reply_*` / `self.push_*` (one rate-limit slot per user-visible message).
- Read outbound bytes only via `load_media_bytes()`. Never silently drop a media part when `data` / `local_path` is present — emit a visible text marker.
- Do not set `sender_id` on `InboundMessage` (removed). Use `channel_subject.subject_id`; group authors go in `metadata.sender_id` / `sender_name`.
- Conversation threads belong to the processor (octop-harness), not the channel. Platform quirks stay in the adapter, never in `BaseChannel`.
- No blocking I/O in async code; SDK callback threads re-enter the loop via `self.enqueue()`; handle `CancelledError` explicitly in SDK threads.
- Never commit credentials (`.env` is git-ignored).

## Commands & Verification

| Purpose | Command |
|---------|---------|
| Enable pre-commit hook (once per clone) | `make install-hooks` |
| Full ship bar | `make all` (`format` + `lint` + `typecheck` + `test`) |
| Format / lint / typecheck | `make format` / `make lint` / `make typecheck` (`mypy src`) |
| Tests | `make test` / `make test-integration` / `uv run pytest tests/channels/test_feishu.py -k media -xvs` |
| Install / build | `make install` (`uv sync --extra dev`) / `make build` |

Run **`make install-hooks`** once per clone (`.githooks` runs `make all`). Bypass only in emergencies — never to land a red suite.

## Progressive Context (Read Before Editing)

| Area / Task | Read first |
|-------------|------------|
| Source code (`src/octop_gateway/`) | [src/AGENTS.md](src/AGENTS.md) |
| Tests (`tests/`) | [tests/AGENTS.md](tests/AGENTS.md) |
| Platform table, package layout, pipeline, tiers, media flow, `.env` vars | [docs/dev/architecture.md](docs/dev/architecture.md) |
| `InboundMessage`, `ChannelSubject`, `ContentPart`, `MessageEvent`, `GroupContext` | [docs/dev/data-models.md](docs/dev/data-models.md) |
| Channel rules, media, reply/push/`_send`, streaming, approval cards, new-channel checklist | [docs/dev/channel-spec.md](docs/dev/channel-spec.md) |
| Ruff / PEP 8 / typing / docstring / error-handling rules | [docs/dev/code-style.md](docs/dev/code-style.md) |
| Branching, PR base, tags, release sync | [docs/dev/branching-and-release.md](docs/dev/branching-and-release.md) |
| Inbound admission details; contributing | [docs/inbound-admission.md](docs/inbound-admission.md), [CONTRIBUTING.md](CONTRIBUTING.md) |

## Workflow & Communication

- **Think before writing:** copy the closest existing channel (Feishu/DingTalk for SDK callbacks, WeCom for streaming, Telegram for polling) instead of inventing abstractions; state assumptions and ask when several interpretations exist.
- **Minimal, surgical changes:** touch only task-related lines; remove orphan symbols you introduced; mention unrelated issues without fixing them.
- **Verifiable outcomes:** bug fix → failing test first; new channel → targeted `tests/channels/test_{name}.py`, then `make all`.
- **Git:** feature PRs target `develop`; never merge `develop` directly into `main`. Do not commit or push unless asked.
- **Communication:** answer in the user's language (default Chinese), lead with the conclusion, cite code as `` `path:line` ``, and include verification commands and results before saying "done".
