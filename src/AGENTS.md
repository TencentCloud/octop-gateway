# Source Rules (`src/`)

Scoped rules for `src/octop_gateway/`. Supplements root [AGENTS.md](../AGENTS.md).

## Key Invariants

- **Two tiers:** Core (`models.py`, `channel.py`, `manager.py`, `constraints.py`, `media.py`, `utils.py`, `group_context.py`, `push_routing.py`) never imports `channels/*`; adapters never import each other.
- **Registration:** a new channel must be added to `channels/__init__.py` (`_CHANNEL_MAP` + `_CLASS_NAMES` + `ChannelKind`), `src/octop_gateway/__init__.py` exports, and `ChannelManager.add_{name}_channel()`.
- **Inbound template:** never override `handle_inbound`; use `_preprocess_inbound` / `_process_inbound`.
- **Outbound hygiene:** inside subclasses call `self._send_*` only, never `self.reply_*` / `self.push_*`. Read media bytes via `load_media_bytes()`; never silently drop `data` / `local_path` parts — emit a visible text marker.
- **Models:** do not set `sender_id` on `InboundMessage` (removed); use `channel_subject.subject_id` and `metadata.sender_id` for group authors.
- **Async:** no blocking I/O or `time.sleep` in async code; SDK callback threads re-enter the loop via `self.enqueue()`; handle `CancelledError` (a `BaseException` on 3.12+) in SDK threads and stream teardown.
- **Dedup & errors:** `_is_duplicate(msg_id)` with an `OrderedDict` LRU (max 1000); never crash the worker — log and continue.
- **Style:** English comments/docstrings, ruff line length 120, full type annotations, `from __future__ import annotations`.

## Where to Look

| Question | Location |
|----------|----------|
| Inbound pipeline | `channel.py` → `handle_inbound` / `_prepare_inbound` / `_process_inbound` / `_finalize_inbound` |
| Group activation | `group_context.py`, `GroupContextConfig` |
| Proactive pushes | `push_routing.py`, `BaseChannel.resolve_push_subject` |
| Media persist / read | `media.py`, `BaseChannel._persist_media` / `load_media_bytes` |
| Rate limits / timeouts | `constraints.py`, `BaseChannel._acquire_rate_slot` |
| Conversation threads | owned by the processor (octop-harness); channel only reports `channel_session_id` |
| Platform specifics | `channels/{kind}.py` or `channels/{kind}/` |
| Config fields | `ChannelConfig.from_dict` + each `{Name}Config` |

Deep dives: [architecture.md](../docs/dev/architecture.md), [data-models.md](../docs/dev/data-models.md), [channel-spec.md](../docs/dev/channel-spec.md), [code-style.md](../docs/dev/code-style.md), [inbound-admission.md](../docs/inbound-admission.md).
