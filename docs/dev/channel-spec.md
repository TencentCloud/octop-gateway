# Channel Specification (`octop-gateway`)

## Private navigation links

Hosts can emit `MessageEvent.private_link(label, url)` to link back to an authenticated conversation. Construct the HTTPS URL from trusted application settings and check recipient access in the host. Never turn assistant text into a private link event. The destination must require its usual authentication and authorization.

The gateway drops these events outside direct conversations. It applies the outbound text filter and rate limit before delivery. A changed label or URL is sent only as filtered text. Feishu and Telegram provide native buttons with a text fallback on rejection. Other adapters inherit the text fallback. An adapter with a custom streaming loop must forward the event to `_deliver_private_link` after flushing pending text.

## Channel conventions

Every channel MUST follow these conventions consistently.

1. **Inherit `BaseChannel`** — every channel subclasses it.
2. **Required methods**: `start()`, `stop()`, `_send_text()`, `_send_content()`, `_send_media()`, `parse_inbound()`.
3. **Constructor signature**: `__init__(self, processor, config, *, channel_id=None, tenant_id=None, debounce_seconds=0.0, constraints=None)`.
4. **Config**: `@dataclass` inheriting `ChannelConfig` with platform-specific fields (`app_id`, `secret`, …). `ChannelConfig` provides `channel_id`, `tenant_id`, and `from_dict()`.
5. **Thread safety**: if the platform SDK uses callback threads (`lark-oapi`, `wecom-sdk`, `discord.py`), use `self.enqueue()` — it dispatches via `call_soon_threadsafe` to the main event loop.
6. **Logging**: `logger = logging.getLogger(__name__)`; INFO for lifecycle/messages, DEBUG for protocol details.
7. **Error handling**: never crash the worker — log exceptions and continue.
8. **Deduplication**: implement `_is_duplicate(msg_id)` with an `OrderedDict` LRU (max 1000 entries).
9. **Tests**: each channel needs `tests/channels/test_{name}.py` with mock-based unit tests (no network).
10. **Media URLs**: always handle a `//` prefix (prepend `https:`) and missing schemes.
11. **Throttle hygiene**: inside subclass methods always call the sibling `self._send_*` helpers (never `self.reply_*` / `self.push_*`); the public entry points already acquire one rate-limit slot per user-visible message.
12. **Inbound template**: do not override `handle_inbound`; use `_preprocess_inbound` for platform normalization/decryption and `_process_inbound` for custom delivery protocols, so media, subject tracking, and group-context policy always run exactly once.

## Connection Model

Most channels use **persistent connections** (WebSocket / stream / long-poll):

| Platform | SDK / Protocol |
|----------|----------------|
| Discord | `discord.py` — Gateway WebSocket |
| QQ | `websockets` — QQ Gateway WebSocket |
| Feishu | `lark_oapi.ws.Client` — Lark WebSocket long connection |
| DingTalk | `dingtalk-stream` — DingTalk Stream SDK |
| WeCom | `wecom_aibot_sdk.WSClient` — WeCom WebSocket |
| Weixin | HTTP long-poll / iLink bot API |
| Xiaoyi | WebSocket (primary + backup connections) |
| MQTT | `paho-mqtt` — broker subscribe/publish |
| Telegram | `python-telegram-bot` long-polling updater |
| Yuanbao | HTTP REST API (inbound via webhook/callback enqueue) |

## `channel_session_id` Convention

`InboundMessage.channel_session_id` represents the **platform connection session**, NOT the user identity.

- Set `self._connection_session: str | None = None` in `__init__`.
- Assign it when the connection is established (READY event, authenticated callback, …). QQ derives it per event via `_resolve_session_from_event()`.
- Fallback: `"{channel_id}-unconnected"` if not yet connected.
- This session changes on every reconnect — it is NOT persistent across restarts.

**Conversation thread management is the processor's responsibility** (via `thread_id` in octop-harness), NOT the channel's. The channel only reports platform facts.

## MediaBackend & Media Flow

A single `MediaBackend` instance is the only file-I/O contract. All bytes — inbound persistence and outbound sends — flow through it.

**Default backend:** when `ChannelManager` is constructed without `media_backend=`, `start()` installs `FileSystemMediaBackend("/")` and propagates it to every channel. This is intentional: storage keys are namespaced (`{channel_type}/{channel_id}/…`), so callers can treat `/` as a transparent root and share the same backend with octop-harness examples (agent tool `file://` paths that already sit under that root reuse their key without copying). Override with an explicit root (e.g. `FileSystemMediaBackend("/tmp/octop-gateway/media")`) when you want filesystem isolation.

```python
class {Name}Channel(BaseChannel):
    async def fetch_remote_media(self, url: str) -> tuple[bytes, str]:
        """Override only if the platform's media URLs need auth headers."""
        token = await self._refresh_token()
        http = await self._ensure_http()
        async with http.get(url, headers={"Authorization": f"Bearer {token}"}) as r:
            r.raise_for_status()
            return await r.read(), r.content_type

    async def _send_media(self, subject: ChannelSubject, media: ContentPart) -> None:
        """Read bytes through MediaBackend, then upload to the platform."""
        data, mime = await self.load_media_bytes(media)        # ← MediaBackend
        platform_id = await self._upload_to_platform(data, mime)  # private helper
        await self._send_with_platform_id(subject, platform_id)
```

Rules:

- `fetch_remote_media` defaults to a plain HTTP GET via `self._ensure_http()`. Override only when the platform's URLs require auth.
- `load_media_bytes` is the **only** way channels read file bytes for outbound. Priority: `part.data` → `part.local_path` → `part.url`. A `local_path` set without a configured `MediaBackend` is a misconfiguration and raises `RuntimeError` — never silently fall through to the URL.
- `_persist_media` (called by `handle_inbound`) writes inbound media to the backend via `fetch_remote_media` and stamps `part.local_path` with the key.
- Platform upload helpers are channel-private (`_upload_image_to_feishu`, `_upload_to_dingtalk`, …). Their signatures match the platform API; there is no shared upload abstraction because every platform's upload protocol diverges (multipart vs URL pass-through, image_key vs media_id, …).

## Outbound API: reply / push / _send

`BaseChannel` exposes three layers. Pick the right one based on **who is calling**, not on what is being sent.

| Layer | Methods | Caller / context | Throttling |
|-------|---------|------------------|------------|
| **Public reply** | `reply_text(subject, text)` / `reply_content(subject, parts)` / `reply_media(subject, media)` | Inbound flow (`handle_inbound` and the constraint hooks). Routing is fully determined by `subject` (`subject_id` + `metadata`). | Each call acquires **exactly one** rate-limit slot before delegating to `_send_*`. |
| **Public push** | `push_text(subject, text)` / `push_message(subject, parts)` | Bot-initiated (scheduled jobs, webhooks, admin pushes). Also exposed as `ChannelManager.push_text` / `push_content`. | Each call acquires one slot, then calls `_send_text` / `_send_content` directly (no nested re-acquire). |
| **Platform primitives** | `_send_text(subject, text)` / `_send_content(subject, parts)` / `_send_media(subject, media)` (abstract) | Subclasses implement these — the only place that talks to the platform SDK / HTTP. | Never acquire here. The public layer owns the throttle. |

**Throttle hygiene** (the rule that makes one-call-one-acquire work):

> Inside any subclass method, call `self._send_*`, never `self.reply_*` or `self.push_*`.

If `_send_content` fans out to `_send_text` per part, or `_send_media` falls back to `_send_text`, the public reply / push call still consumes a single rate-limit slot. Calling `self.reply_text` from inside a subclass would acquire a second slot for the same logical user-visible message and under heavy load could deadlock against itself.

`ChannelManager` keeps the same shape: `manager.push_text(channel_id, subject, …)` forwards to `channel.push_text(subject, ...)`, which routes through the same `_acquire_rate_slot` → `_send_text` path.

## `_send_media()` Requirement

Every channel MUST implement `_send_media()`. Three patterns are valid; pick the one matching the platform's protocol.

**1. Native bytes upload** (feishu, dingtalk, discord, qq c2c/group, telegram)

```python
async def _send_media(self, subject: ChannelSubject, media: ContentPart) -> None:
    try:
        data, mime = await self.load_media_bytes(media)  # MediaBackend
        platform_id = await self._upload_to_platform(data, mime)
        await self._send_with_platform_id(subject, platform_id)
    except Exception:
        # On failure, fall back to text so the message is not silently dropped
        url = self._get_media_url(media)
        label = self._get_media_label(media)
        if url:
            await self._send_text(subject, f"[Attachment: {url}]")
        elif getattr(media, "data", None) or getattr(media, "local_path", None):
            await self._send_text(subject, f"[{label} (local upload failed)]")
```

**2. URL-only protocol** (qq guild, yuanbao, mqtt) — must emit a clear text marker when only inline bytes (`data` / `local_path`) are present, never silently drop the part:

```python
url = self._get_media_url(media)
if url:
    # post URL to platform
    ...
elif getattr(media, "data", None) or getattr(media, "local_path", None):
    label = self._get_media_label(media)
    await self._send_text(subject, f"[{label} (local file, not deliverable on <Platform>)]")
```

Or, if the protocol can carry inline data URLs (Socket.IO etc.):

```python
has_inline = bool(getattr(media, "data", None) or getattr(media, "local_path", None))
if not url and has_inline:
    raw, mime = await self.load_media_bytes(media)  # handles data + local_path
    url = f"data:{mime};base64,{base64.b64encode(raw).decode()}"
```

**3. Pure text fallback** (weixin, wecom — protocol has no media support)

```python
url = self._get_media_url(media)
label = self._get_media_label(media)
if url:
    await self._send_text(subject, f"[{label}: {url}]")
elif getattr(media, "data", None) or getattr(media, "local_path", None):
    await self._send_text(subject, f"[{label} (local file, not deliverable on <Platform>)]")
```

**Hard rule**: never `return` silently when `data` or `local_path` is present — always emit a visible marker so loss of media is observable upstream.

### Local-Image Support Matrix

| Channel | Inbound URL | C2C/group bytes | Guild/DM bytes | Local-only fallback |
|---------|-------------|-----------------|----------------|---------------------|
| feishu  | Bearer-auth | ✅ multipart upload | ✅ same  | text marker on error |
| dingtalk | downloadCode + Bearer | ✅ OAPI media/upload | n/a | text marker on error |
| discord | public CDN | ✅ `discord.File` upload | ✅ same | text marker on error |
| qq | QQBot OAuth | ✅ base64 `file_data` | ⚠ guild requires public URL | text marker for guild-only |
| telegram | public CDN | ✅ `send_photo` / document upload | ✅ same | text marker on error |
| yuanbao | Bearer | URL-only protocol | n/a | text marker |
| mqtt | n/a | URL in payload | n/a | text marker |
| weixin  | bot-token | no media support | n/a | text marker |
| wecom   | none | no media support | n/a | text marker |
| xiaoyi | platform auth | per platform API | n/a | text marker |

### Typing Indicator Support Matrix

While the processor is still working, `BaseChannel.handle_inbound` runs a `TypingKeepalive` loop that calls `_send_typing_indicator` every `typing_keepalive_interval` seconds. Channels with a real platform API override this method; the rest leave the inherited no-op.

| Channel | Native API | `_send_typing_indicator` | Default keepalive interval |
|---------|------------|--------------------------|----------------------------|
| weixin   | `ilink/bot/sendtyping` | ✅ POST with bot token | 5.0 s |
| discord  | `Channel.typing()` | ✅ | 8.0 s |
| telegram | `sendChatAction(typing)` | ✅ | 4.0 s (when `show_typing=True`) |
| qq       | none | ❌ no-op | 0 (disabled) |
| dingtalk | none | ❌ no-op | 0 |
| feishu   | Typing emoji on the user message. The reply card opens with the first visible text | ❌ no-op | 0 |
| wecom    | "thinking bubble" via stream replies | ❌ no-op (covered by the stream override) | 0 |
| yuanbao  | none | ❌ no-op | 0 |
| mqtt / xiaoyi | none | ❌ no-op | 0 |

**Convention**: a channel enables typing keepalive by setting `typing_keepalive_interval > 0` in `_default_constraints()` AND overriding `_send_typing_indicator`. Setting only the interval makes the loop run but call a no-op (wasted work). Setting only the override without an interval means the keepalive never fires.

## ChannelConstraints

Each channel SHOULD override `_default_constraints()` with platform-specific defaults:

```python
def _default_constraints(self) -> ChannelConstraints:
    return ChannelConstraints(
        send_rate_limit=(20, 60.0),  # Platform rate limit
        reply_timeout=180,  # Platform reply window (seconds, 0=no timeout)
        timeout_strategy="placeholder",  # "placeholder" | "none"
        show_thinking=False,  # Whether to show <think> blocks
        show_tool_hints=True,  # Whether to show tool activity
    )
```

`timeout_strategy` takes only two values:

- **"placeholder"** — when `reply_timeout * 0.8` elapses without a real reply, `BaseChannel` sends one message picked from `placeholder_texts` (e.g. "⏳ thinking..."). Streaming channels (WeCom) handle this in their own override by emitting the placeholder via `reply_stream(finish=False)` before the first real token.
- **"none"** — disable the timeout fallback entirely. Use this on platforms with no hard reply deadline.

## Streaming Channel Overrides

Channels whose protocol pushes partial updates of *the same logical user-visible message* override `_process_inbound` (WeCom `reply_stream`, QQ stream, Xiaoyi) or `_preprocess_inbound` (Weixin) while keeping the shared `_prepare_inbound` / `_finalize_inbound` lifecycle intact. Streaming channels must:

1. Acquire **exactly one** rate-limit slot before the stream loop starts. Subsequent partial updates are not separate sends; do not re-acquire. Coalesce rapid token deltas (~150ms interval after an immediate first chunk) so per-frame RTTs do not bottleneck generation, and flush on `finish=True`.
2. When `timeout_strategy == "placeholder"` and `reply_timeout > 0`, wrap the *first* processor event in a bounded wait. On timeout, emit the placeholder via the stream API and continue waiting for the real event (do NOT cancel the underlying processor — use `asyncio.wait` rather than `asyncio.wait_for`).
3. Use `self._constraints.placeholder_text` for terminating error chunks so manager-level overrides (`manager.set_constraints(placeholder_texts=...)`) take effect.
4. **Close open streams on approval / early exit:** When a protocol shares one callback `req_id` between progressive stream frames and native cards (e.g. WeCom `reply_stream` + `template_card`), pausing for `send_approval_card` or cancelling the turn MUST stop pending throttled updates and finish the open stream (`finish=True`, then push the card via `send_message` — WeCom WebSocket `aibot_respond_msg` does not support `stream_with_template_card`) on that original callback frame — otherwise the client keeps its "breathing" indicator alive even after the post-approval proactive reply arrives.

## Native Approval Cards & Callback Routing

Channels with interactive buttons implement `approval_card()`, `send_approval_card()`, and `replace_approval_card()` on `BaseChannel` (`approval.py`); channels without cards automatically fall back to numbered plain text via `request_approval()`.

- **Never reuse interaction/card callback IDs as message `msg_id`:** Platforms like QQ reject passive replies anchored to an interaction ID. Carry the original inbound `msg_id` in button payload metadata (or fall back to proactive push when absent/expired), and never persist ephemeral passive-reply fields (`_frame`, `response_url`, `context_token`) into durable push metadata (`push_routing.py`).
- **`CancelledError` in SDK threads:** In Python 3.12+, `asyncio.CancelledError` inherits from `BaseException`, not `Exception`. Background SDK WebSocket threads (e.g. `lark-oapi`, `wecom-aibot-sdk`) and stream teardown `finally` blocks must explicitly handle `CancelledError` so reconnects/shutdowns do not leak uncaught thread tracebacks.

## Debounce Key

`get_debounce_key()` returns `channel_subject.subject_id` (inherited from `BaseChannel`) for per-user message serialization. Override only if the platform requires different batching logic (e.g. per-group).

## `parse_inbound()` Specification

`parse_inbound()` MUST return a complete `InboundMessage`:

```python
def parse_inbound(self, raw_payload: Any) -> InboundMessage:
    # ... parse platform payload ...

    return InboundMessage(
        channel_id=self.channel_id,  # UUID instance ID (auto-generated)
        channel_type=self.channel_type,  # "qq", "feishu", "dingtalk", ...
        tenant_id=self._tenant_id,  # Optional tenant identifier (config or kwarg)
        channel_subject=ChannelSubject(  # Reply / conversation target
            subject_id=open_id,  # User id for DMs, conversation id for groups
            display_name=name,
            chat_type="direct",  # or "group"
            metadata={  # Routing extras for _send_* implementations
                "msg_id": msg_id,
                "to_handle": reply_destination,
                # ... platform-specific fields
            },
        ),
        channel_session_id=self._connection_session,  # Platform connection session
        content=content_parts,  # [TextContent, ImageContent, ...]
        metadata={  # Platform-specific routing info (copy of subject.metadata)
            "event_type": ...,
            "msg_id": ...,
            "to_handle": ...,
            # Group adapters also set sender_id / sender_name here
        },
    )
```

**Important**: do NOT set `sender_id` on `InboundMessage` — it has been removed. Identify the target via `channel_subject.subject_id`; keep the group author in `metadata.sender_id` / `metadata.sender_name`.

## Adding a New Channel

Use an existing channel as the template (Feishu/DingTalk for SDK callbacks, MQTT for pub/sub, Telegram for bot polling).

1. Create `src/octop_gateway/channels/{name}.py` (or `channels/{name}/` if large).
2. Define `{Name}Config(ChannelConfig)` with platform-specific fields; the `ChannelConfig` base provides `channel_id`, `tenant_id`, and `from_dict()`.
3. Define `{Name}Channel(BaseChannel)` implementing:
   - `start()` / `stop()` — connect / disconnect
   - `_send_text()`, `_send_content()`, `_send_media()` — outbound primitives (use `await self.load_media_bytes(part)` for bytes; call sibling `_send_*` helpers from inside, never `reply_*` / `push_*`)
   - `parse_inbound()` — returns `InboundMessage` with `channel_id`, `channel_type`, `tenant_id`, `channel_subject`, and `channel_session_id`
   - Override `fetch_remote_media(url)` if platform media URLs need auth
   - Set `self._connection_session` on the platform connect/ready event
4. Register in `src/octop_gateway/channels/__init__.py` (`_CHANNEL_MAP` + `_CLASS_NAMES`, and `ChannelKind`).
5. Add to the `src/octop_gateway/__init__.py` exports.
6. Add an `add_{name}_channel()` convenience method to `ChannelManager` in `manager.py`.
7. Create `tests/channels/test_{name}.py` — mock-based, no network.
8. Create `examples/{name}_bot.py`.
9. Update the `README_CN.md` channel list.

**Verify:** `pytest tests/channels/test_{name}.py` → `make test` → `make lint`.
