# Data Models (`octop-gateway`)

## InboundMessage

Normalized message from user to bot (parsed from the platform-native format by `parse_inbound()`).

| Field | Meaning |
|-------|---------|
| `channel_id` | UUID instance ID (auto-generated) |
| `channel_type` | `"qq"`, `"feishu"`, `"dingtalk"`, … |
| `tenant_id` | Optional tenant identifier |
| `channel_subject` | Reply / conversation target (see below) |
| `channel_session_id` | Platform connection session (NOT user identity) |
| `content` | `list[ContentPart]` — text, image, video, audio, file |
| `group_context` | `GroupContext | None` — short-lived passive group chatter |
| `metadata` | Platform-specific routing info (`msg_id`, `to_handle`, `sender_id`, …) |
| `timestamp` | Message timestamp (default `time.time()`) |

**`channel_subject` semantics — read this before touching group support.** `channel_subject` is the **reply/conversation target**: a user for direct messages, the **conversation ID** for group messages. The individual author of a group message stays in `metadata.sender_id` / `metadata.sender_name` so every member of the group shares one thread without losing attribution. The legacy `sender_id` field is gone — do not reintroduce it.

## ChannelSubject

Known subject that has interacted with a channel. Used for proactive push and as the unified routing handle for all outbound operations.

```python
@dataclass
class ChannelSubject:
    subject_id: str  # Unique identifier (openid, user_id, conversation id, …)
    first_seen: float | None = None
    last_seen: float | None = None
    display_name: str = ""
    chat_type: str = ""  # "direct", "group", etc.
    metadata: dict[str, Any] = {}  # Platform-specific routing extras
```

`metadata` carries the routing context extracted from the last inbound message (e.g. `msg_id`, `webhook_url`, `chat_id`). The channel updates it on every inbound message so it always holds the most recent routing context. Proactive pushes go through `push_routing.py`, which strips turn-scoped keys before sending.

## ContentPart Types

Unified content type system using Pydantic discriminated unions:

| Type | Class | Fields |
|------|-------|--------|
| `text` | `TextContent` | `text` |
| `image` | `ImageContent` | `url`, `alt_text`, `width`, `height`, `size`, `mime_type`, `local_path`, `data` |
| `video` | `VideoContent` | `url`, `duration`, `thumbnail_url`, `size`, `mime_type`, `local_path`, `data` |
| `audio` | `AudioContent` | `url`, `duration`, `size`, `mime_type`, `local_path`, `data` |
| `file` | `FileContent` | `url`, `filename`, `size`, `mime_type`, `local_path`, `data` |

Each media part carries up to three byte sources, in priority order (highest first):

| Field | Type | Description |
|-------|------|-------------|
| `data` | `str` (base64) | Agent already holds bytes in memory — most efficient path |
| `local_path` | `str` | MediaBackend key (not a filesystem path) — requires a configured backend |
| `url` | `str` | External URL — fetched via `fetch_remote_media()` |

## MessageEvent

Event emitted by the message processor back to the channel for delivery.

```python
class MessageEvent(BaseModel):
    type: MessageEventType  # MESSAGE, DELTA, THINKING, THINKING_DELTA, FLUSH, TYPING, TOOL_START, TOOL_END, ERROR, COMPLETED
    content: list[ContentPart]
    metadata: dict[str, Any] = {}
    error: str | None = None
```

Factory methods: `MessageEvent.text()`, `.delta()`, `.thinking()`, `.thinking_delta()`, `.flush()`, `.typing()`, `.tool_start()`, `.tool_end()`, `.completed()`, `.error_event()`.

## GroupContext

Structured, short-lived group context attached to the triggering message (`group_context.py` owns the policy):

```python
class GroupContext(BaseModel):
    conversation_id: str
    visibility: str          # how much the platform exposes to the bot
    activation: str          # when the bot replies
    messages: list[GroupContextMessage] = []
    capability_degraded: bool = False
```

`GroupContextConfig` (per-channel, serializable, with per-group overrides) separates two orthogonal ideas: **visibility** (what the platform lets the bot see) and **activation** (when the bot actually starts an agent turn). Non-triggering group messages are buffered as passive context and never enter the durable conversation thread.
