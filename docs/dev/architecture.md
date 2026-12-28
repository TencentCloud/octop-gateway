# Architecture (`octop-gateway`)

Multi-platform IM channel bridge with a unified message abstraction. Working directory and distribution are `octop-gateway`; the import package is `octop_gateway`. Core pattern: a `MessageProcessor` (async generator) feeds events through a `BaseChannel` managed by `ChannelManager`.

## Built-in Channels

| Platform | Channel kind | Transport | Text | Media |
|----------|--------------|-----------|------|-------|
| Discord | `discord` | Gateway WebSocket + REST | ✅ | ✅ |
| 飞书（Lark） | `feishu` | WebSocket + REST | ✅ | ✅ |
| 钉钉 | `dingtalk` | Stream | ✅ | ✅ |
| QQ | `qq` | WebSocket | ✅ | ✅ |
| 企业微信 | `wecom` | Callback + API | ✅ | ✅ |
| 微信 iLink | `weixin` | HTTP long-poll | ✅ | ✅ |
| 元宝 | `yuanbao` | HTTP REST | ✅ | ✅ |
| 小艺 | `xiaoyi` | WebSocket | ✅ | ✅ |
| MQTT | `mqtt` | MQTT | ✅ | ✅ |
| Telegram | `telegram` | Long-polling | ✅ | ✅ |

## Tech Stack

| Layer | Technology |
|-------|-----------|
| Language | Python 3.12+ — `from __future__ import annotations` in every source file |
| Async runtime | `asyncio`; SDK callback threads must re-enter the loop via `self.enqueue()` |
| Data models | Pydantic v2 (`BaseModel`, discriminated unions) |
| HTTP | `aiohttp` (channel HTTP), `httpx` where a platform SDK pulls it in |
| Platform SDKs | `lark-oapi`, `dingtalk-stream`, `discord.py`, `python-telegram-bot`, `wecom-aibot-sdk`, `paho-mqtt`, `websockets`, `python-socketio` |
| Packaging | hatchling; `uv` for local dev (`uv sync --extra dev`) |
| Quality gates | ruff (lint + format, line length 120), mypy strict, pytest + pytest-asyncio |

## Package Layout

```
src/octop_gateway/
├── models.py          # InboundMessage, MessageEvent, ContentPart, ChannelSubject, GroupContext
├── channel.py         # BaseChannel ABC + ChannelConfig + shared inbound pipeline + media flow
├── manager.py         # ChannelManager (queue, workers, session batching, push, add_*_channel)
├── constraints.py     # ChannelConstraints, RateLimiter, ReplyTimeoutGuard, TypingKeepalive
├── group_context.py   # Group activation policy + short-lived passive-chatter buffer
├── push_routing.py    # Proactive (bot-initiated) push metadata helpers
├── media.py           # MediaBackend ABC + FileSystemMediaBackend
├── utils.py           # Debouncer, content helpers
└── channels/          # one module per platform; lazy-loaded via channels/__init__.py
    ├── discord.py  feishu.py  dingtalk.py  wecom.py  mqtt.py
    ├── qq/            # channel.py + stream.py
    ├── telegram/      # channel.py
    ├── weixin/        # api.py + login_qr.py + media.py
    ├── xiaoyi/  yuanbao/
    └── __init__.py    # _CHANNEL_MAP + _CLASS_NAMES + ChannelKind + SUPPORTED_CHANNEL_KINDS
tests/                 # pytest, mirrors src/ (`tests/channels/test_{name}.py` per channel)
examples/              # runnable demos (`{name}_bot.py`, `all_channels.py`, `advanced/`, `backends/`)
```

## Change-Mapping Cheat Sheet

| To change… | Look at… |
|------------|----------|
| Message / content models | `models.py` |
| Shared inbound pipeline, media, throttling | `channel.py` |
| Queueing, worker loops, push, `add_*_channel` | `manager.py` |
| Rate limits, reply timeout, typing keepalive | `constraints.py` |
| Group activation / passive context | `group_context.py` |
| Proactive push routing | `push_routing.py`, `BaseChannel.resolve_push_subject` |
| Storage for inbound / outbound bytes | `media.py` |
| One platform | `channels/{kind}.*` plus registration in `channels/__init__.py` |

## Inbound Pipeline

```
platform SDK / webhook ─► parse_inbound() ─► InboundMessage ─► _preprocess_inbound()
                                                                        │
                                    _persist_media + GroupContextManager.prepare
                                                                        ▼
_prepare_inbound ─► _process_inbound ─► MessageProcessor ─► MessageEvent stream
        ▲                                                               │
        └── _finalize_inbound ◄──────────────────── _send_text / _send_content / _send_media
```

### Two Module Tiers

| Tier | Modules | Rule |
|------|---------|------|
| Core | `models.py`, `channel.py`, `manager.py`, `constraints.py`, `media.py`, `utils.py`, `group_context.py`, `push_routing.py` | Platform-agnostic; must not import any `channels/*` module |
| Channel adapters | `channels/*` | May import core freely; adapters never import each other |

`channels/__init__.py` is the only registration point (`_CHANNEL_MAP`, `_CLASS_NAMES`, `ChannelKind`, guarded by a parity test) and loads every platform SDK lazily, so importing `octop_gateway` never drags in Discord/Telegram/… .

## Media Flow Architecture

```
ChannelManager(media_backend=FileSystemMediaBackend("/tmp/media"))
    │ set_media_backend() before start()
    ▼
BaseChannel._persist_media(msg):                 # inbound auto-persist
    data = self.fetch_remote_media(url)          ← platform auth GET (override)
    backend.save(data, key)                      ← pluggable storage
    part.local_path = key                        ← MediaBackend key

BaseChannel.load_media_bytes(part):              # outbound read (used in _send_media)
    1. part.data       → base64.b64decode(...)            # zero I/O
    2. part.local_path → backend.read(local_path)          # backend REQUIRED
    3. part.url        → fetch_remote_media(url) + cache  # backend optional
```

## Environment (`.env`)

Credentials live in `.env` (git-ignored); the template is `.env.example`:

- `OPENAI_API_KEY`, `OPENAI_BASE_URL`, `OPENAI_MODEL_NAME` — for examples
- `DISCORD_BOT_TOKEN`, `DISCORD_ALLOW_ALL_CHANNELS`, `DISCORD_ALLOWED_CHANNEL_IDS`, `DISCORD_ALLOWED_USER_IDS`, `DISCORD_HTTP_PROXY`, `DISCORD_HTTP_PROXY_AUTH`
- `QQ_APP_ID`, `QQ_TOKEN`, `QQ_SECRET`
- `FEISHU_APP_ID`, `FEISHU_APP_SECRET`
- `DINGTALK_APP_KEY`, `DINGTALK_APP_SECRET`
- `WECOM_BOT_ID`, `WECOM_SECRET`
- `WEIXIN_ACCOUNT_ID`, `WEIXIN_TOKEN`, `WEIXIN_BASE_URL`
- `TELEGRAM_BOT_TOKEN`, `TELEGRAM_HTTP_PROXY`, `TELEGRAM_SHOW_TYPING`
- `MQTT_HOST`, `MQTT_PORT`, `MQTT_USERNAME`, `MQTT_PASSWORD`, …
- `XIAOYI_AK`, `XIAOYI_SK`, `XIAOYI_AGENT_ID`
