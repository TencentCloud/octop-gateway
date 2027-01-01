"""Utility functions for content inspection, merging, and debouncing."""

from __future__ import annotations

import asyncio
import logging
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any

from octop_gateway.models import (
    AudioContent,
    ContentPart,
    ContentType,
    FileContent,
    ImageContent,
    InboundMessage,
    TextContent,
    VideoContent,
)

logger = logging.getLogger(__name__)
STREAM_CLOSE_TIMEOUT = 5.0


async def close_event_stream(stream: AsyncIterator[Any]) -> None:
    """Run an event producer's finalizers without waiting for another event.

    ERROR is terminal. Explicit close preserves host cleanup when the consumer
    stops at ERROR; a stalled finalizer is cancelled after five seconds. The
    caller must release local running/typing state in its own finally block.
    Iterators without an optional ``aclose`` need no explicit close.
    """
    close = getattr(stream, "aclose", None)
    if close is None:
        return
    try:
        async with asyncio.timeout(STREAM_CLOSE_TIMEOUT):
            await close()
    except TimeoutError:
        logger.warning("Event stream cleanup timed out")
    except Exception:
        logger.exception("Event stream cleanup failed")


_MEDIA_TYPES = frozenset({ContentType.IMAGE, ContentType.VIDEO, ContentType.AUDIO, ContentType.FILE})


# ---------------------------------------------------------------------------
# Content inspection helpers
# ---------------------------------------------------------------------------


def has_text(parts: list[ContentPart]) -> bool:
    """Return True if any part contains non-empty text."""
    return any(isinstance(p, TextContent) and p.text.strip() for p in parts)


def has_media(parts: list[ContentPart]) -> bool:
    """Return True if any part is a media type (image/video/audio/file)."""
    return any(p.type in _MEDIA_TYPES for p in parts)


def extract_text(parts: list[ContentPart]) -> str:
    """Concatenate all text content parts into a single string."""
    texts: list[str] = []
    for p in parts:
        if isinstance(p, TextContent) and p.text:
            texts.append(p.text)
    return "\n".join(texts)


def extract_media(parts: list[ContentPart]) -> list[ContentPart]:
    """Extract all media (non-text) content parts."""
    return [p for p in parts if p.type in _MEDIA_TYPES]


def get_media_url(part: ContentPart) -> str | None:
    """Get the URL from a media content part, or None for text."""
    if isinstance(part, ImageContent | VideoContent | AudioContent | FileContent):
        return part.url
    return None


# ---------------------------------------------------------------------------
# Message merging
# ---------------------------------------------------------------------------


def merge_messages(messages: list[InboundMessage]) -> InboundMessage:
    """Merge multiple inbound messages (same session) into one.

    Concatenates content parts, uses the first message's metadata as base,
    keeps the earliest timestamp.
    """
    if not messages:
        raise ValueError("Cannot merge empty message list")
    if len(messages) == 1:
        return messages[0]

    merged_content: list[ContentPart] = []
    merged_meta: dict[str, Any] = dict(messages[0].metadata)
    earliest_ts = messages[0].timestamp
    allowed_tools: set[str] | None = None

    for msg in messages:
        if msg.allowed_tools is not None:
            allowed_tools = (
                set(msg.allowed_tools) if allowed_tools is None else allowed_tools.intersection(msg.allowed_tools)
            )
        merged_content.extend(msg.content)
        earliest_ts = min(earliest_ts, msg.timestamp)
        # Merge metadata (later messages may add keys)
        for k, v in msg.metadata.items():
            if k not in merged_meta:
                merged_meta[k] = v

    return messages[0].model_copy(
        update={
            "content": merged_content,
            "metadata": merged_meta,
            "timestamp": earliest_ts,
            "allowed_tools": sorted(allowed_tools) if allowed_tools is not None else None,
        }
    )


# ---------------------------------------------------------------------------
# Debouncer
# ---------------------------------------------------------------------------


class Debouncer:
    """Async debouncer: collects items under a key, flushes after delay.

    When items arrive for the same key within `delay` seconds, they are
    batched together. When the delay expires (or flush is called explicitly),
    the callback receives all accumulated items.
    """

    def __init__(
        self,
        delay: float,
        callback: Callable[[str, list[Any]], Awaitable[None]],
    ) -> None:
        self._delay = delay
        self._callback = callback
        self._buffers: dict[str, list[Any]] = {}
        self._timers: dict[str, asyncio.Task[None]] = {}

    async def add(self, key: str, item: Any) -> None:
        """Add an item to the debounce buffer for the given key."""
        self._buffers.setdefault(key, []).append(item)

        # Cancel existing timer and restart
        old_timer = self._timers.pop(key, None)
        if old_timer and not old_timer.done():
            old_timer.cancel()

        self._timers[key] = asyncio.create_task(self._delayed_flush(key))

    async def _delayed_flush(self, key: str) -> None:
        """Wait for delay then flush the buffer."""
        await asyncio.sleep(self._delay)
        await self.flush(key)

    async def flush(self, key: str) -> None:
        """Immediately flush all items for the given key."""
        items = self._buffers.pop(key, [])
        timer = self._timers.pop(key, None)
        if timer and not timer.done():
            timer.cancel()
        if items:
            try:
                await self._callback(key, items)
            except Exception:  # pylint: disable=broad-except
                # The callback is supplied by the host; isolate failures by debounce key.
                logger.exception("Debouncer callback failed for key=%s", key)

    async def flush_all(self) -> None:
        """Flush all pending buffers immediately."""
        keys = list(self._buffers.keys())
        for key in keys:
            await self.flush(key)

    @property
    def pending_keys(self) -> list[str]:
        """Return list of keys with pending items."""
        return [k for k, v in self._buffers.items() if v]


_FENCE_MARKER_RE = re.compile(r"^(`{3,}|~{3,})")


def split_markdown_chunks(text: str, limit: int) -> list[str]:
    """Split *text* into chunks up to *limit* chars while balancing code fences."""
    if not text:
        return []
    if limit <= 0 or len(text) <= limit:
        return [text]

    chunks: list[str] = []
    remaining = text
    open_fence: str | None = None
    close_marker = ""

    while remaining:
        prefix = f"{open_fence}\n" if open_fence else ""
        close_overhead = len(close_marker) + 1 if open_fence else 0
        budget = limit - len(prefix) - close_overhead
        if budget < 32:
            budget = max(16, limit - len(prefix))

        if len(remaining) <= limit - len(prefix):
            chunk_body = remaining
            remaining = ""
        else:
            window = remaining[:budget]
            cut = window.rfind("\n")
            if cut < budget // 3:
                cut = window.rfind(" ")
            if cut <= 0:
                cut = budget
            chunk_body = remaining[:cut]
            remaining = remaining[cut:].lstrip("\n")

        for line in chunk_body.splitlines():
            match = _FENCE_MARKER_RE.match(line.strip())
            if match:
                marker = match.group(1)
                if open_fence is None:
                    open_fence = line.strip()
                    close_marker = marker
                elif marker.startswith(close_marker) and line.strip() == marker:
                    open_fence = None

        full_chunk = f"{prefix}{chunk_body}"
        if open_fence and remaining:
            full_chunk = f"{full_chunk}\n{close_marker}"
        chunks.append(full_chunk)

    return chunks


# ---------------------------------------------------------------------------
# Plain-text group @mention stripping (WeCom / DingTalk / Yuanbao)
# ---------------------------------------------------------------------------

_LEADING_AT_MENTION_RE = re.compile(r"^[^\S\n]*@[^\s]+(?:\s+|$)")


def strip_at_mention(text: str, *, bot_name: str = "") -> str:
    """Strip a bot's plain-text ``@mention`` from group message text.

    Used by platforms whose group callbacks deliver plain text like
    ``"@BotName hello"`` (or ``"@BotName\\u2005hello"``) without structured
    mention metadata.

    - When ``bot_name`` is configured, removes every ``@<bot_name>`` occurrence
      (case-insensitive, supporting spaces in the name and mid/trailing mentions)
      without touching other ``@mentions`` or email addresses.
    - When ``bot_name`` is empty, removes only the leading ``@token`` and its
      trailing separator (space, tab, ``\\u2005``, ``\\u00a0``, or newline),
      preserving any subsequent ``@mentions`` in the message.
    """
    if not text:
        return text

    target = bot_name.strip().lstrip("@")
    if target:
        pattern = re.compile(
            rf"(?<![\w.])@{re.escape(target)}(?=[\s,\uFF0C:\uFF1A;\uFF1B!\uFF01?\uFF1F]|$)[^\S\n]*[,\uFF0C]?[^\S\n]*",
            re.IGNORECASE,
        )
        cleaned = pattern.sub("", text)
        if cleaned == text:
            return text
        cleaned = re.sub(r"[^\S\n]{2,}", " ", cleaned)
        cleaned = re.sub(r"[^\S\n]+\n", "\n", cleaned)
        cleaned = re.sub(r"\n[^\S\n]+", "\n", cleaned)
        return cleaned.strip()

    match = _LEADING_AT_MENTION_RE.match(text)
    if match is None:
        return text
    return text[match.end() :]


def strip_at_mention_from_parts(
    parts: list[ContentPart],
    *,
    bot_name: str = "",
) -> list[ContentPart]:
    """Strip plain-text bot ``@mention`` from inbound ``ContentPart`` items.

    When ``bot_name`` is empty, only the first non-empty ``TextContent`` has its
    leading ``@mention`` stripped; when ``bot_name`` is configured, every
    ``TextContent`` is checked.
    """
    if not parts:
        return parts

    target = bot_name.strip().lstrip("@")
    updated: list[ContentPart] = []
    stripped_leading = False

    for part in parts:
        if isinstance(part, TextContent) and part.text and (target or not stripped_leading):
            cleaned = strip_at_mention(part.text, bot_name=target)
            stripped_leading = True
            if cleaned:
                updated.append(TextContent(text=cleaned) if cleaned != part.text else part)
            continue
        updated.append(part)

    if not updated:
        updated.append(TextContent(text=""))
    return updated
