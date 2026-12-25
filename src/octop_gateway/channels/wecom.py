"""WeCom (Enterprise WeChat) channel: WebSocket long connection via aibot SDK.

Uses wecom-aibot-sdk (pip install wecom-aibot-sdk) for:
- WebSocket bidirectional messaging (no public URL needed)
- Stream reply support (thinking bubble + progressive output)
- Media send/receive

Connection is initiated by the client to WeChat Work servers.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import mimetypes
import re
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Literal

import aiohttp

from octop_gateway.channel import BaseChannel, ChannelConfig, MessageProcessor
from octop_gateway.constraints import ChannelConstraints, tool_hint_message
from octop_gateway.models import (
    AudioContent,
    ChannelSubject,
    ContentPart,
    FileContent,
    ImageContent,
    InboundMessage,
    MessageEvent,
    MessageEventType,
    TextContent,
    VideoContent,
)
from octop_gateway.push_routing import alias_subject_fields
from octop_gateway.utils import close_event_stream, split_markdown_chunks, strip_at_mention_from_parts

logger = logging.getLogger(__name__)

# Stream reply timeout
_STREAM_REPLY_TIMEOUT = 10
_STREAM_UPDATE_INTERVAL = 0.15


def _stream_key(frame: object) -> str:
    """Identity of one WeCom callback reply slot.

    Stream updates and the approval card share this slot. Closing the stream
    has to use the same key the card will see.
    """
    if isinstance(frame, dict):
        headers = frame.get("headers")
        if isinstance(headers, dict):
            req_id = headers.get("req_id")
            if req_id:
                return str(req_id)
    return f"id:{id(frame)}"


@dataclass
class WeComConfig(ChannelConfig):
    """Configuration for WeCom AI Bot channel.

    Uses wecom-aibot-sdk WebSocket connection (not HTTP callback).

    Attributes:
        bot_id: AI Bot ID from WeCom admin console.
        secret: Bot secret for authentication.
        ws_url: Optional custom WebSocket URL (leave empty for default).
        bot_name: Optional bot display name for exact ``@mention`` stripping in
            group chats (supports names with spaces and mid/trailing mentions).
            When omitted, group messages strip the leading ``@token``.
        channel_id: Optional explicit channel ID; auto-generated UUID if omitted.
        tenant_id: Optional tenant identifier for multi-tenant deployments.
    """

    bot_id: str = ""
    secret: str = ""
    ws_url: str = ""
    bot_name: str = ""

    required_credentials = ("bot_id", "secret")


# Octop's channel form stores the custom address as websocket_url.
WeComConfig.field_aliases = {"websocket_url": "ws_url"}  # type: ignore[attr-defined]


class WeComChannel(BaseChannel):
    """WeCom channel using wecom-aibot-sdk WebSocket.

    No public URL needed — connects to WeCom servers via WebSocket.
    Supports stream reply (progressive output with thinking bubble).
    """

    channel_type = "wecom"

    def __init__(
        self,
        processor: MessageProcessor,
        *,
        config: WeComConfig,
        channel_id: str | None = None,
        tenant_id: str | None = None,
        debounce_seconds: float = 0.0,
        constraints: ChannelConstraints | None = None,
    ) -> None:
        super().__init__(
            processor,
            channel_id=channel_id,
            tenant_id=tenant_id,
            debounce_seconds=debounce_seconds,
            constraints=constraints,
            config=config,
        )
        self._config = config
        self._ws_client: Any = None
        self._connected = False
        self._running = False
        # WebSocket connection session ID (generated on each connect/reconnect)
        self._ws_session_id: str | None = None
        self._seen_messages: OrderedDict[str, None] = OrderedDict()
        # Unfinished reply_stream bubbles, keyed by callback req_id. An approval
        # card on the same frame must close the bubble or WeCom keeps breathing.
        self._open_streams: dict[str, dict[str, Any]] = {}
        self._open_stream_by_subject: dict[str, str] = {}
        self._closed_streams: set[str] = set()
        self._stream_holds: set[str] = set()
        self._stream_drains: dict[str, asyncio.Task[None]] = {}
        self._proactive_tool_hint_at: dict[str, float] = {}

    def _is_duplicate(self, msg_id: str) -> bool:
        """Check and record WeCom msgid for deduplication."""
        if not msg_id:
            return False
        if msg_id in self._seen_messages:
            self._seen_messages.move_to_end(msg_id)
            self.dropped_duplicate += 1
            return True
        self._seen_messages[msg_id] = None
        while len(self._seen_messages) > 1000:
            self._seen_messages.popitem(last=False)
        return False

    def _note_inbound_frame(
        self,
        frame: object,
        *,
        chat_id: str = "",
        subject_ids: tuple[str, ...] = (),
    ) -> None:
        key = _stream_key(frame)
        self._open_streams[key] = {
            "stream_id": "",
            "content": "",
            "frame": frame,
            "chat_id": chat_id,
        }
        for subject_id in subject_ids:
            if subject_id:
                self._open_stream_by_subject[subject_id] = key

    def _note_stream(
        self,
        frame: object,
        stream_id: str,
        content: str,
        *,
        finish: bool,
        subject_ids: tuple[str, ...] = (),
    ) -> None:
        key = _stream_key(frame)
        if finish:
            self._mark_stream_closed(key)
            return
        existing = self._open_streams.get(key)
        chat_id = str(existing.get("chat_id") or "") if existing else ""
        self._open_streams[key] = {
            "stream_id": stream_id,
            "content": content,
            "frame": frame,
            "chat_id": chat_id,
        }
        for subject_id in subject_ids:
            if subject_id:
                self._open_stream_by_subject[subject_id] = key

    def _lookup_open_stream(self, subject: ChannelSubject) -> tuple[str, dict[str, Any]] | None:
        """Find the breathing bubble for this chat.

        The approval card is sent from the saved session, which does not keep
        the callback frame. The live stream is indexed by that frame and by
        the chat's subject id.
        """
        meta = subject.metadata or {}
        frame = meta.get("_frame")
        if frame is not None:
            key = _stream_key(frame)
            found = self._open_streams.get(key)
            if found is not None:
                return key, found
        ids = [subject.subject_id]
        for name in ("chat_id", "sender_id", "to_handle"):
            value = meta.get(name)
            if value:
                ids.append(str(value))
        seen: set[str] = set()
        for subject_id in ids:
            if not subject_id or subject_id in seen:
                continue
            seen.add(subject_id)
            key = self._open_stream_by_subject.get(subject_id, "")
            found = self._open_streams.get(key) if key else None
            if found is not None:
                return key, found
        return None

    def _mark_stream_closed(self, key: str) -> None:
        self._open_streams.pop(key, None)
        self._closed_streams.add(key)
        if len(self._closed_streams) > 64:
            self._closed_streams.pop()
        stale = [sid for sid, mapped in self._open_stream_by_subject.items() if mapped == key]
        for sid in stale:
            self._open_stream_by_subject.pop(sid, None)

    def _release_stream(self, key: str) -> None:
        self._closed_streams.discard(key)
        self._open_streams.pop(key, None)
        self._stream_holds.discard(key)
        self._stream_drains.pop(key, None)
        stale = [sid for sid, mapped in self._open_stream_by_subject.items() if mapped == key]
        for sid in stale:
            self._open_stream_by_subject.pop(sid, None)

    async def _stop_stream_drain(self, key: str) -> None:
        """Wait out an in-flight stream update before closing that bubble."""
        task = self._stream_drains.get(key)
        if task is None or task.done():
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    def _default_constraints(self) -> ChannelConstraints:
        return ChannelConstraints(
            reply_timeout=10.0,
            timeout_strategy="placeholder",
            send_rate_limit=(2, 5.0),
            show_thinking=False,
            show_tool_hints=True,
        )

    async def start(self) -> None:
        """Start WebSocket connection via wecom-aibot-sdk."""
        self._running = True

        if not self._config.bot_id or not self._config.secret:
            raise RuntimeError("WeComChannel: bot_id and secret are required")

        try:
            from wecom_aibot_sdk import WSClient
        except ImportError as e:
            raise ImportError(
                "wecom-aibot-sdk is required for WeComChannel. Install with: pip install wecom-aibot-sdk"
            ) from e

        self._ws_client = WSClient(
            bot_id=self._config.bot_id,
            secret=self._config.secret,
            ws_url=self._config.ws_url or "",
            max_reconnect_attempts=-1,  # infinite reconnect
            heartbeat_interval=30000,
        )

        # Register event handlers
        self._ws_client.on("authenticated", self._on_authenticated)
        self._ws_client.on("disconnected", self._on_disconnected)
        self._ws_client.on("error", self._on_error)
        self._ws_client.on("message", self._on_message)
        # The SDK emits ``event.template_card_event``, not ``template_card_event``.
        # A click on the short name never arrives, so the turn stays paused.
        self._ws_client.on("event.template_card_event", self._on_template_card)
        self._ws_client.on("template_card_event", self._on_template_card)

        await self._ws_client.connect()
        logger.info("WeComChannel started (bot_id=%s)", self._config.bot_id[:12])

    async def stop(self) -> None:
        """Disconnect WebSocket."""
        self._running = False
        if self._ws_client:
            with contextlib.suppress(Exception):
                await self._ws_client.disconnect()
            self._ws_client = None
        self._connected = False
        await self._close_http()
        logger.info("WeComChannel stopped")

    def _enrich_push_metadata(self, subject: ChannelSubject, meta: dict[str, Any]) -> dict[str, Any]:
        out = dict(meta)
        alias_subject_fields(out, subject.subject_id, "chat_id")
        return out

    async def _on_tool_start(self, subject: ChannelSubject, event: MessageEvent) -> None:
        """Throttle proactive tool-start hints so post-approval tool chains do not hit rate limits."""
        if not self._constraints.show_tool_hints:
            return
        throttle = max(0.0, float(self._constraints.tool_hint_throttle))
        now = time.monotonic()
        last = self._proactive_tool_hint_at.get(subject.subject_id)
        if last is not None and throttle > 0 and (now - last) < throttle:
            return
        self._proactive_tool_hint_at[subject.subject_id] = now
        text = tool_hint_message(event.metadata, self._constraints, phase="start")
        await self._rate_limited_send(subject, text)

    async def _on_tool_end(self, subject: ChannelSubject, event: MessageEvent) -> None:
        """Suppress separate TOOL_END bubbles on proactive WeCom replies, matching stream mode."""
        del subject, event

    async def _send_text(self, subject: ChannelSubject, text: str) -> None:
        """Send text via reply_stream, response_url, or proactive send_message.

        Priority: reply_stream (if frame available) > response_url (webhook)
        > send_message (proactive, e.g. cron).
        """
        meta = subject.metadata
        ws_client = meta.get("_ws_client", self._ws_client)
        frame = meta.get("_frame")
        response_url = meta.get("response_url", "")

        # Method 1: reply via SDK stream reply (async).
        # If an open waiting/stream bubble already exists for this subject
        # (e.g. an immediate "..." placeholder before an open-ended question),
        # finish that same stream_id in place so the user does not see a
        # dangling "..." bubble above the text.
        located = self._lookup_open_stream(subject)
        if ws_client and located is not None:
            key, open_stream = located
            self._stream_holds.add(key)
            await self._stop_stream_drain(key)
            open_stream = self._open_streams.get(key) or open_stream
            stream_frame = open_stream.get("frame") or frame
            stream_id = str(open_stream.get("stream_id") or "")
            if stream_frame is not None and stream_id:
                try:
                    await ws_client.reply_stream(
                        frame=stream_frame,
                        stream_id=stream_id,
                        content=text,
                        finish=True,
                    )
                    self._mark_stream_closed(key)
                    self._mark_receipt_delivered()
                    logger.info("WeComChannel sent via open reply_stream: %s", text[:50])
                    return
                except Exception:  # pylint: disable=broad-except
                    logger.exception("WeComChannel open reply_stream failed, falling back")

        if ws_client and frame:
            try:
                from wecom_aibot_sdk import generate_req_id

                stream_id = generate_req_id("him")
                await ws_client.reply_stream(
                    frame=frame,
                    stream_id=stream_id,
                    content=text,
                    finish=True,
                )
                self._mark_stream_closed(_stream_key(frame))
                self._mark_receipt_delivered()
                logger.info("WeComChannel sent via reply_stream: %s", text[:50])
                return
            except Exception:  # pylint: disable=broad-except
                # The SDK does not expose a stable exception hierarchy for stream replies.
                logger.exception("WeComChannel reply_stream failed, trying response_url")

        # Method 2: reply via response_url (HTTP webhook)
        if response_url:
            try:
                http = await self._ensure_http()
                payload = {"msgtype": "text", "text": {"content": text}}
                async with http.post(response_url, json=payload, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                    if resp.status == 200:
                        self._mark_receipt_delivered()
                        logger.debug("WeComChannel sent via response_url: %s", text[:50])
                    else:
                        body = await resp.text()
                        logger.error("WeComChannel response_url failed: %d %s", resp.status, body[:200])
                        msg = f"WeCom response_url failed: HTTP {resp.status}"
                        raise RuntimeError(msg)
                return
            except RuntimeError:
                raise
            except (aiohttp.ClientError, TimeoutError) as exc:
                logger.exception("WeComChannel response_url send failed")
                raise RuntimeError("WeCom response_url send failed") from exc

        # Method 3: proactive send (no frame context, e.g. cron)
        client = self._ws_client
        if client is None:
            msg = "WeComChannel: no ws_client available for proactive send"
            logger.warning(msg)
            raise RuntimeError(msg)

        chat_id = meta.get("chat_id") or subject.subject_id
        if not chat_id:
            msg = "WeComChannel: no chat_id or subject_id for proactive send"
            logger.warning(msg)
            raise RuntimeError(msg)

        chunks = (split_markdown_chunks(text, 1800) if len(text.encode("utf-8")) > 4000 else [text]) or [text]
        try:
            for chunk in chunks:
                await client.send_message(
                    chat_id,
                    {"msgtype": "markdown", "markdown": {"content": chunk}},
                )
            self._mark_receipt_delivered()
            logger.info("WeComChannel sent via send_message: chat_id=%s", str(chat_id)[:16])
        except Exception as exc:  # pylint: disable=broad-except
            # The SDK does not expose a stable exception hierarchy for proactive sends.
            logger.exception("WeComChannel send_message failed")
            raise RuntimeError("WeCom send_message failed") from exc

    def approval_card(self, subject: ChannelSubject, prompt: object) -> object | None:
        from octop_gateway.approval import ApprovalPrompt, wecom_template_card

        del subject
        if self._ws_client is None or not isinstance(prompt, ApprovalPrompt):
            return None
        return wecom_template_card(prompt)

    async def send_approval_card(self, subject: ChannelSubject, card: object) -> bool:
        client = self._ws_client
        if client is None or not isinstance(card, dict):
            return False
        meta = subject.metadata or {}
        frame = meta.get("_frame")
        located = self._lookup_open_stream(subject)
        if located is not None:
            key, open_stream = located
            # Stop a coalesced update that would otherwise land after the
            # finish frame and turn the breathing animation back on.
            self._stream_holds.add(key)
            await self._stop_stream_drain(key)
            open_stream = self._open_streams.get(key) or open_stream
            stream_frame = open_stream.get("frame") or frame
            stream_id = str(open_stream.get("stream_id") or "")
            if stream_frame is not None and stream_id:
                # WeCom WebSocket ``aibot_respond_msg`` does not support
                # ``stream_with_template_card``: finish the open stream first,
                # then push the template card via ``aibot_send_msg``.
                content = open_stream.get("content") or " "
                await client.reply_stream(
                    frame=stream_frame,
                    stream_id=stream_id,
                    content=content,
                    finish=True,
                )
                self._mark_stream_closed(key)
                chat_id = meta.get("chat_id") or str(open_stream.get("chat_id") or "") or subject.subject_id
                if not chat_id:
                    return False
                self._mark_receipt_attempted()
                await client.send_message(
                    chat_id,
                    {"msgtype": "template_card", "template_card": card},
                )
                self._mark_receipt_delivered()
                logger.info("WeComChannel sent approval card via send_message: chat_id=%s", str(chat_id)[:16])
                return True
            if stream_frame is not None:
                self._mark_receipt_attempted()
                await client.reply_template_card(stream_frame, card)
                self._mark_receipt_delivered()
                self._mark_stream_closed(key)
                logger.info("WeComChannel sent approval card via reply_template_card")
                return True
        if frame:
            self._mark_receipt_attempted()
            await client.reply_template_card(frame, card)
            self._mark_receipt_delivered()
            self._mark_stream_closed(_stream_key(frame))
            logger.info("WeComChannel sent approval card via reply_template_card")
            return True
        chat_id = meta.get("chat_id") or subject.subject_id
        if not chat_id:
            return False
        self._mark_receipt_attempted()
        await client.send_message(chat_id, {"msgtype": "template_card", "template_card": card})
        self._mark_receipt_delivered()
        logger.info("WeComChannel sent approval card via send_message: chat_id=%s", str(chat_id)[:16])
        return True

    def replace_approval_card(self, decision: object, source: object = None) -> object | None:
        from octop_gateway.approval import ApprovalDecision, wecom_settled_card

        if not isinstance(decision, ApprovalDecision):
            return None
        card_type = source if isinstance(source, str) and source else "button_interaction"
        return wecom_settled_card(decision.request_id, decision.label, card_type=card_type)

    async def _send_content(self, subject: ChannelSubject, parts: list[ContentPart]) -> None:
        """Send text via stream reply and media via native WeCom messages."""
        from octop_gateway.utils import extract_media, extract_text

        text_content = extract_text(parts)
        if text_content:
            await self._send_text(subject, text_content)
        for media in extract_media(parts):
            await self._send_media(subject, media)

    async def _send_media(self, subject: ChannelSubject, media: ContentPart) -> None:
        """Upload a media item and reply in the current chat natively."""
        meta = subject.metadata
        ws_client = meta.get("_ws_client", self._ws_client)
        if ws_client is None:
            raise RuntimeError("WeComChannel: no ws_client available for media send")

        media_type, filename = self._wecom_media_type_and_filename(media)
        try:
            data, _mime = await self.load_media_bytes(media)
            result = await ws_client.upload_media(data, type=media_type, filename=filename)
            media_id = result.get("media_id")
            if not media_id:
                raise RuntimeError("WeCom media upload returned no media_id")

            frame = meta.get("_frame")
            if frame:
                await ws_client.reply_media(frame, media_type, media_id)
                return

            chat_id = meta.get("chat_id") or subject.subject_id
            if not chat_id:
                raise RuntimeError("WeComChannel: no chat_id or subject_id for media send")
            await ws_client.send_media_message(chat_id, media_type, media_id)
        except Exception:  # pylint: disable=broad-except
            # SDK upload methods and MediaBackend implementations have adapter-specific errors.
            logger.exception("WeComChannel native media send failed")
            url = self._get_media_url(media)
            label = self._get_media_label(media)
            if url:
                await self._send_text(subject, f"[{label}: {url}]")
            else:
                await self._send_text(subject, f"[{label} (native upload failed)]")

    @staticmethod
    def _wecom_media_type_and_filename(media: ContentPart) -> tuple[str, str]:
        if isinstance(media, ImageContent):
            media_type = "image"
            default_name = "image.png"
        elif isinstance(media, AudioContent):
            media_type = "voice"
            default_name = "voice.amr"
        elif isinstance(media, VideoContent):
            media_type = "video"
            default_name = "video.mp4"
        elif isinstance(media, FileContent):
            media_type = "file"
            default_name = "file.bin"
        else:
            raise ValueError(f"Unsupported WeCom media type: {type(media).__name__}")

        filename = media.filename if isinstance(media, FileContent) else ""
        if not filename:
            mime = getattr(media, "mime_type", None)
            extension = mimetypes.guess_extension(mime) if mime else None
            if extension:
                filename = f"{media_type}{extension}"
        return media_type, filename or default_name

    async def _persist_media(self, message: InboundMessage) -> None:
        """Download WeCom media through the SDK so ``aeskey`` is applied."""
        if not self._media_backend:
            return

        aes_keys = message.metadata.get("_media_aes_keys", {})
        ws_client = message.metadata.get("_ws_client", self._ws_client)
        timestamp = int(time.time())

        for index, part in enumerate(message.content):
            if isinstance(part, TextContent) or part.local_path:
                continue
            url = getattr(part, "url", "")
            if not url:
                continue

            try:
                aes_key = aes_keys.get(url)
                if ws_client is not None and aes_key:
                    result = await ws_client.download_file(url, aes_key)
                    data = result["buffer"]
                    downloaded_name = result.get("filename")
                    if isinstance(part, FileContent) and downloaded_name and not part.filename:
                        part.filename = downloaded_name
                    original_name = part.filename if isinstance(part, FileContent) else ""
                    mime = mimetypes.guess_type(downloaded_name or original_name or url)[0]
                    part.mime_type = part.mime_type or mime or "application/octet-stream"
                else:
                    data, mime = await self.fetch_remote_media(url)
                    part.mime_type = part.mime_type or mime

                await self._save_inbound_media(part, data, index, timestamp)
            except Exception:  # pylint: disable=broad-except
                # Decryption and host-provided storage are a fail-soft media boundary.
                logger.warning(
                    "Failed to decrypt/persist WeCom media: url=%s",
                    url[:100],
                    exc_info=True,
                )

    async def _process_inbound(self, message: InboundMessage, subject: ChannelSubject) -> bool:
        """Process inbound message with WeCom streaming reply support.

        Instead of accumulating all deltas and sending once (BaseChannel default),
        sends progressive updates via reply_stream(finish=False) as tokens arrive,
        while inheriting shared preparation, per-dispatch filtering, and
        finalization from :meth:`BaseChannel.handle_inbound`.

        Constraint integration:
          - One :meth:`_acquire_rate_slot` is taken at the top: each
            ``reply_stream(finish=False)`` is a partial update of the same
            logical user-visible message, not a separate send.
          - When ``reply_timeout > 0`` and ``timeout_strategy == "placeholder"``,
            the wait for the *first* processor event is bounded; if the
            first token does not arrive in time, a placeholder is streamed
            so WeCom does not drop the connection (skipped when a per-dispatch
            text filter is active). Streaming continues normally afterwards.
          - The error path uses :attr:`ChannelConstraints.placeholder_text`
            so manager-level overrides take effect.
        """
        meta = message.metadata

        ws_client = meta.get("_ws_client", self._ws_client)
        frame = meta.get("_frame")

        # If no frame/ws_client available, fall back to BaseChannel buffered delivery
        if not ws_client or not frame:
            try:
                return await super()._process_inbound(message, subject)
            finally:
                self._proactive_tool_hint_at.pop(subject.subject_id, None)

        stream_key = _stream_key(frame)
        self._release_stream(stream_key)
        self._note_inbound_frame(
            frame,
            chat_id=subject.subject_id,
            subject_ids=(
                subject.subject_id,
                str(meta.get("chat_id") or ""),
                str(meta.get("sender_id") or ""),
            ),
        )

        # One rate-limit slot for the whole stream reply.
        try:
            await self._acquire_rate_slot()
        except BaseException:
            self._release_stream(stream_key)
            raise

        from wecom_aibot_sdk import generate_req_id

        stream_id = generate_req_id("him")
        raw_content_parts: list[str] = []
        filtered_content_parts: list[str] = []
        thinking_buffer: list[str] = []
        media_buffer: list[ContentPart] = []
        stream_open = False
        last_sent_content = ""
        pending_content: str | None = None
        pending_finish = False
        last_sent_at = 0.0
        drain_task: asyncio.Task[None] | None = None
        stream_error: Exception | None = None
        filter_failed = False
        processing_succeeded = False
        show_thinking = self.should_show_thinking()

        async def _send_stream_now(content: str, *, finish: bool) -> None:
            nonlocal stream_open, last_sent_content, last_sent_at
            self._mark_receipt_attempted()
            await ws_client.reply_stream(
                frame=frame,
                stream_id=stream_id,
                content=content,
                finish=finish,
            )
            self._mark_receipt_delivered()
            stream_open = True
            last_sent_content = content
            last_sent_at = time.monotonic()
            chat_id = str(meta.get("chat_id") or "")
            sender_id = str(meta.get("sender_id") or "")
            self._note_stream(
                frame,
                stream_id,
                content,
                finish=finish,
                subject_ids=(subject.subject_id, chat_id, sender_id),
            )

        async def _drain_stream() -> None:
            nonlocal pending_content, pending_finish, stream_error
            try:
                while pending_content is not None:
                    if _stream_key(frame) in self._stream_holds:
                        pending_content = None
                        pending_finish = False
                        return
                    wait = _STREAM_UPDATE_INTERVAL - (time.monotonic() - last_sent_at)
                    if wait > 0:
                        await asyncio.sleep(wait)
                    content = pending_content
                    finish = pending_finish
                    pending_content = None
                    pending_finish = False
                    await _send_stream_now(content, finish=finish)
                    if finish:
                        return
            except Exception as exc:  # pylint: disable=broad-except
                stream_error = exc
                pending_content = None
                pending_finish = False

        async def _send_stream(content: str, *, finish: bool) -> None:
            nonlocal pending_content, pending_finish, drain_task
            if stream_error is not None:
                raise stream_error
            if stream_key in self._stream_holds or stream_key in self._closed_streams:
                return
            if not finish and drain_task is None and last_sent_at == 0.0:
                await _send_stream_now(content, finish=False)
                return
            pending_content = content
            pending_finish = finish
            if drain_task is None or drain_task.done():
                drain_task = asyncio.create_task(_drain_stream(), name="wecom-stream-drain")
                self._stream_drains[stream_key] = drain_task
            if finish:
                await drain_task
                if stream_error is not None:
                    raise stream_error

        def _append_body_chunk(chunk: str) -> str | None:
            nonlocal filter_failed
            if not chunk or filter_failed:
                return None
            raw_content_parts.append(chunk)
            visible = chunk
            if not show_thinking and "<think>" in visible:
                visible = re.sub(r"<think>.*?</think>", "", visible, flags=re.DOTALL)
                visible = re.sub(r"<think>.*$", "", visible, flags=re.DOTALL)
            if not visible:
                return ""
            filtered = self._filter_outbound_text(visible, clean=False)
            if filtered is None:
                filter_failed = True
                return None
            if filtered:
                filtered_content_parts.append(filtered)
            return filtered

        # Open the waiting bubble as soon as the message is accepted using a
        # random placeholder from constraints so the user gets immediate
        # feedback alongside WeCom's bottom typing dots. Later deltas replace it.
        #
        # First-token timeout handling: if reply_timeout is configured and
        # the first event does not arrive in (timeout * 0.8) seconds, emit
        # a placeholder via reply_stream and continue streaming.
        #
        # We use ``asyncio.wait`` (not ``wait_for``) so the underlying
        # ``__anext__`` task is *not* cancelled on timeout — the placeholder
        # is streamed, then we await the in-flight first event normally.
        iterator = self._processor(message)
        first_event = None
        if (
            self._constraints.reply_timeout > 0
            and self._constraints.timeout_strategy == "placeholder"
            and not self._has_outbound_text_filter()
            and stream_key not in self._closed_streams
            and stream_key not in self._stream_holds
        ):
            ack = self._constraints.placeholder_text
            if ack:
                try:
                    await _send_stream(ack, finish=False)
                except Exception:  # pylint: disable=broad-except
                    logger.debug("WeCom immediate waiting reply failed", exc_info=True)
        if self._constraints.reply_timeout > 0 and self._constraints.timeout_strategy == "placeholder":
            first_task: asyncio.Task[Any] = asyncio.create_task(iterator.__anext__())  # type: ignore[arg-type]
            try:
                done, _pending = await asyncio.wait(
                    [first_task],
                    timeout=self._constraints.reply_timeout * 0.8,
                )
                if (
                    not done
                    and not stream_open
                    and not self._has_outbound_text_filter()
                    and stream_key not in self._closed_streams
                    and stream_key not in self._stream_holds
                ):
                    # Timeout fired — stream a placeholder, then keep waiting.
                    placeholder = self._constraints.placeholder_text
                    if placeholder:
                        try:
                            await _send_stream(placeholder, finish=False)
                        except Exception:  # pylint: disable=broad-except
                            # A placeholder failure must not cancel the underlying processor.
                            logger.debug("WeCom placeholder reply_stream failed", exc_info=True)
                try:
                    first_event = await first_task
                except StopAsyncIteration:
                    # Processor produced no events at all — close open bubble if any.
                    if stream_open and stream_key not in self._closed_streams:
                        await _send_stream(last_sent_content, finish=True)
                    await close_event_stream(iterator)
                    self._release_stream(stream_key)
                    return False
            except BaseException:
                if not first_task.done():
                    first_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError, Exception):
                        await first_task
                await close_event_stream(iterator)
                self._release_stream(stream_key)
                raise

        async def _events() -> Any:
            if first_event is not None:
                yield first_event
            async for ev in iterator:
                yield ev

        events = _events()
        try:
            async for event in events:
                if event.type == MessageEventType.TYPING:
                    pass  # WeCom shows thinking bubble on first stream chunk

                elif event.type == MessageEventType.THINKING_DELTA:
                    if show_thinking and not filter_failed:
                        added_thinking = False
                        for part in event.content:
                            if isinstance(part, TextContent) and part.text:
                                filtered_part = self._filter_outbound_text(part.text, clean=False)
                                if filtered_part is None:
                                    filter_failed = True
                                    break
                                if filtered_part:
                                    thinking_buffer.append(filtered_part)
                                    added_thinking = True
                        if added_thinking and not filter_failed:
                            thinking_text = self._constraints.thinking_template.format(
                                content="".join(thinking_buffer).strip()
                            )
                            await _send_stream(thinking_text, finish=False)

                elif event.type == MessageEventType.THINKING:
                    if show_thinking and not filter_failed:
                        for part in event.content:
                            if isinstance(part, TextContent) and part.text:
                                filtered_part = self._filter_outbound_text(part.text, clean=True)
                                if filtered_part is None:
                                    filter_failed = True
                                    break
                                if filtered_part.strip():
                                    thinking_text = self._constraints.thinking_template.format(
                                        content=filtered_part.strip()
                                    )
                                    await _send_stream(thinking_text, finish=False)

                elif event.type == MessageEventType.FLUSH:
                    thinking_buffer.clear()

                elif event.type == MessageEventType.DELTA:
                    added = False
                    for part in event.content:
                        if isinstance(part, TextContent) and part.text:
                            piece = _append_body_chunk(part.text)
                            if piece:
                                added = True
                    if added and not filter_failed:
                        full_text = "".join(filtered_content_parts)
                        if full_text.strip():
                            await _send_stream(full_text, finish=False)

                elif event.type == MessageEventType.TOOL_START:
                    if self._constraints.show_tool_hints and not filter_failed:
                        hint = tool_hint_message(
                            event.metadata,
                            self._constraints,
                            phase="start",
                        )
                        filtered_hint = self._filter_outbound_text(hint, clean=True)
                        if filtered_hint is None:
                            filter_failed = True
                        elif filtered_hint.strip():
                            await _send_stream(filtered_hint, finish=False)

                elif event.type == MessageEventType.TOOL_END:
                    pass

                elif event.type == MessageEventType.ERROR:
                    error_text = event.error or "An unexpected error occurred."
                    filtered_err = self._filter_outbound_text(error_text, clean=True)
                    if filtered_err and filtered_err.strip():
                        await _send_stream(filtered_err, finish=True)
                    elif stream_open:
                        await _send_stream(last_sent_content, finish=True)
                    # This return skips the tail that releases the stream. A
                    # later turn on the same callback frame must be allowed to
                    # open a new bubble.
                    self._release_stream(_stream_key(frame))
                    return False

                elif event.type == MessageEventType.MESSAGE:
                    from octop_gateway.utils import extract_media, extract_text

                    text = extract_text(event.content)
                    if text:
                        raw_current = "".join(raw_content_parts)
                        if not raw_current:
                            _append_body_chunk(text)
                        elif text.startswith(raw_current):
                            suffix = text[len(raw_current) :]
                            if suffix:
                                _append_body_chunk(suffix)
                        elif raw_current.startswith(text):
                            pass
                        else:
                            _append_body_chunk(text)
                    media_buffer.extend(extract_media(event.content))

                elif event.type == MessageEventType.COMPLETED:
                    processing_succeeded = True
                    break

        except Exception:  # pylint: disable=broad-except
            # The processor and SDK stream are independent extension boundaries.
            logger.exception("WeComChannel streaming error")
            if stream_key not in self._closed_streams:
                placeholder = (self._constraints.placeholder_text or "").strip()
                error_text = (
                    placeholder if placeholder and placeholder not in {"...", "…"} else "An unexpected error occurred."
                )
                filtered_err = self._filter_outbound_text(error_text, clean=True)
                if filtered_err and filtered_err.strip():
                    await _send_stream(filtered_err, finish=True)
                elif stream_open:
                    await _send_stream(last_sent_content, finish=True)
            self._release_stream(stream_key)
            return False
        except BaseException:
            self._release_stream(stream_key)
            raise

        finally:
            if drain_task is not None and not drain_task.done():
                drain_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await drain_task
            await close_event_stream(events)
            await close_event_stream(iterator)

        if processing_succeeded and not filter_failed:
            tail = self._finish_outbound_text_filter(clean=False)
            if tail is None:
                filter_failed = True
            elif tail:
                filtered_content_parts.append(tail)
        elif processing_succeeded and filter_failed:
            self._suppress_outbound_text_filter_finish()

        stream_key = _stream_key(frame)
        already_closed = stream_key in self._closed_streams
        if filter_failed:
            if not already_closed and (stream_open or pending_content is not None):
                await _send_stream(pending_content or last_sent_content, finish=True)
            self._release_stream(stream_key)
            return False

        # Close a text stream before replying with native media messages.
        # An approval card already sent finish=True on this frame; another
        # reply_stream keeps the breathing animation (or fails the req_id).
        final_text = "".join(filtered_content_parts)
        if not already_closed:
            if final_text.strip():
                await _send_stream(final_text, finish=True)
            elif stream_open:
                fallback_tail = last_sent_content if last_sent_content.strip("\u200b \t\r\n") else "✅"
                await _send_stream(fallback_tail, finish=True)
            elif not media_buffer and not self._has_outbound_text_filter() and not self._receipt_already_delivered():
                # Nothing else answered this callback. A question or card that
                # already went out as its own message must not be followed by
                # a lone checkmark bubble.
                await _send_stream("✅", finish=True)
        self._release_stream(stream_key)

        if media_buffer:
            subject_id = message.channel_subject.subject_id if message.channel_subject else ""
            media_meta = dict(meta)
            if final_text.strip() or stream_open:
                # The callback frame has already completed its stream reply;
                # send subsequent media proactively to the same chat.
                media_meta.pop("_frame", None)
            reply_subject = ChannelSubject(subject_id=subject_id, metadata=media_meta)
            for media in media_buffer:
                self._mark_receipt_attempted()
                await self._send_media(reply_subject, media)
                self._mark_receipt_delivered()

        return processing_succeeded

    def parse_inbound(self, raw_payload: Any) -> InboundMessage:
        """Parse WebSocket message frame into InboundMessage.

        Actual SDK message format:
        {
            "msgid": "...",
            "aibotid": "...",
            "chattype": "single" | "group",
            "from": {"userid": "T48500024A"},
            "msgtype": "text" | "image" | "file" | ...,
            "content": {"text": "hello"} | ...,
            "response_url": "https://...",
            "_frame": <original frame ref>
        }
        """
        if isinstance(raw_payload, InboundMessage):
            return raw_payload

        data = raw_payload if isinstance(raw_payload, dict) else {}

        # Extract sender info
        sender_info = data.get("from", {})
        sender_id = sender_info.get("userid", "") or sender_info.get("user_id", "unknown")
        chat_type = data.get("chattype", "single")
        chat_id = data.get("chatid", "")
        session_id = self._ws_session_id or "wecom-unconnected"

        # Parse message content based on msgtype
        content_parts: list[ContentPart] = []
        media_aes_keys: dict[str, str] = {}
        msg_type = data.get("msgtype", "text")

        def _remember_aes_key(media_obj: dict[str, Any], url: str) -> None:
            aes_key = media_obj.get("aeskey") or media_obj.get("aes_key")
            if url and aes_key:
                media_aes_keys[url] = aes_key

        if msg_type == "text":
            # Text content is in data["text"]["content"]
            text_obj = data.get("text", {})
            text = text_obj.get("content", "") if isinstance(text_obj, dict) else str(text_obj)
            if text:
                content_parts.append(TextContent(text=text))
        elif msg_type == "image":
            img_obj = data.get("image", {})
            url = img_obj.get("url", "") if isinstance(img_obj, dict) else ""
            if url:
                content_parts.append(ImageContent(url=url))
                _remember_aes_key(img_obj, url)
        elif msg_type == "file":
            file_obj = data.get("file", {})
            url = file_obj.get("url", "") if isinstance(file_obj, dict) else ""
            filename = file_obj.get("file_name", "") if isinstance(file_obj, dict) else ""
            if url:
                content_parts.append(FileContent(url=url, filename=filename))
                _remember_aes_key(file_obj, url)
        elif msg_type == "voice":
            voice_obj = data.get("voice", {})
            url = voice_obj.get("url", "") if isinstance(voice_obj, dict) else ""
            if url:
                content_parts.append(AudioContent(url=url))
                _remember_aes_key(voice_obj, url)
        elif msg_type == "video":
            video_obj = data.get("video", {})
            url = video_obj.get("url", "") if isinstance(video_obj, dict) else ""
            if url:
                content_parts.append(VideoContent(url=url))
                _remember_aes_key(video_obj, url)
        elif msg_type == "mixed":
            mixed_obj = data.get("mixed", {})
            items = mixed_obj.get("msg_item", []) if isinstance(mixed_obj, dict) else []
            for item in items:
                if not isinstance(item, dict):
                    continue
                item_type = item.get("msgtype", "")
                if item_type == "text":
                    text_obj = item.get("text", {})
                    text = text_obj.get("content", "") if isinstance(text_obj, dict) else ""
                    if text:
                        content_parts.append(TextContent(text=text))
                elif item_type == "image":
                    image_obj = item.get("image", {})
                    url = image_obj.get("url", "") if isinstance(image_obj, dict) else ""
                    if url:
                        content_parts.append(ImageContent(url=url))
                        _remember_aes_key(image_obj, url)
        else:
            # Fallback: try text field
            text_obj = data.get("text", {})
            text = text_obj.get("content", "") if isinstance(text_obj, dict) else str(data.get("content", ""))
            if text:
                content_parts.append(TextContent(text=text))

        is_group = chat_type == "group" and bool(chat_id)
        if is_group and content_parts:
            content_parts = strip_at_mention_from_parts(content_parts, bot_name=self._config.bot_name)

        if not content_parts:
            content_parts.append(TextContent(text=""))

        subject_id = chat_id if is_group else sender_id
        subject_chat_type: Literal["direct", "group"] = "group" if is_group else "direct"
        msg_id = str(data.get("msgid", "") or "")
        metadata: dict[str, Any] = {
            "to_handle": subject_id,
            "sender_id": sender_id,
            "chat_id": chat_id,
            "chat_type": chat_type,
            "msgid": msg_id,
            "message_id": msg_id,
            "bot_mentioned": True,
            "response_url": data.get("response_url", ""),
            "_media_aes_keys": media_aes_keys,
            "_ws_client": self._ws_client,
        }
        if not data.get("_proactive_reply"):
            metadata["_frame"] = data.get("_frame", data)

        quote_obj = data.get("quote")
        if isinstance(quote_obj, dict):
            q_text_obj = quote_obj.get("text")
            q_text = q_text_obj.get("content", "") if isinstance(q_text_obj, dict) else str(q_text_obj or "")
            if q_text.strip():
                metadata["reply_quote_text"] = q_text.strip()
                metadata["reply_to_text"] = q_text.strip()

        from octop_gateway.approval import attach_callback_metadata

        attach_callback_metadata(metadata, data)

        return InboundMessage(
            channel_id=self.channel_id,
            channel_type=self.channel_type,
            tenant_id=self._tenant_id,
            channel_subject=ChannelSubject(
                subject_id=subject_id,
                chat_type=subject_chat_type,
                metadata=metadata,
            ),
            channel_session_id=session_id,
            content=content_parts,
            metadata=metadata,
        )

    # --- Event handlers ---

    def _on_authenticated(self) -> None:
        self._connected = True
        self._ws_session_id = str(uuid.uuid4())
        logger.info("WeComChannel WebSocket authenticated (session=%s)", self._ws_session_id)

    def _on_disconnected(self, reason: str = "") -> None:
        self._connected = False
        self._ws_session_id = None
        logger.warning("WeComChannel disconnected: %s", reason)

    def _on_error(self, error: Exception) -> None:
        logger.error("WeComChannel WebSocket error: %s", error)

    async def _on_message(self, frame: dict[str, Any]) -> None:
        """WebSocket message event → enqueue for processing.

        SDK frame structure:
        {
            "cmd": "aibot_msg_callback",
            "headers": {"req_id": "..."},
            "body": {
                "msgid": "...",
                "msgtype": "text",
                "from": {"userid": "..."},
                "text": {"content": "hello"},
                "response_url": "https://...",
            }
        }
        """
        raw_body = frame.get("body")
        body: dict[str, Any] = raw_body if isinstance(raw_body, dict) else {}
        msg_type = body.get("msgtype", "")
        raw_event = body.get("event")
        event: dict[str, Any] = raw_event if isinstance(raw_event, dict) else {}
        event_type = str(event.get("eventtype") or "")

        # Button clicks arrive as msgtype=event, eventtype=template_card_event.
        # Treating only msgtype=template_card_event drops the click, so the turn
        # never resumes.
        if msg_type == "template_card_event" or event_type == "template_card_event":
            await self._on_template_card(frame)
            return

        # Skip non-message events
        if msg_type not in ("text", "image", "file", "voice", "video", "mixed"):
            logger.debug("WeComChannel ignoring msgtype=%s", msg_type)
            return

        msg_id = str(body.get("msgid") or "")
        if self._is_duplicate(msg_id):
            logger.debug("Duplicate WeCom message ignored: %s", msg_id)
            return
        self.note_inbound()

        # Enqueue body with frame reference for reply routing
        payload = dict(body)
        payload["_frame"] = frame
        self.enqueue(payload)

    async def _on_template_card(self, frame: dict[str, Any]) -> None:
        """Enqueue a template-card click as text the host already routes."""
        from octop_gateway.approval import ApprovalDecision, approval_callback_metadata, unpack_wecom_choice

        raw_body = frame.get("body")
        body: dict[str, Any] | None = (
            raw_body if isinstance(raw_body, dict) else frame if isinstance(frame, dict) else None
        )
        if body is None:
            return
        raw_event = body.get("event")
        event: dict[str, Any] = raw_event if isinstance(raw_event, dict) else {}
        raw_card_event = event.get("template_card_event")
        card_event: dict[str, Any] = raw_card_event if isinstance(raw_card_event, dict) else event
        request_id = str(card_event.get("task_id") or body.get("task_id") or "").strip()
        card_type = str(card_event.get("card_type") or body.get("card_type") or "").strip()
        selected_option = self._extract_selected_option(card_event)
        event_key = str(card_event.get("event_key") or body.get("event_key") or "").strip()
        if selected_option:
            raw_key = selected_option
            if not card_type:
                card_type = "vote_interaction"
        elif card_type == "vote_interaction" or event_key == "submit":
            # Clicking Submit without ticking any option must neither retire
            # the card nor forward literal "submit" as the user's answer.
            logger.debug("WeCom vote_interaction submitted with no option selected: request=%s", request_id)
            return
        else:
            raw_key = event_key
        choice_id, explicit = unpack_wecom_choice(raw_key)
        msg_id = str(body.get("msgid") or "")
        if msg_id and self._is_duplicate(msg_id):
            return
        decision = self.accept_approval_click(request_id, choice_id, explicit)
        if not isinstance(decision, ApprovalDecision):
            return
        body_from = body.get("from")
        event_from = event.get("from")
        card_from = card_event.get("from")
        sender: dict[str, Any] = body_from if isinstance(body_from, dict) else {}
        if not sender and isinstance(event_from, dict):
            sender = event_from
        if not sender and isinstance(card_from, dict):
            sender = card_from
        chat_type = body.get("chattype") or event.get("chattype") or card_event.get("chattype") or "single"
        chat_id = body.get("chatid") or event.get("chatid") or card_event.get("chatid") or ""
        # Do not stream the answer on this event frame. WeCom rejects that
        # reply and the resumed turn is cancelled. The continuation is a new
        # chat message; this callback only retires the buttons.
        payload = {
            "msgid": f"card:{request_id}:{choice_id}",
            "msgtype": "text",
            "from": sender or {"userid": "unknown"},
            "chattype": chat_type,
            "chatid": chat_id,
            "text": {"content": decision.reply_text},
            "_proactive_reply": True,
            "_octop_hitl_callback": approval_callback_metadata(decision),
        }
        if not decision.first:
            await self._retire_template_card(frame, decision, card_type=card_type)
            return
        self.note_inbound()
        self.enqueue(payload)
        logger.info("WeCom template card click request=%s choice=%s", request_id, choice_id)
        await self._retire_template_card(frame, decision, card_type=card_type)

    @staticmethod
    def _extract_selected_option(card_event: dict[str, Any]) -> str:
        """Extract the selected option id(s) from a ``vote_interaction`` callback."""
        selected_items = card_event.get("selected_items")
        if not isinstance(selected_items, dict):
            return ""
        raw_items = selected_items.get("selected_item")
        items = raw_items if isinstance(raw_items, list) else ([raw_items] if isinstance(raw_items, dict) else [])
        picked: list[str] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            option_ids = item.get("option_ids")
            if not isinstance(option_ids, dict):
                continue
            raw_ids = option_ids.get("option_id")
            if isinstance(raw_ids, list):
                picked.extend(str(v).strip() for v in raw_ids if str(v).strip())
            elif isinstance(raw_ids, str) and raw_ids.strip():
                picked.append(raw_ids.strip())
        return "; ".join(picked)

    async def _retire_template_card(
        self,
        frame: dict[str, Any],
        decision: object,
        *,
        card_type: str = "",
    ) -> None:
        """Replace the clicked buttons with grey text that cannot be clicked again."""
        client = self._ws_client
        card = self.replace_approval_card(decision, source=card_type or None)
        if client is None or card is None or not isinstance(frame, dict) or "cmd" not in frame:
            return
        try:
            await asyncio.wait_for(client.update_template_card(frame, card), timeout=4)
        except Exception:
            logger.exception("WeCom template card update failed")
