"""DingTalk channel implementation via dingtalk-stream SDK.

Connects to DingTalk using the Stream protocol for receiving robot messages
and the OpenAPI for sending text, images, and file messages.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import re
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from typing import Any, Literal

import aiohttp

from octop_gateway.channel import BaseChannel, ChannelConfig, MessageProcessor
from octop_gateway.channels.dingtalk_a2ui import (
    A2UI_FLOW_ERROR,
    A2UI_FLOW_FINISH,
    A2UI_FLOW_PROCESSING,
    DingTalkA2UICard,
    new_out_update_id,
)
from octop_gateway.constraints import ChannelConstraints, ReplyTimeoutGuard, tool_hint_message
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
)
from octop_gateway.push_routing import alias_subject_fields
from octop_gateway.utils import (
    close_event_stream,
    extract_media,
    extract_text,
    split_markdown_chunks,
    strip_at_mention,
    strip_at_mention_from_parts,
)

logger = logging.getLogger(__name__)

# DingTalk OpenAPI base URL
_API_BASE = "https://api.dingtalk.com"
_OAPI_BASE = "https://oapi.dingtalk.com"
_DEDUP_MAX_SIZE = 1000
_DEFAULT_AI_CARD_TEMPLATE_ID = "382e4302-551d-4880-bf29-a30acfab2e71.schema"
_AI_CARD_STATUS_PROCESSING = "1"
_AI_CARD_STATUS_INPUTTING = "2"
_AI_CARD_STATUS_FINISHED = "3"
_AI_CARD_STATUS_FAILED = "5"
_DINGTALK_MAX_TEXT_LEN = 3800
_WEBHOOK_EXPIRY_MARGIN_S = 5.0

# Token refresh interval (1.5 hours, token valid for 2 hours)
_TOKEN_REFRESH_INTERVAL = 5400


@dataclass
class _ActiveDingTalkStream:
    """In-flight DingTalk AI streaming card state for one conversation."""

    track_id: str | None = None
    body_text: str = ""
    pending_parts: list[str] | None = None
    inputting_marked: bool = False


@dataclass
class DingTalkConfig(ChannelConfig):
    """Configuration for the DingTalk channel.

    Attributes:
        app_key: DingTalk application key (Client ID).
        app_secret: DingTalk application secret (Client Secret).
        robot_code: Robot code for proactive messaging. If empty, uses app_key.
        channel_id: Optional explicit channel ID; auto-generated UUID if omitted.
        tenant_id: Optional tenant identifier for multi-tenant deployments.
        streaming_mode: 'card' to stream via DingTalk AI Markdown card (auto-falling
            back to webhook/OpenAPI if unpermitted), 'a2ui' to stream one A2UI
            progress card (CollapsiblePanel execution panel + final Markdown
            answer, falling back to buffered Markdown if unavailable), or 'off'
            for buffered Markdown.
        ai_card_template_id: DingTalk AI Markdown card template ID.
        approval_card_template_id: Optional DingTalk interactive card template ID
            for native approval button callbacks.
        stream_update_interval: Minimum seconds between streaming updates.
        a2ui_running_title: Panel title while the A2UI card is processing. Keep
            the ``[AIGenerating]`` prefix so DingTalk renders the generating state.
        a2ui_done_title: Panel title once the A2UI turn finishes.
        a2ui_failed_title: Panel title when the A2UI turn fails.
        a2ui_status_text: Timeline summary shown inside the collapsed A2UI panel
            while processing.
        a2ui_show_steps: Show public tool steps inside the A2UI panel timeline.
        bot_name: Optional bot display name for exact ``@mention`` stripping in
            group chats. When omitted, group messages strip the leading ``@token``.
    """

    app_key: str = ""
    app_secret: str = ""
    robot_code: str = ""
    streaming_mode: str = "card"
    ai_card_template_id: str = _DEFAULT_AI_CARD_TEMPLATE_ID
    approval_card_template_id: str = ""
    stream_update_interval: float = 0.4
    a2ui_running_title: str = "[AIGenerating]正在处理你的问题…"
    a2ui_done_title: str = "已完成"
    a2ui_failed_title: str = "处理失败"
    a2ui_status_text: str = "正在处理中…"
    a2ui_show_steps: bool = True
    bot_name: str = ""

    @property
    def effective_robot_code(self) -> str:
        """Return robot_code if set, otherwise fall back to app_key."""
        return self.robot_code or self.app_key


DingTalkConfig.field_aliases = {"client_id": "app_key", "client_secret": "app_secret"}  # type: ignore[attr-defined]
DingTalkConfig.required_credentials = ("app_key", "app_secret")  # type: ignore[attr-defined]


class DingTalkChannel(BaseChannel):
    """DingTalk messaging channel via Stream protocol.

    Receives messages through dingtalk-stream callback and sends responses
    via the DingTalk OpenAPI. Supports text, markdown, images, and file messages.
    """

    channel_type = "dingtalk"

    def __init__(
        self,
        processor: MessageProcessor,
        config: DingTalkConfig,
        *,
        channel_id: str | None = None,
        tenant_id: str | None = None,
        debounce_seconds: float = 0.0,
        constraints: Any = None,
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
        self._access_token: str = ""
        self._token_expires_at: float = 0.0
        self._token_lock = asyncio.Lock()
        self._stream_client: Any = None
        self._running = False
        self._stream_task: asyncio.Task[None] | None = None
        # Stream connection session ID (generated on each connect)
        self._stream_session_id: str | None = None
        self._seen_messages: OrderedDict[str, None] = OrderedDict()
        self._ai_card_unavailable: bool = False
        self._a2ui_unavailable: bool = False
        self._active_stream_cards: dict[str, _ActiveDingTalkStream] = {}
        self._tool_hint_at: dict[str, float] = {}

    def _default_constraints(self) -> ChannelConstraints:
        return ChannelConstraints(
            reply_timeout=12.0,
            timeout_strategy="placeholder",
            send_rate_limit=(5, 5.0),
            show_thinking=False,
            show_tool_hints=True,
        )

    def _is_duplicate(self, msg_id: str) -> bool:
        """Check and record DingTalk msg_id for deduplication."""
        if not msg_id:
            return False
        if msg_id in self._seen_messages:
            self._seen_messages.move_to_end(msg_id)
            self.dropped_duplicate += 1
            return True
        self._seen_messages[msg_id] = None
        while len(self._seen_messages) > _DEDUP_MAX_SIZE:
            self._seen_messages.popitem(last=False)
        return False

    def _enrich_push_metadata(self, subject: ChannelSubject, meta: dict[str, Any]) -> dict[str, Any]:
        out = dict(meta)
        if subject.chat_type == "group" or str(out.get("conversation_type", "")) == "2":
            alias_subject_fields(out, subject.subject_id, "conversation_id")
        return out

    # =========================================================================
    # Lifecycle
    # =========================================================================

    async def start(self) -> None:
        """Start the DingTalk channel: refresh token and connect stream client."""
        self._running = True
        await self._refresh_token()
        await self._start_stream_client()
        logger.info("DingTalkChannel started (app_key=%s)", self._config.app_key)

    async def stop(self) -> None:
        """Stop the DingTalk channel: disconnect stream and cleanup."""
        self._running = False
        await self._stop_stream_client()
        await self._close_http()
        logger.info("DingTalkChannel stopped")

    # =========================================================================
    # Token Management
    # =========================================================================

    async def _refresh_token(self) -> str:
        """Obtain or refresh the DingTalk access_token.

        Uses the new v2 credential-based API.
        Returns the current valid token. Thread-safe via asyncio lock.
        """
        async with self._token_lock:
            now = time.time()
            if self._access_token and now < self._token_expires_at:
                return self._access_token

            http = await self._ensure_http()
            url = f"{_API_BASE}/v1.0/oauth2/accessToken"
            payload = {
                "appKey": self._config.app_key,
                "appSecret": self._config.app_secret,
            }

            try:
                async with http.post(url, json=payload) as resp:
                    data = await resp.json()
                    token = data.get("accessToken")
                    if not token:
                        raise RuntimeError(
                            f"DingTalk token refresh failed: {data.get('message', data.get('errmsg', 'unknown'))}"
                        )
                    self._access_token = token
                    expire_in = data.get("expireIn", 7200)
                    self._token_expires_at = now + min(expire_in - 300, _TOKEN_REFRESH_INTERVAL)
                    logger.debug("DingTalk access token refreshed, expires in %ds", expire_in)
                    return self._access_token
            except (
                aiohttp.ClientError,
                TimeoutError,
                json.JSONDecodeError,
                UnicodeDecodeError,
                RuntimeError,
            ):
                logger.exception("Failed to refresh DingTalk access token")
                raise

    async def _get_auth_headers(self) -> dict[str, str]:
        """Get authorization headers with a valid token."""
        token = await self._refresh_token()
        return {
            "x-acs-dingtalk-access-token": token,
            "Content-Type": "application/json",
        }

    # =========================================================================
    # Stream Client (dingtalk-stream)
    # =========================================================================

    async def _start_stream_client(self) -> None:
        """Start the dingtalk-stream client for receiving robot messages."""
        try:
            import dingtalk_stream
        except ImportError as e:
            raise ImportError(
                "dingtalk-stream is required for DingTalkChannel. Install with: pip install dingtalk-stream"
            ) from e

        # Generate a new session ID for this stream connection
        self._stream_session_id = str(uuid.uuid4())

        credential = dingtalk_stream.Credential(self._config.app_key, self._config.app_secret)
        self._stream_client = dingtalk_stream.DingTalkStreamClient(credential)

        # Register callback handler for robot messages and interactive card clicks
        handler = _DingTalkMessageHandler(self)
        self._stream_client.register_callback_handler(
            dingtalk_stream.ChatbotMessage.TOPIC,
            handler,
        )
        card_topic = getattr(
            getattr(dingtalk_stream, "CallbackHandler", None),
            "TOPIC_CARD_CALLBACK",
            "/v1.0/card/instances/callback",
        )
        self._stream_client.register_callback_handler(
            card_topic,
            _DingTalkCardCallbackHandler(self),
        )

        # The gateway already owns an asyncio event loop, so run the SDK's
        # async entry point directly.  ``start_forever()`` creates an
        # uninterruptible executor thread in dingtalk-stream 0.24.3 and leaks
        # probe connections after the channel is stopped.
        self._stream_task = asyncio.create_task(
            self._stream_client.start(),
            name=f"dingtalk-stream-{self.channel_id}",
        )
        logger.debug("DingTalk stream client connecting (session=%s)", self._stream_session_id)

    async def _stop_stream_client(self) -> None:
        """Stop the stream client gracefully."""
        client = self._stream_client
        task = self._stream_task

        if task is not None and not task.done():
            task.cancel()
            await asyncio.sleep(0)

        websocket = getattr(client, "websocket", None) if client is not None else None
        if websocket is not None:
            try:
                await asyncio.wait_for(websocket.close(), timeout=1.0)
            except Exception:  # pylint: disable=broad-except
                # The SDK websocket implementation is outside our exception contract.
                logger.debug("Error closing DingTalk websocket", exc_info=True)

        if task is not None and not task.done():
            # dingtalk-stream 0.24.3 catches the first CancelledError inside
            # ``start()`` and enters a reconnect sleep.  Re-issue cancellation
            # after yielding so that sleep is interrupted and the task exits.
            for _ in range(2):
                task.cancel()
                await asyncio.sleep(0)
                if task.done():
                    break
            if not task.done():
                logger.warning("DingTalk stream task did not stop promptly")

        if task is not None and task.done():
            with contextlib.suppress(asyncio.CancelledError, Exception):
                task.result()

        self._stream_client = None
        self._stream_task = None

        self._stream_session_id = None

    def _handle_stream_message(self, raw_payload: dict[str, Any]) -> None:
        """Process a message received from the stream callback.

        Called from the stream handler thread; schedules processing on the event loop.
        """
        if not self._running:
            return

        msg_id = str(raw_payload.get("msg_id") or "")
        if self._is_duplicate(msg_id):
            logger.debug("Duplicate DingTalk message ignored: %s", msg_id)
            return
        self.note_inbound()

        if self._enqueue_callback:
            self._enqueue_callback(raw_payload)
        else:
            try:
                loop = asyncio.get_running_loop()
                asyncio.run_coroutine_threadsafe(self.handle_inbound(raw_payload), loop)
            except RuntimeError:
                logger.warning("No running event loop for DingTalk message dispatch")

    # =========================================================================
    # Sending
    # =========================================================================

    async def _on_tool_start(self, subject: ChannelSubject, event: MessageEvent) -> None:
        """Throttle tool-start hints in buffered mode to avoid chat spam."""
        if not self._constraints.show_tool_hints:
            return
        throttle = max(0.0, float(self._constraints.tool_hint_throttle))
        now = time.monotonic()
        last = self._tool_hint_at.get(subject.subject_id)
        if last is not None and throttle > 0 and (now - last) < throttle:
            return
        self._tool_hint_at[subject.subject_id] = now
        text = tool_hint_message(event.metadata, self._constraints, phase="start")
        await self._rate_limited_send(subject, text)

    async def _on_tool_end(self, subject: ChannelSubject, event: MessageEvent) -> None:
        """Suppress separate TOOL_END completion messages on DingTalk."""
        del subject, event

    @staticmethod
    def _is_webhook_usable(meta: dict[str, Any]) -> bool:
        webhook_url = str(meta.get("webhook_url") or "").strip()
        if not webhook_url:
            return False
        raw_exp = meta.get("webhook_expires_at")
        if raw_exp is None:
            return True
        try:
            expires_at = float(raw_exp)
        except (TypeError, ValueError):
            return True
        return expires_at <= 0 or (time.time() + _WEBHOOK_EXPIRY_MARGIN_S) < expires_at

    async def _send_text(self, subject: ChannelSubject, text: str) -> None:
        """Send a text message to a DingTalk subject or group.

        Uses the session webhook URL when still valid; if expired or rejected,
        automatically falls back to DingTalk OpenAPI (DM or group).
        """
        meta = subject.metadata or {}
        webhook_url = str(meta.get("webhook_url") or "").strip()
        use_webhook = self._is_webhook_usable(meta)
        chunks = split_markdown_chunks(text, _DINGTALK_MAX_TEXT_LEN) or [text]
        for chunk in chunks:
            if use_webhook and webhook_url and await self._send_via_webhook(webhook_url, chunk):
                continue
            use_webhook = False
            await self._send_via_openapi(subject.subject_id, chunk, meta, chat_type=subject.chat_type)

    async def _send_content(self, subject: ChannelSubject, parts: list[ContentPart]) -> None:
        """Send rich content parts to DingTalk.

        Text parts are concatenated into a single message.
        Media parts are sent individually.
        """
        text_segments: list[str] = []
        media_parts: list[ContentPart] = []

        for part in parts:
            if isinstance(part, TextContent):
                if part.text:
                    text_segments.append(part.text)
            else:
                media_parts.append(part)

        # Send combined text
        if text_segments:
            await self._send_text(subject, "\n".join(text_segments))

        # Send each media part
        for media in media_parts:
            await self._send_media(subject, media)

    async def _send_media(self, subject: ChannelSubject, media: ContentPart) -> None:
        """Send a media file to DingTalk.

        For images: reads bytes via MediaBackend, uploads to media API, sends image message.
        For files: same flow with type="file".
        For voice: same flow with type="voice".
        For unsupported types: falls back to sending the URL as text.
        """
        meta = subject.metadata

        try:
            if isinstance(media, ImageContent):
                media_id = await self._upload_to_dingtalk(media, "image")
                await self._send_media_message(subject.subject_id, "image", media_id, meta)
            elif isinstance(media, FileContent):
                media_id = await self._upload_to_dingtalk(media, "file")
                await self._send_media_message(subject.subject_id, "file", media_id, meta, filename=media.filename)
            elif isinstance(media, AudioContent):
                media_id = await self._upload_to_dingtalk(media, "voice")
                await self._send_media_message(subject.subject_id, "voice", media_id, meta)
            else:
                # Fallback: send URL as text
                url = self._get_media_url(media)
                if url:
                    label = self._get_media_label(media)
                    await self._send_text(subject, f"[{label}: {url}]")
        except Exception:  # pylint: disable=broad-except
            # MediaBackend and platform upload implementations may raise adapter-specific errors.
            logger.exception("Failed to send DingTalk media: %s", type(media).__name__)
            url = self._get_media_url(media)
            label = self._get_media_label(media)
            if url:
                await self._send_text(subject, f"[Attachment: {url}]")
            elif getattr(media, "data", None) or getattr(media, "local_path", None):
                await self._send_text(subject, f"[{label} (local upload failed)]")

    async def _send_via_webhook(self, webhook_url: str, text: str) -> bool:
        """Send a Markdown message via DingTalk robot webhook (reply mode).

        Returns True when DingTalk accepts the webhook message.
        """
        http = await self._ensure_http()
        if len(text) > 3500:
            payload = {
                "msgtype": "text",
                "text": {"content": text},
            }
        else:
            payload = {
                "msgtype": "markdown",
                "markdown": {
                    "title": "Octop",
                    "text": text,
                },
            }

        try:
            async with http.post(webhook_url, json=payload) as resp:
                data = await resp.json()
                errcode = data.get("errcode", 0)
                if errcode != 0:
                    logger.warning(
                        "DingTalk webhook send failed (falling back to OpenAPI): errcode=%s errmsg=%s",
                        errcode,
                        data.get("errmsg", "unknown"),
                    )
                    return False
                self.note_outbound()
                return True
        except (aiohttp.ClientError, TimeoutError, json.JSONDecodeError, UnicodeDecodeError):
            logger.warning("HTTP error sending DingTalk webhook message; falling back to OpenAPI", exc_info=True)
            return False

    async def _send_via_openapi(
        self,
        subject_id: str,
        text: str,
        meta: dict[str, Any],
        *,
        chat_type: str | None = None,
    ) -> None:
        """Send a DM or group message via DingTalk OpenAPI."""
        http = await self._ensure_http()
        headers = await self._get_auth_headers()

        if len(text) > 3500:
            msg_key = "sampleText"
            msg_param = {"content": text}
        else:
            msg_key = "sampleMarkdown"
            msg_param = {"title": "Octop", "text": text}

        is_group = chat_type == "group" or str(meta.get("conversation_type", "1")) != "1"
        if is_group:
            open_conv_id = str(meta.get("conversation_id") or subject_id or "").strip()
            if not open_conv_id:
                logger.error("DingTalk OpenAPI group send requires conversation_id")
                return
            url = f"{_API_BASE}/v1.0/robot/groupMessages/send"
            payload: dict[str, Any] = {
                "robotCode": self._config.effective_robot_code,
                "openConversationId": open_conv_id,
                "msgKey": msg_key,
                "msgParam": json.dumps(msg_param, ensure_ascii=False),
            }
        else:
            target_user_id = str(meta.get("sender_id") or meta.get("to_handle") or subject_id)
            url = f"{_API_BASE}/v1.0/robot/oToMessages/batchSend"
            payload = {
                "robotCode": self._config.effective_robot_code,
                "userIds": [target_user_id],
                "msgKey": msg_key,
                "msgParam": json.dumps(msg_param, ensure_ascii=False),
            }

        try:
            async with http.post(url, headers=headers, json=payload) as resp:
                data = await resp.json()
                if "processQueryKey" not in data and "requestId" not in data:
                    logger.error("DingTalk OpenAPI send failed: %s", data)
                else:
                    self.note_outbound()
        except (aiohttp.ClientError, TimeoutError, json.JSONDecodeError, UnicodeDecodeError):
            logger.exception("HTTP error sending DingTalk OpenAPI message")

    def _build_open_space_delivery(self, subject: ChannelSubject) -> dict[str, Any] | None:
        """Build DingTalk card ``openSpaceId`` and deliver model for DM or group."""
        meta = subject.metadata or {}
        is_group = subject.chat_type == "group" or str(meta.get("conversation_type", "1")) == "2"
        if is_group:
            conv_id = str(meta.get("conversation_id") or subject.subject_id or "").strip()
            if not conv_id:
                return None
            return {
                "openSpaceId": f"dtv1.card//IM_GROUP.{conv_id}",
                "imGroupOpenSpaceModel": {"supportForward": True},
                "imGroupOpenDeliverModel": {"robotCode": self._config.effective_robot_code},
            }
        user_id = str(meta.get("sender_id") or meta.get("to_handle") or subject.subject_id or "").strip()
        if not user_id:
            return None
        return {
            "openSpaceId": f"dtv1.card//IM_ROBOT.{user_id}",
            "imRobotOpenSpaceModel": {"supportForward": True},
            "imRobotOpenDeliverModel": {"spaceType": "IM_ROBOT"},
        }

    def approval_card(self, subject: ChannelSubject, prompt: object) -> object | None:
        from octop_gateway.approval import ApprovalPrompt, dingtalk_card_params

        template_id = (self._config.approval_card_template_id or "").strip()
        if (
            not template_id
            or not isinstance(prompt, ApprovalPrompt)
            or not prompt.choices
            or prompt.multi_select
            or len(prompt.choices) > 6
        ):
            return None
        meta = subject.metadata or {}
        is_group = subject.chat_type == "group" or str(meta.get("conversation_type", "1")) == "2"
        params = dingtalk_card_params(prompt)
        params["octop_conversation_type"] = "2" if is_group else "1"
        params["octop_conversation_id"] = str(
            meta.get("conversation_id") or (subject.subject_id if is_group else "") or ""
        )
        params["octop_sender_id"] = str(meta.get("sender_id") or meta.get("to_handle") or subject.subject_id or "")
        return {
            "cardTemplateId": template_id,
            "cardParamMap": params,
        }

    async def send_approval_card(self, subject: ChannelSubject, card: object) -> bool:
        if not isinstance(card, dict):
            return False
        template_id = str(card.get("cardTemplateId") or "").strip()
        param_map = card.get("cardParamMap")
        if not template_id or not isinstance(param_map, dict):
            return False
        await self._finalize_open_stream_card(subject.subject_id, subject)
        space = self._build_open_space_delivery(subject)
        if space is None:
            return False
        track_id = f"approval-{uuid.uuid4().hex}"
        body: dict[str, Any] = {
            "cardTemplateId": template_id,
            "outTrackId": track_id,
            "callbackType": "STREAM",
            "cardData": {"cardParamMap": param_map},
            **space,
        }
        try:
            http = await self._ensure_http()
            headers = await self._get_auth_headers()
            self._mark_receipt_attempted()
            async with http.post(f"{_API_BASE}/v1.0/card/instances/createAndDeliver", headers=headers, json=body) as r:
                if r.status not in (200, 201):
                    resp_text = await r.text()
                    logger.warning("DingTalk approval card failed (%d): %s", r.status, resp_text[:200])
                    return False
            self.note_outbound()
            self._mark_receipt_delivered()
            return True
        except (aiohttp.ClientError, TimeoutError, RuntimeError):
            logger.warning("DingTalk send_approval_card failed; falling back to text", exc_info=True)
            return False

    def replace_approval_card(self, decision: object, source: object = None) -> object | None:
        from octop_gateway.approval import ApprovalDecision, dingtalk_settled_card_params

        if not isinstance(decision, ApprovalDecision):
            return None
        params = source if isinstance(source, dict) else {}
        return dingtalk_settled_card_params(
            str(params.get("octop_approval_title") or ""),
            str(params.get("octop_approval_body") or ""),
            decision.label,
        )

    def _handle_card_callback(self, callback_data: dict[str, Any]) -> dict[str, Any] | str:
        """Process a DingTalk Stream interactive card button click."""
        from octop_gateway.approval import ApprovalDecision, approval_callback_metadata, choice_reply_text

        raw_content = callback_data.get("content")
        if isinstance(raw_content, str):
            try:
                content = json.loads(raw_content)
            except ValueError:
                content = {}
        elif isinstance(raw_content, dict):
            content = raw_content
        else:
            content = {}

        private_data = content.get("cardPrivateData") if isinstance(content.get("cardPrivateData"), dict) else content
        params = private_data.get("params") if isinstance(private_data.get("params"), dict) else {}
        request_id = str(params.get("octop_approval_request_id") or params.get("request_id") or "").strip()
        action_ids = private_data.get("actionIds")
        fallback_action = str(action_ids[0] or "") if isinstance(action_ids, list) and action_ids else ""
        choice_id = str(
            params.get("octop_approval_choice_id") or params.get("choice_id") or fallback_action or ""
        ).strip()
        if not request_id or not choice_id:
            return "OK"

        decision = self.accept_approval_click(
            request_id,
            choice_id,
            str(params.get("octop_approval_settled") or ""),
        )
        if isinstance(decision, ApprovalDecision):
            reply_text = decision.reply_text
            first = decision.first
            settled = self.replace_approval_card(decision, params)
        else:
            reply_text = choice_reply_text(request_id, choice_id)
            first = True
            settled = None

        if first and reply_text.strip():
            operator_id = str(callback_data.get("userId") or params.get("octop_sender_id") or "").strip()
            space_type = str(callback_data.get("spaceType") or "").upper()
            conv_type = str(params.get("octop_conversation_type") or ("2" if "GROUP" in space_type else "1"))
            conv_id = str(
                params.get("octop_conversation_id") or (callback_data.get("spaceId") if conv_type == "2" else "") or ""
            ).strip()
            stream_payload: dict[str, Any] = {
                "sender_id": operator_id or "unknown",
                "sender_nick": "",
                "conversation_id": conv_id,
                "conversation_type": conv_type,
                "msg_id": f"card:{request_id}:{choice_id}",
                "msgtype": "text",
                "text": {"content": reply_text},
            }
            if isinstance(decision, ApprovalDecision):
                stream_payload["_octop_hitl_callback"] = approval_callback_metadata(decision)
            self._handle_stream_message(stream_payload)

        if isinstance(settled, dict):
            return {
                "cardUpdateOptions": {"updateCardDataByKey": True},
                "cardData": {"cardParamMap": settled},
            }
        return "OK"

    @staticmethod
    def _ai_card_param_map(markdown: str, flow_status: str) -> dict[str, str]:
        return {
            "flowStatus": flow_status,
            "msgContent": markdown,
            "staticMsgContent": "",
            "sys_full_json_obj": json.dumps(
                {"order": ["msgTitle", "msgContent", "staticMsgContent", "msgButtons"]},
                ensure_ascii=False,
            ),
        }

    async def _ai_card_start(self, subject: ChannelSubject, initial_markdown: str) -> str | None:
        """Create and deliver a DingTalk AI streaming card, returning ``outTrackId``."""
        space = self._build_open_space_delivery(subject)
        if space is None:
            return None
        track_id = f"ai-{uuid.uuid4().hex}"
        body: dict[str, Any] = {
            "cardTemplateId": self._config.ai_card_template_id,
            "outTrackId": track_id,
            "callbackType": "STREAM",
            "cardData": {"cardParamMap": self._ai_card_param_map(initial_markdown, _AI_CARD_STATUS_PROCESSING)},
            **space,
        }
        try:
            http = await self._ensure_http()
            headers = await self._get_auth_headers()
            await self._acquire_rate_slot()
            self._mark_receipt_attempted()
            async with http.post(f"{_API_BASE}/v1.0/card/instances/createAndDeliver", headers=headers, json=body) as r:
                if r.status not in (200, 201):
                    resp_text = await r.text()
                    logger.info(
                        "DingTalk AI streaming card unavailable (HTTP %d), falling back to Markdown: %s",
                        r.status,
                        resp_text[:160],
                    )
                    self._ai_card_unavailable = True
                    return None
            self.note_outbound()
            self._mark_receipt_delivered()
            return track_id
        except (aiohttp.ClientError, TimeoutError, RuntimeError):
            logger.info("DingTalk AI streaming card start failed; falling back to Markdown", exc_info=True)
            self._ai_card_unavailable = True
            return None

    async def _ai_card_put_status(self, track_id: str, markdown: str, flow_status: str) -> bool:
        body = {
            "outTrackId": track_id,
            "cardData": {"cardParamMap": self._ai_card_param_map(markdown, flow_status)},
        }
        try:
            http = await self._ensure_http()
            headers = await self._get_auth_headers()
            async with http.put(f"{_API_BASE}/v1.0/card/instances", headers=headers, json=body) as resp:
                return resp.status in (200, 201, 204)
        except (aiohttp.ClientError, TimeoutError, RuntimeError):
            logger.debug("DingTalk AI card status update failed: track=%s", track_id[:16], exc_info=True)
            return False

    async def _ai_card_stream_update(
        self,
        state: _ActiveDingTalkStream,
        markdown: str,
        *,
        finished: bool = False,
        failed: bool = False,
    ) -> bool:
        if not state.track_id:
            return False
        if (
            not state.inputting_marked
            and not finished
            and not failed
            and await self._ai_card_put_status(state.track_id, markdown, _AI_CARD_STATUS_INPUTTING)
        ):
            state.inputting_marked = True
        body = {
            "outTrackId": state.track_id,
            "guid": uuid.uuid1().hex,
            "key": "msgContent",
            "content": markdown,
            "isFull": True,
            "isFinalize": finished,
            "isError": failed,
        }
        try:
            http = await self._ensure_http()
            headers = await self._get_auth_headers()
            self._mark_receipt_attempted()
            async with http.put(f"{_API_BASE}/v1.0/card/streaming", headers=headers, json=body) as resp:
                if resp.status not in (200, 201, 204):
                    return False
            self.note_outbound()
            self._mark_receipt_delivered()
            state.body_text = markdown
            if finished:
                await self._ai_card_put_status(state.track_id, markdown, _AI_CARD_STATUS_FINISHED)
            elif failed:
                await self._ai_card_put_status(state.track_id, markdown, _AI_CARD_STATUS_FAILED)
            return True
        except (aiohttp.ClientError, TimeoutError, RuntimeError):
            logger.debug("DingTalk AI card streaming update failed", exc_info=True)
            return False

    async def _finalize_open_stream_card(self, subject_id: str, subject: ChannelSubject) -> None:
        state = self._active_stream_cards.get(subject_id)
        if state is None:
            return
        pending = "".join(state.pending_parts).strip() if state.pending_parts else ""
        final_body = self._clean_output(pending) if pending else state.body_text.strip()
        if state.pending_parts is not None:
            state.pending_parts.clear()
        if state.track_id:
            if final_body:
                await self._ai_card_stream_update(state, final_body, finished=True)
            else:
                await self._ai_card_put_status(state.track_id, "", _AI_CARD_STATUS_FINISHED)
            state.track_id = None
            state.body_text = ""
            state.inputting_marked = False
        elif final_body:
            state.body_text = ""
            await self._send_text(subject, final_body)

    # =========================================================================
    # A2UI progress card (CollapsiblePanel + final Markdown answer)
    # =========================================================================

    def _build_a2ui_open_space_delivery(self, subject: ChannelSubject) -> dict[str, Any] | None:
        """Build A2UI card ``openSpaceId`` and deliver model for DM or group.

        The A2UI create endpoint only accepts forwarding disabled, so the
        ``*OpenSpaceModel`` blocks are omitted (no forwarding by default).
        """
        meta = subject.metadata or {}
        is_group = subject.chat_type == "group" or str(meta.get("conversation_type", "1")) == "2"
        if is_group:
            conv_id = str(meta.get("conversation_id") or subject.subject_id or "").strip()
            if not conv_id:
                return None
            return {
                "openSpaceId": f"dtv1.card//IM_GROUP.{conv_id}",
                "imGroupOpenDeliverModel": {"robotCode": self._config.effective_robot_code},
            }
        user_id = str(meta.get("sender_id") or meta.get("to_handle") or subject.subject_id or "").strip()
        if not user_id:
            return None
        return {
            "openSpaceId": f"dtv1.card//IM_ROBOT.{user_id}",
            "imRobotOpenDeliverModel": {"robotCode": self._config.effective_robot_code},
        }

    async def _a2ui_create(self, subject: ChannelSubject, card: DingTalkA2UICard) -> str | None:
        """Create and deliver the A2UI running-frame card; return ``outTrackId``."""
        space = self._build_a2ui_open_space_delivery(subject)
        if space is None:
            return None
        track_id = f"a2ui-{uuid.uuid4().hex}"
        body = card.creation_payload(track_id=track_id, space=space)
        try:
            http = await self._ensure_http()
            headers = await self._get_auth_headers()
            self._mark_receipt_attempted()
            async with http.post(
                f"{_API_BASE}/v1.0/card/ai/instances/createAndDeliver",
                headers=headers,
                json=body,
            ) as resp:
                status = resp.status
                raw = await resp.text()
            if status not in (200, 201):
                logger.warning(
                    "DingTalk A2UI card unavailable (HTTP %d): %s; falling back to Markdown",
                    status,
                    raw[:200],
                )
                self._a2ui_unavailable = True
                return None
            try:
                data = json.loads(raw) if raw else {}
            except json.JSONDecodeError:
                data = {}
            if isinstance(data, dict):
                if data.get("success") is False:
                    logger.warning("DingTalk A2UI card creation rejected: %s", raw[:200])
                    return None
                result = data.get("result")
                if isinstance(result, dict):
                    deliveries = result.get("deliverResults")
                    if isinstance(deliveries, list):
                        for item in deliveries:
                            if isinstance(item, dict) and item.get("success") is False:
                                logger.warning(
                                    "DingTalk A2UI card delivery failed: %s",
                                    item.get("errorMsg", item),
                                )
                                return None
            self.note_outbound()
            self._mark_receipt_delivered()
            return track_id
        except (aiohttp.ClientError, TimeoutError, RuntimeError):
            logger.warning("DingTalk A2UI card creation failed; falling back to Markdown", exc_info=True)
            self._a2ui_unavailable = True
            return None

    async def _a2ui_update(
        self,
        track_id: str,
        messages: list[str],
        *,
        flow_status: str = "PROCESSING",
        annotations: list[dict[str, str]] | None = None,
    ) -> bool:
        """Push one incremental update (or terminal frame) to an A2UI card."""
        if not track_id or not messages:
            return False
        body: dict[str, Any] = {
            "outTrackId": track_id,
            "outUpdateId": new_out_update_id(),
            "flowStatus": flow_status,
            "a2uiMessages": messages,
        }
        if annotations:
            body["a2uiAnnotations"] = annotations
        try:
            http = await self._ensure_http()
            headers = await self._get_auth_headers()
            self._mark_receipt_attempted()
            async with http.put(
                f"{_API_BASE}/v1.0/card/ai/instances/update",
                headers=headers,
                json=body,
            ) as resp:
                if resp.status not in (200, 201, 204):
                    text = await resp.text()
                    logger.warning("DingTalk A2UI card update failed (HTTP %d): %s", resp.status, text[:200])
                    return False
            self.note_outbound()
            self._mark_receipt_delivered()
            return True
        except (aiohttp.ClientError, TimeoutError, RuntimeError):
            logger.warning("DingTalk A2UI card update failed", exc_info=True)
            return False

    @staticmethod
    def _a2ui_tool_label(event: MessageEvent) -> str:
        meta = event.metadata or {}
        for key in ("tool_hint_text", "tool_name"):
            value = str(meta.get(key) or "").strip()
            if value:
                return value
        return "tool"

    @staticmethod
    def _strip_think_text(text: str) -> str:
        cleaned = re.sub(r"<think>.*?</think>", "", text, flags=re.DOTALL)
        cleaned = re.sub(r"<think>.*$", "", cleaned, flags=re.DOTALL)
        return cleaned.strip()

    async def _process_inbound_a2ui(
        self,
        message: InboundMessage,
        subject: ChannelSubject,
        card: DingTalkA2UICard,
    ) -> bool:
        """Stream one turn into a single DingTalk A2UI card.

        The running frame was already delivered by :meth:`_a2ui_create`. Thinking
        events are never rendered; tool events become public step lines and the
        visible answer text is streamed into the ``answer`` Markdown component.
        """
        track_id = card.track_id
        if not track_id:
            return False
        interval = max(0.1, float(self._config.stream_update_interval))
        answer_parts: list[str] = []
        delta_buffer: list[str] = []
        in_think_tag = False
        filter_failed = False
        answer_published = False
        last_edit_at = 0.0
        succeeded = False
        events: Any = None

        def _append_delta(chunk: str) -> bool:
            nonlocal filter_failed, in_think_tag
            if not chunk or filter_failed:
                return False
            visible = chunk
            if in_think_tag:
                end_idx = visible.find("</think>")
                if end_idx == -1:
                    return False
                visible = visible[end_idx + len("</think>") :]
                in_think_tag = False
            if "<think>" in visible:
                visible = re.sub(r"<think>.*?</think>", "", visible, flags=re.DOTALL)
                start_idx = visible.find("<think>")
                if start_idx != -1:
                    visible = visible[:start_idx]
                    in_think_tag = True
            if not visible:
                return False
            filtered = self._filter_outbound_text(visible, clean=False)
            if filtered is None:
                filter_failed = True
                return False
            if filtered:
                delta_buffer.append(filtered)
                return True
            return False

        def _visible_answer() -> str:
            parts = [part.strip() for part in answer_parts if part and part.strip()]
            pending = "".join(delta_buffer).strip()
            if pending:
                parts.append(pending)
            return "\n\n".join(parts).strip()

        async def _update(
            messages: list[str],
            *,
            flow_status: str | None = None,
            annotations: list[dict[str, str]] | None = None,
        ) -> bool:
            nonlocal last_edit_at
            if not messages:
                return True
            status = flow_status or A2UI_FLOW_PROCESSING
            ok = await self._a2ui_update(track_id, messages, flow_status=status, annotations=annotations)
            if ok:
                last_edit_at = time.monotonic()
            return ok

        async def _commit_answer(*, force: bool = False) -> None:
            nonlocal answer_published
            if filter_failed:
                return
            text = _visible_answer()
            if not text or text == card.answer:
                return
            if not force and answer_published and (time.monotonic() - last_edit_at) < interval:
                return
            if await _update(card.on_answer(text)):
                answer_published = True

        def _commit_pending_to_parts() -> None:
            pending = "".join(delta_buffer).strip()
            delta_buffer.clear()
            if pending:
                answer_parts.append(pending)

        try:
            events = self._processor(message)
            async for event in events:
                ev_text = extract_text(event.content)
                ev_media = extract_media(event.content)
                if event.type == MessageEventType.DELTA and ev_text:
                    if _append_delta(ev_text):
                        await _commit_answer()
                elif event.type in (MessageEventType.THINKING, MessageEventType.THINKING_DELTA):
                    # Thinking stays on Octop's side; the card only shows progress.
                    continue
                elif event.type == MessageEventType.TOOL_START:
                    if self._config.a2ui_show_steps:
                        await _update(card.on_tool_start(self._a2ui_tool_label(event)))
                elif event.type == MessageEventType.TOOL_END:
                    if self._config.a2ui_show_steps:
                        await _update(card.on_tool_end(self._a2ui_tool_label(event)))
                elif event.type == MessageEventType.FLUSH:
                    in_think_tag = False
                    await _commit_answer(force=True)
                    _commit_pending_to_parts()
                elif event.type == MessageEventType.MESSAGE:
                    await _commit_answer(force=True)
                    _commit_pending_to_parts()
                    if ev_text:
                        visible = self._strip_think_text(ev_text)
                        filtered_message = self._filter_outbound_text(visible) if visible else ""
                        if filtered_message is None:
                            filter_failed = True
                        elif filtered_message.strip():
                            answer_parts.append(filtered_message.strip())
                            await _commit_answer(force=True)
                    for media in ev_media:
                        await self._send_media(subject, media)
                elif event.type == MessageEventType.ERROR:
                    error_text = event.error or "An unexpected error occurred."
                    await _update(card.fail(message=error_text), flow_status=A2UI_FLOW_ERROR)
                    return False
                elif event.type == MessageEventType.COMPLETED:
                    succeeded = True
                    break

            if succeeded and not filter_failed:
                tail = self._finish_outbound_text_filter(clean=False)
                if tail is None:
                    filter_failed = True
                elif tail:
                    delta_buffer.append(tail)
            elif filter_failed:
                self._suppress_outbound_text_filter_finish()

            if filter_failed:
                await self._a2ui_update(track_id, card.fail(), flow_status=A2UI_FLOW_ERROR)
                return False

            _commit_pending_to_parts()
            final_answer = _visible_answer()
            finished = await self._a2ui_update(
                track_id,
                card.finish(answer=final_answer),
                flow_status=A2UI_FLOW_FINISH,
                annotations=card.annotations(),
            )
            if not finished and final_answer:
                # The card update failed; deliver the answer as a plain Markdown reply.
                await self._send_text(subject, final_answer)
            return succeeded
        except Exception:  # pylint: disable=broad-except
            logger.exception(
                "Error processing DingTalk A2UI card: channel=%s session=%s",
                self.channel_id,
                message.channel_session_id,
            )
            if filter_failed:
                self._suppress_outbound_text_filter_finish()
            try:
                await self._a2ui_update(track_id, card.fail(), flow_status=A2UI_FLOW_ERROR)
            except Exception:  # pylint: disable=broad-except
                logger.debug("Failed to mark DingTalk A2UI card as failed", exc_info=True)
            return False
        finally:
            if events is not None:
                await close_event_stream(events)

    async def _process_inbound(self, message: InboundMessage, subject: ChannelSubject) -> bool:
        """Stream via A2UI card, DingTalk AI Markdown card, or buffered Markdown."""
        mode = (self._config.streaming_mode or "").strip().lower()
        if mode == "a2ui" and not self._a2ui_unavailable:
            card = DingTalkA2UICard(
                surface_id=f"octop-{uuid.uuid4().hex[:20]}",
                running_title=self._config.a2ui_running_title,
                done_title=self._config.a2ui_done_title,
                failed_title=self._config.a2ui_failed_title,
                status_text=self._config.a2ui_status_text,
                show_steps=self._config.a2ui_show_steps,
            )
            track_id = await self._a2ui_create(subject, card)
            if track_id:
                return await self._process_inbound_a2ui(message, subject, card)
            # A2UI card unavailable (permission, feature flag, delivery failure):
            # fall through to the buffered Markdown path below.

        use_ai_card = (
            mode == "card"
            and not self._ai_card_unavailable
            and bool(self._config.ai_card_template_id)
            and bool(self._access_token or (self._config.app_key and self._config.app_secret))
        )
        if not use_ai_card:
            try:
                return await super()._process_inbound(message, subject)
            finally:
                self._tool_hint_at.pop(subject.subject_id, None)

        filtered_delta_parts: list[str] = []
        thinking_buffer: list[str] = []
        state = _ActiveDingTalkStream(pending_parts=filtered_delta_parts)
        self._active_stream_cards[subject.subject_id] = state
        show_thinking = self.should_show_thinking()
        filter_failed = False
        in_think_tag = False
        card_supported = True
        last_edit_at = 0.0
        succeeded = False
        interval = max(0.1, float(self._config.stream_update_interval))
        timeout_guard: ReplyTimeoutGuard | None = None

        def _append_delta(chunk: str) -> bool:
            nonlocal filter_failed, in_think_tag
            if not chunk or filter_failed:
                return False
            visible = chunk
            if not show_thinking:
                if in_think_tag:
                    end_idx = visible.find("</think>")
                    if end_idx == -1:
                        return False
                    visible = visible[end_idx + len("</think>") :]
                    in_think_tag = False
                if "<think>" in visible:
                    visible = re.sub(r"<think>.*?</think>", "", visible, flags=re.DOTALL)
                    start_idx = visible.find("<think>")
                    if start_idx != -1:
                        visible = visible[:start_idx]
                        in_think_tag = True
            if not visible:
                return False
            filtered = self._filter_outbound_text(visible, clean=False)
            if filtered is None:
                filter_failed = True
                return False
            if filtered:
                filtered_delta_parts.append(filtered)
                return True
            return False

        async def _send_filtered(text: str) -> None:
            nonlocal filter_failed
            if filter_failed:
                return
            filtered = self._filter_outbound_text(text, clean=True)
            if filtered is None:
                filter_failed = True
                return
            if filtered.strip():
                await self.reply_text(subject, filtered)

        async def _push_ai_snapshot(markdown: str, *, finished: bool = False) -> bool:
            nonlocal card_supported
            if not card_supported:
                return False
            if state.track_id is None:
                track_id = await self._ai_card_start(subject, markdown)
                if not track_id:
                    card_supported = False
                    return False
                state.track_id = track_id
            return await self._ai_card_stream_update(state, markdown, finished=finished)

        async def _flush_thinking() -> None:
            if not thinking_buffer:
                return
            thinking_text = "".join(thinking_buffer).strip()
            thinking_buffer.clear()
            if thinking_text and not filter_failed:
                formatted = self._constraints.thinking_template.format(content=thinking_text)
                await _send_filtered(formatted)

        async def _flush_deltas(*, reset_stream: bool = False) -> None:
            if filter_failed:
                filtered_delta_parts.clear()
                if reset_stream:
                    state.track_id = None
                    state.body_text = ""
                    state.inputting_marked = False
                return
            raw_joined = "".join(filtered_delta_parts)
            filtered_delta_parts.clear()
            final_text = self._clean_output(raw_joined)
            if final_text:
                chunks = split_markdown_chunks(final_text, _DINGTALK_MAX_TEXT_LEN) or [final_text]
                if state.track_id or card_supported:
                    ok = await _push_ai_snapshot(chunks[0], finished=True)
                    if not ok:
                        await self.reply_text(subject, chunks[0])
                    for extra in chunks[1:]:
                        await self.reply_text(subject, extra)
                else:
                    for chunk in chunks:
                        await self.reply_text(subject, chunk)
            elif state.track_id:
                await self._ai_card_stream_update(state, state.body_text, finished=True)
            if reset_stream:
                state.track_id = None
                state.body_text = ""
                state.inputting_marked = False

        if self._constraints.reply_timeout > 0:

            async def _on_reply_timeout() -> None:
                if self._constraints.timeout_strategy == "placeholder" and not self._has_outbound_text_filter():
                    placeholder = self._constraints.placeholder_text
                    if not await _push_ai_snapshot(placeholder):
                        await self._rate_limited_send(subject, placeholder)

            timeout_guard = ReplyTimeoutGuard(
                timeout=self._constraints.reply_timeout,
                on_timeout=_on_reply_timeout,
            )
            timeout_guard.start()

        events: Any = None
        try:
            events = self._processor(message)
            async for event in events:
                ev_text = extract_text(event.content)
                ev_media = extract_media(event.content)
                if event.type == MessageEventType.DELTA and ev_text:
                    if timeout_guard:
                        timeout_guard.cancel()
                    if _append_delta(ev_text) and not filter_failed and card_supported:
                        now = time.monotonic()
                        if now - last_edit_at >= interval:
                            current_text = self._clean_output("".join(filtered_delta_parts))
                            if current_text:
                                chunks = split_markdown_chunks(current_text, _DINGTALK_MAX_TEXT_LEN)
                                if chunks and await _push_ai_snapshot(chunks[0]):
                                    last_edit_at = now
                elif event.type == MessageEventType.THINKING and show_thinking:
                    if not filter_failed:
                        for part in event.content:
                            if isinstance(part, TextContent) and part.text:
                                formatted = self._constraints.thinking_template.format(content=part.text.strip())
                                await _send_filtered(formatted)
                elif event.type == MessageEventType.THINKING_DELTA and show_thinking:
                    if not filter_failed:
                        for part in event.content:
                            if isinstance(part, TextContent) and part.text:
                                thinking_buffer.append(part.text)
                elif event.type == MessageEventType.TOOL_START:
                    if timeout_guard:
                        timeout_guard.cancel()
                    if self._constraints.show_tool_hints and not filter_failed and not self._has_outbound_text_filter():
                        hint = tool_hint_message(event.metadata, self._constraints, phase="start")
                        filtered_hint = self._filter_outbound_text(hint, clean=True)
                        if filtered_hint is None:
                            filter_failed = True
                        elif filtered_hint.strip():
                            now = time.monotonic()
                            current_body = self._clean_output("".join(filtered_delta_parts))
                            display = f"{current_body}\n\n> {filtered_hint.strip()}" if current_body else filtered_hint
                            if card_supported and (state.track_id is None or now - last_edit_at >= interval):
                                if await _push_ai_snapshot(display):
                                    last_edit_at = now
                            elif not card_supported:
                                await self._on_tool_start(subject, event)
                elif event.type == MessageEventType.TOOL_END:
                    pass
                elif event.type == MessageEventType.FLUSH:
                    in_think_tag = False
                    await _flush_thinking()
                    await _flush_deltas(reset_stream=True)
                elif event.type == MessageEventType.MESSAGE:
                    if timeout_guard:
                        timeout_guard.cancel()
                    await _flush_thinking()
                    await _flush_deltas(reset_stream=True)
                    if ev_text:
                        await _send_filtered(ev_text)
                    if not filter_failed:
                        for m in ev_media:
                            await self.reply_media(subject, m)
                elif event.type == MessageEventType.ERROR:
                    if timeout_guard:
                        timeout_guard.cancel()
                    error_text = event.error or "An unexpected error occurred."
                    if state.track_id:
                        await self._ai_card_stream_update(state, error_text, failed=True)
                        state.track_id = None
                    else:
                        await _send_filtered(error_text)
                    break
                elif event.type == MessageEventType.COMPLETED:
                    if timeout_guard:
                        timeout_guard.cancel()
                    succeeded = True
                    break

            if succeeded and not filter_failed:
                tail = self._finish_outbound_text_filter(clean=False)
                if tail is None:
                    filter_failed = True
                elif tail:
                    filtered_delta_parts.append(tail)
            elif filter_failed:
                self._suppress_outbound_text_filter_finish()

            if filter_failed:
                filtered_delta_parts.clear()
                thinking_buffer.clear()
                if state.track_id:
                    await self._ai_card_put_status(state.track_id, state.body_text, _AI_CARD_STATUS_FINISHED)
                    state.track_id = None
                return False

            await _flush_thinking()
            await _flush_deltas()
            return succeeded
        except Exception:  # pylint: disable=broad-except
            logger.exception(
                "Error processing DingTalk stream message: channel=%s session=%s",
                self.channel_id,
                message.channel_session_id,
            )
            if timeout_guard:
                timeout_guard.cancel()
            if state.track_id:
                await self._ai_card_stream_update(
                    state,
                    "An error occurred while processing your message.",
                    failed=True,
                )
                state.track_id = None
            else:
                await _send_filtered("An error occurred while processing your message.")
            if filter_failed:
                self._suppress_outbound_text_filter_finish()
            return False
        finally:
            self._active_stream_cards.pop(subject.subject_id, None)
            self._tool_hint_at.pop(subject.subject_id, None)
            if timeout_guard:
                timeout_guard.cancel()
            if events is not None:
                await close_event_stream(events)

    async def _send_media_message(
        self,
        subject_id: str,
        media_type: str,
        media_id: str,
        meta: dict[str, Any],
        *,
        filename: str = "",
    ) -> None:
        """Send a media message (image/file/voice) via DingTalk OpenAPI.

        Constructs the appropriate msgKey and msgParam for the media type.
        """
        http = await self._ensure_http()
        headers = await self._get_auth_headers()
        url = f"{_API_BASE}/v1.0/robot/oToMessages/batchSend"

        # Map media type to DingTalk msgKey
        msg_key_map = {
            "image": "sampleImageMsg",
            "file": "sampleFile",
            "voice": "sampleAudio",
        }
        msg_key = msg_key_map.get(media_type, "sampleFile")

        # Build msg_param based on type
        if media_type == "image":
            msg_param = json.dumps({"photoURL": media_id})
        elif media_type == "file":
            resolved_filename = filename or "file"
            msg_param = json.dumps(
                {
                    "mediaId": media_id,
                    "fileName": resolved_filename,
                    "fileType": _file_type_for_name(resolved_filename),
                }
            )
        else:
            msg_param = json.dumps({"mediaId": media_id})

        # Session webhooks support text/Markdown replies but not uploaded media.
        # Direct chats use oToMessages/batchSend; group chats use groupMessages/send
        # when openConversationId (conversation_id) is available.
        is_group = str(meta.get("conversation_type", "1")) != "1"
        if is_group:
            open_conv_id = str(meta.get("conversation_id") or subject_id or "").strip()
            if not open_conv_id:
                raise RuntimeError("DingTalk group media send requires conversation_id")
            group_url = f"{_API_BASE}/v1.0/robot/groupMessages/send"
            payload_group = {
                "robotCode": self._config.effective_robot_code,
                "openConversationId": open_conv_id,
                "msgKey": msg_key,
                "msgParam": msg_param,
            }
            try:
                async with http.post(group_url, headers=headers, json=payload_group) as resp:
                    resp.raise_for_status()
                    data = await resp.json()
                    if "processQueryKey" not in data and "requestId" not in data:
                        raise RuntimeError(f"DingTalk group media send failed: {data}")
                return
            except RuntimeError:
                raise
            except (aiohttp.ClientError, TimeoutError, json.JSONDecodeError, UnicodeDecodeError) as e:
                raise RuntimeError(f"DingTalk OpenAPI group media send error: {e}") from e

        # DM via OpenAPI
        target_user_id = str(meta.get("sender_id") or meta.get("to_handle") or subject_id)
        payload_dm = {
            "robotCode": self._config.effective_robot_code,
            "userIds": [target_user_id],
            "msgKey": msg_key,
            "msgParam": msg_param,
        }

        try:
            async with http.post(url, headers=headers, json=payload_dm) as resp:
                resp.raise_for_status()
                data = await resp.json()
                if "processQueryKey" not in data and "requestId" not in data:
                    raise RuntimeError(f"DingTalk media send failed: {data}")
        except RuntimeError:
            raise
        except (aiohttp.ClientError, TimeoutError, json.JSONDecodeError, UnicodeDecodeError) as e:
            raise RuntimeError(f"DingTalk OpenAPI media send error: {e}") from e

    # =========================================================================
    # Media — fetch (with downloadCode auth) + upload
    # =========================================================================

    async def fetch_remote_media(self, url: str) -> tuple[bytes, str]:
        """Download from DingTalk: handles both URLs and downloadCodes.

        Non-http identifiers are DingTalk ``downloadCode`` values.  Resolve
        them to a short-lived URL through ``messageFiles/download`` before
        fetching the actual bytes.
        """
        http = await self._ensure_http()
        download_url = url
        if not url.startswith(("http://", "https://")):
            headers = await self._get_auth_headers()
            resolve_url = f"{_API_BASE}/v1.0/robot/messageFiles/download"
            payload = {
                "downloadCode": url,
                "robotCode": self._config.effective_robot_code,
            }
            async with http.post(resolve_url, headers=headers, json=payload) as resp:
                resp.raise_for_status()
                result = await resp.json()
            download_url = str(result.get("downloadUrl") or "")
            if not download_url.startswith(("http://", "https://")):
                raise RuntimeError("DingTalk message file response missing a valid downloadUrl")

        async with http.get(download_url) as resp:
            resp.raise_for_status()
            content_type = resp.content_type or "application/octet-stream"
            return await resp.read(), content_type

    async def _upload_to_dingtalk(self, part: ContentPart, media_type: str) -> str:
        """Upload media bytes to DingTalk and return the media_id.

        Reads bytes via :meth:`load_media_bytes` so the source can be a
        MediaBackend key, an external URL, or a downloadCode.
        """
        data, content_type = await self.load_media_bytes(part)
        http = await self._ensure_http()
        token = await self._refresh_token()

        # Use legacy OAPI for media upload (more reliable)
        url = f"{_OAPI_BASE}/media/upload?access_token={token}&type={media_type}"

        form = aiohttp.FormData()
        form.add_field("type", media_type)
        form.add_field(
            "media",
            data,
            filename=_upload_filename(part, media_type),
            content_type=content_type or _mime_for_type(media_type),
        )

        try:
            async with http.post(url, data=form) as resp:
                result = await resp.json()
                media_id = result.get("media_id")
                if not media_id:
                    raise RuntimeError(f"DingTalk media upload failed: {result.get('errmsg', result)}")
                return media_id  # type: ignore[no-any-return]
        except RuntimeError:
            raise
        except (aiohttp.ClientError, TimeoutError, json.JSONDecodeError, UnicodeDecodeError) as e:
            raise RuntimeError(f"DingTalk media upload HTTP error: {e}") from e

    # =========================================================================
    # Inbound Parsing
    # =========================================================================

    def parse_inbound(self, raw_payload: Any) -> InboundMessage:
        """Parse a DingTalk stream callback payload into InboundMessage.

        Expected payload structure (from _DingTalkMessageHandler):
            {
                "sender_id": str,          # staffId / openId of sender
                "sender_nick": str,        # display name
                "sender_corp_id": str,     # corp ID
                "conversation_id": str,    # conversation identifier
                "conversation_type": str,  # "1" = DM, "2" = group
                "msg_id": str,             # message ID
                "msgtype": str,            # "text", "richText", "picture", etc.
                "text": {"content": str},  # for text messages
                "content": Any,            # raw content for other types
                "webhook_url": str,        # reply webhook
                "create_at": int,          # timestamp in ms
            }
        """
        if isinstance(raw_payload, InboundMessage):
            return raw_payload

        if not isinstance(raw_payload, dict):
            raise ValueError(f"DingTalkChannel.parse_inbound expects dict, got {type(raw_payload)}")

        sender_id = raw_payload.get("sender_id", "unknown")
        sender_nick = raw_payload.get("sender_nick", "")
        conversation_id = raw_payload.get("conversation_id", "")
        conversation_type = str(raw_payload.get("conversation_type", "1"))
        msgtype = raw_payload.get("msgtype", "text")
        msg_id = raw_payload.get("msg_id", "")

        # Build session key
        session_id = self._stream_session_id or "dingtalk-unconnected"

        # Parse timestamp
        timestamp = time.time()
        create_at = raw_payload.get("create_at")
        if create_at:
            with contextlib.suppress(ValueError, TypeError):
                timestamp = int(create_at) / 1000.0

        # Parse content parts
        is_group = conversation_type == "2" and bool(conversation_id)
        parts = self._parse_content_parts(msgtype, raw_payload)
        if is_group and parts:
            parts = strip_at_mention_from_parts(parts, bot_name=self._config.bot_name)

        # Build metadata for routing
        subject_id = conversation_id if is_group else sender_id
        chat_type: Literal["direct", "group"] = "group" if is_group else "direct"
        metadata: dict[str, Any] = {
            "msg_id": msg_id,
            "message_id": msg_id,
            "conversation_id": conversation_id,
            "conversation_type": conversation_type,
            "chat_type": chat_type,
            "sender_id": sender_id,
            "sender_nick": sender_nick,
            "sender_name": sender_nick or sender_id,
            "to_handle": subject_id,
            "bot_mentioned": True,
        }

        # Include webhook URL for reply-mode sending
        webhook_url = raw_payload.get("webhook_url", "")
        if webhook_url:
            metadata["webhook_url"] = webhook_url
        webhook_expires_at = raw_payload.get("webhook_expires_at")
        if webhook_expires_at is not None:
            with contextlib.suppress(ValueError, TypeError):
                metadata["webhook_expires_at"] = float(webhook_expires_at)

        from octop_gateway.approval import attach_callback_metadata

        attach_callback_metadata(metadata, raw_payload)

        return InboundMessage(
            channel_id=self.channel_id,
            channel_type=self.channel_type,
            tenant_id=self._tenant_id,
            channel_subject=ChannelSubject(
                subject_id=subject_id,
                chat_type=chat_type,
                display_name=sender_nick if not is_group else conversation_id,
                metadata=metadata,
            ),
            channel_session_id=session_id,
            content=parts,
            metadata=metadata,
            timestamp=timestamp,
        )

    def _parse_content_parts(self, msgtype: str, payload: dict[str, Any]) -> list[ContentPart]:
        """Convert DingTalk message content into ContentPart list."""
        parts: list[ContentPart] = []

        if msgtype == "text":
            text_data = payload.get("text", {})
            content = text_data.get("content", "") if isinstance(text_data, dict) else str(text_data)
            if content:
                parts.append(TextContent(text=content))

        elif msgtype == "richText":
            # Rich text with multiple sections
            rich_text = payload.get("content", {})
            text = self._extract_rich_text(rich_text)
            if text:
                parts.append(TextContent(text=text))

        elif msgtype == "picture":
            # Image message
            picture_url = payload.get("content", {}).get("downloadCode", "")
            if not picture_url:
                picture_url = payload.get("content", {}).get("pictureDownloadCode", "")
            if picture_url:
                parts.append(ImageContent(url=picture_url))
            else:
                parts.append(TextContent(text="[Image]"))

        elif msgtype == "file":
            # File message
            file_info = payload.get("content", {})
            download_code = file_info.get("downloadCode", "")
            filename = file_info.get("fileName", "file")
            if download_code:
                parts.append(FileContent(url=download_code, filename=filename))
            else:
                parts.append(TextContent(text=f"[File: {filename}]"))

        elif msgtype == "audio":
            # Voice message
            audio_info = payload.get("content", {})
            download_code = audio_info.get("downloadCode", "")
            duration = audio_info.get("duration")
            if download_code:
                parts.append(AudioContent(url=download_code, duration=duration))
            else:
                parts.append(TextContent(text="[Audio]"))

        else:
            # Unknown type
            logger.debug("Unknown DingTalk msgtype: %s", msgtype)
            parts.append(TextContent(text=f"[Unsupported message type: {msgtype}]"))

        if not parts:
            parts.append(TextContent(text=""))

        return parts

    @staticmethod
    def _strip_at_mention(text: str, *, bot_name: str = "") -> str:
        """Remove ``@bot`` mention from group message text."""
        return strip_at_mention(text, bot_name=bot_name)

    @staticmethod
    def _extract_rich_text(content: Any) -> str:
        """Extract plain text from DingTalk richText content structure.

        Rich text format: {"richText": [{"text": str, "type": str, ...}]}
        """
        if not isinstance(content, dict):
            return str(content) if content else ""

        rich_text_items = content.get("richText", [])
        if not isinstance(rich_text_items, list):
            return ""

        text_parts: list[str] = []
        for item in rich_text_items:
            if not isinstance(item, dict):
                continue
            text = item.get("text", "")
            if text:
                text_parts.append(text)

        return "".join(text_parts)


# =============================================================================
# Stream callback handler
# =============================================================================


try:
    from dingtalk_stream import AckMessage as _AckMessage
    from dingtalk_stream import CallbackHandler as _CallbackHandlerBase
    from dingtalk_stream import ChatbotHandler as _ChatbotHandlerBase
except ImportError:  # pragma: no cover - dependency declared, kept for import safety
    _AckMessage = None
    _CallbackHandlerBase = object
    _ChatbotHandlerBase = object


# dingtalk-stream has no type stubs for its dynamically imported handler base.
class _DingTalkMessageHandler(_ChatbotHandlerBase):  # type: ignore[misc]
    """Callback handler for dingtalk-stream ChatbotMessage events.

    Must subclass ``ChatbotHandler`` so ``DingTalkStreamClient.pre_start()`` and
    ``raw_process()`` find the SDK-required interface (see Octop #73).
    """

    def __init__(self, channel: DingTalkChannel) -> None:
        super().__init__()
        self._channel = channel

    async def process(self, callback: Any) -> tuple[int, str]:
        """Handle incoming chatbot message from stream.

        Extracts relevant fields and forwards to channel for async processing.
        """
        try:
            data = getattr(callback, "data", None) or {}
            if isinstance(data, str):
                data = json.loads(data)
            if not isinstance(data, dict):
                data = {}

            # Extract standard fields from the chatbot message
            raw_payload: dict[str, Any] = {
                "sender_id": data.get("senderStaffId", data.get("senderId", "")),
                "sender_nick": data.get("senderNick", ""),
                "sender_corp_id": data.get("senderCorpId", ""),
                "conversation_id": data.get("conversationId", ""),
                "conversation_type": data.get("conversationType", "1"),
                "msg_id": data.get("msgId", ""),
                "msgtype": data.get("msgtype", "text"),
                "text": data.get("text", {}),
                "content": data.get("content", {}),
                "create_at": data.get("createAt"),
            }

            # Extract webhook URL and expiry timestamp for reply (if present)
            session_webhook = data.get("sessionWebhook", "")
            if session_webhook:
                raw_payload["webhook_url"] = session_webhook
            expired_ms = data.get("sessionWebhookExpiredTime")
            if expired_ms:
                with contextlib.suppress(ValueError, TypeError):
                    raw_payload["webhook_expires_at"] = float(expired_ms) / 1000.0

            # Dispatch to channel
            self._channel._handle_stream_message(raw_payload)

            if _AckMessage is None:
                return 200, "OK"
            return _AckMessage.STATUS_OK, "OK"

        except Exception:  # pylint: disable=broad-except
            # This is the SDK callback boundary; malformed events must be acknowledged safely.
            logger.exception("Error in DingTalk stream message handler")
            if _AckMessage is None:
                return 500, "handler error"
            return _AckMessage.STATUS_SYSTEM_EXCEPTION, "handler error"


class _DingTalkCardCallbackHandler(_CallbackHandlerBase):  # type: ignore[misc]
    """Callback handler for DingTalk Stream interactive card button events."""

    def __init__(self, channel: DingTalkChannel) -> None:
        super().__init__()
        self._channel = channel

    async def process(self, callback: Any) -> tuple[int, Any]:
        try:
            data = getattr(callback, "data", None) or {}
            if isinstance(data, str):
                data = json.loads(data)
            if not isinstance(data, dict):
                data = {}
            response = self._channel._handle_card_callback(data)
            if _AckMessage is None:
                return 200, response
            return _AckMessage.STATUS_OK, response
        except Exception:  # pylint: disable=broad-except
            logger.exception("Error in DingTalk card callback handler")
            if _AckMessage is None:
                return 500, "handler error"
            return _AckMessage.STATUS_SYSTEM_EXCEPTION, "handler error"


# =============================================================================
# Module-level helpers
# =============================================================================


def _extension_for_type(media_type: str) -> str:
    """Get default file extension for a DingTalk media type."""
    return {
        "image": "png",
        "voice": "amr",
        "file": "bin",
    }.get(media_type, "bin")


def _file_type_for_name(filename: str) -> str:
    """Return the extension expected by DingTalk's ``sampleFile`` template."""
    basename = filename.rsplit("/", 1)[-1]
    if "." not in basename:
        return "file"
    return basename.rsplit(".", 1)[-1].lower() or "file"


def _upload_filename(part: ContentPart, media_type: str) -> str:
    """Preserve file names so DingTalk can infer the uploaded media type."""
    if isinstance(part, FileContent) and part.filename:
        return part.filename
    return f"upload.{_extension_for_type(media_type)}"


def _mime_for_type(media_type: str) -> str:
    """Get default MIME type for a DingTalk media type."""
    return {
        "image": "image/png",
        "voice": "audio/amr",
        "file": "application/octet-stream",
    }.get(media_type, "application/octet-stream")
