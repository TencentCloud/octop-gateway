"""Integration tests for DingTalk channel.

Tests DingTalk API connectivity including:
- Access token retrieval via OAuth2
- Bot info query

Run with: pytest tests/channels/test_dingtalk.py -m integration
Requires: DINGTALK_APP_KEY and DINGTALK_APP_SECRET environment variables
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import pytest

from octop_gateway.channels.dingtalk import (
    DingTalkChannel,
    DingTalkConfig,
    _DingTalkMessageHandler,
)
from octop_gateway.media import FileSystemMediaBackend
from octop_gateway.models import (
    ChannelSubject,
    FileContent,
    ImageContent,
    InboundMessage,
    MessageEvent,
)

# ---------------------------------------------------------------------------
# Test config
# ---------------------------------------------------------------------------

# DingTalk credentials not yet provided, leave empty for now
_DINGTALK_APP_KEY = os.environ.get("DINGTALK_APP_KEY", "")
_DINGTALK_APP_SECRET = os.environ.get("DINGTALK_APP_SECRET", "")


def _make_config() -> DingTalkConfig:
    return DingTalkConfig(
        app_key=_DINGTALK_APP_KEY,
        app_secret=_DINGTALK_APP_SECRET,
    )


def _has_dingtalk_creds() -> bool:
    return bool(_DINGTALK_APP_KEY and _DINGTALK_APP_SECRET)


async def _noop_processor(msg: InboundMessage):
    yield MessageEvent.completed()


# ---------------------------------------------------------------------------
# Unit tests (no network)
# ---------------------------------------------------------------------------


class TestDingTalkChannelUnit:
    """Unit tests for DingTalk channel logic."""

    def test_channel_id(self) -> None:
        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        assert ch.channel_type == "dingtalk"

    def test_parse_inbound_text(self) -> None:
        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        payload = {
            "msgtype": "text",
            "text": {"content": "hello dingtalk"},
            "sender_id": "staff_001",
            "sender_nick": "Test User",
            "conversation_id": "conv_123",
            "conversation_type": "1",
            "msg_id": "msg_dt_001",
            "webhook_url": "https://oapi.dingtalk.com/robot/sendBySession?session=xxx",
        }
        msg = ch.parse_inbound(payload)
        assert msg.channel_type == "dingtalk"
        assert "hello dingtalk" in msg.text
        assert msg.channel_subject is not None
        assert msg.channel_subject.subject_id == "staff_001"
        assert msg.channel_subject.chat_type == "direct"

    def test_parse_inbound_group_routes_by_conversation_id_and_deduplicates(self) -> None:
        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        payload = {
            "msgtype": "text",
            "text": {"content": "@Bot hello group"},
            "sender_id": "staff_group_member",
            "sender_nick": "Group Member",
            "conversation_id": "cid_group_999",
            "conversation_type": "2",
            "msg_id": "msg_dt_grp_1",
        }
        msg = ch.parse_inbound(payload)
        assert msg.channel_subject is not None
        assert msg.channel_subject.subject_id == "cid_group_999"
        assert msg.channel_subject.chat_type == "group"
        assert msg.metadata["sender_id"] == "staff_group_member"
        assert msg.metadata["bot_mentioned"] is True
        assert msg.text == "hello group"
        assert ch._is_duplicate("msg_dt_grp_1") is False
        assert ch._is_duplicate("msg_dt_grp_1") is True
        assert ch.dropped_duplicate == 1

    def test_parse_inbound_mention_stripping_group_vs_direct_and_bot_name(self) -> None:
        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)

        # Direct messages must keep @mentions (e.g. addressing an expert).
        dm = ch.parse_inbound(
            {
                "msgtype": "text",
                "text": {"content": "@代码专家 看看这个 PR"},
                "sender_id": "staff_001",
                "conversation_id": "conv_dm",
                "conversation_type": "1",
                "msg_id": "msg_dt_dm_at",
            }
        )
        assert dm.text == "@代码专家 看看这个 PR"

        # Group richText also strips the leading @bot mention (including \u2005).
        rich_grp = ch.parse_inbound(
            {
                "msgtype": "richText",
                "content": {"richText": [{"text": "@Bot\u2005请分析附件"}]},
                "sender_id": "staff_001",
                "conversation_id": "cid_group_999",
                "conversation_type": "2",
                "msg_id": "msg_dt_rich_at",
            }
        )
        assert rich_grp.text == "请分析附件"

        # Explicit bot_name strips trailing/exact bot mention without touching other @mentions.
        named_ch = DingTalkChannel(
            processor=_noop_processor,
            config=DingTalkConfig(app_key="test_key", app_secret="test_secret", bot_name="小卡拉米"),
        )
        named_grp = named_ch.parse_inbound(
            {
                "msgtype": "text",
                "text": {"content": "问一下 @代码专家 @小卡拉米"},
                "sender_id": "staff_001",
                "conversation_id": "cid_group_999",
                "conversation_type": "2",
                "msg_id": "msg_dt_named_at",
            }
        )
        assert named_grp.text == "问一下 @代码专家"

    def test_parse_inbound_with_webhook(self) -> None:
        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        webhook = "https://oapi.dingtalk.com/robot/sendBySession?session=abc"
        payload = {
            "msgtype": "text",
            "text": {"content": "hi"},
            "sender_id": "staff_002",
            "conversation_id": "conv_456",
            "conversation_type": "1",
            "msg_id": "msg_dt_002",
            "webhook_url": webhook,
        }
        msg = ch.parse_inbound(payload)
        assert msg.metadata.get("webhook_url") == webhook

    def test_parse_inbound_picture(self) -> None:
        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        payload = {
            "msgtype": "picture",
            "content": {"downloadCode": "img_download_001"},
            "sender_id": "staff_003",
            "conversation_id": "conv_789",
            "conversation_type": "1",
            "msg_id": "msg_dt_003",
        }
        msg = ch.parse_inbound(payload)
        assert len(msg.content) >= 1

    @pytest.mark.asyncio
    async def test_picture_download_code_is_resolved_and_persisted(self, tmp_path: Path) -> None:
        class FakeResponse:
            def __init__(
                self,
                *,
                json_body: dict[str, Any] | None = None,
                data: bytes = b"",
                content_type: str = "application/octet-stream",
            ) -> None:
                self._json_body = json_body or {}
                self._data = data
                self.content_type = content_type

            async def __aenter__(self) -> FakeResponse:
                return self

            async def __aexit__(self, *args: object) -> None:
                return None

            def raise_for_status(self) -> None:
                return None

            async def json(self) -> dict[str, Any]:
                return self._json_body

            async def read(self) -> bytes:
                return self._data

        class FakeHttp:
            def __init__(self) -> None:
                self.closed = False
                self.post_calls: list[dict[str, Any]] = []
                self.get_calls: list[str] = []

            def post(self, url: str, **kwargs: Any) -> FakeResponse:
                self.post_calls.append({"url": url, **kwargs})
                return FakeResponse(json_body={"downloadUrl": "https://download.example.test/photo.png"})

            def get(self, url: str) -> FakeResponse:
                self.get_calls.append(url)
                return FakeResponse(data=b"PNG-BYTES", content_type="image/png")

        config = DingTalkConfig(
            app_key="test_key",
            app_secret="test_secret",
            robot_code="robot_001",
        )
        ch = DingTalkChannel(
            processor=_noop_processor,
            config=config,
            channel_id="channel_001",
        )
        ch.set_media_backend(FileSystemMediaBackend(tmp_path))
        ch._access_token = "access-token"
        ch._token_expires_at = float("inf")
        http = FakeHttp()
        ch._http = http

        msg = ch.parse_inbound(
            {
                "msgtype": "picture",
                "content": {"downloadCode": "download-code-001"},
                "sender_id": "staff_003",
                "conversation_id": "conv_789",
                "conversation_type": "1",
                "msg_id": "msg_dt_003",
            }
        )
        await ch._persist_media(msg)

        image = msg.content[0]
        assert isinstance(image, ImageContent)
        assert image.local_path is not None
        assert image.mime_type == "image/png"
        assert image.size == len(b"PNG-BYTES")
        assert (tmp_path / image.local_path).read_bytes() == b"PNG-BYTES"
        assert http.post_calls == [
            {
                "url": "https://api.dingtalk.com/v1.0/robot/messageFiles/download",
                "headers": {
                    "x-acs-dingtalk-access-token": "access-token",
                    "Content-Type": "application/json",
                },
                "json": {
                    "downloadCode": "download-code-001",
                    "robotCode": "robot_001",
                },
            }
        ]
        assert http.get_calls == ["https://download.example.test/photo.png"]

    @pytest.mark.asyncio
    async def test_fetch_remote_media_uses_http_url_directly(self) -> None:
        class FakeResponse:
            content_type = "image/jpeg"

            async def __aenter__(self) -> FakeResponse:
                return self

            async def __aexit__(self, *args: object) -> None:
                return None

            def raise_for_status(self) -> None:
                return None

            async def read(self) -> bytes:
                return b"JPEG-BYTES"

        class FakeHttp:
            def __init__(self) -> None:
                self.closed = False
                self.get_calls: list[str] = []

            def get(self, url: str) -> FakeResponse:
                self.get_calls.append(url)
                return FakeResponse()

            def post(self, *_args: object, **_kwargs: object) -> FakeResponse:
                raise AssertionError("direct media URLs must not be resolved as downloadCodes")

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        http = FakeHttp()
        ch._http = http

        data, mime = await ch.fetch_remote_media("https://cdn.example.test/photo.jpg")

        assert data == b"JPEG-BYTES"
        assert mime == "image/jpeg"
        assert http.get_calls == ["https://cdn.example.test/photo.jpg"]

    @pytest.mark.asyncio
    async def test_direct_local_file_uses_openapi_even_with_session_webhook(self, tmp_path: Path) -> None:
        class FakeResponse:
            def __init__(self, body: dict[str, Any]) -> None:
                self._body = body

            async def __aenter__(self) -> FakeResponse:
                return self

            async def __aexit__(self, *args: object) -> None:
                return None

            def raise_for_status(self) -> None:
                return None

            async def json(self) -> dict[str, Any]:
                return self._body

        class FakeHttp:
            def __init__(self) -> None:
                self.closed = False
                self.post_calls: list[dict[str, Any]] = []

            def post(self, url: str, **kwargs: Any) -> FakeResponse:
                self.post_calls.append({"url": url, **kwargs})
                if "/media/upload" in url:
                    return FakeResponse({"errcode": 0, "media_id": "@media-pdf"})
                return FakeResponse({"processQueryKey": "query-001"})

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret", robot_code="robot_001")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        ch.set_media_backend(FileSystemMediaBackend(tmp_path))
        ch._access_token = "access-token"
        ch._token_expires_at = float("inf")
        http = FakeHttp()
        ch._http = http
        (tmp_path / "paper.pdf").write_bytes(b"PDF-BYTES")
        subject = ChannelSubject(
            subject_id="staff_001",
            metadata={
                "conversation_type": "1",
                "conversation_id": "cid-direct",
                "webhook_url": "https://oapi.dingtalk.com/robot/sendBySession?session=xxx",
            },
        )

        await ch._send_media(
            subject,
            FileContent(local_path="paper.pdf", filename="paper.pdf", mime_type="application/pdf"),
        )

        assert [call["url"] for call in http.post_calls] == [
            "https://oapi.dingtalk.com/media/upload?access_token=access-token&type=file",
            "https://api.dingtalk.com/v1.0/robot/oToMessages/batchSend",
        ]
        message_payload = http.post_calls[1]["json"]
        assert message_payload["msgKey"] == "sampleFile"
        assert json.loads(message_payload["msgParam"]) == {
            "mediaId": "@media-pdf",
            "fileName": "paper.pdf",
            "fileType": "pdf",
        }

    def test_stream_handler_has_pre_start(self) -> None:
        """SDK DingTalkStreamClient.pre_start() calls handler.pre_start()."""
        import dingtalk_stream

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        handler = _DingTalkMessageHandler(ch)

        assert isinstance(handler, dingtalk_stream.ChatbotHandler)
        # Must not raise AttributeError (Octop #73)
        handler.pre_start()

    @pytest.mark.asyncio
    async def test_stream_handler_process_dispatches(self) -> None:
        import dingtalk_stream

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        received: list[dict] = []
        ch._running = True
        ch._enqueue_callback = received.append

        handler = _DingTalkMessageHandler(ch)
        callback = dingtalk_stream.CallbackMessage()
        callback.data = {
            "senderStaffId": "staff_100",
            "senderNick": "Alice",
            "conversationId": "cid_1",
            "conversationType": "1",
            "msgId": "mid_1",
            "msgtype": "text",
            "text": {"content": "ping"},
            "sessionWebhook": "https://oapi.dingtalk.com/robot/sendBySession?session=x",
            "createAt": 1_700_000_000_000,
        }

        code, message = await handler.process(callback)
        assert code == dingtalk_stream.AckMessage.STATUS_OK
        assert message == "OK"
        assert len(received) == 1
        assert received[0]["sender_id"] == "staff_100"
        assert received[0]["webhook_url"].startswith("https://oapi.dingtalk.com/")
        assert received[0]["text"]["content"] == "ping"

    def test_stream_client_pre_start_with_handler(self) -> None:
        """Registering our handler must survive DingTalkStreamClient.pre_start()."""
        import dingtalk_stream

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        client = dingtalk_stream.DingTalkStreamClient(
            dingtalk_stream.Credential("cid", "secret"),
        )
        client.register_callback_handler(
            dingtalk_stream.ChatbotMessage.TOPIC,
            _DingTalkMessageHandler(ch),
        )
        client.pre_start()  # must not raise

    @pytest.mark.asyncio
    async def test_stream_client_stop_closes_connection_and_task(self, monkeypatch) -> None:
        """Stopping a channel must not leave a probe stream consuming messages."""
        import dingtalk_stream

        started = asyncio.Event()

        class FakeWebSocket:
            def __init__(self) -> None:
                self.closed = False

            async def close(self) -> None:
                self.closed = True

        class FakeStreamClient:
            def __init__(self, _credential) -> None:
                self.websocket = FakeWebSocket()

            def register_callback_handler(self, _topic, _handler) -> None:
                pass

            async def start(self) -> None:
                started.set()
                while True:
                    try:
                        await asyncio.Future()
                    except asyncio.CancelledError:
                        # Match dingtalk-stream 0.24.3: the first cancellation
                        # is swallowed before its reconnect sleep.
                        await asyncio.sleep(10)

            def start_forever(self) -> None:
                raise AssertionError("async channels must not call start_forever")

        monkeypatch.setattr(dingtalk_stream, "DingTalkStreamClient", FakeStreamClient)

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        await ch._start_stream_client()
        await asyncio.wait_for(started.wait(), timeout=1)

        client = ch._stream_client
        task = ch._stream_task
        await ch._stop_stream_client()

        assert client.websocket.closed
        assert task.done()
        assert ch._stream_client is None
        assert ch._stream_task is None

    @pytest.mark.asyncio
    async def test_session_webhook_sends_markdown(self) -> None:
        class FakeResponse:
            async def __aenter__(self):
                return self

            async def __aexit__(self, _exc_type, _exc, _tb) -> None:
                pass

            async def json(self) -> dict[str, int]:
                return {"errcode": 0}

        class FakeHttp:
            def __init__(self) -> None:
                self.closed = False
                self.payload = None

            def post(self, _url, *, json):
                self.payload = json
                return FakeResponse()

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        http = FakeHttp()
        ch._http = http

        await ch._send_via_webhook("https://example.test/session", "**bold**\n\n- item")

        assert http.payload == {
            "msgtype": "markdown",
            "markdown": {"title": "Octop", "text": "**bold**\n\n- item"},
        }

    @pytest.mark.asyncio
    async def test_session_webhook_uses_text_for_long_messages(self) -> None:
        class FakeResponse:
            async def __aenter__(self):
                return self

            async def __aexit__(self, _exc_type, _exc, _tb) -> None:
                pass

            async def json(self) -> dict[str, int]:
                return {"errcode": 0}

        class FakeHttp:
            def __init__(self) -> None:
                self.closed = False
                self.payload = None

            def post(self, _url, *, json):
                self.payload = json
                return FakeResponse()

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        http = FakeHttp()
        ch._http = http
        text = "x" * 3501

        await ch._send_via_webhook("https://example.test/session", text)

        assert http.payload == {
            "msgtype": "text",
            "text": {"content": text},
        }

    @pytest.mark.asyncio
    async def test_expired_session_webhook_falls_back_to_group_openapi(self) -> None:
        class FakeResponse:
            def __init__(self, body: dict[str, Any]) -> None:
                self.status = 200
                self._body = body

            async def __aenter__(self) -> FakeResponse:
                return self

            async def __aexit__(self, *_args: object) -> None:
                return None

            async def json(self) -> dict[str, Any]:
                return self._body

        class FakeHttp:
            closed = False

            def __init__(self) -> None:
                self.calls: list[tuple[str, dict[str, Any]]] = []

            def post(self, url: str, **kwargs: Any) -> FakeResponse:
                self.calls.append((url, kwargs.get("json") or {}))
                return FakeResponse({"processQueryKey": "q-group-1"})

        config = DingTalkConfig(app_key="test_key", app_secret="test_secret", robot_code="robot_001")
        ch = DingTalkChannel(processor=_noop_processor, config=config)
        ch._access_token = "access-token"
        ch._token_expires_at = float("inf")
        http = FakeHttp()
        ch._http = http  # type: ignore[assignment]

        subject = ChannelSubject(
            subject_id="cid_group_expired",
            chat_type="group",
            metadata={
                "conversation_type": "2",
                "conversation_id": "cid_group_expired",
                "webhook_url": "https://oapi.dingtalk.com/robot/sendBySession?session=stale",
                "webhook_expires_at": 1.0,
            },
        )
        await ch._send_text(subject, "群聊审批后回复")

        assert len(http.calls) == 1
        assert http.calls[0][0] == "https://api.dingtalk.com/v1.0/robot/groupMessages/send"
        assert http.calls[0][1]["openConversationId"] == "cid_group_expired"

    @pytest.mark.asyncio
    async def test_ai_streaming_card_lifecycle_and_fallback(self) -> None:
        async def _processor(_msg: InboundMessage):
            yield MessageEvent.tool_start("bash", tool_hint_text="🔧 执行命令")
            yield MessageEvent.delta("流式结果 A\n\n")
            await asyncio.sleep(0.12)
            yield MessageEvent.delta("流式结果 B")
            yield MessageEvent.completed()

        class FakeResponse:
            def __init__(self, status: int, body: dict[str, Any]) -> None:
                self.status = status
                self._body = body

            async def __aenter__(self) -> FakeResponse:
                return self

            async def __aexit__(self, *_args: object) -> None:
                return None

            async def json(self) -> dict[str, Any]:
                return self._body

            async def text(self) -> str:
                return json.dumps(self._body)

        class FakeHttp:
            closed = False

            def __init__(self, *, allow_card: bool) -> None:
                self.allow_card = allow_card
                self.posts: list[tuple[str, dict[str, Any]]] = []
                self.puts: list[tuple[str, dict[str, Any]]] = []

            def post(self, url: str, **kwargs: Any) -> FakeResponse:
                payload = kwargs.get("json") or {}
                self.posts.append((url, payload))
                if "/card/instances/createAndDeliver" in url:
                    return FakeResponse(200 if self.allow_card else 403, {"success": self.allow_card})
                return FakeResponse(200, {"errcode": 0})

            def put(self, url: str, **kwargs: Any) -> FakeResponse:
                payload = kwargs.get("json") or {}
                self.puts.append((url, payload))
                return FakeResponse(200, {"success": True})

        cfg = DingTalkConfig(
            app_key="k",
            app_secret="s",
            streaming_mode="card",
            stream_update_interval=0.1,
        )
        ch = DingTalkChannel(processor=_processor, config=cfg)
        ch._access_token = "tok"
        ch._token_expires_at = float("inf")
        http_ok = FakeHttp(allow_card=True)
        ch._http = http_ok  # type: ignore[assignment]

        inbound = {
            "msgtype": "text",
            "text": {"content": "hello"},
            "sender_id": "staff_1",
            "conversation_id": "conv_1",
            "conversation_type": "1",
            "msg_id": "m_stream_1",
            "webhook_url": "https://example.test/webhook",
        }
        await ch.handle_inbound(inbound)

        assert any("/v1.0/card/instances/createAndDeliver" in u for u, _ in http_ok.posts)
        stream_puts = [p for u, p in http_ok.puts if "/v1.0/card/streaming" in u]
        assert stream_puts
        assert stream_puts[-1]["isFinalize"] is True
        assert "流式结果 B" in stream_puts[-1]["content"]

        # When tenant lacks Card.Instance.Write (403), channel falls back to session webhook.
        ch2 = DingTalkChannel(processor=_processor, config=cfg)
        ch2._access_token = "tok"
        ch2._token_expires_at = float("inf")
        http_denied = FakeHttp(allow_card=False)
        ch2._http = http_denied  # type: ignore[assignment]
        await ch2.handle_inbound({**inbound, "msg_id": "m_stream_2"})
        assert ch2._ai_card_unavailable is True
        webhook_posts = [p for u, p in http_denied.posts if u == "https://example.test/webhook"]
        assert webhook_posts
        assert "流式结果 B" in webhook_posts[-1]["markdown"]["text"]

    @pytest.mark.asyncio
    async def test_dingtalk_approval_card_and_stream_callback(self) -> None:
        from octop_gateway.approval import ApprovalChoice, ApprovalPrompt
        from octop_gateway.channels.dingtalk import _DingTalkCardCallbackHandler

        cfg = DingTalkConfig(
            app_key="k",
            app_secret="s",
            approval_card_template_id="tpl-approval-001.schema",
        )
        ch = DingTalkChannel(processor=_noop_processor, config=cfg)
        ch._running = True
        ch._access_token = "tok"
        ch._token_expires_at = float("inf")
        queued: list[dict[str, Any]] = []
        ch.set_enqueue_callback(queued.append)

        delivered_cards: list[dict[str, Any]] = []

        class FakeResponse:
            status = 200

            async def __aenter__(self) -> FakeResponse:
                return self

            async def __aexit__(self, *_args: object) -> None:
                return None

            async def text(self) -> str:
                return "{}"

        class FakeHttp:
            closed = False

            def post(self, _url: str, **kwargs: Any) -> FakeResponse:
                delivered_cards.append(kwargs.get("json") or {})
                return FakeResponse()

        ch._http = FakeHttp()  # type: ignore[assignment]
        subject = ChannelSubject(
            subject_id="cid_grp_1",
            chat_type="group",
            metadata={"conversation_type": "2", "conversation_id": "cid_grp_1", "sender_id": "staff_1"},
        )
        prompt = ApprovalPrompt(
            "pend-dt-1",
            "approval",
            "需要确认操作",
            "rm -rf build",
            (ApprovalChoice("approve", "批准", "primary"),),
        )
        await ch.request_approval(subject, prompt)
        assert len(delivered_cards) == 1
        param_map = delivered_cards[0]["cardData"]["cardParamMap"]
        actions = json.loads(param_map["actions_json"])
        click_params = {
            **actions[0]["params"],
            "octop_conversation_type": param_map["octop_conversation_type"],
            "octop_conversation_id": param_map["octop_conversation_id"],
            "octop_sender_id": param_map["octop_sender_id"],
        }

        import dingtalk_stream

        cb = dingtalk_stream.CallbackMessage()
        cb.data = {
            "userId": "staff_1",
            "content": json.dumps({"cardPrivateData": {"actionIds": ["approve"], "params": click_params}}),
        }
        handler = _DingTalkCardCallbackHandler(ch)
        code, response = await handler.process(cb)
        assert code == dingtalk_stream.AckMessage.STATUS_OK
        assert isinstance(response, dict)
        assert response["cardData"]["cardParamMap"]["status"] == "settled"
        assert len(queued) == 1
        assert queued[0]["conversation_id"] == "cid_grp_1"
        assert queued[0]["text"]["content"] == "/approve pend-dt-1"

        # Duplicate click does not enqueue a second turn.
        await handler.process(cb)
        assert len(queued) == 1


# ---------------------------------------------------------------------------
# Integration tests
# ---------------------------------------------------------------------------


@pytest.mark.integration
@pytest.mark.skipif(not _has_dingtalk_creds(), reason="DINGTALK_APP_KEY/SECRET not set")
class TestDingTalkChannelIntegration:
    """Integration tests for DingTalk (requires valid credentials)."""

    @pytest.mark.asyncio
    async def test_get_access_token(self) -> None:
        """Verify access token retrieval from DingTalk OAuth."""
        ch = DingTalkChannel(processor=_noop_processor, config=_make_config())
        try:
            token = await ch._refresh_token()
            assert token is not None
            assert len(token) > 10
            print(f"  DingTalk token: {token[:20]}...")
        finally:
            await ch._close_http()
