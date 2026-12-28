"""Unit tests for the DingTalk A2UI progress-card path."""

from __future__ import annotations

import asyncio
import json
from typing import Any

import pytest

from octop_gateway.channels.dingtalk import DingTalkChannel, DingTalkConfig
from octop_gateway.channels.dingtalk_a2ui import (
    A2UI_CATALOG_ID,
    A2UI_FLOW_ERROR,
    A2UI_FLOW_FINISH,
    A2UI_FLOW_PROCESSING,
    A2UI_PROTOCOL_VERSION,
    A2UI_VERSION,
    DingTalkA2UICard,
)
from octop_gateway.models import InboundMessage, MessageEvent


def _decode(messages: list[str]) -> list[dict[str, Any]]:
    return [json.loads(message) for message in messages]


def _components(messages: list[str]) -> dict[str, dict[str, Any]]:
    by_id: dict[str, dict[str, Any]] = {}
    for message in _decode(messages):
        update = message.get("updateComponents")
        if isinstance(update, dict):
            for component in update["components"]:
                by_id[component["id"]] = component
    return by_id


# ---------------------------------------------------------------------------
# DingTalkA2UICard builder
# ---------------------------------------------------------------------------


class TestDingTalkA2UICard:
    def test_initial_messages_are_a_running_frame(self) -> None:
        card = DingTalkA2UICard(surface_id="surface-1")
        messages = _decode(card.initial_messages())

        assert [msg["version"] for msg in messages] == [A2UI_VERSION] * 3
        assert messages[0]["createSurface"] == {"surfaceId": "surface-1", "catalogId": A2UI_CATALOG_ID}
        assert messages[1]["updateDataModel"] == {"surfaceId": "surface-1", "path": "/", "value": {}}

        comps = {c["id"]: c for c in messages[2]["updateComponents"]["components"]}
        assert comps["root"]["component"] == "Column"
        assert comps["root"]["children"] == ["executionPanel"]
        panel = comps["executionPanel"]
        assert panel["component"] == "CollapsiblePanel"
        assert panel["title"].startswith("[AIGenerating]")
        assert panel["textEffect"] == "shimmer"
        assert panel["variant"] == "reasoning"
        assert panel["defaultExpanded"] is False
        assert panel["children"] == ["executionTimeline"]
        assert panel["fallbackMarkdown"]
        timeline = comps["executionTimeline"]
        assert timeline["children"] == ["executionSummary"]
        assert comps["executionSummary"]["component"] == "Text"

    def test_steps_answer_and_finish_frame(self) -> None:
        card = DingTalkA2UICard(surface_id="surface-2")

        started = _components(card.on_tool_start("检索知识库"))
        assert "进行中 · 检索知识库" in started["executionSteps"]["content"]
        assert started["executionTimeline"]["children"] == ["executionSummary", "executionSteps"]

        ended = _components(card.on_tool_end("检索知识库"))
        assert "已完成 · 检索知识库" in ended["executionSteps"]["content"]

        first_answer = _components(card.on_answer("甲"))
        assert first_answer["root"]["children"] == ["executionPanel", "answer"]
        assert first_answer["answer"]["component"] == "Markdown"
        assert first_answer["answer"]["content"] == "甲"
        assert card.on_answer("甲") == []

        finished = _components(card.finish(answer="最终答案"))
        panel = finished["executionPanel"]
        assert panel["title"] == "已完成"
        assert "textEffect" not in panel
        assert "[AIGenerating]" not in panel["title"]
        assert finished["answer"]["content"] == "最终答案"
        assert card.finalized is True
        # A second terminal call must be a no-op.
        assert card.finish() == []
        assert card.fail() == []
        assert card.annotations() == [{"surfaceId": "surface-2", "componentId": "answer", "type": "artifact"}]

    def test_finish_adds_answer_and_fails_with_message(self) -> None:
        card = DingTalkA2UICard(surface_id="surface-3")
        finished = _components(card.finish(answer="直接完成"))
        assert finished["root"]["children"] == ["executionPanel", "answer"]
        assert finished["answer"]["content"] == "直接完成"

        failed_card = DingTalkA2UICard(surface_id="surface-4")
        failed = _components(failed_card.fail(message="出错了"))
        assert failed["executionPanel"]["title"] == "处理失败"
        assert "textEffect" not in failed["executionPanel"]
        assert failed["answer"]["content"] == "出错了"
        assert failed_card.annotations()[0]["componentId"] == "answer"

    def test_show_steps_false_hides_tool_events(self) -> None:
        card = DingTalkA2UICard(surface_id="surface-5", show_steps=False)
        assert card.on_tool_start("检索") == []
        assert card.on_tool_end("检索") == []
        assert card.steps == []

    def test_creation_payload_merges_space_and_protocol(self) -> None:
        card = DingTalkA2UICard(surface_id="surface-6")
        payload = card.creation_payload(
            track_id="a2ui-abc",
            space={"openSpaceId": "dtv1.card//IM_ROBOT.staff_1", "imRobotOpenDeliverModel": {"robotCode": "k"}},
        )
        assert payload["outTrackId"] == "a2ui-abc"
        assert payload["protocolVersion"] == A2UI_PROTOCOL_VERSION
        assert payload["flowStatus"] == A2UI_FLOW_PROCESSING
        assert payload["openSpaceId"] == "dtv1.card//IM_ROBOT.staff_1"
        assert all(isinstance(m, str) for m in payload["a2uiMessages"])
        assert card.track_id == "a2ui-abc"


# ---------------------------------------------------------------------------
# Channel integration (fake HTTP transport)
# ---------------------------------------------------------------------------


class _FakeResponse:
    def __init__(self, status: int, body: Any = None) -> None:
        self.status = status
        self._body = body if body is not None else {"success": True}

    async def __aenter__(self) -> _FakeResponse:
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    async def json(self) -> Any:
        return self._body

    async def text(self) -> str:
        return json.dumps(self._body, ensure_ascii=False)


class _FakeHttp:
    closed = False

    def __init__(self, *, allow_create: bool = True) -> None:
        self.allow_create = allow_create
        self.posts: list[tuple[str, dict[str, Any]]] = []
        self.puts: list[tuple[str, dict[str, Any]]] = []

    def post(self, url: str, **kwargs: Any) -> _FakeResponse:
        payload = kwargs.get("json") or {}
        self.posts.append((url, payload))
        if "/card/ai/instances/createAndDeliver" in url:
            if not self.allow_create:
                return _FakeResponse(403, {"code": "Forbidden.AccessDenied.AccessTokenPermissionDenied"})
            return _FakeResponse(
                200,
                {
                    "success": True,
                    "result": {
                        "outTrackId": payload["outTrackId"],
                        "deliverResults": [{"spaceType": "IM_ROBOT", "spaceId": "staff_1", "success": True}],
                    },
                },
            )
        return _FakeResponse(200, {"errcode": 0})

    def put(self, url: str, **kwargs: Any) -> _FakeResponse:
        payload = kwargs.get("json") or {}
        self.puts.append((url, payload))
        return _FakeResponse(200, {"success": True})


def _inbound(msg_id: str) -> dict[str, Any]:
    return {
        "msgtype": "text",
        "text": {"content": "hello"},
        "sender_id": "staff_1",
        "conversation_id": "conv_1",
        "conversation_type": "1",
        "msg_id": msg_id,
        "webhook_url": "https://example.test/webhook",
    }


def _channel(processor: Any, *, streaming_mode: str = "a2ui", http: _FakeHttp) -> DingTalkChannel:
    cfg = DingTalkConfig(
        app_key="k",
        app_secret="s",
        streaming_mode=streaming_mode,
        stream_update_interval=0.05,
    )
    channel = DingTalkChannel(processor=processor, config=cfg)
    channel._access_token = "tok"
    channel._token_expires_at = float("inf")
    channel._http = http  # type: ignore[assignment]
    return channel


class TestDingTalkA2UIChannel:
    @pytest.mark.asyncio
    async def test_lifecycle_streams_answer_and_finishes_same_card(self) -> None:
        async def _processor(_msg: InboundMessage):
            yield MessageEvent.thinking_delta("不能出现在卡片里的内心独白")
            yield MessageEvent.tool_start("检索知识库", tool_hint_text="检索知识库")
            yield MessageEvent.delta("甲段结果，")
            await asyncio.sleep(0.06)
            yield MessageEvent.tool_end("检索知识库")
            yield MessageEvent.delta("乙段结果。")
            yield MessageEvent.completed()

        http = _FakeHttp()
        ch = _channel(_processor, http=http)
        await ch.handle_inbound(_inbound("m_a2ui_1"))

        create_posts = [(u, p) for u, p in http.posts if "/v1.0/card/ai/instances/createAndDeliver" in u]
        assert len(create_posts) == 1
        _url, body = create_posts[0]
        assert body["protocolVersion"] == A2UI_PROTOCOL_VERSION
        assert body["flowStatus"] == A2UI_FLOW_PROCESSING
        assert body["openSpaceId"] == "dtv1.card//IM_ROBOT.staff_1"
        assert body["imRobotOpenDeliverModel"] == {"robotCode": "k"}
        assert all(isinstance(m, str) for m in body["a2uiMessages"])
        assert json.loads(body["a2uiMessages"][0])["createSurface"]["surfaceId"].startswith("octop-")
        created = "\n".join(body["a2uiMessages"])
        assert "[AIGenerating]" in created and "shimmer" in created
        # No plain-message delivery was needed for this turn.
        assert [u for u, _ in http.posts if u == "https://example.test/webhook"] == []

        updates = [(u, p) for u, p in http.puts if "/v1.0/card/ai/instances/update" in u]
        assert len(updates) >= 3
        assert all(p["outTrackId"] == body["outTrackId"] for _u, p in updates)
        # Every update carries a fresh idempotency key.
        update_ids = [p["outUpdateId"] for _u, p in updates]
        assert len(set(update_ids)) == len(update_ids)

        joined = "\n".join(m for _u, p in updates for m in p["a2uiMessages"])
        assert "不能出现在卡片里的内心独白" not in joined
        assert "检索知识库" in joined
        assert "甲段结果" in joined and "乙段结果" in joined

        last = updates[-1]
        assert last[1]["flowStatus"] == A2UI_FLOW_FINISH
        assert last[1]["a2uiAnnotations"] == [
            {
                "surfaceId": json.loads(body["a2uiMessages"][0])["createSurface"]["surfaceId"],
                "componentId": "answer",
                "type": "artifact",
            }
        ]
        last_components = _components(last[1]["a2uiMessages"])
        assert last_components["executionPanel"]["title"] == "已完成"
        assert "textEffect" not in last_components["executionPanel"]
        assert "乙段结果" in last_components["answer"]["content"]
        # Earlier frames must still be PROCESSING.
        assert all(p["flowStatus"] == A2UI_FLOW_PROCESSING for _u, p in updates[:-1])

    @pytest.mark.asyncio
    async def test_permission_denied_falls_back_to_markdown_and_sticks(self) -> None:
        async def _processor(_msg: InboundMessage):
            yield MessageEvent.delta("回退结果")
            yield MessageEvent.completed()

        http = _FakeHttp(allow_create=False)
        ch = _channel(_processor, http=http)
        await ch.handle_inbound(_inbound("m_a2ui_2"))

        assert ch._a2ui_unavailable is True
        webhook_posts = [p for u, p in http.posts if u == "https://example.test/webhook"]
        assert webhook_posts
        assert "回退结果" in webhook_posts[-1]["markdown"]["text"]
        assert [p for u, p in http.puts if "/v1.0/card/ai/instances/update" in u] == []

        # A second turn must not retry the A2UI endpoint.
        await ch.handle_inbound({**_inbound("m_a2ui_3"), "msg_id": "m_a2ui_3"})
        creates = [u for u, _ in http.posts if "/v1.0/card/ai/instances/createAndDeliver" in u]
        assert len(creates) == 1

    @pytest.mark.asyncio
    async def test_error_event_marks_card_failed(self) -> None:
        async def _processor(_msg: InboundMessage):
            yield MessageEvent.delta("部分输出")
            yield MessageEvent.error_event("模型调用失败")
            yield MessageEvent.completed()

        http = _FakeHttp()
        ch = _channel(_processor, http=http)
        await ch.handle_inbound(_inbound("m_a2ui_4"))

        updates = [p for u, p in http.puts if "/v1.0/card/ai/instances/update" in u]
        assert updates[-1]["flowStatus"] == A2UI_FLOW_ERROR
        final_components = _components(updates[-1]["a2uiMessages"])
        assert final_components["executionPanel"]["title"] == "处理失败"
        assert "textEffect" not in final_components["executionPanel"]
        assert "模型调用失败" in final_components["answer"]["content"]
        assert all(p["flowStatus"] != A2UI_FLOW_FINISH for p in updates)
