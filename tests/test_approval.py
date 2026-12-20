"""Native approval prompts fall back to text and build channel cards."""

from __future__ import annotations

import pytest

from octop_gateway.approval import (
    ApprovalChoice,
    ApprovalPrompt,
    approval_fallback_text,
    choice_reply_text,
    feishu_interactive_card,
    qq_keyboard,
    wecom_template_card,
)
from octop_gateway.channel import BaseChannel
from octop_gateway.models import ChannelSubject


class _TextChannel(BaseChannel):
    channel_type = "test"

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def _send_text(self, subject: ChannelSubject, text: str) -> None:
        self.sent = (subject.subject_id, text)

    async def _send_content(self, subject: ChannelSubject, parts: list) -> None:
        return None

    async def _send_media(self, subject: ChannelSubject, media: object) -> None:
        return None

    def parse_inbound(self, raw_payload: object):
        raise NotImplementedError


def _prompt() -> ApprovalPrompt:
    return ApprovalPrompt(
        request_id="pend1",
        kind="approval",
        title="Allow bash?",
        body="rm -rf tmp",
        choices=(
            ApprovalChoice("approve", "Allow", "primary"),
            ApprovalChoice("reject", "Deny", "danger"),
        ),
    )


class _CardChannel(_TextChannel):
    def approval_card(self, subject: ChannelSubject, prompt: object) -> object | None:
        del subject
        assert isinstance(prompt, ApprovalPrompt)
        return {"task": prompt.request_id}

    async def send_approval_card(self, subject: ChannelSubject, card: object) -> bool:
        self.card = (subject.subject_id, card)
        return True


class _RejectedCardChannel(_CardChannel):
    async def send_approval_card(self, subject: ChannelSubject, card: object) -> bool:
        del subject, card
        return False


@pytest.mark.asyncio
async def test_default_request_approval_is_text() -> None:
    channel = _TextChannel(processor=None)  # type: ignore[arg-type]
    subject = ChannelSubject(subject_id="user-1")
    await channel.request_approval(subject, _prompt())
    assert channel.sent[0] == "user-1"
    assert "/approve" not in channel.sent[1]
    assert "/reject" not in channel.sent[1]
    assert "Allow bash?" in channel.sent[1]
    assert channel.approval_card(subject, _prompt()) is None
    assert channel.replace_approval_card(object()) is None


@pytest.mark.asyncio
async def test_card_channel_skips_text_until_send_fails() -> None:
    subject = ChannelSubject(subject_id="user-1")
    card_channel = _CardChannel(processor=None)  # type: ignore[arg-type]
    await card_channel.request_approval(subject, _prompt())
    assert card_channel.card[0] == "user-1"
    assert card_channel.card[1] == {"task": "pend1"}
    assert not hasattr(card_channel, "sent")

    text_channel = _RejectedCardChannel(processor=None)  # type: ignore[arg-type]
    await text_channel.request_approval(subject, _prompt())
    assert "/approve" not in text_channel.sent[1]
    assert "/reject" not in text_channel.sent[1]


def test_second_click_is_not_accepted_again() -> None:
    channel = _TextChannel(processor=None)  # type: ignore[arg-type]
    first = channel.accept_approval_click("pend1", "approve", "Approved")
    second = channel.accept_approval_click("pend1", "reject", "Rejected")
    assert first is not None and first.first is True
    assert first.reply_text == "/approve pend1"
    assert first.label == "Approved"
    assert second is not None and second.first is False


def test_feishu_card_carries_choice_ids() -> None:
    card = feishu_interactive_card(_prompt())
    actions = card["elements"][1]["actions"]
    assert actions[0]["value"]["octop_approval_choice_id"] == "approve"
    assert actions[1]["type"] == "danger"


def test_wecom_card_uses_task_id() -> None:
    card = wecom_template_card(_prompt())
    assert card["card_type"] == "button_interaction"
    assert card["task_id"] == "pend1"
    assert card["button_list"][0]["key"] == "approve"
    assert card["main_title"] == {"title": "Allow bash?", "desc": "rm -rf tmp"}
    assert "sub_title_text" not in card


def test_wecom_question_card_uses_vote_interaction_rows() -> None:
    prompt = ApprovalPrompt(
        request_id="ask1",
        kind="question",
        title="数据库选型",
        body="请选择本项目使用的数据库",
        choices=(
            ApprovalChoice("PostgreSQL", "PostgreSQL（推荐）", "primary"),
            ApprovalChoice("SQLite", "SQLite（轻量本地）", "primary"),
        ),
    )
    card = wecom_template_card(prompt)
    assert card["card_type"] == "vote_interaction"
    assert card["task_id"] == "ask1"
    assert card["submit_button"] == {"text": "Submit", "key": "submit"}
    options = card["checkbox"]["option_list"]
    assert [o["id"] for o in options] == ["PostgreSQL", "SQLite"]
    assert [o["text"] for o in options] == ["PostgreSQL（推荐）", "SQLite（轻量本地）"]


def test_wecom_card_splits_multiline_body_into_desc_and_subtitle() -> None:
    prompt = ApprovalPrompt(
        request_id="pend2",
        kind="approval",
        title="需要确认这次操作",
        body="执行指令\npython3 -c 'print(123)'\n" + ("x" * 200),
        choices=(ApprovalChoice("approve", "允许执行", "primary"),),
    )
    card = wecom_template_card(prompt)
    assert card["main_title"] == {"title": "需要确认这次操作", "desc": "执行指令"}
    sub_title = card.get("sub_title_text")
    assert isinstance(sub_title, str)
    assert sub_title.startswith("python3 -c 'print(123)'")
    assert len(sub_title) <= 112


def test_choice_reply_text() -> None:
    assert choice_reply_text("pend1", "approve") == "/approve pend1"
    assert choice_reply_text("pend1", "allow_tools") == "/approve pend1 tool"
    assert choice_reply_text("pend1", "allow_all") == "/approve pend1 all"
    assert choice_reply_text("pend1", "reject") == "/reject"
    assert choice_reply_text("pend1", "Yes") == "Yes"
    fallback = approval_fallback_text(_prompt())
    assert "/approve" not in fallback
    assert "/reject" not in fallback


def test_qq_keyboard_is_a_callback_button() -> None:
    keyboard = qq_keyboard(_prompt())
    button = keyboard["content"]["rows"][0]["buttons"][0]
    assert button["render_data"]["label"] == "Allow"
    assert button["action"]["type"] == 1
    assert button["action"]["click_limit"] == 1
    assert '"choice_id": "approve"' in button["action"]["data"]


def test_settled_cards_drop_the_original_buttons() -> None:
    from octop_gateway.approval import (
        feishu_settled_card,
        settled_label,
        unpack_wecom_choice,
        wecom_button_key,
        wecom_settled_card,
    )

    card = feishu_interactive_card(_prompt())
    assert card["config"]["update_multi"] is True
    settled = feishu_settled_card("Allow bash?", "rm -rf tmp", settled_label("approve"))
    assert all(element["tag"] != "action" for element in settled["elements"])
    key = wecom_button_key("allow_all", "Allow all")
    assert unpack_wecom_choice(key) == ("allow_all", "Allow all")
    retired = wecom_settled_card("pend1", "Allow all")
    assert retired["replace_text"] == "Allow all"
    assert retired["button_list"][0]["key"] == "settled"


def test_fallback_text_prefers_host_copy_and_omits_number_hint_when_empty() -> None:
    open_prompt = ApprovalPrompt(
        request_id="ask-open",
        kind="question",
        title="猜城市",
        body="你们那儿现在热不热？",
        choices=(),
        number_hint="直接回复编号即可",
    )
    rendered = approval_fallback_text(open_prompt)
    assert rendered == "猜城市\n你们那儿现在热不热？"
    assert "直接回复编号即可" not in rendered

    host_prompt = ApprovalPrompt(
        request_id="ask-host",
        kind="question",
        title="偏好",
        body="选几个？",
        choices=(ApprovalChoice("opt_0", "A", description="说明A"),),
        multi_select=True,
        fallback_text="宿主渲染的权威多选文本",
    )
    assert approval_fallback_text(host_prompt) == "宿主渲染的权威多选文本"


@pytest.mark.asyncio
async def test_short_choice_ids_resolve_single_and_multi_select_labels() -> None:
    channel = _CardChannel(processor=None)  # type: ignore[arg-type]
    prompt = ApprovalPrompt(
        request_id="ask-multi",
        kind="question",
        title="技术栈",
        body="用哪些？",
        choices=(
            ApprovalChoice("opt_0", "PostgreSQL", "primary", "已选择：PostgreSQL", "关系型", "PostgreSQL"),
            ApprovalChoice("opt_1", "Redis", "primary", "已选择：Redis", "缓存", "Redis"),
            ApprovalChoice("opt_2", "SQLite", "primary", "已选择：SQLite", "嵌入式", "SQLite"),
        ),
        multi_select=True,
        submit_label="Submit",
    )
    await channel.request_approval(ChannelSubject(subject_id="u1"), prompt)

    wecom_card = wecom_template_card(prompt)
    assert wecom_card["card_type"] == "vote_interaction"
    assert wecom_card["checkbox"]["mode"] == 1
    assert wecom_card["submit_button"] == {"text": "Submit", "key": "submit"}

    decision = channel.accept_approval_click("ask-multi", "opt_0; opt_2")
    assert decision is not None
    assert decision.first is True
    assert decision.reply_text == "PostgreSQL; SQLite"
    assert decision.label == "PostgreSQL, SQLite"
    assert decision.choice_ids == ("opt_0", "opt_2")
    assert decision.values == ("PostgreSQL", "SQLite")


@pytest.mark.asyncio
async def test_custom_host_approval_value_and_neutral_interaction_metadata() -> None:
    from octop_gateway.approval import approval_callback_metadata, unpack_wecom_choice, wecom_button_key

    channel = _CardChannel(processor=None)  # type: ignore[arg-type]
    prompt = ApprovalPrompt(
        request_id="job-42",
        kind="approval",
        title="Deploy release?",
        body="prod-eu-west",
        choices=(
            ApprovalChoice("confirm", "Ship it", "primary", "Shipped", value="/deploy confirm job-42"),
            ApprovalChoice("abort", "Cancel", "danger", "Cancelled", value="/deploy abort job-42"),
        ),
    )
    await channel.request_approval(ChannelSubject(subject_id="u1"), prompt)

    key = wecom_button_key("confirm", "Shipped")
    assert unpack_wecom_choice(key) == ("confirm", "Shipped")

    decision = channel.accept_approval_click("job-42", "confirm")
    assert decision is not None
    assert decision.reply_text == "/deploy confirm job-42"
    assert decision.label == "Shipped"
    meta = approval_callback_metadata(decision)
    assert meta["interaction"] == {
        "request_id": "job-42",
        "choice_id": "confirm",
        "choice_ids": ["confirm"],
        "values": ["/deploy confirm job-42"],
        "reply_text": "/deploy confirm job-42",
    }


def test_feishu_and_qq_question_cards_stack_rows_and_preserve_descriptions() -> None:
    from octop_gateway.approval import qq_prompt_text

    prompt = ApprovalPrompt(
        request_id="ask-q",
        kind="question",
        title="城市气候",
        body="更像哪种天气？",
        choices=(
            ApprovalChoice("opt_0", "湿热沿海四季如夏型", "primary", description="全年温暖湿润"),
            ApprovalChoice("opt_1", "干燥高原昼夜温差大型", "primary", description="早晚很凉"),
        ),
    )
    feishu = feishu_interactive_card(prompt)
    # 1 div + 2 stacked action rows (one choice per row)
    assert len(feishu["elements"]) == 3
    assert feishu["elements"][1]["tag"] == "action"
    assert len(feishu["elements"][1]["actions"]) == 1
    assert "全年温暖湿润" in feishu["elements"][0]["text"]["content"]

    qq = qq_keyboard(prompt)
    assert len(qq["content"]["rows"]) == 2
    assert len(qq["content"]["rows"][0]["buttons"]) == 1
    qq_text = qq_prompt_text(prompt)
    assert "湿热沿海四季如夏型 — 全年温暖湿润" in qq_text


@pytest.mark.asyncio
async def test_multi_select_falls_back_to_text_on_non_checkbox_channels() -> None:
    from octop_gateway.channels.dingtalk import DingTalkChannel, DingTalkConfig
    from octop_gateway.channels.feishu import FeishuChannel, FeishuConfig
    from octop_gateway.channels.qq.channel import QQChannel, QQConfig

    prompt = ApprovalPrompt(
        request_id="ask-ms",
        kind="question",
        title="多选",
        body="可以选多个",
        choices=(
            ApprovalChoice("opt_0", "A", "primary"),
            ApprovalChoice("opt_1", "B", "primary"),
        ),
        multi_select=True,
        fallback_text="多选权威纯文本",
    )
    subject = ChannelSubject(subject_id="u1")

    feishu = FeishuChannel(processor=None, config=FeishuConfig(app_id="a", app_secret="b"))  # type: ignore[arg-type]
    dingtalk = DingTalkChannel(
        processor=None,  # type: ignore[arg-type]
        config=DingTalkConfig(app_key="a", app_secret="b", approval_card_template_id="tpl-1"),
    )
    qq = QQChannel(processor=None, config=QQConfig(app_id="a", secret="b"))  # type: ignore[arg-type]

    assert feishu.approval_card(subject, prompt) is None
    assert dingtalk.approval_card(subject, prompt) is None
    assert qq.approval_card(subject, prompt) is None


@pytest.mark.asyncio
async def test_telegram_native_approval_card_and_callback_metadata() -> None:
    from unittest.mock import AsyncMock, MagicMock

    from octop_gateway.channels.telegram.channel import TelegramChannel, TelegramConfig

    sent_buttons: list[tuple[str, list[tuple[str, object]]]] = []
    enqueued: list[object] = []

    tg = TelegramChannel(processor=None, config=TelegramConfig(bot_token="123:abc"))  # type: ignore[arg-type]
    tg._app = MagicMock()
    tg.set_enqueue_callback(enqueued.append)

    async def _fake_send_buttons(subject: ChannelSubject, text: str, actions: list, *, ttl: float = 300) -> None:
        del subject, ttl
        sent_buttons.append((text, actions))

    tg.send_buttons = _fake_send_buttons  # type: ignore[method-assign]
    tg._send_text = AsyncMock()  # type: ignore[method-assign]

    single = ApprovalPrompt(
        request_id="ask-tg-1",
        kind="question",
        title="数据库",
        body="选哪个？",
        choices=(
            ApprovalChoice("opt_0", "PostgreSQL", "primary", "已选择：PostgreSQL", "并发强", "PostgreSQL"),
            ApprovalChoice("opt_1", "SQLite", "primary", "已选择：SQLite", "零运维", "SQLite"),
        ),
    )
    subject = ChannelSubject(subject_id="10001", metadata={"chat_id": "10001", "user_id": "20002"})
    await tg.request_approval(subject, single)
    assert len(sent_buttons) == 1
    assert "并发强" in sent_buttons[0][0]
    assert [label for label, _ in sent_buttons[0][1]] == ["PostgreSQL", "SQLite"]

    # Simulate clicking the first button.
    callback_fn = sent_buttons[0][1][0][1]
    await callback_fn()  # type: ignore[operator]
    assert len(enqueued) == 1
    msg = enqueued[0]
    assert msg.text == "PostgreSQL"  # type: ignore[attr-defined]
    assert msg.metadata["octop_hitl_card_callback"] is True  # type: ignore[attr-defined]
    assert msg.metadata["octop_hitl_request_id"] == "ask-tg-1"  # type: ignore[attr-defined]
    assert msg.metadata["octop_hitl_choice_id"] == "opt_0"  # type: ignore[attr-defined]
    assert msg.metadata["sender_id"] == "20002"  # type: ignore[attr-defined]

    # Multi-select falls back to authoritative text.
    multi = ApprovalPrompt(
        request_id="ask-tg-2",
        kind="question",
        title="多选",
        body="选多个",
        choices=single.choices,
        multi_select=True,
        fallback_text="Telegram多选纯文本",
    )
    await tg.request_approval(subject, multi)
    tg._send_text.assert_awaited_once()
    assert tg._send_text.await_args.args[1] == "Telegram多选纯文本"


def test_wecom_question_card_preserves_progress_suffix_and_descriptions() -> None:
    prompt = ApprovalPrompt(
        request_id="ask-long-q2",
        kind="question",
        title="这是一个非常非常非常非常非常非常长的多题确认标题 (2/3)",
        body="选哪种方案？",
        choices=(
            ApprovalChoice("opt_0", "方案A", "primary", "已选择：方案A", "改动最小", "方案A"),
            ApprovalChoice("opt_1", "方案B", "primary", "已选择：方案B", "扩展性最好", "方案B"),
        ),
        submit_label="提交",
    )
    card = wecom_template_card(prompt)
    title = card["main_title"]["title"]  # type: ignore[index]
    assert len(title) <= 26
    assert title.endswith(" (2/3)")
    sub = card.get("sub_title_text", "")
    assert "改动最小" in str(sub)
    assert "扩展性最好" in str(sub)
