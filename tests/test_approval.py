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
    assert card["task_id"] == "pend1"
    assert card["button_list"][0]["key"] == "approve"
    assert card["main_title"] == {"title": "Allow bash?", "desc": "rm -rf tmp"}
    assert "sub_title_text" not in card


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
