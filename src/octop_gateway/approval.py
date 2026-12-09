"""Channel-neutral human-in-the-loop prompts.

A channel may render :class:`ApprovalPrompt` as a native card. Channels that
cannot do so fall back to :func:`approval_fallback_text`.
"""

from __future__ import annotations

import base64
import json
from collections import OrderedDict
from dataclasses import dataclass
from typing import Literal

ChoiceStyle = Literal["primary", "danger", "default"]

# Used when the card was sent without a localized settled line.
_SETTLED_FALLBACK = {
    "approve": "已批准",
    "allow_tools": "已本会话允许",
    "allow_all": "已放通所有",
    "reject": "已拒绝",
}
_WECOM_KEY_IDS = frozenset(_SETTLED_FALLBACK)


@dataclass(frozen=True)
class ApprovalChoice:
    """One button on an approval or question card."""

    choice_id: str
    label: str
    style: ChoiceStyle = "default"
    settled: str = ""


@dataclass(frozen=True)
class ApprovalDecision:
    """One accepted click. ``first`` is false when this card was already used."""

    request_id: str
    choice_id: str
    reply_text: str
    label: str
    first: bool


@dataclass(frozen=True)
class ApprovalPrompt:
    """A permission approval or a structured question for the user.

    ``choice_id`` values ``approve`` and ``reject`` resume a tool approval.
    Any other id is the user's answer text for ``ask_user_question``.
    """

    request_id: str
    kind: Literal["approval", "question"]
    title: str
    body: str
    choices: tuple[ApprovalChoice, ...] = ()
    ack: str = ""
    reject_ack: str = ""
    number_hint: str = ""


def approval_fallback_text(prompt: ApprovalPrompt) -> str:
    """Plain-text rendering used when a channel has no native card."""
    lines = [prompt.title.strip(), prompt.body.strip()]
    for index, choice in enumerate(prompt.choices, start=1):
        lines.append(f"{index}. {choice.label}")
    if prompt.number_hint.strip():
        lines.append(prompt.number_hint.strip())
    return "\n".join(line for line in lines if line)


def feishu_interactive_card(prompt: ApprovalPrompt) -> dict[str, object]:
    """Feishu interactive message content (not yet JSON-encoded)."""
    actions: list[dict[str, object]] = []
    for choice in prompt.choices:
        button_type = "primary" if choice.style == "primary" else "danger" if choice.style == "danger" else "default"
        actions.append(
            {
                "tag": "button",
                "text": {"tag": "plain_text", "content": choice.label[:100]},
                "type": button_type,
                "value": {
                    "octop_approval_request_id": prompt.request_id,
                    "octop_approval_choice_id": choice.choice_id,
                    "octop_approval_ack": prompt.ack,
                    "octop_approval_reject_ack": prompt.reject_ack,
                    "octop_approval_title": prompt.title[:100],
                    "octop_approval_body": prompt.body[:500],
                    "octop_approval_settled": settled_label(choice.choice_id, choice.settled),
                },
            }
        )
    elements: list[dict[str, object]] = [
        {"tag": "div", "text": {"tag": "lark_md", "content": prompt.body[:8000] or prompt.title}},
    ]
    if actions:
        elements.append({"tag": "action", "actions": actions})
    return {
        "config": {"wide_screen_mode": True, "update_multi": True},
        "header": {"title": {"tag": "plain_text", "content": prompt.title[:100]}},
        "elements": elements,
    }


def wecom_template_card(prompt: ApprovalPrompt) -> dict[str, object]:
    """WeCom template card body for ``button_interaction``."""
    buttons: list[dict[str, object]] = []
    for choice in prompt.choices[:6]:
        style = 1 if choice.style == "primary" else 3 if choice.style == "danger" else 2
        buttons.append(
            {
                "text": choice.label[:30],
                "style": style,
                "key": wecom_button_key(choice.choice_id, choice.settled),
            }
        )
    body = prompt.body.strip()
    head, sep, rest = body.partition("\n")
    main_title: dict[str, str] = {"title": prompt.title[:26]}
    sub_title = ""
    if sep:
        if head.strip():
            main_title["desc"] = head.strip()[:30]
        sub_title = rest.strip()[:112]
    elif len(body) <= 30:
        main_title["desc"] = body
    else:
        sub_title = body[:112]
    card: dict[str, object] = {
        "card_type": "button_interaction",
        "main_title": main_title,
        "task_id": prompt.request_id[:128],
        "button_list": buttons,
    }
    if sub_title:
        card["sub_title_text"] = sub_title
    return card


def qq_keyboard(prompt: ApprovalPrompt) -> dict[str, object]:
    """QQ inline keyboard. Button clicks arrive as ``INTERACTION_CREATE``."""
    rows: list[dict[str, object]] = []
    row: list[dict[str, object]] = []
    for choice in prompt.choices[:25]:
        style = 1 if choice.style == "primary" else 3 if choice.style == "danger" else 0
        label = choice.label[:10]
        visited = settled_label(choice.choice_id, choice.settled or choice.label, limit=10)
        row.append(
            {
                "id": choice.choice_id[:64],
                "render_data": {"label": label, "visited_label": visited, "style": style},
                "action": {
                    "type": 1,
                    "permission": {"type": 2},
                    "click_limit": 1,
                    "data": json.dumps(
                        {
                            "request_id": prompt.request_id,
                            "choice_id": choice.choice_id,
                            "settled": settled_label(choice.choice_id, choice.settled),
                        },
                        ensure_ascii=False,
                    ),
                    "unsupport_tips": label,
                },
                "group_id": prompt.request_id[:64],
            }
        )
        if len(row) == 5:
            rows.append({"buttons": row})
            row = []
    if row:
        rows.append({"buttons": row})
    return {"content": {"rows": rows}}


class SettledRequests:
    """Remember which approval cards have already been clicked."""

    def __init__(self, limit: int = 1000) -> None:
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._limit = limit

    def claim(self, request_id: str) -> bool:
        """Return True only the first time this card is accepted."""
        if not request_id:
            return True
        if request_id in self._seen:
            self._seen.move_to_end(request_id)
            return False
        self._seen[request_id] = None
        while len(self._seen) > self._limit:
            self._seen.popitem(last=False)
        return True


def settled_label(choice_id: str, explicit: str = "", *, limit: int = 40) -> str:
    """Short result line shown after a button is pressed."""
    text = explicit.strip() or _SETTLED_FALLBACK.get(choice_id) or choice_id
    return text[:limit] or "已处理"


def wecom_button_key(choice_id: str, settled: str) -> str:
    """Button key. A localized result is appended for the known approval ids."""
    choice_id = choice_id[:64]
    settled = settled.strip()
    if not settled or choice_id not in _WECOM_KEY_IDS:
        return choice_id[:128]
    token = base64.urlsafe_b64encode(settled.encode()).decode().rstrip("=")
    return f"{choice_id}.{token}"[:128]


def unpack_wecom_choice(raw: str) -> tuple[str, str]:
    """Split a WeCom button key into the choice id and an optional result line."""
    choice_id, sep, token = raw.partition(".")
    if not sep or choice_id not in _WECOM_KEY_IDS or not token:
        return raw, ""
    try:
        settled = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
    except (ValueError, UnicodeDecodeError):
        return choice_id, ""
    return choice_id, settled


def wecom_settled_card(request_id: str, label: str) -> dict[str, object]:
    """Card WeCom renders as grey text that cannot be clicked again."""
    text = settled_label("", label, limit=20)
    return {
        "card_type": "button_interaction",
        "main_title": {"title": text, "desc": ""},
        "task_id": request_id[:128],
        "button_list": [{"text": text, "style": 2, "key": "settled"}],
        "replace_text": text,
    }


def feishu_settled_card(title: str, body: str, label: str) -> dict[str, object]:
    """Same card without buttons, plus the result line."""
    elements: list[dict[str, object]] = []
    if body.strip():
        elements.append({"tag": "div", "text": {"tag": "lark_md", "content": body[:8000]}})
    elements.append(
        {"tag": "note", "elements": [{"tag": "plain_text", "content": settled_label("", label, limit=100)}]}
    )
    return {
        "config": {"wide_screen_mode": True, "update_multi": True},
        "header": {"title": {"tag": "plain_text", "content": (title or label)[:100]}},
        "elements": elements,
    }


def dingtalk_card_params(prompt: ApprovalPrompt) -> dict[str, str]:
    """DingTalk ``cardParamMap`` payload for a custom interactive approval template."""
    actions: list[dict[str, object]] = []
    for choice in prompt.choices[:6]:
        actions.append(
            {
                "id": choice.choice_id[:64],
                "label": choice.label[:40],
                "style": choice.style,
                "params": {
                    "octop_approval_request_id": prompt.request_id,
                    "octop_approval_choice_id": choice.choice_id,
                    "octop_approval_settled": settled_label(choice.choice_id, choice.settled),
                    "octop_approval_title": prompt.title[:100],
                    "octop_approval_body": prompt.body[:500],
                },
            }
        )
    body = prompt.body[:4000] or prompt.title[:100]
    return {
        "title": prompt.title[:100],
        "body": body,
        "markdown": body,
        "status": "pending",
        "settled_text": "",
        "request_id": prompt.request_id,
        "actions_json": json.dumps(actions, ensure_ascii=False),
    }


def dingtalk_settled_card_params(title: str, body: str, label: str) -> dict[str, str]:
    """DingTalk ``cardParamMap`` state after a button click settles the card."""
    settled = settled_label("", label, limit=100)
    clean_body = body[:4000].strip()
    markdown = f"{clean_body}\n\n> {settled}" if clean_body else settled
    return {
        "title": (title or settled)[:100],
        "body": clean_body,
        "markdown": markdown,
        "status": "settled",
        "settled_text": settled,
        "actions_json": "[]",
    }


def accept_click(
    settled: SettledRequests,
    request_id: str,
    choice_id: str,
    explicit: str = "",
) -> ApprovalDecision | None:
    """Claim a click once and turn it into the reply the host already understands."""
    request_id = request_id.strip()
    choice_id = choice_id.strip()
    if not request_id or not choice_id or choice_id == "settled":
        return None
    return ApprovalDecision(
        request_id,
        choice_id,
        choice_reply_text(request_id, choice_id),
        settled_label(choice_id, explicit),
        settled.claim(request_id),
    )


def choice_reply_text(request_id: str, choice_id: str) -> str:
    """Turn a card click into the text the host already understands."""
    if choice_id == "approve":
        return f"/approve {request_id}".strip()
    if choice_id == "allow_tools":
        return f"/approve {request_id} tool".strip()
    if choice_id == "allow_all":
        return f"/approve {request_id} all".strip()
    if choice_id == "reject":
        return "/reject"
    return choice_id
