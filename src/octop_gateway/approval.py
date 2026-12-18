"""Channel-neutral human-in-the-loop prompts.

A channel may render :class:`ApprovalPrompt` as a native card. Channels that
cannot do so fall back to :func:`approval_fallback_text`.
"""

from __future__ import annotations

import base64
import json
import re
from collections import OrderedDict
from dataclasses import dataclass
from typing import Literal

ChoiceStyle = Literal["primary", "danger", "default"]
_PROGRESS_SUFFIX_RE = re.compile(r" \(\d+/\d+\)$")

# Neutral English fallbacks when the host omits a localized settled label.
_SETTLED_FALLBACK = {
    "approve": "Approved",
    "allow_tools": "Allowed",
    "allow_all": "Allowed all",
    "reject": "Rejected",
}
_LEGACY_WECOM_KEY_IDS = frozenset(_SETTLED_FALLBACK)
_WECOM_SETTLED_SEP = ".~"


@dataclass(frozen=True)
class ApprovalChoice:
    """One button or selectable option on an approval or question card."""

    choice_id: str
    label: str
    style: ChoiceStyle = "default"
    settled: str = ""
    description: str = ""
    value: str = ""


@dataclass(frozen=True)
class ApprovalDecision:
    """One accepted click. ``first`` is false when this card was already used."""

    request_id: str
    choice_id: str
    reply_text: str
    label: str
    first: bool
    choice_ids: tuple[str, ...] = ()
    values: tuple[str, ...] = ()


@dataclass(frozen=True)
class ApprovalPrompt:
    """A permission approval or a structured question for the user.

    ``choice_id`` values ``approve``, ``allow_tools``, ``allow_all``, and
    ``reject`` resume a tool approval. Any other id is a question option id or
    answer text for ``ask_user_question``.
    """

    request_id: str
    kind: Literal["approval", "question"]
    title: str
    body: str
    choices: tuple[ApprovalChoice, ...] = ()
    ack: str = ""
    reject_ack: str = ""
    number_hint: str = ""
    multi_select: bool = False
    submit_label: str = ""
    fallback_text: str = ""


def _question_options_markdown(prompt: ApprovalPrompt, *, include_plain_labels: bool = False) -> str:
    """Format choice details when buttons cannot show descriptions or long labels."""
    lines: list[str] = []
    for index, choice in enumerate(prompt.choices, start=1):
        desc = choice.description.strip()
        label = choice.label.strip()
        if desc:
            lines.append(f"{index}. {label} — {desc}")
        elif include_plain_labels and label:
            lines.append(f"{index}. {label}")
    return "\n".join(lines)


def approval_fallback_text(prompt: ApprovalPrompt) -> str:
    """Plain-text rendering used when a channel has no native card."""
    if prompt.fallback_text.strip():
        return prompt.fallback_text.strip()
    lines = [prompt.title.strip(), prompt.body.strip()]
    for index, choice in enumerate(prompt.choices, start=1):
        desc = choice.description.strip()
        if desc:
            lines.append(f"{index}. {choice.label} — {desc}")
        else:
            lines.append(f"{index}. {choice.label}")
    if prompt.choices and prompt.number_hint.strip():
        lines.append(prompt.number_hint.strip())
    return "\n".join(line for line in lines if line)


def approval_callback_metadata(decision: ApprovalDecision) -> dict[str, object]:
    """Structured callback metadata carried on ``InboundMessage.metadata``.

    ``interaction`` is the host-neutral contract any upper layer can consume
    directly without parsing reply text. The legacy ``octop_hitl_*`` keys are
    kept alongside it for backwards compatibility.
    """
    choice_ids = list(decision.choice_ids) if decision.choice_ids else [decision.choice_id]
    values = list(decision.values) if decision.values else [decision.reply_text]
    return {
        "interaction": {
            "request_id": decision.request_id,
            "choice_id": decision.choice_id,
            "choice_ids": choice_ids,
            "values": values,
            "reply_text": decision.reply_text,
        },
        "octop_hitl_card_callback": True,
        "octop_hitl_request_id": decision.request_id,
        "octop_hitl_choice_id": decision.choice_id,
    }


def attach_callback_metadata(metadata: dict[str, object], raw_payload: object) -> None:
    """Copy callback metadata injected by a channel handler into ``metadata``."""
    if not isinstance(raw_payload, dict):
        return
    callback = raw_payload.get("_octop_hitl_callback")
    if isinstance(callback, dict):
        metadata.update(callback)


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
                    "octop_approval_settled": settled_label(choice.choice_id, choice.settled or choice.label),
                },
            }
        )
    body_text = prompt.body[:8000] or prompt.title
    if prompt.kind == "question":
        details = _question_options_markdown(prompt, include_plain_labels=False)
        if details:
            body_text = f"{body_text}\n\n{details}"[:8000]
    elements: list[dict[str, object]] = [
        {"tag": "div", "text": {"tag": "lark_md", "content": body_text}},
    ]
    if actions:
        if prompt.kind == "question":
            # Stack question choices one per row so Chinese labels are not squished.
            for action in actions:
                elements.append({"tag": "action", "actions": [action]})
        else:
            elements.append({"tag": "action", "actions": actions})
    return {
        "config": {"wide_screen_mode": True, "update_multi": True},
        "header": {"title": {"tag": "plain_text", "content": prompt.title[:100]}},
        "elements": elements,
    }


def _truncate_title(title: str, limit: int) -> str:
    """Truncate *title* to *limit* chars while preserving a trailing `` (k/n)`` progress suffix."""
    text = title.strip()
    if len(text) <= limit:
        return text
    match = _PROGRESS_SUFFIX_RE.search(text)
    if match:
        suffix = match.group(0)
        head_budget = limit - len(suffix)
        if head_budget >= 2:
            return f"{text[: head_budget - 1].rstrip()}…{suffix}"
        if head_budget == 1:
            return f"{text[:1]}{suffix}"
    return text[:limit]


def wecom_template_card(prompt: ApprovalPrompt) -> dict[str, object]:
    """WeCom template card body.

    Tool approvals use ``button_interaction`` (compact short actions).
    Structured questions (``kind == "question"``) use ``vote_interaction`` so
    each option occupies its own full-width row without horizontal squishing
    and multi-select maps natively to checkbox mode 1.
    """
    body = prompt.body.strip()
    head, sep, rest = body.partition("\n")
    main_title: dict[str, str] = {"title": _truncate_title(prompt.title, 26)}
    sub_title = ""
    if sep:
        if head.strip():
            main_title["desc"] = head.strip()[:30]
        sub_title = rest.strip()[:112]
    elif len(body) <= 30:
        main_title["desc"] = body
    else:
        sub_title = body[:112]

    if prompt.kind == "question":
        options: list[dict[str, object]] = [
            {
                "id": wecom_button_key(choice.choice_id, choice.settled),
                "text": choice.label[:30],
                "is_checked": False,
            }
            for choice in prompt.choices[:20]
        ]
        details = _question_options_markdown(prompt, include_plain_labels=False)
        if details:
            combined = f"{sub_title}\n{details}" if sub_title else details
            sub_title = combined[:112]
        submit_text = (prompt.submit_label.strip() or "Submit")[:20]
        card: dict[str, object] = {
            "card_type": "vote_interaction",
            "main_title": main_title,
            "task_id": prompt.request_id[:128],
            "checkbox": {
                "question_key": "answer",
                "option_list": options,
                "mode": 1 if prompt.multi_select else 0,
            },
            "submit_button": {
                "text": submit_text,
                "key": "submit",
            },
        }
        if sub_title:
            card["sub_title_text"] = sub_title
        return card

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
    card = {
        "card_type": "button_interaction",
        "main_title": main_title,
        "task_id": prompt.request_id[:128],
        "button_list": buttons,
    }
    if sub_title:
        card["sub_title_text"] = sub_title
    return card


def qq_prompt_text(prompt: ApprovalPrompt) -> str:
    """Markdown body for a QQ inline-keyboard approval or question card."""
    parts = [part for part in (prompt.title.strip(), prompt.body.strip()) if part]
    if prompt.kind == "question":
        need_list = any(len(choice.label.strip()) > 10 or choice.description.strip() for choice in prompt.choices)
        details = _question_options_markdown(prompt, include_plain_labels=need_list)
        if details:
            parts.append(details)
    return "\n\n".join(parts)


def qq_keyboard(prompt: ApprovalPrompt) -> dict[str, object]:
    """QQ inline keyboard. Button clicks arrive as ``INTERACTION_CREATE``."""
    per_row = 2 if prompt.kind == "approval" else (1 if len(prompt.choices) <= 5 else 2)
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
                            "settled": settled_label(choice.choice_id, choice.settled or choice.label),
                        },
                        ensure_ascii=False,
                    ),
                    "unsupport_tips": label,
                },
                "group_id": prompt.request_id[:64],
            }
        )
        if len(row) == per_row:
            rows.append({"buttons": row})
            row = []
    if row:
        rows.append({"buttons": row})
    return {"content": {"rows": rows}}


def telegram_prompt_text(prompt: ApprovalPrompt) -> str:
    """Plain-text header for a Telegram inline-keyboard prompt."""
    parts = [part for part in (prompt.title.strip(), prompt.body.strip()) if part]
    if prompt.kind == "question":
        details = _question_options_markdown(prompt, include_plain_labels=False)
        if details:
            parts.append(details)
    return "\n\n".join(parts)


class PromptRegistry:
    """Remember recently sent prompts so short choice ids resolve back to labels."""

    def __init__(self, limit: int = 1000) -> None:
        self._prompts: OrderedDict[str, ApprovalPrompt] = OrderedDict()
        self._limit = limit

    def remember(self, prompt: ApprovalPrompt) -> None:
        request_id = prompt.request_id.strip()
        if not request_id:
            return
        self._prompts[request_id] = prompt
        self._prompts.move_to_end(request_id)
        while len(self._prompts) > self._limit:
            self._prompts.popitem(last=False)

    def get(self, request_id: str) -> ApprovalPrompt | None:
        return self._prompts.get(request_id.strip())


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
    return text[:limit] or "Done"


def wecom_button_key(choice_id: str, settled: str) -> str:
    """Button key with an optional encoded settled label for any host choice id."""
    choice_id = choice_id[:64]
    settled = settled.strip()
    if not settled or settled == choice_id or _WECOM_SETTLED_SEP in choice_id:
        return choice_id[:128]
    token = base64.urlsafe_b64encode(settled.encode()).decode().rstrip("=")
    encoded = f"{choice_id}{_WECOM_SETTLED_SEP}{token}"
    return encoded if len(encoded) <= 128 else choice_id[:128]


def unpack_wecom_choice(raw: str) -> tuple[str, str]:
    """Split a WeCom button key into the choice id and an optional result line."""
    if _WECOM_SETTLED_SEP in raw:
        choice_id, _sep, token = raw.partition(_WECOM_SETTLED_SEP)
        if choice_id and token:
            try:
                settled = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
            except (ValueError, UnicodeDecodeError):
                return choice_id, ""
            return choice_id, settled
    choice_id, sep, token = raw.partition(".")
    if not sep or choice_id not in _LEGACY_WECOM_KEY_IDS or not token:
        return raw, ""
    try:
        settled = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)).decode()
    except (ValueError, UnicodeDecodeError):
        return choice_id, ""
    return choice_id, settled


def wecom_settled_card(
    request_id: str,
    label: str,
    *,
    card_type: str = "button_interaction",
) -> dict[str, object]:
    """Card WeCom renders as grey text that cannot be clicked again."""
    text = settled_label("", label, limit=20)
    if card_type == "vote_interaction":
        return {
            "card_type": "vote_interaction",
            "main_title": {"title": text, "desc": ""},
            "task_id": request_id[:128],
            "checkbox": {
                "question_key": "answer",
                "option_list": [{"id": "settled", "text": text, "is_checked": True}],
                "mode": 0,
            },
            "submit_button": {"text": text, "key": "settled"},
            "replace_text": text,
        }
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


def _resolve_prompt_choices(
    prompt: ApprovalPrompt | None,
    request_id: str,
    choice_id: str,
    explicit: str,
) -> tuple[str, str, tuple[str, ...], tuple[str, ...]]:
    """Resolve one or more clicked choice ids using *prompt* when available.

    Works identically for both ``approval`` and ``question`` prompts: an explicit
    ``choice.value`` supplied by the host always wins over legacy slash defaults.
    """
    if prompt is None or not prompt.choices:
        reply = choice_reply_text(request_id, choice_id)
        return reply, settled_label(choice_id, explicit), (choice_id,), (reply,)

    by_id = {c.choice_id: c for c in prompt.choices}
    if choice_id in by_id:
        picked = by_id[choice_id]
        if picked.value.strip():
            reply = picked.value.strip()
        elif prompt.kind == "question":
            reply = (picked.label or picked.choice_id).strip()
        else:
            reply = choice_reply_text(request_id, choice_id)
        label = settled_label(picked.choice_id, explicit or picked.settled or picked.label)
        return reply, label, (choice_id,), (reply,)

    # Multi-select callbacks join multiple option ids with "; ".
    tokens = [part.strip() for part in choice_id.split(";") if part.strip()]
    if len(tokens) > 1 and all(tok in by_id for tok in tokens):
        replies = [(by_id[tok].value or by_id[tok].label or tok).strip() for tok in tokens]
        labels = [by_id[tok].label.strip() or tok for tok in tokens]
        clean_replies = tuple(r for r in replies if r)
        joined_reply = "; ".join(clean_replies) or choice_id
        joined_label = explicit.strip() or ", ".join(labels)
        return joined_reply, settled_label(choice_id, joined_label), tuple(tokens), clean_replies or (joined_reply,)

    reply = choice_reply_text(request_id, choice_id)
    return reply, settled_label(choice_id, explicit), (choice_id,), (reply,)


def accept_click(
    settled: SettledRequests,
    request_id: str,
    choice_id: str,
    explicit: str = "",
    *,
    prompt: ApprovalPrompt | None = None,
) -> ApprovalDecision | None:
    """Claim a click once and resolve its reply text, label, and structured values."""
    request_id = request_id.strip()
    choice_id = choice_id.strip()
    if not request_id or not choice_id or choice_id == "settled":
        return None
    reply_text, label, choice_ids, values = _resolve_prompt_choices(
        prompt,
        request_id,
        choice_id,
        explicit,
    )
    return ApprovalDecision(
        request_id,
        choice_id,
        reply_text,
        label,
        settled.claim(request_id),
        choice_ids=choice_ids,
        values=values,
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
