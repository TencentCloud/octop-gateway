"""DingTalk A2UI progress-card builders for the DingTalk channel.

Builds the two-frame card described by DingTalk's A2UI "progress" pattern:

* a running frame delivered immediately on inbound: a ``CollapsiblePanel``
  (``variant="reasoning"``) whose title carries the ``[AIGenerating]`` marker
  and ``textEffect="shimmer"``, collapsed by default;
* incremental updates (tool steps as public operation lines, streamed answer
  body) followed by a FINISH frame that drops the shimmer and exposes the
  final answer Markdown.

Raw model reasoning is never rendered on the card; callers only feed public
operation summaries and the visible answer text.

This module is pure logic: it builds JSON-serialisable A2UI messages and the
create/update request payloads.  HTTP calls live in
:class:`octop_gateway.channels.dingtalk.DingTalkChannel`.
"""

from __future__ import annotations

import json
import uuid
from typing import Any

A2UI_VERSION = "v1.0"
A2UI_PROTOCOL_VERSION = "1.0"
A2UI_CATALOG_ID = "https://dingtalk.com/card/a2ui/catalogs/public/catalog.json"

A2UI_FLOW_PROCESSING = "PROCESSING"
A2UI_FLOW_FINISH = "FINISH"
A2UI_FLOW_ERROR = "ERROR"

DEFAULT_RUNNING_TITLE = "[AIGenerating]正在处理你的问题…"
DEFAULT_DONE_TITLE = "已完成"
DEFAULT_FAILED_TITLE = "处理失败"
DEFAULT_STATUS_TEXT = "正在处理中…"

_COLOR_TOKEN_SECONDARY = "common_level2_base_color"
_MAX_SUMMARY_LINES = 10

__all__ = [
    "A2UI_CATALOG_ID",
    "A2UI_FLOW_ERROR",
    "A2UI_FLOW_FINISH",
    "A2UI_FLOW_PROCESSING",
    "A2UI_PROTOCOL_VERSION",
    "A2UI_VERSION",
    "DEFAULT_DONE_TITLE",
    "DEFAULT_FAILED_TITLE",
    "DEFAULT_RUNNING_TITLE",
    "DEFAULT_STATUS_TEXT",
    "DingTalkA2UICard",
    "a2ui_annotation_artifact",
    "a2ui_flow_statuses",
]


def _message(payload: dict[str, Any]) -> str:
    """Serialise one A2UI message to the JSON string expected by DingTalk."""
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


def a2ui_annotation_artifact(surface_id: str, component_id: str = "answer") -> dict[str, str]:
    """Return an ``artifact`` annotation; the server builds the chat summary from it."""
    return {"surfaceId": surface_id, "componentId": component_id, "type": "artifact"}


def a2ui_flow_statuses() -> tuple[str, ...]:
    """Enumerated A2UI flow states accepted by the update endpoint."""
    return (
        "PROCESSING",
        "INPUTTING",
        "EXECUTING",
        "CONFIRMING",
        "CONFIRMED",
        "FINISH",
        "ERROR",
        "ABORTED",
        "TIMEOUT",
    )


class DingTalkA2UICard:
    """Stateful, transport-free builder for one A2UI progress card."""

    def __init__(
        self,
        *,
        surface_id: str,
        running_title: str = DEFAULT_RUNNING_TITLE,
        done_title: str = DEFAULT_DONE_TITLE,
        failed_title: str = DEFAULT_FAILED_TITLE,
        status_text: str = DEFAULT_STATUS_TEXT,
        show_steps: bool = True,
        catalog_id: str = A2UI_CATALOG_ID,
    ) -> None:
        self.surface_id = surface_id
        self.track_id: str | None = None
        self._catalog_id = catalog_id
        self._running_title = running_title
        self._done_title = done_title
        self._failed_title = failed_title
        self._status_text = status_text
        self._show_steps = show_steps
        self._steps: list[tuple[str, bool]] = []
        self._steps_visible = False
        self._answer = ""
        self._answer_visible = False
        self._finalized = False

    # ------------------------------------------------------------------
    # Read-only state
    # ------------------------------------------------------------------

    @property
    def answer(self) -> str:
        """Currently published answer Markdown."""
        return self._answer

    @property
    def steps(self) -> list[tuple[str, bool]]:
        """Public tool steps as ``(name, done)`` pairs."""
        return list(self._steps)

    @property
    def finalized(self) -> bool:
        return self._finalized

    # ------------------------------------------------------------------
    # Component builders
    # ------------------------------------------------------------------

    def _panel_component(self, title: str, *, running: bool) -> dict[str, Any]:
        component: dict[str, Any] = {
            "id": "executionPanel",
            "component": "CollapsiblePanel",
            "title": title,
            "children": ["executionTimeline"],
            "colorToken": _COLOR_TOKEN_SECONDARY,
            "variant": "reasoning",
            "fallbackMarkdown": title,
            "defaultExpanded": False,
        }
        if running:
            component["textEffect"] = "shimmer"
        return component

    def _summary_component(self) -> dict[str, Any]:
        return {
            "id": "executionSummary",
            "component": "Text",
            "text": self._status_text,
            "colorToken": _COLOR_TOKEN_SECONDARY,
            "maxLine": _MAX_SUMMARY_LINES,
        }

    def _timeline_component(self) -> dict[str, Any]:
        children = ["executionSummary"]
        if self._steps:
            children.append("executionSteps")
        return {"id": "executionTimeline", "component": "Column", "children": children, "gap": 6}

    def _steps_component(self) -> dict[str, Any]:
        lines = []
        for name, done in self._steps:
            if done:
                lines.append(f"- 已完成 · {name}")
            else:
                lines.append(f"- 进行中 · {name}…")
        return {"id": "executionSteps", "component": "Markdown", "content": "\n".join(lines)}

    def _answer_component(self) -> dict[str, Any]:
        return {"id": "answer", "component": "Markdown", "content": self._answer}

    def _root_component(self, *, with_answer: bool) -> dict[str, Any]:
        children = ["executionPanel"]
        if with_answer:
            children.append("answer")
        return {"id": "root", "component": "Column", "children": children, "gap": 8}

    @staticmethod
    def _components_message(surface_id: str, components: list[dict[str, Any]]) -> str:
        return _message(
            {
                "version": A2UI_VERSION,
                "updateComponents": {"surfaceId": surface_id, "components": components},
            }
        )

    # ------------------------------------------------------------------
    # Creation
    # ------------------------------------------------------------------

    def initial_messages(self) -> list[str]:
        """Return the three messages that create the running-frame card surface."""
        return [
            _message(
                {
                    "version": A2UI_VERSION,
                    "createSurface": {"surfaceId": self.surface_id, "catalogId": self._catalog_id},
                }
            ),
            _message(
                {
                    "version": A2UI_VERSION,
                    "updateDataModel": {"surfaceId": self.surface_id, "path": "/", "value": {}},
                }
            ),
            self._components_message(
                self.surface_id,
                [
                    self._root_component(with_answer=False),
                    self._panel_component(self._running_title, running=True),
                    self._timeline_component(),
                    self._summary_component(),
                ],
            ),
        ]

    def creation_payload(self, *, track_id: str, space: dict[str, Any]) -> dict[str, Any]:
        """Build the ``createAndDeliver`` request body for the running frame.

        ``space`` must hold ``openSpaceId`` plus the matching deliver/space model
        built by the channel.  The A2UI endpoint rejects ``supportForward: true``.
        """
        self.track_id = track_id
        payload: dict[str, Any] = {
            "outTrackId": track_id,
            "protocolVersion": A2UI_PROTOCOL_VERSION,
            "flowStatus": A2UI_FLOW_PROCESSING,
            "a2uiMessages": self.initial_messages(),
            **space,
        }
        return payload

    # ------------------------------------------------------------------
    # Progress updates
    # ------------------------------------------------------------------

    def on_tool_start(self, name: str) -> list[str]:
        """Record a started public tool step; returns an update message or ``[]``."""
        label = name.strip() or "tool"
        if not self._show_steps:
            return []
        self._steps.append((label, False))
        return self._steps_update()

    def on_tool_end(self, name: str) -> list[str]:
        """Mark the latest running step with ``name`` as done."""
        label = name.strip() or "tool"
        if not self._show_steps:
            return []
        for index in range(len(self._steps) - 1, -1, -1):
            step_name, done = self._steps[index]
            if step_name == label and not done:
                self._steps[index] = (step_name, True)
                return self._steps_update()
        return []

    def _steps_update(self) -> list[str]:
        components: list[dict[str, Any]] = []
        if not self._steps_visible:
            self._steps_visible = True
            components.append(self._timeline_component())
        components.append(self._steps_component())
        return [self._components_message(self.surface_id, components)]

    def on_answer(self, text: str) -> list[str]:
        """Publish the visible answer Markdown; returns an update message or ``[]``."""
        body = text.strip()
        if not body or body == self._answer:
            return []
        self._answer = body
        components: list[dict[str, Any]] = []
        if not self._answer_visible:
            self._answer_visible = True
            components.append(self._root_component(with_answer=True))
        components.append(self._answer_component())
        return [self._components_message(self.surface_id, components)]

    # ------------------------------------------------------------------
    # Terminal frames
    # ------------------------------------------------------------------

    def finish(self, *, answer: str | None = None) -> list[str]:
        """Build the FINISH frame: completed panel (no shimmer) + final answer."""
        if self._finalized:
            return []
        if answer is not None:
            self._answer = answer.strip()
        self._finalized = True
        components: list[dict[str, Any]] = [self._panel_component(self._done_title, running=False)]
        if self._steps and self._show_steps:
            components.append(self._steps_component())
        if self._answer:
            if not self._answer_visible:
                self._answer_visible = True
                components.append(self._root_component(with_answer=True))
            components.append(self._answer_component())
        return [self._components_message(self.surface_id, components)]

    def fail(self, *, message: str = "") -> list[str]:
        """Build the ERROR frame: failed panel (no shimmer) + optional message."""
        if self._finalized:
            return []
        self._finalized = True
        body = message.strip()
        components: list[dict[str, Any]] = [self._panel_component(self._failed_title, running=False)]
        if body:
            self._answer = body
            if not self._answer_visible:
                self._answer_visible = True
                components.append(self._root_component(with_answer=True))
            components.append(self._answer_component())
        return [self._components_message(self.surface_id, components)]

    def annotations(self) -> list[dict[str, str]]:
        """Annotations to send with the terminal update so the summary uses ``answer``."""
        if not self._answer:
            return []
        return [a2ui_annotation_artifact(self.surface_id, "answer")]


def new_out_update_id() -> str:
    """Return a fresh idempotency key for one A2UI card update call."""
    return uuid.uuid4().hex
