"""Offline coverage for native Feishu video uploads and dispatch deduplication."""

from __future__ import annotations

import base64
import json
from unittest.mock import AsyncMock

import pytest

from octop_gateway.channels import feishu
from octop_gateway.channels.feishu import FeishuChannel, FeishuConfig
from octop_gateway.models import ChannelSubject, FileContent, MessageEvent, MessageEventType, VideoContent

_SUBJECT = ChannelSubject("oc_example", chat_type="group")


def _video(data: bytes = b"mp4 bytes", *, filename: str = "clip.mp4", duration: int | None = None) -> VideoContent:
    return VideoContent(
        filename=filename,
        mime_type="video/mp4",
        data=base64.b64encode(data).decode("ascii"),
        duration=duration,
    )


@pytest.fixture
def outbox(monkeypatch: pytest.MonkeyPatch):
    parts = []

    async def process(_message):
        for part in parts:
            yield MessageEvent(type=MessageEventType.MESSAGE, content=[part])
        yield MessageEvent.completed()

    channel = FeishuChannel(process, FeishuConfig())
    upload_image = AsyncMock(return_value="image-key")
    upload_file = AsyncMock(return_value="file-key")
    send_message = AsyncMock(return_value={"code": 0})
    reply_message = AsyncMock(return_value={"code": 0})
    send_text = AsyncMock()
    fetch_media = AsyncMock()
    monkeypatch.setattr(feishu, "_video_preview", lambda _data: (b"jpeg-frame", 15040))
    monkeypatch.setattr(channel, "_upload_image_to_feishu", upload_image)
    monkeypatch.setattr(channel, "_upload_file_payload", upload_file)
    monkeypatch.setattr(channel, "_send_message", send_message)
    monkeypatch.setattr(channel, "_reply_message", reply_message)
    monkeypatch.setattr(channel, "_send_text", send_text)
    monkeypatch.setattr(channel, "fetch_remote_media", fetch_media)
    return channel, parts, upload_image, upload_file, send_message, reply_message, send_text, fetch_media


async def _dispatch(channel: FeishuChannel) -> bool:
    message = channel.parse_inbound(
        {
            "message_id": "om_example",
            "message_type": "text",
            "chat_type": "p2p",
            "content": json.dumps({"text": "send the result"}),
            "sender": {"sender_id": "ou_example"},
        }
    )
    assert message is not None
    return await channel._process_inbound(message, _SUBJECT)


async def test_mp4_carries_original_name_cover_and_duration(outbox) -> None:
    channel, _, upload_image, upload_file, send, *_ = outbox
    await channel._send_media(_SUBJECT, _video())
    cover = upload_image.await_args.args[0]
    assert cover.mime_type == "image/jpeg"
    assert base64.b64decode(cover.data) == b"jpeg-frame"
    upload_file.assert_awaited_once_with(
        b"mp4 bytes", filename="clip.mp4", content_type="video/mp4", file_type="mp4", duration=15040
    )
    sent = send.await_args.kwargs
    assert sent["receive_id"] == _SUBJECT.subject_id
    assert sent["msg_type"] == "media"
    assert json.loads(sent["content"]) == {"image_key": "image-key", "file_key": "file-key"}


async def test_mp4_in_thread_uses_reply_and_keeps_known_duration(outbox) -> None:
    channel, _, _, upload_file, send, reply, *_ = outbox
    thread = ChannelSubject("oc_example", metadata={"thread_id": "omt_thread", "message_id": "om_parent"})
    await channel._send_media(thread, _video(duration=16000))
    assert upload_file.await_args.kwargs["duration"] == 16000
    assert reply.await_args.args == ("om_parent",)
    assert reply.await_args.kwargs["msg_type"] == "media"
    send.assert_not_awaited()


async def test_only_successful_deliveries_are_deduplicated_for_the_current_turn(outbox) -> None:
    channel, parts, upload_image, upload_file, send, _, text, _ = outbox
    send.side_effect = [{"code": 1}, {"code": 0}, {"code": 0}, {"code": 0}]
    parts.extend([_video(b"A"), _video(b"A"), _video(b"A", filename="renamed.mp4"), _video(b"B")])
    assert await _dispatch(channel)
    assert send.await_count == upload_file.await_count == upload_image.await_count == 3
    text.assert_awaited_once_with(_SUBJECT, "[Video (delivery failed)]")
    parts[:] = [_video(b"A")]
    assert await _dispatch(channel)
    assert send.await_count == 4


async def test_cover_upload_failure_still_delivers_video(outbox) -> None:
    channel, _, upload_image, upload_file, send, *_ = outbox
    upload_image.side_effect = RuntimeError("cover rejected")
    await channel._send_media(_SUBJECT, _video())
    assert upload_file.await_args.kwargs["duration"] == 15040
    assert json.loads(send.await_args.kwargs["content"]) == {"file_key": "file-key"}


async def test_video_url_only_retains_link_delivery_without_fetching(outbox) -> None:
    channel, _, _, upload_file, send, _, text, fetch = outbox
    await channel._send_media(_SUBJECT, VideoContent(url="https://example.com/clip.mp4"))
    fetch.assert_not_awaited()
    upload_file.assert_not_awaited()
    send.assert_not_awaited()
    text.assert_awaited_once_with(_SUBJECT, "[Video: https://example.com/clip.mp4]")


async def test_non_mp4_and_regular_file_keep_file_message_format(outbox) -> None:
    channel, _, upload_image, upload_file, send, *_ = outbox
    video = VideoContent(filename="clip.webm", mime_type="video/webm", data=_video().data)
    await channel._send_media(_SUBJECT, video)
    assert upload_file.await_args.kwargs["file_type"] == "stream"
    assert send.await_args.kwargs["msg_type"] == "file"
    await channel._send_media(_SUBJECT, FileContent(filename="report.pdf", data=_video().data))
    assert upload_file.await_args.kwargs["file_type"] == "pdf"
    assert send.await_args.kwargs["msg_type"] == "file"
    upload_image.assert_not_awaited()
