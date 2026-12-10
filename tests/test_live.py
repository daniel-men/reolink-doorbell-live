"""Tests for the live stream view of battery cameras.

These run without a Home Assistant instance: the view only needs the hass.data
registry, the config entry lookup and the Baichuan live stream, which are faked.
"""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

from aiohttp import web
from aiohttp.test_utils import make_mocked_request
from reolink_aio.exceptions import ReolinkError
import pytest

from custom_components.reolink import live
from custom_components.reolink.live import LiveStreamView

ENTRY_ID = "01TESTENTRY"
TOKEN = "abc123"


class FakeStream:
    """Stands in for Baichuan.stream_live_mp4 and records whether it was closed."""

    def __init__(self, chunks: list[bytes], fail_first: bool = False) -> None:
        self._chunks = list(chunks)
        self._fail_first = fail_first
        self.closed = False
        self.started = False

    def __aiter__(self) -> FakeStream:
        return self

    async def __anext__(self) -> bytes:
        if self._fail_first:
            raise ReolinkError("camera did not answer")
        if not self._chunks:
            raise StopAsyncIteration
        self.started = True
        return self._chunks.pop(0)

    async def aclose(self) -> None:
        self.closed = True


class FakeResponse:
    """Stands in for web.StreamResponse."""

    def __init__(self, *args: Any, fail_on_write: bool = False, **kwargs: Any) -> None:
        self.written: list[bytes] = []
        self.status = 200
        self._fail_on_write = fail_on_write

    async def prepare(self, request: Any) -> None:
        return None

    async def write(self, data: bytes) -> None:
        if self._fail_on_write:
            raise ConnectionResetError("viewer left")
        self.written.append(data)


def _hass_with_camera(token: str = TOKEN, channel: int = 0) -> Any:
    hass = SimpleNamespace(data={})
    camera = SimpleNamespace(access_tokens=[token])
    live.get_live_cameras(hass)[(ENTRY_ID, channel)] = camera
    return hass


def _host_with_stream(stream: FakeStream) -> Any:
    baichuan = SimpleNamespace(stream_live_mp4=lambda ch, s, ffmpeg: stream)
    return SimpleNamespace(api=SimpleNamespace(baichuan=baichuan))


def _request(query: str) -> web.Request:
    return make_mocked_request("GET", f"/api/reolink/live/{ENTRY_ID}/0/sub?{query}")


@pytest.fixture
def patch_env(monkeypatch: pytest.MonkeyPatch):
    def apply(host: Any, response_cls: Any = FakeResponse) -> None:
        monkeypatch.setattr(live, "get_host", lambda hass, entry_id: host)
        monkeypatch.setattr(
            live, "get_ffmpeg_manager", lambda hass: SimpleNamespace(binary="ffmpeg")
        )
        monkeypatch.setattr(live.web, "StreamResponse", response_cls)

    return apply


def test_rejects_wrong_token(patch_env) -> None:
    stream = FakeStream([b"x"])
    patch_env(_host_with_stream(stream))
    view = LiveStreamView(_hass_with_camera())
    with pytest.raises(web.HTTPUnauthorized):
        asyncio.run(view.get(_request("token=wrong"), ENTRY_ID, "0", "sub"))
    assert not stream.started


def test_rejects_missing_camera(patch_env) -> None:
    stream = FakeStream([b"x"])
    patch_env(_host_with_stream(stream))
    view = LiveStreamView(_hass_with_camera(channel=1))
    with pytest.raises(web.HTTPUnauthorized):
        asyncio.run(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))


def test_rejects_non_ascii_token(patch_env) -> None:
    stream = FakeStream([b"x"])
    patch_env(_host_with_stream(stream))
    view = LiveStreamView(_hass_with_camera())
    with pytest.raises(web.HTTPUnauthorized):
        asyncio.run(view.get(_request("token=%C3%A4"), ENTRY_ID, "0", "sub"))


def test_rejects_unknown_stream(patch_env) -> None:
    patch_env(_host_with_stream(FakeStream([])))
    view = LiveStreamView(_hass_with_camera())
    with pytest.raises(web.HTTPBadRequest):
        asyncio.run(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "telephoto"))


def test_streams_and_closes_preview_when_done(patch_env) -> None:
    stream = FakeStream([b"moof", b"mdat"])
    patch_env(_host_with_stream(stream))
    view = LiveStreamView(_hass_with_camera())
    response = asyncio.run(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
    assert response.written == [b"moof", b"mdat"]
    assert stream.closed


def test_viewer_leaving_closes_preview(patch_env) -> None:
    stream = FakeStream([b"moof", b"mdat", b"mdat"])
    patch_env(
        _host_with_stream(stream),
        response_cls=lambda *a, **k: FakeResponse(fail_on_write=True),
    )
    view = LiveStreamView(_hass_with_camera())
    # the first write fails: the viewer left, so the preview must still be stopped
    asyncio.run(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
    assert stream.closed


def test_camera_failure_returns_503_and_closes(patch_env) -> None:
    stream = FakeStream([], fail_first=True)
    patch_env(_host_with_stream(stream))
    view = LiveStreamView(_hass_with_camera())
    response = asyncio.run(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
    assert response.status == 503
    assert stream.closed


def test_previous_token_stays_valid_after_rotation(patch_env) -> None:
    # HA keeps the last two access tokens of a camera entity
    stream = FakeStream([b"moof"])
    patch_env(_host_with_stream(stream))
    hass = SimpleNamespace(data={})
    live.get_live_cameras(hass)[(ENTRY_ID, 0)] = SimpleNamespace(
        access_tokens=["old", TOKEN]
    )
    view = LiveStreamView(hass)
    response = asyncio.run(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
    assert response.written == [b"moof"]


class HangingStream(FakeStream):
    """A camera that never sends a frame, like a sleeping battery camera."""

    async def __anext__(self) -> bytes:
        await asyncio.sleep(10)
        raise StopAsyncIteration


def test_camera_silent_times_out_and_releases_preview(patch_env, monkeypatch) -> None:
    # The preview must be closed when the camera sends nothing, so the next
    # viewer is not refused with "cannot receive multiple payloads".
    stream = HangingStream([])
    patch_env(_host_with_stream(stream))
    monkeypatch.setattr(live, "FIRST_FRAME_TIMEOUT", 0.05)
    view = LiveStreamView(_hass_with_camera())
    response = asyncio.run(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
    assert response.status == 503
    assert stream.closed


def test_viewer_gone_before_first_frame_releases_preview(patch_env, monkeypatch) -> None:
    # A viewer that gives up while we wait must not leave the preview running.
    stream = HangingStream([])
    patch_env(_host_with_stream(stream))
    monkeypatch.setattr(live, "FIRST_FRAME_TIMEOUT", 30)
    view = LiveStreamView(_hass_with_camera())

    async def viewer_gives_up() -> None:
        task = asyncio.create_task(
            view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub")
        )
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    asyncio.run(viewer_gives_up())
    assert stream.closed
