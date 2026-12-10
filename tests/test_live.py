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
    camera = SimpleNamespace(stream_secret=token, access_tokens=["rotating"])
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
        monkeypatch.setattr(live, "LINGER_SECONDS", 0)
        # the remux to MPEG-TS has its own tests with a real ffmpeg
        monkeypatch.setattr(live, "remux_mpegts", lambda chunks, ffmpeg: chunks)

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


def test_access_token_is_not_accepted(patch_env) -> None:
    # The access token rotates every 5 minutes, so the stream URL uses the
    # fixed stream secret instead, and only that is accepted.
    stream = FakeStream([b"moof"])
    patch_env(_host_with_stream(stream))
    view = LiveStreamView(_hass_with_camera())
    with pytest.raises(web.HTTPUnauthorized):
        asyncio.run(view.get(_request("token=rotating"), ENTRY_ID, "0", "sub"))
    assert not stream.started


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


class LiveFeed:
    """A camera preview the test feeds by hand, counts how often it is started."""

    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self.starts = 0
        self.closed = 0

    def source(self, *args: Any) -> Any:
        self.starts += 1
        feed = self

        async def gen():
            try:
                while (chunk := await feed.queue.get()) is not None:
                    yield chunk
            finally:
                feed.closed += 1

        return gen()


class SlowResponse(FakeResponse):
    """A viewer that reads until the test stops it."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__()
        self.got = asyncio.Event()

    async def write(self, data: bytes) -> None:
        self.written.append(data)
        self.got.set()


async def _settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


def test_two_viewers_share_one_preview(patch_env) -> None:
    # HLS and WebRTC open the stream at the same time; the camera allows one preview.
    feed = LiveFeed()
    responses: list[SlowResponse] = []

    def make(*a: Any, **k: Any) -> SlowResponse:
        responses.append(SlowResponse())
        return responses[-1]

    patch_env(SimpleNamespace(api=SimpleNamespace(baichuan=SimpleNamespace(stream_live_mp4=feed.source))), response_cls=make)
    view = LiveStreamView(_hass_with_camera())

    async def run() -> None:
        a = asyncio.create_task(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
        b = asyncio.create_task(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
        await _settle()
        for chunk in (b"header", b"frag1", None):
            feed.queue.put_nowait(chunk)
        await asyncio.gather(a, b)

    asyncio.run(run())
    assert feed.starts == 1
    assert [r.written for r in responses] == [[b"header", b"frag1"]] * 2
    assert feed.closed == 1


def test_late_viewer_joins_at_next_chunk(patch_env) -> None:
    # The view serves MPEG-TS, which repeats its tables, so no header is replayed.
    feed = LiveFeed()
    responses: list[SlowResponse] = []

    def make(*a: Any, **k: Any) -> SlowResponse:
        responses.append(SlowResponse())
        return responses[-1]

    patch_env(SimpleNamespace(api=SimpleNamespace(baichuan=SimpleNamespace(stream_live_mp4=feed.source))), response_cls=make)
    view = LiveStreamView(_hass_with_camera())

    async def run() -> None:
        a = asyncio.create_task(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
        await _settle()
        feed.queue.put_nowait(b"header")
        feed.queue.put_nowait(b"frag1")
        await _settle()
        b = asyncio.create_task(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
        await _settle()
        feed.queue.put_nowait(b"frag2")
        feed.queue.put_nowait(None)
        await asyncio.gather(a, b)

    asyncio.run(run())
    assert feed.starts == 1
    assert responses[0].written == [b"header", b"frag1", b"frag2"]
    assert responses[1].written == [b"frag2"]


def test_mp4_broadcast_replays_header_to_late_viewer() -> None:
    feed = LiveFeed()

    async def run() -> None:
        broadcast = live.LiveBroadcast(feed.source, has_header=True)
        first = broadcast.add_viewer()
        feed.queue.put_nowait(b"header")
        feed.queue.put_nowait(b"frag1")
        await _settle()
        late = broadcast.add_viewer()
        feed.queue.put_nowait(b"frag2")
        await _settle()
        assert [first.get_nowait() for _ in range(3)] == [b"header", b"frag1", b"frag2"]
        assert [late.get_nowait() for _ in range(2)] == [b"header", b"frag2"]
        await broadcast.stop()

    asyncio.run(run())


def test_preview_runs_until_last_viewer_leaves(patch_env, monkeypatch) -> None:
    feed = LiveFeed()
    patch_env(SimpleNamespace(api=SimpleNamespace(baichuan=SimpleNamespace(stream_live_mp4=feed.source))), response_cls=SlowResponse)
    monkeypatch.setattr(live, "LINGER_SECONDS", 0.05)
    view = LiveStreamView(_hass_with_camera())

    async def run() -> None:
        a = asyncio.create_task(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
        b = asyncio.create_task(view.get(_request(f"token={TOKEN}"), ENTRY_ID, "0", "sub"))
        await _settle()
        feed.queue.put_nowait(b"header")
        await _settle()
        a.cancel()
        await asyncio.sleep(0.1)
        assert feed.closed == 0  # one viewer is still watching
        b.cancel()
        await asyncio.sleep(0.02)
        assert feed.closed == 0  # lingers briefly for a viewer that reconnects
        await asyncio.sleep(0.1)
        assert feed.closed == 1
        broadcast = live.get_live_broadcasts(view.hass)[(ENTRY_ID, 0, "sub")]
        assert not broadcast.active

    asyncio.run(run())


def test_viewer_that_falls_behind_is_dropped(patch_env, monkeypatch) -> None:
    monkeypatch.setattr(live, "VIEWER_QUEUE_SIZE", 2)
    feed = LiveFeed()
    patch_env(SimpleNamespace(api=SimpleNamespace(baichuan=SimpleNamespace(stream_live_mp4=feed.source))))

    async def run() -> None:
        broadcast = live.LiveBroadcast(feed.source)
        stuck = broadcast.add_viewer()
        for chunk in (b"h", b"f1", b"f2", b"f3"):
            feed.queue.put_nowait(chunk)
        await _settle()
        assert broadcast.viewers == 0
        assert stuck.get_nowait() is None  # told to end
        await broadcast.stop()

    asyncio.run(run())
    assert feed.closed == 1


def test_stop_live_broadcasts_on_unload(patch_env) -> None:
    feed = LiveFeed()
    patch_env(SimpleNamespace(api=SimpleNamespace(baichuan=SimpleNamespace(stream_live_mp4=feed.source))))
    hass = _hass_with_camera()

    async def run() -> None:
        view = LiveStreamView(hass)
        broadcast = view._broadcast(ENTRY_ID, 0, "sub")
        broadcast.add_viewer()
        await _settle()
        await live.async_stop_live_broadcasts(hass, ENTRY_ID)
        assert live.get_live_broadcasts(hass) == {}

    asyncio.run(run())
    assert feed.closed == 1
