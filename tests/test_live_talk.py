"""Tests for two-way audio: the talk view, the relay and the go2rtc backchannel.

The end-to-end test runs the backchannel's ffmpeg command, as go2rtc would, with
the real ffmpeg from imageio-ffmpeg and posts to the talk view on a local server.
"""

from __future__ import annotations

import asyncio
import math
import shlex
import struct
import subprocess
from types import SimpleNamespace
from typing import Any

from aiohttp import ClientSession, web
from aiohttp.test_utils import TestServer
import imageio_ffmpeg
from reolink_aio.exceptions import ReolinkError
import pytest

from custom_components.reolink import live
from custom_components.reolink.live import LiveTalkView, TalkRelay

ENTRY_ID = "01TESTENTRY"
TOKEN = "abc123"
SAMPLE_RATE = 16000


class FakeTalkApi:
    """Stands in for the Baichuan talk api and records what it was sent."""

    def __init__(self, busy: bool = False) -> None:
        self.busy = busy
        self.sessions: list[bytearray] = []
        self.active = False
        self.stops: list[bool] = []

    async def start_talk(self, channel: int) -> dict[str, Any]:
        if self.busy or self.active:
            raise ReolinkError("talk session already active")
        self.active = True
        self.sessions.append(bytearray())
        return {"sample_rate": SAMPLE_RATE}

    async def send_talk_audio(self, channel: int, pcm: bytes) -> None:
        assert self.active
        self.sessions[-1].extend(pcm)

    async def stop_talk(self, channel: int, wait: bool = True) -> None:
        self.active = False
        self.stops.append(wait)


def _hass(api: FakeTalkApi, monkeypatch: pytest.MonkeyPatch) -> Any:
    hass = SimpleNamespace(data={})
    live.get_live_cameras(hass)[(ENTRY_ID, 0)] = SimpleNamespace(stream_secret=TOKEN)
    host = SimpleNamespace(api=SimpleNamespace(baichuan=api))
    monkeypatch.setattr(live, "get_host", lambda hass, entry_id: host)
    return hass


async def _serve(view: LiveTalkView) -> TestServer:
    async def handler(request: web.Request) -> web.StreamResponse:
        return await view.post(
            request, request.match_info["config_entry_id"], request.match_info["channel"]
        )

    app = web.Application()
    app.router.add_post(LiveTalkView.url, handler)
    server = TestServer(app)
    await server.start_server()
    return server


def _url(server: TestServer, token: str = TOKEN) -> str:
    path = LiveTalkView.url.format(config_entry_id=ENTRY_ID, channel=0)
    return str(server.make_url(f"{path}?token={token}"))


def test_rejects_wrong_token(monkeypatch: pytest.MonkeyPatch) -> None:
    api = FakeTalkApi()
    view = LiveTalkView(_hass(api, monkeypatch))

    async def run() -> int:
        server = await _serve(view)
        try:
            async with ClientSession() as session:
                resp = await session.post(_url(server, "wrong"), data=b"\0" * 100)
                return resp.status
        finally:
            await server.close()

    assert asyncio.run(run()) == 401
    assert api.sessions == []


def test_relay_talks_while_audio_arrives_and_stops_after_pause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(live, "TALK_IDLE_TIMEOUT", 0.2)
    api = FakeTalkApi()
    view = LiveTalkView(_hass(api, monkeypatch))
    active_during_pause: list[bool] = []

    async def body():
        yield b"\1" * 640
        yield b"\2" * 640
        await asyncio.sleep(0.5)  # a pause ends the first talk session
        active_during_pause.append(api.active)
        yield b"\3" * 640

    async def run() -> int:
        server = await _serve(view)
        try:
            async with ClientSession() as session:
                resp = await session.post(_url(server), data=body())
                return resp.status
        finally:
            await server.close()

    assert asyncio.run(run()) == 204
    assert active_during_pause == [False]
    assert [bytes(s) for s in api.sessions] == [b"\1" * 640 + b"\2" * 640, b"\3" * 640]
    assert not api.active
    assert api.stops == [True, True]


def test_busy_speaker_drops_audio() -> None:
    api = FakeTalkApi(busy=True)
    relay = TalkRelay(api, 0)

    async def run() -> None:
        await relay.feed(b"\1" * 640)
        await relay.feed(b"\1" * 640)
        await relay.stop()

    asyncio.run(run())
    assert api.sessions == []
    assert api.stops == []


def test_send_failure_ends_session_without_waiting() -> None:
    api = FakeTalkApi()

    async def fail(channel: int, pcm: bytes) -> None:
        raise ReolinkError("camera stopped acknowledging")

    api.send_talk_audio = fail  # type: ignore[method-assign]
    relay = TalkRelay(api, 0)
    asyncio.run(relay.feed(b"\1" * 640))
    assert not relay.talking
    assert api.stops == [False]


def test_backchannel_source_format() -> None:
    source = live.talk_backchannel_source("ffmpeg", "http://127.0.0.1:8123/x?token=t", 16000)
    assert source.startswith("exec:ffmpeg ")
    assert source.endswith("#backchannel=1#format=pcm#audio=alaw/8000")
    assert "-method POST http://127.0.0.1:8123/x?token=t" in source
    assert " -ar 16000 -f s16le " in source


def _alaw_tone(seconds: float) -> bytes:
    """A 440 Hz tone as 8 kHz A-law, as the browser sends it."""
    pcm = b"".join(
        struct.pack("<h", int(8000 * math.sin(2 * math.pi * 440 * i / 8000)))
        for i in range(int(8000 * seconds))
    )
    return subprocess.run(
        [imageio_ffmpeg.get_ffmpeg_exe(), "-loglevel", "error", "-f", "s16le",
         "-ar", "8000", "-ac", "1", "-i", "pipe:0", "-f", "alaw", "pipe:1"],
        input=pcm,
        capture_output=True,
        check=True,
    ).stdout


def test_backchannel_ffmpeg_posts_pcm_to_talk_view(monkeypatch: pytest.MonkeyPatch) -> None:
    """Run the backchannel command like go2rtc: A-law on stdin, PCM to the view."""
    api = FakeTalkApi()
    view = LiveTalkView(_hass(api, monkeypatch))
    alaw = _alaw_tone(2.0)
    ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()

    async def run() -> None:
        server = await _serve(view)
        try:
            source = live.talk_backchannel_source(ffmpeg, _url(server), SAMPLE_RATE)
            command = source.removeprefix("exec:").split("#", 1)[0]
            process = await asyncio.create_subprocess_exec(
                *shlex.split(command), stdin=asyncio.subprocess.PIPE
            )
            assert process.stdin
            # go2rtc writes the audio packets as they arrive from the browser
            for i in range(0, len(alaw), 160):
                process.stdin.write(alaw[i : i + 160])
                await process.stdin.drain()
                await asyncio.sleep(0.02)
            process.stdin.close()
            assert await asyncio.wait_for(process.wait(), 10) == 0
        finally:
            await server.close()

    asyncio.run(run())
    received = b"".join(bytes(s) for s in api.sessions)
    # 2 s of 16 bit mono at 16 kHz
    assert abs(len(received) - 2 * 2 * SAMPLE_RATE) < 2 * SAMPLE_RATE // 10
    samples = struct.unpack(f"<{len(received) // 2}h", received)
    assert max(samples) > 4000  # the tone came through, not silence
    assert not api.active


class FakeStreams:
    """Stands in for the go2rtc rest client's streams api."""

    def __init__(self) -> None:
        self.streams: dict[str, Any] = {}
        self.added: list[tuple[str, list[str]]] = []

    async def list(self) -> dict[str, Any]:
        return self.streams

    async def add(self, name: str, sources: list[str]) -> None:
        self.added.append((name, sources))
        self.streams[name] = SimpleNamespace(
            producers=[SimpleNamespace(url=url) for url in sources]
        )


def _camera_with_go2rtc(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, FakeStreams]:
    import sys
    import types

    # The go2rtc integration needs go2rtc_client, which the tests do not install.
    util = types.ModuleType("homeassistant.components.go2rtc.util")
    util.get_camera_identifier = lambda camera: "reolink_cam_live"  # type: ignore[attr-defined]
    package = types.ModuleType("homeassistant.components.go2rtc")
    package.util = util  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "homeassistant.components.go2rtc", package)
    monkeypatch.setitem(sys.modules, "homeassistant.components.go2rtc.util", util)

    from custom_components.reolink.camera import ReolinkLiveCamera

    streams = FakeStreams()
    camera = object.__new__(ReolinkLiveCamera)
    camera._channel = 0
    camera._webrtc_provider = SimpleNamespace(_rest_client=SimpleNamespace(streams=streams))

    async def stream_source() -> str:
        return "http://ha/api/reolink/live/E/0/sub?token=t"

    camera.stream_source = stream_source
    camera.talk_source = lambda: "exec:ffmpeg -i pipe:0 http://ha/api/reolink/talk/E/0?token=t#backchannel=1"
    return camera, streams


def test_talk_backchannel_is_added_once(monkeypatch: pytest.MonkeyPatch) -> None:
    camera, streams = _camera_with_go2rtc(monkeypatch)
    asyncio.run(camera._async_add_talk_backchannel())
    asyncio.run(camera._async_add_talk_backchannel())
    assert len(streams.added) == 1
    name, sources = streams.added[0]
    assert name == "reolink_cam_live"
    assert sources[0] == "http://ha/api/reolink/live/E/0/sub?token=t"
    assert sources[1] == "ffmpeg:reolink_cam_live#audio=opus#query=log_level=debug"
    assert "#backchannel=1" in sources[2]


def test_talk_backchannel_replaces_stream_without_it(monkeypatch: pytest.MonkeyPatch) -> None:
    camera, streams = _camera_with_go2rtc(monkeypatch)
    # the stream as the go2rtc provider of Home Assistant sets it up
    streams.streams["reolink_cam_live"] = SimpleNamespace(
        producers=[
            SimpleNamespace(url="http://ha/api/reolink/live/E/0/sub?token=t"),
            SimpleNamespace(url="ffmpeg:reolink_cam_live#audio=opus#query=log_level=debug"),
        ]
    )
    asyncio.run(camera._async_add_talk_backchannel())
    assert len(streams.added) == 1


def test_no_go2rtc_provider_does_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    camera, streams = _camera_with_go2rtc(monkeypatch)
    camera._webrtc_provider = None
    asyncio.run(camera._async_add_talk_backchannel())
    assert streams.added == []
