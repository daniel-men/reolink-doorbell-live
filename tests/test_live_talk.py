"""Tests for two-way audio: the relay, the RTSP backchannel and the go2rtc stream.

The RTSP tests talk to the backchannel the way go2rtc 1.10 does (DESCRIBE with
the backchannel header, SETUP with interleaved TCP, PLAY, then RTP frames in the
RTSP connection), with real G.711 audio made by ffmpeg from imageio-ffmpeg.
"""

from __future__ import annotations

import asyncio
import math
import struct
import subprocess
from types import SimpleNamespace
from typing import Any

import imageio_ffmpeg
from reolink_aio.exceptions import ReolinkError
import pytest

from custom_components.reolink import live
from custom_components.reolink.live import TalkRelay, TalkRtspServer

SECRET = "abc123"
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


# --- relay -------------------------------------------------------------------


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
    asyncio.run(relay.feed(LOUD))
    assert not relay.talking
    assert api.stops == [False]


# 20 ms of 16 bit PCM: speech level, and the near-silence a viewer without a
# microphone sends (the Alexa camera view on a Fire TV does this).
LOUD = struct.pack("<320h", *([3000, -3000] * 160))
QUIET = struct.pack("<320h", *([40, -40] * 160))


class FakeClock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def test_pcm_level() -> None:
    assert live.pcm_level(LOUD) == 3000
    assert live.pcm_level(QUIET) == 40
    assert live.pcm_level(b"") == 0
    assert live.pcm_level(b"\1") == 0  # a stray odd byte is ignored


def test_silence_never_starts_talk() -> None:
    api = FakeTalkApi()
    clock = FakeClock()
    relay = TalkRelay(api, 0, clock)

    async def run() -> None:
        for _ in range(500):  # 10 s of near-silence, packet after packet
            clock.now += 0.02
            await relay.feed(QUIET)

    asyncio.run(run())
    assert api.sessions == []
    assert not relay.talking


def test_silence_after_speech_frees_speaker() -> None:
    api = FakeTalkApi()
    clock = FakeClock()
    relay = TalkRelay(api, 0, clock)

    async def run() -> None:
        await relay.feed(LOUD)
        assert relay.talking
        clock.now = 0.5
        await relay.feed(QUIET)  # the tail of a word is still played
        assert relay.talking
        clock.now = 1.0
        await relay.feed(QUIET)  # a second of silence: speaker freed
        assert not relay.talking
        clock.now = 5.0
        await relay.feed(QUIET)  # more silence starts nothing

    asyncio.run(run())
    assert [bytes(s) for s in api.sessions] == [LOUD + QUIET]
    assert api.stops == [True]


def test_short_pauses_keep_one_session() -> None:
    api = FakeTalkApi()
    clock = FakeClock()
    relay = TalkRelay(api, 0, clock)

    async def run() -> None:
        for now, pcm in ((0.0, LOUD), (0.5, QUIET), (0.9, LOUD), (1.5, QUIET)):
            clock.now = now
            await relay.feed(pcm)

    asyncio.run(run())
    assert relay.talking
    assert len(api.sessions) == 1


def test_levels_are_recorded_for_tuning() -> None:
    api = FakeTalkApi()
    clock = FakeClock()
    relay = TalkRelay(api, 0, clock)
    quieter = struct.pack("<320h", *([20, -20] * 160))

    async def run() -> None:
        for now, pcm in ((0.0, QUIET), (0.02, quieter), (0.04, LOUD), (0.06, LOUD)):
            clock.now = now
            await relay.feed(pcm)

    asyncio.run(run())
    levels = relay.levels
    assert levels.quiet == [40, 20]
    assert levels.loud == [3000, 3000]
    assert levels.starts == [3000]  # only the packet that started the session
    summary = levels.summary()
    assert f"threshold {live.TALK_SILENCE_LEVEL}" in summary
    assert "below it (ignored): 2 packets, median 40, 95% 40, max 40" in summary
    assert "above it: 2 packets, median 3000" in summary
    assert "sessions started at: 3000" in summary
    assert "above it: none" in live.TalkLevels().summary()


# --- G.711 and RTP -------------------------------------------------------------


def _g711(fmt: str, pcm: bytes) -> bytes:
    """Encode 8 kHz s16le PCM to G.711 with ffmpeg, as a browser would."""
    return subprocess.run(
        [imageio_ffmpeg.get_ffmpeg_exe(), "-loglevel", "error", "-f", "s16le",
         "-ar", "8000", "-ac", "1", "-i", "pipe:0", "-f", fmt, "pipe:1"],
        input=pcm,
        capture_output=True,
        check=True,
    ).stdout


def _tone(seconds: float, amplitude: int = 8000) -> list[int]:
    return [
        int(amplitude * math.sin(2 * math.pi * 440 * i / 8000))
        for i in range(int(8000 * seconds))
    ]


@pytest.mark.parametrize(("fmt", "payload_type"), [("alaw", 8), ("mulaw", 0)])
def test_g711_decodes_like_ffmpeg(fmt: str, payload_type: int) -> None:
    samples = _tone(0.1)
    encoded = _g711(fmt, struct.pack(f"<{len(samples)}h", *samples))
    decoded = live.g711_to_pcm(encoded, payload_type, 8000)
    out = struct.unpack(f"<{len(decoded) // 2}h", decoded)
    assert len(out) == len(samples)
    # G.711 keeps about 13 bits: the error stays small against the signal.
    assert max(abs(a - b) for a, b in zip(out, samples, strict=True)) < 300


def test_g711_known_values() -> None:
    assert live.g711_to_pcm(bytes([0xD5, 0x55]), 8, 8000) == struct.pack("<2h", 8, -8)
    assert live.g711_to_pcm(bytes([0xFF, 0x00]), 0, 8000) == struct.pack("<2h", 0, -32124)


def test_g711_resamples_to_talk_rate() -> None:
    pcm = live.g711_to_pcm(bytes([0xD5]) * 160, 8, 16000)
    assert len(pcm) == 320 * 2


def test_rtp_payload_skips_header_csrc_and_extension() -> None:
    plain = bytes([0x80, 8]) + b"\0" * 10 + b"audio"
    assert live.rtp_payload(plain) == (8, b"audio")
    csrc = bytes([0x81, 0x88]) + b"\0" * 10 + b"\0" * 4 + b"audio"
    assert live.rtp_payload(csrc) == (8, b"audio")
    ext = bytes([0x90, 0]) + b"\0" * 10 + b"\xbe\xde\x00\x01" + b"\0" * 4 + b"audio"
    assert live.rtp_payload(ext) == (0, b"audio")
    assert live.rtp_payload(b"\x00" * 20) is None


# --- RTSP backchannel ----------------------------------------------------------


class Go2rtcLikeClient:
    """Speaks RTSP to the backchannel like the go2rtc 1.10 RTSP client."""

    def __init__(self, url: str) -> None:
        self.url = url
        self.cseq = 0
        self.reader: asyncio.StreamReader
        self.writer: asyncio.StreamWriter

    async def connect(self, port: int) -> None:
        self.reader, self.writer = await asyncio.open_connection("127.0.0.1", port)

    async def request(self, method: str, url: str, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
        self.cseq += 1
        lines = [f"{method} {url} RTSP/1.0", f"CSeq: {self.cseq}",
                 "User-Agent: go2rtc/1.10.0", "Require: www.onvif.org/ver20/backchannel"]
        lines += [f"{k}: {v}" for k, v in (headers or {}).items()]
        self.writer.write(("\r\n".join(lines) + "\r\n\r\n").encode())
        await self.writer.drain()
        head = (await self.reader.readuntil(b"\r\n\r\n")).decode()
        status = int(head.split(" ", 2)[1])
        res = {}
        for line in head.split("\r\n")[1:]:
            key, sep, value = line.partition(":")
            if sep:
                res[key.strip().lower()] = value.strip()
        assert res["cseq"] == str(self.cseq)
        body = await self.reader.readexactly(int(res.get("content-length", "0")))
        return status, res, body

    async def send_rtp(self, payload_type: int, payload: bytes, seq: int) -> None:
        rtp = struct.pack("!BBHII", 0x80, payload_type, seq, seq * 160, 1234) + payload
        self.writer.write(b"$\x00" + struct.pack("!H", len(rtp)) + rtp)
        await self.writer.drain()


def _server(api: FakeTalkApi) -> TalkRtspServer:
    return TalkRtspServer(
        TalkRelay(api, 0),
        lambda path: path.rstrip("/") == f"{live.TALK_SOURCE_MARKER}{SECRET}",
        lambda: SAMPLE_RATE,
    )


def test_rtsp_backchannel_plays_audio_on_speaker(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(live, "TALK_IDLE_TIMEOUT", 0.3)
    api = FakeTalkApi()
    server = _server(api)
    samples = _tone(1.0)
    alaw = _g711("alaw", struct.pack(f"<{len(samples)}h", *samples))
    seen: dict[str, Any] = {}

    async def run() -> None:
        await server.start()
        url = server.url(SECRET)
        assert url is not None and url.startswith("rtsp://127.0.0.1:")
        client = Go2rtcLikeClient(url)
        await client.connect(server.port or 0)

        status, res, body = await client.request("DESCRIBE", url, {"Accept": "application/sdp"})
        assert status == 200
        sdp = body.decode()
        assert "m=audio 0 RTP/AVP 8 0" in sdp and "a=sendonly" in sdp
        base = res["content-base"]

        status, res, _ = await client.request(
            "SETUP", base + "trackID=0",
            {"Transport": "RTP/AVP/TCP;unicast;interleaved=0-1"},
        )
        assert status == 200
        assert "interleaved=0-1" in res["transport"]
        status, _, _ = await client.request("PLAY", base, {"Session": "1"})
        assert status == 200

        for seq, i in enumerate(range(0, len(alaw), 160)):
            await client.send_rtp(8, alaw[i : i + 160], seq)
            await asyncio.sleep(0.002)
        await asyncio.sleep(0.05)
        seen["talking"] = api.active

        # nobody talks for a while: the speaker is freed, the backchannel stays
        await asyncio.sleep(0.6)
        seen["after_pause"] = api.active
        # keepalive in between, as go2rtc sends it every 25 s
        status, _, _ = await client.request("OPTIONS", url)
        assert status == 200

        await client.send_rtp(8, alaw[:160], 999)
        await asyncio.sleep(0.05)
        seen["talking_again"] = api.active

        client.writer.close()
        await asyncio.sleep(0.1)
        await server.stop()

    asyncio.run(run())
    assert seen == {"talking": True, "after_pause": False, "talking_again": True}
    assert not api.active
    first = bytes(api.sessions[0])
    # 1 s of 8 kHz G.711 becomes 1 s of 16 bit PCM at 16 kHz
    assert len(first) == 2 * SAMPLE_RATE
    out = struct.unpack(f"<{len(first) // 2}h", first)
    assert max(out) > 7000  # the tone came through, not silence
    assert len(api.sessions) == 2


def test_rtsp_backchannel_ignores_viewer_without_microphone(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A viewer that streams near-silence the whole time leaves the speaker off."""
    caplog.set_level("INFO", logger=live.__name__)
    monkeypatch.setattr(live, "TALK_IDLE_TIMEOUT", 0.3)
    api = FakeTalkApi()
    server = _server(api)
    # A-law 0xD5 decodes to +8: the silence a browser or Alexa sends.
    silence = bytes([0xD5]) * 160

    async def run() -> None:
        await server.start()
        url = server.url(SECRET)
        assert url is not None
        client = Go2rtcLikeClient(url)
        await client.connect(server.port or 0)
        status, res, _ = await client.request("DESCRIBE", url, {"Accept": "application/sdp"})
        assert status == 200
        base = res["content-base"]
        await client.request(
            "SETUP", base + "trackID=0",
            {"Transport": "RTP/AVP/TCP;unicast;interleaved=0-1"},
        )
        await client.request("PLAY", base, {"Session": "1"})
        for seq in range(50):  # packets never pause, as with the Fire TV
            await client.send_rtp(8, silence, seq)
            await asyncio.sleep(0.02)
        client.writer.close()
        await asyncio.sleep(0.1)
        await server.stop()

    asyncio.run(run())
    assert api.sessions == []
    assert not api.active
    [record] = [r for r in caplog.records if r.message.startswith("Talk audio levels")]
    assert record.levelname == "INFO"
    assert "below it (ignored): 50 packets" in record.message
    assert "above it: none" in record.message


def test_rtsp_backchannel_rejects_wrong_secret() -> None:
    api = FakeTalkApi()
    server = _server(api)

    async def run() -> list[int]:
        await server.start()
        url = f"rtsp://127.0.0.1:{server.port}{live.TALK_SOURCE_MARKER}wrong"
        client = Go2rtcLikeClient(url)
        await client.connect(server.port or 0)
        codes = [
            (await client.request("DESCRIBE", url))[0],
            (await client.request("SETUP", url + "/trackID=0",
                                  {"Transport": "RTP/AVP/TCP;unicast;interleaved=0-1"}))[0],
        ]
        client.writer.close()
        await server.stop()
        return codes

    assert asyncio.run(run()) == [404, 404]
    assert api.sessions == []


def test_rtsp_server_only_listens_on_loopback() -> None:
    server = _server(FakeTalkApi())

    async def run() -> str:
        await server.start()
        assert server._server is not None
        host = server._server.sockets[0].getsockname()[0]
        await server.stop()
        return host

    assert asyncio.run(run()) == "127.0.0.1"
    assert server.url(SECRET) is None


# --- go2rtc stream --------------------------------------------------------------


class FakeStreams:
    """Stands in for the go2rtc rest client's streams api.

    Like go2rtc 1.10 it refuses sources with spaces and from insecure
    producers (exec, echo, expr), which may only come from its config file.
    """

    def __init__(self) -> None:
        self.streams: dict[str, Any] = {}
        self.added: list[tuple[str, list[str]]] = []

    async def list(self) -> dict[str, Any]:
        return self.streams

    async def add(self, name: str, sources: list[str]) -> None:
        for source in sources:
            scheme = source.split(":", 1)[0]
            if scheme in ("exec", "echo", "expr") or any(c.isspace() for c in source):
                raise RuntimeError(f"400 Bad Request: {source}")
        self.added.append((name, sources))
        self.streams[name] = SimpleNamespace(
            producers=[SimpleNamespace(url=url) for url in sources]
        )


TALK_URL = f"rtsp://127.0.0.1:40000{live.TALK_SOURCE_MARKER}{SECRET}"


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

    async def talk_source() -> str:
        return TALK_URL

    camera.stream_source = stream_source
    camera.talk_source = talk_source
    return camera, streams


def test_talk_backchannel_is_added_once(monkeypatch: pytest.MonkeyPatch) -> None:
    camera, streams = _camera_with_go2rtc(monkeypatch)
    asyncio.run(camera._async_add_talk_backchannel())
    asyncio.run(camera._async_add_talk_backchannel())
    assert len(streams.added) == 1
    name, sources = streams.added[0]
    assert name == "reolink_cam_live"
    assert sources == [
        "http://ha/api/reolink/live/E/0/sub?token=t",
        "ffmpeg:reolink_cam_live#audio=opus#query=log_level=debug",
        TALK_URL,
    ]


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
