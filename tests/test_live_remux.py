"""Remux of the live mp4 to MPEG-TS, with a real ffmpeg when one is installed."""

from __future__ import annotations

import asyncio
import io
import subprocess
import time

import pytest

from custom_components.reolink import live

imageio_ffmpeg = pytest.importorskip("imageio_ffmpeg")
FFMPEG = imageio_ffmpeg.get_ffmpeg_exe()


@pytest.fixture(scope="module")
def fmp4() -> bytes:
    """Six seconds of fragmented mp4 like the camera sends: H.264 720x720 + AAC."""
    return subprocess.run(
        [
            FFMPEG, "-hide_banner", "-loglevel", "error",
            "-f", "lavfi", "-i", "testsrc=size=720x720:rate=15",
            "-f", "lavfi", "-i", "sine=frequency=440:sample_rate=16000",
            "-t", "6", "-c:v", "libx264", "-g", "15", "-pix_fmt", "yuv420p",
            "-c:a", "aac", "-f", "mp4",
            "-movflags", "frag_keyframe+empty_moov+default_base_moof",
            "pipe:1",
        ],
        check=True,
        capture_output=True,
    ).stdout


class Source:
    """The camera side: yields the mp4 in pieces and records closing."""

    def __init__(self, data: bytes, delay: float = 0.0) -> None:
        self.data = data
        self.delay = delay
        self.closed = False

    async def gen(self):
        try:
            for i in range(0, len(self.data), 4096):
                yield self.data[i : i + 4096]
                if self.delay:
                    await asyncio.sleep(self.delay)
        finally:
            self.closed = True


def test_remux_gives_whole_ts_packets_with_video_and_audio(fmp4: bytes) -> None:
    import av

    source = Source(fmp4)

    async def run() -> list[bytes]:
        gen = source.gen()
        return [chunk async for chunk in live.remux_mpegts(gen, FFMPEG)]

    chunks = asyncio.run(run())
    assert chunks
    assert all(len(c) % live.TS_PACKET_SIZE == 0 for c in chunks)
    assert all(c[0] == 0x47 for c in chunks)  # every chunk starts on a packet
    assert source.closed
    container = av.open(io.BytesIO(b"".join(chunks)), format="mpegts")
    kinds = sorted(s.type for s in container.streams)
    assert kinds == ["audio", "video"]
    video = container.streams.video[0]
    assert (video.codec_context.width, video.codec_context.height) == (720, 720)


def test_remux_starts_output_quickly(fmp4: bytes) -> None:
    # Fed at about real time, the first TS data must not wait for ffmpeg probing.
    source = Source(fmp4, delay=0.05)

    async def run() -> float:
        start = time.monotonic()
        gen = live.remux_mpegts(source.gen(), FFMPEG)
        try:
            await anext(gen)
            return time.monotonic() - start
        finally:
            await gen.aclose()

    first = asyncio.run(run())
    assert first < 1.5
    assert source.closed


def test_stopping_the_viewer_closes_the_camera_side(fmp4: bytes) -> None:
    source = Source(fmp4, delay=0.05)

    async def run() -> None:
        gen = live.remux_mpegts(source.gen(), FFMPEG)
        await anext(gen)
        await gen.aclose()

    asyncio.run(run())
    assert source.closed
