"""Live video of battery Reolink cameras, streamed over Baichuan on demand."""

from __future__ import annotations

from array import array
import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import aclosing
from http import HTTPStatus
import logging
import math
import secrets
import sys
import time
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from aiohttp import web
from reolink_aio.exceptions import ReolinkError

from homeassistant.components.ffmpeg import get_ffmpeg_manager
from homeassistant.components.http import HomeAssistantView
from homeassistant.components.media_source import Unresolvable
from homeassistant.core import HomeAssistant

from .util import get_host

if TYPE_CHECKING:
    from .camera import ReolinkLiveCamera

_LOGGER = logging.getLogger(__name__)

LIVE_STREAMS = {"sub", "main"}
# A battery camera that is asleep needs a while to wake up and send its first frame.
FIRST_FRAME_TIMEOUT = 30
# Keep the preview running this long after the last viewer left. The frontend
# opens HLS and WebRTC at almost the same time, and the stream component probes
# the source before it reads it, so viewers come and go within seconds.
LINGER_SECONDS = 5
# Fragments buffered per viewer. A viewer that falls this far behind is dropped,
# so one stuck reader cannot hold up the others.
VIEWER_QUEUE_SIZE = 100
# MPEG-TS packet size. Chunks are whole packets, so a viewer that joins late
# starts at a packet boundary.
TS_PACKET_SIZE = 188
# Read size of the remuxer output, in packets (about 12 KB).
TS_READ_PACKETS = 64
# hass.data keys: live camera entities by (config entry id, channel), and the
# running broadcasts by (config entry id, channel, stream)
LIVE_CAMERAS_KEY = "reolink_live_cameras"
LIVE_BROADCASTS_KEY = "reolink_live_broadcasts"


def get_live_cameras(hass: HomeAssistant) -> dict[tuple[str, int], Any]:
    """Return the registry of live camera entities."""
    return hass.data.setdefault(LIVE_CAMERAS_KEY, {})


def get_live_broadcasts(hass: HomeAssistant) -> dict[tuple[str, int, str], LiveBroadcast]:
    """Return the live broadcasts, one per camera channel and stream."""
    return hass.data.setdefault(LIVE_BROADCASTS_KEY, {})


def valid_stream_token(
    hass: HomeAssistant, config_entry_id: str, channel: int, token: str
) -> bool:
    """Return True if the token is the stream secret of the live camera."""
    camera: ReolinkLiveCamera | None = get_live_cameras(hass).get(
        (config_entry_id, channel)
    )
    if camera is None or not token.isascii():
        return False
    return secrets.compare_digest(camera.stream_secret, token)


async def remux_mpegts(
    chunks: AsyncGenerator[bytes], ffmpeg: str
) -> AsyncGenerator[bytes]:
    """Remux fragmented mp4 into MPEG-TS, without re-encoding.

    go2rtc (WebRTC) cannot read mp4 over HTTP, and the stream component (HLS)
    reads both, so the live view serves MPEG-TS. Yields whole TS packets.
    """
    process = await asyncio.create_subprocess_exec(
        ffmpeg,
        "-hide_banner",
        "-loglevel", "error",
        "-fflags", "nobuffer",
        # The mp4 header already describes the streams, so start output at once.
        "-probesize", "65536",
        "-analyzeduration", "0",
        "-f", "mp4",
        "-i", "pipe:0",
        "-map", "0",
        "-c", "copy",
        "-f", "mpegts",
        "-muxdelay", "0",
        "-muxpreload", "0",
        "-flush_packets", "1",
        "pipe:1",
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    assert process.stdin is not None and process.stdout is not None
    stdin, stdout = process.stdin, process.stdout

    async def feed() -> None:
        try:
            async for chunk in chunks:
                stdin.write(chunk)
                await stdin.drain()
        except (BrokenPipeError, ConnectionResetError):
            pass
        finally:
            if not stdin.is_closing():
                stdin.close()

    feeder = asyncio.get_running_loop().create_task(feed())
    rest = b""
    try:
        while data := await stdout.read(TS_PACKET_SIZE * TS_READ_PACKETS):
            data = rest + data
            whole = len(data) - len(data) % TS_PACKET_SIZE
            rest = data[whole:]
            if whole:
                yield data[:whole]
        # The camera side ended or failed, report its error.
        await feeder
    finally:
        feeder.cancel()
        try:
            await feeder
        except asyncio.CancelledError:
            pass
        # aclose of the source stops the Baichuan preview, even when the
        # feeder was cancelled before it started iterating.
        await chunks.aclose()
        if process.returncode is None:
            process.kill()
            await process.wait()


async def async_stop_live_broadcasts(hass: HomeAssistant, config_entry_id: str) -> None:
    """Stop the live previews of a config entry, when it unloads."""
    broadcasts = get_live_broadcasts(hass)
    for key in [key for key in broadcasts if key[0] == config_entry_id]:
        await broadcasts.pop(key).stop()


class LiveBroadcast:
    """One Baichuan live preview shared by all viewers of a channel and stream.

    A battery camera allows one preview at a time, so the stream component
    (HLS), go2rtc (WebRTC) and other viewers all read from this broadcast.
    The preview starts with the first viewer and stops shortly after the last
    one left, so the camera can sleep again.
    """

    def __init__(
        self, source: Callable[[], AsyncGenerator[bytes]], has_header: bool = True
    ) -> None:
        """Initialize the broadcast, source starts a new preview.

        has_header: the first chunk is a header (mp4) that a late viewer needs
        first. MPEG-TS repeats its tables, so it needs none.
        """
        self._source = source
        self._has_header = has_header
        self._viewers: set[asyncio.Queue[bytes | None]] = set()
        self._header: bytes | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop_handle: asyncio.TimerHandle | None = None
        self.error: Exception | None = None

    @property
    def active(self) -> bool:
        """Return True while the preview is running."""
        return self._task is not None and not self._task.done()

    @property
    def viewers(self) -> int:
        """Return the number of viewers."""
        return len(self._viewers)

    def add_viewer(self) -> asyncio.Queue[bytes | None]:
        """Add a viewer and return its queue, None in the queue ends the stream."""
        if self._stop_handle is not None:
            self._stop_handle.cancel()
            self._stop_handle = None
        queue: asyncio.Queue[bytes | None] = asyncio.Queue(VIEWER_QUEUE_SIZE)
        if self.active and self._header is not None:
            # A late viewer needs the mp4 header before the next fragment.
            queue.put_nowait(self._header)
        self._viewers.add(queue)
        if not self.active:
            self.error = None
            self._header = None
            self._task = asyncio.get_running_loop().create_task(self._run())
        return queue

    def remove_viewer(self, queue: asyncio.Queue[bytes | None]) -> None:
        """Remove a viewer, the preview stops when nobody watches for a while."""
        self._viewers.discard(queue)
        if self._viewers or not self.active or self._stop_handle is not None:
            return
        self._stop_handle = asyncio.get_running_loop().call_later(
            LINGER_SECONDS, self._stop_if_idle
        )

    def _stop_if_idle(self) -> None:
        self._stop_handle = None
        if not self._viewers and self._task is not None:
            self._task.cancel()

    async def stop(self) -> None:
        """Stop the preview now, for unloading."""
        if self._stop_handle is not None:
            self._stop_handle.cancel()
            self._stop_handle = None
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def _run(self) -> None:
        try:
            # aclosing stops the Baichuan preview however the loop ends.
            async with aclosing(self._source()) as chunks:
                async for chunk in chunks:
                    if self._has_header and self._header is None:
                        self._header = chunk
                    for queue in list(self._viewers):
                        try:
                            queue.put_nowait(chunk)
                        except asyncio.QueueFull:
                            _LOGGER.debug("Dropping a live viewer that fell behind")
                            self._end_viewer(queue, drop=True)
        except ReolinkError as err:
            _LOGGER.debug("Live preview failed: %s", err)
            self.error = err
        except Exception as err:
            _LOGGER.exception("Live preview failed")
            self.error = err
        finally:
            self._header = None
            for queue in list(self._viewers):
                self._end_viewer(queue)

    def _end_viewer(self, queue: asyncio.Queue[bytes | None], drop: bool = False) -> None:
        """End a viewer after the data it has queued, or at once when dropped."""
        self._viewers.discard(queue)
        if drop or queue.full():
            while not queue.empty():
                queue.get_nowait()
        queue.put_nowait(None)


class LiveStreamView(HomeAssistantView):
    """Stream the live video of a battery camera as MPEG-TS.

    The view is not behind the Home Assistant login, because the stream is
    read by the stream component and by go2rtc. Requests must carry the stream
    secret of the live camera entity instead. The secret does not rotate like
    the access token, so a stream that was set up keeps working.
    """

    requires_auth = False
    url = "/api/reolink/live/{config_entry_id}/{channel}/{stream}"
    name = "api:reolink_live"

    def __init__(self, hass: HomeAssistant) -> None:
        """Initialize the live stream view."""
        self.hass = hass

    def _broadcast(self, config_entry_id: str, channel: int, stream: str) -> LiveBroadcast:
        broadcasts = get_live_broadcasts(self.hass)
        key = (config_entry_id, channel, stream)
        if (broadcast := broadcasts.get(key)) is None:
            host = get_host(self.hass, config_entry_id)
            ffmpeg = get_ffmpeg_manager(self.hass).binary
            broadcast = LiveBroadcast(
                lambda: remux_mpegts(
                    host.api.baichuan.stream_live_mp4(channel, stream, ffmpeg), ffmpeg
                ),
                has_header=False,
            )
            broadcasts[key] = broadcast
        return broadcast

    async def get(
        self,
        request: web.Request,
        config_entry_id: str,
        channel: str,
        stream: str,
    ) -> web.StreamResponse:
        """Stream the live preview of the channel."""
        try:
            ch = int(channel)
        except ValueError as err:
            raise web.HTTPBadRequest(text=f"invalid channel {channel}") from err
        if stream not in LIVE_STREAMS:
            raise web.HTTPBadRequest(text=f"invalid stream {stream}")
        if not valid_stream_token(
            self.hass, config_entry_id, ch, request.query.get("token", "")
        ):
            raise web.HTTPUnauthorized

        try:
            broadcast = self._broadcast(config_entry_id, ch, stream)
        except Unresolvable as err:
            raise web.HTTPNotFound from err

        queue = broadcast.add_viewer()
        # Every way out of this view must remove the viewer, including a viewer
        # that gives up while we wait for the first frame, or the preview keeps
        # running and the camera stays awake.
        try:
            # Wait for the first data before the response, so a camera that does
            # not answer gives a proper error instead of an empty response.
            try:
                async with asyncio.timeout(FIRST_FRAME_TIMEOUT):
                    first = await queue.get()
            except TimeoutError:
                _LOGGER.debug("Live stream of channel %s sent no video in time", ch)
                return web.Response(
                    text="camera did not send live video in time",
                    status=HTTPStatus.SERVICE_UNAVAILABLE,
                )
            if first is None:
                text = str(broadcast.error or "live stream ended")
                return web.Response(text=text, status=HTTPStatus.SERVICE_UNAVAILABLE)

            response = web.StreamResponse(
                headers={"Content-Type": "video/mp2t", "Cache-Control": "no-cache"}
            )
            await response.prepare(request)
            try:
                chunk: bytes | None = first
                while chunk is not None:
                    await response.write(chunk)
                    chunk = await queue.get()
            except ConnectionResetError:
                # The viewer closed the stream.
                _LOGGER.debug("Live viewer of channel %s left", ch)
            return response
        finally:
            broadcast.remove_viewer(queue)


# Two-way audio. The browser sends microphone audio over WebRTC to go2rtc. go2rtc
# passes it on to an RTSP backchannel, the way it talks to ONVIF doorbells. The
# backchannel is a small RTSP server of this integration that listens on the
# loopback interface only, decodes the G.711 audio and plays it on the camera
# speaker. go2rtc refuses exec sources added at runtime and the go2rtc of Home
# Assistant has no ISAPI module, so RTSP is the backchannel it accepts.

# Seconds without microphone audio that end the talk session on the camera, so
# the speaker is free for other audio between pushes of the talk button.
TALK_IDLE_TIMEOUT = 1.0
# RMS level of 16 bit PCM below which incoming audio counts as silence. Some
# viewers, such as the Alexa camera view on a Fire TV, keep sending background
# noise for as long as they watch; played on the speaker, it is heard as static.
# Speech into the Fire TV remote arrives quiet, so the level sits low: about
# -50 dBFS. Each closed backchannel logs the levels it saw (INFO) to tune it.
TALK_SILENCE_LEVEL = 100
# Levels kept per backchannel connection for that log line (50 per second).
TALK_LEVELS_KEPT = 30000
# Marks the backchannel among the go2rtc producers of a stream.
TALK_SOURCE_MARKER = "/reolink-talk/"
# Sample rate of G.711 audio.
G711_RATE = 8000
# RTP payload types of G.711.
RTP_PCMU = 0
RTP_PCMA = 8


def _alaw_to_linear(value: int) -> int:
    """Decode one A-law byte to a 16 bit sample (ITU-T G.711)."""
    value ^= 0x55
    segment = (value & 0x70) >> 4
    sample = (value & 0x0F) << 4
    if segment == 0:
        sample += 8
    else:
        sample = (sample + 0x108) << (segment - 1)
    return sample if value & 0x80 else -sample


def _ulaw_to_linear(value: int) -> int:
    """Decode one mu-law byte to a 16 bit sample (ITU-T G.711)."""
    value = ~value & 0xFF
    sample = (((value & 0x0F) << 3) + 0x84) << ((value & 0x70) >> 4)
    return 0x84 - sample if value & 0x80 else sample - 0x84


_G711_TABLES = {
    RTP_PCMA: [_alaw_to_linear(i) for i in range(256)],
    RTP_PCMU: [_ulaw_to_linear(i) for i in range(256)],
}


def g711_to_pcm(payload: bytes, payload_type: int, rate: int) -> bytes:
    """Decode G.711 to 16 bit little endian mono PCM at the given rate."""
    table = _G711_TABLES[payload_type]
    samples = [table[b] for b in payload]
    if rate != G711_RATE and samples:
        # Linear interpolation is plenty for speech.
        count = len(samples) * rate // G711_RATE
        last = len(samples) - 1
        resampled = []
        for n in range(count):
            pos = n * G711_RATE / rate
            i = int(pos)
            frac = pos - i
            nxt = samples[i + 1] if i < last else samples[i]
            resampled.append(int(samples[i] + (nxt - samples[i]) * frac))
        samples = resampled
    return array("h", samples).tobytes() if sys.byteorder == "little" else _swap(samples)


def _swap(samples: list[int]) -> bytes:
    """Return samples as little endian on a big endian machine."""
    pcm = array("h", samples)
    pcm.byteswap()
    return pcm.tobytes()


def pcm_level(pcm: bytes) -> float:
    """Return the RMS level of 16 bit little endian mono PCM."""
    samples = array("h")
    samples.frombytes(pcm[: len(pcm) - len(pcm) % 2])
    if sys.byteorder != "little":
        samples.byteswap()
    if not samples:
        return 0.0
    return math.sqrt(sum(s * s for s in samples) / len(samples))


def rtp_payload(packet: bytes) -> tuple[int, bytes] | None:
    """Return the payload type and payload of an RTP packet."""
    if len(packet) < 12 or packet[0] >> 6 != 2:
        return None
    offset = 12 + 4 * (packet[0] & 0x0F)
    if packet[0] & 0x10:  # header extension
        if len(packet) < offset + 4:
            return None
        offset += 4 + 4 * int.from_bytes(packet[offset + 2 : offset + 4])
    end = len(packet)
    if packet[0] & 0x20 and end > offset:  # padding
        end -= packet[-1]
    if end < offset:
        return None
    return packet[1] & 0x7F, packet[offset:end]


class TalkLevels:
    """Levels of the audio one backchannel connection received, to tune the gate."""

    def __init__(self) -> None:
        """Start empty."""
        self.quiet: list[float] = []
        self.loud: list[float] = []
        self.starts: list[float] = []

    def add(self, level: float, starts: bool) -> None:
        """Count one packet; starts tells whether it would start a session."""
        if level < TALK_SILENCE_LEVEL:
            if len(self.quiet) < TALK_LEVELS_KEPT:
                self.quiet.append(level)
            return
        if len(self.loud) < TALK_LEVELS_KEPT:
            self.loud.append(level)
        if starts and len(self.starts) < 100:
            self.starts.append(level)

    def summary(self) -> str:
        """Describe the levels in one line, as RMS of 16 bit PCM."""

        def spread(levels: list[float]) -> str:
            if not levels:
                return "none"
            ordered = sorted(levels)

            def pick(share: float) -> float:
                return ordered[min(len(ordered) - 1, int(share * len(ordered)))]

            return (
                f"{len(ordered)} packets, median {pick(0.5):.0f},"
                f" 95% {pick(0.95):.0f}, max {ordered[-1]:.0f}"
            )

        starts = ", ".join(f"{level:.0f}" for level in self.starts[:20]) or "none"
        return (
            f"threshold {TALK_SILENCE_LEVEL}; below it (ignored): {spread(self.quiet)};"
            f" above it: {spread(self.loud)}; sessions started at: {starts}"
        )


class TalkRelay:
    """Play a stream of PCM audio on the camera speaker.

    A talk session is started when audible audio arrives and stopped after a
    pause, so the backchannel may stay connected while nobody talks. A pause is
    TALK_IDLE_TIMEOUT seconds without audio above TALK_SILENCE_LEVEL, whether
    packets keep arriving or not: some viewers send near-silence all the time.
    """

    def __init__(
        self, api: Any, channel: int, clock: Callable[[], float] = time.monotonic
    ) -> None:
        """Initialize the relay for a Baichuan api and channel."""
        self._api = api
        self._channel = channel
        self._clock = clock
        self.talking = False
        self._busy_logged = False
        self._last_voice = 0.0
        self.levels = TalkLevels()

    async def feed(self, pcm: bytes) -> None:
        """Send PCM to the speaker, starting a talk session if needed."""
        now = self._clock()
        level = pcm_level(pcm)
        self.levels.add(level, starts=not self.talking)
        if level >= TALK_SILENCE_LEVEL:
            self._last_voice = now
        elif not self.talking:
            # Silence while nobody talks: keep the speaker off.
            return
        elif now - self._last_voice >= TALK_IDLE_TIMEOUT:
            # Only silence for a while: free the speaker.
            await self.stop()
            return
        if not self.talking:
            try:
                await self._api.start_talk(self._channel)
            except ReolinkError as err:
                # The speaker is in use, e.g. by the door speaker entity.
                # Drop the audio until it is free again.
                if not self._busy_logged:
                    _LOGGER.debug("Cannot talk on channel %s: %s", self._channel, err)
                    self._busy_logged = True
                return
            self.talking = True
            self._busy_logged = False
        try:
            await self._api.send_talk_audio(self._channel, pcm)
        except ReolinkError as err:
            _LOGGER.debug("Talk audio to channel %s failed: %s", self._channel, err)
            await self.stop(wait=False)

    async def stop(self, wait: bool = True) -> None:
        """End the talk session, playing out buffered audio first if wait."""
        if not self.talking:
            return
        self.talking = False
        try:
            await self._api.stop_talk(self._channel, wait=wait)
        except ReolinkError as err:
            _LOGGER.debug("Stopping talk on channel %s failed: %s", self._channel, err)


class TalkRtspServer:
    """RTSP backchannel for go2rtc that plays the received audio on the speaker.

    It announces one audio track that go2rtc sends to (a=sendonly), like the
    ONVIF backchannel of a doorbell, takes RTP interleaved in the RTSP
    connection and hands the decoded audio to a TalkRelay. It listens on the
    loopback interface, and the path holds a secret, so only go2rtc of this
    Home Assistant can use it.
    """

    def __init__(
        self,
        relay: TalkRelay,
        valid_path: Callable[[str], bool],
        sample_rate: Callable[[], int],
    ) -> None:
        """Initialize the server."""
        self._relay = relay
        self._valid_path = valid_path
        self._sample_rate = sample_rate
        self._server: asyncio.Server | None = None
        self.port: int | None = None

    async def start(self) -> None:
        """Start listening on a free loopback port."""
        if self._server is not None:
            return
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        """Stop listening and end a running talk session."""
        if self._server is not None:
            self._server.close()
            self._server = None
            self.port = None
        await self._relay.stop(wait=False)

    def url(self, path: str) -> str | None:
        """Return the RTSP URL go2rtc connects to."""
        if self.port is None:
            return None
        return f"rtsp://127.0.0.1:{self.port}{TALK_SOURCE_MARKER}{path}"

    async def _handle(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Serve one go2rtc connection."""
        _LOGGER.debug("Talk backchannel connected")
        self._relay.levels = TalkLevels()
        try:
            while True:
                try:
                    async with asyncio.timeout(TALK_IDLE_TIMEOUT):
                        first = await reader.readexactly(1)
                except TimeoutError:
                    # Nobody talks: free the speaker, keep the backchannel.
                    await self._relay.stop()
                    first = await reader.readexactly(1)
                if first == b"$":
                    header = await reader.readexactly(3)
                    packet = await reader.readexactly(int.from_bytes(header[1:3]))
                    if header[0] == 0:
                        await self._audio(packet)
                    continue
                if not await self._request(first, reader, writer):
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            # go2rtc ends the backchannel when the viewer leaves or stops
            # talking: play out what was said.
            await self._relay.stop()
            writer.close()
            _LOGGER.debug("Talk backchannel closed")
            if self._relay.levels.quiet or self._relay.levels.loud:
                _LOGGER.info("Talk audio levels: %s", self._relay.levels.summary())

    async def _audio(self, packet: bytes) -> None:
        """Play one RTP packet."""
        if (parsed := rtp_payload(packet)) is None:
            return
        payload_type, payload = parsed
        if payload_type not in _G711_TABLES or not payload:
            return
        await self._relay.feed(g711_to_pcm(payload, payload_type, self._sample_rate()))

    async def _request(
        self,
        first: bytes,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> bool:
        """Answer one RTSP request, return False to close the connection."""
        head = first + await reader.readuntil(b"\r\n\r\n")
        lines = head.decode("utf-8", "replace").split("\r\n")
        method, _, rest = lines[0].partition(" ")
        uri = rest.rpartition(" ")[0]
        headers = {}
        for line in lines[1:]:
            key, sep, value = line.partition(":")
            if sep:
                headers[key.strip().lower()] = value.strip()
        if (length := int(headers.get("content-length", "0") or 0)) > 0:
            await reader.readexactly(length)

        status = "200 OK"
        extra: list[str] = []
        body = b""
        # SETUP names the track below the Content-Base of DESCRIBE.
        path = urlsplit(uri).path.removesuffix("/trackID=0")
        if method in ("DESCRIBE", "SETUP", "PLAY") and not self._valid_path(path):
            status = "404 Not Found"
        elif method == "OPTIONS":
            extra.append("Public: OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN, GET_PARAMETER")
        elif method == "DESCRIBE":
            body = (
                "v=0\r\n"
                "o=- 0 0 IN IP4 127.0.0.1\r\n"
                "s=Reolink talk\r\n"
                "c=IN IP4 127.0.0.1\r\n"
                "t=0 0\r\n"
                f"m=audio 0 RTP/AVP {RTP_PCMA} {RTP_PCMU}\r\n"
                f"a=rtpmap:{RTP_PCMA} PCMA/{G711_RATE}\r\n"
                f"a=rtpmap:{RTP_PCMU} PCMU/{G711_RATE}\r\n"
                "a=control:trackID=0\r\n"
                "a=sendonly\r\n"
            ).encode()
            base = uri if uri.endswith("/") else f"{uri}/"
            extra += [f"Content-Base: {base}", "Content-Type: application/sdp"]
        elif method == "SETUP":
            transport = headers.get("transport", "")
            if "interleaved=" not in transport:
                status = "461 Unsupported Transport"
            else:
                extra += [f"Transport: {transport}", "Session: 1;timeout=60"]
        elif method in ("PLAY", "GET_PARAMETER", "SET_PARAMETER"):
            extra.append("Session: 1")
        elif method == "TEARDOWN":
            extra.append("Session: 1")
        else:
            status = "405 Method Not Allowed"

        response = [f"RTSP/1.0 {status}", f"CSeq: {headers.get('cseq', '0')}"]
        response += extra
        response.append(f"Content-Length: {len(body)}")
        writer.write(("\r\n".join(response) + "\r\n\r\n").encode() + body)
        await writer.drain()
        return method != "TEARDOWN"
