"""Live video of battery Reolink cameras, streamed over Baichuan on demand."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import aclosing
from http import HTTPStatus
import logging
import secrets
from typing import TYPE_CHECKING, Any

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


# Two-way audio. The browser sends microphone audio over WebRTC to go2rtc, a
# go2rtc exec backchannel runs ffmpeg to convert it, and ffmpeg posts the PCM to
# the talk view, which plays it on the camera speaker.

# Codec the backchannel asks the browser for. Every browser can send it, and
# go2rtc writes it to the exec backchannel unchanged.
TALK_BACKCHANNEL_AUDIO = "alaw/8000"
# Seconds without microphone audio that end the talk session on the camera, so
# the speaker is free for other audio between pushes of the talk button.
TALK_IDLE_TIMEOUT = 1.5
# Marks the backchannel among the go2rtc producers of a stream.
TALK_PATH_MARKER = "/api/reolink/talk/"


def talk_backchannel_source(ffmpeg: str, url: str, sample_rate: int) -> str:
    """Return the go2rtc exec backchannel source that posts PCM to the talk view."""
    command = (
        f"{ffmpeg} -hide_banner -loglevel error -fflags nobuffer"
        " -probesize 32 -analyzeduration 0"
        " -f alaw -ar 8000 -ac 1 -i pipe:0"
        f" -ac 1 -ar {sample_rate} -f s16le -flush_packets 1"
        f" -method POST {url}"
    )
    return f"exec:{command}#backchannel=1#format=pcm#audio={TALK_BACKCHANNEL_AUDIO}"


class TalkRelay:
    """Play a stream of PCM audio on the camera speaker.

    A talk session is started when audio arrives and stopped after a pause, so
    the backchannel may stay connected while nobody talks.
    """

    def __init__(self, api: Any, channel: int) -> None:
        """Initialize the relay for a Baichuan api and channel."""
        self._api = api
        self._channel = channel
        self.talking = False
        self._busy_logged = False

    async def feed(self, pcm: bytes) -> None:
        """Send PCM to the speaker, starting a talk session if needed."""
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


class LiveTalkView(HomeAssistantView):
    """Receive microphone audio for the camera speaker.

    go2rtc posts 16 bit mono PCM at the talk sample rate as a chunked request
    body for as long as the WebRTC viewer is connected. Like the live stream,
    the view is authenticated by the stream secret of the live camera.
    """

    requires_auth = False
    url = "/api/reolink/talk/{config_entry_id}/{channel}"
    name = "api:reolink_talk"

    def __init__(self, hass: HomeAssistant) -> None:
        """Initialize the talk view."""
        self.hass = hass

    async def post(
        self, request: web.Request, config_entry_id: str, channel: str
    ) -> web.Response:
        """Play the posted audio on the camera speaker."""
        try:
            ch = int(channel)
        except ValueError as err:
            raise web.HTTPBadRequest(text=f"invalid channel {channel}") from err
        if not valid_stream_token(
            self.hass, config_entry_id, ch, request.query.get("token", "")
        ):
            raise web.HTTPUnauthorized
        try:
            host = get_host(self.hass, config_entry_id)
        except Unresolvable as err:
            raise web.HTTPNotFound from err

        relay = TalkRelay(host.api.baichuan, ch)
        _LOGGER.debug("Talk backchannel of channel %s connected", ch)
        try:
            while True:
                try:
                    async with asyncio.timeout(TALK_IDLE_TIMEOUT):
                        pcm = await request.content.readany()
                except TimeoutError:
                    await relay.stop()
                    continue
                if not pcm:
                    break
                await relay.feed(pcm)
        finally:
            # The viewer left or ended the talk: play out what was said.
            await relay.stop()
            _LOGGER.debug("Talk backchannel of channel %s closed", ch)
        return web.Response(status=HTTPStatus.NO_CONTENT)
