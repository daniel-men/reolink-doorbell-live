"""Live video of battery Reolink cameras, streamed over Baichuan on demand."""

from __future__ import annotations

import asyncio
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
# hass.data key with the live camera entities, by (config entry id, channel)
LIVE_CAMERAS_KEY = "reolink_live_cameras"


def get_live_cameras(hass: HomeAssistant) -> dict[tuple[str, int], Any]:
    """Return the registry of live camera entities."""
    return hass.data.setdefault(LIVE_CAMERAS_KEY, {})


class LiveStreamView(HomeAssistantView):
    """Stream the live video of a battery camera as fragmented mp4.

    The view is not behind the Home Assistant login, because the stream is
    read by the ffmpeg process of the stream component. Requests must carry
    the current access token of the live camera entity instead.
    The Baichuan live preview runs while the response is open. Closing the
    response stops the preview, so the battery camera can go back to sleep.
    """

    requires_auth = False
    url = "/api/reolink/live/{config_entry_id}/{channel}/{stream}"
    name = "api:reolink_live"

    def __init__(self, hass: HomeAssistant) -> None:
        """Initialize the live stream view."""
        self.hass = hass

    def _valid_token(self, config_entry_id: str, channel: int, token: str) -> bool:
        """Return True if the token belongs to the live camera of this channel."""
        camera: ReolinkLiveCamera | None = get_live_cameras(self.hass).get(
            (config_entry_id, channel)
        )
        if camera is None or not token.isascii():
            return False
        return any(
            secrets.compare_digest(valid, token) for valid in camera.access_tokens
        )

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
        if not self._valid_token(config_entry_id, ch, request.query.get("token", "")):
            raise web.HTTPUnauthorized

        try:
            host = get_host(self.hass, config_entry_id)
        except Unresolvable as err:
            raise web.HTTPNotFound from err

        chunks = host.api.baichuan.stream_live_mp4(
            ch, stream, get_ffmpeg_manager(self.hass).binary
        )
        # The Baichuan preview holds a lock on the camera until it is closed. Any
        # way out of this view, including a viewer that gives up while we wait
        # for the first frame, must close it, or the next viewer is refused.
        try:
            # Start the preview before the response, so a camera that does not
            # answer gives a proper error instead of an empty response.
            try:
                async with asyncio.timeout(FIRST_FRAME_TIMEOUT):
                    first = await anext(chunks, None)
            except ReolinkError as err:
                _LOGGER.debug("Live stream of channel %s failed: %s", ch, err)
                return web.Response(text=str(err), status=HTTPStatus.SERVICE_UNAVAILABLE)
            except TimeoutError:
                _LOGGER.debug("Live stream of channel %s sent no video in time", ch)
                return web.Response(
                    text="camera did not send live video in time",
                    status=HTTPStatus.SERVICE_UNAVAILABLE,
                )

            response = web.StreamResponse(
                headers={"Content-Type": "video/mp4", "Cache-Control": "no-cache"}
            )
            await response.prepare(request)
            try:
                if first is not None:
                    await response.write(first)
                async for chunk in chunks:
                    await response.write(chunk)
            except ConnectionResetError:
                # The viewer closed the stream.
                _LOGGER.debug("Live viewer of channel %s left", ch)
            return response
        finally:
            # Stops the Baichuan preview, so the camera can sleep again.
            await chunks.aclose()
