"""Component providing support for Reolink IP cameras."""

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
import logging
import secrets
from typing import Any, override

from reolink_aio.api import Host

from homeassistant.components.camera import (
    Camera,
    CameraEntityCapabilities,
    CameraEntityDescription,
    CameraEntityFeature,
)
from homeassistant.components.camera.webrtc import WebRTCSendMessage
from homeassistant.components.ffmpeg import get_ffmpeg_manager
from homeassistant.core import HomeAssistant
from homeassistant.helpers.dispatcher import async_dispatcher_connect
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback
from homeassistant.helpers.network import NoURLAvailableError, get_url
from homeassistant.util import dt as dt_util

from .entity import ReolinkChannelCoordinatorEntity, ReolinkChannelEntityDescription
from .live import (
    TALK_SOURCE_MARKER,
    LiveStreamView,
    TalkRelay,
    TalkRtspServer,
    get_live_broadcasts,
    get_live_cameras,
)
from .util import ReolinkConfigEntry, ReolinkData, raise_translated_error

# Default stream of the live camera. The sub stream keeps the battery use low.
LIVE_STREAM = "sub"
LIVE_ENTITY_DESCRIPTION = ReolinkChannelEntityDescription(key="live")
# Seconds the go2rtc stream is kept running after a ring. A viewer that opens
# the stream because of the ring, such as the Alexa camera view on a Fire TV,
# then finds the doorbell already streaming: Alexa gives a camera only 5 s to
# answer, and waking the doorbell alone can take that long.
PREWARM_SECONDS = 30
# Baichuan push command of motion, AI and visitor (doorbell press) events
VISITOR_CMD_ID = 33

_LOGGER = logging.getLogger(__name__)
PARALLEL_UPDATES = 0


@dataclass(frozen=True, kw_only=True)
class ReolinkCameraEntityDescription(
    CameraEntityDescription,
    ReolinkChannelEntityDescription,
):
    """A class that describes camera entities for a camera channel."""

    stream: str
    enabled_default: Callable[[Host, int], bool] | None = None
    # a camera stream always comes from a single lens
    lens_entity: bool = True


CAMERA_ENTITIES = (
    ReolinkCameraEntityDescription(
        key="sub",
        stream="sub",
        translation_key="sub",
        supported=lambda api, ch: (
            api.supported(ch, "stream") and api.supported(ch, "sub")
        ),
    ),
    ReolinkCameraEntityDescription(
        key="main",
        stream="main",
        translation_key="main",
        enabled_default=lambda api, ch: not api.supported(ch, "sub"),
        supported=lambda api, ch: (
            api.supported(ch, "stream") and api.supported(ch, "main")
        ),
    ),
    ReolinkCameraEntityDescription(
        key="snapshots_sub",
        stream="snapshots_sub",
        translation_key="snapshots_sub",
        enabled_default=lambda api, ch: not api.supported(ch, "stream"),
        supported=lambda api, ch: (
            api.supported(ch, "snapshot") and api.supported(ch, "sub")
        ),
    ),
    ReolinkCameraEntityDescription(
        key="snapshots",
        stream="snapshots_main",
        translation_key="snapshots_main",
        enabled_default=lambda api, ch: (
            not api.supported(ch, "stream") and not api.supported(ch, "sub")
        ),
        supported=lambda api, ch: (
            api.supported(ch, "snapshot") and api.supported(ch, "main")
        ),
    ),
    ReolinkCameraEntityDescription(
        key="ext",
        stream="ext",
        translation_key="ext",
        supported=lambda api, ch: api.supported(ch, "ext_stream"),
        entity_registry_enabled_default=False,
    ),
    ReolinkCameraEntityDescription(
        key="autotrack_sub",
        stream="telephoto_sub",
        translation_key="telephoto_sub",
        supported=lambda api, ch: (
            api.supported(ch, "autotrack_stream") and api.supported(ch, "sub")
        ),
    ),
    ReolinkCameraEntityDescription(
        key="autotrack_main",
        stream="telephoto_main",
        translation_key="telephoto_main",
        enabled_default=lambda api, ch: not api.supported(ch, "sub"),
        supported=lambda api, ch: (
            api.supported(ch, "autotrack_stream") and api.supported(ch, "main")
        ),
    ),
    ReolinkCameraEntityDescription(
        key="autotrack_snapshots_sub",
        stream="autotrack_snapshots_sub",
        translation_key="telephoto_snapshots_sub",
        enabled_default=lambda api, ch: not api.supported(ch, "stream"),
        supported=lambda api, ch: (
            api.supported(ch, "autotrack_snapshot") and api.supported(ch, "sub")
        ),
    ),
    ReolinkCameraEntityDescription(
        key="autotrack_snapshots_main",
        stream="autotrack_snapshots_main",
        translation_key="telephoto_snapshots_main",
        enabled_default=lambda api, ch: (
            not api.supported(ch, "stream") and not api.supported(ch, "sub")
        ),
        supported=lambda api, ch: (
            api.supported(ch, "autotrack_snapshot") and api.supported(ch, "main")
        ),
    ),
)


async def async_setup_entry(
    hass: HomeAssistant,
    config_entry: ReolinkConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up a Reolink IP Camera."""
    reolink_data: ReolinkData = config_entry.runtime_data

    entities: list[ReolinkCamera] = []
    for entity_description in CAMERA_ENTITIES:
        for channel in reolink_data.host.api.stream_channels:
            if not entity_description.supported(reolink_data.host.api, channel):
                continue
            stream_url = await reolink_data.host.api.get_stream_source(
                channel, entity_description.stream, False
            )
            if stream_url is None and "snapshots" not in entity_description.stream:
                continue

            entities.append(ReolinkCamera(reolink_data, channel, entity_description))

    api = reolink_data.host.api
    # Battery cameras without RTSP only get live video through Baichuan, and only
    # while someone watches. The library must offer the live stream for it.
    if (
        api.is_battery
        and api.baichuan_only
        and hasattr(api.baichuan, "stream_live_mp4")
    ):
        for channel in api.stream_channels:
            entities.append(ReolinkLiveCamera(reolink_data, channel))

    async_add_entities(entities)


class ReolinkCamera(ReolinkChannelCoordinatorEntity, Camera):
    """An implementation of a Reolink IP camera."""

    entity_description: ReolinkCameraEntityDescription

    def __init__(
        self,
        reolink_data: ReolinkData,
        channel: int,
        entity_description: ReolinkCameraEntityDescription,
    ) -> None:
        """Initialize Reolink camera stream."""
        self.entity_description = entity_description
        ReolinkChannelCoordinatorEntity.__init__(self, reolink_data, channel)
        Camera.__init__(self)

        if "snapshots" not in entity_description.stream:
            self._attr_supported_features = CameraEntityFeature.STREAM
            self._attr_camera_entity_capabilities = CameraEntityCapabilities(
                two_way_audio=(
                    self._host.api.protocol == "rtsp"
                    and self._host.api.supported(self._channel, "two_way_audio")
                )
            )

        if entity_description.enabled_default is not None:
            self._attr_entity_registry_enabled_default = (
                entity_description.enabled_default(self._host.api, self._channel)
            )

        if self._host.api.is_dual_lens:
            self._attr_translation_key = (
                f"{entity_description.translation_key}_lens_{self._channel}"
            )

    @override
    async def stream_source(self) -> str | None:
        """Return the source of the stream."""
        return await self._host.api.get_stream_source(
            self._channel, self.entity_description.stream
        )

    @raise_translated_error
    @override
    async def async_camera_image(
        self, width: int | None = None, height: int | None = None
    ) -> bytes | None:
        """Return a still image response from the camera."""
        return await self._host.api.get_snapshot(
            self._channel, self.entity_description.stream
        )

    @raise_translated_error
    async def async_camera_image_past(self, timestamp: datetime) -> bytes:
        """Return a still image from a past recording."""
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=dt_util.get_default_time_zone())
        if (camera_tz := self._host.api.timezone()) is not None:
            timestamp = timestamp.astimezone(camera_tz)

        return await self._host.api.baichuan.snapshot_past(
            self._channel,
            timestamp,
            self.entity_description.stream,
            get_ffmpeg_manager(self.hass).binary,
        )


class ReolinkLiveCamera(ReolinkChannelCoordinatorEntity, Camera):
    """Live camera of a battery camera, streamed over Baichuan while it is watched.

    The stream is only requested when Home Assistant opens it, so the doorbell
    sleeps between views. Closing the stream stops the Baichuan preview.
    """

    entity_description: ReolinkChannelEntityDescription

    def __init__(self, reolink_data: ReolinkData, channel: int) -> None:
        """Initialize the live camera."""
        self.entity_description = LIVE_ENTITY_DESCRIPTION
        ReolinkChannelCoordinatorEntity.__init__(self, reolink_data, channel)
        Camera.__init__(self)
        self._attr_name = "Live"
        self._attr_supported_features = CameraEntityFeature.STREAM
        # Authenticates the stream URL. Unlike the access token it does not
        # rotate, so the stream component and go2rtc keep a working URL. It is
        # new after every restart.
        self.stream_secret = secrets.token_urlsafe(32)
        self._last_image: bytes | None = None
        # Talk from the frontend goes through an RTSP backchannel that this
        # entity serves and adds to its go2rtc stream, see
        # _async_add_talk_backchannel.
        self._talk_server = TalkRtspServer(
            TalkRelay(self._host.api.baichuan, channel),
            lambda path: path.rstrip("/") == f"{TALK_SOURCE_MARKER}{self.stream_secret}",
            lambda: self._host.api.baichuan.talk_sample_rate(channel) or 16000,
        )
        self._attr_camera_entity_capabilities = CameraEntityCapabilities(
            two_way_audio=self._host.api.supported(channel, "talk")
        )
        # Camera takes an overridden async_handle_async_webrtc_offer for native
        # WebRTC and then skips the go2rtc provider. The override below only
        # prepares the go2rtc stream and hands the offer to the provider.
        self._supports_native_async_webrtc = False
        # Stream pre-start on a ring, see _async_prewarm
        self._visitor = False
        self._prewarm_identifier: str | None = None
        self._prewarm_end: asyncio.TimerHandle | None = None
        self._prewarm_task: asyncio.Task[None] | None = None

    async def async_added_to_hass(self) -> None:
        """Register the camera so the stream view can check its access token."""
        await super().async_added_to_hass()
        get_live_cameras(self.hass)[(self.coordinator.config_entry.entry_id, self._channel)] = self
        for signal in (
            f"{self._host.unique_id}_{self._channel}",
            f"{self._host.unique_id}_all",
        ):
            self.async_on_remove(
                async_dispatcher_connect(self.hass, signal, self._async_handle_event)
            )
        # A battery doorbell reports the press over Baichuan push (cmd 33),
        # not over the dispatcher signals of ONVIF and webhooks.
        self._host.api.baichuan.register_callback(
            self._visitor_callback_id, self._visitor_push_callback, VISITOR_CMD_ID
        )

    async def async_will_remove_from_hass(self) -> None:
        """Unregister the camera."""
        get_live_cameras(self.hass).pop((self.coordinator.config_entry.entry_id, self._channel), None)
        self._host.api.baichuan.unregister_callback(self._visitor_callback_id)
        if self._prewarm_end is not None:
            self._prewarm_end.cancel()
            self._prewarm_end = None
        await self._async_end_prewarm()
        await self._talk_server.stop()
        await super().async_will_remove_from_hass()

    @property
    def _visitor_callback_id(self) -> str:
        """Return the Baichuan callback id of the visitor push."""
        return f"camera_{self._attr_unique_id}_visitor"

    def _visitor_push_callback(self) -> None:
        """Handle a Baichuan visitor push on the event loop."""
        self.hass.async_create_task(self._async_handle_event("visitor"))

    async def _async_handle_event(self, event: str) -> None:
        """Start the stream when the doorbell rings."""
        visitor = bool(self._host.api.visitor_detected(self._channel))
        if visitor and not self._visitor:
            if self._prewarm_task is None or self._prewarm_task.done():
                self._prewarm_task = asyncio.get_running_loop().create_task(
                    self._async_prewarm()
                )
        self._visitor = visitor

    def _go2rtc_rest_client(self) -> Any:
        """Return the REST client of the go2rtc provider, None without go2rtc."""
        return getattr(self._webrtc_provider, "_rest_client", None)

    async def _async_prewarm(self) -> None:
        """Keep the go2rtc stream running for PREWARM_SECONDS after a ring.

        go2rtc preload keeps a stream connected without a viewer. A stream the
        user preloads in the camera settings is left alone.
        """
        try:
            rest_client = self._go2rtc_rest_client()
            if rest_client is None:
                return
            # Imported here: the go2rtc integration is only needed for this.
            from homeassistant.components.go2rtc.util import (  # noqa: PLC0415
                get_camera_identifier,
            )

            identifier = get_camera_identifier(self)
            if self._prewarm_identifier is None:
                if identifier in await rest_client.preload.list():
                    return
                # Preload needs the stream to exist in go2rtc.
                await self._async_add_talk_backchannel()
                await rest_client.preload.enable(identifier)
                self._prewarm_identifier = identifier
                _LOGGER.info("Doorbell rang: started the live stream of channel %s", self._channel)
            if self._prewarm_end is not None:
                self._prewarm_end.cancel()
            self._prewarm_end = asyncio.get_running_loop().call_later(
                PREWARM_SECONDS,
                lambda: self.hass.async_create_task(self._async_end_prewarm()),
            )
        except Exception:
            # Viewers still start the stream themselves, only slower.
            _LOGGER.exception("Could not start the live stream of channel %s", self._channel)

    async def _async_end_prewarm(self) -> None:
        """Stop keeping the stream running; viewers that watch keep it going."""
        self._prewarm_end = None
        if (identifier := self._prewarm_identifier) is None:
            return
        self._prewarm_identifier = None
        try:
            if (rest_client := self._go2rtc_rest_client()) is not None:
                await rest_client.preload.disable(identifier)
        except Exception:
            _LOGGER.exception("Could not end the pre-started stream of channel %s", self._channel)

    def _local_url(self, path: str) -> str | None:
        """Return a local URL of a view, authenticated by the stream secret."""
        try:
            base_url = get_url(self.hass, allow_external=False, allow_cloud=False)
        except NoURLAvailableError:
            _LOGGER.debug("No local URL for the live camera of channel %s", self._channel)
            return None
        return f"{base_url}{path}?token={self.stream_secret}"

    @override
    async def stream_source(self) -> str | None:
        """Return the local URL of the live stream, authenticated by the stream secret."""
        return self._local_url(
            LiveStreamView.url.format(
                config_entry_id=self.coordinator.config_entry.entry_id,
                channel=self._channel,
                stream=LIVE_STREAM,
            )
        )

    async def talk_source(self) -> str | None:
        """Return the go2rtc RTSP backchannel source that plays talk on the speaker."""
        await self._talk_server.start()
        return self._talk_server.url(self.stream_secret)

    @override
    async def async_handle_async_webrtc_offer(
        self, offer_sdp: str, session_id: str, send_message: WebRTCSendMessage
    ) -> None:
        """Add the talk backchannel to the go2rtc stream before the offer is handled."""
        if self.camera_entity_capabilities.two_way_audio:
            try:
                await self._async_add_talk_backchannel()
            except Exception:
                # Video must keep working when talk cannot be set up.
                _LOGGER.exception("Could not set up talk for channel %s", self._channel)
        await super().async_handle_async_webrtc_offer(offer_sdp, session_id, send_message)

    async def _async_add_talk_backchannel(self) -> None:
        """Make sure the go2rtc stream of this camera has the talk backchannel.

        The go2rtc provider of Home Assistant only knows a single stream source
        per camera. It keeps a stream that already holds that source, so the
        stream is set up here with the talk backchannel as an extra producer,
        and the provider leaves it alone afterwards.
        """
        provider = self._webrtc_provider
        rest_client = getattr(provider, "_rest_client", None)
        if rest_client is None:
            return
        # Imported here: the go2rtc integration is only needed for talk.
        from homeassistant.components.go2rtc.util import (  # noqa: PLC0415
            get_camera_identifier,
        )

        if (stream_source := await self.stream_source()) is None:
            return
        if (talk_source := await self.talk_source()) is None:
            return

        identifier = get_camera_identifier(self)
        streams = await rest_client.streams.list()
        if (stream := streams.get(identifier)) is not None:
            urls = [producer.url for producer in stream.producers]
            if stream_source in urls and any(
                url == talk_source for url in urls if url
            ):
                return
        await rest_client.streams.add(
            identifier,
            [
                stream_source,
                # The audio transcoding producer the provider adds as well
                f"ffmpeg:{identifier}#audio=opus#query=log_level=debug",
                talk_source,
            ],
        )
        _LOGGER.debug("Added the talk backchannel for channel %s to go2rtc", self._channel)

    @raise_translated_error
    @override
    async def async_camera_image(
        self, width: int | None = None, height: int | None = None
    ) -> bytes | None:
        """Return a still image of the camera, without waking it for a thumbnail.

        While the live preview runs, a snapshot would mix its data with the
        preview, and a sleeping camera would wake up for every dashboard
        refresh. In both cases the last image is returned instead.
        """
        broadcast = get_live_broadcasts(self.hass).get(
            (self.coordinator.config_entry.entry_id, self._channel, LIVE_STREAM)
        )
        streaming = broadcast is not None and broadcast.active
        if self._last_image is not None and (
            streaming or self._host.api.sleeping(self._channel)
        ):
            return self._last_image
        if streaming:
            return None
        self._last_image = await self._host.api.get_snapshot(self._channel, LIVE_STREAM)
        return self._last_image
