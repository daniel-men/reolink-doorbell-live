"""Component providing support for Reolink IP cameras."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
import logging
import secrets
from typing import override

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
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback
from homeassistant.helpers.network import NoURLAvailableError, get_url
from homeassistant.util import dt as dt_util

from .entity import ReolinkChannelCoordinatorEntity, ReolinkChannelEntityDescription
from .live import (
    TALK_PATH_MARKER,
    LiveStreamView,
    LiveTalkView,
    get_live_broadcasts,
    get_live_cameras,
    talk_backchannel_source,
)
from .util import ReolinkConfigEntry, ReolinkData, raise_translated_error

# Default stream of the live camera. The sub stream keeps the battery use low.
LIVE_STREAM = "sub"
LIVE_ENTITY_DESCRIPTION = ReolinkChannelEntityDescription(key="live")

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
        # Talk from the frontend goes through a go2rtc exec backchannel that
        # this entity adds to its go2rtc stream, see _async_add_talk_backchannel.
        self._attr_camera_entity_capabilities = CameraEntityCapabilities(
            two_way_audio=self._host.api.supported(channel, "talk")
        )
        # Camera takes an overridden async_handle_async_webrtc_offer for native
        # WebRTC and then skips the go2rtc provider. The override below only
        # prepares the go2rtc stream and hands the offer to the provider.
        self._supports_native_async_webrtc = False

    async def async_added_to_hass(self) -> None:
        """Register the camera so the stream view can check its access token."""
        await super().async_added_to_hass()
        get_live_cameras(self.hass)[(self.coordinator.config_entry.entry_id, self._channel)] = self

    async def async_will_remove_from_hass(self) -> None:
        """Unregister the camera."""
        get_live_cameras(self.hass).pop((self.coordinator.config_entry.entry_id, self._channel), None)
        await super().async_will_remove_from_hass()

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

    def talk_source(self) -> str | None:
        """Return the go2rtc backchannel source that plays talk on the speaker."""
        url = self._local_url(
            LiveTalkView.url.format(
                config_entry_id=self.coordinator.config_entry.entry_id,
                channel=self._channel,
            )
        )
        if url is None:
            return None
        sample_rate = self._host.api.baichuan.talk_sample_rate(self._channel) or 16000
        return talk_backchannel_source(
            get_ffmpeg_manager(self.hass).binary, url, sample_rate
        )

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
        if (talk_source := self.talk_source()) is None:
            return

        identifier = get_camera_identifier(self)
        streams = await rest_client.streams.list()
        if (stream := streams.get(identifier)) is not None:
            urls = [producer.url for producer in stream.producers]
            if stream_source in urls and any(
                TALK_PATH_MARKER in url for url in urls if url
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
