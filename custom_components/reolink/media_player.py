"""Door speaker of Reolink cameras with two-way audio over Baichuan."""

from __future__ import annotations

import logging
from typing import Any, override

from reolink_aio.exceptions import ReolinkError

from homeassistant.components import media_source
from homeassistant.components.ffmpeg import get_ffmpeg_manager
from homeassistant.components.media_player import (
    MediaPlayerEntity,
    MediaPlayerEntityFeature,
    MediaPlayerState,
    MediaType,
    async_process_play_media_url,
)
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.entity_platform import AddConfigEntryEntitiesCallback

from .entity import ReolinkChannelCoordinatorEntity, ReolinkChannelEntityDescription
from .util import ReolinkConfigEntry, ReolinkData, raise_translated_error

_LOGGER = logging.getLogger(__name__)
PARALLEL_UPDATES = 0

SPEAKER_ENTITY_DESCRIPTION = ReolinkChannelEntityDescription(
    key="speaker",
    supported=lambda api, ch: api.supported(ch, "talk"),
)


async def async_setup_entry(
    hass: HomeAssistant,
    config_entry: ReolinkConfigEntry,
    async_add_entities: AddConfigEntryEntitiesCallback,
) -> None:
    """Set up the door speaker of the cameras that support talk."""
    reolink_data: ReolinkData = config_entry.runtime_data
    api = reolink_data.host.api

    entities: list[ReolinkSpeaker] = [
        ReolinkSpeaker(reolink_data, channel)
        for channel in api.stream_channels
        if SPEAKER_ENTITY_DESCRIPTION.supported(api, channel)
    ]
    async_add_entities(entities)


class ReolinkSpeaker(ReolinkChannelCoordinatorEntity, MediaPlayerEntity):
    """Speaker of a camera. Plays TTS and audio urls on the camera speaker.

    The audio is decoded by ffmpeg and sent over Baichuan talk. The library keeps
    the battery connection open while it plays.
    """

    entity_description: ReolinkChannelEntityDescription
    _attr_supported_features = MediaPlayerEntityFeature.PLAY_MEDIA

    def __init__(self, reolink_data: ReolinkData, channel: int) -> None:
        """Initialize the speaker."""
        self.entity_description = SPEAKER_ENTITY_DESCRIPTION
        ReolinkChannelCoordinatorEntity.__init__(self, reolink_data, channel)
        self._attr_name = "Lautsprecher"
        self._attr_state = MediaPlayerState.IDLE

    @raise_translated_error
    @override
    async def async_play_media(
        self, media_type: MediaType | str, media_id: str, **kwargs: Any
    ) -> None:
        """Play an audio url, local file or media source (e.g. TTS) on the speaker."""
        if media_source.is_media_source_id(media_id):
            # tts.speak and the media browser pass media-source:// ids, which
            # ffmpeg cannot open. Resolve them to a URL first.
            play_item = await media_source.async_resolve_media(
                self.hass, media_id, self.entity_id
            )
            media_id = play_item.url
        source = async_process_play_media_url(
            self.hass, media_id, allow_relative_url=False
        )
        self._attr_state = MediaPlayerState.PLAYING
        self.async_write_ha_state()
        try:
            await self._host.api.baichuan.play_audio_file(
                self._channel, source, get_ffmpeg_manager(self.hass).binary
            )
        except ReolinkError as err:
            raise HomeAssistantError(f"Could not play audio on the speaker: {err}") from err
        finally:
            self._attr_state = MediaPlayerState.IDLE
            self.async_write_ha_state()
