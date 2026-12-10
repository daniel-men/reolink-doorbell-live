"""Tests for the door speaker: media source ids such as TTS must be resolved."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

import pytest

from custom_components.reolink import media_player
from custom_components.reolink.media_player import ReolinkSpeaker


def _speaker(played: list[str]) -> Any:
    async def play_audio_file(channel: int, source: str, ffmpeg: str) -> None:
        played.append(source)

    speaker = object.__new__(ReolinkSpeaker)
    speaker.hass = SimpleNamespace()
    speaker.entity_id = "media_player.haustuer_lautsprecher"
    speaker._channel = 0
    speaker._host = SimpleNamespace(
        api=SimpleNamespace(baichuan=SimpleNamespace(play_audio_file=play_audio_file))
    )
    speaker.async_write_ha_state = lambda: None
    return speaker


@pytest.fixture(autouse=True)
def patch_ha(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        media_player, "get_ffmpeg_manager", lambda hass: SimpleNamespace(binary="ffmpeg")
    )

    async def resolve(hass: Any, media_id: str, target: str | None) -> Any:
        assert target == "media_player.haustuer_lautsprecher"
        return SimpleNamespace(url="/api/tts_proxy/abc.mp3", mime_type="audio/mpeg")

    monkeypatch.setattr(media_player.media_source, "async_resolve_media", resolve)
    monkeypatch.setattr(
        media_player,
        "async_process_play_media_url",
        lambda hass, url, allow_relative_url: (
            url if url.startswith("http") else f"http://192.168.1.10:8123{url}"
        ),
    )


def test_tts_media_source_is_resolved_to_url() -> None:
    played: list[str] = []
    speaker = _speaker(played)
    tts_id = "media-source://tts/tts.home_assistant_cloud?message=Hallo"
    asyncio.run(speaker.async_play_media("music", tts_id))
    assert played == ["http://192.168.1.10:8123/api/tts_proxy/abc.mp3"]


def test_plain_url_is_played_as_is() -> None:
    played: list[str] = []
    speaker = _speaker(played)
    asyncio.run(
        speaker.async_play_media("music", "http://example.org/a.mp3")
    )
    assert played == ["http://example.org/a.mp3"]
