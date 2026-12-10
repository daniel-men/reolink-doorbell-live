"""Tests for the thumbnail of the live camera: it must not wake the doorbell."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace
from typing import Any

from custom_components.reolink import live
from custom_components.reolink.camera import ReolinkLiveCamera

ENTRY_ID = "01TESTENTRY"


class FakeApi:
    def __init__(self, sleeping: bool) -> None:
        self.is_sleeping = sleeping
        self.snapshots = 0

    def sleeping(self, channel: int) -> bool:
        return self.is_sleeping

    async def get_snapshot(self, channel: int, stream: str) -> bytes:
        self.snapshots += 1
        return f"jpeg{self.snapshots}".encode()


def _camera(api: FakeApi, streaming: bool = False) -> Any:
    hass = SimpleNamespace(data={})
    if streaming:
        broadcast = SimpleNamespace(active=True)
        live.get_live_broadcasts(hass)[(ENTRY_ID, 0, "sub")] = broadcast
    camera = object.__new__(ReolinkLiveCamera)
    camera.hass = hass
    camera.coordinator = SimpleNamespace(config_entry=SimpleNamespace(entry_id=ENTRY_ID))
    camera._channel = 0
    camera._host = SimpleNamespace(api=api)
    camera._last_image = None
    return camera


def test_awake_camera_gives_fresh_snapshot() -> None:
    api = FakeApi(sleeping=False)
    camera = _camera(api)
    assert asyncio.run(camera.async_camera_image()) == b"jpeg1"
    assert asyncio.run(camera.async_camera_image()) == b"jpeg2"


def test_sleeping_camera_is_not_woken_for_a_thumbnail() -> None:
    api = FakeApi(sleeping=False)
    camera = _camera(api)
    asyncio.run(camera.async_camera_image())
    api.is_sleeping = True
    assert asyncio.run(camera.async_camera_image()) == b"jpeg1"
    assert api.snapshots == 1


def test_first_thumbnail_is_fetched_even_when_sleeping() -> None:
    api = FakeApi(sleeping=True)
    camera = _camera(api)
    assert asyncio.run(camera.async_camera_image()) == b"jpeg1"


def test_no_snapshot_while_streaming() -> None:
    # A snapshot during the live preview mixes its data with the preview.
    api = FakeApi(sleeping=False)
    camera = _camera(api, streaming=True)
    assert asyncio.run(camera.async_camera_image()) is None
    camera._last_image = b"old"
    assert asyncio.run(camera.async_camera_image()) == b"old"
    assert api.snapshots == 0
