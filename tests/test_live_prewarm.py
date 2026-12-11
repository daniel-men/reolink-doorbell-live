"""Tests for starting the live stream when the doorbell rings."""

from __future__ import annotations

import asyncio
import sys
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from custom_components.reolink import camera as camera_module
from custom_components.reolink.camera import ReolinkLiveCamera

IDENTIFIER = "camera.haustuer_live"


class FakePreload:
    def __init__(self, preloaded: set[str] | None = None) -> None:
        self.preloaded = set(preloaded or ())
        self.calls: list[tuple[str, str]] = []

    async def list(self) -> set[str]:
        return set(self.preloaded)

    async def enable(self, identifier: str) -> None:
        self.calls.append(("enable", identifier))
        self.preloaded.add(identifier)

    async def disable(self, identifier: str) -> None:
        self.calls.append(("disable", identifier))
        self.preloaded.discard(identifier)


class FakeApi:
    def __init__(self) -> None:
        self.visitor = False

    def visitor_detected(self, channel: int) -> bool:
        return self.visitor


def _camera(preload: FakePreload, monkeypatch: pytest.MonkeyPatch) -> Any:
    # The go2rtc package needs go2rtc_client, which the tests do not install.
    monkeypatch.setitem(
        sys.modules,
        "homeassistant.components.go2rtc.util",
        ModuleType("homeassistant.components.go2rtc.util"),
    )
    sys.modules["homeassistant.components.go2rtc.util"].get_camera_identifier = (  # type: ignore[attr-defined]
        lambda camera: IDENTIFIER
    )
    camera = object.__new__(ReolinkLiveCamera)
    camera.hass = SimpleNamespace(async_create_task=asyncio.get_running_loop().create_task)
    camera._channel = 0
    camera._host = SimpleNamespace(api=FakeApi())
    camera._webrtc_provider = SimpleNamespace(_rest_client=SimpleNamespace(preload=preload))
    camera._visitor = False
    camera._prewarm_identifier = None
    camera._prewarm_end = None
    camera._prewarm_task = None
    camera.added = 0

    async def add_stream() -> None:
        camera.added += 1

    camera._async_add_talk_backchannel = add_stream
    return camera


async def _ring(camera: Any, pressed: bool) -> None:
    camera._host.api.visitor = pressed
    await camera._async_handle_event("visitor")
    if camera._prewarm_task is not None:
        await camera._prewarm_task


def test_ring_starts_and_later_stops_the_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(camera_module, "PREWARM_SECONDS", 0.05)
    preload = FakePreload()

    async def run() -> Any:
        camera = _camera(preload, monkeypatch)
        await _ring(camera, True)
        assert preload.calls == [("enable", IDENTIFIER)]
        assert camera.added == 1  # the go2rtc stream exists before preload
        await asyncio.sleep(0.15)
        return camera

    camera = asyncio.run(run())
    assert preload.calls == [("enable", IDENTIFIER), ("disable", IDENTIFIER)]
    assert camera._prewarm_identifier is None


def test_only_the_press_starts_the_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    preload = FakePreload()

    async def run() -> None:
        camera = _camera(preload, monkeypatch)
        await _ring(camera, False)  # other events
        await _ring(camera, True)
        await _ring(camera, True)  # still pressed: same ring
        camera._prewarm_end.cancel()

    asyncio.run(run())
    assert preload.calls == [("enable", IDENTIFIER)]


def test_second_ring_extends_without_restarting(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(camera_module, "PREWARM_SECONDS", 0.1)
    preload = FakePreload()

    async def run() -> None:
        camera = _camera(preload, monkeypatch)
        await _ring(camera, True)
        await _ring(camera, False)
        await asyncio.sleep(0.06)
        await _ring(camera, True)  # timer starts again
        await asyncio.sleep(0.06)
        assert preload.calls == [("enable", IDENTIFIER)]
        await asyncio.sleep(0.1)

    asyncio.run(run())
    assert preload.calls == [("enable", IDENTIFIER), ("disable", IDENTIFIER)]


def test_users_own_preload_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    preload = FakePreload({IDENTIFIER})

    async def run() -> None:
        camera = _camera(preload, monkeypatch)
        await _ring(camera, True)
        assert camera._prewarm_end is None
        await camera._async_end_prewarm()

    asyncio.run(run())
    assert preload.calls == []
    assert preload.preloaded == {IDENTIFIER}


def test_failure_is_logged_not_raised(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    preload = FakePreload()

    async def run() -> None:
        camera = _camera(preload, monkeypatch)

        async def broken() -> None:
            raise RuntimeError("go2rtc down")

        camera._async_add_talk_backchannel = broken
        await _ring(camera, True)

    asyncio.run(run())
    assert preload.calls == []
    assert "Could not start the live stream" in caplog.text


def test_baichuan_visitor_push_starts_the_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    """A battery doorbell reports the press over Baichuan, not the dispatcher."""
    preload = FakePreload()

    async def run() -> None:
        camera = _camera(preload, monkeypatch)
        callbacks: dict[str, Any] = {}
        camera._host.api.baichuan = SimpleNamespace(
            register_callback=lambda cid, cb, cmd: callbacks.setdefault((cid, cmd), cb),
        )
        camera._attr_unique_id = "uid_live"
        camera._host.api.baichuan.register_callback(
            camera._visitor_callback_id,
            camera._visitor_push_callback,
            camera_module.VISITOR_CMD_ID,
        )
        [push] = [cb for (cid, cmd), cb in callbacks.items() if cmd == 33]
        camera._host.api.visitor = True
        push()
        await asyncio.sleep(0.01)
        await camera._prewarm_task
        camera._prewarm_end.cancel()

    asyncio.run(run())
    assert preload.calls == [("enable", IDENTIFIER)]
