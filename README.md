# Reolink (doorbell live build)

Custom build of the Home Assistant Reolink integration, based on core **2026.12.1** (`homeassistant/components/reolink`, unmodified in this step).

The library dependency is pinned to commit `b579bcf` of [daniel-men/reolink_aio](https://github.com/daniel-men/reolink_aio/tree/ha-doorbell-live) (branch `ha-doorbell-live`, based on upstream main 0174994, with the open upstream PRs #218 live video and #219 two-way audio, plus a version bump).

Install through HACS as a custom repository (category: Integration). Rollback: remove this repository in HACS and restart Home Assistant; the built-in integration takes over the same config entry.

Added in 2026.12.1-doorbell.2 (Phase 3):
- `camera.<name>_live`: live video of battery cameras, streamed over Baichuan only while it is watched (sub stream). Only for battery, Baichuan-only devices with the live stream in reolink-aio.
- `media_player.<name>_lautsprecher`: play TTS or audio URLs on the camera speaker (`play_media`). Only when the camera reports talk support.

Not yet included: the 'main stream' option for the live camera, automation changes, and push-to-talk from the phone (research only).
