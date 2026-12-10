# Reolink (doorbell live build)

Custom build of the Home Assistant Reolink integration, based on core **2026.12.1** (`homeassistant/components/reolink`, unmodified in this step).

The library dependency is pinned to commit `b579bcf` of [daniel-men/reolink_aio](https://github.com/daniel-men/reolink_aio/tree/ha-doorbell-live) (branch `ha-doorbell-live`, based on upstream main 0174994, with the open upstream PRs #218 live video and #219 two-way audio, plus a version bump).

Install through HACS as a custom repository (category: Integration). Rollback: remove this repository in HACS and restart Home Assistant; the built-in integration takes over the same config entry.

Not yet included: the live camera entity and door speaker (Phase 3).
