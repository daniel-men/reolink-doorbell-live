# Reolink (doorbell live build)

Custom build of the Home Assistant Reolink integration, based on core **2026.12.1** (`homeassistant/components/reolink`, unmodified in this step).

The library dependency is pinned to commit `bd4b4b5` of [daniel-men/reolink_aio](https://github.com/daniel-men/reolink_aio/tree/ha-doorbell-live) (branch `ha-doorbell-live`, based on upstream main 0174994, with the open upstream PRs #218 live video and #219 two-way audio, plus a version bump).

Install through HACS as a custom repository (category: Integration). Rollback: remove this repository in HACS and restart Home Assistant; the built-in integration takes over the same config entry.

Added in 2026.12.1-doorbell.2 (Phase 3):
- `camera.<name>_live`: live video of battery cameras, streamed over Baichuan only while it is watched (sub stream). Only for battery, Baichuan-only devices with the live stream in reolink-aio.
- `media_player.<name>_lautsprecher`: play TTS (`tts.speak`), media sources or audio URLs on the camera speaker (`play_media`). Only when the camera reports talk support.
- Two-way audio on the live camera: the talk button of the camera view sends the microphone to the camera speaker. The live camera serves a small RTSP backchannel on the loopback interface (a sendonly G.711 track, like the ONVIF backchannel of a doorbell, with the stream secret in the path) and adds it to its go2rtc stream; go2rtc does not accept exec sources over its API, and the go2rtc of Home Assistant has no ISAPI module. go2rtc forwards the browser's G.711 audio as RTP, and the integration decodes it to 16 bit PCM and plays it over Baichuan talk. A talk session starts when audio above about -50 dBFS arrives and ends after 1 s without it, even while packets keep arriving: some viewers, such as the Alexa camera view on a Fire TV (which talks through the remote's microphone), stream background noise the whole time, which the speaker would otherwise play as static. Each closed backchannel logs the levels it saw at INFO ("Talk audio levels") to tune the threshold. Needs the Labs preview "Two-way audio" (Settings > System > Labs), WebRTC, Home Assistant's built-in go2rtc, and Home Assistant opened over HTTPS, because browsers only allow the microphone on secure pages.
- Stream pre-start on a ring: when the doorbell is pressed, the live camera has go2rtc preload its stream for 30 s, so a viewer that opens because of the ring finds the doorbell already streaming. The Alexa camera view (e.g. on a Fire TV) gives a camera only 5 s to answer, and waking the battery doorbell alone can take that long. A stream the user preloads in the camera settings is left alone.
- Push-to-talk card: the integration loads `custom:reolink-doorbell-card` into the frontend (no resource to add). It shows the live view with sound and a "hold to talk" button; the microphone is only sent while the button is held, and the doorbell sound is muted meanwhile to avoid echo. Same requirements as above (HTTPS for the microphone).

  ```yaml
  type: custom:reolink-doorbell-card
  entity: camera.front_door_live
  ```

Not yet included: the 'main stream' option for the live camera.
