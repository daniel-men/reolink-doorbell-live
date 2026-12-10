/*
 * Reolink doorbell card: live view with sound and push-to-talk.
 *
 * The card opens its own WebRTC session through Home Assistant (the same
 * camera/webrtc API the built-in camera view uses) with an audio transceiver
 * that can send. While the talk button is held, the microphone track is put on
 * that transceiver; when it is released the track is removed, no more audio
 * packets flow, and the integration ends the talk session on the doorbell.
 *
 *   type: custom:reolink-doorbell-card
 *   entity: camera.front_door_live
 */

const CARD_VERSION = "1.0.0";

const STRINGS = {
  de: {
    connecting: "Verbinde …",
    failed: "Verbindung unterbrochen",
    reconnect: "Neu verbinden",
    talk: "Halten zum Sprechen",
    talking: "Sprechen …",
    soundOn: "Ton an",
    soundOff: "Ton aus",
    noMic: "Sprechen geht nur über HTTPS (z. B. Home Assistant Cloud).",
    micDenied: "Kein Zugriff auf das Mikrofon.",
  },
  en: {
    connecting: "Connecting …",
    failed: "Connection lost",
    reconnect: "Reconnect",
    talk: "Hold to talk",
    talking: "Talking …",
    soundOn: "Sound on",
    soundOff: "Sound off",
    noMic: "Talking needs HTTPS (e.g. Home Assistant Cloud).",
    micDenied: "No access to the microphone.",
  },
};

class ReolinkDoorbellCard extends HTMLElement {
  constructor() {
    super();
    this.attachShadow({ mode: "open" });
    this._pc = null;
    this._unsub = null;
    this._session = null;
    this._pendingCandidates = [];
    this._audioSender = null;
    this._mic = null;
    this._pressed = false;
    this._talking = false;
    this._soundOn = false;
    this._connected = false;
    this._generation = 0;
    this._onVisibility = () => this._visibilityChanged();
  }

  setConfig(config) {
    if (!config || !config.entity || !config.entity.startsWith("camera.")) {
      throw new Error("entity: a camera entity is required");
    }
    this._config = config;
    this._render();
  }

  set hass(hass) {
    const first = !this._hass;
    this._hass = hass;
    if (first) {
      this._lang = (hass.language || "en").startsWith("de") ? "de" : "en";
      this._render();
    }
    if (this._connected && !this._pc && document.visibilityState === "visible") {
      this._start();
    }
  }

  connectedCallback() {
    this._connected = true;
    document.addEventListener("visibilitychange", this._onVisibility);
    if (this._hass && !this._pc && document.visibilityState === "visible") {
      this._start();
    }
  }

  disconnectedCallback() {
    this._connected = false;
    document.removeEventListener("visibilitychange", this._onVisibility);
    this._stop();
    this._releaseMic();
  }

  getCardSize() {
    return 6;
  }

  getGridOptions() {
    return { columns: "full", rows: "auto", min_columns: 6 };
  }

  _t(key) {
    return (STRINGS[this._lang] || STRINGS.en)[key];
  }

  // --- rendering ---------------------------------------------------------------

  _render() {
    if (!this._config) return;
    this.shadowRoot.innerHTML = `
      <style>
        ha-card { overflow: hidden; }
        .video { position: relative; background: #000; aspect-ratio: 1 / 1; }
        video { width: 100%; height: 100%; object-fit: contain; display: block; }
        .status {
          position: absolute; inset: 0; display: flex; flex-direction: column;
          align-items: center; justify-content: center; gap: 12px;
          color: #fff; font-size: 15px; background: rgba(0, 0, 0, 0.35);
        }
        .status[hidden] { display: none; }
        .sound {
          position: absolute; right: 10px; bottom: 10px; border: none;
          border-radius: 18px; padding: 8px 14px; font-size: 14px;
          background: rgba(0, 0, 0, 0.55); color: #fff; cursor: pointer;
        }
        .controls { padding: 12px; display: flex; flex-direction: column; gap: 8px; }
        .talk {
          width: 100%; min-height: 64px; border: none; border-radius: 16px;
          font-size: 18px; font-weight: 500; cursor: pointer;
          background: var(--primary-color, #03a9f4);
          color: var(--text-primary-color, #fff);
          user-select: none; -webkit-user-select: none;
          -webkit-touch-callout: none; touch-action: none;
          transition: transform 0.08s, background 0.08s;
        }
        .talk.active { background: var(--error-color, #db4437); transform: scale(0.98); }
        .talk:disabled { opacity: 0.45; cursor: default; }
        .hint { font-size: 13px; color: var(--secondary-text-color); text-align: center; }
        .hint:empty { display: none; }
        .retry {
          border: 1px solid #fff; background: transparent; color: #fff;
          border-radius: 16px; padding: 6px 14px; cursor: pointer;
        }
      </style>
      <ha-card>
        <div class="video">
          <video playsinline autoplay muted></video>
          <div class="status"><span class="text">${this._t("connecting")}</span>
            <button class="retry" hidden>${this._t("reconnect")}</button></div>
          <button class="sound">${this._t("soundOff")}</button>
        </div>
        <div class="controls">
          <button class="talk">${this._t("talk")}</button>
          <div class="hint"></div>
        </div>
      </ha-card>`;

    this._video = this.shadowRoot.querySelector("video");
    this._status = this.shadowRoot.querySelector(".status");
    this._statusText = this.shadowRoot.querySelector(".status .text");
    this._retry = this.shadowRoot.querySelector(".retry");
    this._soundButton = this.shadowRoot.querySelector(".sound");
    this._talkButton = this.shadowRoot.querySelector(".talk");
    this._hint = this.shadowRoot.querySelector(".hint");

    this._video.addEventListener("playing", () => {
      this._status.hidden = true;
    });
    this._retry.addEventListener("click", () => {
      this._stop();
      this._start();
    });
    this._soundButton.addEventListener("click", () => {
      this._soundOn = !this._soundOn;
      this._applySound();
    });

    const button = this._talkButton;
    button.addEventListener("pointerdown", (ev) => {
      ev.preventDefault();
      button.setPointerCapture?.(ev.pointerId);
      this._pressStart();
    });
    for (const type of ["pointerup", "pointercancel", "lostpointercapture"]) {
      button.addEventListener(type, () => this._pressEnd());
    }
    button.addEventListener("contextmenu", (ev) => ev.preventDefault());

    this._updateTalkAvailability();
    this._applySound();
  }

  _setStatus(text, retry = false) {
    if (!this._status) return;
    this._status.hidden = false;
    this._statusText.textContent = text;
    this._retry.hidden = !retry;
  }

  _applySound() {
    if (!this._video) return;
    // While talking the doorbell sound is muted, so it does not echo back.
    this._video.muted = !this._soundOn || this._talking;
    if (!this._video.muted) this._video.play().catch(() => {});
    this._soundButton.textContent = this._soundOn ? this._t("soundOn") : this._t("soundOff");
  }

  _updateTalkAvailability() {
    if (!this._talkButton) return;
    let hint = "";
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
      hint = this._t("noMic");
    }
    this._talkButton.disabled = Boolean(hint);
    this._hint.textContent = hint;
  }

  // --- WebRTC ------------------------------------------------------------------

  async _start() {
    if (this._pc || !this._hass || !this._config) return;
    const generation = ++this._generation;
    const entity = this._config.entity;
    this._setStatus(this._t("connecting"));

    let configuration = {};
    try {
      const clientConfig = await this._hass.callWS({
        type: "camera/webrtc/get_client_config",
        entity_id: entity,
      });
      configuration = clientConfig.configuration || {};
    } catch (err) {
      // No ICE servers: a direct connection still works locally.
    }
    if (generation !== this._generation || this._pc) return;

    const pc = new RTCPeerConnection(configuration);
    this._pc = pc;
    this._session = null;
    this._pendingCandidates = [];

    const audio = pc.addTransceiver("audio", { direction: "sendrecv" });
    this._audioSender = audio.sender;
    pc.addTransceiver("video", { direction: "recvonly" });

    const stream = new MediaStream();
    pc.ontrack = (ev) => {
      stream.addTrack(ev.track);
      this._video.srcObject = stream;
      this._video.play().catch(() => {});
    };
    pc.onicecandidate = (ev) => {
      if (!ev.candidate) return;
      const candidate = {
        candidate: ev.candidate.candidate,
        sdpMid: ev.candidate.sdpMid,
        sdpMLineIndex: ev.candidate.sdpMLineIndex,
      };
      if (this._session) {
        this._sendCandidate(candidate);
      } else {
        this._pendingCandidates.push(candidate);
      }
    };
    pc.onconnectionstatechange = () => {
      if (pc !== this._pc) return;
      if (pc.connectionState === "failed" || pc.connectionState === "disconnected") {
        this._endTalk();
        this._setStatus(this._t("failed"), true);
      }
    };

    try {
      const offer = await pc.createOffer();
      await pc.setLocalDescription(offer);
      this._unsub = await this._hass.connection.subscribeMessage(
        (msg) => this._onMessage(pc, msg),
        { type: "camera/webrtc/offer", entity_id: entity, offer: offer.sdp }
      );
    } catch (err) {
      if (pc === this._pc) this._setStatus(this._t("failed"), true);
    }
  }

  async _onMessage(pc, msg) {
    if (pc !== this._pc) return;
    switch (msg.type) {
      case "session":
        this._session = msg.session_id;
        for (const candidate of this._pendingCandidates.splice(0)) {
          this._sendCandidate(candidate);
        }
        break;
      case "answer":
        try {
          await pc.setRemoteDescription({ type: "answer", sdp: msg.answer });
        } catch (err) {
          this._setStatus(this._t("failed"), true);
        }
        break;
      case "candidate":
        try {
          await pc.addIceCandidate(msg.candidate);
        } catch (err) {
          // ignore candidates the browser cannot use
        }
        break;
      case "error":
        this._setStatus(`${this._t("failed")}: ${msg.message || msg.code}`, true);
        break;
    }
  }

  _sendCandidate(candidate) {
    this._hass
      .callWS({
        type: "camera/webrtc/candidate",
        entity_id: this._config.entity,
        session_id: this._session,
        candidate,
      })
      .catch(() => {});
  }

  _stop() {
    this._generation++;
    this._endTalk();
    if (this._unsub) {
      const unsub = this._unsub;
      this._unsub = null;
      Promise.resolve(unsub()).catch(() => {});
    }
    if (this._pc) {
      this._pc.close();
      this._pc = null;
    }
    this._audioSender = null;
    if (this._video) this._video.srcObject = null;
  }

  _visibilityChanged() {
    // A hidden page must not keep the doorbell awake.
    if (document.visibilityState === "hidden") {
      this._stop();
      this._releaseMic();
    } else if (this._connected && this._hass) {
      this._start();
    }
  }

  // --- push to talk -------------------------------------------------------------

  async _pressStart() {
    if (this._talkButton.disabled) return;
    this._pressed = true;
    this._talkButton.classList.add("active");
    this._talkButton.textContent = this._t("talking");
    if (!this._mic) {
      try {
        this._mic = await navigator.mediaDevices.getUserMedia({
          audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true },
          video: false,
        });
        this._hint.textContent = "";
      } catch (err) {
        this._hint.textContent = this._t("micDenied");
        this._pressEnd();
        return;
      }
    }
    // The button may have been released while the permission prompt was open.
    if (!this._pressed) return;
    if (!this._audioSender) {
      this._pressEnd();
      return;
    }
    try {
      await this._audioSender.replaceTrack(this._mic.getAudioTracks()[0]);
      this._talking = true;
      this._applySound();
      // Released while the track was being attached.
      if (!this._pressed) this._endTalk();
    } catch (err) {
      this._pressEnd();
    }
  }

  _pressEnd() {
    if (!this._pressed && !this._talking) return;
    this._pressed = false;
    this._talkButton.classList.remove("active");
    this._talkButton.textContent = this._t("talk");
    this._endTalk();
  }

  _endTalk() {
    if (this._audioSender) {
      // No track: no audio packets, so the doorbell ends the talk session.
      this._audioSender.replaceTrack(null).catch(() => {});
    }
    if (this._talking) {
      this._talking = false;
      this._applySound();
    }
  }

  _releaseMic() {
    if (this._mic) {
      for (const track of this._mic.getTracks()) track.stop();
      this._mic = null;
    }
  }
}

if (!customElements.get("reolink-doorbell-card")) {
  customElements.define("reolink-doorbell-card", ReolinkDoorbellCard);
  window.customCards = window.customCards || [];
  window.customCards.push({
    type: "reolink-doorbell-card",
    name: "Reolink doorbell",
    description: "Live view with sound and push-to-talk for a Reolink doorbell.",
  });
  console.info(`%c REOLINK-DOORBELL-CARD %c ${CARD_VERSION} `, "background:#03a9f4;color:#fff", "");
}
