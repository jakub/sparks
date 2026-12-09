// "Listen Live": passive demod tap streamed over a same-origin WebSocket as s16le 16 kHz mono PCM.
// The tap never retunes hardware; it only listens inside a receiver's current span.
import { esc, fmtMHz, fmtNum } from './api.js';
import { state, stopAudio } from './state.js';
import { relativeSMeter, NOMINAL_S1_DBFS, hfAmateurBand } from './bandplan.js';

export const LIVE_SAMPLE_RATE_HZ = 16_000;
export const LIVE_MODES = ['am', 'nfm', 'wfm', 'usb', 'lsb', 'cw'];
export const LIVE_BWS_HZ = [200, 500, 1_000, 2_400, 2_800, 3_600, 6_000, 10_000, 12_500, 25_000, 200_000];
const DEFAULT_BW_HZ = { am: 10_000, nfm: 12_500, wfm: 200_000, usb: 2_800, lsb: 2_800, cw: 500 };
// IF filters that make sense per demodulator; the dropdown and snapping stay inside these. SSB/CW
// sit inside both Core's clamp (SSB 500-4000, CW 200-1000 Hz) and sparks-dsp's SSB clamp (500-3600 Hz).
const MODE_BWS_HZ = {
  am: [6_000, 10_000, 12_500],
  nfm: [6_000, 10_000, 12_500, 25_000],
  wfm: [200_000],
  usb: [500, 2_400, 2_800, 3_600],
  lsb: [500, 2_400, 2_800, 3_600],
  cw: [200, 500, 1_000],
};
const HF_MAX_HZ = 30e6;
const DEFAULT_SQUELCH_SNR_DB = 8;

const LEAD_S = 0.11;
const MIN_LEAD_S = 0.02;
const MAX_LEAD_S = 0.35;
const FLUSH_LEAD_S = 0.5;
const TUNE_DEBOUNCE_MS = 150;
const TUNE_ERROR_HOLD_MS = 4000;
const METER_SPAN_DB = 88; // S1..S9 (48 dB) plus 40 dB over S9

// Mirrors sparks-node live::in_span and sparks-dsp rate constants.
const BASEBAND_RATE_HZ = 48_000;
const WFM_MPX_RATE_HZ = 240_000;
const WFM_CHANNEL_HALF_WIDTH_HZ = 125_000;
// Mirrors sparks-core live_audio_policy: ECPA cellular and paging are refused for audio.
const LIVE_BLOCKED_BANDS_HZ = [
  [824_000_000, 894_000_000],
  [929_000_000, 932_000_000],
];

const NO_COVER_TITLE = 'No receiver currently tuned to this span (passive tap never retunes)';
export { NO_COVER_TITLE };

const CLOSE_REASONS = {
  node_disconnected: "the receiver's node disconnected",
  node_unavailable: 'the receiver node is unavailable',
  node_rejected: 'the receiver node rejected the live audio request',
  uplink_closed: 'the node audio uplink closed',
  max_lifetime: 'the 2-hour session limit was reached',
  core_shutdown: 'SPARKS Core is shutting down',
  stream_ended: 'the node ended the audio stream',
  closed: 'the session was closed by the server',
};

// ── Pure helpers (also exercised by the Node verification script) ───────
export function usableHalfSpanHz(sampleRateHz) {
  const rate = Math.floor(Number(sampleRateHz));
  if (!Number.isFinite(rate) || rate <= 0) return 0;
  return Math.max(0, Math.floor(rate / 2) - Math.min(Math.floor(rate / 12), 100_000));
}

export function liveSampleRate(v) {
  const sr = Number(v);
  return Number.isFinite(sr) && sr >= 8000 && sr <= 48000 ? sr : LIVE_SAMPLE_RATE_HZ;
}

export function closeReasonText(reason) {
  const r = String(reason || '');
  return CLOSE_REASONS[r] || r;
}

export function ctcssTitle(m) {
  const conf = m?.ctcss_confidence != null ? Number(m.ctcss_confidence) : NaN;
  return Number.isFinite(conf) ? `CTCSS tone detected (confidence ${Math.round(conf * 100)}%)` : 'CTCSS tone detected';
}

// Same overlap test Core's live_audio::policy_span_hz runs on freq ± span/2 (WFM IF >= 250 kHz; SSB/CW cover offset sideband + 600 Hz margin).
export function isLiveBlocked(freqHz, bwHz, mode) {
  const f = Number(freqHz);
  const bw = Math.max(0, Number(bwHz) || 0);
  let effBw = bw;
  if (mode === 'wfm') effBw = Math.max(bw, 2 * WFM_CHANNEL_HALF_WIDTH_HZ);
  else if (mode === 'usb' || mode === 'lsb') effBw = 2 * (300 + bw + 600);
  else if (mode === 'cw') effBw = 2 * (700 + bw / 2 + 600);
  const half = effBw / 2;
  return LIVE_BLOCKED_BANDS_HZ.some(([lo, hi]) => f - half <= hi && f + half >= lo);
}

// Whether the node can demodulate (freqHz, mode) from a receiver at (centerHz, rateHz) without retuning.
export function liveTapFit(freqHz, centerHz, rateHz, mode) {
  const f = Number(freqHz);
  const c = Number(centerHz);
  const rate = Number(rateHz);
  if (!(f > 0) || !(c > 0) || !(rate > 0)) return null;
  const half = usableHalfSpanHz(rate);
  const offsetHz = f - c;
  const off = Math.abs(offsetHz);
  if (half <= 0 || off > half) return null;
  if (mode === 'wfm') {
    if (rate % WFM_MPX_RATE_HZ !== 0 || off + WFM_CHANNEL_HALF_WIDTH_HZ > rate / 2) return null;
  } else if (rate % BASEBAND_RATE_HZ !== 0) {
    return null;
  }
  return { offsetHz, usableHalfSpanHz: half, score: off / half };
}

export function receiverRate(r) {
  const direct = [r?.status?.sample_rate_hz, r?.sample_rate_hz, r?.assignment?.sample_rate_hz]
    .map(Number)
    .find(v => Number.isFinite(v) && v > 0);
  if (direct) return direct;
  const rates = Array.isArray(r?.supported_sample_rates_hz) ? r.supported_sample_rates_hz.map(Number).filter(v => v > 0) : [];
  return rates.length === 1 ? rates[0] : 0;
}

// Band and span gate for one receiver; opts.mode / opts.bwHz describe the intended channel.
export function receiverTapFit(r, freqHz, opts = {}) {
  const f = Number(freqHz);
  if (!r || !r.connected || r.state === 'faulted' || !(f > 0) || !isListenableCenter(f)) return null;
  const fMin = Number(r.freq_min_hz);
  const fMax = Number(r.freq_max_hz);
  if ((fMin > 0 && f < fMin) || (fMax > 0 && f > fMax)) return null;
  const mode = liveModeFor(opts.mode, f);
  const bwHz = opts.bwHz ? snapBw(opts.bwHz, mode) : defaultBwHz(mode);
  if (isLiveBlocked(f, bwHz, mode)) return null;
  const centerHz = Number(r.status?.center_freq_hz);
  const sampleRateHz = receiverRate(r);
  const fit = liveTapFit(f, centerHz, sampleRateHz, mode);
  return fit ? { receiver: r, receiverId: String(r.receiver_id), centerHz, sampleRateHz, mode, ...fit } : null;
}

function sourceAllows(r, source) {
  if (source === 'all') return true;
  if (source === 'virtual') return !!r.is_virtual;
  return !r.is_virtual;
}

// Picks the connected receiver whose current span covers freqHz, preferring the one with the
// target closest to its centre (furthest from the anti-alias roll-off). Replay data has no live tap.
export function findCoveringReceiver(freqHz, fleet = state.fleet, opts = {}) {
  const source = opts.source || state.source || 'physical';
  if (source === 'replay') return null;
  let best = null;
  for (const r of fleet?.receivers || []) {
    if (!r || !sourceAllows(r, source)) continue;
    const fit = receiverTapFit(r, freqHz, opts);
    if (fit && (!best || fit.score < best.score)) best = fit;
  }
  return best;
}

// Band defaults when a caller has no channel mode: HF ham sideband (LSB below 10 MHz except 60 m),
// other HF AM, airband AM, broadcast FM wide, else NFM. FT8/FT4/WSPR are heard on a USB dial.
export function liveModeFor(mode, freqHz) {
  const m = String(mode || '').toLowerCase().replace(/^demod_mode_/, '');
  if (m === 'am' || m === 'wfm' || m === 'nfm' || m === 'usb' || m === 'lsb' || m === 'cw') return m;
  if (m === 'wfm_mpx' || m === 'wbfm' || m === 'fm_broadcast' || m === 'broadcast') return 'wfm';
  if (m === 'ft8' || m === 'ft4' || m === 'wspr') return 'usb';
  const f = Number(freqHz);
  const hf = f > 0 && f < HF_MAX_HZ;
  const ham = hf ? hfAmateurBand(f) : null;
  if (m === 'ssb') return ham ? ham.sideband : f < 10e6 ? 'lsb' : 'usb';
  const broadcast = f >= 88e6 && f < 108e6;
  if (m === 'fm') return broadcast ? 'wfm' : 'nfm';
  if (/^(dmr|p25(p[12])?|nxdn(48|96)?|ysf|dstar|digital_?voice|aprs)$/.test(m)) return 'nfm';
  if (hf) return ham ? ham.sideband : 'am';
  if (broadcast) return 'wfm';
  if (f >= 108e6 && f < 137e6) return 'am';
  return 'nfm';
}

export function bwChoicesHz(mode) {
  return MODE_BWS_HZ[mode] || MODE_BWS_HZ.nfm;
}

export function defaultBwHz(mode) {
  return DEFAULT_BW_HZ[mode] || DEFAULT_BW_HZ.nfm;
}

export function snapBw(bwHz, mode) {
  const b = Number(bwHz);
  if (!Number.isFinite(b) || b <= 0) return defaultBwHz(mode);
  const list = bwChoicesHz(mode);
  return list.reduce((a, c) => (Math.abs(c - b) < Math.abs(a - b) ? c : a), list[0]);
}

// Voice bands, HF included: ADS-B, UAT and DME (960-1215 MHz) carry no audio worth demodulating.
export function isListenableCenter(centerHz) {
  const f = Number(centerHz);
  return Number.isFinite(f) && f > 0 && !(f >= 960e6 && f <= 1215e6);
}

export function pcm16ToFloat32(buf) {
  const n = Math.floor((buf?.byteLength || 0) / 2);
  const out = new Float32Array(n);
  if (!n) return out;
  const pcm = new Int16Array(buf, 0, n);
  for (let i = 0; i < n; i++) out[i] = pcm[i] / 32768.0;
  return out;
}

export function meterFillPct(levelDbfs, noiseFloorDbfs) {
  const lv = Number(levelDbfs);
  if (levelDbfs == null || !Number.isFinite(lv)) return 0;
  const nf = noiseFloorDbfs != null && Number.isFinite(Number(noiseFloorDbfs)) ? Number(noiseFloorDbfs) : NOMINAL_S1_DBFS;
  return Math.max(0, Math.min(100, ((lv - nf) / METER_SPAN_DB) * 100));
}

// Every server string is escaped here; this feeds innerHTML only through esc().
export function spanPillHtml(meter) {
  if (!meter) return '<span class="la-pill la-wait">CONNECTING…</span>';
  const reason = meter.status_reason ? esc(meter.status_reason) : '';
  if (meter.in_span) {
    return `<span class="la-pill la-in" title="${reason}">LIVE · IN SPAN</span>`;
  }
  const rx = Number(meter.receiver_center_hz) > 0 ? ` · rx on ${esc(fmtMHz(meter.receiver_center_hz))}` : '';
  const title = `Receiver hopped away from ${esc(fmtMHz(meter.freq_hz, 4))}. The passive tap never retunes; audio resumes on its own when the receiver hops back.${reason ? ' ' + reason : ''}`;
  return `<span class="la-pill la-out" title="${title}">OUT OF SPAN${rx}</span>`;
}

// ── Session state ────────────────────────────────────────────────────────
const prefs = { volume: 0.8, muted: false };
let audioCtx = null;
let L = null;
let notice = null; // { text } shown when no session is running
let unloadHooked = false;

export function isLiveAudioActive() {
  return !!L;
}

function barEl() {
  return typeof document !== 'undefined' ? document.getElementById('live-audio-bar') : null;
}

function ensureAudioCtx() {
  if (!audioCtx || audioCtx.state === 'closed') {
    const Ctor = window.AudioContext || window.webkitAudioContext;
    if (!Ctor) return null;
    audioCtx = new Ctor();
  }
  // Must run synchronously inside the click handler so autoplay policy sees the gesture.
  if (audioCtx.state === 'suspended') audioCtx.resume().catch(() => {});
  return audioCtx;
}

function suspendAudioCtx() {
  if (audioCtx && audioCtx.state === 'running') audioCtx.suspend().catch(() => {});
}

function closeAudioCtx() {
  const ctx = audioCtx;
  audioCtx = null;
  if (ctx && ctx.state !== 'closed') ctx.close().catch(() => {});
}

function hookUnload() {
  if (unloadHooked || typeof window === 'undefined') return;
  unloadHooked = true;
  window.addEventListener('pagehide', () => {
    stopLiveAudio({ silent: true });
    closeAudioCtx();
  });
}

function wsUrl(o) {
  const qs = new URLSearchParams({
    receiver_id: o.receiverId,
    freq_hz: String(Math.round(o.freqHz)),
    mode: o.mode,
    bw_hz: String(Math.round(o.bwHz)),
    squelch_snr_db: String(o.squelchSnrDb),
    squelch_open: String(!!o.squelchOpen),
    deemphasis: String(!!o.deemphasis),
  });
  const scheme = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${scheme}//${window.location.host}/api/v1/live-audio?${qs.toString()}`;
}

export function startLiveAudio(opts = {}) {
  hookUnload();
  const freqHz = Math.round(Number(opts.freqHz));
  if (!Number.isFinite(freqHz) || freqHz <= 0) return false;
  const mode = liveModeFor(opts.mode, freqHz);
  let receiverId = opts.receiverId ? String(opts.receiverId) : '';
  if (!receiverId) {
    const cover = findCoveringReceiver(freqHz, state.fleet, { mode, bwHz: opts.bwHz });
    if (!cover) {
      stopLiveAudio({ silent: true });
      showNotice(`${NO_COVER_TITLE}: nothing covers ${fmtMHz(freqHz, 4)} right now.`);
      return false;
    }
    receiverId = cover.receiverId;
  }
  stopLiveAudio({ silent: true, keepBar: true });
  const ctx = ensureAudioCtx();
  if (!ctx) {
    showNotice('This browser has no Web Audio support.');
    return false;
  }
  stopAudio();

  const o = {
    receiverId,
    freqHz,
    mode,
    bwHz: opts.bwHz ? snapBw(opts.bwHz, mode) : defaultBwHz(mode),
    squelchSnrDb: Number.isFinite(Number(opts.squelchSnrDb)) ? Number(opts.squelchSnrDb) : DEFAULT_SQUELCH_SNR_DB,
    squelchOpen: !!opts.squelchOpen,
    deemphasis: opts.deemphasis !== false,
    nfmDeemphasis: opts.deemphasis !== false,
    label: opts.label ? String(opts.label).slice(0, 80) : '',
  };

  const gain = ctx.createGain();
  gain.gain.value = prefs.muted ? 0 : prefs.volume;
  gain.connect(ctx.destination);

  let ws;
  try {
    ws = new WebSocket(wsUrl(o));
  } catch (err) {
    gain.disconnect();
    suspendAudioCtx();
    showNotice(`Could not open the live audio socket (${err?.message || 'blocked'}).`);
    return false;
  }
  ws.binaryType = 'arraybuffer';
  notice = null;
  L = {
    ws, ctx, gain, o,
    confirmed: { ...o },
    sampleRateHz: LIVE_SAMPLE_RATE_HZ,
    sources: new Set(),
    nextPlayTime: 0,
    draining: false,
    started: false,
    meter: null,
    tuneError: '',
    tuneErrorAt: 0,
    closedReason: '',
    pendingTune: null,
    tuneTimer: 0,
    userStop: false,
  };
  const sess = L;
  ws.onopen = () => flushTune(sess);
  ws.onmessage = ev => onMessage(sess, ev);
  ws.onclose = ev => onClose(sess, ev);
  ws.onerror = () => {};
  renderBar();
  return true;
}

// keepBar: another session starts right away, so the bar and the AudioContext stay up.
export function stopLiveAudio({ silent = false, keepBar = false } = {}) {
  const s = L;
  if (!s) {
    if (!silent && notice) {
      notice = null;
      renderBar();
    }
    return;
  }
  s.userStop = true;
  L = null;
  clearTimeout(s.tuneTimer);
  detachSocket(s);
  try {
    if (s.ws.readyState === WebSocket.OPEN) s.ws.send(JSON.stringify({ type: 'stop' }));
    s.ws.close(1000, 'stop');
  } catch (_) {}
  teardownAudio(s);
  if (keepBar) return;
  suspendAudioCtx();
  if (!silent) notice = null;
  renderBar();
}

function detachSocket(s) {
  s.ws.onopen = null;
  s.ws.onmessage = null;
  s.ws.onclose = null;
  s.ws.onerror = null;
}

function stopSources(s) {
  for (const src of s.sources) {
    src.onended = null;
    try { src.stop(); } catch (_) {}
    try { src.disconnect(); } catch (_) {}
  }
  s.sources.clear();
}

function teardownAudio(s) {
  stopSources(s);
  try { s.gain.disconnect(); } catch (_) {}
}

function showNotice(text) {
  notice = { text: String(text) };
  renderBar();
}

function serverMode(m) {
  if (m === 'wfm_mpx') return 'wfm';
  return LIVE_MODES.includes(m) ? m : null;
}

// Server-confirmed settings (started / tuned) win over whatever the controls last sent.
function applySettings(s, msg) {
  const o = s.o;
  if (Number(msg.freq_hz) > 0) o.freqHz = Number(msg.freq_hz);
  const mode = serverMode(msg.mode);
  if (mode) o.mode = mode;
  if (Number(msg.bw_hz) > 0) o.bwHz = Number(msg.bw_hz);
  if (Number.isFinite(Number(msg.squelch_snr_db))) o.squelchSnrDb = Number(msg.squelch_snr_db);
  if (typeof msg.squelch_open === 'boolean') o.squelchOpen = msg.squelch_open;
  if (typeof msg.deemphasis === 'boolean') {
    o.deemphasis = msg.deemphasis;
    if (o.mode === 'nfm') o.nfmDeemphasis = msg.deemphasis;
  }
  s.sampleRateHz = liveSampleRate(msg.sample_rate_hz);
  s.confirmed = { ...o };
}

function onMessage(s, ev) {
  if (s !== L) return;
  if (ev.data instanceof ArrayBuffer) {
    enqueuePcm(s, ev.data);
    return;
  }
  let msg;
  try {
    msg = JSON.parse(ev.data);
  } catch (_) {
    return;
  }
  if (!msg || typeof msg !== 'object') return;
  if (msg.type === 'started') {
    s.started = true;
    s.sessionId = msg.session_id;
    applySettings(s, msg);
    renderBar();
  } else if (msg.type === 'tuned') {
    applySettings(s, msg);
    s.tuneError = '';
    syncControls(s);
    updateNotice(s);
  } else if (msg.type === 'meter') {
    s.meter = msg;
    s.sampleRateHz = liveSampleRate(msg.sample_rate_hz);
    if (s.tuneError && msg.in_span && !msg.status_reason && Date.now() - s.tuneErrorAt >= TUNE_ERROR_HOLD_MS) {
      s.tuneError = '';
      updateNotice(s);
    }
    updateMeter(s);
  } else if (msg.type === 'error') {
    // Core only sends `error` as a tune rejection; the previous settings keep running.
    s.tuneError = String(msg.error ?? 'unknown error');
    s.tuneErrorAt = Date.now();
    const { nfmDeemphasis, label } = s.o;
    Object.assign(s.o, s.confirmed, { nfmDeemphasis, label });
    syncControls(s);
    updateNotice(s);
  } else if (msg.type === 'closed' || msg.type === 'status') {
    s.closedReason = String(msg.reason ?? '');
  }
}

function onClose(s, ev) {
  if (s.userStop || s !== L) return;
  L = null;
  clearTimeout(s.tuneTimer);
  detachSocket(s);
  teardownAudio(s);
  suspendAudioCtx();
  const reason = s.closedReason || (ev?.reason && ev.reason !== 'stop' ? String(ev.reason) : '');
  let text;
  if (reason) text = `Live audio ended: ${closeReasonText(reason)}.`;
  else if (!s.started) {
    text = `Live audio was refused or unreachable (code ${ev?.code}). The receiver may be busy, out of span, or at its listener limit.`;
  } else text = `Live audio connection dropped (code ${ev?.code}).`;
  showNotice(text);
}

// Scheduled AudioBufferSourceNodes instead of an AudioWorklet so plain-HTTP LAN origins work too.
function enqueuePcm(s, buf) {
  const ctx = s.ctx;
  if (ctx.state !== 'running') return;
  const f32 = pcm16ToFloat32(buf);
  if (!f32.length) return;
  const now = ctx.currentTime;
  const lead = s.nextPlayTime - now;
  if (lead > FLUSH_LEAD_S) {
    // A background-tab burst queued stale audio: cut it and resync to the normal lead.
    stopSources(s);
    s.draining = false;
    s.nextPlayTime = now + LEAD_S;
  } else if (s.draining || lead > MAX_LEAD_S) {
    // Drop frames until the scheduled queue plays down to LEAD_S, so latency recovers.
    s.draining = lead > LEAD_S;
    if (s.draining) return;
  } else if (lead < MIN_LEAD_S) {
    s.nextPlayTime = now + LEAD_S;
  }
  let src = null;
  try {
    const ab = ctx.createBuffer(1, f32.length, s.sampleRateHz);
    ab.copyToChannel(f32, 0);
    src = ctx.createBufferSource();
    src.buffer = ab;
    src.connect(s.gain);
    const node = src;
    node.onended = () => {
      s.sources.delete(node);
      try { node.disconnect(); } catch (_) {}
    };
    node.start(s.nextPlayTime);
    s.sources.add(node);
    s.nextPlayTime += ab.duration;
  } catch (_) {
    if (src) {
      src.onended = null;
      try { src.disconnect(); } catch (_) {}
    }
  }
}

function flushTune(s) {
  clearTimeout(s.tuneTimer);
  if (s !== L || !s.pendingTune) return;
  // Edits made while the socket is still connecting wait for onopen instead of being dropped.
  if (s.ws.readyState !== WebSocket.OPEN) return;
  const p = s.pendingTune;
  s.pendingTune = null;
  try { s.ws.send(JSON.stringify({ type: 'tune', ...p })); } catch (_) {}
}

function sendTune(s, patch, immediate = true) {
  s.pendingTune = { ...(s.pendingTune || {}), ...patch };
  clearTimeout(s.tuneTimer);
  if (immediate) flushTune(s);
  else s.tuneTimer = setTimeout(() => flushTune(s), TUNE_DEBOUNCE_MS);
}

function applyGain() {
  if (!L) return;
  const v = prefs.muted ? 0 : prefs.volume;
  try {
    L.gain.gain.setTargetAtTime(v, L.ctx.currentTime, 0.02);
  } catch (_) {
    L.gain.gain.value = v;
  }
}

// ── Docked monitor bar ───────────────────────────────────────────────────
function q(sel) {
  return barEl()?.querySelector(sel) || null;
}

function setBodyPad(bar) {
  const on = !bar.hidden;
  document.body.classList.toggle('has-live-audio', on);
  document.body.style.setProperty('--live-bar-h', on ? `${bar.offsetHeight}px` : '0px');
}

function renderBar() {
  const bar = barEl();
  if (!bar) return;
  const s = L;
  if (!s) {
    if (notice) {
      bar.hidden = false;
      bar.className = 'la-bar la-ended';
      bar.innerHTML =
        `<div class="la-row"><span class="la-pill la-err">LISTEN LIVE</span>` +
        `<span class="la-notice-text">${esc(notice.text)}</span>` +
        `<button type="button" class="la-btn la-stop" data-la-act="dismiss" aria-label="Dismiss notice">Dismiss ×</button></div>`;
      bar.querySelector('[data-la-act="dismiss"]').onclick = () => stopLiveAudio();
    } else {
      bar.hidden = true;
      bar.innerHTML = '';
    }
    setBodyPad(bar);
    return;
  }
  const o = s.o;
  const opt = (v, label, cur) => `<option value="${esc(v)}"${String(v) === String(cur) ? ' selected' : ''}>${esc(label)}</option>`;
  bar.hidden = false;
  bar.className = 'la-bar';
  bar.setAttribute('role', 'region');
  bar.setAttribute('aria-label', 'Live audio monitor');
  bar.innerHTML =
    `<div class="la-row la-main">` +
      `<span class="la-dot${s.started ? ' on' : ''}" aria-hidden="true"></span>` +
      `<span class="la-rx mono" title="Receiver">${esc(o.receiverId)}</span>` +
      `<span class="la-freq mono" data-la="freq">${esc(fmtMHz(o.freqHz, 4))}</span>` +
      (o.label ? `<span class="la-label" title="${esc(o.label)}">${esc(o.label)}</span>` : '') +
      `<span data-la="span">${s.started ? spanPillHtml(s.meter) : spanPillHtml(null)}</span>` +
      `<span class="la-meter" title="Relative S-meter: S1 sits at the local noise floor, not calibrated dBm">` +
        `<span class="la-track"><span class="la-fill" data-la="fill"></span><span class="la-sqmark" data-la="sqmark"></span></span>` +
        `<span class="la-sread mono" data-la="sread">— (rel)</span>` +
        `<span class="la-dbfs mono" data-la="dbfs">— dBFS · SNR — dB</span>` +
      `</span>` +
      `<span class="la-pill la-sql" data-la="sql">SQL —</span>` +
      `<span class="la-pill la-pl" data-la="pl" hidden></span>` +
    `</div>` +
    `<div class="la-row la-ctl">` +
      `<span class="la-field"><span>Mode</span><span class="la-modes" role="radiogroup" aria-label="Demodulator mode" data-la="mode">` +
        LIVE_MODES.map(m => modeBtnHtml(m, o.mode)).join('') +
      `</span></span>` +
      `<label class="la-field"><span>IF BW</span><select data-la="bw" aria-label="IF bandwidth" data-choices="${esc(bwChoicesHz(o.mode).join(','))}">` +
        bwOptionsHtml(o.mode, o.bwHz, opt) +
      `</select></label>` +
      `<label class="la-field la-sq"><span>SQL</span>` +
        `<input type="range" min="-5" max="30" step="0.5" value="${esc(o.squelchSnrDb)}" data-la="sq" aria-label="Squelch SNR threshold in dB">` +
        `<output class="mono" data-la="sqval">${esc(fmtNum(o.squelchSnrDb, 1))} dB</output></label>` +
      `<button type="button" class="la-btn${o.squelchOpen ? ' on' : ''}" data-la="open" aria-pressed="${o.squelchOpen}" title="Bypass squelch">Open</button>` +
      `<button type="button" class="la-btn${o.deemphasis ? ' on' : ''}" data-la="deemph" aria-pressed="${o.deemphasis}" title="750 µs NFM de-emphasis"${o.mode === 'nfm' ? '' : ' hidden'}>750 µs De-emph</button>` +
      `<label class="la-field la-vol"><span>Vol</span>` +
        `<input type="range" min="0" max="100" step="1" value="${Math.round(prefs.volume * 100)}" data-la="vol" aria-label="Volume"></label>` +
      `<button type="button" class="la-btn${prefs.muted ? ' on' : ''}" data-la="mute" aria-pressed="${prefs.muted}">${prefs.muted ? 'Muted' : 'Mute'}</button>` +
      `<button type="button" class="la-btn la-stop" data-la="stop">Stop ×</button>` +
    `</div>` +
    `<div class="la-row la-notice" data-la="notice" hidden></div>`;
  bindControls(s);
  updateMeter(s);
  updateNotice(s);
  setBodyPad(bar);
}

const bwLabel = hz => (hz < 1e3 ? `${hz} Hz` : hz >= 1e5 ? `${hz / 1e3} kHz` : `${parseFloat((hz / 1e3).toFixed(1))} kHz`);

function bwOptionsHtml(mode, bwHz, opt) {
  const cur = snapBw(bwHz, mode);
  return bwChoicesHz(mode).map(b => opt(b, bwLabel(b), cur)).join('');
}

function modeBtnHtml(m, cur) {
  const on = m === cur;
  return `<button type="button" class="la-mode${on ? ' on' : ''}" role="radio" aria-checked="${on}" data-la-mode="${esc(m)}">${esc(m.toUpperCase())}</button>`;
}

function bindControls(s) {
  const o = s.o;
  q('[data-la="mode"]').onclick = ev => {
    const btn = ev.target.closest('[data-la-mode]');
    if (!btn) return;
    const mode = LIVE_MODES.includes(btn.dataset.laMode) ? btn.dataset.laMode : 'nfm';
    if (mode === o.mode) return;
    o.mode = mode;
    o.bwHz = defaultBwHz(mode);
    const patch = { mode, bw_hz: o.bwHz };
    if (mode === 'nfm') {
      o.deemphasis = o.nfmDeemphasis;
      patch.deemphasis = o.deemphasis;
    }
    syncControls(s);
    sendTune(s, patch);
  };
  q('[data-la="bw"]').onchange = ev => {
    o.bwHz = snapBw(ev.target.value, o.mode);
    sendTune(s, { bw_hz: o.bwHz });
  };
  q('[data-la="sq"]').oninput = ev => {
    const v = Math.max(-5, Math.min(30, Number(ev.target.value)));
    if (!Number.isFinite(v)) return;
    o.squelchSnrDb = v;
    q('[data-la="sqval"]').textContent = `${fmtNum(v, 1)} dB`;
    updateMeter(s);
    sendTune(s, { squelch_snr_db: v }, false);
  };
  const toggle = (key, field, wire) => {
    const btn = q(`[data-la="${key}"]`);
    btn.onclick = () => {
      o[field] = !o[field];
      btn.classList.toggle('on', o[field]);
      btn.setAttribute('aria-pressed', String(o[field]));
      if (field === 'deemphasis') o.nfmDeemphasis = o.deemphasis;
      sendTune(s, { [wire]: o[field] });
    };
  };
  toggle('open', 'squelchOpen', 'squelch_open');
  toggle('deemph', 'deemphasis', 'deemphasis');
  q('[data-la="vol"]').oninput = ev => {
    const v = Number(ev.target.value) / 100;
    if (!Number.isFinite(v)) return;
    prefs.volume = Math.max(0, Math.min(1, v));
    applyGain();
  };
  const mute = q('[data-la="mute"]');
  mute.onclick = () => {
    prefs.muted = !prefs.muted;
    mute.classList.toggle('on', prefs.muted);
    mute.setAttribute('aria-pressed', String(prefs.muted));
    mute.textContent = prefs.muted ? 'Muted' : 'Mute';
    applyGain();
  };
  q('[data-la="stop"]').onclick = () => stopLiveAudio();
}

// Pushes s.o into the existing controls without re-rendering, so a slider mid-drag keeps focus.
function syncControls(s) {
  const o = s.o;
  const mode = q('[data-la="mode"]');
  if (!mode) return;
  mode.querySelectorAll('[data-la-mode]').forEach(b => {
    const on = b.dataset.laMode === o.mode;
    b.classList.toggle('on', on);
    b.setAttribute('aria-checked', String(on));
  });
  const opt = (v, label, cur) => `<option value="${esc(v)}"${String(v) === String(cur) ? ' selected' : ''}>${esc(label)}</option>`;
  const bw = q('[data-la="bw"]');
  const choices = bwChoicesHz(o.mode).join(',');
  if (bw.dataset.choices !== choices) {
    bw.innerHTML = bwOptionsHtml(o.mode, o.bwHz, opt);
    bw.dataset.choices = choices;
  }
  const bwVal = String(snapBw(o.bwHz, o.mode));
  if (bw.value !== bwVal) bw.value = bwVal;
  const sq = q('[data-la="sq"]');
  if (typeof document === 'undefined' || document.activeElement !== sq) sq.value = String(o.squelchSnrDb);
  q('[data-la="sqval"]').textContent = `${fmtNum(o.squelchSnrDb, 1)} dB`;
  for (const [key, on] of [['open', o.squelchOpen], ['deemph', o.deemphasis]]) {
    const btn = q(`[data-la="${key}"]`);
    btn.classList.toggle('on', !!on);
    btn.setAttribute('aria-pressed', String(!!on));
  }
  q('[data-la="deemph"]').hidden = o.mode !== 'nfm';
  q('[data-la="freq"]').textContent = fmtMHz(o.freqHz, 4);
  updateMeter(s);
}

function updateMeter(s) {
  const m = s.meter;
  const fill = q('[data-la="fill"]');
  if (!fill) return;
  const sq = q('[data-la="sqmark"]');
  sq.style.left = `${Math.max(0, Math.min(100, (s.o.squelchSnrDb / METER_SPAN_DB) * 100))}%`;
  sq.hidden = s.o.squelchOpen;
  if (!m) return;
  const span = q('[data-la="span"]');
  span.innerHTML = spanPillHtml(m);
  const sm = relativeSMeter(m.level_dbfs, m.noise_floor_dbfs);
  const pct = meterFillPct(m.level_dbfs, m.noise_floor_dbfs);
  fill.style.width = `${pct.toFixed(1)}%`;
  fill.classList.toggle('over', sm.sUnits >= 9);
  fill.classList.toggle('dim', !m.in_span);
  q('[data-la="sread"]').textContent = sm.label;
  q('[data-la="dbfs"]').textContent = `${fmtNum(m.level_dbfs, 1)} dBFS · SNR ${fmtNum(m.snr_db, 1)} dB`;
  const sql = q('[data-la="sql"]');
  sql.textContent = m.squelch_open ? 'SQL OPEN' : 'SQL CLOSED';
  sql.classList.toggle('la-sql-open', !!m.squelch_open);
  const pl = q('[data-la="pl"]');
  const ctcss = Number(m.ctcss_hz);
  if (m.ctcss_hz != null && Number.isFinite(ctcss) && ctcss > 0) {
    pl.hidden = false;
    pl.textContent = `PL ${ctcss.toFixed(1)} Hz`;
    pl.title = ctcssTitle(m);
  } else {
    pl.hidden = true;
  }
  if (Number(m.freq_hz) > 0 && Number(m.freq_hz) !== s.o.freqHz) {
    s.o.freqHz = Number(m.freq_hz);
    q('[data-la="freq"]').textContent = fmtMHz(s.o.freqHz, 4);
  }
}

function updateNotice(s) {
  const el = q('[data-la="notice"]');
  if (!el) return;
  el.hidden = !s.tuneError;
  el.textContent = s.tuneError ? `Tune rejected: ${s.tuneError}` : '';
  const bar = barEl();
  if (bar) setBodyPad(bar);
}
