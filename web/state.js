import { normalizeSource, normalizeBand } from './api.js';

export const RANGES = [
  { key: '15m', mins: 15 },
  { key: '1h', mins: 60 },
  { key: '6h', mins: 360 },
  { key: '24h', mins: 1440 },
  { key: '7d', mins: 10080 },
];

export const MODES = [
  { key: 'sightings', title: 'Sightings', el: '#observer' },
  { key: 'map', title: 'Map', el: '#map-view' },
  { key: 'spectrum', title: 'Spectrum', el: '#spectrum-view' },
  { key: 'stations', title: 'Stations & Directory', el: '#stations-view' },
  { key: 'fleet', title: 'Missions & Fleet', el: '#fleet' },
];
export const MODE_SIGHTINGS = 0;
export const MODE_MAP = 1;
export const MODE_SPECTRUM = 2;
export const MODE_STATIONS = 3;
export const MODE_FLEET = 4;

export const KINDS = [
  { key: '', label: 'All' },
  { key: 'episode', label: 'Episodes' },
  { key: 'flight', label: 'Flights' },
  { key: 'conversation', label: 'Conversations' },
  { key: 'triage', label: 'Triage' },
  { key: 'telemetry', label: 'Telemetry' },
  { key: 'aprs', label: 'APRS' },
  { key: 'weak_signal', label: 'FT8 / WSPR' },
];

export const KIND_LABELS = {
  episode: 'Episode',
  flight: 'Flight',
  conversation: 'Conversation',
  triage: 'Triage',
  telemetry: 'Telemetry',
  aprs: 'APRS',
  weak_signal: 'FT8 / WSPR',
};

export const HEATMAP_LAYERS = ['p95', 'p50', 'max', 'occ'];
export const FREQ_FILTER_TOL_HZ = 25_000;

// Backend windows are checked in ms against an exact 24h cap; stay clear of it.
export const MAX_TRACK_WINDOW_MINS = 23 * 60 + 50;
export const MAX_ADSB_TRACK_WINDOW_MS = MAX_TRACK_WINDOW_MINS * 60_000;
export const MAX_HEATMAP_WINDOW_MS = 7 * 24 * 3600_000 - 60_000;
export const MAX_COVERAGE_WINDOW_MS = 14 * 24 * 3600_000 - 60_000;

export const state = {
  mode: MODE_SIGHTINGS,
  rangeKey: '1h',
  kindFilter: '',
  bandFilter: '',
  receiverFilter: '',
  bundleFilter: '',
  fromIso: '',
  toIso: '',
  source: 'physical', // 'physical' | 'virtual' | 'replay' | 'all'
  q: '',
  freqHz: null, // spectrum → sightings proximity filter (±FREQ_FILTER_TOL_HZ)
  loadedQuery: '',
  brush: null, // [startMs, endMs] | null
  isBrushing: false,
  histBaseMs: Date.now() - 3600_000,
  histSpanMs: 3600_000,
  sightings: [],
  unfilteredSightings: [],
  sightingsReqSeq: 0,
  sightingsError: null,
  selectedId: null,
  pendingDeepLinkId: null,
  renderedDetailId: null,
  detailCache: new Map(), // id -> { data, fetchedAt }
  detailReqSeq: 0,
  fleet: null,
  fleetLoadedOnce: false,
  directory: [],
  directoryResponse: null,
  audit: [],
  fleetDigest: '',
  heatmapBand: 'all',
  heatmapLayer: 'p95',
  fleetView: 'map', // 'map' | 'list'
  topoFocus: null, // { kind: 'sdr'|'mission', id: string } | null
  topoObserver: null,
  waveObserver: null,
  sse: null,
  sseHadError: false,
  sseBackoffMs: 2000,
  sseState: 'connecting',
  audio: null,
  audioCleanup: null,
  visibleIds: [],
  coverage: null,
  coverageKey: '',
  dossier: null, // { callsign, freqHz, emitterId } | null — Stations & Directory split pane target
};

// ── Tiny event bus + cross-tab action registry (filled in by app.js) ─────
const listeners = new Map();

export function on(evt, fn) {
  if (!listeners.has(evt)) listeners.set(evt, new Set());
  listeners.get(evt).add(fn);
  return () => listeners.get(evt)?.delete(fn);
}

export function emit(evt, payload) {
  for (const fn of listeners.get(evt) || []) {
    try {
      fn(payload);
    } catch (err) {
      console.warn(`listener for ${evt} failed:`, err);
    }
  }
}

export const actions = {
  switchTab: () => {},
  openOnMap: () => {},
  jumpToSpectrum: () => {},
  filterSightings: () => {},
  searchSightings: () => {},
  jumpToSighting: () => {},
  openStationDossier: () => {},
  inspectSpectrum: () => {},
  focusMapPoint: () => {},
  startLiveAudio: () => false,
  stopLiveAudio: () => {},
};

// Callsigns are looked up, never rendered raw; keep only ULS-legal characters.
export function cleanCallsign(raw) {
  return String(raw ?? '').toUpperCase().replace(/[^A-Z0-9/]/g, '').slice(0, 12);
}

export function normalizeDossierTarget(t = {}) {
  const callsign = cleanCallsign(t.callsign);
  const hz = Math.round(Number(t.freqHz));
  const freqHz = Number.isFinite(hz) && hz > 0 ? hz : null;
  const emitterId = String(t.emitterId ?? '').replace(/[^A-Za-z0-9._:-]/g, '').slice(0, 64);
  if (!callsign && !freqHz && !emitterId) return null;
  return { callsign, freqHz, emitterId };
}

// ── Window helpers ───────────────────────────────────────────────────────
export function rangeMins() {
  return (RANGES.find(r => r.key === state.rangeKey) || RANGES[1]).mins;
}

// Explicit UTC window for the global time controls, optionally clamped to maxHours by
// moving `from` forward (the newest data stays in view).
export function getWindowIso(maxHours = null) {
  const nowMs = Date.now();
  let fromMs;
  let toMs;
  const f = state.fromIso ? Date.parse(state.fromIso) : NaN;
  if (Number.isFinite(f)) {
    const t = state.toIso ? Date.parse(state.toIso) : NaN;
    fromMs = f;
    toMs = Number.isFinite(t) && t > f ? t : Math.max(nowMs, f + 60_000);
  } else {
    toMs = nowMs;
    fromMs = nowMs - rangeMins() * 60_000;
  }
  if (Number.isFinite(maxHours) && maxHours > 0) {
    fromMs = Math.max(fromMs, toMs - maxHours * 3600_000);
  }
  return { fromMs, toMs, fromIso: new Date(fromMs).toISOString(), toIso: new Date(toMs).toISOString() };
}

// ── Source provenance helpers (depend on cached fleet metadata) ─────────
export function isVirtualReceiver(rxId) {
  if (!rxId) return false;
  if (state.fleet && Array.isArray(state.fleet.receivers)) {
    const found = state.fleet.receivers.find(r => r.receiver_id === rxId);
    if (found) return !!found.is_virtual;
  }
  const low = String(rxId).toLowerCase();
  return low.includes('-sim-') || low.includes('virtual');
}

export function sightingIsVirtual(s) {
  if (s?.receiver_id) return isVirtualReceiver(s.receiver_id);
  const rxs = state.fleet?.receivers || [];
  return rxs.length > 0 && rxs.every(r => r.is_virtual);
}

// Prefer backend-persisted `source` field first; fall back to receiver heuristic only when absent.
export function recordSource(item) {
  const explicit = normalizeSource(item?.source);
  if (explicit && explicit !== 'all') return explicit;
  return sightingIsVirtual(item) ? 'virtual' : 'physical';
}

export function matchesSource(item) {
  if (state.source === 'all') return true;
  return recordSource(item) === state.source;
}

// ── Shared single-clip audio ─────────────────────────────────────────────
export function stopAudio() {
  const cleanup = state.audioCleanup;
  state.audioCleanup = null;
  if (state.audio) {
    try {
      state.audio.pause();
      state.audio.removeAttribute('src');
      state.audio.load();
    } catch (_) {}
    state.audio = null;
  }
  if (typeof cleanup === 'function') {
    try { cleanup(); } catch (_) {}
  }
}

export function isAudioPlaying() {
  return !!(state.audio && !state.audio.paused && !state.audio.ended);
}

// Recorded clips and Listen Live share the speaker: starting a clip ends the live tap.
export function setActiveAudio(audio, cleanup) {
  actions.stopLiveAudio();
  if (state.audio && state.audio !== audio) stopAudio();
  state.audio = audio;
  state.audioCleanup = cleanup || null;
}

// ── URL sync ─────────────────────────────────────────────────────────────
const LEGACY_VIEWS = {
  sightings: MODE_SIGHTINGS,
  take: MODE_SIGHTINGS,
  adsb: MODE_SIGHTINGS,
  map: MODE_MAP,
  spectrum: MODE_SPECTRUM,
  waterfall: MODE_SPECTRUM,
  heatmap: MODE_SPECTRUM,
  stations: MODE_STATIONS,
  directory: MODE_STATIONS,
  repeaters: MODE_STATIONS,
  fcc: MODE_STATIONS,
  dossier: MODE_STATIONS,
  rfi: MODE_STATIONS,
  fleet: MODE_FLEET,
  missions: MODE_FLEET,
};

export const KIND_PARAM_MAP = {
  episode: 'episode',
  adsb_anomaly: 'episode',
  flight: 'flight',
  adsb: 'flight',
  conversation: 'conversation',
  voice: 'conversation',
  triage: 'triage',
  capture: 'triage',
  telemetry: 'telemetry',
  ism: 'telemetry',
  rds: 'telemetry',
  packet: 'telemetry',
  aprs: 'aprs',
  weak_signal: 'weak_signal',
  ft8: 'weak_signal',
  ft4: 'weak_signal',
  wspr: 'weak_signal',
};

export function applyUrlParams() {
  const qs = new URLSearchParams(window.location.search || '');
  const view = (qs.get('view') || '').trim().toLowerCase();
  if (view in LEGACY_VIEWS) state.mode = LEGACY_VIEWS[view];
  if (view === 'adsb') state.kindFilter = 'flight';

  const kindParam = (qs.get('kind') || '').trim().toLowerCase();
  if (KIND_PARAM_MAP[kindParam]) state.kindFilter = KIND_PARAM_MAP[kindParam];

  const band = (qs.get('band') || '').trim();
  if (band && band !== 'all') {
    state.bandFilter = band;
    state.heatmapBand = normalizeBand(band) || band;
  }
  const receiverId = (qs.get('receiver_id') || '').trim();
  if (receiverId) state.receiverFilter = receiverId;
  const bundleId = (qs.get('reflex_bundle_id') || '').trim();
  if (bundleId) state.bundleFilter = bundleId;

  // Explicit ?source= always wins; deep links to a bundle or virtual receiver default to 'all'.
  const srcParam = normalizeSource(qs.get('source'));
  if (srcParam) {
    state.source = srcParam;
  } else if (bundleId || (receiverId && isVirtualReceiver(receiverId))) {
    state.source = 'all';
  }

  const q = (qs.get('q') || qs.get('callsign') || '').trim();
  if (q) state.q = q;

  const rangeParam = (qs.get('range') || '').trim();
  if (RANGES.some(r => r.key === rangeParam)) state.rangeKey = rangeParam;

  const fromRaw = (qs.get('from') || '').trim();
  const toRaw = (qs.get('to') || '').trim();
  const fromMs = fromRaw ? Date.parse(fromRaw) : NaN;
  const toMs = toRaw ? Date.parse(toRaw) : NaN;
  if (Number.isFinite(fromMs)) {
    state.fromIso = new Date(fromMs).toISOString();
    if (Number.isFinite(toMs) && toMs > fromMs) state.toIso = new Date(toMs).toISOString();
    const ageMins = Math.max(1, (Date.now() - fromMs) / 60000);
    const fit = RANGES.find(r => r.mins >= ageMins) || RANGES[RANGES.length - 1];
    state.rangeKey = fit.key;
  }

  state.dossier = normalizeDossierTarget({
    callsign: qs.get('station'),
    freqHz: qs.get('station_freq'),
    emitterId: qs.get('emitter'),
  });
  if (state.dossier && !view) state.mode = MODE_STATIONS;

  const sighting = (qs.get('sighting') || '').trim();
  if (/^[0-9a-f-]{36}$/i.test(sighting)) {
    state.pendingDeepLinkId = sighting.toLowerCase();
    state.selectedId = state.pendingDeepLinkId;
  }
}

let urlTimer = null;

export function syncUrl() {
  clearTimeout(urlTimer);
  urlTimer = setTimeout(() => {
    const qs = new URLSearchParams();
    qs.set('view', MODES[state.mode]?.key || 'sightings');
    // Bundle/receiver deep links default to source=all on load, so physical must stay explicit.
    if (state.source !== 'physical' || state.bundleFilter || state.receiverFilter) qs.set('source', state.source);
    if (state.fromIso) {
      qs.set('from', state.fromIso);
      if (state.toIso) qs.set('to', state.toIso);
    } else if (state.rangeKey !== '1h') {
      qs.set('range', state.rangeKey);
    }
    if (state.kindFilter) qs.set('kind', state.kindFilter);
    if (state.bandFilter) qs.set('band', state.bandFilter);
    if (state.receiverFilter) qs.set('receiver_id', state.receiverFilter);
    if (state.bundleFilter) qs.set('reflex_bundle_id', state.bundleFilter);
    if (state.q) qs.set('q', state.q);
    if (state.mode === MODE_SIGHTINGS && state.selectedId) qs.set('sighting', state.selectedId);
    if (state.mode === MODE_STATIONS && state.dossier) {
      if (state.dossier.callsign) qs.set('station', state.dossier.callsign);
      if (state.dossier.freqHz) qs.set('station_freq', String(state.dossier.freqHz));
      if (state.dossier.emitterId) qs.set('emitter', state.dossier.emitterId);
    }
    const next = `${window.location.pathname}?${qs.toString()}`;
    if (next !== `${window.location.pathname}${window.location.search}`) {
      try {
        window.history.replaceState(null, '', next);
      } catch (_) {}
    }
  }, 120);
}
