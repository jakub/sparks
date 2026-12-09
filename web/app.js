import { $, $$, esc, fetchJson, fmtMHz, fmtClock, fmtClockSec, fmtDur, normalizeSource, normalizeBand } from './api.js';
import {
  state, MODES, RANGES, MODE_SIGHTINGS, MODE_MAP, MODE_SPECTRUM, MODE_STATIONS, MODE_FLEET, actions, on, getWindowIso,
  rangeMins, applyUrlParams, syncUrl, isAudioPlaying, normalizeDossierTarget,
} from './state.js';
import { loadFleet, renderFleet, redrawTopoWires, teardownFleet } from './fleet.js';
import {
  initTimelineEvents, loadSightings, loadSightingDetail, renderHist, renderTimeline, renderKindFilters, pickSighting,
  jumpToSighting, onSightingsShown, onSightingsHidden, loadCoverage,
} from './timeline.js';
import {
  initMapTab, showMapTab, hideMapTab, refreshMapIfVisible, onMapWindowChanged, openOnMap, handleMapKey, invalidateMapOverlays,
  focusMapPoint,
} from './map.js';
import { renderSpectrumTab, refreshSpectrumIfVisible, destroySpectrum, queueSpectrumJump } from './spectrum.js';
import {
  renderStationsTab, teardownStations, refreshStationsIfVisible, showStationDossier, setStationsQuery,
} from './stations.js';
import { startLiveAudio, stopLiveAudio, findCoveringReceiver } from './live_audio.js';

const spectrumEl = () => $('#spectrum-view');
const stationsEl = () => $('#stations-view');

function spectrumCtx() {
  const w = getWindowIso();
  return {
    state: {
      source: state.source,
      rangeMins: rangeMins(),
      windowFromIso: w.fromIso,
      windowToIso: w.toIso,
      heatmapBand: state.heatmapBand,
      heatmapLayer: state.heatmapLayer,
      directory: state.directoryResponse,
      fleet: state.fleet,
    },
    api: { fetchJson, esc, fmtMHz, fmtClock, fmtClockSec, fmtDur },
    setHeatmapBand: band => {
      state.heatmapBand = band || 'all';
    },
    setHeatmapLayer: layer => {
      state.heatmapLayer = layer || 'p95';
    },
    onFilterSightings: (freqHz, band) => actions.filterSightings(freqHz, band),
    findCoveringReceiver: (freqHz, opts = {}) => findCoveringReceiver(freqHz, state.fleet, { ...opts, source: state.source }),
    onListenLive: opts => actions.startLiveAudio(opts),
  };
}

// ── Tabs ─────────────────────────────────────────────────────────────────
function leaveTab(mode) {
  if (mode === MODE_SIGHTINGS) onSightingsHidden();
  else if (mode === MODE_MAP) hideMapTab();
  else if (mode === MODE_SPECTRUM) destroySpectrum();
  else if (mode === MODE_STATIONS) teardownStations();
  else if (mode === MODE_FLEET) teardownFleet();
}

function enterTab() {
  if (state.mode === MODE_SIGHTINGS) onSightingsShown();
  else if (state.mode === MODE_MAP) showMapTab();
  else if (state.mode === MODE_SPECTRUM) renderSpectrumTab(spectrumEl(), spectrumCtx());
  else if (state.mode === MODE_STATIONS) renderStationsTab(stationsEl());
  else if (state.mode === MODE_FLEET) {
    state.fleetDigest = '';
    renderFleet();
  }
}

function switchTab(mode) {
  if (!MODES[mode]) return;
  if (mode === state.mode) {
    renderControls();
    return;
  }
  const prev = state.mode;
  state.mode = mode;
  leaveTab(prev);
  renderControls();
  enterTab();
}

// ── Header controls ──────────────────────────────────────────────────────
function renderControls() {
  $$('nav button').forEach(b => {
    const on = Number(b.dataset.mode) === state.mode;
    b.classList.toggle('on', on);
    b.setAttribute('aria-selected', String(on));
    b.tabIndex = on ? 0 : -1;
  });
  $$('#source-filter button').forEach(b => {
    const on = b.dataset.source === state.source;
    b.classList.toggle('on', on);
    b.setAttribute('aria-pressed', String(on));
  });
  MODES.forEach((m, i) => {
    const el = $(m.el);
    if (el) el.hidden = i !== state.mode;
  });
  document.body.dataset.view = MODES[state.mode].key;
  $('#page-title').textContent = MODES[state.mode].title;

  $('#ranges').innerHTML = RANGES.map(
    r => `<button type="button" class="${!state.fromIso && state.rangeKey === r.key ? 'on' : ''}" data-range="${r.key}">${r.key}</button>`
  ).join('');
  $$('#ranges button').forEach(b => {
    b.onclick = () => {
      state.rangeKey = b.dataset.range;
      state.fromIso = '';
      state.toIso = '';
      state.bundleFilter = '';
      state.brush = null;
      state.unfilteredSightings = [];
      renderControls();
      loadSightings();
      onGlobalWindowChanged();
    };
  });
  renderKindFilters();
  updateMastheadStamp();
  syncUrl();
}

function onGlobalWindowChanged() {
  onMapWindowChanged();
  if (state.mode === MODE_SPECTRUM) refreshSpectrumIfVisible(spectrumEl(), spectrumCtx());
  else if (state.mode === MODE_STATIONS) refreshStationsIfVisible({ rfi: true, force: true, dossier: true });
}

function updateMastheadStamp() {
  const site = $('#site-tag').textContent || 'PHX';
  const d = new Date();
  const dateStr = d.toLocaleDateString([], { day: '2-digit', month: 'short', year: 'numeric' });
  const rxList = state.fleet?.receivers || [];
  const physOnline = rxList.filter(r => r.connected && !r.is_virtual).length;
  const virtOnline = rxList.filter(r => r.connected && r.is_virtual).length;
  let rxNote = 'connecting';
  if (rxList.length) {
    rxNote = virtOnline > 0 ? `${physOnline} hw + ${virtOnline} sim online` : `${physOnline}/${rxList.length} rx online`;
  }
  $('#masthead-stamp').textContent = `${site}  /  ${dateStr}  /  ${rxNote}`;
}

// ── Cross-tab actions ────────────────────────────────────────────────────
// Frequency proximity is a client-side filter (state.freqHz), so nothing written after the
// fetch can clobber a search the user types while it is in flight.
function filterSightings(freqHz, band) {
  const hz = Number(freqHz);
  state.freqHz = Number.isFinite(hz) && hz > 0 ? hz : null;
  state.bandFilter = band && band !== 'all' ? String(band) : '';
  state.kindFilter = '';
  state.brush = null;
  state.q = '';
  state.loadedQuery = '';
  state.unfilteredSightings = [];
  $('#search-input').value = '';
  switchTab(MODE_SIGHTINGS);
  syncUrl();
  return loadSightings();
}

function searchSightings(q) {
  state.q = String(q || '').trim();
  $('#search-input').value = state.q;
  switchTab(MODE_SIGHTINGS);
  renderTimeline(false);
  scheduleSearchLoad();
}

function jumpToSightingTab(id) {
  switchTab(MODE_SIGHTINGS);
  jumpToSighting(id);
}

function openStationDossier(target) {
  const t = normalizeDossierTarget(target);
  if (!t) return;
  state.dossier = t;
  if (state.mode === MODE_STATIONS) {
    showStationDossier();
    renderControls();
  } else {
    switchTab(MODE_STATIONS);
  }
}

function inspectSpectrum({ freqHz, band, receiverId } = {}) {
  const f = Number(freqHz);
  if (!Number.isFinite(f) || f <= 0) {
    switchTab(MODE_SPECTRUM);
    return;
  }
  queueSpectrumJump({ freqHz: Math.round(f), band: normalizeBand(band) || null, receiverId: receiverId || null });
  switchTab(MODE_SPECTRUM);
}

Object.assign(actions, {
  switchTab,
  openOnMap,
  jumpToSpectrum: () => switchTab(MODE_SPECTRUM),
  filterSightings,
  searchSightings,
  jumpToSighting: jumpToSightingTab,
  openStationDossier,
  inspectSpectrum,
  focusMapPoint,
  startLiveAudio,
  stopLiveAudio,
});

on('controls', () => renderControls());
on('fleet', ({ wasFirstFleet, changed }) => {
  updateMastheadStamp();
  // WEB-BUG-6: If sightings loaded before fleet metadata, re-render so virtual tags/counts are accurate.
  if (wasFirstFleet && state.mode === MODE_SIGHTINGS && state.sightings.length) {
    renderHist();
    renderTimeline(false);
  }
  if (changed) {
    refreshMapIfVisible({ tracks: false });
    if (state.mode === MODE_SPECTRUM) refreshSpectrumIfVisible(spectrumEl(), spectrumCtx());
    else if (state.mode === MODE_STATIONS) refreshStationsIfVisible({ directory: true });
  }
});

// ── SSE live stream with reconnect backoff ───────────────────────────────
let fleetTimer = null;
let sightingTimer = null;
let searchDebounceTimer = null;
let pendingSelectedRefresh = false;
let reconnectTimer = null;
let mapRefreshTimer = null;
let mapOverlayTimer = null;

function scheduleFleetRefresh(delayMs = 350) {
  if (fleetTimer) return;
  fleetTimer = setTimeout(() => {
    fleetTimer = null;
    loadFleet(false);
  }, delayMs);
}

function scheduleSightingRefresh(updatedId) {
  if (!updatedId || updatedId === state.selectedId) pendingSelectedRefresh = true;
  if (sightingTimer) return;
  sightingTimer = setTimeout(() => {
    sightingTimer = null;
    const refreshSelected = pendingSelectedRefresh;
    pendingSelectedRefresh = false;
    loadSightings();
    if (refreshSelected && state.mode === MODE_SIGHTINGS && state.selectedId && !isAudioPlaying()) {
      loadSightingDetail(state.selectedId, true);
    }
  }, 700);
}

function scheduleMapRefresh(opts) {
  if (state.mode !== MODE_MAP || mapRefreshTimer) return;
  mapRefreshTimer = setTimeout(() => {
    mapRefreshTimer = null;
    refreshMapIfVisible(opts);
  }, 5000);
}

// Directory pins, SNR and pulse highlights ride on /map/overlays; throttle so a burst of
// fleet hops costs one refetch per second.
function scheduleMapOverlayRefresh() {
  if (state.mode !== MODE_MAP) {
    invalidateMapOverlays();
    return;
  }
  if (mapOverlayTimer) return;
  mapOverlayTimer = setTimeout(() => {
    mapOverlayTimer = null;
    refreshMapIfVisible({ overlays: true, tracks: false });
  }, 1000);
}

function scheduleSearchLoad() {
  clearTimeout(searchDebounceTimer);
  searchDebounceTimer = setTimeout(() => loadSightings(), 260);
}

function setLiveState(kind, label) {
  state.sseState = kind;
  const dot = $('#live-dot');
  const txt = $('#live-text');
  if (!dot || !txt) return;
  dot.className = 'live-dot ' + (kind === 'ok' ? 'ok' : kind === 'err' ? 'err' : '');
  txt.textContent = label;
}

function scheduleSseReconnect() {
  clearTimeout(reconnectTimer);
  const delay = state.sseBackoffMs;
  state.sseBackoffMs = Math.min(15_000, state.sseBackoffMs * 2);
  reconnectTimer = setTimeout(() => connectSse(), delay);
}

function refreshAll() {
  state.detailCache.clear();
  loadFleet(true);
  loadSightings();
  loadCoverage(true);
  refreshMapIfVisible({ overlays: true });
  if (state.mode === MODE_SPECTRUM) refreshSpectrumIfVisible(spectrumEl(), spectrumCtx());
  else if (state.mode === MODE_STATIONS) refreshStationsIfVisible({ rfi: true, force: true, dossier: true });
}

function connectSse() {
  if (typeof EventSource === 'undefined') {
    setLiveState('ok', 'Poll 15s');
    return;
  }
  if (state.sse) {
    try { state.sse.close(); } catch (_) {}
    state.sse = null;
  }
  const es = new EventSource('/api/v1/stream');
  state.sse = es;

  es.onopen = () => {
    setLiveState('ok', 'Live SSE');
    state.sseBackoffMs = 2000;
    if (state.sseHadError) {
      state.sseHadError = false;
      refreshAll();
    }
  };
  es.onerror = () => {
    state.sseHadError = true;
    setLiveState('err', 'Reconnecting');
    if (es.readyState === EventSource.CLOSED) {
      es.close();
      state.sse = null;
      scheduleSseReconnect();
    }
  };
  es.addEventListener('fleet_changed', () => {
    scheduleFleetRefresh(300);
    scheduleMapOverlayRefresh();
  });
  es.addEventListener('directory_verified', () => {
    scheduleFleetRefresh(300);
    scheduleMapRefresh({ overlays: true, tracks: false });
  });
  es.addEventListener('audit_logged', () => scheduleFleetRefresh(400));
  es.addEventListener('resync', () => refreshAll());
  es.addEventListener('sighting_updated', ev => {
    let updatedId = null;
    try {
      const parsed = JSON.parse(ev.data);
      updatedId = parsed.sighting_id || null;
      if (updatedId) state.detailCache.delete(updatedId);
    } catch (_) {}
    scheduleSightingRefresh(updatedId);
    scheduleMapRefresh({ tracks: true });
  });
}

// ── Events & keyboard ────────────────────────────────────────────────────
function initEvents() {
  $$('nav button').forEach(b => {
    b.onclick = () => switchTab(Number(b.dataset.mode));
  });

  $$('#source-filter button').forEach(b => {
    b.onclick = () => {
      const next = normalizeSource(b.dataset.source);
      if (!next || next === state.source) return;
      state.source = next;
      state.unfilteredSightings = [];
      renderControls();
      loadSightings();
      loadCoverage(true);
      loadFleet(true);
      onGlobalWindowChanged();
    };
  });

  $('#search-input').oninput = e => {
    state.q = e.target.value.trim();
    syncUrl();
    if (state.mode === MODE_FLEET) {
      renderFleet();
      return;
    }
    if (state.mode === MODE_STATIONS) {
      setStationsQuery(state.q);
      return;
    }
    if (!state.q && state.unfilteredSightings.length) {
      state.sightings = state.unfilteredSightings;
      state.loadedQuery = '';
      if (state.mode === MODE_SIGHTINGS) renderHist();
    }
    if (state.mode === MODE_SIGHTINGS) renderTimeline(false);
    scheduleSearchLoad();
  };

  document.addEventListener('keydown', e => {
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    if (e.target.matches('input, textarea, select')) {
      if (e.key === 'Escape') e.target.blur();
      return;
    }
    if (e.target.closest?.('button') && (e.key === ' ' || e.key === 'Enter')) return;
    if (handleMapKey(e)) {
      e.preventDefault();
      return;
    }
    if (e.key === '/') {
      e.preventDefault();
      $('#search-input').focus();
      return;
    }
    if (e.key >= '1' && e.key <= '5') {
      e.preventDefault();
      switchTab(Number(e.key) - 1);
      return;
    }
    if (state.mode === MODE_SIGHTINGS && state.visibleIds.length && (e.key === 'j' || e.key === 'k')) {
      e.preventDefault();
      const cur = state.visibleIds.indexOf(state.selectedId);
      const next = Math.max(0, Math.min(state.visibleIds.length - 1, cur + (e.key === 'j' ? 1 : -1)));
      pickSighting(state.visibleIds[next]);
    }
  });

  window.addEventListener('resize', () => redrawTopoWires());
}

// ── Bootstrap ────────────────────────────────────────────────────────────
applyUrlParams();
if (state.q) $('#search-input').value = state.q;
initTimelineEvents();
initMapTab();
renderControls();
initEvents();
if (state.mode !== MODE_SIGHTINGS) enterTab();

const deepLinkId = state.pendingDeepLinkId;
Promise.all([loadFleet(true), loadSightings({ preserveSelectedId: deepLinkId })]).then(() => {
  if (deepLinkId) {
    state.pendingDeepLinkId = null;
    if (!state.visibleIds.includes(deepLinkId)) jumpToSighting(deepLinkId);
  }
  connectSse();
});

setInterval(() => {
  loadFleet(false);
  if (state.mode === MODE_SIGHTINGS) {
    if (!state.brush && !state.isBrushing && !isAudioPlaying()) loadSightings();
  } else if (state.mode === MODE_MAP) {
    refreshMapIfVisible({ tracks: true });
  } else if (state.mode === MODE_SPECTRUM) {
    refreshSpectrumIfVisible(spectrumEl(), spectrumCtx());
  } else if (state.mode === MODE_STATIONS) {
    refreshStationsIfVisible({ rfi: true });
  }
}, 15_000);
