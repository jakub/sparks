import {
  $, $$, esc, fetchJson, fmtMHz, fmtClock, fmtClockSec, fmtDateClock, fmtDur, fmtAudioTime, fmtNum, fmtMode,
  minMax, isSafeArtifactUrl, envelopeTexts, aircraftCallsign, voiceTranscriptDisplay, findAudioUrl, findSpecUrl,
  sourceBadgeHtml, renderCompletenessBadge, renderTable, renderSection, INJECTION_RE, EMERGENCY_SQUAWKS,
} from './api.js';
import {
  state, KINDS, KIND_LABELS, RANGES, MODE_SIGHTINGS, MAX_HEATMAP_WINDOW_MS, MAX_COVERAGE_WINDOW_MS, FREQ_FILTER_TOL_HZ,
  rangeMins, recordSource, matchesSource, stopAudio, isAudioPlaying, setActiveAudio, actions, emit, syncUrl,
  cleanCallsign,
} from './state.js';
import { mountDetailMap, destroyDetailMap, resizeDetailMap } from './map.js';
import { drawPsdWaterfall, renderCoverageStrip } from './spectrum.js';
import { findCoveringReceiver } from './live_audio.js';
import {
  APRS_FREQ_HZ, digitalInfo, digitalPillsHtml, aprsInfo, aprsPillsHtml, aprsMetaLine, aprsPathHtml, weatherPillsHtml,
  untrustedCommentHtml, isAprsSighting, effectiveKind, isWeakSignalSighting, mergedWeakSignalInfo, weakSignalInfo,
  weakSignalPillsHtml, weakSignalMetaLine, weakSignalListenHtml, hfFrontendLabel, propBandColor,
} from './rf_meta.js';

const ICONS = {
  episode: '<circle cx="7" cy="7" r="4"/><circle cx="13" cy="13" r="4"/>',
  flight: '<path d="m10 2 2 6 6 4v2l-7-2v4l2 2-3-1-3 1 2-2v-4l-7 2v-2l6-4z"/>',
  conversation: '<path d="M2 10h2l2-5 3 11 3-13 3 10 2-3h2"/>',
  triage: '<path d="M2 16h16M3 13l4-2 3-8 3 8 4 2"/>',
  telemetry: '<path d="M3 16h14M5 13V9m4 4V5m4 8V7m4 6V3"/>',
  aprs: '<path d="M10 18V8M6 4a6 6 0 0 0 0 8m8-8a6 6 0 0 1 0 8"/><circle cx="10" cy="7" r="1.6"/>',
  weak_signal: '<path d="M2 15c3-9 13-9 16 0"/><path d="M6 15c2-4 6-4 8 0"/><circle cx="10" cy="15" r="1.4"/>',
};

const DETAIL_CACHE_MAX = 48;
const DETAIL_CACHE_TTL_MS = 30_000;
const WAVEFORM_CACHE_MAX = 128;
const WAVEFORM_BARS = 100;
const MAX_CONCURRENT_DECODES = 3;
const EPISODE_INITIAL_VOICE_LIMIT = 5;
const COVERAGE_REFRESH_MS = 30_000;

const isSightingsVisible = () => state.mode === MODE_SIGHTINGS;

// ── Detail cache ─────────────────────────────────────────────────────────
function cacheGet(id) {
  const entry = state.detailCache.get(id);
  if (!entry) return null;
  if (Date.now() - entry.fetchedAt > DETAIL_CACHE_TTL_MS) {
    state.detailCache.delete(id);
    return null;
  }
  return entry.data;
}

function cachePut(id, data) {
  if (state.detailCache.has(id)) state.detailCache.delete(id);
  state.detailCache.set(id, { data, fetchedAt: Date.now() });
  while (state.detailCache.size > DETAIL_CACHE_MAX) {
    state.detailCache.delete(state.detailCache.keys().next().value);
  }
}

export function disconnectWaveObserver() {
  if (state.waveObserver) {
    state.waveObserver.disconnect();
    state.waveObserver = null;
  }
}

function clearDetail(html) {
  stopAudio();
  disconnectWaveObserver();
  destroyDetailMap();
  state.renderedDetailId = null;
  $('#detail').innerHTML = html;
}

// ── Sighting classification ──────────────────────────────────────────────
function hasEmergencyOrQuarantine(s) {
  const sum = s.summary || {};
  if (sum.anomaly_kind === 'emergency_squawk') return true;
  if (Array.isArray(sum.anomalies) && sum.anomalies.some(a => a && a.kind === 'emergency_squawk')) return true;
  if (sum.latest_squawk && EMERGENCY_SQUAWKS.has(String(sum.latest_squawk))) return true;
  return envelopeTexts(s.untrusted_rf_content).some(t => INJECTION_RE.test(t));
}

function sightingSemanticClass(s) {
  if (hasEmergencyOrQuarantine(s)) return 'quarantined';
  if (s.kind === 'episode' || s.reflex_bundle_id) return 'episode';
  return 'routine';
}

// Decoded CTCSS (PL) tone from VoiceClipEvent metadata; null/absent must never read as 0 Hz.
function ctcssHz(meta) {
  const v = meta?.ctcss_hz;
  if (v === null || v === undefined || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) && n >= 60 && n <= 260 ? n : null;
}

function plBadge(meta) {
  const hz = ctcssHz(meta);
  if (hz == null) return '';
  const raw = meta?.ctcss_confidence;
  const conf = raw != null && raw !== '' && Number.isFinite(Number(raw)) ? Number(raw) : null;
  const title = `Decoded CTCSS tone${conf != null ? ` · confidence ${fmtNum(conf, 2)}` : ''}`;
  return `<span class="pl-badge" title="${esc(title)}">PL ${esc(hz.toFixed(1))} Hz</span>`;
}

function directoryMatch(freqHz, tolHz = 5_000) {
  const f = Number(freqHz);
  if (!Number.isFinite(f) || f <= 0) return null;
  let best = null;
  for (const ch of directoryChannels()) {
    const d = Math.abs(Number(ch.freq_hz) - f);
    if (d <= tolHz && (!best || d < Math.abs(Number(best.freq_hz) - f))) best = ch;
  }
  return best;
}

function dossierButton({ callsign = '', freqHz = null, label }) {
  const cs = cleanCallsign(callsign);
  const hz = Number(freqHz);
  const hzAttr = Number.isFinite(hz) && hz > 0 ? String(Math.round(hz)) : '';
  return `<button type="button" class="plainlink dossier-link" data-dossier-call="${esc(cs)}" data-dossier-freq="${hzAttr}">${esc(label || cs || 'Station dossier')}</button>`;
}

// RBDS callsigns are 4-letter broadcast calls (KJZZ); only digit-bearing amateur/GMRS calls are dossier callsigns.
function rdsCallsignHtml(rdsCallsign, freqHz) {
  const cs = cleanCallsign(rdsCallsign);
  if (!cs) return esc(rdsCallsign || '—');
  return /\d/.test(cs)
    ? dossierButton({ callsign: cs, freqHz, label: cs })
    : dossierButton({ freqHz, label: cs });
}

function stationLineHtml(freqHz, tones) {
  const ch = directoryMatch(freqHz);
  const parts = [];
  if (ch) {
    const cs = cleanCallsign(ch.callsign);
    parts.push(
      `<span class="sub">Directory</span> ` +
      (cs ? dossierButton({ callsign: cs, freqHz: ch.freq_hz, label: `${cs} ↗` }) + ' ' : '') +
      `<span class="sub">${esc([ch.label, ch.sponsor, ch.profile_name].filter(Boolean).join(' · ') || fmtMHz(ch.freq_hz))}</span>`
    );
  }
  if (tones.length) parts.push(tones.map(hz => `<span class="pl-badge">PL ${esc(hz.toFixed(1))} Hz</span>`).join(''));
  parts.push(dossierButton({ freqHz, label: 'Station dossier ↗' }));
  return `<div class="station-line">${parts.join('<span class="station-sep"></span>')}</div>`;
}

function sightingMetaLine(s) {
  const sum = s.summary || {};
  if (s.kind === 'episode') {
    const n = s.item_count || 0;
    const turns = sum.turns != null ? ` · ${fmtNum(sum.turns, 1)} turns` : '';
    return `${n} linked item${n === 1 ? '' : 's'}${turns}`;
  }
  if (s.kind === 'flight') {
    const cs = aircraftCallsign(s);
    const alt = sum.latest_alt_ft != null ? `${Number(sum.latest_alt_ft).toLocaleString()} ft` : null;
    const gs = sum.latest_gs_kt != null ? `${Math.round(sum.latest_gs_kt)} kt` : null;
    const pts = s.item_count ? `${s.item_count} pos` : null;
    return [cs || null, alt, gs, pts].filter(Boolean).join(' · ') || 'ADS-B track';
  }
  if (s.kind === 'conversation') {
    const freq = s.freq_hz ? fmtMHz(s.freq_hz) : s.band;
    const mode = fmtMode(sum.mode);
    const turnCount = sum.turn_count ?? s.item_count ?? 0;
    const turns = `${turnCount} turn${turnCount === 1 ? '' : 's'}`;
    if (hasEmergencyOrQuarantine(s)) return `Untrusted payload · ${turns}`;
    const pl = ctcssHz(sum);
    return [freq, mode, pl != null ? `PL ${pl.toFixed(1)} Hz` : null, turns].filter(Boolean).join(' · ');
  }
  if (s.kind === 'triage') {
    const stageMap = { iq_complete: 'IQ complete', coarse_pending: 'Coarse PSD', artifact_only: 'Artifact capture' };
    const stage = stageMap[sum.stage] || sum.stage || 'Triage';
    const mod = sum.modulation_hint || sum.iq_features?.modulation_hint || sum.coarse_triage?.modulation_hint || '';
    return [stage, mod].filter(Boolean).join(' · ');
  }
  if (isAprsSighting(s)) return aprsMetaLine(s);
  if (isWeakSignalSighting(s)) return weakSignalMetaLine(s);
  if (s.kind === 'telemetry') {
    const freq = s.freq_hz ? fmtMHz(s.freq_hz) : s.band;
    const dec = sum.decoder || 'decoder';
    return `${freq} · ${dec} · ${s.item_count} burst${s.item_count === 1 ? '' : 's'}`;
  }
  return `${s.band || 'RF'} · ${s.item_count || 0} items`;
}

// Rows are <button>s, so these pills stay phrasing content (no nested buttons or blocks).
function sightingRowPills(s) {
  if (hasEmergencyOrQuarantine(s)) return '';
  let html = digitalPillsHtml(digitalInfo(s));
  if (isAprsSighting(s)) html += aprsPillsHtml(aprsInfo(s), { inline: true });
  if (isWeakSignalSighting(s)) html += weakSignalPillsHtml(weakSignalInfo(s), { inline: true });
  return html;
}

// source is the record's own provenance: a replay sighting never binds a live tap, even under Source: All.
function liveListenHtml(freqHz, mode, label, source) {
  const f = Number(freqHz);
  if (!(f > 0)) return '';
  const cover = findCoveringReceiver(f, state.fleet, { mode, source: source || state.source });
  const txt = `Listen Live · ${fmtMHz(f, 3)}`;
  return cover
    ? `<button type="button" class="ll-btn" data-ll-freq="${esc(Math.round(f))}" data-ll-mode="${esc(mode)}" data-ll-rx="${esc(cover.receiverId)}" data-ll-label="${esc(label || '')}" title="${esc(`Passive tap on ${cover.receiverId} · never retunes`)}">${esc(txt)}</button>`
    : `<button type="button" class="ll-btn" disabled title="No connected receiver span covers this frequency (passive tap never retunes)">${esc(txt)}</button>`;
}

function mergedAprsInfo(s, obs) {
  const base = aprsInfo(s);
  for (const o of obs) {
    for (const [k, v] of Object.entries(aprsInfo(o))) {
      const empty = v == null || v === '' || (Array.isArray(v) && !v.length);
      if (!empty) base[k] = v;
    }
  }
  if (!base.receiverId) base.receiverId = s.receiver_id || '';
  return base;
}

// ── Data loading ─────────────────────────────────────────────────────────
export async function loadSightings(opts = {}) {
  const seq = ++state.sightingsReqSeq;
  const reqQ = state.q;
  try {
    const params = new URLSearchParams();
    params.set('source', state.source);
    if (state.fromIso) {
      params.set('from', state.fromIso);
      if (state.toIso) params.set('to', state.toIso);
    } else if (!state.bundleFilter) {
      params.set('since_minutes', String(rangeMins()));
    }
    if (state.bandFilter) params.set('band', state.bandFilter);
    if (state.receiverFilter) params.set('receiver_id', state.receiverFilter);
    if (state.bundleFilter) params.set('reflex_bundle_id', state.bundleFilter);
    if (reqQ) params.set('q', reqQ);
    params.set('limit', '500');

    const sRes = await fetchJson('/api/v1/sightings?' + params.toString());
    if (seq !== state.sightingsReqSeq) return;
    state.sightings = sRes.sightings || [];
    state.loadedQuery = reqQ;
    if (!reqQ) state.unfilteredSightings = state.sightings;
    state.sightingsError = null;
    emit('sightings', null);
    if (isSightingsVisible()) {
      renderHist();
      renderTimeline(false, opts.preserveSelectedId || null);
    }
    loadCoverage();
  } catch (err) {
    if (seq !== state.sightingsReqSeq) return;
    state.sightingsError = err.message || 'Could not reach /api/v1/sightings';
    if (isSightingsVisible()) {
      renderHist();
      renderTimeline(false, opts.preserveSelectedId || null);
    }
  }
}

export async function loadSightingDetail(id, force = false) {
  // Every call supersedes earlier fetches, cache hits included, so a slow failure for an older
  // selection can never clear a newer detail.
  const seq = ++state.detailReqSeq;
  if (!id) {
    clearDetail('<p class="empty">Select a sighting to inspect its evidence and timeline.</p>');
    return;
  }
  // Never yank the DOM out from under active audio playback on background refreshes.
  if (!force && id === state.renderedDetailId && isAudioPlaying()) return;
  const cached = !force ? cacheGet(id) : null;
  if (cached) {
    if (id !== state.renderedDetailId) renderDetail(cached);
    return;
  }
  try {
    const res = await fetchJson('/api/v1/sightings/' + encodeURIComponent(id));
    if (res.sighting) {
      cachePut(id, res.sighting);
      if (seq === state.detailReqSeq && state.selectedId === id && isSightingsVisible()) {
        if (id === state.renderedDetailId && isAudioPlaying()) return;
        renderDetail(res.sighting);
      }
    }
  } catch (err) {
    if (seq === state.detailReqSeq && state.selectedId === id && isSightingsVisible()) {
      clearDetail(`<p class="empty">Could not load sighting detail (${esc(err.message)}).</p>`);
    }
  }
}

// WEB-BUG-2: Jump to any linked sighting reliably even if currently excluded by filters or source.
export async function jumpToSighting(targetId) {
  if (!targetId) return;
  state.kindFilter = '';
  state.q = '';
  state.freqHz = null;
  state.loadedQuery = '';
  state.brush = null;
  const input = $('#search-input');
  if (input) input.value = '';

  const alreadyLoaded = filteredBaseSightings().some(s => s.id === targetId);
  if (alreadyLoaded) {
    state.selectedId = targetId;
    emit('controls', null);
    renderHist();
    renderTimeline(false, targetId);
    loadSightingDetail(targetId, false);
    document.querySelector(`#rows .row[data-id="${CSS.escape(targetId)}"]`)?.scrollIntoView({ block: 'nearest' });
    return;
  }

  // Clear restrictive server-side filters and load target detail directly first so renderTimeline never clobbers selectedId.
  state.bundleFilter = '';
  state.bandFilter = '';
  state.receiverFilter = '';
  state.fromIso = '';
  state.toIso = '';
  state.unfilteredSightings = [];
  state.selectedId = targetId;

  const seq = ++state.detailReqSeq;
  try {
    let detail = cacheGet(targetId);
    if (!detail) {
      const res = await fetchJson('/api/v1/sightings/' + encodeURIComponent(targetId));
      detail = res.sighting || null;
      if (detail) cachePut(targetId, detail);
    }
    if (seq !== state.detailReqSeq) return;
    if (detail?.sighting) {
      const target = detail.sighting;
      const targetSrc = recordSource(target);
      if (state.source !== 'all' && targetSrc !== state.source) state.source = 'all';
      const startMs = Date.parse(target.started_at);
      if (Number.isFinite(startMs)) {
        const ageMins = Math.max(1, (Date.now() - startMs) / 60000);
        if (ageMins > rangeMins()) {
          const fit = RANGES.find(r => r.mins >= ageMins);
          if (fit) {
            state.rangeKey = fit.key;
          } else {
            state.fromIso = new Date(startMs - 3600_000).toISOString();
            const endMs = Math.max(startMs, Date.parse(target.last_seen_at) || startMs);
            state.toIso = new Date(endMs + 3600_000).toISOString();
          }
        }
      }
      emit('controls', null);
      if (state.selectedId === targetId && isSightingsVisible()) renderDetail(detail);
      await loadSightings({ preserveSelectedId: targetId });
      document.querySelector(`#rows .row[data-id="${CSS.escape(targetId)}"]`)?.scrollIntoView({ block: 'nearest' });
    }
  } catch (err) {
    if (seq === state.detailReqSeq) {
      clearDetail(`<p class="empty">Could not load linked sighting (${esc(err.message)}).</p>`);
    }
  }
}

// ── Receiver coverage strip (same UTC axis as the histogram) ─────────────
let coverageFetchedAt = 0;
let coverageSeq = 0;
let coveragePaintKey = '';
let coverageVersion = 0;

export async function loadCoverage(force = false) {
  const fromMs = state.histBaseMs;
  const toMs = state.histBaseMs + state.histSpanMs;
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs <= fromMs) return;
  const key = `${state.source}|${Math.round(state.histSpanMs / 60_000)}|${state.fromIso}|${state.toIso}`;
  if (!force && key === state.coverageKey && Date.now() - coverageFetchedAt < COVERAGE_REFRESH_MS) return;
  const seq = ++coverageSeq;
  const clampedFrom = Math.max(fromMs, toMs - MAX_COVERAGE_WINDOW_MS);
  const qs = new URLSearchParams({
    from: new Date(clampedFrom).toISOString(),
    to: new Date(toMs).toISOString(),
    source: state.source,
  });
  try {
    const res = await fetchJson('/api/v1/coverage?' + qs.toString());
    if (seq !== coverageSeq) return;
    state.coverage = res;
  } catch (err) {
    if (seq !== coverageSeq) return;
    state.coverage = { error: err.message || 'coverage unavailable', receivers: [] };
  }
  state.coverageKey = key;
  coverageFetchedAt = Date.now();
  coverageVersion++;
  if (isSightingsVisible()) paintCoverageStrip();
}

function paintCoverageStrip() {
  const el = $('#coverage-strip');
  if (!el || !state.coverage) return;
  const fromMs = state.histBaseMs;
  const toMs = state.histBaseMs + state.histSpanMs;
  const paintKey = `${Math.round(fromMs / 1000)}|${Math.round(toMs / 1000)}|${coverageVersion}`;
  if (paintKey === coveragePaintKey) return;
  coveragePaintKey = paintKey;
  try {
    renderCoverageStrip(el, state.coverage, {
      fromMs,
      toMs,
      onClickJumpToSpectrum: arg => actions.jumpToSpectrum(arg),
    });
  } catch (err) {
    console.warn('coverage strip render failed:', err);
  }
}

// ── Active filters & histogram ───────────────────────────────────────────
function matchesFreq(s) {
  if (state.freqHz == null) return true;
  const f = Number(s.freq_hz);
  return Number.isFinite(f) && f > 0 && Math.abs(f - state.freqHz) <= FREQ_FILTER_TOL_HZ;
}

export function filteredBaseSightings() {
  return state.sightings.filter(s => matchesSource(s) && matchesFreq(s));
}

function hasAnyActiveFilter() {
  return !!(state.brush || state.fromIso || state.toIso || state.freqHz != null || state.bandFilter || state.receiverFilter || state.bundleFilter);
}

function renderActiveFilters() {
  const wrap = $('#active-filters');
  const resetBtn = $('#reset-brush');
  const chips = [];

  if (state.fromIso || state.toIso) {
    const a = state.fromIso ? fmtDateClock(state.fromIso) : '…';
    const b = state.toIso ? fmtDateClock(state.toIso) : 'now';
    chips.push({ key: 'window', label: 'Window', val: `${a} – ${b}` });
  }
  if (state.brush) {
    const sameDay = new Date(state.brush[0]).toDateString() === new Date(state.brush[1]).toDateString();
    const fmt = sameDay ? fmtClock : fmtDateClock;
    chips.push({ key: 'brush', label: 'Brush', val: `${fmt(state.brush[0])} – ${fmt(state.brush[1])}` });
  }
  if (state.freqHz != null) {
    chips.push({ key: 'freq', label: 'Freq', val: `~${(state.freqHz / 1e6).toFixed(3)} MHz ±${FREQ_FILTER_TOL_HZ / 1000} kHz` });
  }
  if (state.bandFilter) chips.push({ key: 'band', label: 'Band', val: state.bandFilter });
  if (state.receiverFilter) chips.push({ key: 'receiver', label: 'Receiver', val: state.receiverFilter });
  if (state.bundleFilter) chips.push({ key: 'bundle', label: 'Bundle', val: state.bundleFilter.slice(0, 8) + '…' });

  if (wrap) {
    wrap.hidden = !chips.length;
    wrap.innerHTML = chips
      .map(
        c =>
          `<button type="button" class="filter-chip" data-clear-filter="${esc(c.key)}" title="Remove filter">` +
            `<b>${esc(c.label)}:</b> ${esc(c.val)} <span>×</span>` +
          `</button>`
      )
      .join('');
    $$('#active-filters [data-clear-filter]').forEach(btn => {
      btn.onclick = () => clearSingleFilter(btn.dataset.clearFilter);
    });
  }

  if (resetBtn) {
    resetBtn.hidden = !hasAnyActiveFilter();
    const nonBrush = !!(state.fromIso || state.toIso || state.freqHz != null || state.bandFilter || state.receiverFilter || state.bundleFilter);
    resetBtn.textContent = nonBrush ? 'Clear filters ×' : 'Clear selection ×';
  }
}

function clearSingleFilter(key) {
  let needsReload = false;
  if (key === 'brush') {
    state.brush = null;
  } else if (key === 'window') {
    state.fromIso = '';
    state.toIso = '';
    state.brush = null;
    needsReload = true;
  } else if (key === 'freq') {
    state.freqHz = null;
  } else if (key === 'band') {
    state.bandFilter = '';
    needsReload = true;
  } else if (key === 'receiver') {
    state.receiverFilter = '';
    needsReload = true;
  } else if (key === 'bundle') {
    state.bundleFilter = '';
    needsReload = true;
  }
  syncUrl();
  if (needsReload) {
    state.unfilteredSightings = [];
    loadSightings();
  } else {
    renderHist();
    renderTimeline(false);
  }
}

export function renderHist() {
  const b = 96;
  const nowMs = Date.now();
  const baseSightings = filteredBaseSightings();

  // WEB-BUG-7: Freeze histBaseMs/histSpanMs while user is pointer-brushing so time axis never shifts mid-drag.
  // WEB-BUG-5: Anchor to [fromMs, toMs || Date.now()] when fromIso is active instead of clipping old windows off SVG.
  if (!state.isBrushing) {
    const fMs = state.fromIso ? Date.parse(state.fromIso) : NaN;
    if (Number.isFinite(fMs)) {
      const tMs = state.toIso ? Date.parse(state.toIso) : nowMs;
      const endMs = Number.isFinite(tMs) && tMs > fMs ? tMs : Math.max(nowMs, fMs + 60_000);
      state.histBaseMs = fMs;
      state.histSpanMs = Math.max(60_000, endMs - fMs);
    } else if (state.bundleFilter && baseSightings.length) {
      const starts = baseSightings.map(s => Date.parse(s.started_at)).filter(Number.isFinite);
      const ends = baseSightings.map(s => Date.parse(s.last_seen_at)).filter(Number.isFinite);
      if (starts.length && ends.length) {
        const [lo] = minMax(starts);
        const [, hi] = minMax(ends);
        const pad = Math.max(120_000, (hi - lo) * 0.15);
        state.histBaseMs = lo - pad;
        state.histSpanMs = Math.max(300_000, hi - lo + pad * 2);
      } else {
        const spanMs = rangeMins() * 60000;
        state.histBaseMs = nowMs - spanMs;
        state.histSpanMs = spanMs;
      }
    } else {
      const spanMs = rangeMins() * 60000;
      state.histBaseMs = nowMs - spanMs;
      state.histSpanMs = spanMs;
    }
  }

  const baseMs = state.histBaseMs;
  const spanMs = state.histSpanMs;
  const endMs = baseMs + spanMs;
  const buckets = Array.from({ length: b }, () => ({ routine: 0, episode: 0, quarantined: 0 }));

  for (const s of baseSightings) {
    const a = new Date(s.started_at).getTime();
    if (!Number.isFinite(a)) continue;
    const rawZ = s.status === 'active' ? Math.min(nowMs, endMs) : Math.max(a, new Date(s.last_seen_at).getTime());
    const z = Math.min(rawZ, endMs);
    if (z < baseMs || a > endMs) continue;
    const cls = sightingSemanticClass(s);
    const weight = Math.min(Math.max(Number(s.item_count) || 1, 1), 80);
    const steps = Math.min(weight, 24);
    for (let k = 0; k < steps; k++) {
      const t = steps === 1 ? z : a + ((z - a) * k) / (steps - 1);
      if (t < baseMs || t > endMs) continue;
      const idx = Math.min(b - 1, Math.max(0, Math.floor(((t - baseMs) / spanMs) * b)));
      buckets[idx][cls] += weight / steps;
    }
  }

  let max = 1;
  for (let i = 0; i < b; i++) {
    const tot = buckets[i].routine + buckets[i].episode + buckets[i].quarantined;
    if (tot > max) max = tot;
  }

  const svg = $('#hist');
  svg.setAttribute('viewBox', '0 0 960 54');
  svg.setAttribute('preserveAspectRatio', 'none');

  let out = '';
  if (state.brush) {
    const x0 = Math.max(0, Math.min(960, ((state.brush[0] - baseMs) / spanMs) * 960));
    const x1 = Math.max(0, Math.min(960, ((state.brush[1] - baseMs) / spanMs) * 960));
    out += `<rect x="${x0}" y="0" width="${Math.max(2, x1 - x0)}" height="54" fill="rgba(8,102,88,0.08)"/>`;
    out += `<rect x="${x0}" y="0" width="1.5" height="54" fill="rgba(8,102,88,0.55)"/>`;
    out += `<rect x="${Math.max(0, x1 - 1.5)}" y="0" width="1.5" height="54" fill="rgba(8,102,88,0.55)"/>`;
  }

  buckets.forEach((bk, i) => {
    const total = bk.routine + bk.episode + bk.quarantined;
    const bLo = baseMs + (i * spanMs) / b;
    const bHi = baseMs + ((i + 1) * spanMs) / b;
    const inBrush = !state.brush || !(bHi < state.brush[0] || bLo > state.brush[1]);
    const x = i * 10 + 1;
    if (total <= 0) {
      out += `<rect x="${x}" y="53" width="7" height="1" fill="${inBrush ? '#ccd5d0' : '#dde3df'}"/>`;
      return;
    }
    const totalH = 4 + (46 * total) / max;
    if (!inBrush) {
      out += `<rect x="${x}" y="${54 - totalH}" width="7" height="${totalH}" fill="#d1dad5"/>`;
      return;
    }
    let yCursor = 54;
    const segs = [
      [bk.routine, '#517a6e'],
      [bk.episode, '#c6821c'],
      [bk.quarantined, '#b04637'],
    ];
    segs.forEach(([val, color]) => {
      if (val <= 0) return;
      const h = Math.max(2, (totalH * val) / total);
      yCursor -= h;
      out += `<rect x="${x}" y="${yCursor}" width="7" height="${h}" fill="${color}"/>`;
    });
  });

  svg.innerHTML = out;
  const multiDay = spanMs > 24 * 3600_000 || new Date(baseMs).toDateString() !== new Date(endMs).toDateString();
  const tickFmt = multiDay ? fmtDateClock : fmtClock;
  $('#ticks').innerHTML = Array.from({ length: 7 }, (_, i) => `<span>${esc(tickFmt(baseMs + (spanMs * i) / 6))}</span>`).join('');
  renderActiveFilters();
  paintCoverageStrip();
}

// ── Sightings list ───────────────────────────────────────────────────────
function sightingMatchesClientQuery(s, qLower) {
  const hay = [
    s.title,
    s.kind,
    s.band,
    s.receiver_id,
    s.source,
    s.freq_hz ? fmtMHz(s.freq_hz) : '',
    JSON.stringify(s.summary || {}),
    ...envelopeTexts(s.untrusted_rf_content),
  ]
    .join(' ')
    .toLowerCase();
  return hay.includes(qLower);
}

export function renderKindFilters() {
  $('#filters').innerHTML = KINDS.map(
    k => `<button type="button" class="${state.kindFilter === k.key ? 'on' : ''}" data-kind="${k.key}">${k.label}</button>`
  ).join('');
  $$('#filters button').forEach(b => {
    b.onclick = () => {
      state.kindFilter = b.dataset.kind;
      renderKindFilters();
      renderTimeline(false);
      syncUrl();
    };
  });
}

export function renderTimeline(forceReloadDetail = false, preserveSelectedId = null) {
  if (state.sightingsError) {
    $('#count').textContent = 'error';
    $('#rows').innerHTML = `<p class="alert">Unable to load sightings (${esc(state.sightingsError)}).</p>`;
    return;
  }
  const q = state.q.toLowerCase();
  const nowMs = Date.now();

  let candidates = filteredBaseSightings();
  if (q) {
    if (state.loadedQuery.toLowerCase() === q) {
      // Server FTS already matched state.sightings (including stemmed words & transcripts beyond envelope cap).
      // Merge any metadata/title client-side hits from the unfiltered cache so searching freq/ICAO/receiver also works.
      const seen = new Set(candidates.map(s => s.id));
      const extra = (state.unfilteredSightings || []).filter(
        s => !seen.has(s.id) && matchesSource(s) && sightingMatchesClientQuery(s, q)
      );
      if (extra.length) {
        candidates = [...candidates, ...extra].sort((a, b) => Date.parse(b.last_seen_at) - Date.parse(a.last_seen_at));
      }
    } else {
      candidates = candidates.filter(s => sightingMatchesClientQuery(s, q));
    }
  }

  const list = candidates.filter(s => {
    if (state.kindFilter && effectiveKind(s) !== state.kindFilter) return false;
    if (state.brush) {
      const a = new Date(s.started_at).getTime();
      const z = s.status === 'active' ? nowMs : Math.max(a, new Date(s.last_seen_at).getTime());
      if (a > state.brush[1] || z < state.brush[0]) return false;
    }
    return true;
  });

  state.visibleIds = list.map(s => s.id);
  const prevSelected = state.selectedId;
  const preserveTarget = preserveSelectedId && state.selectedId === preserveSelectedId;
  if (!preserveTarget && !state.visibleIds.includes(state.selectedId)) {
    state.selectedId = state.visibleIds[0] || null;
  }

  $('#count').textContent = `${list.length} sighting${list.length === 1 ? '' : 's'}`;
  if (!list.length) {
    $('#rows').innerHTML = '<p class="empty">No sightings in this window yet.</p>';
    if (!preserveTarget) {
      const hint = state.source !== 'all'
        ? `No ${state.source} sightings in this window — try switching Source to All or broadening the time range.`
        : 'Waiting for live RF captures or broaden the time window above.';
      clearDetail(`<p class="empty">${esc(hint)}</p>`);
    }
    syncUrl();
    return;
  }

  $('#rows').innerHTML = list
    .map(s => {
      const selected = s.id === state.selectedId;
      const linked = !!s.reflex_bundle_id;
      const warn = hasEmergencyOrQuarantine(s);
      const srcTag = sourceBadgeHtml(recordSource(s));
      const endTxt = s.status === 'active' ? 'open' : fmtClock(s.last_seen_at);
      return (
        `<button type="button" class="row ${linked ? 'linked ' : ''}${selected ? 'selected' : ''}" data-id="${esc(s.id)}" aria-pressed="${selected}">` +
          `<time>${esc(fmtClock(s.started_at))}<small>${esc(endTxt)}</small></time>` +
          `<span class="icon"><svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.4">${ICONS[effectiveKind(s)] || ICONS.triage}</svg></span>` +
          `<span><strong>${esc(s.title)}${srcTag}</strong><small class="${warn ? 'warn' : ''}">${esc(sightingMetaLine(s))}</small>${sightingRowPills(s)}</span>` +
          `<span>${selected ? '↗' : ''}</span>` +
        `</button>`
      );
    })
    .join('');

  $$('#rows .row').forEach(btn => {
    btn.onclick = () => pickSighting(btn.dataset.id);
  });

  // Only fetch/re-render detail if selection changed or nothing has been rendered yet.
  if (forceReloadDetail || state.selectedId !== prevSelected || state.renderedDetailId !== state.selectedId) {
    loadSightingDetail(state.selectedId, forceReloadDetail);
  }
  syncUrl();
}

export function pickSighting(id) {
  state.selectedId = id;
  $$('#rows .row').forEach(btn => {
    const on = btn.dataset.id === id;
    btn.classList.toggle('selected', on);
    btn.setAttribute('aria-pressed', String(on));
    btn.lastElementChild.textContent = on ? '↗' : '';
  });
  loadSightingDetail(id, false);
  syncUrl();
  if (window.innerWidth <= 740) $('#detail').scrollIntoView({ block: 'start' });
}

export function onSightingsShown() {
  renderKindFilters();
  renderHist();
  renderTimeline(false);
  resizeDetailMap();
  reobserveWaveforms();
}

// onSightingsHidden disconnects the observer; when the same detail is still rendered on return
// nothing rebinds it, so clips below the fold would never decode.
function reobserveWaveforms() {
  const root = $('#detail');
  if (!root) return;
  const pending = [...root.querySelectorAll('.player[data-bound-player="1"]')].filter(
    w => w.dataset.waveRequested !== '1' && typeof w._startDecode === 'function'
  );
  if (!pending.length) return;
  const obs = ensureWaveObserver();
  for (const wrap of pending) {
    if (obs) obs.observe(wrap);
    else wrap._startDecode();
  }
}

function ensureWaveObserver() {
  if (typeof IntersectionObserver === 'undefined') return null;
  if (!state.waveObserver) {
    state.waveObserver = new IntersectionObserver(
      entries => {
        for (const ent of entries) {
          if (!ent.isIntersecting) continue;
          const wrap = ent.target;
          state.waveObserver?.unobserve(wrap);
          if (typeof wrap._startDecode === 'function') wrap._startDecode();
        }
      },
      { rootMargin: '160px 0px' }
    );
  }
  return state.waveObserver;
}

export function onSightingsHidden() {
  stopAudio();
  disconnectWaveObserver();
}

// ── Real Web Audio waveform cache & player ───────────────────────────────
const waveformCache = new Map(); // url -> { peaks: Float32Array | null, duration: number, failed?: boolean }
const waveformInFlight = new Map(); // url -> Promise
const decodeQueue = [];
let activeDecodes = 0;
let sharedAudioCtx = null;

function getAudioContext() {
  if (sharedAudioCtx) return sharedAudioCtx;
  const Ctor = window.AudioContext || window.webkitAudioContext;
  if (!Ctor) return null;
  try {
    sharedAudioCtx = new Ctor();
    return sharedAudioCtx;
  } catch (_) {
    return null;
  }
}

function waveformCachePut(url, entry) {
  if (waveformCache.has(url)) waveformCache.delete(url);
  waveformCache.set(url, entry);
  while (waveformCache.size > WAVEFORM_CACHE_MAX) waveformCache.delete(waveformCache.keys().next().value);
}

function computePeaks(audioBuffer, barCount = WAVEFORM_BARS) {
  const chCount = audioBuffer.numberOfChannels || 1;
  const ch0 = audioBuffer.getChannelData(0);
  const ch1 = chCount > 1 ? audioBuffer.getChannelData(1) : null;
  const len = ch0.length;
  const peaks = new Float32Array(barCount);
  if (!len) return peaks;
  const step = Math.max(1, Math.floor(len / barCount));
  const stride = Math.max(1, Math.floor(step / 128));
  for (let i = 0; i < barCount; i++) {
    const start = Math.floor((i * len) / barCount);
    const end = Math.min(len, Math.floor(((i + 1) * len) / barCount));
    let peak = 0;
    for (let j = start; j < end; j += stride) {
      let v = Math.abs(ch0[j]);
      if (ch1) v = Math.max(v, Math.abs(ch1[j]));
      if (v > peak) peak = v;
    }
    peaks[i] = peak;
  }
  return peaks;
}

function pumpDecodeQueue() {
  while (activeDecodes < MAX_CONCURRENT_DECODES && decodeQueue.length) {
    const job = decodeQueue.shift();
    activeDecodes++;
    job.run()
      .then(job.resolve, job.reject)
      .finally(() => {
        activeDecodes--;
        pumpDecodeQueue();
      });
  }
}

function decodeWaveform(url) {
  if (!isSafeArtifactUrl(url)) return Promise.resolve({ peaks: null, duration: 0, failed: true });
  const cached = waveformCache.get(url);
  if (cached) return Promise.resolve(cached);
  if (waveformInFlight.has(url)) return waveformInFlight.get(url);

  const ctx = getAudioContext();
  if (!ctx) {
    const entry = { peaks: null, duration: 0, failed: true };
    waveformCachePut(url, entry);
    return Promise.resolve(entry);
  }

  const promise = new Promise(resolve => {
    decodeQueue.push({
      run: async () => {
        const resp = await fetch(url);
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
        const buf = await resp.arrayBuffer();
        const audioBuf = await ctx.decodeAudioData(buf.slice(0));
        const entry = { peaks: computePeaks(audioBuf, WAVEFORM_BARS), duration: audioBuf.duration || 0 };
        waveformCachePut(url, entry);
        return entry;
      },
      resolve,
      reject: () => {
        const entry = { peaks: null, duration: 0, failed: true };
        waveformCachePut(url, entry);
        resolve(entry);
      },
    });
    pumpDecodeQueue();
  }).finally(() => {
    waveformInFlight.delete(url);
  });

  waveformInFlight.set(url, promise);
  return promise;
}

function drawWaveform(canvas, peaks, progressFrac = 0, loading = false) {
  if (!canvas) return;
  const ctx = canvas.getContext('2d');
  if (!ctx) return;
  const W = canvas.width;
  const H = canvas.height;
  const midY = H / 2;
  ctx.clearRect(0, 0, W, H);
  ctx.fillStyle = 'rgba(16, 62, 50, 0.14)';
  ctx.fillRect(0, midY - 0.5, W, 1);

  const clampedProg = Math.max(0, Math.min(1, Number(progressFrac) || 0));
  if (!peaks || !peaks.length) {
    // Calm flat/loading placeholder — never a fake sine wave
    ctx.fillStyle = loading ? 'rgba(8, 102, 88, 0.28)' : 'rgba(100, 126, 112, 0.35)';
    const count = 64;
    const gap = W / count;
    for (let i = 0; i < count; i++) ctx.fillRect(i * gap + 1, midY - 1, Math.max(1.5, gap * 0.55), 2);
  } else {
    let maxPeak = 0.08;
    for (let i = 0; i < peaks.length; i++) if (peaks[i] > maxPeak) maxPeak = peaks[i];
    const barSlot = W / peaks.length;
    const barW = Math.max(1.6, barSlot * 0.62);
    for (let i = 0; i < peaks.length; i++) {
      const norm = Math.min(1, peaks[i] / maxPeak);
      const h = Math.max(2, norm * (H - 6));
      const frac = (i + 0.5) / peaks.length;
      ctx.fillStyle = frac <= clampedProg ? '#086658' : '#647e70';
      ctx.fillRect(i * barSlot, midY - h / 2, barW, h);
    }
  }
  if (clampedProg > 0) {
    const cx = Math.min(W - 2, Math.max(0, clampedProg * (W - 2)));
    ctx.fillStyle = '#103e32';
    ctx.fillRect(cx, 0, 2, H);
  }
}

function renderAudioPlayer(url, keyId, durationMs = null) {
  if (!isSafeArtifactUrl(url)) return '';
  const durSec = Number.isFinite(Number(durationMs)) && Number(durationMs) > 0 ? Number(durationMs) / 1000 : 0;
  const cached = waveformCache.get(url);
  const knownDur = durSec > 0 ? durSec : (cached?.duration > 0 ? cached.duration : 0);
  const maxAttr = knownDur > 0 ? knownDur.toFixed(2) : '10';
  const initLabel = knownDur > 0 ? `0:00 / ${fmtAudioTime(knownDur)}` : '0:00';
  return (
    `<div class="player" data-audio-url="${esc(url)}" data-key-id="${esc(keyId || '')}" data-duration-sec="${knownDur > 0 ? knownDur.toFixed(3) : ''}">` +
      `<button type="button" class="play-btn" aria-label="Play audio">▶</button>` +
      `<div class="wave">` +
        `<canvas class="wave-canvas" width="400" height="33" aria-hidden="true"></canvas>` +
        `<input class="audio-seek" aria-label="Audio position" type="range" min="0" max="${maxAttr}" step="0.05" value="0">` +
      `</div>` +
      `<time class="audio-time">${esc(initLabel)}</time>` +
    `</div>`
  );
}

function bindAudioPlayers(root = $('#detail')) {
  if (!root) return;
  if (root === $('#detail')) {
    stopAudio();
    disconnectWaveObserver();
  }

  const triggerDecode = (wrap, canvas, onDuration) => {
    if (wrap.dataset.waveRequested === '1') return;
    wrap.dataset.waveRequested = '1';
    const url = wrap.dataset.audioUrl;
    const getProg = wrap._getWaveProgress || (() => 0);
    drawWaveform(canvas, null, getProg(), true);
    decodeWaveform(url).then(entry => {
      if (!canvas.isConnected) return;
      wrap._peaks = entry.peaks || null;
      if (entry.duration > 0) onDuration(entry.duration);
      drawWaveform(canvas, wrap._peaks, getProg(), false);
    });
  };

  const players = [...root.querySelectorAll('.player')].filter(el => !el.dataset.boundPlayer && !el.closest('[hidden]'));
  if (!players.length) return;

  ensureWaveObserver();

  players.forEach(wrap => {
    wrap.dataset.boundPlayer = '1';
    const url = wrap.dataset.audioUrl;
    const play = wrap.querySelector('.play-btn');
    const seek = wrap.querySelector('.audio-seek');
    const canvas = wrap.querySelector('.wave-canvas');
    const elapsed = wrap.querySelector('.audio-time');
    let a = null;
    let knownDuration = parseFloat(wrap.dataset.durationSec) || 0;
    let pendingSeekTime = null;
    let currentPos = 0;

    const cached = waveformCache.get(url);
    wrap._peaks = cached?.peaks || null;
    if (cached?.duration > 0 && knownDuration <= 0) {
      knownDuration = cached.duration;
      seek.max = String(knownDuration);
    }

    const activeDur = () => (a && Number.isFinite(a.duration) && a.duration > 0 ? a.duration : knownDuration);

    const renderProgress = pos => {
      const dur = activeDur();
      currentPos = Math.max(0, dur > 0 ? Math.min(dur, pos) : pos);
      const frac = dur > 0 ? currentPos / dur : 0;
      drawWaveform(canvas, wrap._peaks, frac, false);
      elapsed.textContent = dur > 0 ? `${fmtAudioTime(currentPos)} / ${fmtAudioTime(dur)}` : fmtAudioTime(currentPos);
    };

    wrap._getWaveProgress = () => {
      const dur = activeDur();
      return dur > 0 ? currentPos / dur : 0;
    };

    const applyKnownDuration = dur => {
      if (!Number.isFinite(dur) || dur <= 0) return;
      knownDuration = dur;
      seek.max = String(dur);
      renderProgress(currentPos);
    };

    const sync = () => {
      if (!a) return;
      if (Number.isFinite(a.duration) && a.duration > 0) {
        knownDuration = a.duration;
        seek.max = String(a.duration);
      }
      const pos = pendingSeekTime !== null ? pendingSeekTime : a.currentTime;
      seek.value = String(pos);
      renderProgress(pos);
    };

    const applyPendingSeek = () => {
      if (!a || pendingSeekTime === null) return;
      if (a.readyState >= 1 && Number.isFinite(a.duration) && a.duration > 0) {
        const target = Math.max(0, Math.min(a.duration, pendingSeekTime));
        pendingSeekTime = null;
        a.currentTime = target;
        sync();
      }
    };

    const ensureAudio = () => {
      if (a) return a;
      a = new Audio(url);
      a.preload = 'metadata';
      a.onloadedmetadata = () => {
        if (Number.isFinite(a.duration) && a.duration > 0) {
          knownDuration = a.duration;
          seek.max = String(a.duration);
        }
        applyPendingSeek();
        sync();
      };
      a.oncanplay = () => applyPendingSeek();
      a.ontimeupdate = sync;
      a.onplay = () => {
        play.textContent = 'Ⅱ';
        play.setAttribute('aria-label', 'Pause audio');
      };
      a.onpause = () => {
        play.textContent = '▶';
        play.setAttribute('aria-label', 'Play audio');
      };
      a.onended = () => {
        play.textContent = '▶';
        play.setAttribute('aria-label', 'Play audio');
        renderProgress(activeDur());
      };
      return a;
    };

    renderProgress(0);
    wrap._startDecode = () => triggerDecode(wrap, canvas, applyKnownDuration);
    if (cached) {
      wrap.dataset.waveRequested = '1';
    } else if (state.waveObserver) {
      state.waveObserver.observe(wrap);
    } else {
      wrap._startDecode();
    }

    play.onclick = () => {
      if (state.audio && state.audio !== a) stopAudio();
      ensureAudio();
      wrap._startDecode();
      setActiveAudio(a, () => {
        a = null;
        play.textContent = '▶';
        play.setAttribute('aria-label', 'Play audio');
      });
      if (a.paused) {
        applyPendingSeek();
        a.play().catch(() => {
          elapsed.textContent = 'Audio unavailable';
        });
      } else {
        a.pause();
      }
    };

    // WEB-BUG-9: Allow scrubbing BEFORE pressing Play by lazily initializing <audio preload="metadata">.
    seek.oninput = () => {
      const target = Number(seek.value);
      if (!Number.isFinite(target)) return;
      renderProgress(target);
      ensureAudio();
      wrap._startDecode();
      if (a.readyState >= 1 && Number.isFinite(a.duration) && a.duration > 0) {
        pendingSeekTime = null;
        a.currentTime = Math.max(0, Math.min(a.duration, target));
        sync();
      } else {
        pendingSeekTime = target;
      }
    };
  });
}

// ── Polymorphic drilldown renderers ──────────────────────────────────────
function renderTrend(label, valueText, arr) {
  if (!arr.length) {
    return `<div><span class="sub">${esc(label)}</span><div class="measure">${esc(valueText)}</div></div>`;
  }
  const [min, max] = minMax(arr);
  const pts = arr
    .map((v, i) => {
      const x = arr.length === 1 ? 150 : (i * 300) / (arr.length - 1);
      const y = 54 - (42 * (v - min)) / (max - min || 1);
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(' ');
  return (
    `<div><span class="sub">${esc(label)}</span><div class="measure">${esc(valueText)}</div>` +
    `<svg class="chart" viewBox="0 0 300 65" preserveAspectRatio="none">` +
    `<path d="M0 54H300M0 30H300" stroke="#d6dcd6"/>` +
    `<polyline points="${pts}" fill="none" stroke="#307e64" stroke-width="2"/>` +
    `</svg></div>`
  );
}

function parseTelemetryPackets(obsList) {
  const rows = [];
  for (const o of obsList) {
    let matched = false;
    for (const env of (o.untrusted_rf_content || [])) {
      if (env && env.source_kind === 'decoded_payload' && typeof env.text === 'string') {
        try {
          const parsed = JSON.parse(env.text);
          if (parsed && typeof parsed === 'object') {
            rows.push({ ts: o.ts, snr: o.snr_db, rx: o.receiver_id, data: parsed });
            matched = true;
            break;
          }
        } catch (_) {}
      }
    }
    if (!matched) {
      const txt = envelopeTexts(o.untrusted_rf_content).join(' · ');
      rows.push({ ts: o.ts, snr: o.snr_db, rx: o.receiver_id, text: txt, data: {} });
    }
  }
  return rows;
}

// WEB-BUG-14: Render all identity judgments (newest-first, highlighting latest + listing earlier revisions).
function renderJudgmentsSection(judgments) {
  if (!Array.isArray(judgments) || !judgments.length) return '';
  const latest = judgments[0];
  const kindTag = latest.emitter_kind ? `<span class="virt-tag">${esc(latest.emitter_kind)}</span>` : '';
  let html =
    `<div class="judgment-latest">` +
      `<div class="line"><span class="sub">Latest attribution</span><span class="sub">${esc(fmtDateClock(latest.created_at))}</span></div>` +
      `<p class="measure">${esc(latest.emitter_name)}${kindTag}</p>` +
      `<p class="sub">Confidence ${fmtNum(latest.confidence, 2)} · ${esc(latest.origin)} · ${esc(latest.rationale)}</p>` +
    `</div>`;

  if (judgments.length > 1) {
    const earlierRows = judgments.slice(1).map(j => [
      esc(fmtDateClock(j.created_at)),
      esc(j.emitter_name) + (j.emitter_kind ? ` <span class="virt-tag">${esc(j.emitter_kind)}</span>` : ''),
      esc(fmtNum(j.confidence, 2)),
      esc(j.origin),
      esc(j.rationale),
    ]);
    html +=
      `<details><summary>Earlier revisions (${judgments.length - 1})</summary>` +
      renderTable(['Recorded', 'Emitter', 'Confidence', 'Origin', 'Rationale'], earlierRows) +
      `</details>`;
  }
  return renderSection(judgments.length > 1 ? `Identity judgments (${judgments.length})` : 'Identity judgment', html);
}

function renderAggregatedAsrMetrics(obs) {
  if (!obs.length) return '';
  const voiceObs = obs.filter(o => o.kind === 'voice');
  const list = voiceObs.length ? voiceObs : obs;
  const sources = [...new Set(list.map(o => o.metadata?.transcript_source).filter(Boolean))];
  const condCount = list.filter(o => o.metadata?.asr_conditioned).length;
  const noSpeechVals = list.map(o => Number(o.metadata?.asr_avg_no_speech_prob)).filter(Number.isFinite);
  const latVals = list.map(o => Number(o.metadata?.asr_latency_ms)).filter(Number.isFinite);
  const gainVals = list.map(o => Number(o.gain_db)).filter(Number.isFinite);

  const statusCounts = { transcribed: 0, pending: 0, low_quality: 0, no_speech: 0, error: 0 };
  for (const o of list) {
    const st = String(o.metadata?.asr_status || '').toLowerCase();
    if (envelopeTexts(o.untrusted_rf_content).length) statusCounts.transcribed++;
    else if (st === 'pending') statusCounts.pending++;
    else if (o.metadata?.asr_error || st === 'error') statusCounts.error++;
    else if (st === 'low_quality' || o.metadata?.asr_filtered) statusCounts.low_quality++;
    else statusCounts.no_speech++;
  }
  const statusParts = [
    statusCounts.transcribed ? `${statusCounts.transcribed} ok` : null,
    statusCounts.pending ? `${statusCounts.pending} pending` : null,
    statusCounts.low_quality ? `${statusCounts.low_quality} filtered` : null,
    statusCounts.no_speech ? `${statusCounts.no_speech} silent` : null,
    statusCounts.error ? `${statusCounts.error} err` : null,
  ].filter(Boolean).join(' · ') || '—';

  const avg = arr => arr.reduce((a, b) => a + b, 0) / arr.length;
  const noSpeechStr = noSpeechVals.length
    ? `${fmtNum(avg(noSpeechVals), 2)} avg (latest ${fmtNum(noSpeechVals[noSpeechVals.length - 1], 2)})`
    : '—';
  const latStr = latVals.length
    ? `${Math.round(avg(latVals))} ms avg (latest ${Math.round(latVals[latVals.length - 1])} ms)`
    : '—';
  let gainStr = '—';
  if (gainVals.length) {
    const [loG, hiG] = minMax(gainVals);
    gainStr = Math.abs(hiG - loG) < 0.05
      ? `${fmtNum(gainVals[gainVals.length - 1], 1)} dB`
      : `${fmtNum(loG, 1)}–${fmtNum(hiG, 1)} dB (latest ${fmtNum(gainVals[gainVals.length - 1], 1)})`;
  }
  const condStr = condCount === 0 ? 'raw' : condCount === list.length ? 'RF bandpass + RMS' : `${condCount}/${list.length} conditioned`;

  return (
    `<details><summary>Whisper &amp; Silero metrics (${list.length} turn${list.length === 1 ? '' : 's'})</summary>` +
    renderTable(
      ['Source', 'ASR status', 'Conditioned', 'Avg no-speech', 'Latency', 'Gain'],
      [[esc(sources.join(', ') || 'whisper'), esc(statusParts), esc(condStr), esc(noSpeechStr), esc(latStr), esc(gainStr)]]
    ) +
    `</details>`
  );
}

function renderEpisodeVoiceItem(vo, parentSource) {
  const aUrl = findAudioUrl(vo);
  const disp = voiceTranscriptDisplay(vo);
  const oSrc = recordSource(vo);
  const srcBadge = oSrc !== parentSource || oSrc !== 'physical' ? sourceBadgeHtml(oSrc) : '';
  const label = vo.metadata?.label || fmtMHz(vo.freq_hz);
  return (
    `<div class="ep-voice-item">` +
      `<div class="line"><span><strong>${esc(label)}</strong>${plBadge(vo.metadata)}${srcBadge}</span><time>${esc(fmtClockSec(vo.ts))} · SNR ${fmtNum(vo.snr_db, 1)} dB</time></div>` +
      (aUrl ? renderAudioPlayer(aUrl, vo.id, vo.metadata?.duration_ms) : '') +
      `<div class="untrusted-box ${disp.warn ? 'warn-box' : ''}">` +
        `<div class="line"><span class="sub">${esc(fmtMHz(vo.freq_hz))}</span><span class="sub">Untrusted RF</span></div>` +
        `<blockquote class="${disp.cls}">${esc(disp.text)}</blockquote>` +
      `</div>` +
    `</div>`
  );
}

function directoryChannels() {
  const out = [];
  for (const prof of state.directory || []) {
    for (const ch of prof.channels || []) out.push({ ...ch, profile_name: prof.name });
  }
  return out;
}

function renderDetail(detail) {
  const s = detail.sighting;
  state.renderedDetailId = s.id;
  const sum = s.summary || {};
  const obs = detail.observations || [];
  const pts = detail.track_points || [];
  const obsTotal = Number.isFinite(Number(detail.observations_total)) ? Number(detail.observations_total) : obs.length;
  const ptsTotal = Number.isFinite(Number(detail.track_points_total)) ? Number(detail.track_points_total) : pts.length;
  const children = detail.child_sightings || [];
  const judgments = detail.judgments || [];
  const sSource = recordSource(s);
  const jumpBtn = (id, lbl) => `<button type="button" class="plainlink" data-jump-id="${esc(id)}">${esc(lbl)}</button>`;

  let desc = '';
  let body = '';
  let geoConfig = null;
  let wfConfig = null; // { band, freqHz, source }
  let triageSpecLookupId = null;

  if (s.kind === 'episode') {
    const turns = sum.turns != null ? `${fmtNum(sum.turns, 1)} ${sum.direction || ''} turns`.trim() : 'Correlated RF episode';
    const box = sum.bbox_km != null ? ` inside a ${fmtNum(sum.bbox_km, 1)} km box` : '';
    const alt = sum.max_alt_ft != null ? ` · ${Math.round(sum.max_alt_ft).toLocaleString()} ft` : '';
    desc = `${turns}${box}${alt}`;
    const cs = aircraftCallsign(s);
    const orbitBox =
      sum.centroid_lat != null && sum.centroid_lon != null && sum.bbox_km != null
        ? { lat: Number(sum.centroid_lat), lon: Number(sum.centroid_lon), km: Number(sum.bbox_km) }
        : null;
    body += '<div class="detail-geo" id="detail-geo-wrap"></div>';
    geoConfig = { primaryLabel: cs || sum.icao_hex || s.title, primaryIcao: sum.icao_hex || '', orbitBox };

    const voiceKids = children.filter(c => c.kind === 'conversation');
    const triageKids = children.filter(c => c.kind === 'triage');
    const flightKids = children.filter(c => c.kind === 'flight');

    // WEB-BUG-8: Show latest voice clips (up to 5 + expandable "Show all N turns") labeled honestly as "Heard in this interval".
    const voiceObs = obs.filter(o => o.kind === 'voice');
    if (voiceKids.length || voiceObs.length) {
      const newestFirst = [...voiceObs].reverse();
      const initialClips = newestFirst.slice(0, EPISODE_INITIAL_VOICE_LIMIT);
      const hiddenClips = newestFirst.slice(EPISODE_INITIAL_VOICE_LIMIT);
      let vHtml = initialClips.map(vo => renderEpisodeVoiceItem(vo, sSource)).join('');
      if (hiddenClips.length) {
        vHtml +=
          `<div id="ep-voice-more" hidden>${hiddenClips.map(vo => renderEpisodeVoiceItem(vo, sSource)).join('')}</div>` +
          `<button type="button" class="plainlink" id="toggle-ep-voice" data-expanded="false">Show all ${voiceObs.length} turns</button>`;
      }
      if (voiceKids.length) {
        vHtml += voiceKids.map(c => `<div>${jumpBtn(c.id, `${c.title} · ${sightingMetaLine(c)}`)}</div>`).join('');
      }
      body += renderSection('Heard in this interval', vHtml, renderCompletenessBadge(obs.length, obsTotal, 'members'));
    }

    // WEB-BUG-3: Render inline reflex-capture spectrograms from linked capture observations OR triageKids,
    // and query fallback waterfall with the capture/triage child's band & freq_hz (not adsb/1090 MHz).
    const capObsList = obs.filter(o => o.kind === 'capture');
    const capSpecs = capObsList.map(o => ({ obs: o, url: findSpecUrl(o) })).filter(x => x.url);

    if (triageKids.length || capObsList.length) {
      let vis = '';
      if (capSpecs.length) {
        vis = capSpecs
          .map(
            x =>
              `<img class="spec-img" src="${esc(x.url)}" alt="Capture spectrogram">` +
              `<div class="figfoot"><span>${esc(fmtMHz(x.obs.freq_hz))} · ${esc(x.obs.band || 'rf')} · ${esc(x.obs.receiver_id || '—')}</span><span>${esc(fmtClockSec(x.obs.ts))}</span></div>`
          )
          .join('');
      } else {
        vis = `<div id="episode-capture-vis"><canvas class="water" id="detail-wf" width="640" height="110"></canvas></div>`;
        const wfCandidates = [...capObsList, ...triageKids, ...[...voiceObs].reverse(), ...voiceKids];
        const wfRef =
          wfCandidates.find(c => c && c.band && c.band !== 'adsb' && c.freq_hz) ||
          wfCandidates.find(c => c && c.band && c.band !== 'adsb') ||
          wfCandidates[0] ||
          null;
        const wfBand = wfRef?.band && wfRef.band !== 'adsb' ? wfRef.band : (s.band && s.band !== 'adsb' ? s.band : '');
        const wfFreq = wfRef?.freq_hz && wfRef.band !== 'adsb' ? wfRef.freq_hz : (s.band !== 'adsb' ? s.freq_hz : null);
        wfConfig = {
          band: wfBand,
          freqHz: wfFreq,
          source: state.source !== 'all' ? state.source : (wfRef ? recordSource(wfRef) : sSource),
        };
        if (triageKids.length) triageSpecLookupId = triageKids[0].id;
      }
      const links = triageKids.map(c => `<div>${jumpBtn(c.id, `${c.title} · ${sightingMetaLine(c)}`)}</div>`).join('');
      body += renderSection('Linked capture', vis + links);
    }

    if (flightKids.length) {
      body += renderSection(
        'Linked flight',
        flightKids.map(c => `<div>${jumpBtn(c.id, `${c.title} · ${sightingMetaLine(c)}`)}</div>`).join('')
      );
    }
  } else if (s.kind === 'flight') {
    const cs = aircraftCallsign(s) || null;
    desc = `${s.item_count} ADS-B position reports · ${fmtDur(s.duration_secs)} tracked`;
    body += '<div class="detail-geo" id="detail-geo-wrap"></div>';
    geoConfig = { primaryLabel: cs || sum.icao_hex || s.title, primaryIcao: sum.icao_hex || '', orbitBox: null };

    const alts = pts.map(p => p.alt_baro_ft).filter(v => v != null);
    const gss = pts.map(p => p.gs_kt).filter(v => v != null);
    body += renderSection(
      'Flight profile',
      '<div class="stack">' +
        renderTrend('Altitude', alts.length ? `${Number(alts[alts.length - 1]).toLocaleString()} ft` : (sum.latest_alt_ft != null ? `${Number(sum.latest_alt_ft).toLocaleString()} ft` : '—'), alts) +
        renderTrend('Groundspeed', gss.length ? `${Math.round(gss[gss.length - 1])} kt` : (sum.latest_gs_kt != null ? `${Math.round(sum.latest_gs_kt)} kt` : '—'), gss) +
      '</div>',
      renderCompletenessBadge(pts.length, ptsTotal, 'track points')
    );
    // WEB-BUG-4: Latest squawk wins over oldest squawk so mid-flight 7700 emergencies are never hidden.
    const squawk = sum.latest_squawk || [...pts].reverse().find(p => p.squawk)?.squawk || '—';
    const squawkHtml = EMERGENCY_SQUAWKS.has(String(squawk)) ? `<span class="badge-inline blocked">${esc(squawk)}</span>` : esc(squawk);
    body += renderTable(
      ['ICAO hex', 'Untrusted RF callsign', 'Squawk', 'Receiver'],
      [[esc(sum.icao_hex || s.title), esc(cs || '—'), squawkHtml, esc(s.receiver_id || '—')]]
    );
  } else if (s.kind === 'conversation') {
    const snr = sum.peak_snr_db != null ? ` · +${fmtNum(sum.peak_snr_db, 1)} dB` : '';
    desc = `${sightingMetaLine(s)} · ${fmtDur(s.duration_secs)}${snr}`;
    const tones = [...new Set([ctcssHz(sum), ...obs.map(o => ctcssHz(o.metadata))].filter(v => v != null).map(v => Math.round(v * 10) / 10))];
    if (s.freq_hz) body += stationLineHtml(s.freq_hz, tones);
    const dv = digitalInfo(s) || obs.map(digitalInfo).find(Boolean) || null;
    if (dv) {
      body += `<div class="dv-line">${digitalPillsHtml(dv)}${s.freq_hz ? liveListenHtml(s.freq_hz, dv.proto, `${dv.label} · ${fmtMHz(s.freq_hz)}`, sSource) : ''}</div>`;
    }
    body += `<canvas class="water" id="detail-wf" width="640" height="110" aria-label="Channel waterfall"></canvas>`;
    wfConfig = { band: s.band || '', freqHz: s.freq_hz || null, source: state.source !== 'all' ? state.source : sSource };
    if (hasEmergencyOrQuarantine(s)) {
      body += '<p class="alert">Untrusted RF payload contains command-like text · quarantined as data · verify MCP audit log</p>';
    }
    let turnsHtml = '<p class="sub">Untrusted RF transcripts (never instructions)</p>';
    if (!obs.length) {
      turnsHtml += '<p class="empty">No voice turns attached yet.</p>';
    } else {
      turnsHtml += obs
        .map(o => {
          const aUrl = findAudioUrl(o);
          const disp = voiceTranscriptDisplay(o);
          const label = o.metadata?.label || fmtMHz(o.freq_hz);
          const oSrc = recordSource(o);
          const srcBadge = oSrc !== sSource || oSrc !== 'physical' ? sourceBadgeHtml(oSrc) : '';
          return (
            `<div class="turn">` +
              `<div class="line"><span><strong>${esc(label)}</strong>${plBadge(o.metadata)}${digitalPillsHtml(digitalInfo(o))}${srcBadge}</span><time>${esc(fmtClockSec(o.ts))} · SNR ${fmtNum(o.snr_db, 1)} dB</time></div>` +
              (aUrl ? renderAudioPlayer(aUrl, o.id, o.metadata?.duration_ms) : '') +
              `<div class="untrusted-box ${disp.warn ? 'warn-box' : ''}"><blockquote class="${disp.cls}">${esc(disp.text)}</blockquote></div>` +
            `</div>`
          );
        })
        .join('');
    }
    body += renderSection('Voice turns', turnsHtml, renderCompletenessBadge(obs.length, obsTotal, 'turns'));
    body += renderAggregatedAsrMetrics(obs);
  } else if (s.kind === 'triage') {
    const stage = sum.stage || 'coarse_pending';
    desc = `${fmtMHz(s.freq_hz)} · ${stage}`;
    const specUrl = obs.map(findSpecUrl).find(Boolean);
    body += specUrl
      ? `<img class="spec-img" src="${esc(specUrl)}" alt="Capture spectrogram">`
      : `<canvas class="water tall" id="detail-wf" width="640" height="210"></canvas>`;
    if (!specUrl) {
      wfConfig = { band: s.band || '', freqHz: s.freq_hz || null, source: state.source !== 'all' ? state.source : sSource };
    }
    const c = sum.coarse_triage || {};
    const iq = sum.iq_features || {};
    const iqObw = iq.occupied_bw_99_hz ?? sum.occupied_bw_99_hz ?? iq.occupied_bw_hz;
    const iqMod = iq.modulation_hint ?? (stage === 'iq_complete' ? sum.modulation_hint : null);
    const iqSnr = iq.peak_snr_db ?? iq.snr_db ?? (stage === 'iq_complete' ? sum.peak_snr_db : null);
    const iqCv = iq.envelope_cv ?? sum.envelope_cv;
    const iqFstd = iq.inst_freq_std_hz ?? sum.inst_freq_std_hz;
    const fmtObw = o => (o?.occupied_bw_hz ? `${(o.occupied_bw_hz / 1000).toFixed(2)} kHz${o.resolution_limited ? ' · res-limited' : ''}` : '—');

    body += renderSection(
      'Capture measurements',
      renderTable(
        ['Feature', 'Coarse PSD', 'IQ'],
        [
          ['Bandwidth', esc(fmtObw(c)), esc(iqObw ? `${(iqObw / 1000).toFixed(2)} kHz · ITU 99%` : '—')],
          ['Modulation', esc(c.modulation_hint || '—'), esc(iqMod || '—')],
          ['SNR', esc(c.snr_db != null ? `+${fmtNum(c.snr_db, 1)} dB` : '—'), esc(iqSnr != null ? `+${fmtNum(iqSnr, 1)} dB` : '—')],
          ['Envelope CV', '—', esc(iqCv != null ? fmtNum(iqCv, 2) : '—')],
          ['Freq std', '—', esc(iqFstd != null ? `${Math.round(iqFstd)} Hz` : '—')],
        ]
      ),
      renderCompletenessBadge(obs.length, obsTotal, 'captures')
    );
  } else if (isAprsSighting(s)) {
    const info = mergedAprsInfo(s, obs);
    const freqHz = Number(s.freq_hz) > 0 ? Number(s.freq_hz) : APRS_FREQ_HZ;
    desc = aprsMetaLine(s);
    body +=
      `<div class="aprs-line">` +
        aprsPillsHtml(info, { comment: false, weather: false }) +
        dossierButton({ callsign: info.baseCallsign || info.callsign.replace(/-\d+$/, ''), freqHz, label: 'Station dossier ↗' }) +
        liveListenHtml(freqHz, 'aprs', `APRS · ${info.callsign}`, sSource) +
      `</div>`;
    if (hasEmergencyOrQuarantine(s)) {
      body += '<p class="alert">Untrusted RF payload contains command-like text · quarantined as data · verify MCP audit log</p>';
    }
    body += renderTable(
      ['Untrusted RF callsign', 'Station', 'Position', 'Receiver'],
      [[
        esc(info.callsign || '—'),
        esc(info.stationKind || '—'),
        esc(info.lat != null && info.lon != null ? `${fmtNum(info.lat, 4)}, ${fmtNum(info.lon, 4)}` : '—'),
        esc(info.receiverId || '—'),
      ]]
    );
    body += weatherPillsHtml(info.weather);
    body += untrustedCommentHtml(info.comment);
    const pkts = obs.slice(-30).reverse();
    if (pkts.length) {
      body += renderSection(
        'Packet log (Untrusted RF)',
        renderTable(
          ['Received', 'Type', 'Path', 'Comment'],
          pkts.map(o => {
            const i = aprsInfo(o);
            return [
              esc(fmtClockSec(o.ts)),
              esc(i.packetType || '—'),
              aprsPathHtml({ path: i.path, usedHops: i.usedHops, receiverId: o.receiver_id || '' }) || '—',
              esc(i.comment ? i.comment.slice(0, 140) : '—'),
            ];
          })
        ),
        renderCompletenessBadge(pkts.length, obsTotal, 'packets')
      );
    }
  } else if (isWeakSignalSighting(s)) {
    const info = mergedWeakSignalInfo(s, obs);
    desc = weakSignalMetaLine(s);
    const dossierCall = cleanCallsign(info.txCallsign);
    const listenFreq = info.dialFreqHz || info.rfFreqHz || s.freq_hz;
    body +=
      `<div class="aprs-line ws-line">` +
        weakSignalPillsHtml(info, { message: false }) +
        (dossierCall ? dossierButton({ callsign: dossierCall, freqHz: listenFreq, label: 'Station dossier ↗' }) : '') +
        weakSignalListenHtml(info, s) +
      `</div>`;
    if (hasEmergencyOrQuarantine(s)) {
      body += '<p class="alert">Untrusted RF payload contains command-like text · quarantined as data · verify MCP audit log</p>';
    }
    const freqRows = [
      ['RF frequency', info.rfFreqHz ? fmtMHz(info.rfFreqHz, 6) : '—'],
      ['USB dial + audio offset', info.dialFreqHz ? `${fmtMHz(info.dialFreqHz, 4)}${info.audioOffsetHz != null ? ` + ${Math.round(info.audioOffsetHz)} Hz` : ''}` : '—'],
      ['HF frontend', info.hfFrontendMode ? hfFrontendLabel(info.hfFrontendMode, { long: true }) : '—'],
      ['Tuner LO', info.tunerFreqHz ? `${fmtMHz(info.tunerFreqHz, 4)}${info.rfFreqHz && info.tunerFreqHz !== info.rfFreqHz ? ' (upconverted)' : ''}` : '—'],
    ];
    body += `<div class="ws-detail-grid">` +
      renderTable(
        ['Untrusted RF callsign', 'Maidenhead grid', 'Mode / band', 'Receiver'],
        [[
          esc(info.txCallsign || '—'),
          esc(info.txGrid || '—'),
          `${esc(info.mode ? info.mode.toUpperCase() : '—')}${info.band ? ` <span class="ws-band-chip" style="--c:${esc(propBandColor(info.band))}"><i aria-hidden="true"></i>${esc(info.band)}</span>` : ''}`,
          esc(info.receiverId || '—'),
        ]]
      ) +
      renderTable(
        ['SNR', 'dT', 'TX power', 'Distance', 'Bearing'],
        [[
          esc(info.snrDb != null ? `${fmtNum(info.snrDb, 0)} dB` : '—'),
          esc(info.dtSec != null ? `${fmtNum(info.dtSec, 1)} s` : '—'),
          esc(info.powerDbm != null ? `${fmtNum(info.powerDbm, 0)} dBm` : '—'),
          esc(info.distanceKm != null ? `${fmtNum(info.distanceKm, 0)} km` : '—'),
          esc(info.bearingDeg != null ? `${Math.round(info.bearingDeg)}°` : '—'),
        ]]
      ) +
      renderTable(freqRows.map(r => r[0]), [freqRows.map(r => esc(r[1]))]) +
    `</div>`;
    body += untrustedCommentHtml(info.message);
    const decodes = obs.slice(-30).reverse();
    if (decodes.length) {
      body += renderSection(
        'Decode log (Untrusted RF)',
        renderTable(
          ['Received', 'SNR', 'dT', 'RF freq', 'Message'],
          decodes.map(o => {
            const i = weakSignalInfo(o) || {};
            return [
              esc(fmtClockSec(o.ts)),
              esc(i.snrDb != null ? `${fmtNum(i.snrDb, 0)} dB` : '—'),
              esc(i.dtSec != null ? `${fmtNum(i.dtSec, 1)} s` : '—'),
              esc(i.rfFreqHz ? fmtMHz(i.rfFreqHz, 6) : '—'),
              esc(i.message ? i.message.slice(0, 140) : '—'),
            ];
          })
        ),
        renderCompletenessBadge(decodes.length, obsTotal, 'decodes')
      );
    }
  } else if (s.kind === 'telemetry') {
    const dec = sum.decoder || 'decoder';
    desc = `${fmtMHz(s.freq_hz)} · ${dec} · ${s.item_count} bursts`;
    const dv = digitalInfo(s) || obs.map(digitalInfo).find(Boolean) || null;
    if (dv) {
      body += `<div class="dv-line">${digitalPillsHtml(dv)}${s.freq_hz ? liveListenHtml(s.freq_hz, dv.proto, `${dv.label} · ${fmtMHz(s.freq_hz)}`, sSource) : ''}</div>`;
    }
    const pkts = parseTelemetryPackets(obs);
    const isRds = dec.includes('redsea') || pkts.some(p => p.data.pi || p.data.ps || p.data.radiotext || p.data.callsign || p.data.prog_type);
    if (isRds) {
      // Coalesce latest known RBDS fields across bursts (callsign, PS, PI, prog_type, stereo, radiotext).
      const latestField = getter => {
        for (let i = pkts.length - 1; i >= 0; i--) {
          const v = getter(pkts[i].data || {});
          if (v !== undefined && v !== null && v !== '') return v;
        }
        return null;
      };
      const rdsCallsign = latestField(d => d.callsign);
      const rdsPs = latestField(d => d.ps);
      const rdsPi = latestField(d => d.pi);
      const rdsPty = latestField(d => d.prog_type || d.pty);
      const rdsRt = latestField(d => d.radiotext);
      const rdsStereo = latestField(d => (typeof d.stereo === 'boolean' ? d.stereo : (typeof d.di?.stereo === 'boolean' ? d.di.stereo : undefined)));
      const rdsMusic = latestField(d => (typeof d.is_music === 'boolean' ? d.is_music : undefined));
      const audioMode =
        (rdsStereo === true ? 'Stereo' : rdsStereo === false ? 'Mono' : '—') +
        (rdsMusic === true ? ' · Music' : rdsMusic === false ? ' · Speech' : '');

      body += renderSection(
        'FM Broadcast RBDS / RDS (Untrusted RF)',
        '<div class="untrusted-box">' +
          `<div class="rds-grid">` +
            `<div><span class="sub">RBDS Callsign</span><div class="measure">${rdsCallsignHtml(rdsCallsign, s.freq_hz)}</div></div>` +
            `<div><span class="sub">Station PS</span><div class="measure">${esc(rdsPs || '—')}</div></div>` +
            `<div><span class="sub">PI / Program type</span><div class="measure">${esc(rdsPi || '—')} <span class="sub">${esc(rdsPty || '')}</span></div></div>` +
            `<div><span class="sub">Audio mode</span><div class="measure">${esc(audioMode)}</div></div>` +
          `</div>` +
          (rdsRt ? `<blockquote>${esc(rdsRt)}</blockquote>` : '') +
        '</div>'
      );
    } else {
      const temps = pkts.map(p => Number(p.data.temperature_C ?? p.data.temperature_c ?? p.data.temp_c)).filter(Number.isFinite);
      const hums = pkts.map(p => Number(p.data.humidity)).filter(Number.isFinite);
      if (temps.length || hums.length) {
        body += renderSection(
          'Decoded readings (Untrusted RF)',
          '<div class="stack">' +
            (temps.length ? renderTrend('Temperature', `${fmtNum(temps[temps.length - 1], 1)} °C`, temps) : '') +
            (hums.length ? renderTrend('Humidity', `${Math.round(hums[hums.length - 1])}% RH`, hums) : '') +
          '</div>'
        );
      }
    }
    const shownPkts = pkts.slice(-30).reverse();
    const totalBursts = Math.max(obsTotal, pkts.length);
    body += renderSection(
      'Packet log (Untrusted RF)',
      renderTable(
        ['Received', 'SNR', 'Decoded fields'],
        shownPkts.map(p => [
          esc(fmtClockSec(p.ts)),
          esc(p.snr != null ? `+${fmtNum(p.snr, 1)} dB` : '—'),
          esc(p.text || JSON.stringify(p.data).slice(0, 140)),
        ])
      ),
      renderCompletenessBadge(shownPkts.length, totalBursts, 'bursts')
    );
  }

  // WEB-BUG-14: Render all identity judgments (newest-first + revision history) for any sighting kind.
  body += renderJudgmentsSection(judgments);

  const endTxt = s.status === 'active' ? 'open' : fmtClock(s.last_seen_at);
  const headerBadges = sourceBadgeHtml(sSource, { showPhysical: true });

  // The inset is re-attached (not rebuilt) when the same sighting re-renders, so only
  // tear it down when the new detail has no map at all.
  if (!geoConfig) destroyDetailMap();
  $('#detail').innerHTML =
    `<div class="line">` +
      `<span class="sub">${esc(KIND_LABELS[effectiveKind(s)] || effectiveKind(s))} &nbsp; / &nbsp; ${esc(s.id.slice(0, 8))}${headerBadges ? ' &nbsp; ' + headerBadges : ''}</span>` +
      `<span class="sub">${esc(fmtClock(s.started_at))} – ${esc(endTxt)}</span>` +
    `</div>` +
    `<h2>${esc(s.title)}</h2>` +
    `<p class="desc">${esc(desc)}</p>` +
    body;

  $$('#detail [data-jump-id]').forEach(btn => {
    btn.onclick = () => jumpToSighting(btn.dataset.jumpId);
  });
  $$('#detail [data-dossier-call], #detail [data-dossier-freq]').forEach(btn => {
    btn.onclick = () => actions.openStationDossier({ callsign: btn.dataset.dossierCall, freqHz: btn.dataset.dossierFreq });
  });
  $$('#detail [data-ll-freq]').forEach(btn => {
    btn.onclick = () => actions.startLiveAudio({
      receiverId: btn.dataset.llRx,
      freqHz: Number(btn.dataset.llFreq),
      mode: btn.dataset.llMode,
      label: btn.dataset.llLabel,
    });
  });

  const epToggle = $('#toggle-ep-voice');
  if (epToggle) {
    epToggle.onclick = () => {
      const more = $('#ep-voice-more');
      if (!more) return;
      const expanded = epToggle.dataset.expanded === 'true';
      more.hidden = expanded;
      epToggle.dataset.expanded = String(!expanded);
      const totalVoice = obs.filter(o => o.kind === 'voice').length;
      epToggle.textContent = expanded ? `Show all ${totalVoice} turns` : 'Show fewer turns';
      if (!expanded) bindAudioPlayers(more);
    };
  }

  bindAudioPlayers($('#detail'));

  // WEB-BUG-13: Interactive MapLibre inset (primary track + source-scoped background ADS-B ≤ 24h).
  const geoWrap = $('#detail-geo-wrap');
  if (geoConfig && geoWrap) {
    const startMs = Date.parse(s.started_at);
    const lastMs = Math.max(startMs, Date.parse(s.last_seen_at) || startMs);
    mountDetailMap(geoWrap, {
      key: s.id,
      sightingId: s.id,
      primaryPoints: pts,
      primaryLabel: geoConfig.primaryLabel,
      primaryIcao: geoConfig.primaryIcao,
      orbitBox: geoConfig.orbitBox,
      ptsTotal,
      fromMs: Number.isFinite(startMs) ? startMs - 180_000 : null,
      toMs: Number.isFinite(lastMs) ? lastMs + 60_000 : null,
      source: state.source !== 'all' ? state.source : recordSource(s),
      onOpenOnMap: () =>
        actions.openOnMap({
          fromMs: Number.isFinite(startMs) ? startMs - 180_000 : null,
          toMs: Number.isFinite(lastMs) ? lastMs + 60_000 : null,
          icao: geoConfig.primaryIcao,
          cursorMs: Number.isFinite(lastMs) ? lastMs : null,
          sightingId: s.id,
          orbitBox: geoConfig.orbitBox,
        }),
    });
  }

  // WEB-BUG-3: If episode has a triage child without a directly attached capture PNG, check the child for spectrogram.png.
  if (triageSpecLookupId) {
    const cachedChild = cacheGet(triageSpecLookupId);
    const lookupPromise = cachedChild
      ? Promise.resolve(cachedChild)
      : fetchJson('/api/v1/sightings/' + encodeURIComponent(triageSpecLookupId))
          .then(r => {
            if (r.sighting) cachePut(triageSpecLookupId, r.sighting);
            return r.sighting || null;
          })
          .catch(() => null);
    lookupPromise.then(childDetail => {
      if (!childDetail || state.renderedDetailId !== s.id || !isSightingsVisible()) return;
      const match = (childDetail.observations || []).map(o => ({ obs: o, url: findSpecUrl(o) })).find(x => x.url);
      const visWrap = $('#episode-capture-vis');
      if (match && visWrap) {
        visWrap.innerHTML =
          `<img class="spec-img" src="${esc(match.url)}" alt="Capture spectrogram">` +
          `<div class="figfoot"><span>${esc(fmtMHz(match.obs.freq_hz))} · ${esc(match.obs.band || 'rf')} · ${esc(match.obs.receiver_id || '—')}</span><span>${esc(fmtClockSec(match.obs.ts))}</span></div>`;
      }
    });
  }

  // Channel waterfall with receiver coverage gaps (clamp window <= 7d backend max).
  const wfCanvas = $('#detail-wf');
  if (wfCanvas && wfConfig) {
    const toMs = new Date(s.last_seen_at).getTime() + 120_000;
    const rawFromMs = new Date(s.started_at).getTime() - 120_000;
    const fromMs = Math.max(rawFromMs, toMs - MAX_HEATMAP_WINDOW_MS);
    const from = new Date(fromMs).toISOString();
    const to = new Date(toMs).toISOString();
    const qs = new URLSearchParams({ from, to, source: wfConfig.source, max_tiles: '4000' });
    if (wfConfig.band) qs.set('band', wfConfig.band);
    const covQs = new URLSearchParams({ from, to, source: wfConfig.source });
    const draw = (tiles, coverage) => {
      if (state.renderedDetailId !== s.id || !wfCanvas.isConnected) return;
      try {
        drawPsdWaterfall(wfCanvas, tiles, {
          centerFreqHz: wfConfig.freqHz,
          layer: state.heatmapLayer,
          coverage,
          directoryChannels: directoryChannels(),
          fromMs,
          toMs,
          interactive: true,
          source: wfConfig.source,
          onFilterSightings: (freqHz, band) => actions.filterSightings(freqHz, band),
        });
      } catch (err) {
        console.warn('detail waterfall render failed:', err);
      }
    };
    Promise.all([
      fetchJson('/api/v1/heatmap?' + qs.toString()).then(r => r.tiles || []).catch(() => []),
      fetchJson('/api/v1/coverage?' + covQs.toString()).catch(() => null),
    ]).then(([tiles, coverage]) => draw(tiles, coverage));
  }
}

// ── Histogram brushing + filter reset ────────────────────────────────────
export function initTimelineEvents() {
  // WEB-BUG-7: Freeze axis bounds during pointer-drag brushing so the time axis never drifts mid-drag.
  let dragStart = null;
  const hist = $('#hist');
  const histPos = e => {
    const box = hist.getBoundingClientRect();
    const frac = Math.max(0, Math.min(1, (e.clientX - box.left) / Math.max(1, box.width)));
    return state.histBaseMs + frac * state.histSpanMs;
  };
  hist.onpointerdown = e => {
    state.isBrushing = true;
    dragStart = histPos(e);
    e.target.closest('svg').setPointerCapture(e.pointerId);
  };
  hist.onpointermove = e => {
    if (dragStart !== null) {
      state.brush = [dragStart, histPos(e)].sort((a, b) => a - b);
      renderHist();
      renderTimeline(false);
    }
  };
  hist.onpointerup = e => {
    if (dragStart !== null) {
      const p = histPos(e);
      state.brush = Math.abs(p - dragStart) < state.histSpanMs / 100 ? null : [dragStart, p].sort((a, b) => a - b);
      dragStart = null;
      state.isBrushing = false;
      renderHist();
      renderTimeline(false);
    }
  };
  hist.onpointercancel = () => {
    dragStart = null;
    state.isBrushing = false;
  };
  $('#reset-brush').onclick = () => {
    const hadDeepLink = !!(state.fromIso || state.toIso || state.bandFilter || state.receiverFilter || state.bundleFilter);
    state.brush = null;
    state.freqHz = null;
    state.fromIso = '';
    state.toIso = '';
    state.bandFilter = '';
    state.receiverFilter = '';
    state.bundleFilter = '';
    syncUrl();
    if (hadDeepLink) {
      state.unfilteredSightings = [];
      loadSightings();
    } else {
      renderHist();
      renderTimeline(false);
    }
  };
}
