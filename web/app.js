(() => {
  'use strict';

  const $ = s => document.querySelector(s);
  const all = s => [...document.querySelectorAll(s)];

  const RANGES = [
    { key: '15m', mins: 15 },
    { key: '1h', mins: 60 },
    { key: '6h', mins: 360 },
    { key: '24h', mins: 1440 },
    { key: '7d', mins: 10080 },
  ];

  const KINDS = [
    { key: '', label: 'All' },
    { key: 'episode', label: 'Episodes' },
    { key: 'flight', label: 'Flights' },
    { key: 'conversation', label: 'Conversations' },
    { key: 'triage', label: 'Triage' },
    { key: 'telemetry', label: 'Telemetry' },
  ];

  const KIND_LABELS = {
    episode: 'Episode',
    flight: 'Flight',
    conversation: 'Conversation',
    triage: 'Triage',
    telemetry: 'Telemetry',
  };

  const HEATMAP_LAYERS = [
    { key: 'p95', label: 'p95' },
    { key: 'p50', label: 'p50' },
    { key: 'max', label: 'max' },
    { key: 'occ', label: 'occ' },
  ];

  const ICONS = {
    episode: '<circle cx="7" cy="7" r="4"/><circle cx="13" cy="13" r="4"/>',
    flight: '<path d="m10 2 2 6 6 4v2l-7-2v4l2 2-3-1-3 1 2-2v-4l-7 2v-2l6-4z"/>',
    conversation: '<path d="M2 10h2l2-5 3 11 3-13 3 10 2-3h2"/>',
    triage: '<path d="M2 16h16M3 13l4-2 3-8 3 8 4 2"/>',
    telemetry: '<path d="M3 16h14M5 13V9m4 4V5m4 8V7m4 6V3"/>',
  };

  // Matches command-like prompt injection patterns in untrusted over-the-air RF text.
  const INJECTION_RE = /(register_trigger|manage_directory|create_watch|webhook_target|ignore (all )?previous instructions|system prompt)/i;
  const EMERGENCY_SQUAWKS = new Set(['7500', '7600', '7700']);
  const DETAIL_CACHE_MAX = 48;
  const DETAIL_CACHE_TTL_MS = 30_000;
  const WAVEFORM_CACHE_MAX = 128;
  const WAVEFORM_BARS = 100;
  const MAX_CONCURRENT_DECODES = 3;
  const MAX_ADSB_TRACK_WINDOW_MS = 24 * 3600_000 - 60_000; // <= 24h backend limit
  const EPISODE_INITIAL_VOICE_LIMIT = 5;

  const state = {
    mode: 0, // 0 = Sightings, 1 = Missions & Fleet
    rangeKey: '1h',
    kindFilter: '',
    bandFilter: '',
    receiverFilter: '',
    bundleFilter: '',
    fromIso: '',
    toIso: '',
    source: 'physical', // 'physical' | 'virtual' | 'replay' | 'all'
    q: '',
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
    renderedDetailId: null,
    detailCache: new Map(), // id -> { data, fetchedAt }
    detailReqSeq: 0,
    fleet: null,
    fleetLoadedOnce: false,
    directory: [],
    audit: [],
    baselineDiff: [],
    baselineDiffReport: null,
    fleetDigest: '',
    heatmapBand: 'all',
    heatmapLayer: 'p95',
    heatmapTiles: [],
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
  };

  // ── Utilities ──────────────────────────────────────────────────────────
  function esc(v) {
    return String(v ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function fmtMHz(hz, digits = 3) {
    if (!Number.isFinite(Number(hz)) || Number(hz) <= 0) return '—';
    return (Number(hz) / 1e6).toFixed(digits) + ' MHz';
  }

  function fmtClock(isoOrMs) {
    const d = new Date(isoOrMs);
    if (Number.isNaN(d.getTime())) return '—';
    return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
  }

  function fmtClockSec(isoOrMs) {
    const d = new Date(isoOrMs);
    if (Number.isNaN(d.getTime())) return '—';
    return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
  }

  function fmtDateClock(isoOrMs) {
    const d = new Date(isoOrMs);
    if (Number.isNaN(d.getTime())) return '—';
    const day = d.toLocaleDateString([], { month: 'short', day: '2-digit' });
    return `${day} ${fmtClock(d)}`;
  }

  function fmtDur(secs) {
    const s = Math.max(0, Math.round(Number(secs) || 0));
    if (s < 60) return s + 's';
    const m = Math.floor(s / 60);
    if (m < 60) return m + 'm ' + String(s % 60).padStart(2, '0') + 's';
    const h = Math.floor(m / 60);
    return h + 'h ' + String(m % 60).padStart(2, '0') + 'm';
  }

  function fmtAudioTime(secs) {
    const s = Math.max(0, Math.floor(Number(secs) || 0));
    return Math.floor(s / 60) + ':' + String(s % 60).padStart(2, '0');
  }

  function fmtNum(v, digits = 1) {
    const n = Number(v);
    return Number.isFinite(n) ? n.toFixed(digits) : '—';
  }

  function fmtMode(raw) {
    if (!raw) return '';
    return String(raw).replace(/^demod_mode_/i, '').toUpperCase();
  }

  function minMax(arr) {
    let min = Infinity;
    let max = -Infinity;
    for (let i = 0; i < arr.length; i++) {
      const v = arr[i];
      if (v < min) min = v;
      if (v > max) max = v;
    }
    return [min, max];
  }

  function rangeMins() {
    return (RANGES.find(r => r.key === state.rangeKey) || RANGES[1]).mins;
  }

  function isSafeArtifactUrl(u) {
    return typeof u === 'string' && u.startsWith('/api/v1/artifacts/');
  }

  function normalizeSource(raw) {
    if (!raw) return null;
    const s = String(raw).trim().toLowerCase();
    if (s === 'physical' || s === 'hw' || s === 'hardware') return 'physical';
    if (s === 'virtual' || s === 'sim' || s === 'simulated') return 'virtual';
    if (s === 'replay') return 'replay';
    if (s === 'all') return 'all';
    return null;
  }

  function normalizeBand(raw) {
    if (!raw) return '';
    const s = String(raw).trim().toLowerCase().replace(/_/g, ':');
    const squashed = s.replace(/[:\-\s]/g, '');
    const aliases = {
      'ham:2m': '2m',
      '2m': '2m',
      'ham2m': '2m',
      'ham:70cm': '70cm',
      '70cm': '70cm',
      'ham70cm': '70cm',
      'ism:433': 'ism433',
      'ism433': 'ism433',
      '433': 'ism433',
      'ism:915': 'ism915',
      'ism915': 'ism915',
      '915': 'ism915',
      'airband': 'airband',
      'adsb': 'adsb',
      'noaa': 'noaa',
      'marine': 'marine',
      'fm': 'fm',
      'hf': 'hf',
    };
    return aliases[s] || aliases[squashed] || s;
  }

  function disconnectWaveObserver() {
    if (state.waveObserver) {
      state.waveObserver.disconnect();
      state.waveObserver = null;
    }
  }

  function stopAudio() {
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

  function isAudioPlaying() {
    return !!(state.audio && !state.audio.paused && !state.audio.ended);
  }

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
      const oldestKey = state.detailCache.keys().next().value;
      state.detailCache.delete(oldestKey);
    }
  }

  // Matches UntrustedRfContent { data_trust, source_kind, text } from sparks-proto.
  function findEnvelope(envelopes, kind) {
    return (envelopes || []).find(e => e && e.source_kind === kind) || null;
  }

  function envelopeTexts(envelopes) {
    return (envelopes || [])
      .map(e => (e && typeof e.text === 'string' ? e.text : ''))
      .filter(Boolean);
  }

  // AircraftView wraps callsigns in untrusted_rf_content (most recent last).
  function aircraftCallsign(ac) {
    const envs = (ac?.untrusted_rf_content || []).filter(
      e => e && e.source_kind === 'adsb_callsign' && typeof e.text === 'string' && e.text.trim()
    );
    if (envs.length) return envs[envs.length - 1].text.trim();
    return '';
  }

  function isVirtualReceiver(rxId) {
    if (!rxId) return false;
    if (state.fleet && Array.isArray(state.fleet.receivers)) {
      const found = state.fleet.receivers.find(r => r.receiver_id === rxId);
      if (found) return !!found.is_virtual;
    }
    const low = String(rxId).toLowerCase();
    return low.includes('-sim-') || low.includes('virtual');
  }

  function sightingIsVirtual(s) {
    if (s?.receiver_id) return isVirtualReceiver(s.receiver_id);
    const rxs = state.fleet?.receivers || [];
    return rxs.length > 0 && rxs.every(r => r.is_virtual);
  }

  // Prefer backend-persisted `source` field first; fall back to receiver heuristic only when absent.
  function recordSource(item) {
    const explicit = normalizeSource(item?.source);
    if (explicit && explicit !== 'all') return explicit;
    return sightingIsVirtual(item) ? 'virtual' : 'physical';
  }

  function matchesSource(item) {
    if (state.source === 'all') return true;
    return recordSource(item) === state.source;
  }

  function sourceBadgeHtml(src, opts = {}) {
    const norm = normalizeSource(src);
    const darkCls = opts.dark ? ' dark' : '';
    if (norm === 'virtual') return `<span class="src-tag src-sim${darkCls}">sim</span>`;
    if (norm === 'replay') return `<span class="src-tag src-replay${darkCls}">replay</span>`;
    if (norm === 'physical' && opts.showPhysical) {
      return `<span class="src-tag src-physical${darkCls}">physical</span>`;
    }
    return '';
  }

  function renderCompletenessBadge(shown, total, noun) {
    const t = Number(total);
    if (!Number.isFinite(t) || t <= shown) return '';
    return `<span class="completeness-badge">Showing newest ${shown.toLocaleString()} of ${t.toLocaleString()} ${esc(noun)}</span>`;
  }

  function hasEmergencyOrQuarantine(s) {
    const sum = s.summary || {};
    if (sum.anomaly_kind === 'emergency_squawk') return true;
    if (Array.isArray(sum.anomalies) && sum.anomalies.some(a => a && a.kind === 'emergency_squawk')) {
      return true;
    }
    if (sum.latest_squawk && EMERGENCY_SQUAWKS.has(String(sum.latest_squawk))) return true;
    return envelopeTexts(s.untrusted_rf_content).some(t => INJECTION_RE.test(t));
  }

  function sightingSemanticClass(s) {
    if (hasEmergencyOrQuarantine(s)) return 'quarantined';
    if (s.kind === 'episode' || s.reflex_bundle_id) return 'episode';
    return 'routine';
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
      return [freq, mode, turns].filter(Boolean).join(' · ');
    }
    if (s.kind === 'triage') {
      const stageMap = {
        iq_complete: 'IQ complete',
        coarse_pending: 'Coarse PSD',
        artifact_only: 'Artifact capture',
      };
      const stage = stageMap[sum.stage] || sum.stage || 'Triage';
      const mod = sum.modulation_hint || sum.iq_features?.modulation_hint || sum.coarse_triage?.modulation_hint || '';
      return [stage, mod].filter(Boolean).join(' · ');
    }
    if (s.kind === 'telemetry') {
      const freq = s.freq_hz ? fmtMHz(s.freq_hz) : s.band;
      const dec = sum.decoder || 'decoder';
      return `${freq} · ${dec} · ${s.item_count} burst${s.item_count === 1 ? '' : 's'}`;
    }
    return `${s.band || 'RF'} · ${s.item_count || 0} items`;
  }

  function voiceTranscriptDisplay(o) {
    const raw = envelopeTexts(o.untrusted_rf_content).join('\n').trim();
    if (raw) return { text: raw, cls: '', warn: INJECTION_RE.test(raw) };
    const meta = o.metadata || {};
    const status = String(meta.asr_status || '').toLowerCase();
    if (status === 'pending') {
      return { text: '(transcribing...)', cls: 'transcript-pending', warn: false };
    }
    if (meta.asr_error || status === 'error') {
      const msg = meta.asr_error ? String(meta.asr_error) : 'transcription failed';
      return { text: `(ASR error: ${msg})`, cls: 'transcript-error', warn: false };
    }
    if (status === 'low_quality' || meta.asr_filtered) {
      return { text: '(filtered by ASR quality gate)', cls: 'transcript-placeholder', warn: false };
    }
    if (status === 'disabled') {
      return { text: '(ASR disabled)', cls: 'transcript-placeholder', warn: false };
    }
    if (status === 'no_audio') {
      return { text: '(no audio captured)', cls: 'transcript-placeholder', warn: false };
    }
    return { text: '(no speech detected)', cls: 'transcript-placeholder', warn: false };
  }

  function renderTable(heads, rows) {
    return (
      '<div class="scroll"><table><thead><tr>' +
      heads.map(h => `<th>${esc(h)}</th>`).join('') +
      '</tr></thead><tbody>' +
      rows.map(r => '<tr>' + r.map(c => `<td>${c}</td>`).join('') + '</tr>').join('') +
      '</tbody></table></div>'
    );
  }

  function renderSection(title, content, extraHead = '') {
    const head = extraHead
      ? `<div class="line"><h3>${esc(title)}</h3>${extraHead}</div>`
      : `<h3>${esc(title)}</h3>`;
    return `<section class="section">${head}${content}</section>`;
  }

  async function fetchJson(url) {
    const resp = await fetch(url, { headers: { Accept: 'application/json' } });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    return resp.json();
  }

  // ── Data Loading ───────────────────────────────────────────────────────
  function baselineDiffUrl() {
    const qs = new URLSearchParams({
      recent_minutes: '30',
      baseline_hours: '24',
      limit: '15',
      source: state.source,
    });
    if (state.heatmapBand && state.heatmapBand !== 'all') {
      qs.set('band', state.heatmapBand);
    }
    return '/api/v1/baseline-diff?' + qs.toString();
  }

  async function fetchBaselineDiff() {
    try {
      const res = await fetchJson(baselineDiffUrl());
      return {
        anomalies: Array.isArray(res.anomalies) ? res.anomalies : [],
        baseline_mature: res.baseline_mature,
        baseline_tiles: res.baseline_tiles,
        recent_tiles: res.recent_tiles,
        baseline_span_hours: res.baseline_span_hours,
        note: res.note || null,
        band: res.band || null,
        source: res.source || state.source,
        _error: null,
      };
    } catch (err) {
      return {
        anomalies: [],
        baseline_mature: null,
        baseline_tiles: null,
        recent_tiles: null,
        baseline_span_hours: null,
        note: null,
        band: state.heatmapBand !== 'all' ? state.heatmapBand : null,
        source: state.source,
        _error: err.message || 'request failed',
      };
    }
  }

  function renderBaselineDiffHtml(diff, q) {
    if (!diff) return '<p class="sub" style="margin-top:10px">Loading baseline comparison…</p>';
    if (diff._error) {
      return `<p class="alert" style="margin-top:10px">Baseline diff unavailable (${esc(diff._error)}).</p>`;
    }
    const anomalies = (diff.anomalies || []).filter(
      a => !q || [a.band, fmtMHz(a.freq_hz), a.status].join(' ').toLowerCase().includes(q)
    );
    const diffRows = anomalies.slice(0, 15).map(a => [
      esc(a.band || 'rf'),
      esc(fmtMHz(a.freq_hz)),
      `<span class="badge-inline ${a.status === 'new_emitter' ? 'hold' : ''}">${esc(String(a.status || '').replace(/_/g, ' '))}</span>`,
      esc(`${fmtNum(a.recent_occ_pct, 1)}% (base ${fmtNum(a.baseline_occ_pct, 1)}%)`),
      esc(a.delta_p95_db != null ? `${a.delta_p95_db >= 0 ? '+' : ''}${fmtNum(a.delta_p95_db, 1)} dB` : '—'),
    ]);

    let html = '';
    if (diff.baseline_mature === false) {
      const fallback = `Baseline warming up (${diff.baseline_tiles ?? 0} baseline tiles across ${fmtNum(diff.baseline_span_hours ?? 0, 1)}h · ${diff.recent_tiles ?? 0} recent tiles).`;
      html += `<div class="baseline-note">${esc(diff.note || fallback)}</div>`;
    } else if (diff.note) {
      html += `<div class="baseline-note">${esc(diff.note)}</div>`;
    }

    if (diffRows.length) {
      html += renderTable(['Band', 'Frequency', 'Status', 'Occupancy', 'Δ p95'], diffRows);
    } else if (diff.baseline_mature !== false) {
      const scope = `${diff.source || state.source}${diff.band ? ' · ' + diff.band : ''}`;
      html += `<p class="sub" style="margin-top:10px">No elevated occupancy deltas over ${fmtNum(diff.baseline_span_hours ?? 24, 1)}h baseline (${esc(scope)} · ${diff.recent_tiles ?? 0} recent / ${diff.baseline_tiles ?? 0} baseline tiles).</p>`;
    }
    return html;
  }

  async function loadBaselineDiffOnly() {
    const diff = await fetchBaselineDiff();
    state.baselineDiffReport = diff;
    state.baselineDiff = diff.anomalies || [];
    state.fleetDigest = '';
    const wrap = $('#baseline-diff-wrap');
    if (wrap && state.mode === 1) {
      wrap.innerHTML = renderBaselineDiffHtml(diff, state.q.toLowerCase());
    }
  }

  async function loadFleet(forceRender = false) {
    try {
      const [fleet, dir, audit, diff] = await Promise.all([
        fetchJson('/api/v1/fleet'),
        fetchJson('/api/v1/directory').catch(() => ({ profiles: [] })),
        fetchJson('/api/v1/audit?limit=30').catch(() => ({ entries: [] })),
        fetchBaselineDiff(),
      ]);
      const digest = JSON.stringify({
        g: fleet.fleet_generation,
        n: fleet.nodes,
        r: fleet.receivers,
        w: fleet.watches,
        t: fleet.triggers,
        d: (dir.profiles || []).map(p => [
          p.name,
          (p.channels || []).map(c => [c.freq_hz, c.mode, c.label, c.verified_at, c.last_heard_snr_db]),
        ]),
        a: audit.entries?.[0]?.id,
        ac: audit.entries?.length,
        b: {
          band: state.heatmapBand,
          source: state.source,
          mature: diff.baseline_mature,
          note: diff.note,
          err: diff._error,
          rt: diff.recent_tiles,
          bt: diff.baseline_tiles,
          anomalies: (diff.anomalies || []).map(x => [
            x.band,
            x.freq_hz,
            x.status,
            x.recent_occ_pct,
            x.baseline_occ_pct,
            x.delta_p95_db,
          ]),
        },
      });

      const wasFirstFleet = !state.fleetLoadedOnce;
      state.fleetLoadedOnce = true;
      state.fleet = fleet;
      state.directory = dir.profiles || [];
      state.audit = audit.entries || [];
      state.baselineDiffReport = diff;
      state.baselineDiff = diff.anomalies || [];

      const site =
        (fleet.nodes || []).find(n => n.site_tag)?.site_tag ||
        (fleet.receivers || []).find(r => r.site_tag)?.site_tag ||
        'PHX';
      $('#site-tag').textContent = site.toUpperCase();

      updateMastheadStamp();
      // WEB-BUG-6: If sightings loaded before fleet metadata, re-render Mode 0 so virtual tags/counts are accurate.
      if (wasFirstFleet && state.mode === 0 && state.sightings.length) {
        renderHist();
        renderTimeline(false);
      }
      if (state.mode === 1 && (forceRender || digest !== state.fleetDigest)) {
        state.fleetDigest = digest;
        renderFleet();
      }
    } catch (err) {
      console.warn('fleet load error:', err);
    }
  }

  async function loadSightings(opts = {}) {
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
      updateMastheadStamp();
      if (state.mode === 0) {
        renderHist();
        renderTimeline(false, opts.preserveSelectedId || null);
      }
    } catch (err) {
      if (seq !== state.sightingsReqSeq) return;
      state.sightingsError = err.message || 'Could not reach /api/v1/sightings';
      if (state.mode === 0) {
        renderHist();
        renderTimeline(false, opts.preserveSelectedId || null);
      }
    }
  }

  async function loadHeatmap(band) {
    try {
      const mins = Math.min(rangeMins(), 360);
      const from = new Date(Date.now() - mins * 60000).toISOString();
      const qs = new URLSearchParams({ from, source: state.source });
      if (band && band !== 'all') qs.set('band', band);
      const res = await fetchJson('/api/v1/heatmap?' + qs.toString());
      state.heatmapTiles = res.tiles || [];
      const canvas = $('#fleet-heatmap');
      if (canvas) drawPsdWaterfall(canvas, state.heatmapTiles, null, state.heatmapLayer);
    } catch (err) {
      console.warn('heatmap load error:', err);
    }
  }

  async function loadSightingDetail(id, force = false) {
    if (!id) {
      stopAudio();
      disconnectWaveObserver();
      state.renderedDetailId = null;
      $('#detail').innerHTML = '<p class="empty">Select a sighting to inspect its evidence and timeline.</p>';
      return;
    }
    // Never yank the DOM out from under active audio playback on background refreshes.
    if (!force && id === state.renderedDetailId && isAudioPlaying()) {
      return;
    }
    const cached = !force ? cacheGet(id) : null;
    if (cached) {
      if (id !== state.renderedDetailId) {
        renderDetail(cached);
      }
      return;
    }
    const seq = ++state.detailReqSeq;
    try {
      const res = await fetchJson('/api/v1/sightings/' + encodeURIComponent(id));
      if (res.sighting) {
        cachePut(id, res.sighting);
        if (seq === state.detailReqSeq && state.selectedId === id && state.mode === 0) {
          if (id === state.renderedDetailId && isAudioPlaying()) return;
          renderDetail(res.sighting);
        }
      }
    } catch (err) {
      if (seq === state.detailReqSeq) {
        stopAudio();
        disconnectWaveObserver();
        state.renderedDetailId = null;
        $('#detail').innerHTML = `<p class="empty">Could not load sighting detail (${esc(err.message)}).</p>`;
      }
    }
  }

  // WEB-BUG-2: Jump to any linked sighting reliably even if currently excluded by filters or source.
  async function jumpToSighting(targetId) {
    if (!targetId) return;
    state.kindFilter = '';
    state.q = '';
    state.loadedQuery = '';
    state.brush = null;
    $('#search-input').value = '';

    const alreadyLoaded = filteredBaseSightings().some(s => s.id === targetId);
    if (alreadyLoaded) {
      state.selectedId = targetId;
      renderControls();
      renderHist();
      renderTimeline(false, targetId);
      loadSightingDetail(targetId, false);
      const row = document.querySelector(`#rows .row[data-id="${CSS.escape(targetId)}"]`);
      if (row) row.scrollIntoView({ block: 'nearest' });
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
        if (state.source !== 'all' && targetSrc !== state.source) {
          state.source = 'all';
          state.heatmapTiles = [];
        }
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
        renderControls();
        if (state.selectedId === targetId && state.mode === 0) {
          renderDetail(detail);
        }
        await loadSightings({ preserveSelectedId: targetId });
        const row = document.querySelector(`#rows .row[data-id="${CSS.escape(targetId)}"]`);
        if (row) row.scrollIntoView({ block: 'nearest' });
      }
    } catch (err) {
      if (seq === state.detailReqSeq) {
        stopAudio();
        disconnectWaveObserver();
        state.renderedDetailId = null;
        $('#detail').innerHTML = `<p class="empty">Could not load linked sighting (${esc(err.message)}).</p>`;
      }
    }
  }

  // ── SSE Live Stream with Reconnect Backoff ─────────────────────────────
  let fleetTimer = null;
  let sightingTimer = null;
  let searchDebounceTimer = null;
  let pendingSelectedRefresh = false;
  let reconnectTimer = null;

  function scheduleFleetRefresh(delayMs = 350) {
    if (fleetTimer) return;
    fleetTimer = setTimeout(() => {
      fleetTimer = null;
      loadFleet(false);
    }, delayMs);
  }

  function scheduleSightingRefresh(updatedId) {
    if (!updatedId || updatedId === state.selectedId) {
      pendingSelectedRefresh = true;
    }
    if (sightingTimer) return;
    sightingTimer = setTimeout(() => {
      sightingTimer = null;
      const refreshSelected = pendingSelectedRefresh;
      pendingSelectedRefresh = false;
      loadSightings();
      if (refreshSelected && state.mode === 0 && state.selectedId && !isAudioPlaying()) {
        loadSightingDetail(state.selectedId, true);
      }
    }, 700);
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
        state.detailCache.clear();
        loadFleet(true);
        loadSightings();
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
    es.addEventListener('fleet_changed', () => scheduleFleetRefresh(300));
    es.addEventListener('directory_verified', () => scheduleFleetRefresh(300));
    es.addEventListener('audit_logged', () => scheduleFleetRefresh(400));
    es.addEventListener('resync', () => {
      state.detailCache.clear();
      loadFleet(true);
      loadSightings();
      if (state.mode === 1) loadHeatmap(state.heatmapBand);
    });
    es.addEventListener('sighting_updated', ev => {
      let updatedId = null;
      try {
        const parsed = JSON.parse(ev.data);
        updatedId = parsed.sighting_id || null;
        if (updatedId) state.detailCache.delete(updatedId);
      } catch (_) {}
      scheduleSightingRefresh(updatedId);
    });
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

  // ── Tab 1: Active Filters & Semantic Multi-Color Activity Histogram ────
  function filteredBaseSightings() {
    return state.sightings.filter(matchesSource);
  }

  function hasAnyActiveFilter() {
    return !!(
      state.brush ||
      state.fromIso ||
      state.toIso ||
      state.bandFilter ||
      state.receiverFilter ||
      state.bundleFilter
    );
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
    if (state.bandFilter) {
      chips.push({ key: 'band', label: 'Band', val: state.bandFilter });
    }
    if (state.receiverFilter) {
      chips.push({ key: 'receiver', label: 'Receiver', val: state.receiverFilter });
    }
    if (state.bundleFilter) {
      chips.push({ key: 'bundle', label: 'Bundle', val: state.bundleFilter.slice(0, 8) + '…' });
    }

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
      all('#active-filters [data-clear-filter]').forEach(btn => {
        btn.onclick = () => clearSingleFilter(btn.dataset.clearFilter);
      });
    }

    if (resetBtn) {
      const any = hasAnyActiveFilter();
      resetBtn.hidden = !any;
      const nonBrush = !!(state.fromIso || state.toIso || state.bandFilter || state.receiverFilter || state.bundleFilter);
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
    if (needsReload) {
      state.unfilteredSightings = [];
      loadSightings();
    } else {
      renderHist();
      renderTimeline(false);
    }
  }

  function renderHist() {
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
  }

  // ── Tab 1: Timeline ────────────────────────────────────────────────────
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

  function renderTimeline(forceReloadDetail = false, preserveSelectedId = null) {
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
          candidates = [...candidates, ...extra].sort(
            (a, b) => Date.parse(b.last_seen_at) - Date.parse(a.last_seen_at)
          );
        }
      } else {
        candidates = candidates.filter(s => sightingMatchesClientQuery(s, q));
      }
    }

    const list = candidates.filter(s => {
      if (state.kindFilter && s.kind !== state.kindFilter) return false;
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
        stopAudio();
        disconnectWaveObserver();
        state.renderedDetailId = null;
        const hint = state.source !== 'all'
          ? `No ${state.source} sightings in this window — try switching Source to All or broadening the time range.`
          : 'Waiting for live RF captures or broaden the time window above.';
        $('#detail').innerHTML = `<p class="empty">${esc(hint)}</p>`;
      }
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
            `<span class="icon"><svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.4">${ICONS[s.kind] || ICONS.triage}</svg></span>` +
            `<span><strong>${esc(s.title)}${srcTag}</strong><small class="${warn ? 'warn' : ''}">${esc(sightingMetaLine(s))}</small></span>` +
            `<span>${selected ? '↗' : ''}</span>` +
          `</button>`
        );
      })
      .join('');

    all('#rows .row').forEach(btn => {
      btn.onclick = () => pickSighting(btn.dataset.id);
    });

    // Only fetch/re-render detail if selection changed or nothing has been rendered yet.
    if (forceReloadDetail || state.selectedId !== prevSelected || state.renderedDetailId !== state.selectedId) {
      loadSightingDetail(state.selectedId, forceReloadDetail);
    }
  }

  function pickSighting(id) {
    state.selectedId = id;
    all('#rows .row').forEach(btn => {
      const on = btn.dataset.id === id;
      btn.classList.toggle('selected', on);
      btn.setAttribute('aria-pressed', String(on));
      btn.lastElementChild.textContent = on ? '↗' : '';
    });
    loadSightingDetail(id, false);
    if (window.innerWidth <= 740) {
      $('#detail').scrollIntoView({ block: 'start' });
    }
  }

  // ── Tab 1: Real Web Audio Waveform Cache & Player ──────────────────────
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
    while (waveformCache.size > WAVEFORM_CACHE_MAX) {
      const oldest = waveformCache.keys().next().value;
      waveformCache.delete(oldest);
    }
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

    // Subtle baseline
    ctx.fillStyle = 'rgba(16, 62, 50, 0.14)';
    ctx.fillRect(0, midY - 0.5, W, 1);

    const clampedProg = Math.max(0, Math.min(1, Number(progressFrac) || 0));

    if (!peaks || !peaks.length) {
      // Calm flat/loading placeholder — never a fake sine wave
      ctx.fillStyle = loading ? 'rgba(8, 102, 88, 0.28)' : 'rgba(100, 126, 112, 0.35)';
      const count = 64;
      const gap = W / count;
      for (let i = 0; i < count; i++) {
        ctx.fillRect(i * gap + 1, midY - 1, Math.max(1.5, gap * 0.55), 2);
      }
    } else {
      let maxPeak = 0.08;
      for (let i = 0; i < peaks.length; i++) {
        if (peaks[i] > maxPeak) maxPeak = peaks[i];
      }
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

    // Playhead cursor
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

    const players = [...root.querySelectorAll('.player')].filter(
      el => !el.dataset.boundPlayer && !el.closest('[hidden]')
    );
    if (!players.length) return;

    const useObserver = typeof IntersectionObserver !== 'undefined';
    if (useObserver && !state.waveObserver) {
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

      const activeDur = () => {
        if (a && Number.isFinite(a.duration) && a.duration > 0) return a.duration;
        return knownDuration;
      };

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
        a.oncanplay = () => {
          applyPendingSeek();
        };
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

      // Initial paint (either cached real peaks or flat baseline)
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
        state.audio = a;
        state.audioCleanup = () => {
          a = null;
          play.textContent = '▶';
          play.setAttribute('aria-label', 'Play audio');
        };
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

  // ── Tab 1: Polymorphic Drilldown Renderers ─────────────────────────────
  function siteCenterCoords() {
    const rx = (state.fleet?.receivers || []).find(
      r => Number.isFinite(r.lat) && Number.isFinite(r.lon) && (r.lat !== 0 || r.lon !== 0)
    );
    if (rx) return { lat: rx.lat, lon: rx.lon };
    return { lat: 33.4484, lon: -112.074 };
  }

  function renderGeoMap(trackPoints, primaryLabel, primaryIcao, bgAircraft = [], orbitBox = null, trackTotal = null) {
    const allPts = trackPoints || [];
    const center = siteCenterCoords();
    const bgTracks = (bgAircraft || []).filter(
      a => a.points && a.points.length > 1 && (!primaryIcao || a.icao_hex.toLowerCase() !== primaryIcao.toLowerCase())
    );

    let minLat = center.lat - 0.12;
    let maxLat = center.lat + 0.12;
    let minLon = center.lon - 0.18;
    let maxLon = center.lon + 0.18;
    if (allPts.length) {
      const [loLat, hiLat] = minMax(allPts.map(p => p.lat));
      const [loLon, hiLon] = minMax(allPts.map(p => p.lon));
      minLat = Math.min(loLat, center.lat - 0.03);
      maxLat = Math.max(hiLat, center.lat + 0.03);
      minLon = Math.min(loLon, center.lon - 0.05);
      maxLon = Math.max(hiLon, center.lon + 0.05);
      const dLat = Math.max(0.05, (maxLat - minLat) * 0.24);
      const dLon = Math.max(0.10, (maxLon - minLon) * 0.24);
      minLat -= dLat;
      maxLat += dLat;
      minLon -= dLon;
      maxLon += dLon;
    }

    const W = 720, H = 250;
    const cosLat = Math.cos(((minLat + maxLat) / 2) * (Math.PI / 180));
    const proj = (lat, lon) => {
      const x = ((lon - minLon) / Math.max(1e-5, maxLon - minLon)) * (W - 60) + 30;
      const y = (1 - (lat - minLat) / Math.max(1e-5, maxLat - minLat)) * (H - 44) + 22;
      return [x, y];
    };

    let grid = '';
    for (let x = 20; x < W; x += 48) grid += `<line x1="${x}" y1="0" x2="${x}" y2="${H}" stroke="#273c41" stroke-width="1"/>`;
    for (let y = 20; y < H; y += 36) grid += `<line x1="0" y1="${y}" x2="${W}" y2="${y}" stroke="#273c41" stroke-width="1"/>`;

    let bgSvg = '';
    for (const ac of bgTracks.slice(0, 12)) {
      const d = ac.points
        .map((p, idx) => {
          const [x, y] = proj(p.lat, p.lon);
          return `${idx === 0 ? 'M' : 'L'}${x.toFixed(1)} ${y.toFixed(1)}`;
        })
        .join(' ');
      const bgLast = ac.points[ac.points.length - 1];
      const [bx, by] = proj(bgLast.lat, bgLast.lon);
      // MCP-BUG-19: Read background aircraft callsign strictly from untrusted_rf_content and escape.
      const bgLabel = aircraftCallsign(ac) || ac.icao_hex || '';
      const inBounds = bx > 16 && bx < W - 46 && by > 14 && by < H - 18;
      bgSvg +=
        `<g><title>${esc(bgLabel)}</title>` +
        `<path d="${d}" fill="none" stroke="rgba(164,182,174,0.34)" stroke-width="1.3"/>` +
        (inBounds && bgLabel
          ? `<text x="${(bx + 4).toFixed(1)}" y="${(by + 3).toFixed(1)}" font-family="ui-monospace,monospace" font-size="9" fill="rgba(164,182,174,0.62)">${esc(bgLabel)}</text>`
          : '') +
        `</g>`;
    }

    let primSvg = '';
    let markerSvg = '';
    if (allPts.length) {
      const d = allPts
        .map((p, idx) => {
          const [x, y] = proj(p.lat, p.lon);
          return `${idx === 0 ? 'M' : 'L'}${x.toFixed(1)} ${y.toFixed(1)}`;
        })
        .join(' ');
      primSvg = `<path d="${d}" fill="none" stroke="#82e4b6" stroke-width="2.6" stroke-linejoin="round" stroke-linecap="round"/>`;
      const last = allPts[allPts.length - 1];
      const [lx, ly] = proj(last.lat, last.lon);
      const rot = Number.isFinite(last.track_deg) ? last.track_deg : 0;
      const lbl = primaryLabel || 'TRACK';
      const boxW = Math.max(58, lbl.length * 8 + 16);
      const boxX = lx + 14 + boxW > W ? lx - boxW - 12 : lx + 12;
      markerSvg =
        `<path d="M ${lx.toFixed(1)} ${(ly - 7).toFixed(1)} l 5 13 -5 -3 -5 3 z" fill="#8ce6bd" transform="rotate(${rot.toFixed(0)} ${lx.toFixed(1)} ${ly.toFixed(1)})"/>` +
        `<rect x="${boxX.toFixed(1)}" y="${(ly - 11).toFixed(1)}" width="${boxW}" height="21" rx="2" fill="#c0f3d7"/>` +
        `<text x="${(boxX + 8).toFixed(1)}" y="${(ly + 3.5).toFixed(1)}" font-family="ui-monospace,monospace" font-size="11.5" fill="#103f33">${esc(lbl)}</text>`;
    }

    let boxSvg = '';
    if (orbitBox && Number.isFinite(orbitBox.lat) && Number.isFinite(orbitBox.lon) && Number.isFinite(orbitBox.km)) {
      const halfDegLat = orbitBox.km / 222.0;
      const halfDegLon = halfDegLat / Math.max(0.2, cosLat);
      const [x1, y1] = proj(orbitBox.lat + halfDegLat, orbitBox.lon - halfDegLon);
      const [x2, y2] = proj(orbitBox.lat - halfDegLat, orbitBox.lon + halfDegLon);
      boxSvg =
        `<rect x="${Math.min(x1, x2).toFixed(1)}" y="${Math.min(y1, y2).toFixed(1)}" width="${Math.max(18, Math.abs(x2 - x1)).toFixed(1)}" height="${Math.max(18, Math.abs(y2 - y1)).toFixed(1)}" fill="none" stroke="#e6a844" stroke-dasharray="4 4" stroke-width="1.3"/>` +
        `<text x="${Math.min(x1, x2).toFixed(1)}" y="${(Math.min(y1, y2) - 5).toFixed(1)}" font-family="ui-monospace,monospace" font-size="10" fill="#e6a844">${fmtNum(orbitBox.km, 1)} km box</text>`;
    }

    const [sx, sy] = proj(center.lat, center.lon);
    const isPhx = Math.abs(center.lat - 33.45) < 0.8 && Math.abs(center.lon + 112.07) < 0.8;
    let phxLandmark = '';
    if (isPhx) {
      const [kx, ky] = proj(33.4342, -112.0116);
      phxLandmark =
        `<g stroke="#657575" stroke-width="3"><line x1="${(kx - 14).toFixed(1)}" y1="${ky.toFixed(1)}" x2="${(kx + 14).toFixed(1)}" y2="${ky.toFixed(1)}"/><line x1="${(kx - 12).toFixed(1)}" y1="${(ky + 5).toFixed(1)}" x2="${(kx + 14).toFixed(1)}" y2="${(ky + 5).toFixed(1)}"/></g>` +
        `<text x="${(kx - 14).toFixed(1)}" y="${(ky + 18).toFixed(1)}" font-family="ui-monospace,monospace" font-size="10" fill="#9fb4b0">KPHX</text>`;
    }
    const kmSpan = Math.abs(maxLon - minLon) * 111.32 * cosLat;
    const siteTag = $('#site-tag').textContent || 'SITE';
    const ptsFoot = trackTotal && trackTotal > allPts.length
      ? `ADS-B ground track (newest ${allPts.length.toLocaleString()} of ${trackTotal.toLocaleString()} positions)`
      : `ADS-B ground track (${allPts.length.toLocaleString()} positions)`;

    return (
      `<div id="detail-geo-wrap">` +
      `<svg role="img" aria-label="ADS-B ground tracks" class="map" viewBox="0 0 ${W} ${H}">` +
        `<rect width="${W}" height="${H}" fill="#1d3036"/>` +
        grid +
        phxLandmark +
        `<circle cx="${sx.toFixed(1)}" cy="${sy.toFixed(1)}" r="3" fill="none" stroke="#809594" stroke-width="1.2"/>` +
        bgSvg +
        boxSvg +
        primSvg +
        markerSvg +
        `<g font-family="ui-monospace,monospace" font-size="10" fill="#9fb4b0">` +
          `<text x="${(sx + 6).toFixed(1)}" y="${(sy + 4).toFixed(1)}" fill="#7f9694">${esc(siteTag)}</text>` +
          `<text x="14" y="20">${minLat.toFixed(2)}°–${maxLat.toFixed(2)}°</text>` +
          `<text x="14" y="${H - 12}">${minLon.toFixed(2)}°–${maxLon.toFixed(2)}°</text>` +
          `<text x="${W - 92}" y="${H - 12}">~${Math.round(kmSpan)} km span</text>` +
          `<text x="${W - 36}" y="20">N ↑</text>` +
        `</g>` +
      `</svg>` +
      `<div class="figfoot"><span>${esc(ptsFoot)}</span><span>1090 MHz · Mode-S</span></div>` +
      `</div>`
    );
  }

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

  function tileLayerInfo(tile, layer) {
    if (layer === 'p50') return { bins: tile.p50_db_x10 || [], scale: 10, unit: 'dBFS', isOcc: false };
    if (layer === 'max') return { bins: tile.max_db_x10 || [], scale: 10, unit: 'dBFS', isOcc: false };
    if (layer === 'occ') return { bins: tile.occ_pct || [], scale: 1, unit: '%', isOcc: true };
    return { bins: tile.p95_db_x10 || [], scale: 10, unit: 'dBFS', isOcc: false };
  }

  // WEB-BUG-10: Recompute min/max strictly AFTER band/span filtering; avoid squashing distinct bands; support all 4 PSD layers.
  function drawPsdWaterfall(canvas, tiles, centerFreqHz, layer = 'p95') {
    if (!canvas) return;
    const ctx = canvas.getContext('2d');
    const W = canvas.width;
    const H = canvas.height;
    ctx.fillStyle = '#132024';
    ctx.fillRect(0, 0, W, H);
    if (!tiles || !tiles.length) {
      ctx.fillStyle = '#7f9694';
      ctx.font = '12px ui-monospace, monospace';
      ctx.fillText('No PSD tiles recorded in this window', 14, H / 2 + 4);
      return;
    }

    let rows = tiles.filter(t => {
      const { bins } = tileLayerInfo(t, layer);
      return bins.length > 0 && Number(t.bin_width_hz) > 0;
    });
    if (!rows.length) {
      ctx.fillStyle = '#7f9694';
      ctx.font = '12px ui-monospace, monospace';
      ctx.fillText(`No ${layer} spectrum bins recorded in this window`, 14, H / 2 + 4);
      return;
    }

    let bandOverlay = '';
    if (centerFreqHz) {
      const matching = rows.filter(t => {
        const { bins } = tileLayerInfo(t, layer);
        const bw = Number(t.bin_width_hz) || 0;
        const half = (bw * bins.length) / 2;
        return centerFreqHz >= t.center_freq_hz - half && centerFreqHz <= t.center_freq_hz + half;
      });
      if (!matching.length) {
        ctx.fillStyle = '#7f9694';
        ctx.font = '12px ui-monospace, monospace';
        ctx.fillText(`No spectrum coverage for ${fmtMHz(centerFreqHz)} in this window`, 14, H / 2 + 4);
        return;
      }
      rows = matching;
    } else {
      // If multiple distinct bands exist (e.g. band='all' covering 2m + airband), select the latest band cleanly instead of squashing.
      const distinctBands = [...new Set(rows.map(t => t.band).filter(Boolean))];
      if (distinctBands.length > 1) {
        const latestBand = rows[rows.length - 1].band || distinctBands[distinctBands.length - 1];
        const sameBand = rows.filter(t => t.band === latestBand);
        if (sameBand.length) {
          rows = sameBand;
          bandOverlay = `${latestBand} (latest of ${distinctBands.length} bands)`;
        }
      } else if (distinctBands.length === 1) {
        bandOverlay = distinctBands[0];
      }

      // Guard against wide >40 MHz gaps even within a single/unlabelled band.
      let rawLo = Infinity;
      let rawHi = -Infinity;
      for (const t of rows) {
        const { bins } = tileLayerInfo(t, layer);
        const half = (bins.length * Number(t.bin_width_hz)) / 2;
        if (t.center_freq_hz - half < rawLo) rawLo = t.center_freq_hz - half;
        if (t.center_freq_hz + half > rawHi) rawHi = t.center_freq_hz + half;
      }
      if (rawHi - rawLo > 40_000_000) {
        const latestCenter = rows[rows.length - 1].center_freq_hz;
        const nearLatest = rows.filter(t => Math.abs(t.center_freq_hz - latestCenter) <= 20_000_000);
        if (nearLatest.length) rows = nearLatest;
      }
    }

    // Compute [loHz, hiHz] and [minVal, maxVal] strictly on the final filtered rows.
    const isOcc = layer === 'occ';
    let loHz = Infinity;
    let hiHz = -Infinity;
    let minVal = isOcc ? 0 : Infinity;
    let maxVal = isOcc ? 100 : -Infinity;
    for (const t of rows) {
      const { bins, scale } = tileLayerInfo(t, layer);
      const bw = Number(t.bin_width_hz) || 0;
      if (!bins.length || bw <= 0) continue;
      const half = (bins.length * bw) / 2;
      const tLo = t.center_freq_hz - half;
      const tHi = t.center_freq_hz + half;
      if (tLo < loHz) loHz = tLo;
      if (tHi > hiHz) hiHz = tHi;
      if (!isOcc) {
        for (let i = 0; i < bins.length; i++) {
          const v = bins[i] / scale;
          if (v < minVal) minVal = v;
          if (v > maxVal) maxVal = v;
        }
      }
    }
    if (!Number.isFinite(loHz) || hiHz <= loHz || !Number.isFinite(minVal) || !Number.isFinite(maxVal)) {
      return;
    }

    const valSpan = isOcc ? 100 : Math.max(10, maxVal - minVal);
    const freqSpan = Math.max(1, hiHz - loHz);
    const img = ctx.createImageData(W, H);
    for (let y = 0; y < H; y++) {
      const tile = rows[Math.min(rows.length - 1, Math.floor((y / H) * rows.length))];
      const { bins, scale } = tileLayerInfo(tile, layer);
      const bw = Number(tile.bin_width_hz) || 1;
      const tLo = tile.center_freq_hz - (bins.length * bw) / 2;
      for (let x = 0; x < W; x++) {
        const f = loHz + (x / W) * freqSpan;
        const bi = Math.floor((f - tLo) / bw);
        const j = 4 * (y * W + x);
        if (bi < 0 || bi >= bins.length) {
          img.data[j] = 19;
          img.data[j + 1] = 32;
          img.data[j + 2] = 36;
          img.data[j + 3] = 255;
          continue;
        }
        const norm = Math.max(0, Math.min(1, (bins[bi] / scale - minVal) / valSpan));
        let r, g, b;
        if (isOcc) {
          // Occupancy 0..100%: slate -> emerald -> amber
          r = Math.round(19 + Math.max(0, norm - 0.35) * 320);
          g = Math.round(32 + norm * 190);
          b = Math.round(36 + (1 - norm) * 44 + Math.sin(norm * Math.PI) * 76);
        } else if (layer === 'max') {
          // Peak hold: dark teal -> gold highlight
          r = Math.round(19 + norm * 215 + Math.max(0, norm - 0.65) * 140);
          g = Math.round(32 + norm * 185);
          b = Math.round(36 + (1 - Math.abs(norm - 0.35)) * 75);
        } else {
          // p95 / p50
          r = Math.round(19 + norm * 165 + Math.max(0, norm - 0.72) * 180);
          g = Math.round(32 + norm * 170);
          b = Math.round(36 + (1 - Math.abs(norm - 0.45)) * 96);
        }
        img.data[j] = Math.min(255, r);
        img.data[j + 1] = Math.min(255, g);
        img.data[j + 2] = Math.min(255, b);
        img.data[j + 3] = 255;
      }
    }
    ctx.putImageData(img, 0, 0);

    // Subtle top-left layer + band + dynamic scale HUD
    const scaleText = isOcc
      ? `${layer} · 0–100%`
      : `${layer} · ${minVal.toFixed(0)} to ${maxVal.toFixed(0)} dBFS`;
    const hudText = [bandOverlay, scaleText, `${rows.length} tiles`].filter(Boolean).join(' · ');
    ctx.font = '10.5px ui-monospace, monospace';
    const hudW = Math.min(W - 12, ctx.measureText(hudText).width + 14);
    ctx.fillStyle = 'rgba(16, 27, 31, 0.78)';
    ctx.fillRect(6, 5, hudW, 17);
    ctx.fillStyle = '#c8dcd6';
    ctx.fillText(hudText, 12, 17);

    // Subtle frequency axis footer directly on the canvas
    ctx.fillStyle = 'rgba(16, 27, 31, 0.75)';
    ctx.fillRect(0, H - 18, W, 18);
    ctx.fillStyle = '#a5bab5';
    ctx.fillText(`${(loHz / 1e6).toFixed(2)} MHz`, 8, H - 5);
    const midLabel = `${((loHz + hiHz) / 2e6).toFixed(2)} MHz`;
    ctx.fillText(midLabel, W / 2 - 32, H - 5);
    const hiLabel = `${(hiHz / 1e6).toFixed(2)} MHz`;
    ctx.fillText(hiLabel, W - 78, H - 5);
  }

  function findAudioUrl(obs) {
    const urls = obs.evidence_urls || {};
    for (const [k, u] of Object.entries(urls)) {
      if (isSafeArtifactUrl(u) && (k.includes('audio') || u.endsWith('.wav') || u.endsWith('.ogg'))) return u;
    }
    return null;
  }

  function findSpecUrl(obs) {
    const urls = obs.evidence_urls || {};
    for (const [k, u] of Object.entries(urls)) {
      if (isSafeArtifactUrl(u) && (k.includes('spec') || u.endsWith('.png'))) return u;
    }
    return null;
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

    return renderSection(
      judgments.length > 1 ? `Identity judgments (${judgments.length})` : 'Identity judgment',
      html
    );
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
    const condStr = condCount === 0
      ? 'raw'
      : condCount === list.length
      ? 'RF bandpass + RMS'
      : `${condCount}/${list.length} conditioned`;

    return (
      `<details><summary>Whisper &amp; Silero metrics (${list.length} turn${list.length === 1 ? '' : 's'})</summary>` +
      renderTable(
        ['Source', 'ASR status', 'Conditioned', 'Avg no-speech', 'Latency', 'Gain'],
        [[
          esc(sources.join(', ') || 'whisper'),
          esc(statusParts),
          esc(condStr),
          esc(noSpeechStr),
          esc(latStr),
          esc(gainStr),
        ]]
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
        `<div class="line"><span><strong>${esc(label)}</strong>${srcBadge}</span><time>${esc(fmtClockSec(vo.ts))} · SNR ${fmtNum(vo.snr_db, 1)} dB</time></div>` +
        (aUrl ? renderAudioPlayer(aUrl, vo.id, vo.metadata?.duration_ms) : '') +
        `<div class="untrusted-box ${disp.warn ? 'warn-box' : ''}">` +
          `<div class="line"><span class="sub">${esc(fmtMHz(vo.freq_hz))}</span><span class="sub">Untrusted RF</span></div>` +
          `<blockquote class="${disp.cls}">${esc(disp.text)}</blockquote>` +
        `</div>` +
      `</div>`
    );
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
    let needsBgTracks = null;
    let wfConfig = null; // { band, freqHz, source }
    let triageSpecLookupId = null;

    if (s.kind === 'episode') {
      const turns = sum.turns != null ? `${fmtNum(sum.turns, 1)} ${sum.direction || ''} turns`.trim() : 'Correlated RF episode';
      const box = sum.bbox_km != null ? ` inside a ${fmtNum(sum.bbox_km, 1)} km box` : '';
      const alt = sum.max_alt_ft != null ? ` · ${Math.round(sum.max_alt_ft).toLocaleString()} ft` : '';
      desc = `${turns}${box}${alt}`;
      const cs = aircraftCallsign(s);
      const primaryLbl = cs || sum.icao_hex || s.title;
      const orbitBox =
        sum.centroid_lat != null && sum.centroid_lon != null && sum.bbox_km != null
          ? { lat: Number(sum.centroid_lat), lon: Number(sum.centroid_lon), km: Number(sum.bbox_km) }
          : null;
      body += renderGeoMap(pts, primaryLbl, sum.icao_hex || '', [], orbitBox, ptsTotal);
      needsBgTracks = { pts, primaryLbl, primaryIcao: sum.icao_hex || '', orbitBox, s, ptsTotal };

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
        body += renderSection(
          'Heard in this interval',
          vHtml,
          renderCompletenessBadge(obs.length, obsTotal, 'members')
        );
      }

      // WEB-BUG-3: Render inline reflex-capture spectrograms from linked capture observations OR triageKids,
      // and query fallback waterfall with the capture/triage child's band & freq_hz (not adsb/1090 MHz).
      const capObsList = obs.filter(o => o.kind === 'capture');
      const capSpecs = capObsList
        .map(o => ({ obs: o, url: findSpecUrl(o) }))
        .filter(x => x.url);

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
          if (triageKids.length) {
            triageSpecLookupId = triageKids[0].id;
          }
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
      const primaryLbl = cs || sum.icao_hex || s.title;
      desc = `${s.item_count} ADS-B position reports · ${fmtDur(s.duration_secs)} tracked`;
      body += renderGeoMap(pts, primaryLbl, sum.icao_hex || '', [], null, ptsTotal);
      needsBgTracks = { pts, primaryLbl, primaryIcao: sum.icao_hex || '', orbitBox: null, s, ptsTotal };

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
      const squawkHtml = EMERGENCY_SQUAWKS.has(String(squawk))
        ? `<span class="badge-inline blocked">${esc(squawk)}</span>`
        : esc(squawk);
      body += renderTable(
        ['ICAO hex', 'Untrusted RF callsign', 'Squawk', 'Receiver'],
        [[esc(sum.icao_hex || s.title), esc(cs || '—'), squawkHtml, esc(s.receiver_id || '—')]]
      );
    } else if (s.kind === 'conversation') {
      const snr = sum.peak_snr_db != null ? ` · +${fmtNum(sum.peak_snr_db, 1)} dB` : '';
      desc = `${sightingMetaLine(s)} · ${fmtDur(s.duration_secs)}${snr}`;
      body += `<canvas class="water" id="detail-wf" width="640" height="110" aria-label="Channel waterfall"></canvas>`;
      wfConfig = {
        band: s.band || '',
        freqHz: s.freq_hz || null,
        source: state.source !== 'all' ? state.source : sSource,
      };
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
                `<div class="line"><span><strong>${esc(label)}</strong>${srcBadge}</span><time>${esc(fmtClockSec(o.ts))} · SNR ${fmtNum(o.snr_db, 1)} dB</time></div>` +
                (aUrl ? renderAudioPlayer(aUrl, o.id, o.metadata?.duration_ms) : '') +
                `<div class="untrusted-box ${disp.warn ? 'warn-box' : ''}"><blockquote class="${disp.cls}">${esc(disp.text)}</blockquote></div>` +
              `</div>`
            );
          })
          .join('');
      }
      body += renderSection(
        'Voice turns',
        turnsHtml,
        renderCompletenessBadge(obs.length, obsTotal, 'turns')
      );
      body += renderAggregatedAsrMetrics(obs);
    } else if (s.kind === 'triage') {
      const stage = sum.stage || 'coarse_pending';
      desc = `${fmtMHz(s.freq_hz)} · ${stage}`;
      const specUrl = obs.map(findSpecUrl).find(Boolean);
      body += specUrl
        ? `<img class="spec-img" src="${esc(specUrl)}" alt="Capture spectrogram">`
        : `<canvas class="water tall" id="detail-wf" width="640" height="210"></canvas>`;
      if (!specUrl) {
        wfConfig = {
          band: s.band || '',
          freqHz: s.freq_hz || null,
          source: state.source !== 'all' ? state.source : sSource,
        };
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
    } else if (s.kind === 'telemetry') {
      const dec = sum.decoder || 'decoder';
      desc = `${fmtMHz(s.freq_hz)} · ${dec} · ${s.item_count} bursts`;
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
              `<div><span class="sub">RBDS Callsign</span><div class="measure">${esc(rdsCallsign || '—')}</div></div>` +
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

    $('#detail').innerHTML =
      `<div class="line">` +
        `<span class="sub">${esc(KIND_LABELS[s.kind] || s.kind)} &nbsp; / &nbsp; ${esc(s.id.slice(0, 8))}${headerBadges ? ' &nbsp; ' + headerBadges : ''}</span>` +
        `<span class="sub">${esc(fmtClock(s.started_at))} – ${esc(endTxt)}</span>` +
      `</div>` +
      `<h2>${esc(s.title)}</h2>` +
      `<p class="desc">${esc(desc)}</p>` +
      body;

    all('[data-jump-id]').forEach(btn => {
      btn.onclick = () => jumpToSighting(btn.dataset.jumpId);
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
        if (!expanded) {
          bindAudioPlayers(more);
        }
      };
    }

    bindAudioPlayers($('#detail'));

    // WEB-BUG-13: Enrich flight/episode map with source-scoped background ADS-B tracks clamped to <= 24h.
    if (needsBgTracks) {
      const { pts: pList, primaryLbl, primaryIcao, orbitBox, s: sig, ptsTotal: pTot } = needsBgTracks;
      const startMs = Date.parse(sig.started_at);
      const lastMs = Math.max(startMs, Date.parse(sig.last_seen_at) || startMs);
      if (Number.isFinite(startMs) && Number.isFinite(lastMs)) {
        const toMs = lastMs + 60_000;
        const fromMs = Math.max(startMs - 180_000, toMs - MAX_ADSB_TRACK_WINDOW_MS);
        const qs = new URLSearchParams({
          from: new Date(fromMs).toISOString(),
          to: new Date(toMs).toISOString(),
          source: state.source !== 'all' ? state.source : recordSource(sig),
        });
        fetchJson('/api/v1/adsb/tracks?' + qs.toString())
          .then(res => {
            if (state.renderedDetailId !== sig.id || state.mode !== 0) return;
            const wrap = $('#detail-geo-wrap');
            if (wrap && Array.isArray(res.aircraft) && res.aircraft.length) {
              wrap.outerHTML = renderGeoMap(pList, primaryLbl, primaryIcao, res.aircraft, orbitBox, pTot);
            }
          })
          .catch(() => {});
      }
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
        if (!childDetail || state.renderedDetailId !== s.id || state.mode !== 0) return;
        const childObs = childDetail.observations || [];
        const match = childObs.map(o => ({ obs: o, url: findSpecUrl(o) })).find(x => x.url);
        if (match) {
          const visWrap = $('#episode-capture-vis');
          if (visWrap) {
            visWrap.innerHTML =
              `<img class="spec-img" src="${esc(match.url)}" alt="Capture spectrogram">` +
              `<div class="figfoot"><span>${esc(fmtMHz(match.obs.freq_hz))} · ${esc(match.obs.band || 'rf')} · ${esc(match.obs.receiver_id || '—')}</span><span>${esc(fmtClockSec(match.obs.ts))}</span></div>`;
          }
        }
      });
    }

    // Populate channel waterfall if present (clamp window <= 7d backend max).
    const wfCanvas = $('#detail-wf');
    if (wfCanvas && wfConfig) {
      const MAX_HM_WINDOW_MS = 7 * 24 * 3600_000 - 60_000;
      const toMs = new Date(s.last_seen_at).getTime() + 120_000;
      const rawFromMs = new Date(s.started_at).getTime() - 120_000;
      const fromMs = Math.max(rawFromMs, toMs - MAX_HM_WINDOW_MS);
      const from = new Date(fromMs).toISOString();
      const to = new Date(toMs).toISOString();
      const qs = new URLSearchParams({ from, to, source: wfConfig.source });
      if (wfConfig.band) qs.set('band', wfConfig.band);
      fetchJson('/api/v1/heatmap?' + qs.toString())
        .then(res => {
          if (state.renderedDetailId === s.id && wfCanvas.isConnected) {
            drawPsdWaterfall(wfCanvas, res.tiles || [], wfConfig.freqHz, state.heatmapLayer);
          }
        })
        .catch(() => {
          if (state.renderedDetailId === s.id && wfCanvas.isConnected) {
            drawPsdWaterfall(wfCanvas, [], wfConfig.freqHz, state.heatmapLayer);
          }
        });
    }
  }

  // ── Tab 2: Missions & Fleet (Live Dongle -> Mission Routing Map) ───────
  function receiverTopMerits(r) {
    const map = r.antenna_band_gain_db || {};
    const entries = Object.entries(map).sort((a, b) => b[1] - a[1]);
    if (!entries.length) return '';
    return entries
      .slice(0, 3)
      .map(([b, g]) => `${b} ${g >= 0 ? '+' : ''}${Number(g).toFixed(1)} dB`)
      .join(' · ');
  }

  // WEB-BUG-11: Reject faulted receivers, verify site_tag match, and normalize all band aliases.
  function receiverSupportsWatch(r, ws) {
    if (!r.connected || r.state === 'faulted' || ws.watch.status !== 'active') return false;
    const watchSite = String(ws.watch.spec.site_tag || '').trim().toLowerCase();
    const rxSite = String(r.site_tag || '').trim().toLowerCase();
    if (watchSite && (!rxSite || rxSite !== watchSite)) return false;

    const band = ws.watch.spec.band;
    if (band && Array.isArray(r.supported_bands) && r.supported_bands.length) {
      const nb = normalizeBand(band);
      const ok = r.supported_bands.some(sb => {
        const sbl = String(sb || '').trim().toLowerCase();
        return sbl === '*' || sbl === 'wideband' || normalizeBand(sb) === nb;
      });
      if (!ok) return false;
    }
    const targets = ws.watch.spec.targets || [];
    if (!targets.length) return false;
    return targets.some(t => t.freq_hz >= r.freq_min_hz && t.freq_hz <= r.freq_max_hz);
  }

  function buildFleetTopology() {
    const fleet = state.fleet || { receivers: [], watches: [], triggers: [] };
    const receivers = [...(fleet.receivers || [])].sort((a, b) => {
      if (a.is_virtual !== b.is_virtual) return a.is_virtual ? 1 : -1;
      return a.receiver_id.localeCompare(b.receiver_id);
    });
    const watches = [...(fleet.watches || [])]
      .filter(w => w.watch.status !== 'stopped')
      .sort((a, b) => {
        const pa = String(b.watch.priority).localeCompare(String(a.watch.priority));
        return pa || a.watch.name.localeCompare(b.watch.name);
      });

    const routes = [];
    for (const r of receivers) {
      const activeWatchId = r.cover?.watch_id || r.assignment?.watch_id || null;
      for (const ws of watches) {
        const wid = ws.watch.id;
        if (wid === activeWatchId) {
          const isHold = r.state === 'hold' || r.state === 'cover';
          const center = r.status?.center_freq_hz || r.cover?.center_freq_hz || r.assignment?.current_center_freq_hz || 0;
          const hops = r.assignment?.window_centers_hz?.length || 1;
          const suffix = r.state === 'cover' ? 'COVER' : r.state === 'hold' ? 'HOLD' : hops > 1 ? `hop ${hops}w` : 'continuous';
          routes.push({
            from: r.receiver_id,
            to: wid,
            state: isHold ? 'hold' : 'active',
            label: center ? `${(center / 1e6).toFixed(2)} MHz · ${suffix}` : suffix,
          });
        } else if (receiverSupportsWatch(r, ws)) {
          const band = ws.watch.spec.band || 'multi';
          routes.push({
            from: r.receiver_id,
            to: wid,
            state: 'standby',
            label: `${band} standby`,
          });
        }
      }
    }
    return { receivers, watches, routes };
  }

  function routeRelated(rt) {
    if (!state.topoFocus) return true;
    return state.topoFocus.kind === 'sdr' ? rt.from === state.topoFocus.id : rt.to === state.topoFocus.id;
  }

  function cardRelated(kind, id, routes) {
    if (!state.topoFocus) return true;
    if (state.topoFocus.kind === kind && state.topoFocus.id === id) return true;
    return routes.some(rt =>
      state.topoFocus.kind === 'sdr'
        ? rt.from === state.topoFocus.id && rt.to === id
        : rt.to === state.topoFocus.id && rt.from === id
    );
  }

  function inspectorHtml(receivers, watches, routes) {
    if (!state.topoFocus) {
      const online = receivers.filter(r => r.connected && r.state !== 'faulted').length;
      const activeMissions = watches.filter(w => w.watch.status === 'active').length;
      const activeLeases = routes.filter(r => r.state === 'active' || r.state === 'hold').length;
      const clipMax = receivers.reduce((m, r) => Math.max(m, r.status?.adc_clip_pct || 0), 0);
      return (
        `<div class="insp-main"><strong>${online}/${receivers.length} receivers</strong> online · <strong>${activeMissions} active missions</strong> · <strong>${activeLeases} live leases</strong></div>` +
        `<div class="insp-kv">Max ADC clip ${fmtNum(clipMax, 2)}% · gen ${state.fleet?.fleet_generation ?? 0}</div>`
      );
    }
    if (state.topoFocus.kind === 'sdr') {
      const r = receivers.find(x => x.receiver_id === state.topoFocus.id);
      if (!r) return '';
      const merits = receiverTopMerits(r) || 'flat 0.0 dB';
      return (
        `<div class="insp-main"><strong>${esc(r.receiver_id)}</strong> (${esc(r.tuner_model)}${r.is_virtual ? ' · virtual stub' : ''}) on <strong>${esc(r.node_id || 'local')}</strong> — ${esc(r.antenna_desc || 'antenna unspecified')}</div>` +
        `<div class="insp-kv">Serial ${esc(r.serial || '—')} · Merit: ${esc(merits)} · Usable ${(r.usable_bw_hz / 1e6).toFixed(2)} MHz · DC ±${Math.round(r.dc_notch_hz / 1000)} kHz · Dropped ${r.status?.dropped_samples ?? 0}</div>`
      );
    }
    const ws = watches.find(w => w.watch.id === state.topoFocus.id);
    if (!ws) return '';
    const feeders = routes.filter(rt => rt.to === ws.watch.id && (rt.state === 'active' || rt.state === 'hold')).map(rt => rt.from);
    const chList = (ws.watch.spec.targets || []).slice(0, 6).map(t => (t.freq_hz / 1e6).toFixed(3)).join(', ');
    return (
      `<div class="insp-main"><strong>${esc(ws.watch.name)}</strong> (${esc(ws.watch.priority)} · ${esc(ws.watch.spec.kind)}) — ${esc(ws.plan.status)}</div>` +
      `<div class="insp-kv">Targets ${esc(chList || '—')} MHz · Fed by: ${esc(feeders.join(' + ') || 'standby')}</div>`
    );
  }

  function drawTopoWires(routes) {
    const stage = $('#topo-grid');
    const svg = $('#topo-svg');
    if (!stage || !svg) return;
    const sr = stage.getBoundingClientRect();
    if (sr.width < 120 || sr.height < 80) return;
    svg.setAttribute('viewBox', `0 0 ${sr.width} ${sr.height}`);

    const ordered = [...routes].sort((a, b) => {
      const rank = s => (s === 'active' || s === 'hold' ? 1 : 0);
      return rank(a.state) - rank(b.state);
    });

    const paths = [];
    const pills = [];
    const placedBoxes = [];

    ordered.forEach((rt, idx) => {
      const fromEl = stage.querySelector(`[data-sdr="${CSS.escape(rt.from)}"] .port-r`);
      const toEl = stage.querySelector(`[data-mission="${CSS.escape(rt.to)}"] .port-l`);
      if (!fromEl || !toEl) return;
      const fr = fromEl.getBoundingClientRect();
      const tr = toEl.getBoundingClientRect();
      const x1 = fr.left + fr.width / 2 - sr.left;
      const y1 = fr.top + fr.height / 2 - sr.top;
      const x2 = tr.left + tr.width / 2 - sr.left;
      const y2 = tr.top + tr.height / 2 - sr.top;
      const dx = Math.max(54, (x2 - x1) * 0.48);
      const cx1 = x1 + dx, cy1 = y1, cx2 = x2 - dx, cy2 = y2;
      const d = `M ${x1.toFixed(1)} ${y1.toFixed(1)} C ${cx1.toFixed(1)} ${cy1.toFixed(1)}, ${cx2.toFixed(1)} ${cy2.toFixed(1)}, ${x2.toFixed(1)} ${y2.toFixed(1)}`;

      const related = routeRelated(rt);
      const isHot = rt.state === 'active' || rt.state === 'hold';
      const stroke =
        rt.state === 'active'
          ? '#4fd1a5'
          : rt.state === 'hold'
          ? '#e6a844'
          : 'rgba(196,214,208,0.24)';
      const sw = isHot ? 2.2 : 1.15;
      const opacity = related ? 1 : 0.14;
      const dash = rt.state === 'idle' ? 'stroke-dasharray="4 4"' : '';

      paths.push(`<path d="${d}" fill="none" stroke="${stroke}" stroke-width="${sw}" ${dash} opacity="${opacity}" stroke-linecap="round"/>`);
      if (isHot && related) {
        paths.push(`<path class="wire-flow" d="${d}" fill="none" stroke="${rt.state === 'hold' ? '#f6d08a' : '#a8f0d7'}" stroke-width="1.35" stroke-dasharray="4 20" opacity="0.8" stroke-linecap="round"/>`);
      }

      const showPill = isHot || state.topoFocus !== null || routes.length <= 8;
      if (!showPill) return;

      const pillW = Math.max(82, rt.label.length * 6.5 + 18);
      const pillH = 21;
      const ts = isHot ? [0.5, 0.42, 0.58, 0.34, 0.66] : [0.5 + ((idx % 3) - 1) * 0.12, 0.36, 0.64, 0.28, 0.72];
      let best = null;
      for (const t of ts) {
        const mt = 1 - t;
        const px = mt ** 3 * x1 + 3 * mt ** 2 * t * cx1 + 3 * mt * t ** 2 * cx2 + t ** 3 * x2;
        const py = mt ** 3 * y1 + 3 * mt ** 2 * t * cy1 + 3 * mt * t ** 2 * cy2 + t ** 3 * y2;
        const box = { x: px - pillW / 2 - 3, y: py - pillH / 2 - 3, w: pillW + 6, h: pillH + 6 };
        const collides = placedBoxes.some(b => box.x < b.x + b.w && box.x + box.w > b.x && box.y < b.y + b.h && box.y + box.h > b.y);
        if (!collides) {
          best = { px, py, box };
          break;
        }
      }
      if (!best) return;
      placedBoxes.push(best.box);

      const pillBg = rt.state === 'active' ? '#122a27' : rt.state === 'hold' ? '#2c2315' : '#132024';
      const pillStroke =
        rt.state === 'active'
          ? 'rgba(79,209,165,0.58)'
          : rt.state === 'hold'
          ? 'rgba(230,168,68,0.62)'
          : 'rgba(196,214,208,0.20)';
      const pillText =
        rt.state === 'active' ? '#d9faee' : rt.state === 'hold' ? '#fce2b3' : 'rgba(196,214,208,0.65)';

      pills.push(
        `<g opacity="${related ? 1 : 0.16}">` +
          `<rect x="${(best.px - pillW / 2).toFixed(1)}" y="${(best.py - pillH / 2).toFixed(1)}" width="${pillW.toFixed(1)}" height="${pillH}" rx="10.5" fill="${pillBg}" stroke="${pillStroke}" stroke-width="1"/>` +
          `<text x="${best.px.toFixed(1)}" y="${(best.py + 3.6).toFixed(1)}" text-anchor="middle" font-family="ui-monospace,SFMono-Regular,Menlo,monospace" font-size="10.2" fill="${pillText}">${esc(rt.label)}</text>` +
        `</g>`
      );
    });

    svg.innerHTML = paths.join('') + pills.join('');
  }

  function renderFleet() {
    if (state.topoObserver) {
      state.topoObserver.disconnect();
      state.topoObserver = null;
    }
    const fleet = state.fleet || { receivers: [], watches: [], triggers: [], webhook_targets: [] };
    const { receivers, watches, routes } = buildFleetTopology();
    const q = state.q.toLowerCase();

    const sdrCards = receivers.length
      ? receivers
          .map(r => {
            const st = r.status || {};
            const modeClass = !r.connected || r.state === 'faulted'
              ? 'offline'
              : r.state === 'hold' || r.state === 'cover'
              ? 'hold'
              : r.state === 'dwell' || r.state === 'scan'
              ? 'active'
              : 'standby';
            const selected = state.topoFocus?.kind === 'sdr' && state.topoFocus.id === r.receiver_id;
            const dimmed = state.topoFocus && !cardRelated('sdr', r.receiver_id, routes);
            const centerHz = st.center_freq_hz || r.assignment?.current_center_freq_hz || 0;
            const spanHz = r.usable_bw_hz || 2_000_000;
            const loMhz = centerHz ? ((centerHz - spanHz / 2) / 1e6).toFixed(2) : '—';
            const hiMhz = centerHz ? ((centerHz + spanHz / 2) / 1e6).toFixed(2) : '—';

            const activeWatch = watches.find(w => w.watch.id === (r.cover?.watch_id || r.assignment?.watch_id));
            const inSpanTargets = (activeWatch?.watch.spec.targets || []).filter(
              t => centerHz && Math.abs(t.freq_hz - centerHz) <= spanHz / 2
            );
            const ticksHtml = inSpanTargets
              .map(t => {
                const pct = Math.max(5, Math.min(95, ((t.freq_hz - (centerHz - spanHz / 2)) / spanHz) * 100));
                return `<span class="span-tick ${modeClass === 'hold' ? 'hold' : ''}" style="left:${pct.toFixed(1)}%"></span>`;
              })
              .join('');
            const spanCenterLabel = inSpanTargets.length
              ? inSpanTargets.slice(0, 2).map(t => (t.freq_hz / 1e6).toFixed(3)).join(' · ') + ' MHz'
              : activeWatch
              ? activeWatch.watch.name
              : r.state;
            const merits = receiverTopMerits(r);
            const antLine = [r.antenna_desc || null, merits || null].filter(Boolean).join(' · ');

            return (
              `<button type="button" class="sdr-card ${selected ? 'selected' : ''} ${modeClass === 'hold' ? 'is-hold' : ''} ${dimmed ? 'dimmed' : ''}" data-sdr="${esc(r.receiver_id)}" aria-pressed="${!!selected}">` +
                `<div class="sdr-top">` +
                  `<span class="sdr-id"><i class="dot ${modeClass}"></i>${esc(r.receiver_id)}${r.is_virtual ? '<span class="virt-tag dark">virtual</span>' : ''}${r.state === 'faulted' ? '<span class="virt-tag dark" style="color:#f08a7a;border-color:rgba(240,138,122,0.45)">faulted</span>' : ''}</span>` +
                  `<span class="sdr-hw" title="${esc((r.node_id || '') + ' · ' + (r.tuner_model || ''))}">${esc(r.node_id || r.tuner_model || 'RTL-SDR')}</span>` +
                `</div>` +
                (antLine ? `<div class="sdr-ant" title="${esc(antLine)}">${esc(antLine)}</div>` : '') +
                `<div class="sdr-meta">` +
                  `<strong>${centerHz ? (centerHz / 1e6).toFixed(3) + ' MHz' : 'idle'}</strong>` +
                  `<span>${st.gain_db != null ? fmtNum(st.gain_db, 1) + ' dB' : '—'} · ${st.noise_floor_dbfs != null ? fmtNum(st.noise_floor_dbfs, 1) + ' dBFS' : '—'} · <span class="${r.clip_alarm ? 'clip-warn' : ''}">${fmtNum(st.adc_clip_pct ?? 0, 1)}% clip</span></span>` +
                `</div>` +
                `<div class="span-wrap">` +
                  `<div class="span-bar"><div class="span-usable ${modeClass === 'hold' ? 'hold' : ''}"></div><div class="span-dc"></div>${ticksHtml}</div>` +
                  `<div class="span-edges"><span>${esc(loMhz)}</span><span class="span-ch">${esc(spanCenterLabel)}</span><span>${esc(hiMhz)} MHz</span></div>` +
                `</div>` +
                `<span class="port-r ${modeClass}"></span>` +
              `</button>`
            );
          })
          .join('')
      : '<p class="empty" style="color:var(--canvas-dim)">No edge receivers connected yet.</p>';

    const activeMissionCount = watches.filter(w => w.watch.status === 'active').length;
    const missionCards = watches.length
      ? watches
          .map(ws => {
            const w = ws.watch;
            const rep = ws.plan?.report || {};
            const feeders = routes.filter(rt => rt.to === w.id && (rt.state === 'active' || rt.state === 'hold'));
            const mState = w.status !== 'active'
              ? 'standby'
              : feeders.some(f => f.state === 'hold')
              ? 'hold'
              : feeders.length
              ? 'active'
              : 'standby';
            const cov = Math.round(rep.continuous_pct > 0 ? rep.continuous_pct : (rep.scan_duty_cycle || 0) * 100);
            const statusText = w.status !== 'active'
              ? w.status
              : feeders.length
              ? `${cov}% · ${ws.plan.status}`
              : ws.plan?.status || w.status;
            // WEB-BUG-11: Display 3-decimal MHz frequencies on mission cards (e.g. 146.520 · 146.940 MHz).
            const targets = (w.spec.targets || []).slice(0, 3).map(t => (t.freq_hz / 1e6).toFixed(3)).join(' · ');
            const freqSummary = targets ? `${targets} MHz${(w.spec.targets || []).length > 3 ? ` +${w.spec.targets.length - 3}` : ''}` : w.spec.band || 'multi-band';
            const selected = state.topoFocus?.kind === 'mission' && state.topoFocus.id === w.id;
            const dimmed = state.topoFocus && !cardRelated('mission', w.id, routes);
            return (
              `<button type="button" class="mission-card is-${mState} ${selected ? 'selected' : ''} ${dimmed ? 'dimmed' : ''}" data-mission="${esc(w.id)}" aria-pressed="${!!selected}">` +
                `<span class="port-l ${mState}"></span>` +
                `<div class="m-top"><span class="m-id"><i class="dot ${mState}"></i>${esc(w.name)}</span><span class="m-state ${mState}">${esc(statusText)}</span></div>` +
                `<div class="m-sub"><span>${esc(freqSummary)}</span><span>${esc(w.priority)}</span></div>` +
                `<div class="m-cov"><div class="m-cov-fill ${mState}" style="width:${Math.min(100, Math.max(0, cov))}%"></div></div>` +
              `</button>`
            );
          })
          .join('')
      : '<p class="empty" style="color:var(--canvas-dim)">No active watches configured (create watches via MCP).</p>';

    const gen = fleet.fleet_generation ?? 0;
    const nodes = [...(fleet.nodes || [])].sort((a, b) => a.node_id.localeCompare(b.node_id));
    const onlineNodes = nodes.filter(n => n.connected).length;
    const anyHold = receivers.some(r => r.state === 'hold' || r.state === 'cover');
    const onlineCount = receivers.filter(r => r.connected && r.state !== 'faulted').length;
    const headline = receivers
      .filter(r => r.connected && r.state !== 'faulted' && (r.assignment || r.cover))
      .map(r => {
        const w = watches.find(x => x.watch.id === (r.cover?.watch_id || r.assignment?.watch_id));
        const cf = r.status?.center_freq_hz ? `${(r.status.center_freq_hz / 1e6).toFixed(2)} MHz` : '';
        return `${r.receiver_id} → ${w ? w.watch.name : r.state}${cf ? ' (' + cf + ')' : ''}`;
      })
      .join(' · ') || 'Waiting for receiver assignments';

    // WEB-BUG-11: Honest node count (0 online · 0 nodes, never 1 node when 0).
    const mapHtml =
      `<div class="topo-shell">` +
        `<div class="topo-top">` +
          `<div class="topo-status"><span class="topo-gen ${anyHold ? 'hold' : ''}">gen ${gen}</span><span class="topo-note">${esc(headline)}</span></div>` +
          (state.topoFocus
            ? `<button type="button" class="topo-clear" id="clear-focus">Show all paths</button>`
            : `<span class="sub mono" style="color:var(--canvas-dim)">${esc(fmtClockSec(Date.now()))}</span>`) +
        `</div>` +
        `<div class="topo-stage">` +
          `<div class="topo-cols-head"><span>Receivers (${onlineCount} online · ${onlineNodes} ${onlineNodes === 1 ? 'node' : 'nodes'})</span><span></span><span>Missions (${activeMissionCount} active)</span></div>` +
          `<div class="topo-grid" id="topo-grid">` +
            `<svg class="topo-svg" id="topo-svg" aria-hidden="true"></svg>` +
            `<div class="col-sdr">${sdrCards}</div>` +
            `<div aria-hidden="true"></div>` +
            `<div class="col-missions">${missionCards}</div>` +
          `</div>` +
        `</div>` +
        `<div class="topo-legend">` +
          `<div class="leg-items">` +
            `<span class="leg-item"><i class="leg-line active"></i>Active</span>` +
            `<span class="leg-item"><i class="leg-line hold"></i>Hold / Cover</span>` +
            `<span class="leg-item"><i class="leg-line standby"></i>Standby capable</span>` +
          `</div>` +
          `<span class="mono" style="color:var(--canvas-dim)">${onlineNodes} ${onlineNodes === 1 ? 'node' : 'nodes'} · ${onlineCount} receivers · ${activeMissionCount} missions · gen ${gen}</span>` +
        `</div>` +
        `<div class="topo-inspector">${inspectorHtml(receivers, watches, routes)}</div>` +
      `</div>`;

    const listHtml =
      renderTable(
        ['Receiver', 'Node', 'Hardware', 'Antenna & merits', 'Tuned / floor', 'State', 'Mission'],
        receivers.map(r => {
          const st = r.status || {};
          const w = watches.find(x => x.watch.id === (r.cover?.watch_id || r.assignment?.watch_id));
          return [
            esc(r.receiver_id) + (r.is_virtual ? ' <span class="virt-tag">virtual</span>' : ''),
            esc(r.node_id || '—'),
            esc(r.tuner_model),
            esc([r.antenna_desc, receiverTopMerits(r)].filter(Boolean).join(' · ') || '—'),
            esc(`${st.center_freq_hz ? fmtMHz(st.center_freq_hz, 3) : '—'} / ${st.noise_floor_dbfs != null ? fmtNum(st.noise_floor_dbfs, 1) + ' dBFS' : '—'}`),
            `<span class="badge-inline ${r.state === 'hold' || r.state === 'cover' ? 'hold' : r.state === 'faulted' || !r.connected ? 'blocked' : ''}">${esc(r.state)}</span>`,
            esc(w ? w.watch.name : 'idle'),
          ];
        })
      ) +
      renderTable(
        ['Mission', 'Priority', 'Kind', 'Status', 'Continuous %', 'Targets'],
        watches.map(ws => [
          esc(ws.watch.name),
          esc(ws.watch.priority),
          esc(ws.watch.spec.kind),
          esc(ws.plan.status),
          esc(`${Math.round(ws.plan.report?.continuous_pct || 0)}%`),
          esc((ws.watch.spec.targets || []).map(t => (t.freq_hz / 1e6).toFixed(3)).join(', ')),
        ])
      );

    const nodeRows = nodes
      .filter(n => !q || [n.node_id, n.site_tag].join(' ').toLowerCase().includes(q))
      .map(n => {
        const rxList = receivers.filter(r => r.node_id === n.node_id).map(r => r.receiver_id).join(', ');
        return [
          esc(n.node_id),
          esc(n.site_tag || '—'),
          `<span class="badge-inline ${n.connected ? '' : 'blocked'}">${n.connected ? 'online' : 'offline'}</span>`,
          esc(rxList || '—'),
          esc(fmtClockSec(n.last_seen)),
          esc(String(n.spool_evictions ?? 0)),
        ];
      });

    const triggerRows = (fleet.triggers || [])
      .filter(t => !q || [t.name, t.kind, t.webhook_target].join(' ').toLowerCase().includes(q))
      .map(t => [esc(t.name), esc(t.kind), esc(`${t.webhook_target} · HMAC-SHA256${t.reflex_capture ? ' · reflex' : ''}`)]);

    const dirRows = [];
    let dirVerifiedCount = 0;
    for (const prof of state.directory) {
      for (const ch of (prof.channels || [])) {
        const hay = [prof.name, ch.label, fmtMHz(ch.freq_hz), ch.mode].join(' ').toLowerCase();
        if (q && !hay.includes(q)) continue;
        if (ch.verified_at) dirVerifiedCount++;
        dirRows.push([
          esc(`${prof.name} · ${ch.label || ''}`.trim()),
          esc(`${fmtMHz(ch.freq_hz)} · ${fmtMode(ch.mode)}`),
          esc(ch.last_heard_snr_db != null ? `+${fmtNum(ch.last_heard_snr_db, 1)} dB` : '—'),
          esc(ch.verified_at ? fmtDateClock(ch.verified_at) : 'unverified'),
        ]);
      }
    }

    const auditRows = (state.audit || [])
      .filter(e => !q || [e.tool_name, e.args_summary, e.outcome].join(' ').toLowerCase().includes(q))
      .slice(0, 15)
      .map(e => [
        esc(fmtClockSec(e.ts)),
        esc(e.tool_name),
        esc(e.args_summary || '—'),
        `<span class="badge-inline ${e.ok ? '' : 'blocked'}">${esc(e.ok ? e.outcome : 'Blocked / Err: ' + e.outcome)}</span>`,
      ]);

    const bands = ['all', 'airband', 'noaa', 'fm', '2m', '70cm', 'ism433', 'ism915', 'marine', 'adsb', 'hf'];
    const bandBtns = bands
      .map(b => `<button type="button" class="${state.heatmapBand === b ? 'on' : ''}" data-hband="${b}">${b}</button>`)
      .join('');
    const layerBtns = HEATMAP_LAYERS
      .map(l => `<button type="button" class="${state.heatmapLayer === l.key ? 'on' : ''}" data-hlayer="${l.key}">${l.label}</button>`)
      .join('');

    $('#fleet').innerHTML =
      `<div class="routing-bar">` +
        `<div class="routing-left">` +
          `<h2>Dongle routing</h2>` +
          `<div class="seg" role="tablist" aria-label="Fleet view mode">` +
            `<button type="button" class="${state.fleetView === 'map' ? 'on' : ''}" data-fview="map">Map</button>` +
            `<button type="button" class="${state.fleetView === 'list' ? 'on' : ''}" data-fview="list">List</button>` +
          `</div>` +
        `</div>` +
        `<span class="sub">Read-only topology · real-time tasking runs via MCP 2026-07-28</span>` +
      `</div>` +
      (state.fleetView === 'map' ? mapHtml : listHtml) +
      `<div class="fleet-tables">` +
        renderSection(
          'Spectrum occupancy & baseline anomalies',
          `<div class="heatmap-bar">` +
            `<div class="heatmap-controls">` +
              `<span class="sub">Live PSD waterfall</span>` +
              `<div class="seg small" role="group" aria-label="PSD layer">${layerBtns}</div>` +
            `</div>` +
            `<div class="seg small" role="group" aria-label="Spectrum band">${bandBtns}</div>` +
          `</div>` +
          `<canvas class="heatmap-canvas" id="fleet-heatmap" width="960" height="150"></canvas>` +
          `<div id="baseline-diff-wrap">${renderBaselineDiffHtml(state.baselineDiffReport, q)}</div>`
        ) +
        renderSection(
          'Edge nodes (local & remote)',
          nodeRows.length
            ? renderTable(['Node ID', 'Site', 'Status', 'Receivers', 'Last seen', 'Spool evictions'], nodeRows)
            : '<p class="empty">No edge nodes connected yet.</p>'
        ) +
        `<div class="fleet-two">` +
          renderSection(
            'Triggers',
            triggerRows.length
              ? renderTable(['Trigger', 'Kind', 'Allowlisted webhook'], triggerRows)
              : '<p class="empty">No triggers registered.</p>'
          ) +
          renderSection(
            'RF directory',
            dirRows.length
              ? `<div class="dir-scroll">${renderTable(['Entry', 'Channel', 'Verified SNR', 'Last verified'], dirRows)}</div>`
              : '<p class="empty">No directory profiles populated.</p>',
            dirRows.length ? `<span class="sub">${dirVerifiedCount}/${dirRows.length} verified</span>` : ''
          ) +
        `</div>` +
        renderSection(
          'MCP activity',
          (auditRows.length
            ? renderTable(['Time', 'Tool', 'Arguments', 'Outcome'], auditRows)
            : '<p class="empty">No MCP tool calls recorded yet.</p>') +
            '<p class="sub">MCP 2026-07-28 · read-only audit log</p>'
        ) +
      `</div>`;

    all('[data-fview]').forEach(b => {
      b.onclick = () => {
        state.fleetView = b.dataset.fview;
        renderFleet();
      };
    });
    all('[data-sdr]').forEach(b => {
      b.onclick = () => {
        const id = b.dataset.sdr;
        state.topoFocus = state.topoFocus?.kind === 'sdr' && state.topoFocus.id === id ? null : { kind: 'sdr', id };
        renderFleet();
      };
    });
    all('[data-mission]').forEach(b => {
      b.onclick = () => {
        const id = b.dataset.mission;
        state.topoFocus = state.topoFocus?.kind === 'mission' && state.topoFocus.id === id ? null : { kind: 'mission', id };
        renderFleet();
      };
    });
    if ($('#clear-focus')) {
      $('#clear-focus').onclick = () => {
        state.topoFocus = null;
        renderFleet();
      };
    }
    all('[data-hlayer]').forEach(b => {
      b.onclick = () => {
        state.heatmapLayer = b.dataset.hlayer;
        all('[data-hlayer]').forEach(x => x.classList.toggle('on', x === b));
        const hmCanvas = $('#fleet-heatmap');
        if (hmCanvas) drawPsdWaterfall(hmCanvas, state.heatmapTiles, null, state.heatmapLayer);
      };
    });
    all('[data-hband]').forEach(b => {
      b.onclick = () => {
        state.heatmapBand = b.dataset.hband;
        all('[data-hband]').forEach(x => x.classList.toggle('on', x === b));
        loadHeatmap(state.heatmapBand);
        loadBaselineDiffOnly();
      };
    });

    if (state.fleetView === 'map') {
      const gridEl = $('#topo-grid');
      if (gridEl && typeof ResizeObserver !== 'undefined') {
        state.topoObserver = new ResizeObserver(() => drawTopoWires(routes));
        state.topoObserver.observe(gridEl);
      }
      requestAnimationFrame(() => drawTopoWires(routes));
    }

    // Re-draw cached heatmap tiles immediately without refetching on every fleet tick.
    const hmCanvas = $('#fleet-heatmap');
    if (hmCanvas) {
      if (state.heatmapTiles.length) {
        drawPsdWaterfall(hmCanvas, state.heatmapTiles, null, state.heatmapLayer);
      } else {
        loadHeatmap(state.heatmapBand);
      }
    }
  }

  // ── Shared Controls & Events ───────────────────────────────────────────
  function renderControls() {
    all('nav button').forEach((b, i) => {
      b.classList.toggle('on', i === state.mode);
      b.setAttribute('aria-selected', String(i === state.mode));
    });
    all('#source-filter button').forEach(b => {
      const on = b.dataset.source === state.source;
      b.classList.toggle('on', on);
      b.setAttribute('aria-pressed', String(on));
    });
    $('#observer').hidden = state.mode !== 0;
    $('#fleet').hidden = state.mode !== 1;
    $('#page-title').textContent = state.mode === 0 ? 'Sightings' : 'Missions & Fleet';

    $('#ranges').innerHTML = RANGES.map(
      r => `<button type="button" class="${state.rangeKey === r.key ? 'on' : ''}" data-range="${r.key}">${r.key}</button>`
    ).join('');
    all('#ranges button').forEach(b => {
      b.onclick = () => {
        state.rangeKey = b.dataset.range;
        state.fromIso = '';
        state.toIso = '';
        state.bundleFilter = '';
        state.brush = null;
        state.unfilteredSightings = [];
        renderControls();
        loadSightings();
        if (state.mode === 1) loadHeatmap(state.heatmapBand);
      };
    });

    $('#filters').innerHTML = KINDS.map(
      k => `<button type="button" class="${state.kindFilter === k.key ? 'on' : ''}" data-kind="${k.key}">${k.label}</button>`
    ).join('');
    all('#filters button').forEach(b => {
      b.onclick = () => {
        state.kindFilter = b.dataset.kind;
        renderControls();
        renderTimeline(false);
      };
    });
  }

  function initEvents() {
    all('nav button').forEach((b, i) => {
      b.onclick = () => {
        state.mode = i;
        if (state.mode === 1) {
          stopAudio();
          disconnectWaveObserver();
        }
        renderControls();
        if (state.mode === 0) {
          renderHist();
          renderTimeline(false);
        } else {
          state.fleetDigest = '';
          renderFleet();
          loadHeatmap(state.heatmapBand);
          loadBaselineDiffOnly();
        }
      };
    });

    all('#source-filter button').forEach(b => {
      b.onclick = () => {
        const next = normalizeSource(b.dataset.source);
        if (!next || next === state.source) return;
        state.source = next;
        state.unfilteredSightings = [];
        state.heatmapTiles = [];
        renderControls();
        loadSightings();
        loadFleet(true);
        if (state.mode === 1) {
          loadHeatmap(state.heatmapBand);
        }
      };
    });

    $('#search-input').oninput = e => {
      state.q = e.target.value.trim();
      if (state.mode === 0) {
        if (!state.q && state.unfilteredSightings.length) {
          state.sightings = state.unfilteredSightings;
          state.loadedQuery = '';
          renderHist();
        }
        renderTimeline(false);
        clearTimeout(searchDebounceTimer);
        searchDebounceTimer = setTimeout(() => {
          loadSightings();
        }, 260);
      } else {
        renderFleet();
      }
    };

    document.addEventListener('keydown', e => {
      if (e.ctrlKey || e.metaKey || e.altKey) return;
      if (e.target.matches('input, textarea, select')) {
        if (e.key === 'Escape') e.target.blur();
        return;
      }
      if (e.key === '/') {
        e.preventDefault();
        $('#search-input').focus();
      }
      if (state.mode === 0 && state.visibleIds.length && (e.key === 'j' || e.key === 'k')) {
        e.preventDefault();
        const cur = state.visibleIds.indexOf(state.selectedId);
        const next = Math.max(0, Math.min(state.visibleIds.length - 1, cur + (e.key === 'j' ? 1 : -1)));
        pickSighting(state.visibleIds[next]);
      }
    });

    window.addEventListener('resize', () => {
      if (state.mode === 1 && state.fleetView === 'map') {
        drawTopoWires(buildFleetTopology().routes);
      }
    });

    // WEB-BUG-7: Freeze axis bounds during pointer-drag brushing so the time axis never drifts mid-drag.
    let dragStart = null;
    const histPos = e => {
      const box = $('#hist').getBoundingClientRect();
      const frac = Math.max(0, Math.min(1, (e.clientX - box.left) / Math.max(1, box.width)));
      return state.histBaseMs + frac * state.histSpanMs;
    };
    $('#hist').onpointerdown = e => {
      state.isBrushing = true;
      dragStart = histPos(e);
      e.target.closest('svg').setPointerCapture(e.pointerId);
    };
    $('#hist').onpointermove = e => {
      if (dragStart !== null) {
        state.brush = [dragStart, histPos(e)].sort((a, b) => a - b);
        renderHist();
        renderTimeline(false);
      }
    };
    $('#hist').onpointerup = e => {
      if (dragStart !== null) {
        const p = histPos(e);
        state.brush = Math.abs(p - dragStart) < state.histSpanMs / 100 ? null : [dragStart, p].sort((a, b) => a - b);
        dragStart = null;
        state.isBrushing = false;
        renderHist();
        renderTimeline(false);
      }
    };
    $('#hist').onpointercancel = () => {
      dragStart = null;
      state.isBrushing = false;
    };
    $('#reset-brush').onclick = () => {
      const hadDeepLink = !!(state.fromIso || state.toIso || state.bandFilter || state.receiverFilter || state.bundleFilter);
      state.brush = null;
      state.fromIso = '';
      state.toIso = '';
      state.bandFilter = '';
      state.receiverFilter = '';
      state.bundleFilter = '';
      if (hadDeepLink) {
        state.unfilteredSightings = [];
        loadSightings();
      } else {
        renderHist();
        renderTimeline(false);
      }
    };
  }

  function applyUrlParams() {
    const qs = new URLSearchParams(window.location.search || '');
    const view = (qs.get('view') || '').trim().toLowerCase();
    if (view === 'fleet' || view === 'missions' || view === 'waterfall' || view === 'heatmap') {
      state.mode = 1;
    } else if (view === 'adsb') {
      state.mode = 0;
      state.kindFilter = 'flight';
    } else if (view === 'take' || view === 'sightings') {
      state.mode = 0;
    }
    const kindParam = (qs.get('kind') || '').trim().toLowerCase();
    const kindMap = {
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
    };
    if (kindMap[kindParam]) state.kindFilter = kindMap[kindParam];

    const band = (qs.get('band') || '').trim();
    if (band && band !== 'all') {
      state.bandFilter = band;
      state.heatmapBand = normalizeBand(band) || band;
    }
    const receiverId = (qs.get('receiver_id') || '').trim();
    if (receiverId) state.receiverFilter = receiverId;
    const bundleId = (qs.get('reflex_bundle_id') || '').trim();
    if (bundleId) state.bundleFilter = bundleId;

    // Source provenance: explicit ?source= always wins; default to 'physical',
    // except deep links targeting a specific bundle or virtual receiver default to 'all'.
    const srcParam = normalizeSource(qs.get('source'));
    if (srcParam) {
      state.source = srcParam;
    } else if (bundleId || (receiverId && isVirtualReceiver(receiverId))) {
      state.source = 'all';
    }

    const q = (qs.get('q') || qs.get('callsign') || '').trim();
    if (q) {
      state.q = q;
      const input = $('#search-input');
      if (input) input.value = q;
    }

    const fromRaw = (qs.get('from') || '').trim();
    const toRaw = (qs.get('to') || '').trim();
    const fromMs = fromRaw ? Date.parse(fromRaw) : NaN;
    const toMs = toRaw ? Date.parse(toRaw) : NaN;
    if (Number.isFinite(fromMs)) {
      state.fromIso = new Date(fromMs).toISOString();
      if (Number.isFinite(toMs) && toMs > fromMs) {
        state.toIso = new Date(toMs).toISOString();
      }
      const ageMins = Math.max(1, (Date.now() - fromMs) / 60000);
      const fit = RANGES.find(r => r.mins >= ageMins) || RANGES[RANGES.length - 1];
      state.rangeKey = fit.key;
    }
  }

  // ── Bootstrap ──────────────────────────────────────────────────────────
  applyUrlParams();
  renderControls();
  initEvents();
  Promise.all([loadFleet(true), loadSightings()]).then(() => {
    if (state.mode === 1) loadHeatmap(state.heatmapBand);
    connectSse();
  });
  setInterval(() => {
    loadFleet(false);
    if (state.mode === 1) {
      // WEB-BUG-10: Keep live waterfall refreshed during the 15s poll while on Tab 2.
      loadHeatmap(state.heatmapBand);
    } else if (!state.brush && !state.isBrushing && !isAudioPlaying()) {
      loadSightings();
    }
  }, 15_000);
})();
