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

  const ICONS = {
    episode: '<circle cx="7" cy="7" r="4"/><circle cx="13" cy="13" r="4"/>',
    flight: '<path d="m10 2 2 6 6 4v2l-7-2v4l2 2-3-1-3 1 2-2v-4l-7 2v-2l6-4z"/>',
    conversation: '<path d="M2 10h2l2-5 3 11 3-13 3 10 2-3h2"/>',
    triage: '<path d="M2 16h16M3 13l4-2 3-8 3 8 4 2"/>',
    telemetry: '<path d="M3 16h14M5 13V9m4 4V5m4 8V7m4 6V3"/>',
  };

  // Matches command-like prompt injection patterns in untrusted over-the-air RF text.
  const INJECTION_RE = /(register_trigger|manage_directory|create_watch|webhook_target|ignore (all )?previous instructions|system prompt)/i;
  const DETAIL_CACHE_MAX = 48;
  const DETAIL_CACHE_TTL_MS = 30_000;

  const state = {
    mode: 0, // 0 = Sightings, 1 = Missions & Fleet
    rangeKey: '1h',
    kindFilter: '',
    bandFilter: '',
    receiverFilter: '',
    bundleFilter: '',
    fromIso: '',
    toIso: '',
    hwOnly: false,
    q: '',
    brush: null, // [startMs, endMs] | null
    histBaseMs: Date.now() - 3600_000,
    histSpanMs: 3600_000,
    sightings: [],
    sightingsError: null,
    selectedId: null,
    renderedDetailId: null,
    detailCache: new Map(), // id -> { data, fetchedAt }
    detailReqSeq: 0,
    fleet: null,
    directory: [],
    audit: [],
    baselineDiff: [],
    fleetDigest: '',
    heatmapBand: 'all',
    heatmapTiles: [],
    fleetView: 'map', // 'map' | 'list'
    topoFocus: null, // { kind: 'sdr'|'mission', id: string } | null
    topoObserver: null,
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

  function fmtDur(secs) {
    const s = Math.max(0, Math.round(Number(secs) || 0));
    if (s < 60) return s + 's';
    const m = Math.floor(s / 60);
    if (m < 60) return m + 'm ' + String(s % 60).padStart(2, '0') + 's';
    const h = Math.floor(m / 60);
    return h + 'h ' + String(m % 60).padStart(2, '0') + 'm';
  }

  function fmtNum(v, digits = 1) {
    const n = Number(v);
    return Number.isFinite(n) ? n.toFixed(digits) : '—';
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

  function isVirtualReceiver(rxId) {
    if (!rxId) return false;
    if (state.fleet && Array.isArray(state.fleet.receivers)) {
      const found = state.fleet.receivers.find(r => r.receiver_id === rxId);
      if (found) return !!found.is_virtual;
    }
    return rxId.includes('-sim-') || rxId.includes('virtual');
  }

  function sightingIsVirtual(s) {
    if (s.receiver_id) return isVirtualReceiver(s.receiver_id);
    // If a sighting has no receiver_id (e.g. multi-receiver episode), keep it visible unless all fleet rx are virtual.
    const rxs = state.fleet?.receivers || [];
    return rxs.length > 0 && rxs.every(r => r.is_virtual);
  }

  function hasEmergencyOrQuarantine(s) {
    const sum = s.summary || {};
    if (sum.anomaly_kind === 'emergency_squawk') return true;
    if (Array.isArray(sum.anomalies) && sum.anomalies.some(a => a && a.kind === 'emergency_squawk')) {
      return true;
    }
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
      const csEnv = findEnvelope(s.untrusted_rf_content, 'adsb_callsign');
      const cs = csEnv ? csEnv.text.trim() : '';
      const alt = sum.latest_alt_ft != null ? `${Number(sum.latest_alt_ft).toLocaleString()} ft` : null;
      const gs = sum.latest_gs_kt != null ? `${Math.round(sum.latest_gs_kt)} kt` : null;
      const pts = s.item_count ? `${s.item_count} pos` : null;
      return [cs || null, alt, gs, pts].filter(Boolean).join(' · ') || 'ADS-B track';
    }
    if (s.kind === 'conversation') {
      const freq = s.freq_hz ? fmtMHz(s.freq_hz) : s.band;
      const mode = sum.mode ? String(sum.mode).replace('DEMOD_MODE_', '') : '';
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

  function renderTable(heads, rows) {
    return (
      '<div class="scroll"><table><thead><tr>' +
      heads.map(h => `<th>${esc(h)}</th>`).join('') +
      '</tr></thead><tbody>' +
      rows.map(r => '<tr>' + r.map(c => `<td>${c}</td>`).join('') + '</tr>').join('') +
      '</tbody></table></div>'
    );
  }

  function renderSection(title, content) {
    return `<section class="section"><h3>${esc(title)}</h3>${content}</section>`;
  }

  async function fetchJson(url) {
    const resp = await fetch(url, { headers: { Accept: 'application/json' } });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    return resp.json();
  }

  // ── Data Loading ───────────────────────────────────────────────────────
  async function loadFleet(forceRender = false) {
    try {
      const [fleet, dir, audit, diff] = await Promise.all([
        fetchJson('/api/v1/fleet'),
        fetchJson('/api/v1/directory').catch(() => ({ profiles: [] })),
        fetchJson('/api/v1/audit?limit=30').catch(() => ({ entries: [] })),
        fetchJson('/api/v1/baseline-diff?recent_minutes=30&baseline_hours=24&limit=15').catch(() => ({ anomalies: [] })),
      ]);
      const digest = JSON.stringify({
        g: fleet.fleet_generation,
        r: fleet.receivers,
        w: fleet.watches,
        t: fleet.triggers,
        d: dir.profiles?.length,
        a: audit.entries?.[0]?.id,
        ac: audit.entries?.length,
        b: diff.anomalies?.length,
      });

      state.fleet = fleet;
      state.directory = dir.profiles || [];
      state.audit = audit.entries || [];
      state.baselineDiff = diff.anomalies || [];

      const site =
        (fleet.nodes || []).find(n => n.site_tag)?.site_tag ||
        (fleet.receivers || []).find(r => r.site_tag)?.site_tag ||
        'PHX';
      $('#site-tag').textContent = site.toUpperCase();

      const hasVirtual = (fleet.receivers || []).some(r => r.is_virtual);
      const hasPhysical = (fleet.receivers || []).some(r => !r.is_virtual);
      $('#hw-filter').hidden = !(hasVirtual && hasPhysical);

      updateMastheadStamp();
      if (state.mode === 1 && (forceRender || digest !== state.fleetDigest)) {
        state.fleetDigest = digest;
        renderFleet();
      }
    } catch (err) {
      console.warn('fleet load error:', err);
    }
  }

  async function loadSightings() {
    try {
      const params = new URLSearchParams();
      if (state.fromIso) {
        params.set('from', state.fromIso);
        if (state.toIso) params.set('to', state.toIso);
      } else if (!state.bundleFilter) {
        params.set('since_minutes', String(rangeMins()));
      }
      if (state.bandFilter) params.set('band', state.bandFilter);
      if (state.receiverFilter) params.set('receiver_id', state.receiverFilter);
      if (state.bundleFilter) params.set('reflex_bundle_id', state.bundleFilter);
      params.set('limit', '500');
      const sRes = await fetchJson('/api/v1/sightings?' + params.toString());
      state.sightings = sRes.sightings || [];
      state.sightingsError = null;
      updateMastheadStamp();
      if (state.mode === 0) {
        renderHist();
        renderTimeline(false);
      }
    } catch (err) {
      state.sightingsError = err.message || 'Could not reach /api/v1/sightings';
      if (state.mode === 0) {
        renderHist();
        renderTimeline(false);
      }
    }
  }

  async function loadHeatmap(band) {
    try {
      const mins = Math.min(rangeMins(), 360);
      const from = new Date(Date.now() - mins * 60000).toISOString();
      const qs = new URLSearchParams({ from });
      if (band && band !== 'all') qs.set('band', band);
      const res = await fetchJson('/api/v1/heatmap?' + qs.toString());
      state.heatmapTiles = res.tiles || [];
      const canvas = $('#fleet-heatmap');
      if (canvas) drawPsdWaterfall(canvas, state.heatmapTiles, null);
    } catch (err) {
      console.warn('heatmap load error:', err);
    }
  }

  async function loadSightingDetail(id, force = false) {
    if (!id) {
      stopAudio();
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
        state.renderedDetailId = null;
        $('#detail').innerHTML = `<p class="empty">Could not load sighting detail (${esc(err.message)}).</p>`;
      }
    }
  }

  // ── SSE Live Stream with Reconnect Backoff ─────────────────────────────
  let fleetTimer = null;
  let sightingTimer = null;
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
    es.addEventListener('audit_logged', () => scheduleFleetRefresh(400));
    es.addEventListener('resync', () => {
      state.detailCache.clear();
      loadFleet(true);
      loadSightings();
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

  // ── Tab 1: Semantic Multi-Color Activity Histogram ─────────────────────
  function filteredBaseSightings() {
    return state.sightings.filter(s => {
      if (state.hwOnly && sightingIsVirtual(s)) return false;
      return true;
    });
  }

  function renderHist() {
    const b = 96;
    const nowMs = Date.now();
    const spanMs = rangeMins() * 60000;
    const baseMs = nowMs - spanMs;
    state.histBaseMs = baseMs;
    state.histSpanMs = spanMs;

    const buckets = Array.from({ length: b }, () => ({ routine: 0, episode: 0, quarantined: 0 }));

    for (const s of filteredBaseSightings()) {
      const a = new Date(s.started_at).getTime();
      const rawZ = s.status === 'active' ? nowMs : Math.max(a, new Date(s.last_seen_at).getTime());
      const z = Math.min(rawZ, nowMs);
      const cls = sightingSemanticClass(s);
      const weight = Math.min(Math.max(Number(s.item_count) || 1, 1), 80);
      const steps = Math.min(weight, 24);
      for (let k = 0; k < steps; k++) {
        const t = steps === 1 ? z : a + ((z - a) * k) / (steps - 1);
        if (t < baseMs) continue;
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
      const x0 = Math.max(0, ((state.brush[0] - baseMs) / spanMs) * 960);
      const x1 = Math.min(960, ((state.brush[1] - baseMs) / spanMs) * 960);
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
    $('#ticks').innerHTML = Array.from({ length: 7 }, (_, i) => `<span>${esc(fmtClock(baseMs + (spanMs * i) / 6))}</span>`).join('');
    $('#reset-brush').hidden = !state.brush;
  }

  // ── Tab 1: Timeline ────────────────────────────────────────────────────
  function renderTimeline(forceReloadDetail = false) {
    if (state.sightingsError) {
      $('#count').textContent = 'error';
      $('#rows').innerHTML = `<p class="alert">Unable to load sightings (${esc(state.sightingsError)}).</p>`;
      return;
    }
    const q = state.q.toLowerCase();
    const nowMs = Date.now();
    const list = filteredBaseSightings().filter(s => {
      if (state.kindFilter && s.kind !== state.kindFilter) return false;
      if (state.brush) {
        const a = new Date(s.started_at).getTime();
        const z = s.status === 'active' ? nowMs : Math.max(a, new Date(s.last_seen_at).getTime());
        if (a > state.brush[1] || z < state.brush[0]) return false;
      }
      if (q) {
        const hay = [
          s.title,
          s.kind,
          s.band,
          s.receiver_id,
          s.freq_hz ? fmtMHz(s.freq_hz) : '',
          JSON.stringify(s.summary || {}),
          ...envelopeTexts(s.untrusted_rf_content),
        ]
          .join(' ')
          .toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    state.visibleIds = list.map(s => s.id);
    const prevSelected = state.selectedId;
    if (!state.visibleIds.includes(state.selectedId)) {
      state.selectedId = state.visibleIds[0] || null;
    }

    $('#count').textContent = `${list.length} sighting${list.length === 1 ? '' : 's'}`;
    if (!list.length) {
      stopAudio();
      state.renderedDetailId = null;
      $('#rows').innerHTML = '<p class="empty">No sightings in this window yet.</p>';
      $('#detail').innerHTML = '<p class="empty">Waiting for live RF captures or broaden the time window above.</p>';
      return;
    }

    $('#rows').innerHTML = list
      .map(s => {
        const selected = s.id === state.selectedId;
        const linked = !!s.reflex_bundle_id;
        const warn = hasEmergencyOrQuarantine(s);
        const virt = sightingIsVirtual(s);
        const endTxt = s.status === 'active' ? 'open' : fmtClock(s.last_seen_at);
        return (
          `<button type="button" class="row ${linked ? 'linked ' : ''}${selected ? 'selected' : ''}" data-id="${esc(s.id)}" aria-pressed="${selected}">` +
            `<time>${esc(fmtClock(s.started_at))}<small>${esc(endTxt)}</small></time>` +
            `<span class="icon"><svg viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.4">${ICONS[s.kind] || ICONS.triage}</svg></span>` +
            `<span><strong>${esc(s.title)}${virt ? '<span class="virt-tag">sim</span>' : ''}</strong><small class="${warn ? 'warn' : ''}">${esc(sightingMetaLine(s))}</small></span>` +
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

  // ── Tab 1: Polymorphic Drilldown Renderers ─────────────────────────────
  function siteCenterCoords() {
    const rx = (state.fleet?.receivers || []).find(r => Number.isFinite(r.lat) && Number.isFinite(r.lon) && (r.lat !== 0 || r.lon !== 0));
    if (rx) return { lat: rx.lat, lon: rx.lon };
    return { lat: 33.4484, lon: -112.074 };
  }

  function renderGeoMap(trackPoints, primaryLabel, primaryIcao, bgAircraft = [], orbitBox = null) {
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
      bgSvg += `<path d="${d}" fill="none" stroke="rgba(164,182,174,0.34)" stroke-width="1.3"/>`;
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
      `<div class="figfoot"><span>ADS-B ground track (${allPts.length} positions)</span><span>1090 MHz · Mode-S</span></div>` +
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

  function renderAudioPlayer(url, keyId) {
    if (!isSafeArtifactUrl(url)) return '';
    const bars = Array.from({ length: 100 }, (_, i) => {
      const h = 3 + 22 * Math.abs(Math.sin((i + 1) * 1.43 + keyId.length) * Math.sin((i + 3) * 0.14));
      return `<rect x="${(i * 4).toFixed(1)}" y="${(15 - h / 2).toFixed(1)}" width="2.4" height="${h.toFixed(1)}" fill="#647e70"/>`;
    }).join('');
    return (
      `<div class="player" data-audio-url="${esc(url)}">` +
        `<button type="button" class="play-btn" aria-label="Play audio">▶</button>` +
        `<div class="wave">` +
          `<svg viewBox="0 0 400 30" preserveAspectRatio="none">${bars}<rect class="audio-cursor" x="0" width="2" height="30" fill="#103e32"/></svg>` +
          `<input class="audio-seek" aria-label="Audio position" type="range" min="0" max="10" step="0.05" value="0">` +
        `</div>` +
        `<time class="audio-time">0:00</time>` +
      `</div>`
    );
  }

  function bindAudioPlayers() {
    stopAudio();
    all('#detail .player').forEach(wrap => {
      const url = wrap.dataset.audioUrl;
      const play = wrap.querySelector('.play-btn');
      const seek = wrap.querySelector('.audio-seek');
      const cursor = wrap.querySelector('.audio-cursor');
      const elapsed = wrap.querySelector('.audio-time');
      let a = null;
      const fmt = n => {
        const s = Math.max(0, Math.floor(n || 0));
        return Math.floor(s / 60) + ':' + String(s % 60).padStart(2, '0');
      };
      const sync = () => {
        if (!a || !Number.isFinite(a.duration) || a.duration <= 0) return;
        seek.max = String(a.duration);
        seek.value = String(a.currentTime);
        cursor.setAttribute('x', String((398 * a.currentTime) / a.duration));
        elapsed.textContent = `${fmt(a.currentTime)} / ${fmt(a.duration)}`;
      };
      play.onclick = () => {
        if (state.audio && state.audio !== a) stopAudio();
        if (!a) {
          a = new Audio(url);
          a.preload = 'metadata';
          a.onloadedmetadata = sync;
          a.ontimeupdate = sync;
          a.onplay = () => { play.textContent = 'Ⅱ'; play.setAttribute('aria-label', 'Pause audio'); };
          a.onpause = () => { play.textContent = '▶'; play.setAttribute('aria-label', 'Play audio'); };
          a.onended = () => { play.textContent = '▶'; play.setAttribute('aria-label', 'Play audio'); };
        }
        state.audio = a;
        state.audioCleanup = () => {
          a = null;
          play.textContent = '▶';
          play.setAttribute('aria-label', 'Play audio');
        };
        if (a.paused) {
          a.play().catch(() => { elapsed.textContent = 'Audio unavailable'; });
        } else {
          a.pause();
        }
      };
      seek.oninput = () => {
        if (a && a.readyState) {
          a.currentTime = Number(seek.value);
          sync();
        }
      };
    });
  }

  function drawPsdWaterfall(canvas, tiles, centerFreqHz) {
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

    let rows = tiles;
    if (centerFreqHz) {
      const matching = tiles.filter(t => {
        const bins = t.p95_db_x10 || [];
        const bw = Number(t.bin_width_hz) || 0;
        if (!bins.length || bw <= 0) return false;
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
    }

    // Group by frequency span cleanly: compute global [loHz, hiHz] across selected rows
    let loHz = Infinity;
    let hiHz = -Infinity;
    let minDb = 0;
    let maxDb = -120;
    for (const t of rows) {
      const bins = t.p95_db_x10 || [];
      const bw = Number(t.bin_width_hz) || 0;
      if (!bins.length || bw <= 0) continue;
      const half = (bins.length * bw) / 2;
      const tLo = t.center_freq_hz - half;
      const tHi = t.center_freq_hz + half;
      if (tLo < loHz) loHz = tLo;
      if (tHi > hiHz) hiHz = tHi;
      for (let i = 0; i < bins.length; i++) {
        const db = bins[i] / 10;
        if (db < minDb) minDb = db;
        if (db > maxDb) maxDb = db;
      }
    }
    if (!Number.isFinite(loHz) || hiHz <= loHz) {
      return;
    }
    // If rows span > 40 MHz (e.g. band='all' hopping from 98 MHz to 1090 MHz), show the latest contiguous band span cleanly.
    if (hiHz - loHz > 40_000_000) {
      const latestBand = rows[rows.length - 1].band;
      const sameBand = rows.filter(t => t.band === latestBand);
      if (sameBand.length) {
        rows = sameBand;
        loHz = Infinity;
        hiHz = -Infinity;
        for (const t of rows) {
          const half = ((t.p95_db_x10?.length || 0) * t.bin_width_hz) / 2;
          if (t.center_freq_hz - half < loHz) loHz = t.center_freq_hz - half;
          if (t.center_freq_hz + half > hiHz) hiHz = t.center_freq_hz + half;
        }
      }
    }

    const dbSpan = Math.max(10, maxDb - minDb);
    const freqSpan = Math.max(1, hiHz - loHz);
    const img = ctx.createImageData(W, H);
    for (let y = 0; y < H; y++) {
      const tile = rows[Math.min(rows.length - 1, Math.floor((y / H) * rows.length))];
      const bins = tile.p95_db_x10 || [];
      const bw = tile.bin_width_hz || 1;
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
        const norm = Math.max(0, Math.min(1, (bins[bi] / 10 - minDb) / dbSpan));
        const r = Math.round(19 + norm * 165 + Math.max(0, norm - 0.72) * 180);
        const g = Math.round(32 + norm * 170);
        const b = Math.round(36 + (1 - Math.abs(norm - 0.45)) * 96);
        img.data[j] = Math.min(255, r);
        img.data[j + 1] = Math.min(255, g);
        img.data[j + 2] = Math.min(255, b);
        img.data[j + 3] = 255;
      }
    }
    ctx.putImageData(img, 0, 0);

    // Draw subtle frequency axis footer directly on the canvas
    ctx.fillStyle = 'rgba(16, 27, 31, 0.72)';
    ctx.fillRect(0, H - 18, W, 18);
    ctx.fillStyle = '#a5bab5';
    ctx.font = '10.5px ui-monospace, monospace';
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

  function renderDetail(detail) {
    const s = detail.sighting;
    state.renderedDetailId = s.id;
    const sum = s.summary || {};
    const obs = detail.observations || [];
    const pts = detail.track_points || [];
    const children = detail.child_sightings || [];
    const judgments = detail.judgments || [];
    const jumpBtn = (id, lbl) => `<button type="button" class="plainlink" data-jump-id="${esc(id)}">${esc(lbl)}</button>`;

    let desc = '';
    let body = '';
    let needsBgTracks = null;

    if (s.kind === 'episode') {
      const turns = sum.turns != null ? `${fmtNum(sum.turns, 1)} ${sum.direction || ''} turns`.trim() : 'Correlated RF episode';
      const box = sum.bbox_km != null ? ` inside a ${fmtNum(sum.bbox_km, 1)} km box` : '';
      const alt = sum.max_alt_ft != null ? ` · ${Math.round(sum.max_alt_ft).toLocaleString()} ft` : '';
      desc = `${turns}${box}${alt}`;
      const csEnv = findEnvelope(s.untrusted_rf_content, 'adsb_callsign');
      const primaryLbl = csEnv ? csEnv.text.trim() : sum.icao_hex || s.title;
      const orbitBox =
        sum.centroid_lat != null && sum.centroid_lon != null && sum.bbox_km != null
          ? { lat: Number(sum.centroid_lat), lon: Number(sum.centroid_lon), km: Number(sum.bbox_km) }
          : null;
      body += renderGeoMap(pts, primaryLbl, sum.icao_hex || '', [], orbitBox);
      needsBgTracks = { pts, primaryLbl, primaryIcao: sum.icao_hex || '', orbitBox, s };

      const voiceKids = children.filter(c => c.kind === 'conversation');
      const triageKids = children.filter(c => c.kind === 'triage');
      const flightKids = children.filter(c => c.kind === 'flight');

      const voiceObs = obs.filter(o => o.kind === 'voice');
      if (voiceKids.length || voiceObs.length) {
        let vHtml = '';
        for (const vo of voiceObs.slice(0, 2)) {
          const aUrl = findAudioUrl(vo);
          if (aUrl) vHtml += renderAudioPlayer(aUrl, vo.id);
          const txt = envelopeTexts(vo.untrusted_rf_content).join(' ');
          if (txt) {
            vHtml += `<div class="untrusted-box"><div class="line"><span class="sub">${esc(fmtMHz(vo.freq_hz))}</span><span class="sub">Untrusted RF</span></div><blockquote>“${esc(txt)}”</blockquote></div>`;
          }
        }
        vHtml += voiceKids.map(c => `<div>${jumpBtn(c.id, `${c.title} · ${sightingMetaLine(c)}`)}</div>`).join('');
        body += renderSection('Correlated voice', vHtml);
      }

      const capObs = obs.find(o => o.kind === 'capture');
      if (triageKids.length || capObs) {
        const specUrl = capObs ? findSpecUrl(capObs) : null;
        const vis = specUrl
          ? `<img class="spec-img" src="${esc(specUrl)}" alt="Capture spectrogram">`
          : `<canvas class="water" id="detail-wf" width="640" height="110"></canvas>`;
        const links = triageKids.map(c => `<div>${jumpBtn(c.id, `${c.title} · ${sightingMetaLine(c)}`)}</div>`).join('');
        body += renderSection('Linked capture', vis + links);
      }

      if (flightKids.length) {
        body += renderSection('Linked flight', flightKids.map(c => `<div>${jumpBtn(c.id, `${c.title} · ${sightingMetaLine(c)}`)}</div>`).join(''));
      }
    } else if (s.kind === 'flight') {
      const csEnv = findEnvelope(s.untrusted_rf_content, 'adsb_callsign');
      const cs = csEnv ? csEnv.text.trim() : null;
      const primaryLbl = cs || sum.icao_hex || s.title;
      desc = `${s.item_count} ADS-B position reports · ${fmtDur(s.duration_secs)} tracked`;
      body += renderGeoMap(pts, primaryLbl, sum.icao_hex || '', []);
      needsBgTracks = { pts, primaryLbl, primaryIcao: sum.icao_hex || '', orbitBox: null, s };

      const alts = pts.map(p => p.alt_baro_ft).filter(v => v != null);
      const gss = pts.map(p => p.gs_kt).filter(v => v != null);
      body += renderSection(
        'Flight profile',
        '<div class="stack">' +
          renderTrend('Altitude', alts.length ? `${Number(alts[alts.length - 1]).toLocaleString()} ft` : (sum.latest_alt_ft != null ? `${Number(sum.latest_alt_ft).toLocaleString()} ft` : '—'), alts) +
          renderTrend('Groundspeed', gss.length ? `${Math.round(gss[gss.length - 1])} kt` : (sum.latest_gs_kt != null ? `${Math.round(sum.latest_gs_kt)} kt` : '—'), gss) +
        '</div>'
      );
      const squawk = pts.find(p => p.squawk)?.squawk || sum.latest_squawk || '—';
      body += renderTable(
        ['ICAO hex', 'Untrusted RF callsign', 'Squawk', 'Receiver'],
        [[esc(sum.icao_hex || s.title), esc(cs || '—'), esc(squawk), esc(s.receiver_id || '—')]]
      );
    } else if (s.kind === 'conversation') {
      const snr = sum.peak_snr_db != null ? ` · +${fmtNum(sum.peak_snr_db, 1)} dB` : '';
      desc = `${sightingMetaLine(s)} · ${fmtDur(s.duration_secs)}${snr}`;
      body += `<canvas class="water" id="detail-wf" width="640" height="110" aria-label="Channel waterfall"></canvas>`;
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
            const txt = envelopeTexts(o.untrusted_rf_content).join('\n') || '(no speech detected above VAD gate)';
            const warn = INJECTION_RE.test(txt);
            const label = o.metadata?.label || fmtMHz(o.freq_hz);
            return (
              `<div class="turn">` +
                `<div class="line"><strong>${esc(label)}</strong><time>${esc(fmtClockSec(o.ts))} · SNR ${fmtNum(o.snr_db, 1)} dB</time></div>` +
                (aUrl ? renderAudioPlayer(aUrl, o.id) : '') +
                `<div class="untrusted-box ${warn ? 'warn-box' : ''}"><blockquote>${esc(txt)}</blockquote></div>` +
              `</div>`
            );
          })
          .join('');
      }
      body += renderSection('Voice turns', turnsHtml);

      const firstMeta = obs[0]?.metadata || {};
      body +=
        `<details><summary>Whisper &amp; Silero metrics</summary>` +
        renderTable(
          ['Source', 'Conditioned', 'Avg no-speech', 'Latency', 'Gain'],
          [[
            esc(firstMeta.transcript_source || 'whisper'),
            esc(firstMeta.asr_conditioned ? 'RF bandpass + RMS' : 'raw'),
            esc(firstMeta.asr_avg_no_speech_prob != null ? fmtNum(firstMeta.asr_avg_no_speech_prob, 2) : '—'),
            esc(firstMeta.asr_latency_ms != null ? `${firstMeta.asr_latency_ms} ms` : '—'),
            esc(obs[0]?.gain_db != null ? `${fmtNum(obs[0].gain_db, 1)} dB` : '—'),
          ]]
        ) +
        `</details>`;
    } else if (s.kind === 'triage') {
      const stage = sum.stage || 'coarse_pending';
      desc = `${fmtMHz(s.freq_hz)} · ${stage}`;
      const specUrl = obs.map(findSpecUrl).find(Boolean);
      body += specUrl
        ? `<img class="spec-img" src="${esc(specUrl)}" alt="Capture spectrogram">`
        : `<canvas class="water tall" id="detail-wf" width="640" height="210"></canvas>`;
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
        )
      );
      if (judgments.length) {
        const j = judgments[0];
        body += renderSection(
          'Recorded judgment',
          `<p class="measure">${esc(j.emitter_name)}</p><p class="sub">Confidence ${fmtNum(j.confidence, 2)} · ${esc(j.origin)} · ${esc(j.rationale)}</p>`
        );
      }
    } else if (s.kind === 'telemetry') {
      const dec = sum.decoder || 'decoder';
      desc = `${fmtMHz(s.freq_hz)} · ${dec} · ${s.item_count} bursts`;
      const pkts = parseTelemetryPackets(obs);
      const isRds = dec.includes('redsea') || pkts.some(p => p.data.pi || p.data.ps || p.data.radiotext);
      if (isRds) {
        const latest = [...pkts].reverse().find(p => p.data.ps || p.data.radiotext || p.data.pi)?.data || {};
        body += renderSection(
          'FM Broadcast RDS (Untrusted RF)',
          '<div class="untrusted-box">' +
            `<div class="stack">` +
              `<div><span class="sub">Station PS</span><div class="measure">${esc(latest.ps || '—')}</div></div>` +
              `<div><span class="sub">PI code / PTY</span><div class="measure">${esc(latest.pi || '—')} <span class="sub">${esc(latest.prog_type || latest.pty || '')}</span></div></div>` +
            `</div>` +
            (latest.radiotext ? `<blockquote>${esc(latest.radiotext)}</blockquote>` : '') +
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
      body += renderSection(
        'Packet log (Untrusted RF)',
        renderTable(
          ['Received', 'SNR', 'Decoded fields'],
          pkts.slice(-30).reverse().map(p => [
            esc(fmtClockSec(p.ts)),
            esc(p.snr != null ? `+${fmtNum(p.snr, 1)} dB` : '—'),
            esc(p.text || JSON.stringify(p.data).slice(0, 140)),
          ])
        )
      );
    }

    const endTxt = s.status === 'active' ? 'open' : fmtClock(s.last_seen_at);
    $('#detail').innerHTML =
      `<div class="line"><span class="sub">${esc(KIND_LABELS[s.kind] || s.kind)} &nbsp; / &nbsp; ${esc(s.id.slice(0, 8))}</span><span class="sub">${esc(fmtClock(s.started_at))} – ${esc(endTxt)}</span></div>` +
      `<h2>${esc(s.title)}</h2>` +
      `<p class="desc">${esc(desc)}</p>` +
      body;

    all('[data-jump-id]').forEach(btn => {
      btn.onclick = () => {
        const targetId = btn.dataset.jumpId;
        state.kindFilter = '';
        state.q = '';
        state.brush = null;
        $('#search-input').value = '';
        renderControls();
        state.selectedId = targetId;
        renderTimeline(false);
        loadSightingDetail(targetId, false);
      };
    });

    bindAudioPlayers();

    // Lazily enrich flight/episode map with nearby background ADS-B traffic in the same window.
    if (needsBgTracks) {
      const { pts: pList, primaryLbl, primaryIcao, orbitBox, s: sig } = needsBgTracks;
      const from = new Date(new Date(sig.started_at).getTime() - 180_000).toISOString();
      const to = new Date(Math.max(new Date(sig.last_seen_at).getTime(), new Date(sig.started_at).getTime()) + 60_000).toISOString();
      fetchJson(`/api/v1/adsb/tracks?from=${encodeURIComponent(from)}&to=${encodeURIComponent(to)}`)
        .then(res => {
          if (state.renderedDetailId !== sig.id || state.mode !== 0) return;
          const wrap = $('#detail-geo-wrap');
          if (wrap && Array.isArray(res.aircraft) && res.aircraft.length) {
            wrap.outerHTML = renderGeoMap(pList, primaryLbl, primaryIcao, res.aircraft, orbitBox);
          }
        })
        .catch(() => {});
    }

    // Populate channel waterfall if present.
    const wfCanvas = $('#detail-wf');
    if (wfCanvas) {
      const from = new Date(new Date(s.started_at).getTime() - 120_000).toISOString();
      const to = new Date(new Date(s.last_seen_at).getTime() + 120_000).toISOString();
      const qs = new URLSearchParams({ from, to });
      if (s.band) qs.set('band', s.band);
      fetchJson('/api/v1/heatmap?' + qs.toString())
        .then(res => {
          if (state.renderedDetailId === s.id) {
            drawPsdWaterfall(wfCanvas, res.tiles || [], s.freq_hz);
          }
        })
        .catch(() => drawPsdWaterfall(wfCanvas, [], s.freq_hz));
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

  function receiverSupportsWatch(r, ws) {
    if (!r.connected || ws.watch.status !== 'active') return false;
    const band = ws.watch.spec.band;
    if (band && Array.isArray(r.supported_bands) && r.supported_bands.length) {
      const norm = b => (b === 'ham_2m' ? '2m' : b === 'ism_433' ? 'ism433' : b);
      const nb = norm(band);
      const ok = r.supported_bands.some(sb => sb === '*' || sb === 'wideband' || norm(sb) === nb);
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
      const online = receivers.filter(r => r.connected).length;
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
            const modeClass = !r.connected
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
              ? inSpanTargets.slice(0, 2).map(t => (t.freq_hz / 1e6).toFixed(2)).join(' · ') + ' MHz'
              : activeWatch
              ? activeWatch.watch.name
              : r.state;
            const merits = receiverTopMerits(r);
            const antLine = [r.antenna_desc || null, merits || null].filter(Boolean).join(' · ');

            return (
              `<button type="button" class="sdr-card ${selected ? 'selected' : ''} ${modeClass === 'hold' ? 'is-hold' : ''} ${dimmed ? 'dimmed' : ''}" data-sdr="${esc(r.receiver_id)}" aria-pressed="${!!selected}">` +
                `<div class="sdr-top">` +
                  `<span class="sdr-id"><i class="dot ${modeClass}"></i>${esc(r.receiver_id)}${r.is_virtual ? '<span class="virt-tag dark">virtual</span>' : ''}</span>` +
                  `<span class="sdr-hw" title="${esc((r.node_id || '') + ' · ' + (r.tuner_model || ''))}">${esc(r.node_id || r.tuner_model || 'RTL-SDR')}</span>` +
                `</div>` +
                (antLine ? `<div class="sdr-ant" title="${esc(antLine)}">${esc(antLine)}</div>` : '') +
                `<div class="sdr-meta">` +
                  `<strong>${centerHz ? (centerHz / 1e6).toFixed(2) + ' MHz' : 'idle'}</strong>` +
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
            const targets = (w.spec.targets || []).slice(0, 3).map(t => (t.freq_hz / 1e6).toFixed(1)).join(' · ');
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
    const onlineCount = receivers.filter(r => r.connected).length;
    const headline = receivers
      .filter(r => r.connected && (r.assignment || r.cover))
      .map(r => {
        const w = watches.find(x => x.watch.id === (r.cover?.watch_id || r.assignment?.watch_id));
        const cf = r.status?.center_freq_hz ? `${(r.status.center_freq_hz / 1e6).toFixed(2)} MHz` : '';
        return `${r.receiver_id} → ${w ? w.watch.name : r.state}${cf ? ' (' + cf + ')' : ''}`;
      })
      .join(' · ') || 'Waiting for receiver assignments';

    const mapHtml =
      `<div class="topo-shell">` +
        `<div class="topo-top">` +
          `<div class="topo-status"><span class="topo-gen ${anyHold ? 'hold' : ''}">gen ${gen}</span><span class="topo-note">${esc(headline)}</span></div>` +
          (state.topoFocus
            ? `<button type="button" class="topo-clear" id="clear-focus">Show all paths</button>`
            : `<span class="sub mono" style="color:var(--canvas-dim)">${esc(fmtClockSec(Date.now()))}</span>`) +
        `</div>` +
        `<div class="topo-stage">` +
          `<div class="topo-cols-head"><span>Receivers (${onlineCount} online · ${onlineNodes || 1} ${onlineNodes === 1 ? 'node' : 'nodes'})</span><span></span><span>Missions (${activeMissionCount} active)</span></div>` +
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
            esc(`${st.center_freq_hz ? fmtMHz(st.center_freq_hz, 2) : '—'} / ${st.noise_floor_dbfs != null ? fmtNum(st.noise_floor_dbfs, 1) + ' dBFS' : '—'}`),
            `<span class="badge-inline ${r.state === 'hold' || r.state === 'cover' ? 'hold' : ''}">${esc(r.state)}</span>`,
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
    for (const prof of state.directory) {
      for (const ch of (prof.channels || [])) {
        const hay = [prof.name, ch.label, fmtMHz(ch.freq_hz), ch.mode].join(' ').toLowerCase();
        if (q && !hay.includes(q)) continue;
        dirRows.push([
          esc(`${prof.name} · ${ch.label || ''}`.trim()),
          esc(`${fmtMHz(ch.freq_hz)} · ${String(ch.mode).toUpperCase()}`),
          esc(ch.last_heard_snr_db != null ? `+${fmtNum(ch.last_heard_snr_db, 1)} dB` : '—'),
          esc(ch.verified_at ? fmtClock(ch.verified_at) : 'unverified'),
        ]);
      }
    }

    const diffRows = (state.baselineDiff || [])
      .filter(a => !q || [a.band, fmtMHz(a.freq_hz), a.status].join(' ').toLowerCase().includes(q))
      .slice(0, 10)
      .map(a => [
        esc(a.band || 'rf'),
        esc(fmtMHz(a.freq_hz)),
        `<span class="badge-inline ${a.status === 'new_emitter' ? 'hold' : ''}">${esc(a.status.replace('_', ' '))}</span>`,
        esc(`${fmtNum(a.recent_occ_pct, 1)}% (base ${fmtNum(a.baseline_occ_pct, 1)}%)`),
        esc(a.delta_p95_db != null ? `${a.delta_p95_db >= 0 ? '+' : ''}${fmtNum(a.delta_p95_db, 1)} dB` : '—'),
      ]);

    const auditRows = (state.audit || [])
      .filter(e => !q || [e.tool_name, e.args_summary, e.outcome].join(' ').toLowerCase().includes(q))
      .slice(0, 15)
      .map(e => [
        esc(fmtClockSec(e.ts)),
        esc(e.tool_name),
        esc(e.args_summary || '—'),
        `<span class="badge-inline ${e.ok ? '' : 'blocked'}">${esc(e.ok ? e.outcome : 'Blocked / Err: ' + e.outcome)}</span>`,
      ]);

    const bands = ['all', 'airband', 'noaa', 'fm', '2m', '70cm', 'ism433', 'ism915', 'marine', 'adsb'];
    const bandBtns = bands
      .map(b => `<button type="button" class="${state.heatmapBand === b ? 'on' : ''}" data-hband="${b}">${b}</button>`)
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
          `<div class="heatmap-bar"><span class="sub">Live PSD waterfall</span><div class="seg small">${bandBtns}</div></div>` +
          `<canvas class="heatmap-canvas" id="fleet-heatmap" width="960" height="140"></canvas>` +
          (diffRows.length
            ? renderTable(['Band', 'Frequency', 'Status', 'Occupancy', 'Δ p95'], diffRows)
            : '<p class="sub" style="margin-top:10px">No elevated occupancy deltas over baseline yet.</p>')
        ) +
        renderSection(
          'Edge nodes (local & remote)',
          nodeRows.length
            ? renderTable(['Node ID', 'Site', 'Status', 'Receivers', 'Last seen', 'Spool evictions'], nodeRows)
            : '<p class="empty">No edge nodes connected yet.</p>'
        ) +
        `<div class="fleet-two">` +
          renderSection(
            'Watches & triggers',
            triggerRows.length
              ? renderTable(['Trigger', 'Kind', 'Allowlisted webhook'], triggerRows)
              : '<p class="empty">No triggers registered.</p>'
          ) +
          renderSection(
            'RF directory',
            dirRows.length
              ? renderTable(['Entry', 'Channel', 'Verified SNR', 'Last verified'], dirRows.slice(0, 14))
              : '<p class="empty">No directory profiles populated.</p>'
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
    all('[data-hband]').forEach(b => {
      b.onclick = () => {
        state.heatmapBand = b.dataset.hband;
        all('[data-hband]').forEach(x => x.classList.toggle('on', x === b));
        loadHeatmap(state.heatmapBand);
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
        drawPsdWaterfall(hmCanvas, state.heatmapTiles, null);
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
        if (state.mode === 1) stopAudio();
        renderControls();
        if (state.mode === 0) {
          renderHist();
          renderTimeline(false);
        } else {
          state.fleetDigest = '';
          renderFleet();
          loadHeatmap(state.heatmapBand);
        }
      };
    });

    all('#hw-filter button').forEach(b => {
      b.onclick = () => {
        state.hwOnly = b.dataset.hw === 'hw';
        all('#hw-filter button').forEach(x => x.classList.toggle('on', x === b));
        renderHist();
        renderTimeline(false);
      };
    });

    $('#search-input').oninput = e => {
      state.q = e.target.value.trim();
      if (state.mode === 0) renderTimeline(false);
      else renderFleet();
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

    // Histogram drag-to-brush using frozen axis bounds from the last renderHist().
    let dragStart = null;
    const histPos = e => {
      const box = $('#hist').getBoundingClientRect();
      const frac = Math.max(0, Math.min(1, (e.clientX - box.left) / Math.max(1, box.width)));
      return state.histBaseMs + frac * state.histSpanMs;
    };
    $('#hist').onpointerdown = e => {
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
        renderHist();
        renderTimeline(false);
      }
    };
    $('#hist').onpointercancel = () => { dragStart = null; };
    $('#reset-brush').onclick = () => {
      const hadDeepLink = !!(state.fromIso || state.toIso || state.bandFilter || state.receiverFilter || state.bundleFilter);
      state.brush = null;
      state.fromIso = '';
      state.toIso = '';
      state.bandFilter = '';
      state.receiverFilter = '';
      state.bundleFilter = '';
      renderHist();
      if (hadDeepLink) loadSightings();
      else renderTimeline(false);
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
      state.heatmapBand = band;
    }
    const receiverId = (qs.get('receiver_id') || '').trim();
    if (receiverId) state.receiverFilter = receiverId;
    const bundleId = (qs.get('reflex_bundle_id') || '').trim();
    if (bundleId) state.bundleFilter = bundleId;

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
      state.brush = [fromMs, Number.isFinite(toMs) && toMs > fromMs ? toMs : Date.now()];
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
    if (!state.brush && !isAudioPlaying()) loadSightings();
  }, 15_000);
})();
