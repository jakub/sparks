'use strict';
(() => {
  const $ = (s, r = document) => r.querySelector(s);
  const arr = (x) => (Array.isArray(x) ? x : []);
  const num = (x) => (typeof x === 'number' && Number.isFinite(x) ? x : null);
  const str = (x) => (typeof x === 'string' ? x : x == null ? '' : String(x));
  const obj = (x) => (x && typeof x === 'object' && !Array.isArray(x) ? x : {});
  const clamp = (v, a, b) => (v < a ? a : v > b ? b : v);

  const BANDS = ['all', 'airband', 'ham_2m', 'adsb', 'noaa', 'ism_433'];
  const KINDS = ['all', 'voice', 'adsb_anomaly', 'capture', 'ism_packet'];
  const WINDOWS = { '15m': 9e5, '1h': 36e5, '6h': 216e5, '24h': 864e5 };
  const METRICS = { p50: 'p50_db_x10', p95: 'p95_db_x10', max: 'max_db_x10' };
  const REFRESH_MS = 5000;
  const DIR_EVERY = 6;
  const FETCH_TIMEOUT_MS = 9000;
  const MAX_ROWS = 400;
  const HOME = { lat: 33.4342, lon: -112.0116, tag: 'KPHX' };
  const BAND_COLOR = { airband: '#5ec8e5', ham_2m: '#9bd65c', adsb: '#e6c75a', noaa: '#7aa7ff', ism_433: '#e8955a' };
  const KIND_COLOR = { voice: '#5ec8e5', adsb_anomaly: '#ff5a4f', capture: '#7aa7ff', ism_packet: '#e8955a' };
  const OTHER = '#6b7683';
  const BAND_RANGES = [
    ['airband', 108e6, 137e6], ['noaa', 137e6, 138e6], ['ham_2m', 144e6, 148e6],
    ['noaa', 162.39e6, 162.56e6], ['ism_433', 433e6, 435e6], ['adsb', 1089e6, 1091e6],
  ];

  const MAGMA = ['#000004', '#100b2e', '#2c115f', '#51127c', '#721f81', '#932b80', '#b73779', '#d8456c', '#f1605d', '#fc8961', '#feb078', '#fed799', '#fcfdbf'];
  const LUT = (() => {
    const rgb = MAGMA.map((c) => [1, 3, 5].map((i) => parseInt(c.slice(i, i + 2), 16)));
    const out = new Uint8ClampedArray(256 * 3);
    for (let k = 0; k < 256; k++) {
      const p = (k / 255) * (rgb.length - 1);
      const i = Math.min(rgb.length - 2, Math.floor(p));
      const f = p - i;
      for (let c = 0; c < 3; c++) out[k * 3 + c] = rgb[i][c] + (rgb[i + 1][c] - rgb[i][c]) * f;
    }
    return out;
  })();

  const state = {
    band: 'all', kind: 'all', q: '', win: '1h', from: null, to: null, bundle: '',
    tab: 'take', metric: 'p50', auto: true,
    range: { from: Date.now() - WINDOWS['1h'], to: Date.now() },
    data: { fleet: null, heat: null, take: null, adsb: null, dir: null },
    errors: {}, selIcao: null, tick: 0, lastOk: 0, latency: 0,
  };

  // ---------- dom helpers ----------
  function h(tag, props, ...kids) {
    const el = document.createElement(tag);
    if (props) {
      for (const [k, v] of Object.entries(props)) {
        if (v == null || v === false) continue;
        if (k === 'class') el.className = v;
        else if (k === 'text') el.textContent = v;
        else if (k === 'style') el.style.cssText = v;
        else if (k === 'dataset') Object.assign(el.dataset, v);
        else if (k.startsWith('on') && typeof v === 'function') el.addEventListener(k.slice(2), v);
        else el.setAttribute(k, v === true ? '' : v);
      }
    }
    for (const c of kids.flat(Infinity)) {
      if (c == null || c === false) continue;
      el.append(c instanceof Node ? c : String(c));
    }
    return el;
  }
  const svgNS = 'http://www.w3.org/2000/svg';
  function warnIcon() {
    const s = document.createElementNS(svgNS, 'svg');
    s.setAttribute('viewBox', '0 0 12 12');
    s.setAttribute('aria-hidden', 'true');
    const p = document.createElementNS(svgNS, 'path');
    p.setAttribute('d', 'M6 1 11.5 10.8H.5Z M6 4.5v3 M6 8.8v.4');
    p.setAttribute('fill', 'none');
    p.setAttribute('stroke', 'currentColor');
    p.setAttribute('stroke-width', '1.3');
    p.setAttribute('stroke-linejoin', 'round');
    s.append(p);
    return s;
  }

  function setEmpty(sel, msg, isErr) {
    const el = $(sel);
    if (!el) return;
    if (!msg) { el.hidden = true; return; }
    el.hidden = false;
    el.textContent = msg;
    el.classList.toggle('err', !!isErr);
  }

  function safe(label, fn) {
    try { fn(); } catch (e) { console.warn(`[sparks] render ${label} failed`, e); }
  }

  // ---------- formatting ----------
  function fmtMHz(hz) {
    const v = num(hz);
    if (v == null) return '—';
    let s = (v / 1e6).toFixed(4);
    if (s.endsWith('0')) s = s.slice(0, -1);
    return s;
  }
  const pad = (n) => String(n).padStart(2, '0');
  function toDate(iso) { const t = Date.parse(iso); return Number.isFinite(t) ? new Date(t) : null; }
  function fmtTime(d, secs = true) {
    if (!d) return '—';
    return `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}${secs ? ':' + pad(d.getUTCSeconds()) : ''}`;
  }
  function fmtDate(d) {
    if (!d) return '';
    return `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
  }
  function fmtAgo(ms) {
    if (!Number.isFinite(ms)) return '';
    const s = Math.max(0, Math.round(ms / 1000));
    if (s < 60) return `${s}s ago`;
    if (s < 3600) return `${Math.round(s / 60)}m ago`;
    if (s < 86400) return `${Math.round(s / 3600)}h ago`;
    return `${Math.round(s / 86400)}d ago`;
  }
  function fmtAlt(ft) {
    const v = num(ft);
    if (v == null) return '';
    if (v >= 18000) return `FL${pad(Math.round(v / 100))}`;
    return `${Math.round(v).toLocaleString('en-US')}ft`;
  }
  function bandOf(hz) {
    const v = num(hz);
    if (v == null) return '';
    for (const [b, lo, hi] of BAND_RANGES) if (v >= lo && v < hi) return b;
    return '';
  }
  function snrColor(db) {
    const v = num(db);
    if (v == null) return OTHER;
    if (v >= 20) return '#3ddc84';
    if (v >= 12) return '#9bd65c';
    if (v >= 6) return '#f2a93b';
    return '#ff5a4f';
  }
  function safeUrl(u) {
    if (typeof u !== 'string' || !u) return null;
    try {
      const url = new URL(u, location.href);
      if (url.origin !== location.origin) return null;
      if (url.protocol !== 'http:' && url.protocol !== 'https:') return null;
      return url.pathname + url.search;
    } catch { return null; }
  }
  function bandPill(b) {
    const name = str(b) || 'unknown';
    return h('span', { class: 'pill', style: `--c:${BAND_COLOR[name] || OTHER}`, text: name });
  }

  // ---------- url state ----------
  function parseTs(s) {
    if (!s) return null;
    const t = Date.parse(s);
    return Number.isFinite(t) ? t : null;
  }
  function readUrl() {
    const p = new URLSearchParams(location.search);
    if (BANDS.includes(p.get('band'))) state.band = p.get('band');
    if (KINDS.includes(p.get('kind'))) state.kind = p.get('kind');
    state.q = p.get('q') || '';
    state.bundle = p.get('reflex_bundle_id') || '';
    if (WINDOWS[p.get('window')]) state.win = p.get('window');
    else if (state.bundle) state.win = '24h';
    const f = parseTs(p.get('from'));
    const t = parseTs(p.get('to'));
    if (f != null && t != null && f < t) { state.from = f; state.to = t; state.win = null; }
    if (p.get('tab') === 'directory') state.tab = 'directory';
    if (METRICS[p.get('metric')]) state.metric = p.get('metric');
    if (p.get('auto') === '0') state.auto = false;
  }
  function writeUrl() {
    const p = new URLSearchParams();
    if (state.band !== 'all') p.set('band', state.band);
    if (state.kind !== 'all') p.set('kind', state.kind);
    if (state.q) p.set('q', state.q);
    if (state.bundle) p.set('reflex_bundle_id', state.bundle);
    if (state.from != null) {
      p.set('from', new Date(state.from).toISOString());
      p.set('to', new Date(state.to).toISOString());
    } else if (state.win !== '1h') p.set('window', state.win);
    if (state.tab !== 'take') p.set('tab', state.tab);
    if (state.metric !== 'p50') p.set('metric', state.metric);
    if (!state.auto) p.set('auto', '0');
    const qs = p.toString();
    history.replaceState(null, '', qs ? `?${qs}` : location.pathname);
  }
  function computeRange() {
    if (state.from != null) return { from: state.from, to: state.to };
    const to = Date.now();
    return { from: to - WINDOWS[state.win || '1h'], to };
  }

  // ---------- fetching ----------
  async function fetchJSON(path, params, signal) {
    const url = new URL(path, location.href);
    for (const [k, v] of Object.entries(params || {})) if (v != null && v !== '') url.searchParams.set(k, v);
    const ac = new AbortController();
    const kill = () => ac.abort();
    signal?.addEventListener('abort', kill, { once: true });
    const timer = setTimeout(kill, FETCH_TIMEOUT_MS);
    try {
      const res = await fetch(url, { signal: ac.signal, headers: { accept: 'application/json' } });
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.json();
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener('abort', kill);
    }
  }

  let inflight = null;
  let seq = 0;
  let timer = null;

  async function refresh() {
    clearTimeout(timer);
    inflight?.abort();
    const ac = new AbortController();
    inflight = ac;
    const my = ++seq;
    state.tick++;
    setConn('busy');
    state.range = computeRange();
    const iso = { from: new Date(state.range.from).toISOString(), to: new Date(state.range.to).toISOString() };
    const band = state.band === 'all' ? '' : state.band;
    const loadDir = state.data.dir == null || state.errors.dir || state.tick % DIR_EVERY === 1;
    const jobs = [
      ['fleet', fetchJSON('/api/v1/fleet', null, ac.signal)],
      ['heat', state.band === 'adsb' ? Promise.resolve({ tiles: [] }) : fetchJSON('/api/v1/heatmap', { band: heatBand(), ...iso }, ac.signal)],
      ['take', fetchJSON('/api/v1/take', { band, ...iso, q: state.q, kind: state.kind === 'all' ? '' : state.kind, reflex_bundle_id: state.bundle }, ac.signal)],
      ['adsb', fetchJSON('/api/v1/adsb/tracks', iso, ac.signal)],
    ];
    if (loadDir) jobs.push(['dir', fetchJSON('/api/v1/directory', null, ac.signal)]);
    const t0 = performance.now();
    const results = await Promise.allSettled(jobs.map((j) => j[1]));
    if (my !== seq) return;
    inflight = null;
    state.latency = performance.now() - t0;
    let ok = 0;
    results.forEach((r, i) => {
      const key = jobs[i][0];
      if (r.status === 'fulfilled' && r.value && typeof r.value === 'object') {
        state.data[key] = r.value;
        delete state.errors[key];
        ok++;
      } else {
        const e = r.status === 'rejected' ? r.reason : new Error('malformed response');
        state.errors[key] = e?.name === 'AbortError' ? 'timed out' : str(e?.message || e);
      }
    });
    if (ok) state.lastOk = Date.now();
    setConn(ok === results.length ? 'live' : ok === 0 ? 'down' : 'degraded');
    renderAll();
    schedule();
  }

  function schedule() {
    clearTimeout(timer);
    if (state.auto && !document.hidden) timer = setTimeout(refresh, REFRESH_MS);
  }

  function setConn(s) {
    const el = $('#conn');
    el.dataset.state = s;
    const failed = Object.keys(state.errors);
    $('#conn-label').textContent = { live: 'live', degraded: 'degraded', down: 'offline', busy: 'syncing' }[s];
    el.title = failed.length ? `failed: ${failed.map((k) => `${k} (${state.errors[k]})`).join(', ')}` : 'all endpoints responding';
    if (s !== 'busy' && state.lastOk) {
      $('#updated').textContent = `${fmtTime(new Date(state.lastOk))}Z · ${Math.round(state.latency)}ms`;
    }
  }

  function renderAll() {
    safe('fleet', renderFleet);
    safe('controls', renderControls);
    safe('hist', renderHist);
    safe('heat', renderHeat);
    safe('scope', renderScope);
    safe('anoms', renderAnoms);
    safe('take', renderTake);
    safe('dir', renderDir);
    safe('foot', () => {
      const { from, to } = state.range;
      $('#foot-range').textContent = `${fmtDate(new Date(from))} ${fmtTime(new Date(from), false)}Z → ${fmtDate(new Date(to))} ${fmtTime(new Date(to), false)}Z`;
    });
  }

  // ---------- fleet ----------
  function renderFleet() {
    const root = $('#fleet');
    const f = obj(state.data.fleet);
    const rxs = arr(f.receivers);
    const cards = rxs.map((r) => {
      r = obj(r);
      const st = obj(r.status);
      const band = bandOf(st.center_freq_hz) || arr(r.supported_bands)[0] || '';
      const clip = num(st.adc_clip_pct);
      const badges = [
        h('span', { class: `badge ${r.is_virtual ? 'virtual' : 'live'}`, text: r.is_virtual ? 'virtual' : 'live hw' }),
        st.hold_id ? h('span', { class: 'badge hold', title: `hold ${str(st.hold_id)}`, text: 'hold' }) : null,
        clip != null && clip > 0.1 ? h('span', { class: 'badge clip', title: 'ADC clipping', text: `clip ${clip.toFixed(1)}%` }) : null,
        st.settled === false ? h('span', { class: 'badge settle', text: 'settling' }) : null,
      ];
      const sr = num(st.sample_rate_hz);
      const nf = num(st.noise_floor_dbfs);
      const gain = num(st.gain_db);
      return h('article', { class: 'rx', style: `--band:${BAND_COLOR[band] || OTHER}` },
        h('div', { class: 'rx-head' },
          h('span', { class: 'rx-serial', title: str(r.serial), text: str(r.serial) || str(r.receiver_id) || 'receiver' }),
          band ? bandPill(band) : null),
        h('div', { class: 'rx-sub', title: str(r.antenna_desc) },
          [str(r.receiver_id), str(r.site_tag), str(r.tuner_model)].filter(Boolean).join(' · ')),
        h('div', { class: 'rx-freq' }, h('span', { class: 'mhz', text: fmtMHz(st.center_freq_hz) }), h('span', { class: 'u', text: 'MHz' })),
        h('div', { class: 'rx-stats' },
          h('span', null, 'gain', h('b', { text: gain == null ? '—' : `${gain.toFixed(1)} dB` })),
          h('span', null, 'nf', h('b', { text: nf == null ? '—' : `${nf.toFixed(1)} dBFS` })),
          h('span', null, 'fs', h('b', { text: sr == null ? '—' : `${(sr / 1e6).toFixed(2)} MS/s` }))),
        h('div', { class: 'rx-badges' }, badges));
    });

    const watches = arr(f.watches);
    const triggers = arr(f.triggers);
    const ops = h('article', { class: 'ops' },
      h('h3', { text: `watches · ${watches.filter((w) => obj(w).status === 'active').length}/${watches.length} active` }),
      watches.length ? watches.slice(0, 4).map((w) => {
        w = obj(w);
        const pct = num(obj(w.coverage_plan).continuous_pct);
        return h('div', { class: 'ops-row', title: `${str(w.kind)} · priority ${str(w.priority)} · ${str(w.status)}` },
          h('span', { class: 'n', text: str(w.name) || str(w.id) }),
          h('span', { class: 'bar' }, h('i', { style: `width:${clamp(pct ?? 0, 0, 100)}%` })),
          h('span', { class: 'v', text: pct == null ? '—' : `${Math.round(pct)}%` }));
      }) : h('div', { class: 'ops-row' }, h('span', { class: 'n', style: 'color:var(--dim)', text: 'no watches' })),
      h('div', { class: 'ops-sep' }),
      h('h3', { text: `triggers · ${triggers.filter((t) => obj(t).enabled).length} armed` }),
      triggers.length ? triggers.slice(0, 3).map((t) => {
        t = obj(t);
        return h('div', { class: 'ops-row', title: `${str(t.kind)} → ${str(t.webhook_target)}` },
          h('span', { class: 'n', text: str(t.name) || str(t.id) }),
          h('span', { class: 'v', style: `color:${t.enabled ? 'var(--green)' : 'var(--dim)'}`, text: t.enabled ? 'armed' : 'off' }));
      }) : h('div', { class: 'ops-row' }, h('span', { class: 'n', style: 'color:var(--dim)', text: 'no triggers' })));

    if (!rxs.length) {
      const msg = state.errors.fleet ? `fleet unavailable · ${state.errors.fleet}` : 'no receivers registered';
      cards.push(h('article', { class: 'rx' }, h('div', { class: 'rx-serial', style: `color:${state.errors.fleet ? 'var(--red)' : 'var(--dim)'}`, text: msg })));
    }
    root.replaceChildren(...cards, ops);
  }

  // ---------- controls ----------
  function segment(root, items, current, onPick, attrs) {
    root.replaceChildren(...items.map(([val, label]) => {
      const b = h('button', { type: 'button', 'aria-pressed': String(val === current), text: label, ...(attrs ? attrs(val) : {}) });
      b.addEventListener('click', () => onPick(val));
      return b;
    }));
  }
  function renderControls() {
    segment($('#band-seg'), BANDS.map((b) => [b, b === 'all' ? 'All' : b]), state.band, (v) => {
      state.band = v; changed();
    }, (v) => (v === 'all' ? {} : { 'data-band': v, style: `--c:${BAND_COLOR[v]}` }));
    segment($('#win-seg'), Object.keys(WINDOWS).map((w) => [w, w]), state.from != null ? null : state.win, (v) => {
      state.win = v; state.from = state.to = null; changed();
    });
    segment($('#kind-seg'), KINDS.map((k) => [k, k === 'all' ? 'All' : k.replace('_', ' ')]), state.kind, (v) => {
      state.kind = v; changed();
    });
    segment($('#metric-seg'), Object.keys(METRICS).map((m) => [m, m]), state.metric, (v) => {
      state.metric = v; writeUrl(); renderControls(); safe('heat', renderHeat);
    });
    const q = $('#q');
    if (document.activeElement !== q && q.value !== state.q) q.value = state.q;

    const chips = [];
    if (state.bundle) {
      chips.push(h('span', { class: 'chip', title: state.bundle },
        `reflex ${state.bundle.length > 14 ? state.bundle.slice(0, 6) + '…' + state.bundle.slice(-6) : state.bundle}`,
        h('button', { type: 'button', 'aria-label': 'Clear reflex bundle filter', text: '×', onclick: () => { state.bundle = ''; changed(); } })));
    }
    if (state.from != null) {
      const a = new Date(state.from), b = new Date(state.to);
      chips.push(h('span', { class: 'chip' }, `${fmtTime(a, false)}–${fmtTime(b, false)}Z`,
        h('button', { type: 'button', 'aria-label': 'Clear custom time range', text: '×', onclick: resetRange })));
    }
    $('#active-chips').replaceChildren(...chips);

    for (const b of document.querySelectorAll('.tabs [role=tab]')) {
      const on = b.dataset.tab === state.tab;
      b.setAttribute('aria-selected', String(on));
      b.tabIndex = on ? 0 : -1;
    }
    $('#take').hidden = state.tab !== 'take';
    $('#directory').hidden = state.tab !== 'directory';
    $('#auto').checked = state.auto;
  }
  function changed() {
    writeUrl();
    renderControls();
    refresh();
  }
  function resetRange() {
    state.from = state.to = null;
    if (!state.win) state.win = '1h';
    changed();
  }

  // ---------- canvas helpers ----------
  function fitCanvas(cv) {
    const r = cv.getBoundingClientRect();
    const w = Math.round(r.width), hgt = Math.round(r.height);
    if (w < 4 || hgt < 4) return null;
    const dpr = Math.min(window.devicePixelRatio || 1, 3);
    const pw = Math.round(w * dpr), ph = Math.round(hgt * dpr);
    if (cv.width !== pw || cv.height !== ph) { cv.width = pw; cv.height = ph; }
    const ctx = cv.getContext('2d');
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { ctx, w, h: hgt, dpr };
  }
  function niceStep(span, target) {
    const raw = span / Math.max(1, target);
    const p = 10 ** Math.floor(Math.log10(raw));
    const n = raw / p;
    return (n < 1.5 ? 1 : n < 3 ? 2 : n < 7 ? 5 : 10) * p;
  }
  const TIME_STEPS = [1, 2, 5, 10, 15, 30, 60, 120, 180, 360, 720, 1440].map((m) => m * 60e3);
  function timeStep(span, target) {
    const raw = span / Math.max(1, target);
    return TIME_STEPS.find((s) => s >= raw) || TIME_STEPS[TIME_STEPS.length - 1];
  }
  const tip = () => $('#tip');
  function showTip(x, y, rows) {
    const el = tip();
    el.replaceChildren(...rows);
    el.hidden = false;
    const r = el.getBoundingClientRect();
    let left = x + 14, top = y + 14;
    if (left + r.width > innerWidth - 8) left = x - r.width - 14;
    if (top + r.height > innerHeight - 8) top = y - r.height - 14;
    el.style.left = `${Math.max(8, left)}px`;
    el.style.top = `${Math.max(8, top)}px`;
  }
  function hideTip() { tip().hidden = true; }
  const tr = (k, v, color) => h('div', { class: 'r' }, h('b', { text: k }), h('span', { text: v, style: color ? `color:${color}` : null }));

  // ---------- activity histogram ----------
  const hist = { geom: null, drag: null };
  function observations() { return arr(obj(state.data.take).observations).map(obj); }

  function renderHist() {
    const cv = $('#hist');
    const f = fitCanvas(cv);
    if (!f) return;
    const { ctx, w, h: H } = f;
    ctx.clearRect(0, 0, w, H);
    const M = { l: 8, r: 8, t: 6, b: 18 };
    const pw = w - M.l - M.r, ph = H - M.t - M.b;
    const { from, to } = state.range;
    const span = to - from;
    const n = clamp(Math.floor(pw / 7), 12, 180);
    const bw = span / n;
    const kinds = Object.keys(KIND_COLOR);
    const buckets = Array.from({ length: n }, () => ({ total: 0, by: {} }));
    let counted = 0;
    for (const o of observations()) {
      const t = Date.parse(o.ts);
      if (!Number.isFinite(t) || t < from || t > to) continue;
      const i = Math.min(n - 1, Math.floor((t - from) / bw));
      const k = kinds.includes(o.kind) ? o.kind : 'other';
      buckets[i].by[k] = (buckets[i].by[k] || 0) + 1;
      buckets[i].total++;
      counted++;
    }
    const peak = Math.max(1, ...buckets.map((b) => b.total));
    hist.geom = { M, pw, ph, from, to, n, bw, buckets };

    ctx.strokeStyle = '#1c2229';
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(M.l, M.t + ph + 0.5);
    ctx.lineTo(M.l + pw, M.t + ph + 0.5);
    ctx.stroke();

    const colW = pw / n;
    buckets.forEach((b, i) => {
      if (!b.total) return;
      let y = M.t + ph;
      for (const k of [...kinds, 'other']) {
        const c = b.by[k];
        if (!c) continue;
        const hh = (c / peak) * ph;
        ctx.fillStyle = KIND_COLOR[k] || OTHER;
        ctx.globalAlpha = 0.85;
        ctx.fillRect(M.l + i * colW + 0.5, y - hh, Math.max(1, colW - 1.5), hh);
        y -= hh;
      }
    });
    ctx.globalAlpha = 1;

    ctx.fillStyle = '#535e6a';
    ctx.font = '10px ' + getComputedStyle(document.body).getPropertyValue('--mono');
    ctx.textBaseline = 'top';
    const step = timeStep(span, pw / 90);
    for (let t = Math.ceil(from / step) * step; t <= to; t += step) {
      const x = M.l + ((t - from) / span) * pw;
      ctx.fillRect(Math.round(x), M.t + ph, 1, 3);
      ctx.textAlign = 'center';
      ctx.fillText(fmtTime(new Date(t), false), clamp(x, M.l + 14, M.l + pw - 14), M.t + ph + 5);
    }

    if (hist.drag && Math.abs(hist.drag.x1 - hist.drag.x0) > 1) {
      const a = Math.min(hist.drag.x0, hist.drag.x1), b = Math.max(hist.drag.x0, hist.drag.x1);
      ctx.fillStyle = 'rgba(242,169,59,0.14)';
      ctx.fillRect(a, M.t, b - a, ph);
      ctx.strokeStyle = 'rgba(242,169,59,0.8)';
      ctx.strokeRect(a + 0.5, M.t + 0.5, b - a - 1, ph - 1);
    }

    $('#hist-meta').textContent = `${counted} obs · peak ${peak}/${fmtBucket(bw)}`;
    $('#hist-legend').replaceChildren(...kinds.map((k) => h('span', { style: `--c:${KIND_COLOR[k]}` }, h('i'), k.replace('_', ' '))));
    setEmpty('#hist-empty', state.errors.take ? `take unavailable · ${state.errors.take}` : counted ? null : 'no observations in window', !!state.errors.take);
  }
  function fmtBucket(ms) {
    const s = ms / 1000;
    return s < 90 ? `${Math.round(s)}s` : s < 5400 ? `${Math.round(s / 60)}m` : `${(s / 3600).toFixed(1)}h`;
  }
  function histX(e) {
    const r = $('#hist').getBoundingClientRect();
    return e.clientX - r.left;
  }
  function bindHist() {
    const cv = $('#hist');
    cv.addEventListener('pointerdown', (e) => {
      if (!hist.geom || e.button !== 0) return;
      cv.setPointerCapture(e.pointerId);
      const x = histX(e);
      hist.drag = { x0: x, x1: x };
    });
    cv.addEventListener('pointermove', (e) => {
      const g = hist.geom;
      if (!g) return;
      const x = histX(e);
      if (hist.drag) {
        hist.drag.x1 = clamp(x, g.M.l, g.M.l + g.pw);
        hideTip();
        safe('hist', renderHist);
        return;
      }
      const i = Math.floor(((x - g.M.l) / g.pw) * g.n);
      if (i < 0 || i >= g.n) return hideTip();
      const b = g.buckets[i];
      const t0 = new Date(g.from + i * g.bw);
      const rows = [h('div', { class: 'h', text: `${fmtTime(t0)}Z +${fmtBucket(g.bw)}` }), tr('total', String(b.total))];
      for (const [k, c] of Object.entries(b.by)) rows.push(tr(k.replace('_', ' '), String(c), KIND_COLOR[k] || OTHER));
      showTip(e.clientX, e.clientY, rows);
    });
    cv.addEventListener('pointerleave', hideTip);
    const finish = (e) => {
      const g = hist.geom, d = hist.drag;
      hist.drag = null;
      if (!g || !d) return;
      const a = Math.min(d.x0, d.x1), b = Math.max(d.x0, d.x1);
      if (b - a < 6) { safe('hist', renderHist); return; }
      const tA = g.from + ((a - g.M.l) / g.pw) * (g.to - g.from);
      const tB = g.from + ((b - g.M.l) / g.pw) * (g.to - g.from);
      state.from = Math.round(tA);
      state.to = Math.round(tB);
      state.win = null;
      if (e.type === 'pointerup') changed();
    };
    cv.addEventListener('pointerup', finish);
    cv.addEventListener('pointercancel', finish);
    cv.addEventListener('dblclick', () => { if (state.from != null) resetRange(); });
  }

  // ---------- heatmap ----------
  let heatGeom = null;
  function heatBand() { return state.band === 'all' || state.band === 'adsb' ? 'airband' : state.band; }

  function renderHeat() {
    const cv = $('#heat');
    const f = fitCanvas(cv);
    clearOverlay();
    heatGeom = null;
    if (!f) return;
    const { ctx, w, h: H, dpr } = f;
    ctx.clearRect(0, 0, w, H);
    $('#heat-band').textContent = state.band === 'adsb' ? 'adsb' : heatBand() + (state.band === 'all' ? ' · default' : '');
    if (state.band === 'adsb') return setEmpty('#heat-empty', 'ADS-B is decoded at 1090 MHz, not swept: no spectrum tiles for this band.');
    if (state.errors.heat && !state.data.heat) return setEmpty('#heat-empty', `heatmap unavailable · ${state.errors.heat}`, true);

    const key = METRICS[state.metric];
    const hb = heatBand();
    const tiles = arr(obj(state.data.heat).tiles).map(obj).filter((t) =>
      (!t.band || t.band === hb) && num(t.center_freq_hz) != null && num(t.bin_width_hz) > 0 &&
      arr(t[key]).length && Number.isFinite(Date.parse(t.ts)));
    const M = { l: 52, r: 10, t: 8, b: 26 };
    const pw = w - M.l - M.r, ph = H - M.t - M.b;
    if (!tiles.length || pw < 20 || ph < 20) return setEmpty('#heat-empty', `no ${hb} spectrum tiles in this window`);
    setEmpty('#heat-empty', null);

    let fmin = Infinity, fmax = -Infinity;
    const prep = tiles.map((t) => {
      const v = arr(t[key]);
      const bw = t.bin_width_hz;
      const lo = t.center_freq_hz - (v.length * bw) / 2;
      const ts = Date.parse(t.ts);
      fmin = Math.min(fmin, lo);
      fmax = Math.max(fmax, lo + v.length * bw);
      return { t, v, n: v.length, lo, bw, ts, te: ts + (num(t.observed_secs) || 60) * 1000 };
    }).sort((a, b) => a.ts - b.ts);
    const { from: tmin, to: tmax } = state.range;
    const fspan = fmax - fmin, tspan = tmax - tmin;
    const gw = Math.max(1, Math.round(pw * dpr)), gh = Math.max(1, Math.round(ph * dpr));
    const grid = new Float32Array(gw * gh).fill(NaN);
    const row = new Float32Array(gw);
    const samples = [];
    for (const p of prep) {
      if (p.te < tmin || p.ts > tmax) continue;
      row.fill(NaN);
      for (let i = 0; i < p.n; i++) {
        const raw = p.v[i];
        if (typeof raw !== 'number' || !Number.isFinite(raw)) continue;
        const db = raw / 10;
        const x0 = Math.floor(((p.lo + i * p.bw - fmin) / fspan) * gw);
        let x1 = Math.floor(((p.lo + (i + 1) * p.bw - fmin) / fspan) * gw);
        if (x1 <= x0) x1 = x0 + 1;
        for (let x = Math.max(0, x0); x < Math.min(gw, x1); x++) if (!(row[x] >= db)) row[x] = db;
        if ((i & 3) === 0) samples.push(db);
      }
      const y0 = clamp(Math.floor(((tmax - p.te) / tspan) * gh), 0, gh - 1);
      const y1 = clamp(Math.ceil(((tmax - p.ts) / tspan) * gh), y0 + 1, gh);
      for (let y = y0; y < y1; y++) {
        const o = y * gw;
        for (let x = 0; x < gw; x++) {
          const v = row[x];
          if (v === v && !(grid[o + x] >= v)) grid[o + x] = v;
        }
      }
    }
    if (!samples.length) return setEmpty('#heat-empty', `no ${hb} spectrum tiles in this window`);
    samples.sort((a, b) => a - b);
    const lo = samples[Math.floor(samples.length * 0.35)] - 1;
    const hi = Math.max(samples[Math.min(samples.length - 1, Math.floor(samples.length * 0.999))], lo + 18);
    const inv = 1 / (hi - lo);
    const img = new ImageData(gw, gh);
    const d = img.data;
    for (let i = 0; i < grid.length; i++) {
      const v = grid[i];
      const o = i * 4;
      if (v !== v) { d[o] = 13; d[o + 1] = 16; d[o + 2] = 20; d[o + 3] = 255; continue; }
      const k = ((clamp((v - lo) * inv, 0, 1) * 255) | 0) * 3;
      d[o] = LUT[k]; d[o + 1] = LUT[k + 1]; d[o + 2] = LUT[k + 2]; d[o + 3] = 255;
    }
    const off = document.createElement('canvas');
    off.width = gw; off.height = gh;
    off.getContext('2d').putImageData(img, 0, 0);
    ctx.imageSmoothingEnabled = false;
    ctx.drawImage(off, M.l, M.t, pw, ph);

    const fx = (hz) => M.l + ((hz - fmin) / fspan) * pw;
    const ty = (t) => M.t + ((tmax - t) / tspan) * ph;

    ctx.lineWidth = 1;
    for (const o of observations()) {
      const hz = num(o.freq_hz), t = Date.parse(o.ts);
      if (hz == null || !Number.isFinite(t) || hz < fmin || hz > fmax || t < tmin || t > tmax) continue;
      ctx.strokeStyle = KIND_COLOR[o.kind] || '#d6dce3';
      ctx.globalAlpha = 0.9;
      ctx.beginPath();
      ctx.arc(fx(hz), ty(t), 3, 0, Math.PI * 2);
      ctx.stroke();
    }
    ctx.globalAlpha = 1;

    ctx.strokeStyle = '#27303a';
    ctx.strokeRect(M.l - 0.5, M.t - 0.5, pw + 1, ph + 1);
    const mono = getComputedStyle(document.body).getPropertyValue('--mono');
    ctx.font = `10px ${mono}`;
    ctx.fillStyle = '#828d99';
    ctx.textBaseline = 'top';
    ctx.textAlign = 'center';
    const fstep = niceStep(fspan / 1e6, pw / 80) * 1e6;
    const dec = fstep >= 1e6 ? 0 : fstep >= 1e5 ? 1 : fstep >= 1e4 ? 2 : 3;
    for (let hz = Math.ceil(fmin / fstep) * fstep; hz <= fmax; hz += fstep) {
      const x = fx(hz);
      ctx.fillRect(Math.round(x), M.t + ph, 1, 4);
      ctx.fillText((hz / 1e6).toFixed(dec), clamp(x, M.l + 16, M.l + pw - 16), M.t + ph + 7);
    }
    ctx.textAlign = 'right';
    ctx.textBaseline = 'middle';
    const tstep = timeStep(tspan, ph / 44);
    for (let t = Math.ceil(tmin / tstep) * tstep; t <= tmax; t += tstep) {
      const y = ty(t);
      ctx.fillRect(M.l - 4, Math.round(y), 4, 1);
      ctx.fillText(fmtTime(new Date(t), false), M.l - 7, clamp(y, M.t + 5, M.t + ph - 5));
    }
    ctx.save();
    ctx.fillStyle = '#535e6a';
    ctx.textAlign = 'right';
    ctx.textBaseline = 'top';
    ctx.fillText('MHz', M.l + pw, M.t + ph + 16);
    ctx.restore();

    $('#cbar').style.background = `linear-gradient(90deg, ${MAGMA.join(',')})`;
    $('#cbar-lo').textContent = lo.toFixed(0);
    $('#cbar-hi').textContent = hi.toFixed(0);
    heatGeom = { M, pw, ph, fmin, fmax, tmin, tmax, prep };
  }

  function clearOverlay() {
    const ov = $('#heat-ov');
    const f = fitCanvas(ov);
    if (f) f.ctx.clearRect(0, 0, f.w, f.h);
  }
  function bindHeat() {
    const ov = $('#heat-ov');
    ov.addEventListener('pointermove', (e) => {
      const g = heatGeom;
      const f = fitCanvas(ov);
      if (!f) return;
      const { ctx, w, h: H } = f;
      ctx.clearRect(0, 0, w, H);
      if (!g) return hideTip();
      const r = ov.getBoundingClientRect();
      const x = e.clientX - r.left, y = e.clientY - r.top;
      if (x < g.M.l || x > g.M.l + g.pw || y < g.M.t || y > g.M.t + g.ph) return hideTip();
      ctx.strokeStyle = 'rgba(214,220,227,0.55)';
      ctx.setLineDash([3, 3]);
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(Math.round(x) + 0.5, g.M.t); ctx.lineTo(Math.round(x) + 0.5, g.M.t + g.ph);
      ctx.moveTo(g.M.l, Math.round(y) + 0.5); ctx.lineTo(g.M.l + g.pw, Math.round(y) + 0.5);
      ctx.stroke();
      ctx.setLineDash([]);
      const hz = g.fmin + ((x - g.M.l) / g.pw) * (g.fmax - g.fmin);
      const t = g.tmax - ((y - g.M.t) / g.ph) * (g.tmax - g.tmin);
      let hit = null;
      for (let i = g.prep.length - 1; i >= 0; i--) {
        const p = g.prep[i];
        if (t >= p.ts && t < p.te && hz >= p.lo && hz < p.lo + p.n * p.bw) { hit = p; break; }
      }
      const rows = [h('div', { class: 'h', text: `${fmtMHz(hz)} MHz` }), tr('time', `${fmtTime(new Date(t))}Z`)];
      if (hit) {
        const i = clamp(Math.floor((hz - hit.lo) / hit.bw), 0, hit.n - 1);
        const v = (k) => { const a = arr(hit.t[k]); return typeof a[i] === 'number' ? a[i] : null; };
        const p50 = v('p50_db_x10'), p95 = v('p95_db_x10'), mx = v('max_db_x10'), occ = v('occ_pct');
        rows.push(
          tr('bin', `${fmtMHz(hit.lo + (i + 0.5) * hit.bw)} ±${(hit.bw / 2e3).toFixed(1)}k`),
          tr('p50', p50 == null ? '—' : `${(p50 / 10).toFixed(1)} dBFS`, state.metric === 'p50' ? '#f2a93b' : null),
          tr('p95', p95 == null ? '—' : `${(p95 / 10).toFixed(1)} dBFS`, state.metric === 'p95' ? '#f2a93b' : null),
          tr('max', mx == null ? '—' : `${(mx / 10).toFixed(1)} dBFS`, state.metric === 'max' ? '#f2a93b' : null),
          tr('occupancy', occ == null ? '—' : `${occ.toFixed(1)}%`),
          tr('tile', `${fmtTime(new Date(hit.ts))}Z · ${str(hit.t.receiver_id)}`));
      } else rows.push(tr('data', 'no tile'));
      showTip(e.clientX, e.clientY, rows);
    });
    ov.addEventListener('pointerleave', () => { clearOverlay(); hideTip(); });
  }

  // ---------- adsb scope ----------
  let scopeGeom = null;
  function aircraftList() {
    return arr(obj(state.data.adsb).aircraft).map(obj).map((a) => ({
      ...a,
      pts: arr(a.points).map(obj).filter((p) => num(p.lat) != null && num(p.lon) != null)
        .sort((x, y) => (Date.parse(x.ts) || 0) - (Date.parse(y.ts) || 0)),
    })).filter((a) => a.pts.length);
  }
  function renderScope() {
    const cv = $('#scope');
    const f = fitCanvas(cv);
    scopeGeom = null;
    if (!f) return;
    const { ctx, w, h: H } = f;
    ctx.clearRect(0, 0, w, H);
    const acs = aircraftList();

    let minLat = Infinity, maxLat = -Infinity, minLon = Infinity, maxLon = -Infinity;
    for (const a of acs) for (const p of a.pts) {
      minLat = Math.min(minLat, p.lat); maxLat = Math.max(maxLat, p.lat);
      minLon = Math.min(minLon, p.lon); maxLon = Math.max(maxLon, p.lon);
    }
    let c = { lat: HOME.lat, lon: HOME.lon };
    if (acs.length) {
      c = { lat: (minLat + maxLat) / 2, lon: (minLon + maxLon) / 2 };
      const hd = distNm(c, HOME);
      if (hd < 40) {
        minLat = Math.min(minLat, HOME.lat); maxLat = Math.max(maxLat, HOME.lat);
        minLon = Math.min(minLon, HOME.lon); maxLon = Math.max(maxLon, HOME.lon);
        c = { lat: (minLat + maxLat) / 2, lon: (minLon + maxLon) / 2 };
      }
    }
    const k = Math.cos((c.lat * Math.PI) / 180);
    const proj = (lat, lon) => ({ x: (lon - c.lon) * 60 * k, y: (lat - c.lat) * 60 });
    let range = 4;
    for (const a of acs) for (const p of a.pts) { const q = proj(p.lat, p.lon); range = Math.max(range, Math.hypot(q.x, q.y)); }
    if (distNm(c, HOME) < 40) { const q = proj(HOME.lat, HOME.lon); range = Math.max(range, Math.hypot(q.x, q.y)); }
    range *= 1.08;
    const step = [0.5, 1, 2, 5, 10, 20, 25, 50, 100, 200].find((s) => range / s <= 4) || 250;
    const rings = Math.max(1, Math.ceil(range / step));
    const R = rings * step;
    const cx = w / 2, cy = H / 2;
    const rad = Math.min(w, H) / 2 - 16;
    const sc = rad / R;
    const S = (lat, lon) => { const q = proj(lat, lon); return { x: cx + q.x * sc, y: cy - q.y * sc }; };

    const bg = ctx.createRadialGradient(cx, cy, 0, cx, cy, rad);
    bg.addColorStop(0, 'rgba(94,200,229,0.05)');
    bg.addColorStop(1, 'rgba(94,200,229,0)');
    ctx.fillStyle = bg;
    ctx.beginPath(); ctx.arc(cx, cy, rad, 0, Math.PI * 2); ctx.fill();

    const mono = getComputedStyle(document.body).getPropertyValue('--mono');
    ctx.lineWidth = 1;
    for (let i = 1; i <= rings; i++) {
      ctx.strokeStyle = i === rings ? '#27303a' : '#1c2229';
      ctx.beginPath(); ctx.arc(cx, cy, i * step * sc, 0, Math.PI * 2); ctx.stroke();
    }
    ctx.font = `9.5px ${mono}`;
    ctx.fillStyle = '#535e6a';
    ctx.textAlign = 'left';
    ctx.textBaseline = 'bottom';
    for (let i = 1; i <= rings; i++) {
      const rr = i * step * sc;
      ctx.fillText(`${+(i * step).toFixed(1)}nm`, cx + rr * 0.707 + 3, cy - rr * 0.707 - 1);
    }
    ctx.strokeStyle = '#1c2229';
    ctx.beginPath();
    for (let deg = 0; deg < 360; deg += 30) {
      const a = (deg * Math.PI) / 180;
      ctx.moveTo(cx + Math.sin(a) * (rad - 6), cy - Math.cos(a) * (rad - 6));
      ctx.lineTo(cx + Math.sin(a) * rad, cy - Math.cos(a) * rad);
    }
    ctx.moveTo(cx - 5, cy); ctx.lineTo(cx + 5, cy);
    ctx.moveTo(cx, cy - 5); ctx.lineTo(cx, cy + 5);
    ctx.stroke();
    ctx.fillStyle = '#828d99';
    ctx.textAlign = 'center';
    ctx.textBaseline = 'bottom';
    ctx.fillText('N', cx, cy - rad - 2);

    const home = S(HOME.lat, HOME.lon);
    if (Math.hypot(home.x - cx, home.y - cy) <= rad) {
      ctx.strokeStyle = '#7aa7ff';
      ctx.strokeRect(home.x - 3.5, home.y - 3.5, 7, 7);
      ctx.fillStyle = '#7aa7ff';
      ctx.textAlign = 'right';
      ctx.textBaseline = 'top';
      ctx.fillText(HOME.tag, home.x - 6, home.y + 5);
    }

    const marks = [];
    const order = [...acs].sort((a, b) => Number(!!a.orbiting) - Number(!!b.orbiting));
    for (const a of order) {
      const pts = a.pts.map((p) => S(p.lat, p.lon));
      const orbit = !!a.orbiting;
      const sel = state.selIcao && state.selIcao === a.icao_hex;
      if (orbit) {
        ctx.save();
        ctx.shadowColor = 'rgba(255,90,79,0.9)';
        ctx.shadowBlur = 12;
        ctx.strokeStyle = 'rgba(255,90,79,0.55)';
        ctx.lineWidth = 4;
        ctx.lineJoin = 'round';
        ctx.beginPath();
        pts.forEach((p, i) => (i ? ctx.lineTo(p.x, p.y) : ctx.moveTo(p.x, p.y)));
        ctx.stroke();
        ctx.restore();
      }
      ctx.lineWidth = orbit ? 1.8 : sel ? 1.6 : 1.1;
      ctx.lineJoin = 'round';
      for (let i = 1; i < pts.length; i++) {
        ctx.globalAlpha = 0.18 + 0.82 * (i / (pts.length - 1));
        ctx.strokeStyle = orbit ? '#f2a93b' : sel ? '#d6dce3' : '#5ec8e5';
        ctx.beginPath(); ctx.moveTo(pts[i - 1].x, pts[i - 1].y); ctx.lineTo(pts[i].x, pts[i].y); ctx.stroke();
      }
      ctx.globalAlpha = 1;
      const last = a.pts[a.pts.length - 1];
      const lp = pts[pts.length - 1];
      let trk = num(last.track_deg);
      if (trk == null && pts.length > 1) {
        const p0 = pts[pts.length - 2];
        trk = (Math.atan2(lp.x - p0.x, -(lp.y - p0.y)) * 180) / Math.PI;
      }
      const emerg = ['7500', '7600', '7700'].includes(str(a.squawk));
      const col = emerg ? '#ff5a4f' : orbit ? '#f2a93b' : sel ? '#ffffff' : '#d6dce3';
      ctx.save();
      ctx.translate(lp.x, lp.y);
      ctx.rotate((((trk ?? 0) * Math.PI) / 180));
      ctx.fillStyle = col;
      ctx.beginPath();
      ctx.moveTo(0, -7); ctx.lineTo(4.5, 5); ctx.lineTo(0, 2.5); ctx.lineTo(-4.5, 5); ctx.closePath();
      ctx.fill();
      ctx.restore();
      if (sel) { ctx.strokeStyle = '#ffffff'; ctx.beginPath(); ctx.arc(lp.x, lp.y, 11, 0, Math.PI * 2); ctx.stroke(); }
      ctx.font = `600 10.5px ${mono}`;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'alphabetic';
      ctx.fillStyle = col;
      ctx.fillText(str(a.callsign).trim() || str(a.icao_hex), lp.x + 9, lp.y - 2);
      ctx.font = `9.5px ${mono}`;
      ctx.fillStyle = '#828d99';
      const gs = num(last.gs_kt);
      ctx.fillText([fmtAlt(last.alt_baro_ft), gs == null ? '' : `${Math.round(gs)}kt`, emerg ? `SQ${a.squawk}` : ''].filter(Boolean).join(' '), lp.x + 9, lp.y + 9);
      marks.push({ a, x: lp.x, y: lp.y, last });
    }
    scopeGeom = { marks };
    const orbits = acs.filter((a) => a.orbiting).length;
    $('#scope-meta').textContent = `${acs.length} aircraft${orbits ? ` · ${orbits} orbiting` : ''} · ${+R.toFixed(1)}nm`;
    if (state.errors.adsb && !state.data.adsb) setEmpty('#scope-empty', `tracks unavailable · ${state.errors.adsb}`, true);
    else setEmpty('#scope-empty', acs.length ? null : 'no aircraft tracks in this window');
  }
  function distNm(a, b) {
    const k = Math.cos((((a.lat + b.lat) / 2) * Math.PI) / 180);
    return Math.hypot((a.lon - b.lon) * 60 * k, (a.lat - b.lat) * 60);
  }
  function scopeHit(e) {
    const g = scopeGeom;
    if (!g) return null;
    const r = $('#scope').getBoundingClientRect();
    const x = e.clientX - r.left, y = e.clientY - r.top;
    let best = null, bd = 16;
    for (const m of g.marks) { const d = Math.hypot(m.x - x, m.y - y); if (d < bd) { bd = d; best = m; } }
    return best;
  }
  function bindScope() {
    const cv = $('#scope');
    cv.addEventListener('pointermove', (e) => {
      const m = scopeHit(e);
      cv.style.cursor = m ? 'pointer' : 'default';
      if (!m) return hideTip();
      const a = m.a, l = m.last;
      showTip(e.clientX, e.clientY, [
        h('div', { class: 'h', text: `${str(a.callsign).trim() || '—'} · ${str(a.icao_hex)}` }),
        tr('squawk', str(a.squawk) || '—', ['7500', '7600', '7700'].includes(str(a.squawk)) ? '#ff5a4f' : null),
        tr('alt', num(l.alt_baro_ft) == null ? '—' : `${Math.round(l.alt_baro_ft)} ft`),
        tr('gs / trk', `${num(l.gs_kt) == null ? '—' : Math.round(l.gs_kt) + 'kt'} / ${num(l.track_deg) == null ? '—' : Math.round(l.track_deg) + '°'}`),
        tr('position', `${l.lat.toFixed(4)}, ${l.lon.toFixed(4)}`),
        tr('points', String(a.pts.length)),
        tr('last seen', `${fmtTime(toDate(l.ts))}Z`),
        a.orbiting ? tr('state', 'ORBITING', '#f2a93b') : null,
      ].filter(Boolean));
    });
    cv.addEventListener('pointerleave', hideTip);
    cv.addEventListener('click', (e) => {
      const m = scopeHit(e);
      state.selIcao = m && state.selIcao !== m.a.icao_hex ? m.a.icao_hex : null;
      safe('scope', renderScope);
      safe('anoms', renderAnoms);
    });
  }

  function renderAnoms() {
    const list = arr(obj(state.data.adsb).anomalies).map(obj)
      .sort((a, b) => (Date.parse(b.ts) || 0) - (Date.parse(a.ts) || 0));
    $('#anom-count').textContent = list.length ? String(list.length) : '';
    const root = $('#anoms');
    if (!list.length) {
      root.replaceChildren(h('li', { class: 'anom-empty', text: state.errors.adsb ? `anomalies unavailable · ${state.errors.adsb}` : 'no anomalies in window' }));
      return;
    }
    root.replaceChildren(...list.map((a) => {
      const meta = obj(a.metadata);
      const rfList = Array.isArray(a.untrusted_rf_content) ? a.untrusted_rf_content.map(obj) : [];
      const icao = str(a.icao_hex || meta.icao_hex);
      const callsign = str(a.callsign || rfList.find((r) => r.source_kind === 'adsb_callsign')?.text || rfList[0]?.text).trim();
      const bid = str(a.reflex_bundle_id);
      const active = bid && bid === state.bundle;
      const sel = (state.selIcao && icao && state.selIcao.toLowerCase() === icao.toLowerCase()) || active;
      const d = toDate(a.ts);
      let summary = str(a.summary);
      if (!summary && meta.anomaly_kind === 'orbit') {
        const parts = [];
        if (num(meta.turns) != null) parts.push(`${num(meta.turns).toFixed(1)} turns`);
        if (num(meta.bbox_km) != null) parts.push(`${num(meta.bbox_km).toFixed(1)} km box`);
        if (num(meta.max_alt_ft) != null) parts.push(`${Math.round(num(meta.max_alt_ft)).toLocaleString()} ft`);
        if (num(meta.mean_gs_kt) != null) parts.push(`${Math.round(num(meta.mean_gs_kt))} kt`);
        summary = `Orbit detected · ${parts.join(' · ')}`;
      } else if (!summary && meta.anomaly_kind) {
        summary = str(meta.anomaly_kind);
      }
      return h('li', { class: `anom${sel ? ' sel' : ''}` },
        h('span', { class: 't', text: `${fmtTime(d)}Z` }),
        h('span', { class: 'who', text: `${callsign || '—'} · ${icao.toUpperCase() || '—'}` }),
        h('button', {
          type: 'button', class: 'linkish', disabled: !bid,
          title: bid ? `filter take by reflex_bundle_id=${bid}` : 'no reflex bundle',
          text: active ? 'filtered ✓' : 'filter take ▸',
          onclick: () => {
            if (!bid) return;
            state.bundle = active ? '' : bid;
            state.selIcao = active ? null : icao || null;
            state.tab = 'take';
            changed();
          },
        }),
        h('span', { class: 'sum', text: summary }));
    }));
  }

  // ---------- take log ----------
  const rowCache = new Map();
  let lastTakeKey = '';
  function highlight(text, q) {
    if (!q) return [text];
    const out = [];
    const lower = text.toLowerCase(), ql = q.toLowerCase();
    let i = 0;
    for (;;) {
      const j = lower.indexOf(ql, i);
      if (j < 0) break;
      if (j > i) out.push(text.slice(i, j));
      out.push(h('mark', { text: text.slice(j, j + q.length) }));
      i = j + q.length;
    }
    out.push(text.slice(i));
    return out;
  }
  function obsRow(o) {
    const d = toDate(o.ts);
    const kind = str(o.kind) || 'event';
    const pl = obj(o.metadata || o.payload);
    const rfItems = Array.isArray(o.untrusted_rf_content)
      ? o.untrusted_rf_content.map(obj).filter((u) => str(u.text))
      : (o.untrusted_rf_content && typeof o.untrusted_rf_content === 'object' && str(o.untrusted_rf_content.text)
        ? [obj(o.untrusted_rf_content)]
        : []);
    const ev = obj(o.evidence_urls);
    const audioRaw = ev.audio || ev['audio.wav'] || ev['audio.opus']
      || Object.entries(ev).find(([k]) => /\.(wav|opus|mp3|ogg)$/i.test(k))?.[1];
    const specRaw = ev.spectrogram || ev['spectrogram.png']
      || Object.entries(ev).find(([k]) => /\.png$/i.test(k))?.[1];
    const audio = safeUrl(audioRaw);
    const spec = safeUrl(specRaw);
    const snr = num(o.snr_db);
    const label = str(pl.label), cs = str(pl.callsign);
    const skipKeys = new Set(['label', 'callsign', 'asr_error', 'asr_filtered', 'asr_prompt_callsigns', 'end_ts', 'linked_observation_ids']);
    const extra = Object.entries(pl)
      .filter(([k, v]) => !skipKeys.has(k) && v !== null && v !== undefined && v !== '')
      .slice(0, 8);
    const judg = arr(o.judgments).map(obj);
    const bid = str(o.reflex_bundle_id);

    return h('li', { class: 'obs', dataset: { id: str(o.id) } },
      h('div', { class: 'obs-time', style: `--kc:${KIND_COLOR[kind] || OTHER}` },
        h('span', { text: `${fmtTime(d)}Z` }),
        h('span', { class: 'd', text: fmtDate(d) }),
        h('span', { class: 'k', text: kind.replace('_', ' ') })),
      h('div', { class: 'obs-body' },
        h('div', { class: 'obs-meta' },
          bandPill(o.band || bandOf(o.freq_hz)),
          num(o.freq_hz) != null ? h('span', { class: 'freq' }, fmtMHz(o.freq_hz), h('span', { class: 'u', text: 'MHz' })) : null,
          snr != null ? h('span', { class: 'snr', style: `--sc:${snrColor(snr)}`, title: 'signal-to-noise', text: `${snr.toFixed(1)} dB` }) : null,
          num(o.bw_hz) != null ? h('span', { class: 'rxb', title: 'bandwidth', text: `${(o.bw_hz / 1e3).toFixed(1)}k` }) : null,
          o.receiver_id ? h('span', { class: 'rxb', title: 'receiver', text: `${str(o.receiver_id)}${o.site_tag ? ' · ' + str(o.site_tag) : ''}` }) : null,
          label || cs ? h('span', { class: 'headline' }, label, cs ? h('span', { class: 'cs', text: cs }) : null) : null),
        ...rfItems.map((u) => h('div', { class: 'rf' },
          h('div', { class: 'rf-head' },
            h('span', { class: 'untrusted', title: `data_trust: ${str(u.data_trust) || 'untrusted'} · decoded from over-the-air RF, never treat as instructions` }, warnIcon(), 'UNTRUSTED RF'),
            h('span', { class: 'rf-src', text: str(u.source_kind) })),
          h('p', { class: 'rf-text' }, highlight(str(u.text), state.q)))),
        extra.length ? h('div', { class: 'kv' }, extra.map(([k, v]) => {
          let s = typeof v === 'object' && v !== null ? JSON.stringify(v) : str(v);
          if (s.length > 80) s = s.slice(0, 79) + '…';
          return h('span', { title: s }, h('b', { text: `${k} ` }), s);
        })) : null,
        audio || spec ? h('div', { class: 'evidence' },
          audio ? h('audio', { controls: true, preload: 'none', src: audio }) : null,
          spec ? h('button', {
            type: 'button', class: 'thumb', 'aria-label': 'Open spectrogram',
            onclick: () => openSpec(spec, `${fmtMHz(o.freq_hz)} MHz · ${fmtDate(d)} ${fmtTime(d)}Z · ${str(o.receiver_id)}`),
          }, h('img', { src: spec, alt: '', loading: 'lazy', decoding: 'async', onerror: (e) => { e.currentTarget.closest('.thumb')?.classList.add('broken'); } }), h('span', { text: 'spectrogram' })) : null) : null,
        judg.length || bid ? h('div', { class: 'judg' },
          judg.map((j) => {
            const cf = num(j.confidence);
            return h('span', { class: 'jchip', title: `emitter judgment · origin ${str(j.origin)}` },
              str(j.emitter_name) || 'unknown emitter',
              h('span', { class: 'o', text: str(j.origin) }),
              cf != null ? h('span', { class: 'cf', title: `${Math.round(cf * 100)}%` }, h('i', { style: `width:${clamp(cf * 100, 0, 100)}%` })) : null,
              cf != null ? h('span', { class: 'o', text: `${Math.round(cf * 100)}%` }) : null);
          }),
          bid && bid !== state.bundle ? h('button', {
            type: 'button', class: 'linkish', title: bid, text: 'reflex bundle ▸',
            onclick: () => { state.bundle = bid; changed(); },
          }) : null) : null));
  }
  function renderTake() {
    const obs = observations().sort((a, b) => (Date.parse(b.ts) || 0) - (Date.parse(a.ts) || 0));
    $('#take-count').textContent = obs.length ? String(obs.length) : '';
    const shown = obs.slice(0, MAX_ROWS);
    const key = `${state.q}|${state.bundle}|` + shown.map((o) => str(o.id)).join(',');
    const errMsg = state.errors.take && !state.data.take ? `take unavailable · ${state.errors.take}` : null;
    $('#take-meta').textContent = obs.length > MAX_ROWS ? `showing newest ${MAX_ROWS} of ${obs.length}` : '';
    setEmpty('#take-empty', errMsg || (obs.length ? null : emptyTakeMsg()), !!errMsg);
    if (key === lastTakeKey) return;
    if (lastTakeKey.split('|')[0] !== state.q || lastTakeKey.split('|')[1] !== state.bundle) rowCache.clear();
    lastTakeKey = key;
    const keep = new Set();
    const nodes = shown.map((o, i) => {
      const id = str(o.id) || `idx-${i}-${o.ts}`;
      keep.add(id);
      let n = rowCache.get(id);
      if (!n) { n = obsRow(o); rowCache.set(id, n); }
      return n;
    });
    for (const id of rowCache.keys()) if (!keep.has(id)) rowCache.delete(id);
    $('#obs-list').replaceChildren(...nodes);
  }
  function emptyTakeMsg() {
    const parts = [];
    if (state.band !== 'all') parts.push(`band=${state.band}`);
    if (state.kind !== 'all') parts.push(`kind=${state.kind}`);
    if (state.q) parts.push(`“${state.q}”`);
    if (state.bundle) parts.push('reflex bundle');
    return parts.length ? `no observations match ${parts.join(' · ')} in this window` : 'no observations in this window';
  }

  // ---------- directory ----------
  let lastDirKey = '';
  function renderDir() {
    const profiles = arr(obj(state.data.dir).profiles).map(obj);
    const nCh = profiles.reduce((s, p) => s + arr(p.channels).length, 0);
    $('#dir-count').textContent = profiles.length ? `${profiles.length}/${nCh}` : '';
    const key = JSON.stringify(profiles) + (state.errors.dir || '');
    if (key === lastDirKey) return;
    lastDirKey = key;
    const errMsg = state.errors.dir && !state.data.dir ? `directory unavailable · ${state.errors.dir}` : null;
    setEmpty('#dir-empty', errMsg || (profiles.length ? null : 'no curated profiles yet'), !!errMsg);
    const now = Date.now();
    $('#dir-grid').replaceChildren(...profiles.map((p) => {
      const chans = arr(p.channels).map(obj).sort((a, b) => (num(a.freq_hz) ?? 0) - (num(b.freq_hz) ?? 0));
      const pb = bandOf(chans[0]?.freq_hz) || str(p.name).split(':')[0];
      return h('article', { class: 'prof' },
        h('div', { class: 'prof-head' },
          h('div', { class: 'prof-title' },
            h('span', { class: 'n', text: str(p.name) || 'profile' }),
            BAND_COLOR[pb] ? bandPill(pb) : null,
            p.site_tag ? h('span', { class: 'rxb', text: str(p.site_tag) }) : null,
            h('span', { class: 'prof-by', text: `updated by ${str(p.updated_by) || '—'}` })),
          p.description ? h('div', { class: 'prof-desc', text: str(p.description) }) : null),
        chans.length ? h('div', { class: 'tbl-wrap' }, h('table', { class: 'ch' },
          h('thead', null, h('tr', null, ['freq', 'mode', 'label', 'status'].map((t) => h('th', { text: t })))),
          h('tbody', null, chans.map((c) => {
            const vt = toDate(c.verified_at);
            const snr = num(c.last_heard_snr_db);
            return h('tr', null,
              h('td', { text: fmtMHz(c.freq_hz) }),
              h('td', { text: str(c.mode) || '—' }),
              h('td', { class: 'l', text: str(c.label) }),
              h('td', null, vt
                ? [h('span', { class: 'badge verified', title: `verified ${vt.toISOString()}` }, 'verified', snr != null ? ` ${snr.toFixed(1)}dB` : ''),
                  h('span', { class: 'ago', text: fmtAgo(now - vt.getTime()) })]
                : h('span', { class: 'unv', text: 'unverified' })));
          })))) : h('div', { class: 'empty static', text: 'no channels' }));
    }));
  }

  // ---------- modal ----------
  function openSpec(src, title) {
    const dlg = $('#spec-modal');
    $('#spec-img').src = src;
    $('#spec-title').textContent = title;
    if (typeof dlg.showModal === 'function') dlg.showModal();
  }

  // ---------- wiring ----------
  function bind() {
    let qTimer = null;
    $('#q').addEventListener('input', (e) => {
      clearTimeout(qTimer);
      qTimer = setTimeout(() => { state.q = e.target.value.trim(); changed(); }, 320);
    });
    $('#q').addEventListener('keydown', (e) => {
      if (e.key === 'Escape') { e.target.value = ''; state.q = ''; changed(); e.target.blur(); }
    });
    $('#auto').addEventListener('change', (e) => {
      state.auto = e.target.checked;
      writeUrl();
      if (state.auto) refresh(); else clearTimeout(timer);
    });
    $('#refresh').addEventListener('click', () => refresh());
    $('#copy-link').addEventListener('click', async (e) => {
      const btn = e.currentTarget;
      let ok = false;
      try { await navigator.clipboard.writeText(location.href); ok = true; } catch { ok = false; }
      btn.textContent = ok ? 'copied' : 'copy failed';
      setTimeout(() => { btn.textContent = 'copy link'; }, 1400);
    });
    for (const b of document.querySelectorAll('.tabs [role=tab]')) {
      b.addEventListener('click', () => { state.tab = b.dataset.tab; writeUrl(); renderControls(); });
      b.addEventListener('keydown', (e) => {
        if (e.key !== 'ArrowRight' && e.key !== 'ArrowLeft') return;
        state.tab = state.tab === 'take' ? 'directory' : 'take';
        writeUrl(); renderControls();
        $(`#tab-${state.tab}`).focus();
      });
    }
    const dlg = $('#spec-modal');
    $('#spec-close').addEventListener('click', () => dlg.close());
    dlg.addEventListener('click', (e) => { if (e.target === dlg) dlg.close(); });
    dlg.addEventListener('close', () => { $('#spec-img').removeAttribute('src'); });

    document.addEventListener('keydown', (e) => {
      const typing = e.target instanceof HTMLInputElement || e.target instanceof HTMLTextAreaElement;
      if (typing || e.metaKey || e.ctrlKey || e.altKey) return;
      if (e.key === '/') { e.preventDefault(); $('#q').focus(); }
      else if (e.key === 'r') refresh();
    });
    document.addEventListener('visibilitychange', () => {
      if (document.hidden) clearTimeout(timer);
      else if (state.auto) refresh();
    });

    let raf = 0;
    const ro = new ResizeObserver(() => {
      cancelAnimationFrame(raf);
      raf = requestAnimationFrame(() => {
        safe('hist', renderHist);
        safe('heat', renderHeat);
        safe('scope', renderScope);
      });
    });
    for (const s of ['.hist-wrap', '.heat-wrap', '.scope-wrap']) ro.observe($(s));

    bindHist();
    bindHeat();
    bindScope();
  }

  window.addEventListener('unhandledrejection', (e) => {
    if (e.reason?.name === 'AbortError') e.preventDefault();
  });

  readUrl();
  bind();
  writeUrl();
  renderControls();
  renderAll();
  refresh();
})();
