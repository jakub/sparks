import {
  $, $$, esc, fetchJson, fmtMHz, fmtNum, fmtClockSec, normalizeBand, renderTable, renderSection,
} from './api.js';
import { state, emit, actions, MODE_FLEET, MODE_STATIONS } from './state.js';
import { receiverTapFit } from './live_audio.js';
import { hfFrontendLabel, isUpconverterMode } from './rf_meta.js';
import { rulerBlockHtml, mountRuler, teardownRuler } from './ruler.js';

let fleetReqSeq = 0;
let fleetAppliedSeq = 0;
let fleetPendingForce = false;
let listenTargets = new Map();

// Polls overlap (SSE hops, 15 s timer, source switches); never let an older snapshot land
// after a newer one has been applied.
export async function loadFleet(forceRender = false) {
  const seq = ++fleetReqSeq;
  if (forceRender) fleetPendingForce = true;
  try {
    const [fleet, dir, audit] = await Promise.all([
      fetchJson('/api/v1/fleet'),
      fetchJson('/api/v1/directory').catch(() => ({ profiles: [] })),
      fetchJson('/api/v1/audit?limit=30').catch(() => ({ entries: [] })),
    ]);
    if (seq < fleetAppliedSeq) return;
    fleetAppliedSeq = seq;
    forceRender = forceRender || fleetPendingForce;
    fleetPendingForce = false;
    const digest = JSON.stringify({
      g: fleet.fleet_generation,
      n: fleet.nodes,
      r: fleet.receivers,
      w: fleet.watches,
      t: fleet.triggers,
      d: (dir.profiles || []).map(p => [
        p.name,
        (p.channels || []).map(c => [
          c.freq_hz, c.mode, c.label, c.verified_at, c.last_heard_snr_db, c.lat, c.lon, c.offset_hz, c.tone_mode,
          c.tx_ctcss_hz, c.rx_ctcss_hz, c.dcs_code, c.callsign, c.sponsor,
        ]),
      ]),
      a: audit.entries?.[0]?.id,
      ac: audit.entries?.length,
    });

    const wasFirstFleet = !state.fleetLoadedOnce;
    state.fleetLoadedOnce = true;
    state.fleet = fleet;
    state.directory = dir.profiles || [];
    state.directoryResponse = dir;
    state.audit = audit.entries || [];

    const site =
      (fleet.nodes || []).find(n => n.site_tag)?.site_tag ||
      (fleet.receivers || []).find(r => r.site_tag)?.site_tag ||
      'PHX';
    const siteEl = $('#site-tag');
    if (siteEl) siteEl.textContent = site.toUpperCase();

    const changed = digest !== state.fleetDigest;
    state.fleetDigest = digest;
    if (state.mode === MODE_FLEET && (forceRender || changed)) {
      renderFleet();
    }
    emit('fleet', { wasFirstFleet, changed });
  } catch (err) {
    console.warn('fleet load error:', err);
  }
}

function fmtRate(hz) {
  const n = Number(hz);
  if (!Number.isFinite(n) || n <= 0) return '';
  return `${parseFloat((n / 1e6).toFixed(3))} MS/s`;
}

function activeSampleRate(r) {
  const direct = [r.sample_rate_hz, r.status?.sample_rate_hz, r.assignment?.sample_rate_hz].map(Number).find(v => Number.isFinite(v) && v > 0);
  if (direct) return direct;
  const rates = Array.isArray(r.supported_sample_rates_hz) ? r.supported_sample_rates_hz.map(Number).filter(v => v > 0) : [];
  return rates.length === 1 ? rates[0] : null;
}

// Calibration & safety state reported by the node (Phase 4A); every pill is optional.
function calibrationPills(r, dark) {
  const pills = [];
  const cls = dark ? ' dark' : '';
  if (r.bias_t_enabled === true) {
    pills.push(`<span class="cal-pill cal-bias${cls}" title="Bias-T is powering the antenna port (4.5 V DC). A DC-shorted antenna or splitter can damage the dongle.">BIAS-T 4.5V ON</span>`);
  }
  const ppm = Number(r.ppm);
  if (Number.isFinite(ppm) && ppm !== 0) {
    pills.push(`<span class="cal-pill${cls}" title="Frequency correction applied by librtlsdr">PPM ${ppm > 0 ? '+' : ''}${esc(String(Math.trunc(ppm)))}</span>`);
  }
  const rate = activeSampleRate(r);
  if (rate) pills.push(`<span class="cal-pill${cls}" title="Active sample rate">${esc(fmtRate(rate))}</span>`);
  const bw = Number(r.tuner_bw_hz);
  if (Number.isFinite(bw) && bw > 0) {
    pills.push(`<span class="cal-pill${cls}" title="Tuner IF bandwidth">IF ${esc(bw >= 1e6 ? (bw / 1e6).toFixed(2) + ' MHz' : Math.round(bw / 1e3) + ' kHz')}</span>`);
  }
  if (r.rtl_agc_enabled === true) pills.push(`<span class="cal-pill${cls}" title="RTL2832 digital AGC enabled">RTL AGC</span>`);
  const ds = Number(r.direct_sampling_mode);
  if (ds === 1 || ds === 2) pills.push(`<span class="cal-pill${cls}" title="Direct sampling (HF) on the ${ds === 1 ? 'I' : 'Q'} branch">DS-${ds === 1 ? 'I' : 'Q'}</span>`);
  const fe = hfFrontendPill(r, cls);
  if (fe) pills.push(fe);
  return pills.join('');
}

// Upconverted HF: status.center_freq_hz is the RF centre, status.tuner_freq_hz the tuner LO it maps to.
export function hfFrontendPill(r, cls = '') {
  const mode = String(r?.status?.hf_frontend_mode ?? '').trim().toLowerCase();
  if (!isUpconverterMode(mode)) return '';
  const rf = Number(r.status?.center_freq_hz);
  const lo = Number(r.status?.tuner_freq_hz);
  const offset = Number(r.upconverter_offset_hz ?? r.capabilities?.upconverter_offset_hz);
  const parts = [hfFrontendLabel(mode, { long: true })];
  if (rf > 0 && lo > 0 && lo !== rf) parts.push(`RF ${fmtMHz(rf, 4)} · Tuner LO ${fmtMHz(lo, 4)}`);
  else if (rf > 0) parts.push(`RF ${fmtMHz(rf, 4)}`);
  if (Number.isFinite(offset) && offset !== 0) parts.push(`upconverter offset ${offset > 0 ? '+' : '−'}${(Math.abs(offset) / 1e6).toFixed(3)} MHz`);
  return `<span class="cal-pill cal-hf${cls}" title="${esc(parts.join(' · '))}">${esc(hfFrontendLabel(mode))}</span>`;
}

// Listen Live on a receiver: its first in-span watch target, else its centre, under Core/Node gating.
function listenTarget(r, watches) {
  if (state.source === 'replay') return null;
  const centerHz = Number(r.status?.center_freq_hz);
  if (!(centerHz > 0)) return null;
  const ws = watches.find(w => w.watch.id === (r.cover?.watch_id || r.assignment?.watch_id));
  const spec = ws?.watch.spec;
  const candidates = [
    ...(spec?.targets || []).map(t => ({ freqHz: Number(t.freq_hz), mode: t.mode || spec.mode, bwHz: t.bw_hz, label: t.label || ws.watch.name || '' })),
    { freqHz: centerHz, mode: spec?.mode, bwHz: undefined, label: ws?.watch.name || '' },
  ];
  for (const c of candidates) {
    const fit = receiverTapFit(r, c.freqHz, { mode: c.mode, bwHz: c.bwHz });
    if (fit) return { receiverId: r.receiver_id, freqHz: c.freqHz, mode: fit.mode, bwHz: c.bwHz, label: c.label };
  }
  return null;
}

function listenButtonHtml(target, cls) {
  if (!target) return '';
  return `<button type="button" class="ll-btn ${cls}" data-ll-rx="${esc(target.receiverId)}" title="${esc(`Passive tap on ${target.receiverId} · never retunes`)}">Listen Live · ${esc(fmtMHz(target.freqHz, 3))}</button>`;
}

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
        routes.push({ from: r.receiver_id, to: wid, state: 'standby', label: `${band} standby` });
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
    const stroke = rt.state === 'active' ? '#4fd1a5' : rt.state === 'hold' ? '#e6a844' : 'rgba(196,214,208,0.24)';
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
    const pillStroke = rt.state === 'active' ? 'rgba(79,209,165,0.58)' : rt.state === 'hold' ? 'rgba(230,168,68,0.62)' : 'rgba(196,214,208,0.20)';
    const pillText = rt.state === 'active' ? '#d9faee' : rt.state === 'hold' ? '#fce2b3' : 'rgba(196,214,208,0.65)';

    pills.push(
      `<g opacity="${related ? 1 : 0.16}">` +
        `<rect x="${(best.px - pillW / 2).toFixed(1)}" y="${(best.py - pillH / 2).toFixed(1)}" width="${pillW.toFixed(1)}" height="${pillH}" rx="10.5" fill="${pillBg}" stroke="${pillStroke}" stroke-width="1"/>` +
        `<text x="${best.px.toFixed(1)}" y="${(best.py + 3.6).toFixed(1)}" text-anchor="middle" font-family="ui-monospace,SFMono-Regular,Menlo,monospace" font-size="10.2" fill="${pillText}">${esc(rt.label)}</text>` +
      `</g>`
    );
  });

  svg.innerHTML = paths.join('') + pills.join('');
}

export function redrawTopoWires() {
  if (state.mode === MODE_FLEET && state.fleetView === 'map') drawTopoWires(buildFleetTopology().routes);
}

export function teardownFleet() {
  teardownRuler();
  if (state.topoObserver) {
    state.topoObserver.disconnect();
    state.topoObserver = null;
  }
}

export function renderFleet() {
  teardownFleet();
  const fleet = state.fleet || { receivers: [], watches: [], triggers: [], webhook_targets: [] };
  const { receivers, watches, routes } = buildFleetTopology();
  const q = state.q.toLowerCase();
  listenTargets = new Map();
  for (const r of receivers) {
    const t = listenTarget(r, watches);
    if (t) listenTargets.set(r.receiver_id, t);
  }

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
          const calHtml = calibrationPills(r, true);
          const llHtml = listenButtonHtml(listenTargets.get(r.receiver_id), 'll-card');

          return (
            `<div class="sdr-slot${dimmed ? ' dimmed' : ''}">` +
            `<button type="button" class="sdr-card ${llHtml ? 'has-ll' : ''} ${selected ? 'selected' : ''} ${modeClass === 'hold' ? 'is-hold' : ''} ${dimmed ? 'dimmed' : ''}" data-sdr="${esc(r.receiver_id)}" aria-pressed="${!!selected}">` +
              `<div class="sdr-top">` +
                `<span class="sdr-id"><i class="dot ${modeClass}"></i>${esc(r.receiver_id)}${r.is_virtual ? '<span class="virt-tag dark">virtual</span>' : ''}${r.state === 'faulted' ? '<span class="virt-tag dark" style="color:#f08a7a;border-color:rgba(240,138,122,0.45)">faulted</span>' : ''}</span>` +
                `<span class="sdr-hw" title="${esc((r.node_id || '') + ' · ' + (r.tuner_model || ''))}">${esc(r.node_id || r.tuner_model || 'RTL-SDR')}</span>` +
              `</div>` +
              (antLine ? `<div class="sdr-ant" title="${esc(antLine)}">${esc(antLine)}</div>` : '') +
              (calHtml ? `<div class="sdr-cal">${calHtml}</div>` : '') +
              `<div class="sdr-meta">` +
                `<strong>${centerHz ? (centerHz / 1e6).toFixed(3) + ' MHz' : 'idle'}</strong>` +
                `<span>${st.gain_db != null ? fmtNum(st.gain_db, 1) + ' dB' : '—'} · ${st.noise_floor_dbfs != null ? fmtNum(st.noise_floor_dbfs, 1) + ' dBFS' : '—'} · <span class="${r.clip_alarm ? 'clip-warn' : ''}">${fmtNum(st.adc_clip_pct ?? 0, 1)}% clip</span></span>` +
              `</div>` +
              `<div class="span-wrap">` +
                `<div class="span-bar"><div class="span-usable ${modeClass === 'hold' ? 'hold' : ''}"></div><div class="span-dc"></div>${ticksHtml}</div>` +
                `<div class="span-edges"><span>${esc(loMhz)}</span><span class="span-ch">${esc(spanCenterLabel)}</span><span>${esc(hiMhz)} MHz</span></div>` +
              `</div>` +
              `<span class="port-r ${modeClass}"></span>` +
            `</button>` +
            llHtml +
            `</div>`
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
      ['Receiver', 'Node', 'Hardware', 'Antenna & merits', 'Calibration', 'Tuned / floor', 'State', 'Mission', 'Listen'],
      receivers.map(r => {
        const st = r.status || {};
        const w = watches.find(x => x.watch.id === (r.cover?.watch_id || r.assignment?.watch_id));
        return [
          esc(r.receiver_id) + (r.is_virtual ? ' <span class="virt-tag">virtual</span>' : ''),
          esc(r.node_id || '—'),
          esc(r.tuner_model),
          esc([r.antenna_desc, receiverTopMerits(r)].filter(Boolean).join(' · ') || '—'),
          calibrationPills(r, false) || '—',
          esc(`${st.center_freq_hz ? fmtMHz(st.center_freq_hz, 3) : '—'} / ${st.noise_floor_dbfs != null ? fmtNum(st.noise_floor_dbfs, 1) + ' dBFS' : '—'}`),
          `<span class="badge-inline ${r.state === 'hold' || r.state === 'cover' ? 'hold' : r.state === 'faulted' || !r.connected ? 'blocked' : ''}">${esc(r.state)}</span>`,
          esc(w ? w.watch.name : 'idle'),
          listenButtonHtml(listenTargets.get(r.receiver_id), 'll-row') || '—',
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

  let dirTotal = 0;
  let dirVerifiedCount = 0;
  for (const prof of state.directory) {
    for (const ch of (prof.channels || [])) {
      dirTotal++;
      if (ch.verified_at) dirVerifiedCount++;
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

  $('#fleet').innerHTML =
    rulerBlockHtml() +
    `<div class="routing-bar">` +
      `<div class="routing-left">` +
        `<h2>Dongle routing</h2>` +
        `<div class="seg" role="tablist" aria-label="Fleet view mode">` +
          `<button type="button" class="${state.fleetView === 'map' ? 'on' : ''}" data-fview="map">Map</button>` +
          `<button type="button" class="${state.fleetView === 'list' ? 'on' : ''}" data-fview="list">List</button>` +
        `</div>` +
      `</div>` +
      `<span class="sub">Read-only topology · real-time tasking runs via MCP 2026-07-28 · spectrum &amp; baseline diff live in the Spectrum tab</span>` +
    `</div>` +
    (state.fleetView === 'map' ? mapHtml : listHtml) +
    `<div class="fleet-tables">` +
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
          'Repeaters, CHIRP & FCC',
          `<p class="fleet-pointer">${dirTotal ? `${dirTotal} directory channel${dirTotal === 1 ? '' : 's'} · ${dirVerifiedCount} verified. ` : ''}` +
            `Repeater metadata, CHIRP CSV export, offline FCC ULS lookups, station dossiers and RFI birdie masks live in ` +
            `<button type="button" class="plainlink" id="fleet-open-stations">Stations &amp; Directory ↗</button></p>`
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

  mountRuler($('#spectrum-ruler'), receivers, watches, state.directory);

  $$('[data-fview]').forEach(b => {
    b.onclick = () => {
      state.fleetView = b.dataset.fview;
      renderFleet();
    };
  });
  $$('[data-sdr]').forEach(b => {
    b.onclick = () => {
      const id = b.dataset.sdr;
      state.topoFocus = state.topoFocus?.kind === 'sdr' && state.topoFocus.id === id ? null : { kind: 'sdr', id };
      renderFleet();
    };
  });
  $$('[data-mission]').forEach(b => {
    b.onclick = () => {
      const id = b.dataset.mission;
      state.topoFocus = state.topoFocus?.kind === 'mission' && state.topoFocus.id === id ? null : { kind: 'mission', id };
      renderFleet();
    };
  });
  $$('[data-ll-rx]').forEach(b => {
    b.onclick = ev => {
      ev.stopPropagation();
      const t = listenTargets.get(b.dataset.llRx);
      if (t) actions.startLiveAudio(t);
    };
  });
  const openStations = $('#fleet-open-stations');
  if (openStations) openStations.onclick = () => actions.switchTab(MODE_STATIONS);
  const clear = $('#clear-focus');
  if (clear) {
    clear.onclick = () => {
      state.topoFocus = null;
      renderFleet();
    };
  }

  if (state.fleetView === 'map') {
    const gridEl = $('#topo-grid');
    if (gridEl && typeof ResizeObserver !== 'undefined') {
      state.topoObserver = new ResizeObserver(() => drawTopoWires(routes));
      state.topoObserver.observe(gridEl);
    }
    requestAnimationFrame(() => drawTopoWires(routes));
  }
}
