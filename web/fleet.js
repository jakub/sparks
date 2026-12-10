import {
  $, $$, esc, fetchJson, fmtMHz, fmtNum, fmtClockSec, renderTable, renderSection,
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

function sortFleet(fleet) {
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
  return { receivers, watches };
}

export function teardownFleet() {
  teardownRuler();
}

export function renderFleet() {
  teardownFleet();
  const fleet = state.fleet || { receivers: [], watches: [], triggers: [], webhook_targets: [] };
  const { receivers, watches } = sortFleet(fleet);
  const q = state.q.toLowerCase();
  listenTargets = new Map();
  for (const r of receivers) {
    const t = listenTarget(r, watches);
    if (t) listenTargets.set(r.receiver_id, t);
  }

  const gen = fleet.fleet_generation ?? 0;
  const nodes = [...(fleet.nodes || [])].sort((a, b) => a.node_id.localeCompare(b.node_id));
  const anyHold = receivers.some(r => r.state === 'hold' || r.state === 'cover');
  const isRuler = state.fleetView !== 'list';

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
      watches.map(ws => {
        const contReason = ws.plan?.contention?.reason || '';
        const statusCell = contReason
          ? `<span class="badge-inline blocked" title="${esc(contReason)}">${esc(ws.plan.status)}</span>`
          : esc(ws.plan.status);
        return [
          esc(ws.watch.name),
          esc(ws.watch.priority),
          esc(ws.watch.spec.kind),
          statusCell,
          esc(`${Math.round(ws.plan.report?.continuous_pct || 0)}%`),
          esc((ws.watch.spec.targets || []).map(t => (t.freq_hz / 1e6).toFixed(3)).join(', ')),
        ];
      })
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
    `<div class="routing-bar">` +
      `<div class="routing-left">` +
        `<h2>${isRuler ? 'Spectrum ruler' : 'Receivers &amp; missions'}</h2>` +
        `<div class="seg" role="tablist" aria-label="Fleet view mode">` +
          `<button type="button" class="${isRuler ? 'on' : ''}" data-fview="ruler">Ruler</button>` +
          `<button type="button" class="${!isRuler ? 'on' : ''}" data-fview="list">List</button>` +
        `</div>` +
      `</div>` +
      `<span class="sub">${
        isRuler
          ? 'Where each receiver is tuned right now, to scale · empty spectrum between missions is collapsed'
          : 'Read-only fleet inventory · real-time tasking runs via MCP 2026-07-28'
      }</span>` +
    `</div>` +
    (isRuler
      ? rulerBlockHtml({ gen, anyHold, updatedAt: fmtClockSec(Date.now()) })
      : listHtml) +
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

  if (isRuler) {
    mountRuler($('#spectrum-ruler'), receivers, watches, state.directory);
  }

  $$('[data-fview]').forEach(b => {
    b.onclick = () => {
      state.fleetView = b.dataset.fview;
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
}
