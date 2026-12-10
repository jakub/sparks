import { esc, normalizeBand } from './api.js';
import { BANDPLAN, SERVICE_COLORS } from './bandplan.js';
import { state, on, MODE_FLEET } from './state.js';

const GUTTER = 138;
const PAD_R = 14;
const BREAK = 16;
const MIN_SEG = 74;
const MIN_CTX = 44;
const MIN_TOTAL = 760;
const LANE_H = 36;
const NAME_ROW = 14;
const HEARD_MS = 20_000;
const OV_Y = 30;
const OV_H = 22;
const CONE_H = 40;
const BUDGET_ROW = 20;
const STEP_HZ = 5_000;
const LOG_TICKS = [1, 3, 10, 30, 100, 300, 1000];
const DIAL_BANDS = [['HF', 0, 30e6], ['VHF', 30e6, 300e6], ['UHF', 300e6, 3e9]];

const BAND_LABELS = {
  '2m': '2m Amateur',
  '70cm': '70cm Amateur',
  airband: 'VHF Airband Voice',
  adsb: 'ADS-B / Mode-S 1090ES',
  noaa: 'NOAA Weather Radio',
  marine: 'Marine VHF',
  fm: 'FM Broadcast',
  ism433: '433 MHz Short-Range (US Part 15.231 / Region 1 ISM / 70cm Ham)',
  ism915: 'ISM 915 (LoRa / Part 15)',
};

let host = null;
let lastArgs = null;
let lastWidth = 0;
let observer = null;
let layout = null;
let tips = new Map();
let tipKey = null;
let tipSvgX = 0;
let scrollX = 0;
let heardTimer = null;

on('sightings', () => paintHeard());

const isHold = r => r.state === 'hold' || r.state === 'cover' || !!r.status?.hold_id;
const watchOf = (r, watches) => watches.find(w => w.watch.id === (r.cover?.watch_id || r.assignment?.watch_id));
const mhz = (hz, d = 3) => (hz / 1e6).toFixed(d);

function missionSpan(ws) {
  const targets = ws.watch.spec.targets || [];
  if (targets.length) {
    return {
      lo: Math.min(...targets.map(t => t.freq_hz - (t.bw_hz || 0) / 2)),
      hi: Math.max(...targets.map(t => t.freq_hz + (t.bw_hz || 0) / 2)),
    };
  }
  const label = BAND_LABELS[normalizeBand(ws.watch.spec.band)];
  const b = label && BANDPLAN.find(s => s.label === label);
  return b ? { lo: b.lo, hi: b.hi } : null;
}

function receiverWindows(r) {
  const bw = Number(r.usable_bw_hz) || 0;
  const center = Number(r.status?.center_freq_hz) || 0;
  const hop = r.assignment?.mode === 'hop' ? (r.assignment.window_centers_hz || []) : [];
  const win = c => ({ lo: c - bw / 2, hi: c + bw / 2, center: c });
  return {
    current: bw && center && r.connected && r.state !== 'faulted' ? win(center) : null,
    ghosts: bw ? hop.map(win) : [],
    parked: !!center && (isHold(r) || r.assignment?.mode === 'continuous'),
  };
}

const BAND_SLACK_HZ = 50_000;
const inBand = (b, s) => s.lo >= b.lo - BAND_SLACK_HZ && s.hi <= b.hi + BAND_SLACK_HZ;
const sameBand = (a, s) =>
  BANDPLAN.some(b => b.kind === 'band' && inBand(b, a) && inBand(b, s) && s.lo - a.hi <= 0.2 * (b.hi - b.lo));

const gapOk = (cur, s) => s.lo - cur.hi <= Math.max(1e6, 0.15 * (Math.max(cur.hi, s.hi) - cur.lo));
const padOf = s => Math.max(50_000, 0.04 * (s.hi - s.lo));
const MISSION_STRETCH = 0.5;
const PROFILE_GAP_FACTOR = 12;

function absorb(into, s) {
  into.lo = Math.min(into.lo, s.lo);
  into.hi = Math.max(into.hi, s.hi);
  s.names.forEach(n => into.names.add(n));
  return into;
}

function groupRuns(items, canMerge) {
  const groups = [];
  let extent = null;
  for (const it of [...items].sort((a, b) => a.lo - b.lo)) {
    if (extent && canMerge(extent, it)) {
      groups[groups.length - 1].push(it);
      extent.hi = Math.max(extent.hi, it.hi);
    } else {
      groups.push([it]);
      extent = { lo: it.lo, hi: it.hi };
    }
  }
  return groups;
}

const runOf = (items, mission) => items.reduce((acc, it) => absorb(acc, it), { lo: Infinity, hi: -Infinity, names: new Set(), mission });

function buildSegments(missionSpans, otherSpans) {
  const norm = s => ({ lo: s.lo, hi: s.hi, names: new Set(s.name ? [s.name] : []) });
  const cores = groupRuns(missionSpans.map(norm), gapOk).map(g => {
    const c = runOf(g, true);
    c.span = c.hi - c.lo;
    return c;
  });
  const loose = [];
  for (const s of otherSpans.filter(Boolean).map(norm)) {
    const core = cores.find(c => s.hi > c.lo && s.lo < c.hi);
    if (core) absorb(core, s);
    else loose.push(s);
  }

  const out = [];
  for (const group of groupRuns([...cores, ...loose], (cur, s) => gapOk(cur, s) || sameBand(cur, s))) {
    const inGroup = group.filter(it => it.mission);
    if (!inGroup.length) {
      out.push(runOf(group, false));
      continue;
    }
    const whole = runOf(group, true);
    const coreExtent = Math.max(...inGroup.map(c => c.hi)) - Math.min(...inGroup.map(c => c.lo));
    const budget = MISSION_STRETCH * inGroup.reduce((t, c) => t + c.span, 0);
    if (whole.hi - whole.lo - coreExtent <= budget) {
      out.push(whole);
      continue;
    }
    let pending = [];
    for (const it of group) {
      if (!it.mission) {
        pending.push(it);
        continue;
      }
      if (pending.length) out.push(runOf(pending, false));
      pending = [];
      out.push(runOf([it], true));
    }
    if (pending.length) out.push(runOf(pending, false));
  }

  const sameNames = (a, b) => a.names.size > 0 && [...a.names].sort().join() === [...b.names].sort().join();
  const merged = [];
  for (const seg of out.sort((a, b) => a.lo - b.lo)) {
    const prev = merged[merged.length - 1];
    const widthOf = x => x.hi - x.lo + 2 * padOf(x);
    if (prev && !prev.mission && !seg.mission && sameNames(prev, seg) && seg.lo - prev.hi < PROFILE_GAP_FACTOR * (widthOf(prev) + widthOf(seg))) {
      absorb(prev, seg);
    } else {
      merged.push(seg);
    }
  }

  const segs = merged.map(m => ({ lo: m.lo - padOf(m), hi: m.hi + padOf(m), mission: m.mission, names: [...m.names], raw: m }));
  for (let i = 1; i < segs.length; i++) {
    if (segs[i].lo < segs[i - 1].hi) {
      const mid = (segs[i - 1].raw.hi + segs[i].raw.lo) / 2;
      segs[i - 1].hi = mid;
      segs[i].lo = mid;
    }
  }
  return segs.map(({ raw, ...seg }) => seg);
}

function allocate(segs, avail) {
  const weight = segs.map(s => (s.mission ? 3 : 1) * Math.sqrt(s.hi - s.lo));
  const minOf = s => (s.mission ? MIN_SEG : MIN_CTX);
  const widths = segs.map(minOf);
  let free = segs.map((_, i) => i);
  let budget = avail;
  while (free.length) {
    const sum = free.reduce((a, i) => a + weight[i], 0);
    const under = free.filter(i => (budget * weight[i]) / sum < minOf(segs[i]));
    if (!under.length) {
      free.forEach(i => { widths[i] = (budget * weight[i]) / sum; });
      break;
    }
    budget -= under.reduce((t, i) => t + minOf(segs[i]), 0);
    free = free.filter(i => !under.includes(i));
  }
  return widths;
}

function fit(text, px, charPx) {
  const max = Math.floor(px / charPx);
  if (text.length <= max) return text;
  return max > 2 ? text.slice(0, max - 1) + '…' : '';
}

function subtract(span, covers) {
  const out = [];
  let at = span.lo;
  for (const c of [...covers].sort((a, b) => a.lo - b.lo)) {
    if (c.hi <= at || c.lo >= span.hi) continue;
    if (c.lo > at) out.push({ lo: at, hi: c.lo });
    at = Math.max(at, c.hi);
  }
  if (at < span.hi) out.push({ lo: at, hi: span.hi });
  return out;
}

function union(intervals) {
  const out = [];
  for (const v of intervals.filter(Boolean).map(i => ({ lo: i.lo, hi: i.hi })).sort((a, b) => a.lo - b.lo)) {
    const cur = out[out.length - 1];
    if (cur && v.lo <= cur.hi) cur.hi = Math.max(cur.hi, v.hi);
    else out.push(v);
  }
  return out;
}

const total = list => list.reduce((t, v) => t + v.hi - v.lo, 0);

function overlap(a, b) {
  let t = 0;
  for (const x of a) for (const y of b) t += Math.max(0, Math.min(x.hi, y.hi) - Math.max(x.lo, y.lo));
  return t;
}

function meritCells(receivers) {
  const cells = receivers.flatMap(r => r.freq_merit_table || []).filter(c => c.end_hz > c.start_hz);
  const edges = [...new Set(cells.flatMap(c => [c.start_hz, c.end_hz]))].sort((a, b) => a - b);
  const out = [];
  for (let i = 1; i < edges.length; i++) {
    const lo = edges[i - 1];
    const hi = edges[i];
    const hits = cells.filter(c => c.start_hz <= lo && c.end_hz >= hi);
    if (hits.length) out.push({ lo, hi, v: Math.max(...hits.map(c => c.value_db)) });
  }
  return out;
}

function hearingModel(receivers) {
  const hops = receivers
    .filter(r => r.connected && r.state !== 'faulted' && r.assignment && r.usable_bw_hz)
    .map(r => ({
      half: r.usable_bw_hz / 2,
      notch: (Number(r.dc_notch_hz) || 0) / 2,
      dwell: Number(r.assignment.dwell_fraction) || 0,
      centers: r.assignment.window_centers_hz || [],
    }));
  return f => {
    let miss = 1;
    for (const h of hops) {
      const p = h.centers.filter(c => Math.abs(f - c) <= h.half && Math.abs(f - c) > h.notch).length * h.dwell;
      miss *= 1 - Math.min(1, p);
    }
    return 1 - miss;
  };
}

function timeAveraged(spans, pHeard) {
  let heard = 0;
  for (const span of spans) {
    for (let f = span.lo; f < span.hi; f += STEP_HZ) {
      const step = Math.min(STEP_HZ, span.hi - f);
      heard += pHeard(f + step / 2) * step;
    }
  }
  return heard;
}

function directoryStations(directory) {
  return (directory || [])
    .flatMap(p => (p.channels || []).map(c => ({ ...c, profile: p.name })))
    .filter(c => c.freq_hz > 0)
    .map(c => ({ ...c, lo: c.freq_hz - (c.bw_hz || 0) / 2, hi: c.freq_hz + (c.bw_hz || 0) / 2 }));
}

function stationTones(c) {
  const t = [];
  if (c.tx_ctcss_hz) t.push(`TX ${c.tx_ctcss_hz} Hz`);
  if (c.rx_ctcss_hz && c.rx_ctcss_hz !== c.tx_ctcss_hz) t.push(`RX ${c.rx_ctcss_hz} Hz`);
  if (c.dcs_code) t.push(`DCS ${c.dcs_code}`);
  return t.join(' / ');
}

function stationTipHtml(list) {
  const shown = list.slice(0, 10).map(({ c, lit }) => {
    const snr = c.last_heard_snr_db != null ? `SNR ${Number(c.last_heard_snr_db).toFixed(1)} dB` : 'never heard';
    const meta = [c.mode || '—', stationTones(c), c.verified_at ? 'verified' : 'unverified', snr].filter(Boolean).join(' · ');
    return (
      `<div class="sr-tip-st${lit ? ' lit' : ''}"><b>${mhz(c.freq_hz, 4)}</b> ${esc(c.label || c.profile)}${c.callsign ? ` · ${esc(c.callsign)}` : ''}` +
        `<br><span>${esc(meta)}</span></div>`
    );
  });
  return shown.join('') + (list.length > 10 ? `<div class="sr-tip-st">+${list.length - 10} more</div>` : '');
}

function fmtBudget(hz) {
  const m = hz / 1e6;
  return m >= 100 ? String(Math.round(m)) : m.toFixed(1);
}

const pct = (v, of) => (of > 0 ? ((v / of) * 100).toFixed(v / of < 0.01 ? 2 : 1) : '0');

export function rulerBlockHtml() {
  return (
    `<section class="sr-block" aria-label="Spectrum ruler">` +
      `<div class="routing-bar"><div class="routing-left"><h2>Spectrum ruler</h2></div>` +
        `<span class="sub">Where each receiver is tuned right now, to scale · empty spectrum between missions is collapsed</span></div>` +
      `<div class="topo-shell">` +
        `<div class="topo-top"><div class="topo-status"><span class="topo-note sr-summary"></span></div></div>` +
        `<div class="sr-host" id="spectrum-ruler"></div>` +
        `<div class="topo-legend"><div class="leg-items">` +
          `<span class="leg-item"><i class="sr-key bar"></i>Tuned window</span>` +
          `<span class="leg-item"><i class="sr-key hold"></i>Hold / cover</span>` +
          `<span class="leg-item"><i class="sr-key ghost"></i>Hop window</span>` +
          `<span class="leg-item"><i class="sr-key heard"></i>Heard (20 s)</span>` +
          `<span class="leg-item"><i class="sr-key on"></i>Parked</span>` +
          `<span class="leg-item"><i class="sr-key shared"></i>Time-shared</span>` +
          `<span class="leg-item"><i class="sr-key gap"></i>Mission, no window</span>` +
          `<span class="leg-item"><i class="sr-key gap-ctx"></i>Station, no window</span>` +
          `<span class="leg-item"><i class="sr-key st"></i>Verified station</span>` +
          `<span class="leg-item"><i class="sr-key st open"></i>Unverified</span>` +
          `<span class="leg-item"><i class="sr-key st lit"></i>In a window now</span>` +
        `</div></div>` +
      `</div>` +
    `</section>`
  );
}

export function teardownRuler() {
  observer?.disconnect();
  observer = null;
  clearInterval(heardTimer);
  heardTimer = null;
  host = null;
}

export function mountRuler(el, receivers, watches, directory) {
  teardownRuler();
  if (!el) return;
  host = el;
  lastArgs = { receivers, watches, directory };
  lastWidth = el.clientWidth;
  render();
  if (typeof ResizeObserver !== 'undefined') {
    observer = new ResizeObserver(() => {
      if (host && host.clientWidth !== lastWidth) {
        lastWidth = host.clientWidth;
        render();
      }
    });
    observer.observe(el);
  }
}

function render() {
  const { receivers, watches, directory } = lastArgs;
  const stations = directoryStations(directory);
  tips = new Map();
  const missions = watches
    .filter(ws => ws.watch.status === 'active')
    .map(ws => ({ ws, span: missionSpan(ws) }))
    .filter(m => m.span);
  const rx = receivers.map(r => ({ r, ...receiverWindows(r), ws: watchOf(r, watches) }));

  const segs = buildSegments(
    missions.map(m => m.span),
    [...stations.map(c => ({ lo: c.lo, hi: c.hi, name: c.profile })), ...rx.flatMap(x => [x.current, ...x.ghosts])]
  );
  if (!segs.length) {
    host.innerHTML = '<p class="sr-empty">No missions or tuned receivers to place on the spectrum yet.</p>';
    layout = null;
    return;
  }

  const minTotal = GUTTER + PAD_R + segs.reduce((t, s) => t + (s.mission ? MIN_SEG : MIN_CTX), 0) + (segs.length - 1) * BREAK;
  const W = Math.max(MIN_TOTAL, minTotal, Math.floor(host.clientWidth));
  const widths = allocate(segs, W - GUTTER - PAD_R - (segs.length - 1) * BREAK);
  let x = GUTTER;
  segs.forEach((s, i) => {
    s.x = x;
    s.w = widths[i];
    x += widths[i] + BREAK;
  });
  const plotW = W - GUTTER - PAD_R;
  const dialLo = Math.min(...receivers.map(r => r.freq_min_hz).filter(f => f > 0));
  const dialHi = Math.max(...receivers.map(r => r.freq_max_hz).filter(f => f > 0));
  const hasDial = Number.isFinite(dialLo) && Number.isFinite(dialHi) && dialHi > dialLo;
  const logX = f => GUTTER + ((Math.log10(Math.min(dialHi, Math.max(dialLo, f))) - Math.log10(dialLo)) / (Math.log10(dialHi) - Math.log10(dialLo))) * plotW;
  const segOf = f => segs.find(s => f >= s.lo && f <= s.hi) || null;
  const pxIn = (s, f) => s.x + ((Math.min(s.hi, Math.max(s.lo, f)) - s.lo) / (s.hi - s.lo)) * s.w;

  const live = rx.filter(x => x.current);
  const inWindow = f => live.some(x => Math.abs(f - x.current.center) <= (x.current.hi - x.current.lo) / 2 && Math.abs(f - x.current.center) > (Number(x.r.dc_notch_hz) || 0) / 2);
  const pHeard = hearingModel(receivers);
  const stationPts = stations.map(c => ({ c, lit: inWindow(c.freq_hz), seg: segOf(c.freq_hz) })).filter(p => p.seg);
  stationPts.forEach(p => { p.x = pxIn(p.seg, p.c.freq_hz); });
  const parked = rx.filter(x => x.parked && x.current).map(x => x.current);
  const timeShared = rx.flatMap(x => (x.parked ? [] : [x.current, ...x.ghosts]).filter(Boolean));
  const gaps = missions.map(m => subtract(m.span, [...parked, ...timeShared]));
  const summary = host.closest('.sr-block')?.querySelector('.sr-summary');
  if (summary) {
    const hopping = rx.filter(x => x.ghosts.length > 1).length;
    const gapped = gaps.filter(g => g.length).length;
    const litCount = stationPts.filter(p => p.lit).length;
    summary.textContent = `${rx.length} receivers · ${hopping} hopping · ${parked.length} parked · ${missions.length} missions · ${gapped} with gaps · ${litCount}/${stations.length} known stations in a window`;
  }

  const placed = [];
  for (const m of missions) {
    const s = segOf((m.span.lo + m.span.hi) / 2);
    const a = pxIn(s, m.span.lo);
    const b = Math.max(pxIn(s, m.span.hi), a + 3);
    const name = m.ws.watch.name;
    const short = name.includes(':') ? name.slice(name.indexOf(':') + 1) : name;
    const label = fit(name.length * 6.3 <= s.w - 4 ? name : short, s.w - 4, 6.3);
    const half = (label.length * 6.3) / 2 + 4;
    const cx = Math.min(s.x + s.w - half, Math.max(s.x + half, (a + b) / 2));
    let row = 0;
    while (placed.some(p => p.row === row && cx - half < p.cx + p.half && cx + half > p.cx - p.half)) row++;
    placed.push({ m, s, a, b, label, cx, half, row });
  }
  const rows = Math.max(1, ...placed.map(p => p.row + 1));
  const namesTop = hasDial ? OV_Y + OV_H + 40 + CONE_H + 2 : 10;
  const bracketY = namesTop + rows * NAME_ROW + 4;
  const stationY = bracketY + 12;
  const lanesTop = stationY + 16;
  const lanesBottom = lanesTop + rx.length * LANE_H;
  const covY = lanesBottom + 8;
  const axisY = covY + 22;
  const budgetY = axisY + 60;
  const stationBudgetY = budgetY + 6 * BUDGET_ROW + 10;
  const scaleY = stationBudgetY + 2 * BUDGET_ROW + 22;
  const H = hasDial ? scaleY + 34 : axisY + 44;

  const parts = [];
  parts.push(
    `<defs><pattern id="sr-hatch" width="5" height="5" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">` +
      `<rect width="2" height="5" class="sr-hatch-line"/></pattern>` +
      `<pattern id="sr-hatch-dim" width="4" height="4" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">` +
      `<rect width="1.2" height="4" class="sr-hatch-dim-line"/></pattern></defs>`
  );

  if (hasDial) {
    const dialUnion = union(receivers.map(r => ({ lo: r.freq_min_hz, hi: r.freq_max_hz })));
    const cells = meritCells(receivers);
    const missionUnion = union(missions.map(m => m.span));
    const nowWindows = union(live.map(x => x.current));
    const tunable = total(dialUnion);
    const knownGood = total(union(cells.filter(c => c.v >= 0)));
    const missionHz = total(missionUnion);
    const nowHz = live.reduce((t, x) => t + x.r.usable_bw_hz - (Number(x.r.dc_notch_hz) || 0), 0);
    const insideHz = overlap(nowWindows, missionUnion);
    const avgHz = timeAveraged(missionUnion, pHeard);
    const ovB = OV_Y + OV_H;

    parts.push(`<text class="sr-gutter-head" x="8" y="${OV_Y + 9}">Whole dial</text>`);
    parts.push(`<text class="sr-lane-sub" x="8" y="${OV_Y + 21}">log · ${mhz(dialLo, 1)}–${Math.round(dialHi / 1e6)} MHz</text>`);
    for (const d of dialUnion) parts.push(`<rect class="sr-env" x="${logX(d.lo)}" y="${OV_Y}" width="${logX(d.hi) - logX(d.lo)}" height="${OV_H}"/>`);
    for (const c of cells) {
      const cls = c.v >= 3 ? 'good' : c.v >= 0 ? 'ok' : 'poor';
      parts.push(`<rect class="sr-merit ${cls}" x="${logX(c.lo)}" y="${OV_Y}" width="${Math.max(1.5, logX(c.hi) - logX(c.lo))}" height="${OV_H}"><title>${mhz(c.lo, 2)}–${mhz(c.hi, 2)} MHz · best merit ${c.v.toFixed(1)} dB</title></rect>`);
    }
    for (const m of missions) {
      const a = logX(m.span.lo);
      const b = Math.max(logX(m.span.hi), a + 3);
      parts.push(`<path class="sr-bracket" d="M${a},${OV_Y - 3}v-5H${b}v5"/>`);
    }
    for (const x of live) {
      const c = (logX(x.current.lo) + logX(x.current.hi)) / 2;
      const w = Math.max(2, logX(x.current.hi) - logX(x.current.lo));
      parts.push(`<rect class="sr-now" x="${c - w / 2}" y="${OV_Y - 1}" width="${w}" height="${OV_H + 2}"/>`);
    }
    for (const p of stationPts) {
      const sx = logX(p.c.freq_hz);
      parts.push(`<line class="sr-ov-st${p.lit ? ' lit' : ''}" x1="${sx}" x2="${sx}" y1="${ovB + 2}" y2="${ovB + 8}"/>`);
    }
    for (const f of LOG_TICKS) {
      const hz = f * 1e6;
      if (hz < dialLo || hz > dialHi) continue;
      parts.push(`<line class="sr-axis" x1="${logX(hz)}" x2="${logX(hz)}" y1="${ovB + 10}" y2="${ovB + 14}"/>`);
      parts.push(`<text class="sr-freq" x="${logX(hz)}" y="${ovB + 23}" text-anchor="middle">${f}</text>`);
    }
    for (const [name, lo, hi] of DIAL_BANDS) {
      if (hi <= dialLo || lo >= dialHi) continue;
      parts.push(`<text class="sr-band-name" x="${(logX(lo) + logX(hi)) / 2}" y="${ovB + 35}" text-anchor="middle">${name}</text>`);
    }
    const coneTop = ovB + 40;
    const coneBottom = coneTop + CONE_H;
    for (const s of segs) {
      parts.push(`<path class="sr-cone" d="M${logX(s.lo)},${coneTop}L${logX(s.hi)},${coneTop}L${s.x + s.w},${coneBottom}L${s.x},${coneBottom}Z"/>`);
      const zoom = s.w / (s.hi - s.lo) / (plotW / (dialHi - dialLo));
      const label = `×${Math.round(zoom)}`;
      parts.push(`<text class="sr-freq" x="${s.x + s.w / 2}" y="${coneBottom - 4}" text-anchor="middle">${label}</text>`);
    }

    const rowsB = [
      ['tunable dial', tunable, `${pct(tunable, tunable)}%`, false],
      ['antenna good', knownGood, `${pct(knownGood, tunable)}% · merit ≥ 0 dB`, false],
      ['mission span', missionHz, `${pct(missionHz, tunable)}% · ${missions.length} missions`, false],
      ['tuned now', nowHz, `${pct(nowHz, tunable)}% · ${live.length} windows − DC notch`, true],
      ['…in missions', insideHz, `${pct(insideHz, tunable)}% · ${pct(insideHz, missionHz)}% of missions`, true],
      ['…time-avg', avgHz, `${pct(avgHz, tunable)}% · ${pct(avgHz, missionHz)}% of missions`, false],
    ];
    const barMax = Math.max(120, plotW - 300);
    const floor = Math.log10(0.1e6);
    const lb = v => (v > 0 ? Math.max(2, ((Math.log10(Math.max(v, 0.1e6)) - floor) / (Math.log10(tunable) - floor)) * barMax) : 0);
    parts.push(`<text class="sr-gutter-head" x="8" y="${budgetY - 8}">Hearing budget</text>`);
    parts.push(`<text class="sr-lane-sub" x="${GUTTER}" y="${budgetY - 8}">MHz on a log bar · % of the tunable dial</text>`);
    rowsB.forEach(([name, v, note, hot], i) => {
      const y = budgetY + i * BUDGET_ROW;
      parts.push(`<text class="sr-lane-sub" x="8" y="${y + 11}">${name}</text>`);
      parts.push(`<rect class="sr-budget${hot ? ' hot' : ''}" x="${GUTTER}" y="${y + 2}" width="${lb(v)}" height="11"/>`);
      parts.push(`<text class="sr-budget-num" x="${GUTTER + lb(v) + 6}" y="${y + 11}">${fmtBudget(v)} MHz</text>`);
      parts.push(`<text class="sr-freq" x="${W - PAD_R}" y="${y + 11}" text-anchor="end">${esc(note)}</text>`);
    });
    const litNow = stationPts.filter(p => p.lit).length;
    const expected = stations.reduce((t, c) => t + pHeard(c.freq_hz), 0);
    const nStations = stations.length;
    const sb = v => (nStations ? Math.max(v > 0 ? 2 : 0, (v / nStations) * barMax) : 0);
    parts.push(`<line class="sr-lane-rule" x1="8" x2="${W - PAD_R}" y1="${stationBudgetY - 5}" y2="${stationBudgetY - 5}"/>`);
    [
      ['stations now', litNow, `${litNow} of ${nStations}`, `${pct(litNow, nStations)}% of known stations in a window`, true],
      ['…time-avg', expected, `${expected.toFixed(1)} of ${nStations}`, `${pct(expected, nStations)}% expected over the hop cycle`, false],
    ].forEach(([name, v, num, note, hot], i) => {
      const y = stationBudgetY + i * BUDGET_ROW;
      parts.push(`<text class="sr-lane-sub" x="8" y="${y + 11}">${name}</text>`);
      parts.push(`<rect class="sr-budget${hot ? ' hot' : ''}" x="${GUTTER}" y="${y + 2}" width="${sb(v)}" height="11"/>`);
      parts.push(`<text class="sr-budget-num" x="${GUTTER + sb(v) + 6}" y="${y + 11}">${num}</text>`);
      parts.push(`<text class="sr-freq" x="${W - PAD_R}" y="${y + 11}" text-anchor="end">${esc(note)}</text>`);
    });

    const linX = f => GUTTER + (f / dialHi) * plotW;
    parts.push(`<text class="sr-gutter-head" x="8" y="${scaleY + 10}">To scale</text>`);
    parts.push(`<rect class="sr-env" x="${GUTTER}" y="${scaleY}" width="${plotW}" height="12"/>`);
    for (const m of missionUnion) parts.push(`<rect class="sr-scale-mission" x="${linX(m.lo)}" y="${scaleY}" width="${linX(m.hi) - linX(m.lo)}" height="12"/>`);
    for (const x of live) parts.push(`<rect class="sr-now" x="${linX(x.current.lo)}" y="${scaleY - 2}" width="${Math.max(1, linX(x.current.hi) - linX(x.current.lo))}" height="16"/>`);
    parts.push(`<text class="sr-freq" x="${GUTTER}" y="${scaleY + 25}">0</text>`);
    parts.push(`<text class="sr-freq" x="${W - PAD_R}" y="${scaleY + 25}" text-anchor="end">${Math.round(dialHi / 1e6)} MHz</text>`);
    parts.push(`<text class="sr-freq" x="${GUTTER + plotW / 2}" y="${scaleY + 25}" text-anchor="middle">linear dial · grey missions · teal tuned now</text>`);
  }

  segs.forEach((s, i) => {
    parts.push(`<rect class="sr-seg${s.mission ? '' : ' ctx'}" x="${s.x}" y="${stationY - 4}" width="${s.w}" height="${lanesBottom - stationY + 8}"/>`);
    if (!s.mission && s.names.length) {
      const label = fit(s.names.join(' · '), s.w - 4, 6);
      if (label) parts.push(`<text class="sr-ctxname" x="${s.x + s.w / 2}" y="${bracketY + 3}" text-anchor="middle">${esc(label)}</text>`);
    }
    if (i) {
      const bx = s.x - BREAK / 2;
      for (const y of [stationY - 4, axisY]) {
        parts.push(`<path class="sr-break" d="M${bx - 4},${y + 4}l4,-8M${bx},${y + 4}l4,-8"/>`);
      }
    }
  });

  parts.push(`<text class="sr-gutter-head" x="8" y="${bracketY + 3}">Missions</text>`);
  placed.forEach(({ m, s, a, b, label, cx, row }, i) => {
    const gappy = gaps[i].length > 0;
    const rep = m.ws.plan?.report || {};
    const uncovered = new Set(rep.uncovered_targets || []);
    const key = `ms:${m.ws.watch.id}`;
    tips.set(
      key,
      `<b>${esc(m.ws.watch.name)}</b><br>${mhz(m.span.lo)}–${mhz(m.span.hi)} MHz · ${(m.ws.watch.spec.targets || []).length} targets` +
        `<br>plan ${esc(m.ws.plan?.status || '—')} · continuous ${Math.round(rep.continuous_pct || 0)}% · duty ${Math.round((rep.scan_duty_cycle || 0) * 100)}%` +
        (uncovered.size ? `<br>${uncovered.size} uncovered target${uncovered.size === 1 ? '' : 's'}` : '') +
        (gappy ? '<br>part of the span has no window' : '')
    );
    parts.push(`<g class="sr-mission${gappy ? ' gappy' : ''}" data-tip="${key}">`);
    parts.push(`<rect class="sr-hit" x="${a - 2}" y="${bracketY - 12}" width="${b - a + 4}" height="18"/>`);
    if (label) parts.push(`<text class="sr-mname" x="${cx}" y="${namesTop + row * NAME_ROW + 9}" text-anchor="middle">${esc(label)}</text>`);
    parts.push(`<path class="sr-bracket" d="M${a},${bracketY + 5}V${bracketY}H${b}V${bracketY + 5}"/>`);
    (m.ws.watch.spec.targets || []).forEach((t, ti) => {
      const tx = pxIn(s, t.freq_hz);
      const miss = uncovered.has(ti);
      parts.push(`<line class="sr-target${miss ? ' miss' : ''}" x1="${tx}" x2="${tx}" y1="${bracketY + 1}" y2="${bracketY + (miss ? 10 : 6)}"/>`);
    });
    parts.push(`</g>`);
  });

  parts.push(`<text class="sr-gutter-head" x="8" y="${stationY + 8}">Stations</text>`);
  for (const s of segs) {
    if (stationPts.some(p => p.seg === s)) parts.push(`<rect class="sr-hit" data-tip="st" x="${s.x}" y="${stationY - 3}" width="${s.w}" height="14"/>`);
  }
  for (const p of stationPts) {
    const snr = p.c.last_heard_snr_db;
    const r = snr != null ? 2 + Math.min(1, Math.max(0, snr / 30)) * 2 : 2;
    const cls = `sr-st${p.c.verified_at ? '' : ' open'}${p.lit ? ' lit' : ''}`;
    parts.push(`<circle class="${cls}" cx="${p.x}" cy="${stationY + 4}" r="${r.toFixed(2)}"/>`);
  }
  tips.set('st', sx => {
    const near = stationPts.filter(p => Math.abs(p.x - sx) <= 3).sort((a, b) => a.c.freq_hz - b.c.freq_hz);
    return near.length ? stationTipHtml(near) : '';
  });

  const laneY = new Map();
  rx.forEach(({ r, current, ghosts, ws }, i) => {
    const y = lanesTop + i * LANE_H;
    laneY.set(r.receiver_id, { y, current, ghosts });
    const down = !r.connected || r.state === 'faulted';
    const hop = ghosts.length > 1;
    const dwell = r.assignment?.dwell_fraction;
    const mode = hop ? `hop ${ghosts.length}×${Math.round((dwell || 0) * 100)}%` : r.assignment?.mode === 'continuous' ? 'continuous' : '';
    const sub = [down ? (r.connected ? 'faulted' : 'offline') : r.state, mode].filter(Boolean).join(' · ');
    parts.push(`<line class="sr-lane-rule" x1="0" x2="${W}" y1="${y + LANE_H}" y2="${y + LANE_H}"/>`);
    parts.push(`<text class="sr-lane-id${down ? ' down' : ''}" x="8" y="${y + 15}">${esc(fit(r.receiver_id, GUTTER - 14, 6.6))}</text>`);
    parts.push(`<text class="sr-lane-sub" x="8" y="${y + 28}">${esc(sub)}</text>`);

    for (const g of ghosts) {
      const s = segOf(g.center);
      const a = pxIn(s, g.lo);
      const b = pxIn(s, g.hi);
      const key = `gh:${r.receiver_id}:${g.center}`;
      tips.set(key, `<b>${esc(r.receiver_id)}</b> hop window<br>${mhz(g.center)} MHz · dwell ${Math.round((dwell || 0) * 100)}%<br>${esc(ws?.watch.name || 'no mission')}`);
      parts.push(`<rect class="sr-ghost" data-tip="${key}" x="${a}" y="${y + 6}" width="${b - a}" height="${LANE_H - 12}"/>`);
    }

    if (!current) return;
    const s = segOf(current.center);
    const a = pxIn(s, current.lo);
    const b = pxIn(s, current.hi);
    const c = pxIn(s, current.center);
    const notch = Math.max(2, ((Number(r.dc_notch_hz) || 0) / (s.hi - s.lo)) * s.w);
    const cls = `sr-bar${isHold(r) ? ' hold' : ''}`;
    const key = `rx:${r.receiver_id}`;
    tips.set(
      key,
      `<b>${esc(r.receiver_id)}</b> · ${esc(r.state)}${r.status?.hold_id ? ' (hold)' : ''}` +
        `<br>${mhz(current.center)} MHz · ${mhz(current.lo, 2)}–${mhz(current.hi, 2)}` +
        `<br>${esc(ws?.watch.name || 'no mission')}` +
        (r.assignment ? `<br>${esc(r.assignment.mode)} · dwell ${Math.round((dwell || 0) * 100)}%` : '')
    );
    parts.push(`<g class="${cls}" data-tip="${key}">`);
    parts.push(`<rect x="${a}" y="${y + 4}" width="${Math.max(0, c - notch / 2 - a)}" height="${LANE_H - 8}"/>`);
    parts.push(`<rect x="${c + notch / 2}" y="${y + 4}" width="${Math.max(0, b - c - notch / 2)}" height="${LANE_H - 8}"/>`);
    parts.push(`</g>`);
    for (const t of ws?.watch.spec.targets || []) {
      if (t.freq_hz < current.lo || t.freq_hz > current.hi) continue;
      const tx = pxIn(s, t.freq_hz);
      parts.push(`<line class="sr-tap" x1="${tx}" x2="${tx}" y1="${y + 9}" y2="${y + LANE_H - 9}"/>`);
    }
  });
  parts.push(`<g id="sr-heard"></g>`);

  parts.push(`<text class="sr-gutter-head" x="8" y="${covY + 10}">Coverage</text>`);
  for (const span of union(stations)) {
    const s = segOf((span.lo + span.hi) / 2);
    const a = pxIn(s, span.lo);
    const b = Math.max(pxIn(s, span.hi), a + 1);
    parts.push(`<rect class="sr-cov-gap ctx" x="${a}" y="${covY}" width="${b - a}" height="12"/>`);
    for (const [list, cls] of [[timeShared, 'sr-cov-hop'], [parked, 'sr-cov-on']]) {
      for (const w of list) {
        if (w.hi <= span.lo || w.lo >= span.hi) continue;
        const wa = pxIn(s, Math.max(w.lo, span.lo));
        const wb = pxIn(s, Math.min(w.hi, span.hi));
        parts.push(`<rect class="${cls}" x="${wa}" y="${covY}" width="${wb - wa}" height="12"/>`);
      }
    }
  }
  missions.forEach(m => {
    const s = segOf((m.span.lo + m.span.hi) / 2);
    const a = pxIn(s, m.span.lo);
    const b = Math.max(pxIn(s, m.span.hi), a + 3);
    parts.push(`<rect class="sr-cov-gap" x="${a}" y="${covY}" width="${b - a}" height="12"/>`);
    for (const [list, cls] of [[timeShared, 'sr-cov-hop'], [parked, 'sr-cov-on']]) {
      for (const w of list) {
        if (w.hi <= m.span.lo || w.lo >= m.span.hi) continue;
        const wa = pxIn(s, Math.max(w.lo, m.span.lo));
        const wb = pxIn(s, Math.min(w.hi, m.span.hi));
        parts.push(`<rect class="${cls}" x="${wa}" y="${covY}" width="${wb - wa}" height="12"/>`);
      }
    }
  });

  parts.push(`<text class="sr-gutter-head" x="8" y="${axisY + 13}">MHz / band</text>`);
  segs.forEach(s => {
    const span = s.hi - s.lo;
    const d = span < 500_000 ? 3 : span < 5e6 ? 2 : 1;
    parts.push(`<line class="sr-axis" x1="${s.x}" x2="${s.x + s.w}" y1="${axisY}" y2="${axisY}"/>`);
    if (s.w >= 90) {
      parts.push(`<text class="sr-freq" x="${s.x}" y="${axisY + 13}">${mhz(s.lo, d)}</text>`);
      parts.push(`<text class="sr-freq" x="${s.x + s.w}" y="${axisY + 13}" text-anchor="end">${mhz(s.hi, d)}</text>`);
    } else {
      parts.push(`<text class="sr-freq" x="${s.x + s.w / 2}" y="${axisY + 13}" text-anchor="middle">${mhz((s.lo + s.hi) / 2, d)}</text>`);
    }
    const bands = BANDPLAN.filter(b => b.kind === 'band' && b.hi > s.lo && b.lo < s.hi)
      .map(b => ({ b, a: pxIn(s, b.lo), z: pxIn(s, b.hi) }))
      .sort((p, q) => q.z - q.a - (p.z - p.a));
    for (const { b, a, z } of bands) {
      parts.push(`<rect class="sr-band" x="${a}" y="${axisY + 19}" width="${Math.max(2, z - a)}" height="4" fill="${SERVICE_COLORS[b.service] || SERVICE_COLORS.FCC}"><title>${esc(b.label)}</title></rect>`);
    }
    if (bands.length) {
      const { b, a, z } = bands[0];
      const label = fit(b.label, Math.max(z - a, s.w * 0.6), 6);
      if (label) parts.push(`<text class="sr-band-name" x="${Math.min(s.x + s.w - (label.length * 6) / 2, Math.max(s.x + (label.length * 6) / 2, (a + z) / 2))}" y="${axisY + 36}" text-anchor="middle">${esc(label)}</text>`);
    }
  });

  host.innerHTML =
    `<div class="sr-scroll"><svg class="sr-svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" role="img" aria-label="Receivers placed on the spectrum by tuned frequency">${parts.join('')}</svg></div>` +
    `<div class="sr-tip" hidden></div>`;
  layout = { segOf, pxIn, laneY };

  const scroller = host.querySelector('.sr-scroll');
  scroller.scrollLeft = scrollX;
  scroller.addEventListener('scroll', () => { scrollX = scroller.scrollLeft; });
  const svg = host.querySelector('svg');
  const tip = host.querySelector('.sr-tip');
  const hide = () => {
    tip.hidden = true;
    tipKey = null;
  };
  const show = (key, ev) => {
    const entry = tips.get(key);
    const sx = ev.clientX - svg.getBoundingClientRect().left;
    const html = typeof entry === 'function' ? entry(sx) : entry;
    if (!html) return hide();
    tipKey = key;
    tipSvgX = sx;
    tip.innerHTML = html;
    tip.hidden = false;
    const hr = host.getBoundingClientRect();
    const tx = Math.min(ev.clientX - hr.left + 12, hr.width - tip.offsetWidth - 4);
    tip.style.left = `${Math.max(4, tx)}px`;
    tip.style.top = `${Math.max(4, Math.min(ev.clientY - hr.top + 14, hr.height - tip.offsetHeight - 4))}px`;
  };
  svg.addEventListener('pointermove', ev => {
    const t = ev.target.closest('[data-tip]');
    if (t) show(t.dataset.tip, ev);
    else hide();
  });
  svg.addEventListener('pointerleave', ev => {
    if (ev.pointerType === 'mouse') hide();
  });
  if (tipKey && tips.has(tipKey)) {
    const t = [...svg.querySelectorAll(`[data-tip="${CSS.escape(tipKey)}"]`)].map(e => e.getBoundingClientRect());
    const left = svg.getBoundingClientRect().left;
    const tr = t.find(r => tipSvgX >= r.left - left && tipSvgX <= r.right - left) || t[0];
    if (tr) show(tipKey, { clientX: left + tipSvgX, clientY: tr.bottom - 6 });
  }
  paintHeard();
}

function paintHeard() {
  const g = host?.isConnected && state.mode === MODE_FLEET ? host.querySelector('#sr-heard') : null;
  if (!g || !layout) {
    clearInterval(heardTimer);
    heardTimer = null;
    return;
  }
  const now = Date.now();
  const lines = [];
  for (const s of state.sightings || []) {
    const age = now - Date.parse(s.last_seen_at);
    const lane = layout.laneY.get(s.receiver_id);
    const seg = lane && layout.segOf(s.freq_hz);
    if (!seg || !(age >= 0 && age < HEARD_MS)) continue;
    const x = layout.pxIn(seg, s.freq_hz);
    const op = (1 - age / HEARD_MS).toFixed(2);
    lines.push(`<line class="sr-heard" x1="${x}" x2="${x}" y1="${lane.y + 3}" y2="${lane.y + LANE_H - 3}" opacity="${op}"/>`);
  }
  g.innerHTML = lines.join('');
  if (lines.length && !heardTimer) heardTimer = setInterval(paintHeard, 1000);
  if (!lines.length && heardTimer) {
    clearInterval(heardTimer);
    heardTimer = null;
  }
}
