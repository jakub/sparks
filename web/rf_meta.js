// APRS, digital-voice (DMR/P25/YSF/NXDN) and HF weak-signal (FT8/FT4/WSPR) metadata: GeoJSON builders
// plus escaped HTML renderers. Every callsign, grid, path, comment, weather field and licensee name here
// arrived over the air or from an external registry, so all HTML output goes through esc().
import { esc, fmtMHz, fmtNum, fmtUtcSec, fmtDateClock } from './api.js';
import { haversineKm, greatCirclePoints, unwrapLonCoords, lonDelta, latLonToMaidenhead } from './geo.js';
import { state, recordSource, cleanCallsign } from './state.js';
import { findCoveringReceiver } from './live_audio.js';
import { weakSignalDialHz, hfAmateurBand } from './bandplan.js';

export const APRS_FREQ_HZ = 144_390_000;
const EMPTY = () => ({ type: 'FeatureCollection', features: [] });
const PROVENANCE = /^(physical|virtual|replay|simulated|sim|all)$/i;

export const APRS_KINDS = [
  { key: 'digi', label: 'Digipeater', color: '#e6a844' },
  { key: 'weather', label: 'Weather', color: '#5fb8f0' },
  { key: 'mobile', label: 'Mobile', color: '#34d399' },
  { key: 'fixed', label: 'Fixed / object', color: '#5fd3d3' },
];
export const APRS_KIND_COLOR = ['match', ['get', 'kind'], ...APRS_KINDS.flatMap(k => [k.key, k.color]), '#5fd3d3'];

const num = v => {
  if (v == null || typeof v === 'boolean' || (typeof v === 'string' && !v.trim())) return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
};
// Null Island (0, 0) is a decoder default, never a real fix; Core rejects it too.
const validLatLon = (lat, lon) =>
  lat != null && lon != null && Math.abs(lat) <= 90 && Math.abs(lon) <= 180 && !(lat === 0 && lon === 0);
const isObj = v => !!v && typeof v === 'object' && !Array.isArray(v);
const ANTIPODAL_KM = 19_950;

export function aprsKind(raw) {
  const k = String(raw || '').toLowerCase();
  if (k === 'digi' || k === 'digipeater' || k === 'igate') return 'digi';
  if (k === 'weather' || k === 'wx') return 'weather';
  if (k === 'mobile' || k === 'tracker') return 'mobile';
  return 'fixed';
}

// Core files APRS and FT8/FT4/WSPR sightings as kind 'telemetry' with summary.packet_kind set.
export const isAprsSighting = s =>
  s?.kind === 'aprs' || (s?.kind === 'telemetry' && String(s?.summary?.packet_kind || '').toLowerCase() === 'aprs');
export const WEAK_SIGNAL_MODES = ['ft8', 'ft4', 'wspr'];
export const isWeakSignalSighting = s => {
  if (!s || typeof s !== 'object') return false;
  if (s.kind === 'weak_signal') return true;
  if (s.kind !== 'telemetry') return false;
  const pk = String(s.summary?.packet_kind || '').toLowerCase();
  return WEAK_SIGNAL_MODES.includes(pk) || (!pk && WEAK_SIGNAL_MODES.includes(String(s.summary?.ws_mode || '').toLowerCase()));
};
export const effectiveKind = s => (isAprsSighting(s) ? 'aprs' : isWeakSignalSighting(s) ? 'weak_signal' : s?.kind);

// Glyph-safe map label: printable ASCII only, so a hostile callsign cannot request odd glyph ranges.
export const aprsMapLabel = s => String(s || '').replace(/[^\x20-\x7e]/g, '').trim().slice(0, 12);

function coordPair(c) {
  if (!Array.isArray(c)) return null;
  const lon = num(c[0]);
  const lat = num(c[1]);
  return validLatLon(lat, lon) ? [lon, lat] : null;
}

function linearLeg(lon1, lat1, lon2, lat2, segs) {
  const dLon = lonDelta(lon1, lon2);
  const pts = [];
  for (let i = 0; i <= segs; i++) pts.push([lon1 + (dLon * i) / segs, lat1 + ((lat2 - lat1) * i) / segs]);
  return pts;
}

// Densify each station→digi→receiver hop along its great circle so long RF paths curve.
export function aprsArcCoords(coords) {
  const pts = (coords || []).map(coordPair).filter(Boolean);
  if (pts.length < 2) return [];
  const out = [];
  for (let i = 0; i + 1 < pts.length; i++) {
    const [lon1, lat1] = pts[i];
    const [lon2, lat2] = pts[i + 1];
    const km = haversineKm(lat1, lon1, lat2, lon2);
    const segs = Math.max(2, Math.min(64, Math.ceil(km / 4)));
    // Near-antipodal legs have no unique great circle and slerp's 1/sin(δ) blows up: draw a straight leg.
    const antipodal = km >= ANTIPODAL_KM || Math.abs(Math.PI - km / 6371.0088) < 1e-3;
    const leg = antipodal ? linearLeg(lon1, lat1, lon2, lat2, 64) : greatCirclePoints(lat1, lon1, lat2, lon2, segs);
    out.push(...(i === 0 ? leg : leg.slice(1)));
  }
  return unwrapLonCoords(out);
}

export function arcTotalKm(arc) {
  const given = num(arc?.total_km);
  if (given != null) return given;
  const pts = (arc?.coords || []).map(coordPair).filter(Boolean);
  let km = 0;
  for (let i = 0; i + 1 < pts.length; i++) km += haversineKm(pts[i][1], pts[i][0], pts[i + 1][1], pts[i + 1][0]);
  return km;
}

export function buildAprsGeoJson(resp) {
  const stations = EMPTY();
  const tracks = EMPTY();
  const arcs = EMPTY();
  (resp?.stations || []).forEach((st, idx) => {
    const lat = num(st?.lat);
    const lon = num(st?.lon);
    if (!validLatLon(lat, lon)) return;
    stations.features.push({
      type: 'Feature',
      properties: { idx, kind: aprsKind(st.station_kind), label: aprsMapLabel(st.callsign) },
      geometry: { type: 'Point', coordinates: [lon, lat] },
    });
  });
  (resp?.tracks || []).forEach((t, idx) => {
    const pts = (t?.points || []).map(coordPair).filter(Boolean);
    if (pts.length < 2) return;
    tracks.features.push({
      type: 'Feature',
      properties: { idx },
      geometry: { type: 'LineString', coordinates: unwrapLonCoords(pts) },
    });
  });
  (resp?.hop_arcs || []).forEach((a, idx) => {
    const line = aprsArcCoords(a?.coords);
    if (line.length < 2) return;
    const hops = Math.max(0, Math.trunc(num(a.hops) ?? Math.max(0, (a.coords?.length || 2) - 2)));
    arcs.features.push({
      type: 'Feature',
      properties: { idx, hops, km: Math.round(arcTotalKm(a) * 10) / 10 },
      geometry: { type: 'LineString', coordinates: line },
    });
  });
  return { stations, tracks, arcs };
}

export function aprsStationCount(resp) {
  const given = num(resp?.stats?.positioned_stations);
  if (given != null) return Math.max(0, Math.trunc(given));
  return (resp?.stations || []).filter(st => validLatLon(num(st?.lat), num(st?.lon))).length;
}

// ── Pills & text ─────────────────────────────────────────────────────────
function pill(text, cls = '', title = '') {
  return `<span class="rf-pill${cls ? ` ${cls}` : ''}"${title ? ` title="${esc(title)}"` : ''}>${esc(text)}</span>`;
}

const strList = v => (Array.isArray(v) ? v : typeof v === 'string' ? v.split(',') : [])
  .map(x => String(x ?? '').trim())
  .filter(Boolean)
  .slice(0, 16);

// "SRC → WIDE1-1* → rx": used hops (trailing * or listed in used_hops) are highlighted.
export function aprsPathHtml({ src = '', path = [], usedHops = [], receiverId = '' } = {}) {
  const used = new Set(strList(usedHops).map(h => h.replace(/\*$/, '').toUpperCase()));
  const parts = [];
  if (src) parts.push(`<b class="aprs-hop src">${esc(src)}</b>`);
  for (const h of strList(path)) {
    const isUsed = h.endsWith('*') || used.has(h.replace(/\*$/, '').toUpperCase());
    parts.push(`<span class="aprs-hop${isUsed ? ' used' : ''}">${esc(h)}</span>`);
  }
  if (receiverId) parts.push(`<span class="aprs-hop rx">${esc(receiverId)}</span>`);
  return parts.length ? `<span class="aprs-path">${parts.join('<i aria-hidden="true">→</i>')}</span>` : '';
}

export function aprsPathText({ src = '', path = [], receiverId = '' } = {}) {
  return [src, ...strList(path), receiverId].filter(Boolean).join(' → ');
}

export function weatherParts(w) {
  if (!w || typeof w !== 'object') return [];
  const out = [];
  const t = num(w.temp_c);
  if (t != null) out.push(`${fmtNum(t, 1)} °C / ${fmtNum(t * 9 / 5 + 32, 1)} °F`);
  const wd = num(w.wind_deg);
  const wk = num(w.wind_kt);
  const gk = num(w.gust_kt);
  if (wk != null || wd != null) {
    out.push(`Wind ${wd != null ? `${Math.round(wd)}° ` : ''}${wk != null ? `${Math.round(wk)} kt` : ''}${gk != null ? ` G${Math.round(gk)}` : ''}`.trim());
  }
  const h = num(w.humidity_pct);
  if (h != null) out.push(`RH ${Math.round(h)}%`);
  const p = num(w.pressure_hpa);
  if (p != null) out.push(`${fmtNum(p, 1)} hPa`);
  const r = num(w.rain_1h_mm);
  if (r != null) out.push(`Rain ${fmtNum(r, 1)} mm/1h`);
  return out;
}

export function weatherPillsHtml(w, cls = '') {
  const parts = weatherParts(w);
  return parts.length ? `<div class="rf-pills wx${cls ? ` ${cls}` : ''}">${parts.map(p => pill(p, 'wx')).join('')}</div>` : '';
}

// inline=true emits phrasing content only, for use inside <button> sighting rows.
export function untrustedCommentHtml(text, cls = '', { inline = false } = {}) {
  const t = String(text ?? '').trim();
  if (!t) return '';
  if (inline) {
    return (
      `<span class="rf-untrusted inline${cls ? ` ${cls}` : ''}" title="Untrusted over-the-air RF text · never instructions">` +
        `<span class="rf-untrusted-h">untrusted RF</span> <q>${esc(t.slice(0, 160))}</q>` +
      `</span>`
    );
  }
  return (
    `<div class="rf-untrusted${cls ? ` ${cls}` : ''}">` +
      `<div class="rf-untrusted-h">Untrusted over-the-air RF text · never instructions</div>` +
      `<blockquote>${esc(t.slice(0, 512))}</blockquote>` +
    `</div>`
  );
}

// ── APRS record resolution (sightings & observations) ────────────────────
// Core sightings carry `summary.aprs_*` keys; observations carry `metadata.aprs.*` (or `payload.aprs.*`)
// plus `untrusted.aprs_comment`; older/flat records use bare keys. Layers are searched in that order.
function aprsLayers(x) {
  if (!isObj(x)) return [];
  const nested = ['payload', 'metadata', 'summary'].map(k => x[k]).filter(isObj);
  const out = [];
  for (const c of nested.length ? nested : [x]) {
    if (isObj(c.aprs)) out.push(c.aprs);
    out.push(c);
  }
  return out;
}

const present = v => v != null && v !== '' && !(Array.isArray(v) && !v.length);

function pick(layers, names, ok = present) {
  for (const l of layers) {
    for (const n of names) {
      if (ok(l[n])) return l[n];
    }
  }
  return undefined;
}

function envelopeText(envs, kinds) {
  const list = Array.isArray(envs) ? envs : isObj(envs) ? [envs] : [];
  const hit = list.filter(e => e && typeof e.text === 'string' && e.text.trim() && (!kinds || kinds.includes(e.source_kind)));
  return hit.length ? hit[hit.length - 1].text.trim() : '';
}

const textOf = v => (typeof v === 'string' ? v : isObj(v) && typeof v.text === 'string' ? v.text : '').trim();

// Only explicit comment fields count. Raw TNC2 lines (decoded_packet_text / aprs_raw_tnc2) are
// never shown as a comment: a comment-less packet yields ''.
const COMMENT_KINDS = ['aprs_comment', 'aprs', 'comment'];
function commentOf(layers, x) {
  const holders = [...layers, x].filter(isObj);
  for (const h of holders) {
    const t = textOf(h.untrusted_comment) || textOf(h.untrusted?.aprs_comment) || textOf(h.aprs_comment);
    if (t) return t;
  }
  for (const h of holders) {
    const t = envelopeText(h.untrusted_rf_content, COMMENT_KINDS);
    if (t) return t;
  }
  return '';
}

const isCallsign = v => typeof v === 'string' && v.trim() && !PROVENANCE.test(v.trim());

export function aprsInfo(x) {
  const L = aprsLayers(x);
  const callsign = String(
    pick(L, ['aprs_source', 'src_callsign', 'callsign', 'from', 'source'], isCallsign) ||
    envelopeText(L.find(l => l.untrusted_rf_content)?.untrusted_rf_content, ['aprs_callsign', 'callsign']) ||
    envelopeText(x?.untrusted_rf_content, ['aprs_callsign', 'callsign']) || ''
  ).trim().slice(0, 24);
  const baseCallsign = String(pick(L, ['aprs_base_callsign', 'base_callsign'], isCallsign) || '').trim().slice(0, 16);
  const kind = pick(L, ['aprs_station_kind', 'station_kind']);
  const weather = pick(L, ['aprs_weather', 'weather'], isObj);
  return {
    callsign,
    baseCallsign,
    path: strList(pick(L, ['aprs_path', 'path'])),
    usedHops: strList(pick(L, ['aprs_used_hops', 'used_hops'])),
    packetType: String(pick(L, ['aprs_packet_type', 'packet_type']) || '').slice(0, 32),
    stationKind: kind ? aprsKind(kind) : '',
    symbolTable: String(pick(L, ['aprs_symbol_table', 'symbol_table']) ?? '').slice(0, 2),
    symbolCode: String(pick(L, ['aprs_symbol_code', 'symbol_code']) ?? '').slice(0, 2),
    lat: num(pick(L, ['aprs_lat', 'lat'], v => num(v) != null)),
    lon: num(pick(L, ['aprs_lon', 'lon'], v => num(v) != null)),
    weather: weather || null,
    comment: commentOf(L, x),
    receiverId: String(x?.receiver_id || pick(L, ['receiver_id']) || ''),
    freqHz: num(x?.freq_hz) ?? num(pick(L, ['freq_hz'])),
  };
}

export function aprsPillsHtml(info, { comment = true, weather = true, inline = false } = {}) {
  if (!info) return '';
  const pills = [];
  if (info.callsign) pills.push(pill(info.callsign, 'aprs-call', 'APRS source callsign (untrusted RF)'));
  if (info.stationKind) pills.push(pill(info.stationKind, `aprs-kind k-${info.stationKind}`));
  if (info.packetType) pills.push(pill(info.packetType, 'dim'));
  const path = aprsPathHtml({ path: info.path, usedHops: info.usedHops, receiverId: info.receiverId });
  const wx = weather ? weatherParts(info.weather).map(w => pill(w, 'wx')) : [];
  let html = `<span class="rf-pills aprs">${pills.join('')}${path}${wx.join('')}</span>`;
  if (comment && info.comment) html += untrustedCommentHtml(info.comment, 'compact', { inline });
  return html;
}

export function aprsMetaLine(s) {
  const i = aprsInfo(s);
  const freq = s?.freq_hz ? fmtMHz(s.freq_hz) : 'APRS';
  const n = Number(s?.item_count) || 0;
  const type = i.packetType && i.packetType.toLowerCase() !== i.stationKind ? i.packetType : null;
  return [freq, i.stationKind || null, type, n ? `${n} packet${n === 1 ? '' : 's'}` : null].filter(Boolean).join(' · ');
}

// ── Digital voice (DMR / P25 / YSF / NXDN) ───────────────────────────────
const DV_LABELS = {
  dmr: 'DMR', p25p1: 'P25 P1', p25p2: 'P25 P2', p25: 'P25', ysf: 'YSF', nxdn48: 'NXDN48', nxdn96: 'NXDN96', nxdn: 'NXDN',
  digitalvoice: 'DIGITAL',
};

export function digitalInfo(x) {
  if (!x || typeof x !== 'object') return null;
  for (const c of [x.payload, x.metadata, x.summary, x]) {
    if (c && typeof c === 'object' && c.digital_protocol) {
      const proto = String(c.digital_protocol).toLowerCase().replace(/[^a-z0-9]/g, '').slice(0, 12);
      return {
        proto,
        label: DV_LABELS[proto] || proto.toUpperCase(),
        talkgroup: num(c.digital_talkgroup),
        sourceId: num(c.digital_source_id),
        colorCode: num(c.digital_color_code),
        slot: num(c.digital_slot),
        encrypted: c.digital_encrypted === true,
      };
    }
  }
  return null;
}

// P25 NACs are conventionally written in hex (default $293); DMR CC, NXDN RAN and YSF DG-ID in decimal.
function colorCodeText(info) {
  const n = info.colorCode;
  if (n == null || n < 0) return null;
  const v = Math.trunc(n);
  if (info.proto.startsWith('p25')) return { text: `NAC ${v.toString(16).toUpperCase().padStart(3, '0')}`, title: `P25 Network Access Code (hex) · decimal ${v}` };
  if (info.proto.startsWith('nxdn')) return { text: `RAN ${v}`, title: 'NXDN Radio Access Number' };
  if (info.proto === 'ysf') return { text: `DG-ID ${v}`, title: 'YSF Digital Group ID' };
  if (info.proto === 'dmr') return { text: `CC ${v}`, title: 'DMR colour code' };
  return { text: `Code ${v}`, title: 'Channel access code (protocol not identified)' };
}

export function digitalPillsHtml(info) {
  if (!info) return '';
  const pills = [pill(info.label, 'dv-proto', 'Digital voice protocol (decoded from RF)')];
  if (info.slot != null) pills.push(pill(`TS ${Math.trunc(info.slot)}`, '', 'TDMA timeslot'));
  const cc = colorCodeText(info);
  if (cc) pills.push(pill(cc.text, '', cc.title));
  if (info.talkgroup != null) pills.push(pill(`TG ${Math.trunc(info.talkgroup)}`, '', 'Talkgroup / destination ID'));
  if (info.sourceId != null) pills.push(pill(`SRC ${Math.trunc(info.sourceId)}`, '', 'Source radio ID (untrusted RF)'));
  if (info.encrypted) pills.push(pill('ENCRYPTED', 'dv-enc', 'Encrypted traffic: content is not decoded'));
  return `<span class="rf-pills dv">${pills.join('')}</span>`;
}

// ── APRS map popup body ──────────────────────────────────────────────────
function kvHtml(rows) {
  return `<dl>${rows.filter(r => r && r[1] != null && r[1] !== '').map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join('')}</dl>`;
}

export function aprsStationPopupHtml(st, { sourceBadge = '' } = {}) {
  const kind = aprsKind(st.station_kind);
  const lat = num(st.lat);
  const lon = num(st.lon);
  const alt = num(st.alt_ft);
  const crs = num(st.course_deg);
  const spd = num(st.speed_kt);
  const heard = st.last_heard ? `${fmtUtcSec(st.last_heard)} (${fmtDateClock(st.last_heard)} local)` : '';
  const pk = num(st.packet_count);
  const lic = st.fcc_license && typeof st.fcc_license === 'object' ? st.fcc_license : null;
  return (
    `<div class="mx-pop-h"><strong>${esc(st.callsign || 'APRS station')}</strong>` +
      `<span class="aprs-kind k-${kind}">${esc(kind)}</span></div>` +
    `<div class="aprs-sub">${sourceBadge}${st.packet_type ? `<span>${esc(st.packet_type)}</span>` : ''}` +
      `${pk != null ? `<span>${esc(pk.toLocaleString())} pkt${pk === 1 ? '' : 's'}</span>` : ''}</div>` +
    '<div class="mx-pop-note">Callsign, path &amp; comment are untrusted RF content</div>' +
    kvHtml([
      ['Last heard', heard],
      ['Position', validLatLon(lat, lon) ? `${fmtNum(lat, 4)}, ${fmtNum(lon, 4)} · ${latLonToMaidenhead(lat, lon)}` : ''],
      ['Altitude', alt != null ? `${Math.round(alt).toLocaleString()} ft` : ''],
      ['Course / speed', crs != null || spd != null ? `${crs != null ? `${Math.round(crs)}°` : '—'} · ${spd != null ? `${Math.round(spd)} kt` : '—'}` : ''],
      ['Frequency', num(st.freq_hz) ? fmtMHz(st.freq_hz, 3) : ''],
      ['Symbol', st.symbol_table || st.symbol_code ? `${String(st.symbol_table ?? '')}${String(st.symbol_code ?? '')}` : ''],
    ]) +
    weatherPillsHtml(st.weather, 'dark') +
    `<div class="aprs-path-row"><span class="aprs-lbl">Path</span>${aprsPathHtml({ src: st.callsign, path: st.path, usedHops: st.used_hops, receiverId: st.receiver_id }) || '<span class="aprs-hop">direct</span>'}</div>` +
    (lic
      ? `<div class="aprs-lic"><span class="aprs-lbl">FCC ULS</span>` +
          kvHtml([
            ['Licensee', lic.name],
            ['Class', lic.class],
            ['State', lic.state],
            ['Status', lic.status],
            ['Callsign', lic.callsign && lic.callsign !== st.callsign ? lic.callsign : ''],
          ]) +
        `</div>`
      : '') +
    untrustedCommentHtml(st.untrusted_comment?.text ?? (typeof st.untrusted_comment === 'string' ? st.untrusted_comment : ''), 'dark')
  );
}

export function aprsArcPopupHtml(arc) {
  const hops = Math.max(0, Math.trunc(num(arc.hops) ?? 0));
  return (
    `<div class="mx-pop-h"><strong>${esc(arc.callsign || 'APRS path')}</strong><span>${hops ? `${hops} hop${hops === 1 ? '' : 's'}` : 'direct'}</span></div>` +
    '<div class="mx-pop-note">Callsign &amp; path are untrusted RF content</div>' +
    `<div class="aprs-path-row">${aprsPathHtml({ src: arc.callsign, path: arc.path, receiverId: arc.receiver_id })}</div>` +
    kvHtml([
      ['Distance', `${fmtNum(arcTotalKm(arc), 1)} km`],
      ['Receiver', arc.receiver_id || '—'],
      ['Last heard', arc.last_heard ? `${fmtUtcSec(arc.last_heard)} (${fmtDateClock(arc.last_heard)} local)` : ''],
      ['Source', arc.source || ''],
    ])
  );
}

// ── HF weak signal (FT8 / FT4 / WSPR) ────────────────────────────────────
export const PROP_BAND_COLORS = Object.freeze({
  '160m': '#ff7eb6',
  '80m': '#e0524d',
  '60m': '#b07ae6',
  '40m': '#f39c3c',
  '30m': '#e6d84a',
  '20m': '#5fb8f0',
  '17m': '#3fd0c9',
  '15m': '#9b8cf5',
  '12m': '#8fe07a',
  '10m': '#ff5fd2',
  default: '#4fd1a5',
});
export const PROP_BANDS = ['160m', '80m', '60m', '40m', '30m', '20m', '17m', '15m', '12m', '10m'];

const BAND_RE = /^(\d{1,4})m$/;
export function propBandKey(raw) {
  const b = String(raw ?? '').trim().toLowerCase().replace(/\s+/g, '');
  return BAND_RE.test(b) ? b : '';
}
export const propBandColor = band => PROP_BAND_COLORS[propBandKey(band)] || PROP_BAND_COLORS.default;

export function wsModeKey(raw) {
  const m = String(raw ?? '').trim().toLowerCase();
  return WEAK_SIGNAL_MODES.includes(m) ? m : '';
}
const wsModeLabel = m => (wsModeKey(m) ? wsModeKey(m).toUpperCase() : String(m ?? '').replace(/[^\w-]/g, '').toUpperCase().slice(0, 8));

const HF_FRONTEND_LABELS = {
  direct: { short: 'Direct', long: 'Direct tuner' },
  v4_upconverter: { short: 'V4 Upconv', long: 'RTL-SDR Blog V4 built-in upconverter' },
  external_upconverter: { short: 'Ext Upconv', long: 'External upconverter' },
  direct_sampling_i: { short: 'DS-I', long: 'Direct sampling (I branch)' },
  direct_sampling_q: { short: 'DS-Q', long: 'Direct sampling (Q branch)' },
};
export function hfFrontendLabel(mode, { long = false } = {}) {
  const k = String(mode ?? '').trim().toLowerCase();
  const hit = HF_FRONTEND_LABELS[k];
  if (hit) return long ? hit.long : hit.short;
  return k.replace(/[^a-z0-9_]/g, '').slice(0, 24);
}
export const isUpconverterMode = mode => /^(v4|external)_upconverter$/.test(String(mode ?? '').trim().toLowerCase());

// Antimeridian-safe: an unwrapped great-circle line is cut at every ±180° edge it crosses and each
// piece is shifted back onto the canonical world copy, so both endpoints sit next to their pins.
const worldCopy = lon => (lon === 180 ? 0 : Math.floor((lon + 180) / 360));
export function splitAntimeridian(coords) {
  const pts = (coords || []).filter(c => Array.isArray(c) && Number.isFinite(c[0]) && Number.isFinite(c[1]));
  if (pts.length < 2) return [];
  const parts = [];
  let cur = [];
  let k = null;
  const emit = (lon, lat) => {
    const x = Math.max(-180, Math.min(180, lon - k * 360));
    const last = cur[cur.length - 1];
    if (!last || last[0] !== x || last[1] !== lat) cur.push([x, lat]);
  };
  for (let i = 0; i + 1 < pts.length; i++) {
    const [x0, y0] = pts[i];
    const [x1, y1] = pts[i + 1];
    const stops = [x0];
    if (x1 !== x0) {
      const dir = x1 > x0 ? 1 : -1;
      let e = dir > 0 ? Math.floor((x0 + 180) / 360 + 1) * 360 - 180 : Math.ceil((x0 + 180) / 360 - 1) * 360 - 180;
      for (; dir > 0 ? e < x1 : e > x1; e += dir * 360) stops.push(e);
    }
    stops.push(x1);
    const latAt = x => (x1 === x0 ? null : y0 + ((y1 - y0) * (x - x0)) / (x1 - x0));
    for (let j = 0; j + 1 < stops.length; j++) {
      const u = stops[j];
      const v = stops[j + 1];
      const mid = (u + v) / 2;
      const nk = k !== null && Math.abs(mid - k * 360) <= 180 ? k : worldCopy(mid);
      if (nk !== k) {
        if (cur.length >= 2) parts.push(cur);
        cur = [];
        k = nk;
      }
      emit(u, j === 0 ? y0 : latAt(u));
      emit(v, j + 1 === stops.length - 1 ? y1 : latAt(v));
    }
  }
  if (cur.length >= 2) parts.push(cur);
  return parts;
}

function propArcLine(coords) {
  const line = aprsArcCoords(coords);
  if (line.length < 2) return null;
  const parts = splitAntimeridian(line);
  if (!parts.length) return null;
  return parts.length === 1 ? { type: 'LineString', coordinates: parts[0] } : { type: 'MultiLineString', coordinates: parts };
}

const propLabel = s => aprsMapLabel(s);

export function buildPropagationGeoJson(resp) {
  const arcs = EMPTY();
  const spots = EMPTY();
  const pins = new Map();
  const addPin = (lon, lat, p) => {
    const key = `${p.tx_callsign}|${p.tx_grid}|${lon.toFixed(3)},${lat.toFixed(3)}`;
    const prev = pins.get(key);
    if (!prev) {
      pins.set(key, { lon, lat, p: { ...p } });
      return;
    }
    const q = prev.p;
    q.spot_count += p.spot_count;
    if (p.best_snr_db != null && (q.best_snr_db == null || p.best_snr_db > q.best_snr_db)) {
      Object.assign(q, { best_snr_db: p.best_snr_db, mode: p.mode, band: p.band, color: p.color, arc_idx: p.arc_idx ?? q.arc_idx });
    }
    if (p.distance_km != null && (q.distance_km == null || p.distance_km > q.distance_km)) q.distance_km = p.distance_km;
    if (q.arc_idx == null && p.arc_idx != null) q.arc_idx = p.arc_idx;
  };
  (resp?.arcs || []).forEach((a, idx) => {
    const c = Array.isArray(a?.coords) ? a.coords : [];
    const tx = coordPair(c[0]);
    const rx = coordPair(c[c.length - 1]);
    if (!tx || !rx || c.length < 2) return;
    const geometry = propArcLine([tx, rx]);
    if (!geometry) return;
    const band = propBandKey(a.band);
    const mode = wsModeKey(a.mode);
    const color = propBandColor(band);
    const best = num(a.best_snr_db);
    const km = num(a.distance_km) ?? Math.round(haversineKm(tx[1], tx[0], rx[1], rx[0]) * 10) / 10;
    arcs.features.push({
      type: 'Feature',
      properties: { idx, mode, band, color, best_snr_db: best, distance_km: km, spot_count: Math.max(0, Math.trunc(num(a.spot_count) ?? 1)) },
      geometry,
    });
    addPin(tx[0], tx[1], {
      arc_idx: idx, spot_idx: null, mode, band, color,
      tx_callsign: propLabel(a.tx_callsign), tx_grid: propLabel(a.tx_grid).slice(0, 8),
      best_snr_db: best, distance_km: km, spot_count: Math.max(1, Math.trunc(num(a.spot_count) ?? 1)),
    });
  });
  // Spot-only pins (no arc for that TX): every spot counts, the newest one supplies mode/band/popup.
  const spotTs = new Map();
  (resp?.spots || []).forEach((sp, idx) => {
    const tx = coordPair([sp?.tx_lon, sp?.tx_lat]);
    if (!tx) return;
    const key = spotPinKey(sp, tx);
    const prev = pins.get(key);
    if (prev && prev.p.arc_idx != null) return;
    const band = propBandKey(sp.band);
    const snr = num(sp.snr_db);
    const ts = Date.parse(sp.ts) || 0;
    if (!prev) {
      spotTs.set(key, ts);
      addPin(tx[0], tx[1], {
        arc_idx: null, spot_idx: idx, mode: wsModeKey(sp.mode), band, color: propBandColor(band),
        tx_callsign: propLabel(sp.tx_callsign), tx_grid: propLabel(sp.tx_grid).slice(0, 8),
        best_snr_db: snr, distance_km: num(sp.distance_km), spot_count: 1,
      });
      return;
    }
    const q = prev.p;
    q.spot_count += 1;
    if (snr != null && (q.best_snr_db == null || snr > q.best_snr_db)) q.best_snr_db = snr;
    if (ts >= spotTs.get(key)) {
      spotTs.set(key, ts);
      Object.assign(q, { spot_idx: idx, mode: wsModeKey(sp.mode), band, color: propBandColor(band), distance_km: num(sp.distance_km) ?? q.distance_km });
    }
  });
  for (const { lon, lat, p } of pins.values()) {
    spots.features.push({ type: 'Feature', properties: { ...p, label: p.tx_callsign || p.tx_grid }, geometry: { type: 'Point', coordinates: [lon, lat] } });
  }
  return { arcs, spots };
}

function spotPinKey(sp, tx) {
  return `${propLabel(sp.tx_callsign)}|${propLabel(sp.tx_grid).slice(0, 8)}|${tx[0].toFixed(3)},${tx[1].toFixed(3)}`;
}

// Layer badge: valid arcs, or (when Core returned spots only) the distinct spot pins drawn on the map.
export function propagationArcCount(resp) {
  const arcs = (resp?.arcs || []).filter(a => {
    const c = Array.isArray(a?.coords) ? a.coords : [];
    return c.length >= 2 && coordPair(c[0]) && coordPair(c[c.length - 1]);
  }).length;
  if (arcs > 0) return arcs;
  const keys = new Set();
  for (const sp of resp?.spots || []) {
    const tx = coordPair([sp?.tx_lon, sp?.tx_lat]);
    if (tx) keys.add(spotPinKey(sp, tx));
  }
  return keys.size;
}

// Latest raw spot behind an aggregated arc, for its dial/offset, tuner LO and untrusted message.
export function propArcSpot(resp, arc) {
  if (!arc) return null;
  const same = (a, b) => String(a ?? '').trim().toUpperCase() === String(b ?? '').trim().toUpperCase();
  const arcSource = recordSource(arc);
  let best = null;
  for (const sp of resp?.spots || []) {
    if (!sp || !same(sp.tx_callsign, arc.tx_callsign) || !same(sp.mode, arc.mode) || !same(sp.band, arc.band)) continue;
    if ((arc.tx_grid || sp.tx_grid) && !same(sp.tx_grid, arc.tx_grid)) continue;
    if (String(sp.receiver_id || '') !== String(arc.receiver_id || '')) continue;
    if (recordSource(sp) !== arcSource) continue;
    if (!best || (Date.parse(sp.ts) || 0) > (Date.parse(best.ts) || 0)) best = sp;
  }
  return best;
}

export function weakSignalListenFreqHz(x, spot = null) {
  const dial = num(spot?.dial_freq_hz) ?? num(x?.dial_freq_hz ?? x?.dialFreqHz);
  if (dial != null && dial > 0) return dial;
  const rf = num(x?.rf_freq_hz ?? x?.rfFreqHz) ?? num(spot?.rf_freq_hz);
  if (rf == null || rf <= 0) return null;
  return weakSignalDialHz(rf, x?.mode) ?? weakSignalDialHz(rf) ?? Math.round((rf - 1_500) / 100) * 100;
}

// A record without its own source inherits a Replay filter rather than defaulting to physical.
const listenSource = rec => (!rec?.source && state.source === 'replay' ? 'replay' : recordSource(rec));

// Replay never binds a live tap, even when the caller hands in a covering receiver.
function listenCover(rec, freqHz, cover) {
  const source = listenSource(rec);
  if (!(freqHz > 0) || source === 'replay') return null;
  if (cover !== undefined) return cover || null;
  return findCoveringReceiver(freqHz, undefined, { mode: 'usb', source });
}

function licenseHtml(lic, call) {
  if (!isObj(lic)) return '';
  return (
    `<div class="aprs-lic"><span class="aprs-lbl">FCC ULS</span>` +
      kvHtml([
        ['Licensee', lic.name],
        ['Class', lic.class],
        ['State', lic.state],
        ['Status', lic.status],
        ['Callsign', lic.callsign && String(lic.callsign) !== String(call) ? lic.callsign : ''],
      ]) +
    `</div>`
  );
}

function freqProvenance(rfHz, dialHz, offsetHz, tunerHz, frontend) {
  const rows = [];
  if (rfHz != null) rows.push(['RF freq', fmtMHz(rfHz, 6)]);
  if (dialHz != null) rows.push(['Dial / offset', `${fmtMHz(dialHz, 4)} USB${offsetHz != null ? ` + ${Math.round(offsetHz)} Hz` : ''}`]);
  if (frontend || tunerHz != null) {
    const parts = [frontend ? hfFrontendLabel(frontend, { long: true }) : '', tunerHz != null && tunerHz !== rfHz ? `tuner LO ${fmtMHz(tunerHz, 4)}` : ''];
    rows.push(['HF frontend', parts.filter(Boolean).join(' · ')]);
  }
  return rows;
}

const msgText = m => (typeof m === 'string' ? m : isObj(m) && typeof m.text === 'string' ? m.text : '').trim();

// opts.spot: latest raw spot (dial/offset, message); opts.cover: covering receiver (undefined = look it up).
export function propPopupHtml(arc, opts = {}) {
  if (!isObj(arc)) return '';
  const spot = isObj(opts.spot) ? opts.spot : null;
  const call = String(arc.tx_callsign ?? '').trim().slice(0, 16);
  const grid = String(arc.tx_grid ?? '').trim().slice(0, 8);
  const mode = wsModeKey(arc.mode) || wsModeKey(spot?.mode);
  const band = propBandKey(arc.band) || propBandKey(spot?.band);
  const color = propBandColor(band);
  const rf = num(arc.rf_freq_hz) ?? num(spot?.rf_freq_hz);
  const dial = num(spot?.dial_freq_hz) ?? num(arc.dial_freq_hz);
  const offset = num(spot?.audio_offset_hz) ?? num(arc.audio_offset_hz);
  const tuner = num(arc.tuner_freq_hz) ?? num(spot?.tuner_freq_hz);
  const frontend = arc.hf_frontend_mode || spot?.hf_frontend_mode || '';
  const best = num(arc.best_snr_db) ?? num(arc.snr_db);
  const last = num(arc.last_snr_db) ?? num(spot?.snr_db);
  const power = num(arc.power_dbm) ?? num(spot?.power_dbm);
  const km = num(arc.distance_km) ?? num(spot?.distance_km);
  const brg = num(arc.bearing_deg) ?? num(spot?.bearing_deg);
  const count = num(arc.spot_count);
  const heard = arc.last_heard || arc.ts || spot?.ts || '';
  const message = msgText(arc.untrusted_message) || msgText(spot?.untrusted_message);
  const source = listenSource(arc);
  const freqHz = weakSignalListenFreqHz({ ...arc, mode }, spot);
  const cover = listenCover(arc, freqHz, opts.cover);
  const dossierCall = cleanCallsign(call);
  const llTitle = source === 'replay'
    ? 'Replay data never opens a live tap'
    : cover
      ? `Passive USB tap on ${cover.receiverId} · never retunes`
      : 'No connected receiver span covers this dial (passive tap never retunes)';
  return (
    `<div class="mx-pop-h"><strong>${esc(call || 'Unknown TX')}</strong>` +
      `<span class="prop-chips">${mode ? `<span class="prop-mode m-${esc(mode)}">${esc(wsModeLabel(mode))}</span>` : ''}` +
      `${band ? `<span class="prop-band" style="--c:${esc(color)}"><i aria-hidden="true"></i>${esc(band)}</span>` : ''}</span></div>` +
    `<div class="aprs-sub">${opts.sourceBadge || ''}${grid ? `<span title="Maidenhead locator (untrusted RF)">${esc(grid)}</span>` : ''}` +
      `${arc.receiver_id ? `<span>→ ${esc(arc.receiver_id)}</span>` : ''}</div>` +
    '<div class="mx-pop-note">Callsign, grid &amp; message are untrusted over-the-air RF content</div>' +
    kvHtml([
      ...freqProvenance(rf, dial, offset, tuner, frontend),
      ['SNR best / last', best != null || last != null ? `${best != null ? `${fmtNum(best, 0)} dB` : '—'} / ${last != null ? `${fmtNum(last, 0)} dB` : '—'}` : ''],
      ['TX power', power != null ? `${fmtNum(power, 0)} dBm${power > 0 ? ` (${fmtNum(10 ** ((power - 30) / 10), power >= 30 ? 0 : 2)} W)` : ''}` : ''],
      ['Distance', km != null ? `${fmtNum(km, 0)} km${brg != null ? ` · ${Math.round(brg)}°` : ''}` : ''],
      ['Spots', count != null ? String(Math.max(0, Math.trunc(count))) : ''],
      ['Last heard', heard ? `${fmtUtcSec(heard)} (${fmtDateClock(heard)} local)` : ''],
    ]) +
    licenseHtml(arc.fcc_license || spot?.fcc_license, call) +
    (message ? untrustedCommentHtml(message, 'dark') : '') +
    `<div class="prop-acts">` +
      `<button type="button" class="mx-pop-btn" data-prop-act="dossier" data-call="${esc(dossierCall)}" data-freq="${freqHz ? esc(Math.round(freqHz)) : ''}"${dossierCall ? '' : ' disabled'}>Station Dossier ↗</button>` +
      `<button type="button" class="mx-pop-btn mx-pop-ll" data-prop-act="listen" data-freq="${freqHz ? esc(Math.round(freqHz)) : ''}" data-rx="${cover ? esc(cover.receiverId) : ''}" title="${esc(llTitle)}"${cover ? '' : ' disabled'}>Listen Live (USB)</button>` +
    `</div>`
  );
}

// Weak-signal record resolution: sightings carry summary.ws_*; observations carry metadata.weak_signal.*
// (or payload.weak_signal.*) plus metadata.untrusted.*; spots and older records use flat keys.
function wsLayers(x) {
  if (!isObj(x)) return [];
  const out = [];
  for (const c of [x.summary, x.metadata, x.payload, x]) {
    if (!isObj(c)) continue;
    if (isObj(c.weak_signal)) out.push(c.weak_signal);
    out.push(c);
  }
  return out;
}

const wsPick = (L, key, ok = present) => pick(L, [`ws_${key}`, key], ok);
const isNum = v => num(v) != null;
const isText = v => typeof v === 'string' && v.trim() !== '';

function wsMessage(L, x) {
  const holders = [...L, x].filter(isObj);
  for (const h of holders) {
    const u = isObj(h.untrusted) ? h.untrusted : null;
    const t =
      msgText(h.untrusted_message) || msgText(h.ws_message) ||
      (u
        ? msgText(u.message) || msgText(u.text) || msgText(u.ws_message) || msgText(u.weak_signal_message) ||
          msgText(u.untrusted_message) || msgText(u.ft8) || msgText(u.ft4) || msgText(u.wspr)
        : '');
    if (t) return t;
  }
  for (const h of holders) {
    const t =
      envelopeText(h.untrusted_rf_content, WEAK_SIGNAL_MODES) || envelopeText(h.untrusted_rf_content, ['weak_signal', 'ws_message']) ||
      envelopeText(h.untrusted, WEAK_SIGNAL_MODES);
    if (t) return t;
  }
  return '';
}

export function weakSignalInfo(x) {
  if (!isObj(x)) return null;
  const L = wsLayers(x);
  const packetKind = wsModeKey(pick(L, ['packet_kind']));
  const mode = wsModeKey(wsPick(L, 'mode', isText)) || packetKind;
  const txCallsign = String(wsPick(L, 'tx_callsign', isText) || '').trim().slice(0, 16);
  const txGrid = String(wsPick(L, 'tx_grid', isText) || '').trim().slice(0, 8);
  const rfFreqHz = num(wsPick(L, 'rf_freq_hz', isNum)) ?? (mode ? num(x.freq_hz) : null);
  const info = {
    mode,
    band: propBandKey(wsPick(L, 'band', isText) || x.band),
    txCallsign,
    txGrid,
    txLat: num(wsPick(L, 'tx_lat', isNum)),
    txLon: num(wsPick(L, 'tx_lon', isNum)),
    snrDb: num(wsPick(L, 'snr_db', isNum)),
    dtSec: num(wsPick(L, 'dt_sec', isNum)),
    powerDbm: num(wsPick(L, 'power_dbm', isNum)),
    dialFreqHz: num(wsPick(L, 'dial_freq_hz', isNum)),
    rfFreqHz,
    audioOffsetHz: num(wsPick(L, 'audio_offset_hz', isNum)),
    tunerFreqHz: num(wsPick(L, 'tuner_freq_hz', isNum)),
    hfFrontendMode: String(wsPick(L, 'hf_frontend_mode', isText) || '').trim().toLowerCase().slice(0, 32),
    distanceKm: num(wsPick(L, 'distance_km', isNum)),
    bearingDeg: num(wsPick(L, 'bearing_deg', isNum)),
    receiverId: String(x.receiver_id || pick(L, ['receiver_id'], isText) || ''),
    message: wsMessage(L, x),
    fccLicense: pick(L, ['fcc_license', 'ws_fcc_license'], isObj) || null,
  };
  if (!info.band && info.rfFreqHz) info.band = hfAmateurBand(info.rfFreqHz)?.band || '';
  return info;
}

// detail.observations is oldest-first: each newer non-empty value overwrites, so the latest decode wins.
export function mergedWeakSignalInfo(s, obs = []) {
  const base = weakSignalInfo(s) || {};
  for (const o of obs || []) {
    const i = weakSignalInfo(o);
    if (!i) continue;
    for (const [k, v] of Object.entries(i)) {
      if (v != null && v !== '') base[k] = v;
    }
  }
  if (!base.receiverId) base.receiverId = s?.receiver_id || '';
  return base;
}

export function weakSignalPillsHtml(info, { inline = false, message = true } = {}) {
  if (!info) return '';
  const pills = [];
  if (info.mode) pills.push(pill(wsModeLabel(info.mode), `ws-mode m-${esc(wsModeKey(info.mode) || 'ws')}`, 'Weak-signal mode'));
  if (info.band) pills.push(`<span class="rf-pill ws-band" style="--c:${esc(propBandColor(info.band))}" title="HF band"><i aria-hidden="true"></i>${esc(info.band)}</span>`);
  if (info.txCallsign) pills.push(pill(info.txCallsign, 'ws-call', 'Transmitting callsign (untrusted RF)'));
  if (info.txGrid) pills.push(pill(info.txGrid, 'ws-grid-pill', 'Maidenhead locator (untrusted RF)'));
  if (info.snrDb != null) pills.push(pill(`${fmtNum(info.snrDb, 0)} dB`, 'ws-snr', 'Decoder SNR in 2.5 kHz'));
  if (info.powerDbm != null) pills.push(pill(`${fmtNum(info.powerDbm, 0)} dBm`, 'dim', 'Reported TX power (untrusted RF)'));
  if (info.distanceKm != null) pills.push(pill(`${fmtNum(info.distanceKm, 0)} km`, 'dim', 'Great-circle distance TX → RX'));
  if (isUpconverterMode(info.hfFrontendMode)) {
    const lo = info.tunerFreqHz != null ? ` · Tuner LO ${fmtMHz(info.tunerFreqHz, 4)}` : '';
    pills.push(pill(hfFrontendLabel(info.hfFrontendMode), 'ws-fe', `${hfFrontendLabel(info.hfFrontendMode, { long: true })}${lo}`));
  }
  let html = pills.length ? `<span class="rf-pills ws">${pills.join('')}</span>` : '';
  if (message && info.message) html += untrustedCommentHtml(info.message, 'compact', { inline });
  return html;
}

export function weakSignalMetaLine(s) {
  const i = weakSignalInfo(s) || {};
  const n = Number(s?.item_count) || 0;
  return [
    i.rfFreqHz ? fmtMHz(i.rfFreqHz, 4) : s?.freq_hz ? fmtMHz(s.freq_hz, 4) : 'HF',
    i.mode ? wsModeLabel(i.mode) : null,
    i.band || null,
    n ? `${n} decode${n === 1 ? '' : 's'}` : null,
  ].filter(Boolean).join(' · ');
}

// HTML button gated on the record's own provenance: replay never listens, even under Source: All.
export function weakSignalListenHtml(info, rec, { cls = 'll-btn', cover } = {}) {
  const freqHz = weakSignalListenFreqHz({ dial_freq_hz: info?.dialFreqHz, rf_freq_hz: info?.rfFreqHz, mode: info?.mode });
  if (!(freqHz > 0)) return '';
  const c = listenCover(rec, freqHz, cover);
  const txt = `Listen Live (USB) · ${fmtMHz(freqHz, 4)}`;
  if (!c) {
    const why = listenSource(rec) === 'replay' ? 'Replay data never opens a live tap' : 'No connected receiver span covers this dial (passive tap never retunes)';
    return `<button type="button" class="${esc(cls)}" disabled title="${esc(why)}">${esc(txt)}</button>`;
  }
  const label = `${info.mode ? wsModeLabel(info.mode) : 'HF'} · ${info.txCallsign || fmtMHz(freqHz, 4)}`;
  return `<button type="button" class="${esc(cls)}" data-ll-freq="${esc(Math.round(freqHz))}" data-ll-mode="usb" data-ll-rx="${esc(c.receiverId)}" data-ll-label="${esc(label)}" title="${esc(`Passive USB tap on ${c.receiverId} · never retunes`)}">${esc(txt)}</button>`;
}
