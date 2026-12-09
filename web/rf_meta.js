// APRS and digital-voice (DMR/P25/YSF/NXDN) metadata: GeoJSON builders plus escaped HTML renderers.
// Every callsign, path, comment, weather field and licensee name here arrived over the air or from
// an external registry, so all HTML output goes through esc().
import { esc, fmtMHz, fmtNum, fmtUtcSec, fmtDateClock } from './api.js';
import { haversineKm, greatCirclePoints, unwrapLonCoords, lonDelta, latLonToMaidenhead } from './geo.js';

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

// Core files APRS sightings as kind 'telemetry' with summary.packet_kind 'aprs'.
export const isAprsSighting = s =>
  s?.kind === 'aprs' || (s?.kind === 'telemetry' && String(s?.summary?.packet_kind || '').toLowerCase() === 'aprs');
export const effectiveKind = s => (isAprsSighting(s) ? 'aprs' : s?.kind);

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
