export const EARTH_RADIUS_KM = 6371.0088;
export const KM_PER_NM = 1.852;
const D2R = Math.PI / 180;
const R2D = 180 / Math.PI;

export const normLon = lon => ((((lon + 180) % 360) + 360) % 360) - 180;
export const lonDelta = (lon1, lon2) => ((((lon2 - lon1 + 540) % 360) + 360) % 360) - 180;

// Keeps consecutive vertices within 180° of each other so a line or ring crossing the
// antimeridian stays continuous instead of streaking across the whole map.
export function unwrapLonCoords(coords) {
  for (let i = 1; i < coords.length; i++) {
    coords[i][0] = coords[i - 1][0] + lonDelta(coords[i - 1][0], coords[i][0]);
  }
  return coords;
}

export function latLonToMaidenhead(lat, lon) {
  if (!Number.isFinite(lat) || !Number.isFinite(lon) || Math.abs(lat) > 90 || Math.abs(lon) > 180) return '';
  const x = Math.min(359.999999, normLon(lon) + 180);
  const y = Math.min(179.999999, lat + 90);
  const A = 'A'.charCodeAt(0);
  const a = 'a'.charCodeAt(0);
  const fLon = Math.floor(x / 20);
  const fLat = Math.floor(y / 10);
  const sLon = Math.floor((x % 20) / 2);
  const sLat = Math.floor(y % 10);
  const ssLon = Math.floor(((x % 2) * 12) + 1e-9);
  const ssLat = Math.floor(((y % 1) * 24) + 1e-9);
  return (
    String.fromCharCode(A + fLon, A + fLat) +
    String(sLon) + String(sLat) +
    String.fromCharCode(a + Math.min(23, ssLon), a + Math.min(23, ssLat))
  );
}

export function haversineKm(lat1, lon1, lat2, lon2) {
  const dLat = (lat2 - lat1) * D2R;
  const dLon = (lon2 - lon1) * D2R;
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(lat1 * D2R) * Math.cos(lat2 * D2R) * Math.sin(dLon / 2) ** 2;
  return 2 * EARTH_RADIUS_KM * Math.asin(Math.min(1, Math.sqrt(h)));
}

export const kmToNm = km => km / KM_PER_NM;
export const nmToKm = nm => nm * KM_PER_NM;

export function initialBearingDeg(lat1, lon1, lat2, lon2) {
  const p1 = lat1 * D2R;
  const p2 = lat2 * D2R;
  const dl = (lon2 - lon1) * D2R;
  const y = Math.sin(dl) * Math.cos(p2);
  const x = Math.cos(p1) * Math.sin(p2) - Math.sin(p1) * Math.cos(p2) * Math.cos(dl);
  return ((Math.atan2(y, x) * R2D) + 360) % 360;
}

export function destinationPoint(lat, lon, bearingDeg, distKm) {
  const d = distKm / EARTH_RADIUS_KM;
  const b = bearingDeg * D2R;
  const p1 = lat * D2R;
  const l1 = lon * D2R;
  const p2 = Math.asin(Math.sin(p1) * Math.cos(d) + Math.cos(p1) * Math.sin(d) * Math.cos(b));
  const l2 = l1 + Math.atan2(Math.sin(b) * Math.sin(d) * Math.cos(p1), Math.cos(d) - Math.sin(p1) * Math.sin(p2));
  return { lat: p2 * R2D, lon: normLon(l2 * R2D) };
}

export function greatCirclePoints(lat1, lon1, lat2, lon2, segments = 64) {
  const dist = haversineKm(lat1, lon1, lat2, lon2);
  if (dist < 1e-6) return [[lon1, lat1], [lon2, lat2]];
  const p1 = lat1 * D2R, l1 = lon1 * D2R, p2 = lat2 * D2R, l2 = lon2 * D2R;
  const delta = dist / EARTH_RADIUS_KM;
  const pts = [];
  for (let i = 0; i < segments; i++) {
    const frac = i / segments;
    const A = Math.sin((1 - frac) * delta) / Math.sin(delta);
    const B = Math.sin(frac * delta) / Math.sin(delta);
    const x = A * Math.cos(p1) * Math.cos(l1) + B * Math.cos(p2) * Math.cos(l2);
    const y = A * Math.cos(p1) * Math.sin(l1) + B * Math.cos(p2) * Math.sin(l2);
    const z = A * Math.sin(p1) + B * Math.sin(p2);
    pts.push([Math.atan2(y, x) * R2D, Math.atan2(z, Math.sqrt(x * x + y * y)) * R2D]);
  }
  pts.push([normLon(lon2), lat2]);
  return unwrapLonCoords(pts);
}

export function circleCoords(lat, lon, radiusKm, steps = 128) {
  const coords = [];
  for (let i = 0; i <= steps; i++) {
    const p = destinationPoint(lat, lon, (i * 360) / steps, radiusKm);
    coords.push([p.lon, p.lat]);
  }
  return unwrapLonCoords(coords);
}

// 4/3-earth radio horizon: d[km] = 4.12 * (sqrt(h_rx[m]) + sqrt(h_target[m])).
export function radioHorizonKm(rxHeightM, targetHeightM) {
  return 4.12 * (Math.sqrt(Math.max(0, rxHeightM)) + Math.sqrt(Math.max(0, targetHeightM)));
}

export function buildLosRingsGeoJson(lat, lon, heightsFt = [10000, 35000], opts = {}) {
  const rangeNm = opts.rangeNm || [25, 50, 100, 150];
  const rxHeightM = Number.isFinite(opts.rxHeightM) ? opts.rxHeightM : 10;
  const features = [];
  if (!Number.isFinite(lat) || !Number.isFinite(lon)) return { type: 'FeatureCollection', features };
  const ring = (kind, radiusKm, label) => {
    features.push({
      type: 'Feature',
      properties: { kind, label, radius_km: Math.round(radiusKm * 10) / 10, radius_nm: Math.round(kmToNm(radiusKm) * 10) / 10 },
      geometry: { type: 'LineString', coordinates: circleCoords(lat, lon, radiusKm, 180) },
    });
    const anchor = destinationPoint(lat, lon, kind === 'los' ? 45 : 0, radiusKm);
    features.push({
      type: 'Feature',
      properties: { kind: `${kind}_label`, label },
      geometry: { type: 'Point', coordinates: [anchor.lon, anchor.lat] },
    });
  };
  for (const nm of rangeNm) ring('range', nmToKm(nm), `${nm} NM`);
  for (const ft of heightsFt) {
    const km = radioHorizonKm(rxHeightM, ft * 0.3048);
    ring('los', km, `LOS ${Math.round(ft / 1000)}k ft · ${Math.round(kmToNm(km))} NM`);
  }
  return { type: 'FeatureCollection', features };
}

export function buildMeasuredEnvelopeGeoJson(envelope) {
  const features = [];
  const qLat = Number(envelope?.qth_lat);
  const qLon = Number(envelope?.qth_lon);
  const sectors = Array.isArray(envelope?.sectors) ? [...envelope.sectors] : [];
  if (!Number.isFinite(qLat) || !Number.isFinite(qLon) || !sectors.length) {
    return { type: 'FeatureCollection', features };
  }
  sectors.sort((a, b) => Number(a.bearing_deg) - Number(b.bearing_deg));
  const ring = [];
  for (const s of sectors) {
    const km = Number(s.max_km) || 0;
    if (km <= 0) {
      ring.push([qLon, qLat]);
    } else if (Number.isFinite(Number(s.lat)) && Number.isFinite(Number(s.lon))) {
      ring.push([Number(s.lon), Number(s.lat)]);
    } else {
      const p = destinationPoint(qLat, qLon, Number(s.bearing_deg) || 0, km);
      ring.push([p.lon, p.lat]);
    }
  }
  const reaching = sectors.filter(s => Number(s.max_km) > 0).length;
  if (reaching < 3) return { type: 'FeatureCollection', features };
  unwrapLonCoords(ring);
  ring.push([...ring[0]]);
  const maxKm = Number(envelope.max_range_km) || Math.max(...sectors.map(s => Number(s.max_km) || 0));
  features.push({
    type: 'Feature',
    properties: {
      receiver_id: envelope.receiver_id || '',
      site_tag: envelope.site_tag || '',
      source: envelope.source || '',
      max_range_km: Math.round(maxKm * 10) / 10,
      max_range_nm: Math.round(kmToNm(maxKm) * 10) / 10,
      point_count: Number(envelope.point_count) || 0,
      sectors_reached: reaching,
    },
    geometry: { type: 'Polygon', coordinates: [ring] },
  });
  return { type: 'FeatureCollection', features };
}

function normBounds(bounds) {
  if (Array.isArray(bounds)) {
    const [[w, s], [e, n]] = bounds;
    return { west: w, south: s, east: e, north: n };
  }
  if (bounds && typeof bounds.getWest === 'function') {
    return { west: bounds.getWest(), south: bounds.getSouth(), east: bounds.getEast(), north: bounds.getNorth() };
  }
  return bounds;
}

// MapLibre reports world-copy bounds (e.g. west 181, east 183) once the view pans past the
// antimeridian; fold them into [-180, 180] ranges, splitting a view that straddles it.
function lonRanges(west, east) {
  if (!(east > west)) return [];
  if (east - west >= 360) return [[-180, 180]];
  const w = normLon(west);
  const e = w + (east - west);
  return e <= 180 ? [[w, e]] : [[w, 180], [-180, e - 360]];
}

export function buildMaidenheadGridGeoJson(bounds, opts = {}) {
  const b = normBounds(bounds);
  const features = [];
  if (!b) return { type: 'FeatureCollection', features };
  const ranges = lonRanges(b.west, b.east);
  const south = Math.max(-85, b.south);
  const north = Math.min(85, b.north);
  if (!ranges.length || !(north > south)) return { type: 'FeatureCollection', features };
  const spanLon = ranges.reduce((acc, [w, e]) => acc + (e - w), 0);
  const subsquares = opts.subsquares ?? spanLon <= 3.5;
  const maxLabels = opts.maxLabels ?? 700;
  const labelCount = {};

  const addGrid = (west, east, stepLon, stepLat, level, labelLen) => {
    const lon0 = Math.floor((west + 180) / stepLon) * stepLon - 180;
    const lat0 = Math.floor((south + 90) / stepLat) * stepLat - 90;
    for (let x = lon0; x <= east + 1e-9; x += stepLon) {
      features.push({ type: 'Feature', properties: { level }, geometry: { type: 'LineString', coordinates: [[x, south], [x, north]] } });
    }
    for (let y = lat0; y <= north + 1e-9; y += stepLat) {
      features.push({ type: 'Feature', properties: { level }, geometry: { type: 'LineString', coordinates: [[west, y], [east, y]] } });
    }
    for (let x = lon0; x < east; x += stepLon) {
      for (let y = lat0; y < north; y += stepLat) {
        labelCount[level] = (labelCount[level] || 0) + 1;
        if (labelCount[level] > maxLabels) return;
        const cx = x + stepLon / 2;
        const cy = y + stepLat / 2;
        const label = latLonToMaidenhead(cy, cx).slice(0, labelLen);
        if (!label) continue;
        features.push({ type: 'Feature', properties: { level: `${level}_label`, label }, geometry: { type: 'Point', coordinates: [cx, cy] } });
      }
    }
  };

  for (const [west, east] of ranges) {
    if (spanLon <= 60) addGrid(west, east, 2, 1, 'square', 4);
    if (subsquares) addGrid(west, east, 1 / 12, 1 / 24, 'subsquare', 6);
  }
  return { type: 'FeatureCollection', features };
}

export function buildGraticuleGeoJson(centerLat, centerLon, spanDeg = 8) {
  const features = [];
  const add = (step, level, labels) => {
    const w = Math.floor((centerLon - spanDeg) / step) * step;
    const e = centerLon + spanDeg;
    const s = Math.max(-84, Math.floor((centerLat - spanDeg) / step) * step);
    const n = Math.min(84, centerLat + spanDeg);
    for (let x = w; x <= e + 1e-9; x += step) {
      const lon = Math.round(x * 1e6) / 1e6;
      features.push({ type: 'Feature', properties: { level }, geometry: { type: 'LineString', coordinates: [[lon, s], [lon, n]] } });
      if (labels) features.push({ type: 'Feature', properties: { level: `${level}_label`, label: `${Math.abs(lon).toFixed(0)}°${lon < 0 ? 'W' : 'E'}` }, geometry: { type: 'Point', coordinates: [lon, centerLat] } });
    }
    for (let y = s; y <= n + 1e-9; y += step) {
      const lat = Math.round(y * 1e6) / 1e6;
      features.push({ type: 'Feature', properties: { level }, geometry: { type: 'LineString', coordinates: [[w, lat], [e, lat]] } });
      if (labels) features.push({ type: 'Feature', properties: { level: `${level}_label`, label: `${Math.abs(lat).toFixed(0)}°${lat < 0 ? 'S' : 'N'}` }, geometry: { type: 'Point', coordinates: [centerLon, lat] } });
    }
  };
  add(1, 'major', true);
  add(0.25, 'minor', false);
  return { type: 'FeatureCollection', features };
}
