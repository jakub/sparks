import {
  esc, fetchJson, fmtMHz, fmtNum, fmtMode, fmtUtcSec, fmtUtcDateSec, fmtClockSec, fmtDateClock, aircraftCallsign,
  voiceTranscriptDisplay, findAudioUrl, isSafeArtifactUrl, sourceBadgeHtml,
} from './api.js';
import {
  state, actions, getWindowIso, MAX_TRACK_WINDOW_MINS, MAX_ADSB_TRACK_WINDOW_MS, MODE_MAP,
  stopAudio, setActiveAudio, isAudioPlaying, recordSource,
} from './state.js';
import { findCoveringReceiver, isLiveAudioActive } from './live_audio.js';
import {
  haversineKm, kmToNm, initialBearingDeg, greatCirclePoints, latLonToMaidenhead, buildMaidenheadGridGeoJson,
  buildLosRingsGeoJson, buildMeasuredEnvelopeGeoJson, buildGraticuleGeoJson, normLon, lonDelta, unwrapLonCoords,
} from './geo.js';
import {
  APRS_FREQ_HZ, APRS_KINDS, APRS_KIND_COLOR, buildAprsGeoJson, aprsStationPopupHtml, aprsArcPopupHtml, aprsStationCount,
  PROP_BANDS, PROP_BAND_COLORS, buildPropagationGeoJson, propagationArcCount, propPopupHtml, propArcSpot, propBandKey,
} from './rf_meta.js';

// ── Constants ────────────────────────────────────────────────────────────
const EMPTY_FC = Object.freeze({ type: 'FeatureCollection', features: [] });
const DEFAULT_CENTER = { lat: 33.4484, lon: -112.074 };
const DEFAULT_GAP_SECS = 120;
const TRAIL_MS = 15 * 60_000;
const TRAIL_REFRESH_MS = 250;
const VOICE_NEAR_MS = 45_000;
const VOICE_CHUNK_HALF_MS = 15 * 60_000;
const VOICE_EDGE_MS = 3 * 60_000;
const VOICE_SCRUB_DEBOUNCE_MS = 250;
const OVERLAY_TTL_MS = 60_000;
const SPEEDS = [1, 5, 15, 30];
const LAYER_PREF_KEY = 'sparks.map.layers.v1';
const FONT_REGULAR = ['Noto Sans Regular'];
const FONT_MEDIUM = ['Noto Sans Medium'];
const FONT_BOLD = ['Noto Sans Bold'];
const DEFAULT_VECTOR_LAYERS = ['boundaries', 'buildings', 'earth', 'landcover', 'landuse', 'places', 'pois', 'roads', 'water'];

export const ALT_BANDS = [
  { key: 'gnd', label: 'On ground', color: '#c2a878' },
  { key: 'b0', label: '< 1,000 ft', max: 1000, color: '#ffb454' },
  { key: 'b1', label: '1–5k ft', max: 5000, color: '#e6dc5a' },
  { key: 'b2', label: '5–10k ft', max: 10000, color: '#8fe07a' },
  { key: 'b3', label: '10–20k ft', max: 20000, color: '#4fd1a5' },
  { key: 'b4', label: '20–30k ft', max: 30000, color: '#4fb3e0' },
  { key: 'b5', label: '≥ 30k ft', max: Infinity, color: '#a98bf0' },
  { key: 'unk', label: 'Unknown altitude', color: '#7d8b91' },
];
const ALT_COLOR = ['match', ['get', 'band'], ...ALT_BANDS.flatMap(b => [b.key, b.color]), '#7d8b91'];

const DIR_BANDS = [
  { key: 'fm', label: 'FM bcast', lo: 87.5e6, hi: 108e6, color: '#d28bf0' },
  { key: 'airband', label: 'Airband', lo: 108e6, hi: 137e6, color: '#4fb3e0' },
  { key: '2m', label: '2 m', lo: 144e6, hi: 148e6, color: '#8fe07a' },
  { key: 'marine', label: 'Marine', lo: 156e6, hi: 162.025e6, color: '#5fd3d3' },
  { key: 'noaa', label: 'NOAA WX', lo: 162.4e6, hi: 162.55e6, color: '#ffb454' },
  { key: '70cm', label: '70 cm', lo: 420e6, hi: 450e6, color: '#f08a7a' },
  { key: 'ism433', label: 'ISM 433', lo: 433.05e6, hi: 434.79e6, color: '#e6dc5a' },
  { key: 'ism915', label: 'ISM 915', lo: 902e6, hi: 928e6, color: '#e6a844' },
];
const DIR_OTHER_COLOR = '#c4d6d0';
const DIR_COLOR = ['match', ['get', 'band'], ...DIR_BANDS.flatMap(b => [b.key, b.color]), DIR_OTHER_COLOR];

const LAYER_DEFS = [
  { key: 'aircraft', label: 'Aircraft & Tracks', on: true },
  { key: 'receivers', label: 'Receivers (QTH)', on: true },
  { key: 'directory', label: 'Directory & Repeaters', on: true },
  { key: 'aprs', label: 'APRS Stations & Hops', on: true },
  { key: 'propagation', label: 'HF Propagation (FT8/FT4/WSPR)', on: true },
  { key: 'coverage', label: 'Measured Coverage', on: true },
  { key: 'rings', label: 'LOS & Range Rings', on: true },
  { key: 'aviation', label: 'Aviation & Airspace', on: true },
  { key: 'grid', label: 'Maidenhead Grid', on: false },
];

const LAYER_GROUPS = {
  aircraft: ['trk-line', 'ac-focus', 'ac-circle', 'ac-arrow', 'ac-label'],
  receivers: ['rx-ring', 'rx-dot', 'rx-label'],
  directory: ['dir-pulse', 'dir-dot', 'dir-label'],
  aprs: ['aprs-track-line', 'aprs-arc-line', 'aprs-dot', 'aprs-label'],
  propagation: ['prop-arc-line', 'prop-dot', 'prop-label'],
  coverage: ['cov-fill', 'cov-line'],
  rings: ['ring-line', 'ring-label'],
  aviation: ['asp-fill', 'asp-line', 'excl-fill', 'excl-line', 'rwy-line', 'apt-dot', 'apt-label', 'orbit-line', 'orbit-label'],
  grid: ['grid-line', 'grid-label'],
};

const OVERLAY_SOURCES = [
  'ov-coverage', 'ov-aviation', 'ov-exclusion', 'ov-grid', 'ov-rings', 'ov-orbits', 'ov-tracks',
  'ov-directory', 'ov-aprs-tracks', 'ov-aprs-arcs', 'ov-aprs-stations', 'ov-prop-arcs', 'ov-prop-spots', 'ov-receivers', 'ov-aircraft', 'ov-ruler',
  'ov-primary', 'ov-primary-head',
];

// ── Shared config, overlays & protocol ───────────────────────────────────
let cfgPromise = null;
let overlaysCache = { at: 0, data: null, promise: null };
let pmtilesProtocol = null;
let basemapProbe = null;
let webglProbe = null;

const absUrl = path => (/^https?:/i.test(path) ? path : `${location.origin}${path}`);

function loadMapConfig() {
  if (!cfgPromise) {
    cfgPromise = fetchJson('/api/v1/map/config').catch(err => {
      cfgPromise = null;
      return {
        pmtiles_available: false,
        glyphs_available: false,
        sprites_available: false,
        style_mode: 'fallback',
        site_center: { ...DEFAULT_CENTER, origin: 'default', receiver_count: 0 },
        default_zoom: 9.5,
        manifest: null,
        _error: err.message || 'map config unavailable',
      };
    });
  }
  return cfgPromise;
}

function loadOverlays(force = false) {
  const fresh = overlaysCache.data && Date.now() - overlaysCache.at < OVERLAY_TTL_MS;
  if (!force && fresh) return Promise.resolve(overlaysCache.data);
  if (overlaysCache.promise) return overlaysCache.promise;
  overlaysCache.promise = fetchJson('/api/v1/map/overlays')
    .then(data => {
      overlaysCache = { at: Date.now(), data, promise: null };
      return data;
    })
    .catch(() => {
      overlaysCache.promise = null;
      return overlaysCache.data || { receivers: [], directory_pins: [], exclusion_polygons: [], aviation_overlays: EMPTY_FC };
    });
  return overlaysCache.promise;
}

function libsReady() {
  return typeof window !== 'undefined' && !!window.maplibregl;
}

function ensureProtocol() {
  if (pmtilesProtocol || !libsReady() || !window.pmtiles?.Protocol) return pmtilesProtocol;
  pmtilesProtocol = new window.pmtiles.Protocol();
  window.maplibregl.addProtocol('pmtiles', pmtilesProtocol.tile);
  return pmtilesProtocol;
}

// One Range request for the archive header decides the style before any tile is asked for,
// so an absent or corrupt basemap never produces a burst of broken tile requests.
function probeBasemap(cfg) {
  if (!cfg?.pmtiles_available || !libsReady() || !window.pmtiles?.PMTiles) return Promise.resolve(false);
  if (!basemapProbe) {
    const protocol = ensureProtocol();
    const archive = new window.pmtiles.PMTiles(absUrl(cfg.pmtiles_url));
    protocol?.add(archive);
    basemapProbe = archive
      .getHeader()
      .then(h => !!h && Number(h.maxZoom) >= 0)
      .catch(() => false);
  }
  return basemapProbe;
}

function webglAvailable() {
  if (webglProbe !== null) return webglProbe;
  try {
    const c = document.createElement('canvas');
    const gl = c.getContext('webgl2') || c.getContext('webgl');
    webglProbe = gl ? true : 'WebGL is disabled or unsupported in this browser';
    gl?.getExtension('WEBGL_lose_context')?.loseContext();
  } catch (err) {
    webglProbe = err.message || 'WebGL probe failed';
  }
  return webglProbe;
}

// ── Style builders ───────────────────────────────────────────────────────
function basemapLayers(cfg, withGlyphs) {
  const vl = Array.isArray(cfg.manifest?.vector_layers) && cfg.manifest.vector_layers.length
    ? cfg.manifest.vector_layers.map(v => (typeof v === 'string' ? v : v?.id)).filter(Boolean)
    : DEFAULT_VECTOR_LAYERS;
  const has = l => vl.includes(l);
  const src = { source: 'basemap' };
  const L = [];
  if (has('earth')) L.push({ id: 'bm-earth', type: 'fill', ...src, 'source-layer': 'earth', paint: { 'fill-color': '#132024' } });
  if (has('landcover')) {
    L.push({
      id: 'bm-landcover', type: 'fill', ...src, 'source-layer': 'landcover',
      paint: {
        'fill-color': ['match', ['get', 'kind'], ['forest', 'wood'], '#15292a', ['grassland', 'scrub', 'farmland'], '#15262a', ['barren', 'sand'], '#18282b', '#142427'],
        'fill-opacity': 0.85,
      },
    });
  }
  if (has('landuse')) {
    L.push({
      id: 'bm-landuse', type: 'fill', ...src, 'source-layer': 'landuse',
      paint: {
        'fill-color': ['match', ['get', 'kind'],
          ['park', 'nature_reserve', 'golf_course', 'garden', 'cemetery', 'grass', 'wood', 'forest'], '#16302b',
          ['aerodrome', 'airfield', 'apron', 'runway', 'taxiway'], '#1c2f36',
          ['military'], '#2a2424',
          '#16262b'],
        'fill-opacity': ['match', ['get', 'kind'], ['aerodrome', 'airfield', 'apron', 'runway', 'taxiway'], 0.9, ['park', 'nature_reserve', 'golf_course', 'garden', 'cemetery', 'grass', 'wood', 'forest'], 0.55, 0.25],
      },
    });
  }
  if (has('water')) {
    L.push({ id: 'bm-water', type: 'fill', ...src, 'source-layer': 'water', filter: ['==', ['geometry-type'], 'Polygon'], paint: { 'fill-color': '#0c2730' } });
    L.push({ id: 'bm-waterway', type: 'line', ...src, 'source-layer': 'water', filter: ['==', ['geometry-type'], 'LineString'], paint: { 'line-color': '#123a46', 'line-width': ['interpolate', ['linear'], ['zoom'], 8, 0.4, 14, 1.6] } });
  }
  if (has('buildings')) L.push({ id: 'bm-buildings', type: 'fill', ...src, 'source-layer': 'buildings', minzoom: 13, paint: { 'fill-color': '#1b2d33', 'fill-opacity': 0.7 } });
  if (has('boundaries')) L.push({ id: 'bm-boundaries', type: 'line', ...src, 'source-layer': 'boundaries', paint: { 'line-color': '#46636a', 'line-width': 0.8, 'line-dasharray': [3, 2] } });
  if (has('roads')) {
    const road = (id, kinds, color, widths, minzoom = 0, extra = {}) => ({
      id, type: 'line', ...src, 'source-layer': 'roads', minzoom,
      filter: ['in', ['get', 'kind'], ['literal', kinds]],
      layout: { 'line-cap': 'round', 'line-join': 'round' },
      paint: { 'line-color': color, 'line-width': ['interpolate', ['linear'], ['zoom'], ...widths], ...extra },
    });
    L.push(road('bm-road-path', ['path'], '#1c2e33', [14, 0.4, 16, 1.2], 14, { 'line-dasharray': [2, 2] }));
    L.push(road('bm-road-minor', ['minor_road', 'other'], '#20343a', [11, 0.3, 15, 2.2], 11));
    L.push(road('bm-road-rail', ['rail'], '#2c3f45', [9, 0.4, 15, 1.4], 9, { 'line-dasharray': [3, 3] }));
    L.push(road('bm-road-major', ['major_road'], '#2b444c', [7, 0.3, 14, 2.6]));
    L.push(road('bm-road-highway', ['highway'], '#3b5a63', [5, 0.5, 14, 3.4]));
  }
  if (withGlyphs && has('roads')) {
    L.push({
      id: 'bm-road-label', type: 'symbol', ...src, 'source-layer': 'roads', minzoom: 13,
      filter: ['in', ['get', 'kind'], ['literal', ['highway', 'major_road']]],
      layout: { 'symbol-placement': 'line', 'text-field': ['coalesce', ['get', 'name:en'], ['get', 'name'], ''], 'text-font': FONT_REGULAR, 'text-size': 10.5 },
      paint: { 'text-color': '#6d8a88', 'text-halo-color': '#0e181b', 'text-halo-width': 1.2 },
    });
  }
  if (withGlyphs && has('places')) {
    L.push({
      id: 'bm-place-neighbourhood', type: 'symbol', ...src, 'source-layer': 'places', minzoom: 12,
      filter: ['in', ['get', 'kind'], ['literal', ['neighbourhood', 'macrohood']]],
      layout: { 'text-field': ['coalesce', ['get', 'name:en'], ['get', 'name'], ''], 'text-font': FONT_REGULAR, 'text-size': 10.5, 'text-transform': 'uppercase', 'text-letter-spacing': 0.08 },
      paint: { 'text-color': '#62807c', 'text-halo-color': '#0e181b', 'text-halo-width': 1.2 },
    });
    L.push({
      id: 'bm-place-locality', type: 'symbol', ...src, 'source-layer': 'places',
      filter: ['all', ['==', ['get', 'kind'], 'locality'], ['>=', ['zoom'], ['coalesce', ['get', 'min_zoom'], 0]]],
      layout: {
        'text-field': ['coalesce', ['get', 'name:en'], ['get', 'name'], ''],
        'text-font': FONT_MEDIUM,
        'text-size': ['interpolate', ['linear'], ['zoom'], 6, 11, 12, 15],
        'text-max-width': 8,
      },
      paint: { 'text-color': '#9db6b1', 'text-halo-color': '#0e181b', 'text-halo-width': 1.4 },
    });
  }
  return L;
}

function fallbackLayers(withGlyphs) {
  const L = [
    { id: 'fb-grat-minor', type: 'line', source: 'graticule', minzoom: 7, filter: ['==', ['get', 'level'], 'minor'], paint: { 'line-color': '#1d3036', 'line-width': 0.7 } },
    { id: 'fb-grat-major', type: 'line', source: 'graticule', filter: ['==', ['get', 'level'], 'major'], paint: { 'line-color': '#2a4148', 'line-width': 1.1 } },
  ];
  if (withGlyphs) {
    L.push({
      id: 'fb-grat-label', type: 'symbol', source: 'graticule', filter: ['==', ['get', 'level'], 'major_label'],
      layout: { 'text-field': ['get', 'label'], 'text-font': FONT_REGULAR, 'text-size': 10, 'text-offset': [0.6, -0.6], 'text-anchor': 'bottom-left' },
      paint: { 'text-color': '#5f7c7a' },
    });
  }
  return L;
}

function overlayLayers(withGlyphs, variant) {
  const sym = layer => (withGlyphs ? layer : null);
  const vis = key => ({ visibility: variant === 'inset' || layerOn(key) ? 'visible' : 'none' });
  const L = [
    { id: 'cov-fill', type: 'fill', source: 'ov-coverage', layout: vis('coverage'), paint: { 'fill-color': '#4fd1a5', 'fill-opacity': 0.1 } },
    { id: 'cov-line', type: 'line', source: 'ov-coverage', layout: vis('coverage'), paint: { 'line-color': '#4fd1a5', 'line-opacity': 0.55, 'line-width': 1.2 } },
    {
      id: 'asp-fill', type: 'fill', source: 'ov-aviation', layout: vis('aviation'),
      filter: ['==', ['get', 'feature_kind'], 'airspace'],
      paint: { 'fill-color': ['match', ['get', 'class'], 'B', '#5b8cff', 'C', '#c07cf0', '#7aa7ff'], 'fill-opacity': 0.045 },
    },
    {
      id: 'asp-line', type: 'line', source: 'ov-aviation', layout: vis('aviation'),
      filter: ['==', ['get', 'feature_kind'], 'airspace'],
      paint: {
        'line-color': ['match', ['get', 'class'], 'B', '#6f9bff', 'C', '#c07cf0', '#8fb3ff'],
        'line-opacity': 0.55,
        'line-width': ['match', ['get', 'class'], 'B', 1.4, 1],
        'line-dasharray': ['match', ['get', 'class'], 'B', ['literal', [1, 0]], ['literal', [4, 3]]],
      },
    },
    { id: 'excl-fill', type: 'fill', source: 'ov-exclusion', layout: vis('aviation'), paint: { 'fill-color': '#b04637', 'fill-opacity': 0.08 } },
    { id: 'excl-line', type: 'line', source: 'ov-exclusion', layout: vis('aviation'), paint: { 'line-color': '#e0705f', 'line-width': 1.2, 'line-dasharray': [3, 2] } },
    { id: 'grid-line', type: 'line', source: 'ov-grid', layout: vis('grid'), filter: ['in', ['get', 'level'], ['literal', ['square', 'subsquare']]], paint: { 'line-color': '#4fd1a5', 'line-opacity': ['match', ['get', 'level'], 'square', 0.4, 0.16], 'line-width': ['match', ['get', 'level'], 'square', 1.1, 0.6] } },
    sym({
      id: 'grid-label', type: 'symbol', source: 'ov-grid', layout: { ...vis('grid'), 'text-field': ['get', 'label'], 'text-font': FONT_BOLD, 'text-size': ['match', ['get', 'level'], 'square_label', 13, 9.5], 'text-allow-overlap': false },
      filter: ['in', ['get', 'level'], ['literal', ['square_label', 'subsquare_label']]],
      paint: { 'text-color': ['match', ['get', 'level'], 'square_label', 'rgba(79,209,165,0.62)', 'rgba(79,209,165,0.4)'], 'text-halo-color': '#0e181b', 'text-halo-width': 1 },
    }),
    {
      id: 'ring-line', type: 'line', source: 'ov-rings', layout: vis('rings'),
      filter: ['==', ['geometry-type'], 'LineString'],
      paint: {
        'line-color': ['match', ['get', 'kind'], 'los', '#e6a844', '#9fb4b0'],
        'line-opacity': ['match', ['get', 'kind'], 'los', 0.6, 0.38],
        'line-width': 1.1,
        'line-dasharray': ['match', ['get', 'kind'], 'los', ['literal', [6, 3]], ['literal', [2, 3]]],
      },
    },
    sym({
      id: 'ring-label', type: 'symbol', source: 'ov-rings', filter: ['==', ['geometry-type'], 'Point'],
      layout: { ...vis('rings'), 'text-field': ['get', 'label'], 'text-font': FONT_REGULAR, 'text-size': 10, 'text-allow-overlap': true },
      paint: { 'text-color': ['match', ['get', 'kind'], 'los_label', '#e6a844', '#9fb4b0'], 'text-halo-color': '#0e181b', 'text-halo-width': 1.2 },
    }),
    {
      id: 'rwy-line', type: 'line', source: 'ov-aviation', layout: { ...vis('aviation'), 'line-cap': 'butt' },
      filter: ['==', ['get', 'feature_kind'], 'runway'],
      paint: { 'line-color': '#c9d6d3', 'line-opacity': 0.8, 'line-width': ['interpolate', ['exponential', 2], ['zoom'], 8, 1.2, 12, 4, 15, 18] },
    },
    {
      id: 'apt-dot', type: 'circle', source: 'ov-aviation', layout: vis('aviation'),
      filter: ['==', ['get', 'feature_kind'], 'airport'],
      paint: { 'circle-radius': ['interpolate', ['linear'], ['zoom'], 6, 2.5, 12, 5], 'circle-color': '#132024', 'circle-stroke-color': '#c9d6d3', 'circle-stroke-width': 1.4 },
    },
    sym({
      id: 'apt-label', type: 'symbol', source: 'ov-aviation', filter: ['==', ['get', 'feature_kind'], 'airport'],
      layout: { ...vis('aviation'), 'text-field': ['coalesce', ['get', 'icao'], ['get', 'name'], ''], 'text-font': FONT_BOLD, 'text-size': 11, 'text-offset': [0, 1.1], 'text-anchor': 'top' },
      paint: { 'text-color': '#c9d6d3', 'text-halo-color': '#0e181b', 'text-halo-width': 1.4 },
    }),
    { id: 'orbit-line', type: 'line', source: 'ov-orbits', layout: vis('aviation'), paint: { 'line-color': '#e6a844', 'line-width': 1.4, 'line-dasharray': [4, 3] } },
    sym({
      id: 'orbit-label', type: 'symbol', source: 'ov-orbits',
      layout: { ...vis('aviation'), 'symbol-placement': 'line', 'text-field': ['get', 'label'], 'text-font': FONT_REGULAR, 'text-size': 10 },
      paint: { 'text-color': '#e6a844', 'text-halo-color': '#0e181b', 'text-halo-width': 1.2 },
    }),
    {
      id: 'trk-line', type: 'line', source: 'ov-tracks', layout: { ...vis('aircraft'), 'line-cap': 'round', 'line-join': 'round' },
      paint: {
        'line-color': ['case', ['==', ['get', 'bg'], 1], '#8aa19c', ALT_COLOR],
        'line-width': ['case', ['==', ['get', 'focus'], 1], 3.4, ['==', ['get', 'bg'], 1], 1.1, 1.7],
        'line-opacity': ['case', ['==', ['get', 'bg'], 1], 0.45, ['==', ['get', 'stale'], 1], 0.4, 0.85],
      },
    },
    {
      id: 'prim-line', type: 'line', source: 'ov-primary', layout: { 'line-cap': 'round', 'line-join': 'round' },
      paint: { 'line-color': ALT_COLOR, 'line-width': 3.2, 'line-opacity': 0.95 },
    },
    {
      id: 'dir-pulse', type: 'circle', source: 'ov-directory', layout: vis('directory'), filter: ['==', ['get', 'recent'], 1],
      paint: { 'circle-radius': 10, 'circle-color': 'rgba(0,0,0,0)', 'circle-stroke-color': DIR_COLOR, 'circle-stroke-width': 1.4, 'circle-stroke-opacity': 0.6 },
    },
    {
      id: 'dir-dot', type: 'circle', source: 'ov-directory', layout: vis('directory'),
      paint: { 'circle-radius': ['interpolate', ['linear'], ['zoom'], 7, 3.5, 13, 6], 'circle-color': DIR_COLOR, 'circle-stroke-color': '#0e181b', 'circle-stroke-width': 1.4 },
    },
    sym({
      id: 'dir-label', type: 'symbol', source: 'ov-directory', minzoom: 9.5,
      layout: { ...vis('directory'), 'text-field': ['get', 'short'], 'text-font': FONT_REGULAR, 'text-size': 10, 'text-offset': [0, 1], 'text-anchor': 'top', 'text-optional': true },
      paint: { 'text-color': DIR_COLOR, 'text-halo-color': '#0e181b', 'text-halo-width': 1.2 },
    }),
    {
      id: 'aprs-track-line', type: 'line', source: 'ov-aprs-tracks', layout: { ...vis('aprs'), 'line-cap': 'round', 'line-join': 'round' },
      paint: { 'line-color': '#34d399', 'line-width': 1.1, 'line-opacity': 0.45 },
    },
    {
      id: 'aprs-arc-line', type: 'line', source: 'ov-aprs-arcs', layout: { ...vis('aprs'), 'line-cap': 'butt', 'line-join': 'round' },
      paint: {
        'line-color': ['case', ['>', ['get', 'hops'], 0], '#e6c35a', '#4fd1c5'],
        'line-width': ['interpolate', ['linear'], ['zoom'], 6, 1.2, 12, 2.2],
        'line-opacity': 0.8,
        'line-dasharray': [3, 2],
      },
    },
    {
      id: 'aprs-dot', type: 'circle', source: 'ov-aprs-stations', layout: vis('aprs'),
      paint: {
        'circle-radius': ['interpolate', ['linear'], ['zoom'], 7, 3.5, 13, 6],
        'circle-color': APRS_KIND_COLOR,
        'circle-stroke-color': '#0e181b',
        'circle-stroke-width': 1.4,
      },
    },
    sym({
      id: 'aprs-label', type: 'symbol', source: 'ov-aprs-stations', minzoom: 8.5,
      layout: { ...vis('aprs'), 'text-field': ['get', 'label'], 'text-font': FONT_REGULAR, 'text-size': 10, 'text-offset': [0.9, 0], 'text-anchor': 'left', 'text-optional': true },
      paint: { 'text-color': APRS_KIND_COLOR, 'text-halo-color': '#0e181b', 'text-halo-width': 1.2 },
    }),
    {
      id: 'prop-arc-line', type: 'line', source: 'ov-prop-arcs', layout: { ...vis('propagation'), 'line-cap': 'round', 'line-join': 'round' },
      paint: {
        'line-color': ['get', 'color'],
        'line-width': ['interpolate', ['linear'], ['zoom'], 2, 1, 6, 1.6, 12, 2.6],
        'line-opacity': ['interpolate', ['linear'], ['coalesce', ['get', 'best_snr_db'], -15], -25, 0.45, 0, 0.9],
      },
    },
    {
      id: 'prop-dot', type: 'circle', source: 'ov-prop-spots', layout: vis('propagation'),
      paint: {
        'circle-radius': ['interpolate', ['linear'], ['zoom'], 2, 3, 8, 5, 13, 6.5],
        'circle-color': ['get', 'color'],
        'circle-stroke-color': '#0e181b',
        'circle-stroke-width': 1.4,
      },
    },
    sym({
      id: 'prop-label', type: 'symbol', source: 'ov-prop-spots', minzoom: 4.5,
      layout: { ...vis('propagation'), 'text-field': ['get', 'label'], 'text-font': FONT_REGULAR, 'text-size': 10, 'text-offset': [0.9, 0], 'text-anchor': 'left', 'text-optional': true },
      paint: { 'text-color': ['get', 'color'], 'text-halo-color': '#0e181b', 'text-halo-width': 1.2 },
    }),
    {
      id: 'rx-ring', type: 'circle', source: 'ov-receivers', layout: vis('receivers'),
      paint: { 'circle-radius': 11, 'circle-color': 'rgba(0,0,0,0)', 'circle-stroke-width': 1, 'circle-stroke-color': ['case', ['==', ['get', 'online'], 1], 'rgba(79,209,165,0.55)', 'rgba(176,86,71,0.6)'] },
    },
    {
      id: 'rx-dot', type: 'circle', source: 'ov-receivers', layout: vis('receivers'),
      paint: { 'circle-radius': 5.5, 'circle-color': ['case', ['==', ['get', 'online'], 1], '#4fd1a5', '#b05647'], 'circle-stroke-color': '#0e181b', 'circle-stroke-width': 2 },
    },
    sym({
      id: 'rx-label', type: 'symbol', source: 'ov-receivers',
      layout: { ...vis('receivers'), 'text-field': ['get', 'label'], 'text-font': FONT_BOLD, 'text-size': 10.5, 'text-offset': [0, -1.5], 'text-anchor': 'bottom', 'text-allow-overlap': true },
      paint: { 'text-color': '#eaf1ee', 'text-halo-color': '#0e181b', 'text-halo-width': 1.4 },
    }),
    {
      id: 'ac-focus', type: 'circle', source: 'ov-aircraft', layout: vis('aircraft'), filter: ['==', ['get', 'focus'], 1],
      paint: { 'circle-radius': 15, 'circle-color': 'rgba(79,209,165,0.12)', 'circle-stroke-color': '#eaf1ee', 'circle-stroke-width': 1.5 },
    },
    {
      id: 'ac-circle', type: 'circle', source: 'ov-aircraft', layout: vis('aircraft'), filter: ['==', ['get', 'has_hdg'], 0],
      paint: {
        'circle-radius': ['case', ['==', ['get', 'bg'], 1], 3, 5],
        'circle-color': ['case', ['==', ['get', 'bg'], 1], '#8aa19c', ALT_COLOR],
        'circle-stroke-color': '#0b1417', 'circle-stroke-width': 1.5,
        'circle-opacity': ['case', ['==', ['get', 'stale'], 1], 0.35, 1],
        'circle-stroke-opacity': ['case', ['==', ['get', 'stale'], 1], 0.35, 1],
      },
    },
    {
      id: 'ac-arrow', type: 'symbol', source: 'ov-aircraft', filter: ['==', ['get', 'has_hdg'], 1],
      layout: {
        ...vis('aircraft'),
        'icon-image': ['case', ['==', ['get', 'bg'], 1], 'ac-bg', ['concat', 'ac-', ['get', 'band']]],
        'icon-rotate': ['get', 'hdg'],
        'icon-rotation-alignment': 'map',
        'icon-allow-overlap': true,
        'icon-ignore-placement': true,
        'icon-size': ['case', ['==', ['get', 'bg'], 1], 0.7, 1],
      },
      paint: { 'icon-opacity': ['case', ['==', ['get', 'stale'], 1], 0.35, 1] },
    },
    sym({
      id: 'ac-label', type: 'symbol', source: 'ov-aircraft',
      layout: { ...vis('aircraft'), 'text-field': ['get', 'label'], 'text-font': FONT_REGULAR, 'text-size': 10, 'text-offset': [1.1, 0], 'text-anchor': 'left', 'text-optional': true },
      paint: { 'text-color': ['case', ['==', ['get', 'stale'], 1], '#6f8a86', '#d9e6e2'], 'text-halo-color': '#0e181b', 'text-halo-width': 1.3 },
    }),
    {
      id: 'ruler-line', type: 'line', source: 'ov-ruler', filter: ['==', ['geometry-type'], 'LineString'],
      paint: { 'line-color': '#f6d08a', 'line-width': 2, 'line-dasharray': [2, 1.5] },
    },
    {
      id: 'ruler-pts', type: 'circle', source: 'ov-ruler', filter: ['==', ['geometry-type'], 'Point'],
      paint: { 'circle-radius': 4.5, 'circle-color': '#f6d08a', 'circle-stroke-color': '#0e181b', 'circle-stroke-width': 1.5 },
    },
  ];
  return L.filter(Boolean);
}

function buildStyle(cfg, mode, variant) {
  const withGlyphs = !!cfg.glyphs_available && !!cfg.glyphs_url;
  const center = cfg.site_center || DEFAULT_CENTER;
  const sources = {};
  const layers = [{ id: 'bg', type: 'background', paint: { 'background-color': mode === 'pmtiles' ? '#0e181b' : '#132024' } }];
  if (mode === 'pmtiles') {
    sources.basemap = {
      type: 'vector',
      url: `pmtiles://${absUrl(cfg.pmtiles_url)}`,
      attribution: '© OpenStreetMap contributors · Protomaps',
    };
    layers.push(...basemapLayers(cfg, withGlyphs));
  } else {
    sources.graticule = { type: 'geojson', data: buildGraticuleGeoJson(Number(center.lat) || DEFAULT_CENTER.lat, Number(center.lon) || DEFAULT_CENTER.lon, 10) };
    layers.push(...fallbackLayers(withGlyphs));
  }
  for (const id of OVERLAY_SOURCES) sources[id] = { type: 'geojson', data: EMPTY_FC };
  layers.push(...overlayLayers(withGlyphs, variant));
  const style = { version: 8, sources, layers };
  if (withGlyphs) style.glyphs = absUrl(cfg.glyphs_url);
  return style;
}

function aircraftImage(color, size = 40) {
  const c = document.createElement('canvas');
  c.width = size;
  c.height = size;
  const g = c.getContext('2d');
  const s = size / 40;
  g.beginPath();
  g.moveTo(20 * s, 3 * s);
  g.lineTo(33 * s, 35 * s);
  g.lineTo(20 * s, 28 * s);
  g.lineTo(7 * s, 35 * s);
  g.closePath();
  g.lineJoin = 'round';
  g.lineWidth = 3 * s;
  g.strokeStyle = '#0b1417';
  g.stroke();
  g.fillStyle = color;
  g.fill();
  return g.getImageData(0, 0, size, size);
}

function addAircraftImages(map) {
  for (const b of ALT_BANDS) {
    const id = `ac-${b.key}`;
    if (!map.hasImage(id)) map.addImage(id, aircraftImage(b.color), { pixelRatio: 2 });
  }
  if (!map.hasImage('ac-bg')) map.addImage('ac-bg', aircraftImage('#8aa19c'), { pixelRatio: 2 });
}

// ── Feature helpers ──────────────────────────────────────────────────────
export function altBand(p) {
  if (p?.on_ground) return 'gnd';
  const a = Number(p?.alt_baro_ft);
  if (p?.alt_baro_ft == null || !Number.isFinite(a)) return 'unk';
  for (const b of ALT_BANDS) if (b.max != null && a < b.max) return b.key;
  return 'b5';
}

// Map labels are glyph-rendered (never HTML) but RF text is still clamped to printable ASCII
// so hostile callsigns cannot pull odd glyph ranges or spoof with look-alike characters.
const mapLabel = s => String(s || '').replace(/[^\x20-\x7e]/g, '').trim().slice(0, 12);

function dirBand(hz) {
  const f = Number(hz);
  return DIR_BANDS.find(b => f >= b.lo && f <= b.hi)?.key || 'other';
}

function lowerBound(pts, t) {
  let lo = 0;
  let hi = pts.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (pts[mid].t < t) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

const finiteOrNull = v => (v != null && v !== '' && Number.isFinite(Number(v)) ? Number(v) : null);

// One physical flight and a replay/virtual flight can share an ICAO under source=all.
export const aircraftKey = (icao, source) => `${String(icao || '').toLowerCase()}|${source || ''}`;

function lerpAngle(a, b, f) {
  const d = ((((b - a) % 360) + 540) % 360) - 180;
  return (a + d * f + 360) % 360;
}

// Splits points into runs at dt > gap. When the server strided the track evenly the effective
// spacing widens, so the threshold grows with the median step instead of inventing gaps. Only
// the server's points_downsampled flag says striding happened; a track that naturally has
// exactly max_points_per_aircraft points keeps the plain gap threshold.
export function buildTrackModel(resp, opts = {}) {
  const gapMs = (Number(resp?.gap_break_secs) || DEFAULT_GAP_SECS) * 1000;
  const maxPts = Number(resp?.max_points_per_aircraft) || Infinity;
  return (resp?.aircraft || [])
    .map(ac => {
      const pts = (ac.points || [])
        .map(p => ({ ...p, t: Date.parse(p.ts), lat: Number(p.lat), lon: Number(p.lon) }))
        .filter(p => Number.isFinite(p.t) && Number.isFinite(p.lat) && Number.isFinite(p.lon))
        .sort((a, b) => a.t - b.t);
      if (!pts.length) return null;
      let thr = gapMs;
      let strided = false;
      if (resp?.points_downsampled === true && pts.length >= maxPts && pts.length > 2) {
        const dts = [];
        for (let i = 1; i < pts.length; i++) dts.push(pts[i].t - pts[i - 1].t);
        dts.sort((a, b) => a - b);
        thr = Math.max(gapMs, dts[dts.length >> 1] * 3);
        strided = true;
      }
      const runs = [];
      let start = 0;
      for (let i = 1; i <= pts.length; i++) {
        if (i === pts.length || pts[i].t - pts[i - 1].t > thr) {
          runs.push({ s: start, e: i - 1, t0: pts[start].t, t1: pts[i - 1].t });
          start = i;
        }
        if (i < pts.length) pts[i].run = runs.length;
      }
      pts[0].run = 0;
      for (const p of pts) p.band = altBand(p);
      const icao = String(ac.icao_hex || '').toLowerCase();
      const key = aircraftKey(icao, ac.source);
      return {
        icao,
        key,
        source: ac.source,
        squawk: ac.squawk || null,
        orbiting: !!ac.orbiting,
        callsign: aircraftCallsign(ac),
        pts,
        runs,
        thrMs: thr,
        strided,
        bg: opts.bgExclude && key === opts.bgExclude ? null : !!opts.bg,
      };
    })
    .filter(ac => ac && ac.bg !== null);
}

function chunksToFeatures(ac, pts, extra, out) {
  if (pts.length < 2) return;
  const props = band => ({ icao: ac.icao, key: ac.key, source: ac.source || '', band, ...extra });
  const coords = unwrapLonCoords(pts.map(p => [p.lon, p.lat]));
  let cur = [coords[0]];
  let band = pts[1].band;
  for (let i = 1; i < pts.length; i++) {
    const p = pts[i];
    if (p.band !== band && cur.length >= 2) {
      out.push({ type: 'Feature', properties: props(band), geometry: { type: 'LineString', coordinates: cur } });
      cur = [cur[cur.length - 1]];
      band = p.band;
    }
    cur.push(coords[i]);
  }
  if (cur.length >= 2) out.push({ type: 'Feature', properties: props(band), geometry: { type: 'LineString', coordinates: cur } });
}

function trailFeatures(model, fromT, toT, head, flags) {
  const out = [];
  for (const ac of model) {
    const extra = { focus: flags.focus === ac.icao ? 1 : 0, bg: ac.bg ? 1 : 0, stale: 0 };
    const lo = Number.isFinite(fromT) ? lowerBound(ac.pts, fromT) : 0;
    const hiExcl = Number.isFinite(toT) ? lowerBound(ac.pts, toT + 1) : ac.pts.length;
    if (hiExcl - lo < 1) continue;
    let seg = [];
    let runId = ac.pts[lo].run;
    for (let i = lo; i < hiExcl; i++) {
      const p = ac.pts[i];
      if (p.run !== runId) {
        chunksToFeatures(ac, seg, extra, out);
        seg = [];
        runId = p.run;
      }
      seg.push(p);
    }
    const h = head?.get(ac.key);
    if (h && h.run === runId) seg.push(h);
    chunksToFeatures(ac, seg, extra, out);
  }
  return out;
}

function headFeature(ac, p, extra) {
  const hdg = finiteOrNull(p.track_deg);
  const label = mapLabel(ac.callsign) || ac.icao.toUpperCase();
  return {
    type: 'Feature',
    properties: {
      icao: ac.icao,
      key: ac.key,
      source: ac.source || '',
      label,
      band: p.band,
      hdg: hdg ?? 0,
      has_hdg: hdg != null ? 1 : 0,
      bg: ac.bg ? 1 : 0,
      ...extra,
    },
    geometry: { type: 'Point', coordinates: [p.lon, p.lat] },
  };
}

// Position at cursor, only inside a run (consecutive points ≤ gap apart); else null.
function positionAt(ac, c) {
  const pts = ac.pts;
  const idx = lowerBound(pts, c + 1) - 1;
  if (idx < 0) return null;
  const a = pts[idx];
  const run = ac.runs[a.run];
  if (idx < run.e) {
    const b = pts[idx + 1];
    const f = b.t > a.t ? (c - a.t) / (b.t - a.t) : 0;
    const ha = finiteOrNull(a.track_deg);
    const hb = finiteOrNull(b.track_deg);
    const altA = Number(a.alt_baro_ft);
    const altB = Number(b.alt_baro_ft);
    const alt = a.alt_baro_ft != null && b.alt_baro_ft != null && Number.isFinite(altA) && Number.isFinite(altB)
      ? altA + (altB - altA) * f
      : (a.alt_baro_ft ?? b.alt_baro_ft ?? null);
    const gsA = finiteOrNull(a.gs_kt);
    const gsB = finiteOrNull(b.gs_kt);
    const gs = gsA != null && gsB != null ? gsA + (gsB - gsA) * f : (gsA ?? gsB);
    const p = {
      t: c,
      lat: a.lat + (b.lat - a.lat) * f,
      lon: normLon(a.lon + lonDelta(a.lon, b.lon) * f),
      track_deg: ha != null && hb != null ? lerpAngle(ha, hb, f) : (ha ?? hb),
      alt_baro_ft: alt,
      gs_kt: gs,
      on_ground: f < 0.5 ? a.on_ground : b.on_ground,
      receiver_id: f < 0.5 ? a.receiver_id : b.receiver_id,
      run: a.run,
      interpolated: true,
    };
    p.band = altBand(p);
    return p;
  }
  // Single-point runs get a ±5 s presence so an isolated report is still visible when crossed.
  if (run.s === run.e && Math.abs(c - a.t) <= 5000) return a;
  if (c === a.t) return a;
  return null;
}

function orbitFeatures(anomalies) {
  const out = [];
  for (const a of anomalies || []) {
    const m = a?.metadata || {};
    if (m.anomaly_kind !== 'orbit') continue;
    const lat = Number(m.centroid_lat);
    const lon = Number(m.centroid_lon);
    const km = Number(m.bbox_km);
    if (!Number.isFinite(lat) || !Number.isFinite(lon) || !Number.isFinite(km) || km <= 0) continue;
    const icao = String(m.icao_hex || '').replace(/[^0-9a-f]/gi, '').slice(0, 6).toUpperCase();
    out.push(orbitBoxFeature(lat, lon, km, `orbit ${icao} · ${fmtNum(m.turns, 1)} turns`));
  }
  return out;
}

function orbitBoxFeature(lat, lon, km, label) {
  const halfLat = km / 2 / 111.32;
  const halfLon = halfLat / Math.max(0.2, Math.cos((lat * Math.PI) / 180));
  return {
    type: 'Feature',
    properties: { label: String(label).replace(/[^\x20-\x7e\u00b7]/g, '') },
    geometry: {
      type: 'LineString',
      coordinates: [
        [lon - halfLon, lat + halfLat], [lon + halfLon, lat + halfLat], [lon + halfLon, lat - halfLat],
        [lon - halfLon, lat - halfLat], [lon - halfLon, lat + halfLat],
      ],
    },
  };
}

function exclusionFeatures(polys) {
  return (polys || [])
    .map(p => {
      const ring = (p.vertices || []).filter(v => Array.isArray(v) && Number.isFinite(v[0]) && Number.isFinite(v[1]));
      if (ring.length < 3) return null;
      const closed = ring[0][0] === ring[ring.length - 1][0] && ring[0][1] === ring[ring.length - 1][1] ? ring : [...ring, ring[0]];
      return { type: 'Feature', properties: { name: p.name || 'exclusion', feature_kind: 'exclusion' }, geometry: { type: 'Polygon', coordinates: [closed] } };
    })
    .filter(Boolean);
}

function liveReceiverState(rx) {
  const fleetRx = (state.fleet?.receivers || []).find(r => r.receiver_id === rx.receiver_id);
  const connected = fleetRx ? !!fleetRx.connected : !!rx.connected;
  const rstate = fleetRx?.state || rx.state || '';
  return { online: connected && rstate !== 'faulted', state: rstate };
}

function receiverFeatures(ov) {
  return (ov?.receivers || [])
    .filter(r => Number.isFinite(r.lat) && Number.isFinite(r.lon))
    .filter(r => state.source === 'all' || (r.source || (r.is_virtual ? 'virtual' : 'physical')) === state.source)
    .map(r => {
      const live = liveReceiverState(r);
      return {
        type: 'Feature',
        properties: {
          id: r.receiver_id,
          label: mapLabel(r.site_tag || r.receiver_id).toUpperCase() || 'RX',
          online: live.online ? 1 : 0,
        },
        geometry: { type: 'Point', coordinates: [r.lon, r.lat] },
      };
    });
}

function directoryFeatures(ov) {
  const now = Date.now();
  return (ov?.directory_pins || [])
    .filter(p => Number.isFinite(p.lat) && Number.isFinite(p.lon))
    .map((p, i) => {
      const verified = p.verified_at ? Date.parse(p.verified_at) : NaN;
      return {
        type: 'Feature',
        properties: {
          idx: i,
          band: dirBand(p.freq_hz),
          recent: Number.isFinite(verified) && now - verified < 24 * 3600_000 ? 1 : 0,
          short: mapLabel(p.label || fmtMHz(p.freq_hz)),
        },
        geometry: { type: 'Point', coordinates: [p.lon, p.lat] },
      };
    });
}

function qthOf(ov, cfg) {
  const rxs = (ov?.receivers || []).filter(r => Number.isFinite(r.lat) && Number.isFinite(r.lon));
  const pick = rxs.find(r => !r.is_virtual && liveReceiverState(r).online) || rxs.find(r => !r.is_virtual) || rxs[0];
  if (pick) return { lat: pick.lat, lon: pick.lon, label: pick.site_tag || pick.receiver_id };
  const c = cfg?.site_center;
  if (c && c.lat != null && c.lon != null && Number.isFinite(Number(c.lat)) && Number.isFinite(Number(c.lon))) return { lat: Number(c.lat), lon: Number(c.lon), label: 'site' };
  return { ...DEFAULT_CENTER, label: 'site' };
}

// ── Popups (every RF-derived string escaped) ─────────────────────────────
function popupEl(html, buttons = []) {
  const el = document.createElement('div');
  el.className = 'mx-pop';
  el.innerHTML = html;
  for (const b of buttons) {
    const btn = document.createElement('button');
    btn.type = 'button';
    btn.className = b.className ? `mx-pop-btn ${b.className}` : 'mx-pop-btn';
    btn.textContent = b.label;
    if (b.title) btn.title = b.title;
    if (b.disabled) btn.disabled = true;
    else btn.onclick = b.onClick;
    el.appendChild(btn);
  }
  return el;
}

function kv(rows) {
  return `<dl>${rows.filter(r => r && r[1] != null && r[1] !== '').map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v)}</dd>`).join('')}</dl>`;
}

function findSightingForIcao(icao, source, tMs) {
  const pool = [...(state.sightings || []), ...(state.unfilteredSightings || [])];
  const matches = pool.filter(s =>
    s.kind === 'flight' &&
    String(s.summary?.icao_hex || '').toLowerCase() === icao &&
    (!source || recordSource(s) === source)
  );
  if (!matches.length) return null;
  const dist = s => {
    const a = Date.parse(s.started_at);
    const z = Date.parse(s.last_seen_at) || a;
    if (!Number.isFinite(tMs)) return -z;
    return tMs < a ? a - tMs : tMs > z ? tMs - z : 0;
  };
  return matches.sort((x, y) => dist(x) - dist(y))[0];
}

function aircraftPopup(ac, p) {
  const cs = ac.callsign;
  const alt = p?.on_ground ? 'ground' : (p?.alt_baro_ft != null && Number.isFinite(Number(p.alt_baro_ft)) ? `${Math.round(p.alt_baro_ft).toLocaleString()} ft` : 'unknown');
  const gs = p?.gs_kt != null && Number.isFinite(Number(p.gs_kt)) ? `${Math.round(p.gs_kt)} kt` : '—';
  const trk = p?.track_deg != null && Number.isFinite(Number(p.track_deg)) ? `${Math.round(p.track_deg)}°` : '—';
  const html =
    `<div class="mx-pop-h"><strong>${esc(cs || ac.icao.toUpperCase())}</strong><span>${esc(ac.icao.toUpperCase())}</span></div>` +
    (cs ? '<div class="mx-pop-note">Callsign is untrusted RF content</div>' : '') +
    kv([
      ['Squawk', ac.squawk || '—'],
      ['Altitude', alt],
      ['Ground speed', gs],
      ['Track', trk],
      ['Receiver', p?.receiver_id || '—'],
      ['Position', p ? `${fmtUtcSec(p.t)}${p.interpolated ? ' (interp.)' : ''}` : '—'],
      ['Grid', p ? latLonToMaidenhead(p.lat, p.lon) : '—'],
      ['Points', `${ac.pts.length.toLocaleString()} in ${ac.runs.length} span${ac.runs.length === 1 ? '' : 's'}${ac.strided ? ' (strided)' : ''}`],
      ['Orbiting', ac.orbiting ? 'yes' : ''],
      ['Source', ac.source],
    ]);
  const sighting = findSightingForIcao(ac.icao, ac.source, p?.t);
  const buttons = sighting
    ? [{ label: 'Open sighting ↗', onClick: () => actions.jumpToSighting(sighting.id) }]
    : [{ label: 'Search sightings ↗', onClick: () => actions.searchSightings(ac.icao) }];
  return popupEl(html, buttons);
}

function receiverPopup(rx) {
  const live = liveReceiverState(rx);
  return popupEl(
    `<div class="mx-pop-h"><strong>${esc(rx.receiver_id)}</strong><span class="${live.online ? 'ok' : 'bad'}">${live.online ? 'online' : 'offline'}</span></div>` +
      kv([
        ['Site', rx.site_tag || '—'],
        ['Node', rx.node_id || '—'],
        ['Antenna', rx.antenna_desc || '—'],
        ['Grid', rx.maidenhead || latLonToMaidenhead(rx.lat, rx.lon)],
        ['Position', `${fmtNum(rx.lat, 4)}, ${fmtNum(rx.lon, 4)}`],
        ['State', live.state || '—'],
        ['Source', rx.source || (rx.is_virtual ? 'virtual' : 'physical')],
        ['Tuned', rx.status?.center_freq_hz ? fmtMHz(rx.status.center_freq_hz) : ''],
      ])
  );
}

function fmtRepeaterOffset(hz) {
  const n = Number(hz);
  if (hz == null || hz === '' || !Number.isFinite(n)) return '';
  if (n === 0) return 'simplex';
  return `${n > 0 ? '+' : '-'}${(Math.abs(n) / 1e6).toFixed(3)} MHz`;
}

function fmtTone(p) {
  const tone = v => (Number.isFinite(Number(v)) && Number(v) > 0 ? `${Number(v).toFixed(1)} Hz` : '');
  const dcs = Number.isFinite(Number(p.dcs_code)) && p.dcs_code !== null && p.dcs_code !== '' ? `D${String(Math.trunc(Number(p.dcs_code))).padStart(3, '0')}` : '';
  const mode = String(p.tone_mode || 'none').toLowerCase();
  if (mode === 'tone') return tone(p.tx_ctcss_hz) ? `PL ${tone(p.tx_ctcss_hz)} (TX)` : 'PL';
  if (mode === 'tsql') return `TSQL ${tone(p.rx_ctcss_hz) || tone(p.tx_ctcss_hz)}`.trim();
  if (mode === 'dcs') return dcs ? `DCS ${dcs}` : 'DCS';
  if (mode === 'cross') return ['Cross', tone(p.tx_ctcss_hz) && `TX ${tone(p.tx_ctcss_hz)}`, tone(p.rx_ctcss_hz) && `RX ${tone(p.rx_ctcss_hz)}`, dcs].filter(Boolean).join(' · ');
  return '';
}

function directoryPopup(p) {
  const callsign = String(p.callsign || '').trim();
  const sponsor = String(p.sponsor || '').trim();
  const band = dirBand(p.freq_hz) === 'other' ? '' : dirBand(p.freq_hz);
  const cover = findCoveringReceiver(p.freq_hz, state.fleet, { mode: p.mode, bwHz: p.bw_hz, source: state.source });
  return popupEl(
    `<div class="mx-pop-h"><strong>${esc(callsign || p.label || fmtMHz(p.freq_hz))}</strong><span>${esc(fmtMode(p.mode))}</span></div>` +
      kv([
        ['Frequency', fmtMHz(p.freq_hz, 4)],
        ['Offset', fmtRepeaterOffset(p.offset_hz)],
        ['Tone', fmtTone(p)],
        ['Label', callsign ? p.label || '' : ''],
        ['Sponsor', sponsor],
        ['Profile', p.profile_name || '—'],
        ['Grid', p.maidenhead || latLonToMaidenhead(p.lat, p.lon)],
        ['Last-heard SNR', p.last_heard_snr_db != null ? `+${fmtNum(p.last_heard_snr_db, 1)} dB` : '—'],
        ['Verified', p.verified_at ? `${fmtUtcDateSec(p.verified_at)} (${fmtDateClock(p.verified_at)} local)` : 'unverified'],
      ]),
    [
      ...(cover
        ? [{
            label: 'Listen Live',
            className: 'mx-pop-ll',
            title: `Passive tap on ${cover.receiverId} · never retunes`,
            onClick: () => actions.startLiveAudio({
              receiverId: cover.receiverId,
              freqHz: p.freq_hz,
              mode: p.mode,
              bwHz: p.bw_hz,
              label: [callsign, p.label].filter(Boolean).join(' · '),
            }),
          }]
        : []),
      { label: 'Filter sightings ↗', onClick: () => actions.filterSightings(p.freq_hz, band) },
      { label: 'Open Dossier ↗', onClick: () => actions.openStationDossier({ callsign, freqHz: p.freq_hz }) },
    ]
  );
}

function aviationPopup(props) {
  if (props.feature_kind === 'airport') {
    return popupEl(
      `<div class="mx-pop-h"><strong>${esc(props.icao || '')}</strong><span>airport</span></div>` +
        kv([['Name', props.name], ['Elevation', props.elevation_ft != null ? `${Math.round(props.elevation_ft)} ft` : ''], ['Tower', props.tower_mhz ? `${fmtNum(props.tower_mhz, 3)} MHz` : '']])
    );
  }
  if (props.feature_kind === 'airspace') {
    const floor = props.floor_ft === 0 || props.floor_ref === 'SFC' ? 'SFC' : `${props.floor_ft ?? '?'} ft`;
    return popupEl(
      `<div class="mx-pop-h"><strong>Class ${esc(props.class || '?')}</strong><span>airspace</span></div>` +
        kv([['Name', props.name], ['Floor', floor], ['Ceiling', props.ceiling_ft != null ? `${props.ceiling_ft} ft ${props.ceiling_ref || ''}`.trim() : '']])
    );
  }
  if (props.feature_kind === 'runway') {
    return popupEl(`<div class="mx-pop-h"><strong>${esc(props.label || props.name || 'Runway')}</strong><span>runway</span></div>` + kv([['Length', props.length_ft ? `${Math.round(props.length_ft).toLocaleString()} ft` : '']]));
  }
  return popupEl(`<div class="mx-pop-h"><strong>${esc(props.name || 'Exclusion zone')}</strong><span>exclusion</span></div>`);
}

function aprsStationPopup(st) {
  const freqHz = Number(st.freq_hz) > 0 ? Number(st.freq_hz) : APRS_FREQ_HZ;
  // The station's own provenance gates the tap: a replay station never listens live under Source: All.
  const source = st.source ? recordSource(st) : state.source;
  const cover = findCoveringReceiver(freqHz, state.fleet, { mode: 'nfm', source });
  const dossierCall = st.base_callsign || st.callsign || '';
  const el = popupEl(
    aprsStationPopupHtml(st, { sourceBadge: sourceBadgeHtml(st.source, { showPhysical: true, dark: true }) }),
    [
      { label: 'Station Dossier ↗', onClick: () => actions.openStationDossier({ callsign: dossierCall, freqHz }) },
      cover
        ? {
            label: `Listen Live ${fmtMHz(freqHz, 3)}`,
            className: 'mx-pop-ll',
            title: `Passive tap on ${cover.receiverId} · never retunes`,
            onClick: () => actions.startLiveAudio({ receiverId: cover.receiverId, freqHz, mode: 'nfm', label: `APRS · ${st.callsign || ''}` }),
          }
        : { label: `Listen Live ${fmtMHz(freqHz, 3)}`, className: 'mx-pop-ll', disabled: true, title: 'No connected receiver span covers this frequency' },
    ]
  );
  el.classList.add('mx-pop-aprs');
  return el;
}

// Spot-only pins (TX heard but no aggregated arc) render through the same popup as an arc.
// pin: the spot-only map pin's properties, which aggregate every spot from that TX.
function spotAsArc(sp, pin = {}) {
  return {
    ...sp,
    best_snr_db: finiteOrNull(pin.best_snr_db) ?? sp.snr_db,
    last_snr_db: sp.snr_db,
    spot_count: finiteOrNull(pin.spot_count) ?? 1,
    last_heard: sp.ts,
  };
}

function propPopup(arc, spot) {
  // The record's own provenance gates the tap: replay never listens live, even under Source: All.
  const el = popupEl(propPopupHtml(arc, { spot, sourceBadge: sourceBadgeHtml(arc.source, { showPhysical: true, dark: true }) }));
  el.classList.add('mx-pop-aprs', 'mx-pop-prop');
  const dossier = el.querySelector('[data-prop-act="dossier"]');
  if (dossier && !dossier.disabled) {
    dossier.onclick = () => actions.openStationDossier({ callsign: dossier.dataset.call, freqHz: Number(dossier.dataset.freq) || null });
  }
  const listen = el.querySelector('[data-prop-act="listen"]');
  if (listen && !listen.disabled && listen.dataset.rx && recordSource(arc) !== 'replay') {
    listen.onclick = () => actions.startLiveAudio({
      receiverId: listen.dataset.rx,
      freqHz: Number(listen.dataset.freq),
      mode: 'usb',
      label: `${String(arc.mode || 'HF').toUpperCase()} · ${arc.tx_callsign || ''}`.slice(0, 80),
    });
  }
  return el;
}

function propHoverEl(arc) {
  const snr = finiteOrNull(arc.best_snr_db);
  const km = finiteOrNull(arc.distance_km);
  return popupEl(
    `<div class="mx-pop-h"><strong>${esc(arc.tx_callsign || 'Unknown TX')}</strong><span>${esc([String(arc.mode || '').toUpperCase(), propBandKey(arc.band)].filter(Boolean).join(' · '))}</span></div>` +
      kv([
        ['Grid', arc.tx_grid || ''],
        ['Best SNR', snr != null ? `${fmtNum(snr, 0)} dB` : ''],
        ['Distance', km != null ? `${fmtNum(km, 0)} km` : ''],
        ['Receiver', arc.receiver_id || ''],
      ]) +
      '<div class="mx-pop-note">Untrusted RF · click for details</div>'
  );
}

// ── Main Map tab state ───────────────────────────────────────────────────
const M = {
  built: false,
  initPromise: null,
  map: null,
  ready: false,
  cfg: null,
  styleMode: null,
  failed: null,
  overlays: null,
  tracks: null,
  model: [],
  liveTrails: null,
  tracksSeq: 0,
  tracksAbort: null,
  aprs: null,
  aprsSeq: 0,
  aprsAbort: null,
  prop: null,
  propSeq: 0,
  propAbort: null,
  overlaysSeq: 0,
  tracksAt: 0,
  tracksErr: null,
  win: null,
  override: null,
  focusIcao: null,
  pendingFit: false,
  pendingCenter: null,
  live: true,
  playing: false,
  speed: 1,
  cursorMs: null,
  raf: 0,
  lastFrame: 0,
  lastTrailAt: 0,
  heads: new Map(),
  layers: loadLayerPrefs(),
  popup: null,
  hoverPopup: null,
  hoverOwner: null,
  pulseTimer: null,
  ruler: { active: false, a: null, b: null, hover: null },
  voice: { fromMs: null, toMs: null, items: [], seq: 0, timer: null, abort: null, inflight: false, err: null, errAt: 0 },
  drawerOpen: true,
  airbandOnly: true,
  autoPlay: false,
  autoAudio: null,
  nearKey: '',
  els: {},
};

function loadLayerPrefs() {
  const prefs = Object.fromEntries(LAYER_DEFS.map(l => [l.key, l.on]));
  try {
    const saved = JSON.parse(localStorage.getItem(LAYER_PREF_KEY) || '{}');
    for (const k of Object.keys(prefs)) if (typeof saved[k] === 'boolean') prefs[k] = saved[k];
  } catch (_) {}
  return prefs;
}

function layerOn(key) {
  return !!M.layers[key];
}

const isMapVisible = () => state.mode === MODE_MAP;

function setSource(map, id, data) {
  if (!map) return;
  try {
    map.getSource(id)?.setData(data || EMPTY_FC);
  } catch (_) {}
}

function currentWindow() {
  if (M.override) return M.override;
  const w = getWindowIso(MAX_TRACK_WINDOW_MINS / 60);
  return { fromMs: w.fromMs, toMs: w.toMs };
}

export function initMapTab() {
  if (M.built) return;
  const root = document.querySelector('#map-view');
  if (!root) return;
  M.built = true;
  root.innerHTML =
    `<div class="mapx">` +
      `<div class="mapx-canvas" id="mapx-canvas"></div>` +
      `<div class="map-notice" id="mapx-notice" hidden></div>` +
      `<aside class="mapx-panel" aria-label="Map layers">` +
        `<div class="mapx-panel-h"><button type="button" class="mx-panel-toggle" id="mx-panel-toggle" aria-expanded="true">Layers</button><span class="mx-mode" id="mx-mode">…</span></div>` +
        `<div class="mx-layers" id="mx-layers"></div>` +
        `<div class="mx-legend" id="mx-legend"></div>` +
        `<div class="mx-tools">` +
          `<button type="button" class="mx-tool" id="mx-ruler" aria-pressed="false" title="Click two points; shift-click measures from the QTH">Ruler</button>` +
          `<button type="button" class="mx-tool" id="mx-fit" title="Fit receivers & tracks">Fit</button>` +
        `</div>` +
        `<div class="mx-focus" id="mx-focus" hidden></div>` +
      `</aside>` +
      `<div class="mx-ruler-readout" id="mx-ruler-readout" hidden></div>` +
      `<aside class="mapx-drawer" id="mx-drawer" aria-label="Heard in this interval">` +
        `<div class="mx-drawer-h">` +
          `<button type="button" class="mx-collapse" id="mx-collapse" aria-expanded="true" title="Collapse drawer">›</button>` +
          `<div><strong>Heard in this interval</strong><span class="mx-drawer-sub">— temporal co-occurrence, not speaker attribution</span></div>` +
        `</div>` +
        `<div class="mx-drawer-opts">` +
          `<label><input type="checkbox" id="mx-autoplay"> Auto-play voice (1×)</label>` +
          `<label><input type="checkbox" id="mx-airband" checked> Airband only</label>` +
        `</div>` +
        `<div class="mx-voice-meta" id="mx-voice-meta"></div>` +
        `<ol class="mx-voice-list" id="mx-voice-list"></ol>` +
      `</aside>` +
      `<div class="mapx-replay" role="group" aria-label="Synchronized UTC replay">` +
        `<button type="button" class="mx-live on" id="mx-live" aria-pressed="true"><i></i>LIVE</button>` +
        `<button type="button" class="mx-play" id="mx-play" aria-label="Play replay">▶</button>` +
        `<select id="mx-speed" aria-label="Replay speed">${SPEEDS.map(s => `<option value="${s}">${s}×</option>`).join('')}</select>` +
        `<div class="mx-scrub">` +
          `<input type="range" id="mx-scrub" aria-label="Replay time (UTC)" min="0" max="1" step="1000" value="1">` +
          `<div class="mx-scrub-ends"><span id="mx-from">—</span><span id="mx-to">—</span></div>` +
        `</div>` +
        `<div class="mx-clock"><strong id="mx-clock">—</strong><small id="mx-clock-local">—</small></div>` +
        `<div class="mx-complete" id="mx-complete" title="ADS-B points returned / points in window">—</div>` +
      `</div>` +
    `</div>`;

  const q = id => root.querySelector(id);
  M.els = {
    canvas: q('#mapx-canvas'), notice: q('#mapx-notice'), mode: q('#mx-mode'), layers: q('#mx-layers'), legend: q('#mx-legend'),
    ruler: q('#mx-ruler'), fit: q('#mx-fit'), focus: q('#mx-focus'), readout: q('#mx-ruler-readout'), drawer: q('#mx-drawer'),
    collapse: q('#mx-collapse'), autoplay: q('#mx-autoplay'), airband: q('#mx-airband'), voiceMeta: q('#mx-voice-meta'),
    voiceList: q('#mx-voice-list'), live: q('#mx-live'), play: q('#mx-play'), speed: q('#mx-speed'), scrub: q('#mx-scrub'),
    from: q('#mx-from'), to: q('#mx-to'), clock: q('#mx-clock'), clockLocal: q('#mx-clock-local'), complete: q('#mx-complete'),
  };
  renderLayerPanel();
  renderLegend();
  bindReplayControls();
  bindDrawer();
  M.els.ruler.onclick = () => setRuler(!M.ruler.active);
  M.els.fit.onclick = () => fitMain(true);
  document.addEventListener('visibilitychange', () => {
    if (document.visibilityState !== 'visible') stopAutoAudio();
  });
}

function renderLayerPanel() {
  const counts = layerCounts();
  M.els.layers.innerHTML = LAYER_DEFS.map(l =>
    `<label class="mx-layer ${layerOn(l.key) ? 'on' : ''}">` +
      `<input type="checkbox" data-layer="${l.key}" ${layerOn(l.key) ? 'checked' : ''}>` +
      `<span>${esc(l.label)}</span><em>${esc(counts[l.key] ?? '')}</em>` +
    `</label>`
  ).join('');
  M.els.layers.querySelectorAll('input[data-layer]').forEach(inp => {
    inp.onchange = () => {
      M.layers[inp.dataset.layer] = inp.checked;
      if (!inp.checked) closeMapPopups();
      try {
        localStorage.setItem(LAYER_PREF_KEY, JSON.stringify(M.layers));
      } catch (_) {}
      applyLayerVisibility();
      if (inp.dataset.layer === 'grid') updateGrid();
      renderLayerPanel();
      syncPulse();
    };
  });
}

function layerCounts() {
  const ov = M.overlays;
  const active = M.live ? M.model.filter(ac => M.heads.get(ac.key) && !M.heads.get(ac.key).stale).length : M.heads.size;
  return {
    aircraft: M.tracks ? `${active}/${M.model.length}` : '',
    receivers: ov ? String(receiverFeatures(ov).length) : '',
    directory: ov ? String((ov.directory_pins || []).filter(p => Number.isFinite(p.lat)).length) : '',
    aprs: aprsStationCount(M.aprs) > 0 ? String(aprsStationCount(M.aprs)) : '',
    propagation: propagationArcCount(M.prop) > 0 ? String(propagationArcCount(M.prop)) : '',
    coverage: M.tracks ? String((M.tracks.coverage_envelopes || []).length) : '',
    rings: '6',
    aviation: ov ? String((ov.aviation_overlays?.features || []).length + (ov.exclusion_polygons || []).length) : '',
    grid: '',
  };
}

function renderLegend() {
  M.els.legend.innerHTML =
    `<div class="mx-legend-h">Altitude</div>` +
    ALT_BANDS.map(b => `<span class="mx-key"><i style="background:${b.color}"></i>${esc(b.label)}</span>`).join('') +
    `<div class="mx-legend-h">Directory band</div>` +
    [...DIR_BANDS, { label: 'Other', color: DIR_OTHER_COLOR }].map(b => `<span class="mx-key"><i class="dot" style="background:${b.color}"></i>${esc(b.label)}</span>`).join('') +
    `<div class="mx-legend-h">APRS</div>` +
    APRS_KINDS.map(k => `<span class="mx-key"><i class="dot" style="background:${k.color}"></i>${esc(k.label)}</span>`).join('') +
    `<span class="mx-key"><i class="dash" style="--c:#4fd1c5"></i>Direct</span>` +
    `<span class="mx-key"><i class="dash" style="--c:#e6c35a"></i>Digipeated</span>` +
    `<div class="mx-legend-h">HF band (FT8/FT4/WSPR)</div>` +
    PROP_BANDS.map(b => `<span class="mx-key"><i class="dot" style="background:${PROP_BAND_COLORS[b]}"></i>${esc(b)}</span>`).join('');
}

function hideHover(owner) {
  if (owner && M.hoverOwner !== owner) return;
  M.hoverPopup?.remove();
  M.hoverOwner = null;
}

function showHover(owner, lngLat, el) {
  if (!M.hoverPopup) {
    M.hoverPopup = new window.maplibregl.Popup({ closeButton: false, closeOnClick: false, className: 'mx-popup mx-hover', maxWidth: '260px', offset: 12 });
  }
  M.hoverOwner = owner;
  M.hoverPopup.setLngLat(lngLat).setDOMContent(el).addTo(M.map);
}

function closeMapPopups() {
  M.popup?.remove();
  hideHover();
}

function applyLayerVisibility() {
  const map = M.map;
  if (!map || !M.ready) return;
  for (const [key, ids] of Object.entries(LAYER_GROUPS)) {
    for (const id of ids) {
      if (map.getLayer(id)) map.setLayoutProperty(id, 'visibility', layerOn(key) ? 'visible' : 'none');
    }
  }
}

async function ensureMainMap() {
  if (M.map || M.failed) return;
  if (M.initPromise) return M.initPromise;
  M.initPromise = (async () => {
    const cfg = await loadMapConfig();
    M.cfg = cfg;
    if (!libsReady()) {
      showNotice('Map library not loaded', 'The vendored MapLibre bundle (/vendor/maplibre-gl.js) did not load. Overlay data is still available via the API.');
      M.failed = 'maplibre missing';
      return;
    }
    const gl = webglAvailable();
    if (gl !== true) {
      showNotice('Map unavailable — WebGL could not be initialised', `${gl}. Sightings, Spectrum and Fleet keep working; enable hardware acceleration to use the map.`);
      M.failed = gl;
      return;
    }
    const ok = await probeBasemap(cfg);
    M.styleMode = ok ? 'pmtiles' : 'fallback';
    const center = cfg.site_center || DEFAULT_CENTER;
    try {
      M.map = new window.maplibregl.Map({
        container: M.els.canvas,
        style: buildStyle(cfg, M.styleMode, 'main'),
        center: [Number(center.lon) || DEFAULT_CENTER.lon, Number(center.lat) || DEFAULT_CENTER.lat],
        zoom: Number(cfg.default_zoom) || 9.5,
        maxZoom: 16,
        minZoom: 3,
        dragRotate: false,
        pitchWithRotate: false,
        touchPitch: false,
        fadeDuration: 0,
        attributionControl: M.styleMode === 'pmtiles' ? { compact: true } : false,
      });
    } catch (err) {
      showNotice('Map unavailable — WebGL could not be initialised', err.message || String(err));
      M.failed = err.message || 'init failed';
      M.map = null;
      return;
    }
    const map = M.map;
    map.addControl(new window.maplibregl.NavigationControl({ showCompass: false }), 'top-left');
    map.addControl(new window.maplibregl.ScaleControl({ unit: 'nautical' }), 'bottom-left');
    map.on('error', onMapError);
    map.on('styleimagemissing', () => addAircraftImages(map));
    map.on('load', () => {
      addAircraftImages(map);
      M.ready = true;
      applyLayerVisibility();
      pushAll();
      fitMain(false);
    });
    map.on('style.load', () => {
      if (!M.ready) return;
      addAircraftImages(map);
      applyLayerVisibility();
      pushAll();
    });
    map.on('moveend', () => updateGrid());
    bindMapInteractions(map);
    updateModeBadge();
  })();
  return M.initPromise;
}

let loggedErrors = 0;
function onMapError(e) {
  const srcId = e?.sourceId || e?.source?.id;
  if (srcId === 'basemap' && M.styleMode === 'pmtiles') {
    M.styleMode = 'fallback';
    updateModeBadge('basemap failed to load — offline graticule');
    try {
      M.map.setStyle(buildStyle(M.cfg, 'fallback', 'main'), { diff: false });
    } catch (_) {}
    return;
  }
  if (loggedErrors++ < 3) console.warn('map:', e?.error?.message || e);
}

function updateModeBadge(note) {
  if (!M.els.mode) return;
  const glyphs = M.cfg?.glyphs_available ? '' : ' · no labels';
  M.els.mode.textContent = M.styleMode === 'pmtiles' ? `basemap${glyphs}` : `graticule${glyphs}`;
  M.els.mode.title = note || (M.styleMode === 'pmtiles'
    ? 'Self-hosted PMTiles basemap'
    : 'No basemap.pmtiles mounted — dark graticule with aviation overlays');
  M.els.mode.classList.toggle('warn', M.styleMode !== 'pmtiles');
}

function showNotice(title, detail) {
  const n = M.els.notice;
  if (!n) return;
  n.hidden = false;
  n.innerHTML = `<strong>${esc(title)}</strong><span>${esc(detail)}</span>`;
}

function pushAll() {
  const map = M.map;
  if (!map || !M.ready) return;
  const ov = M.overlays;
  if (ov) {
    setSource(map, 'ov-aviation', ov.aviation_overlays || EMPTY_FC);
    setSource(map, 'ov-exclusion', { type: 'FeatureCollection', features: exclusionFeatures(ov.exclusion_polygons) });
    setSource(map, 'ov-receivers', { type: 'FeatureCollection', features: receiverFeatures(ov) });
    setSource(map, 'ov-directory', { type: 'FeatureCollection', features: directoryFeatures(ov) });
    const qth = qthOf(ov, M.cfg);
    setSource(map, 'ov-rings', buildLosRingsGeoJson(qth.lat, qth.lon, [10000, 35000], { rangeNm: [25, 50, 100, 150] }));
  }
  if (M.tracks) {
    const env = { type: 'FeatureCollection', features: (M.tracks.coverage_envelopes || []).flatMap(e => buildMeasuredEnvelopeGeoJson(e).features) };
    setSource(map, 'ov-coverage', env);
    setSource(map, 'ov-orbits', { type: 'FeatureCollection', features: orbitFeatures(M.tracks.anomalies) });
  }
  pushAprs();
  pushProp();
  updateGrid();
  renderRuler();
  renderFrame(true);
  syncPulse();
}

function pushAprs() {
  const map = M.map;
  if (!map || !M.ready) return;
  const g = buildAprsGeoJson(M.aprs);
  setSource(map, 'ov-aprs-stations', g.stations);
  setSource(map, 'ov-aprs-tracks', g.tracks);
  setSource(map, 'ov-aprs-arcs', g.arcs);
}

function pushProp() {
  const map = M.map;
  if (!map || !M.ready) return;
  const g = buildPropagationGeoJson(M.prop);
  setSource(map, 'ov-prop-arcs', g.arcs);
  setSource(map, 'ov-prop-spots', g.spots);
}

function updateGrid() {
  const map = M.map;
  if (!map || !M.ready) return;
  if (!layerOn('grid')) {
    setSource(map, 'ov-grid', EMPTY_FC);
    return;
  }
  setSource(map, 'ov-grid', buildMaidenheadGridGeoJson(map.getBounds(), { subsquares: map.getZoom() >= 8.5 }));
}

function fitMain(includeTracks) {
  const map = M.map;
  if (!map || !M.ready || !window.maplibregl) return;
  if (M.pendingCenter) {
    const c = M.pendingCenter;
    M.pendingCenter = null;
    map.jumpTo({ center: [c.lon, c.lat], zoom: Math.max(map.getZoom(), 11) });
    return;
  }
  const pts = [];
  if (M.focusIcao) {
    const ac = M.model.find(a => a.icao === M.focusIcao);
    if (ac) for (const p of ac.pts) pts.push([p.lon, p.lat]);
  }
  if (!pts.length) {
    for (const r of M.overlays?.receivers || []) if (Number.isFinite(r.lat) && Number.isFinite(r.lon)) pts.push([r.lon, r.lat]);
    if (includeTracks) for (const h of M.heads.values()) if (!h.stale) pts.push([h.lon, h.lat]);
  }
  if (!pts.length) return;
  const b = new window.maplibregl.LngLatBounds(pts[0], pts[0]);
  for (const p of pts) b.extend(p);
  const single = pts.length === 1 || (b.getEast() - b.getWest() < 0.01 && b.getNorth() - b.getSouth() < 0.01);
  if (single) map.jumpTo({ center: b.getCenter(), zoom: Math.max(map.getZoom(), 9) });
  else {
    const wide = map.getContainer().clientWidth >= 900;
    const padding = wide ? { top: 60, bottom: 110, left: 290, right: M.drawerOpen ? 360 : 60 } : 30;
    map.fitBounds(b, { padding, maxZoom: 12, duration: 0 });
  }
}

// ── Data loading ─────────────────────────────────────────────────────────
const isAbort = err => err?.name === 'AbortError';

// Source/range changes must strand every request issued under the old selection, even while
// the Map tab is hidden: a late response must never commit data or stamp the cache fresh.
function invalidateMapRequests() {
  M.tracksSeq++;
  M.tracksAbort?.abort();
  M.tracksAbort = null;
  M.tracksAt = 0;
  M.overlaysSeq++;
  M.aprsSeq++;
  M.aprsAbort?.abort();
  M.aprsAbort = null;
  M.aprs = null;
  pushAprs();
  M.propSeq++;
  M.propAbort?.abort();
  M.propAbort = null;
  M.prop = null;
  pushProp();
  closeMapPopups();
  if (M.els?.layers) renderLayerPanel();
  resetVoice();
}

function resetVoice() {
  const v = M.voice;
  v.seq++;
  v.abort?.abort();
  v.abort = null;
  v.inflight = false;
  clearTimeout(v.timer);
  v.timer = null;
  v.fromMs = null;
  v.toMs = null;
  v.items = [];
  v.err = null;
  v.errAt = 0;
}

// APRS rides alongside the ADS-B refresh but fails soft: a 404 (backend without APRS) or an
// error just empties the layer.
async function loadAprs(win) {
  const seq = ++M.aprsSeq;
  M.aprsAbort?.abort();
  const ctl = new AbortController();
  M.aprsAbort = ctl;
  const qs = new URLSearchParams({
    from: new Date(win.fromMs).toISOString(),
    to: new Date(win.toMs).toISOString(),
    source: state.source,
  });
  let res = null;
  try {
    res = await fetchJson('/api/v1/map/aprs?' + qs.toString(), { signal: ctl.signal });
  } catch (err) {
    if (seq !== M.aprsSeq || isAbort(err)) return;
  }
  if (seq !== M.aprsSeq) return;
  M.aprsAbort = null;
  M.aprs = res && typeof res === 'object' && Array.isArray(res.stations) ? res : null;
  pushAprs();
  renderLayerPanel();
}

// HF propagation arcs (FT8/FT4/WSPR) fail soft exactly like APRS: a 404 or error empties the layer.
async function loadPropagation(win) {
  const seq = ++M.propSeq;
  M.propAbort?.abort();
  const ctl = new AbortController();
  M.propAbort = ctl;
  const qs = new URLSearchParams({
    from: new Date(win.fromMs).toISOString(),
    to: new Date(win.toMs).toISOString(),
    source: state.source,
  });
  let res = null;
  try {
    res = await fetchJson('/api/v1/map/propagation?' + qs.toString(), { signal: ctl.signal });
  } catch (err) {
    if (seq !== M.propSeq || isAbort(err)) return;
  }
  if (seq !== M.propSeq) return;
  M.propAbort = null;
  M.prop = res && typeof res === 'object' && (Array.isArray(res.arcs) || Array.isArray(res.spots)) ? res : null;
  pushProp();
  renderLayerPanel();
}

async function loadTracks() {
  const seq = ++M.tracksSeq;
  M.tracksAbort?.abort();
  const ctl = new AbortController();
  M.tracksAbort = ctl;
  const win = currentWindow();
  loadAprs(win);
  loadPropagation(win);
  const span = win.toMs - win.fromMs;
  const maxPts = span <= 2 * 3600_000 ? 2000 : span <= 6 * 3600_000 ? 1000 : 500;
  const qs = new URLSearchParams({
    from: new Date(win.fromMs).toISOString(),
    to: new Date(win.toMs).toISOString(),
    source: state.source,
    max_points_per_aircraft: String(maxPts),
  });
  try {
    const res = await fetchJson('/api/v1/adsb/tracks?' + qs.toString(), { signal: ctl.signal });
    if (seq !== M.tracksSeq) return;
    M.tracksAbort = null;
    M.tracks = res;
    M.tracksErr = null;
    M.tracksAt = Date.now();
    const fromMs = Date.parse(res.from);
    const toMs = Date.parse(res.to);
    M.win = { fromMs: Number.isFinite(fromMs) ? fromMs : win.fromMs, toMs: Number.isFinite(toMs) ? toMs : win.toMs };
    M.model = buildTrackModel(res);
    M.liveTrails = null;
    if (M.live) M.cursorMs = M.win.toMs;
    else M.cursorMs = Math.min(M.win.toMs, Math.max(M.win.fromMs, M.cursorMs ?? M.win.toMs));
    updateScrubber();
    updateCompleteness();
    pushAll();
    renderLayerPanel();
    if (M.pendingFit) {
      M.pendingFit = false;
      fitMain(false);
    }
    ensureVoiceAround(M.cursorMs, true);
  } catch (err) {
    if (seq !== M.tracksSeq || isAbort(err)) return;
    M.tracksAbort = null;
    M.tracksErr = err.message || 'tracks unavailable';
    updateCompleteness();
  }
}

async function refreshOverlays(force = false) {
  const seq = ++M.overlaysSeq;
  const ov = await loadOverlays(force);
  if (seq !== M.overlaysSeq) return;
  M.overlays = ov;
  pushAll();
  renderLayerPanel();
}

function updateCompleteness() {
  const el = M.els.complete;
  if (!el) return;
  if (M.tracksErr) {
    el.textContent = `tracks: ${M.tracksErr}`;
    el.classList.add('warn');
    return;
  }
  const t = M.tracks;
  if (!t) {
    el.textContent = 'loading…';
    return;
  }
  const raw = Number(t.raw_points) || 0;
  const ret = Number(t.returned_points) || 0;
  const strided = ret < raw;
  el.classList.toggle('warn', !!t.points_truncated);
  el.textContent = `${ret.toLocaleString()} / ${raw.toLocaleString()} pts${t.points_truncated ? ' · window truncated' : strided ? ' · strided' : ''}`;
  el.title = `ADS-B points returned (max ${t.max_points_per_aircraft} per aircraft) / raw points in window${t.points_truncated ? '; the window hit the server point limit, narrow the time range' : ''}. Gap break ${t.gap_break_secs || DEFAULT_GAP_SECS}s.`;
}

// ── Replay engine ────────────────────────────────────────────────────────
function updateScrubber() {
  const s = M.els.scrub;
  if (!s || !M.win) return;
  s.min = String(M.win.fromMs);
  s.max = String(M.win.toMs);
  s.value = String(M.cursorMs ?? M.win.toMs);
  M.els.from.textContent = fmtUtcDateSec(M.win.fromMs);
  M.els.to.textContent = fmtUtcDateSec(M.win.toMs);
}

function renderFrame(forceTrails = false) {
  if (!M.built) return;
  const map = M.map;
  const c = M.live ? M.win?.toMs : M.cursorMs;
  if (Number.isFinite(c)) {
    M.els.clock.textContent = fmtUtcSec(c);
    M.els.clockLocal.textContent = `${fmtClockSec(c)} local`;
    if (document.activeElement !== M.els.scrub) M.els.scrub.value = String(c);
  }
  M.els.live.classList.toggle('on', M.live);
  M.els.live.setAttribute('aria-pressed', String(M.live));
  M.els.play.textContent = M.playing ? 'Ⅱ' : '▶';
  M.els.play.setAttribute('aria-label', M.playing ? 'Pause replay' : 'Play replay');
  updateVoiceHighlight(c);
  if (!map || !M.ready || !M.tracks) return;

  const heads = new Map();
  const headFeats = [];
  const gapMs = (Number(M.tracks.gap_break_secs) || DEFAULT_GAP_SECS) * 1000;
  if (M.live) {
    for (const ac of M.model) {
      const last = ac.pts[ac.pts.length - 1];
      const stale = M.win.toMs - last.t > Math.max(gapMs, ac.thrMs);
      heads.set(ac.key, { ...last, stale });
      headFeats.push(headFeature(ac, last, { focus: ac.icao === M.focusIcao ? 1 : 0, stale: stale ? 1 : 0 }));
    }
    if (!M.liveTrails || forceTrails) {
      M.liveTrails = { type: 'FeatureCollection', features: trailFeatures(M.model, -Infinity, Infinity, null, { focus: M.focusIcao }) };
      setSource(map, 'ov-tracks', M.liveTrails);
    }
  } else {
    for (const ac of M.model) {
      const p = positionAt(ac, c);
      if (!p) continue;
      heads.set(ac.key, p);
      headFeats.push(headFeature(ac, p, { focus: ac.icao === M.focusIcao ? 1 : 0, stale: 0 }));
    }
    const now = performance.now();
    if (forceTrails || now - M.lastTrailAt > TRAIL_REFRESH_MS) {
      M.lastTrailAt = now;
      setSource(map, 'ov-tracks', { type: 'FeatureCollection', features: trailFeatures(M.model, c - TRAIL_MS, c, heads, { focus: M.focusIcao }) });
    }
  }
  const prevActive = M.heads.size;
  M.heads = heads;
  setSource(map, 'ov-aircraft', { type: 'FeatureCollection', features: headFeats });
  if (prevActive !== heads.size || forceTrails) {
    const el = M.els.layers?.querySelector('input[data-layer="aircraft"]')?.parentElement?.querySelector('em');
    if (el) el.textContent = layerCounts().aircraft;
  }
}

function tick(ts) {
  M.raf = 0;
  if (!M.playing || M.live || !M.win) return;
  const dt = M.lastFrame ? Math.min(250, ts - M.lastFrame) : 0;
  M.lastFrame = ts;
  const prev = M.cursorMs;
  M.cursorMs = Math.min(M.win.toMs, M.cursorMs + dt * M.speed);
  maybeAutoPlay(prev, M.cursorMs);
  renderFrame(false);
  ensureVoiceAround(M.cursorMs, false, true);
  if (M.cursorMs >= M.win.toMs) {
    setPlaying(false);
    return;
  }
  M.raf = requestAnimationFrame(tick);
}

function setPlaying(on) {
  M.playing = !!on;
  if (M.playing) {
    if (M.live) enterReplay(M.win ? Math.max(M.win.fromMs, M.win.toMs - 10 * 60_000) : null);
    if (M.win && M.cursorMs >= M.win.toMs) M.cursorMs = M.win.fromMs;
    M.lastFrame = 0;
    if (!M.raf && isMapVisible()) M.raf = requestAnimationFrame(tick);
  } else {
    if (M.raf) cancelAnimationFrame(M.raf);
    M.raf = 0;
    stopAutoAudio();
  }
  renderFrame(true);
}

function enterReplay(cursorMs) {
  M.live = false;
  if (Number.isFinite(cursorMs)) M.cursorMs = cursorMs;
  M.liveTrails = null;
}

function goLive() {
  setPlaying(false);
  M.live = true;
  M.override = null;
  M.focusIcao = null;
  renderFocusChip();
  loadTracks();
}

function seekTo(ms, opts = {}) {
  if (!M.win || !Number.isFinite(ms)) return;
  stopAutoAudio();
  if (M.live) enterReplay(ms);
  M.cursorMs = Math.min(M.win.toMs, Math.max(M.win.fromMs, ms));
  if (opts.pause) setPlaying(false);
  renderFrame(true);
  ensureVoiceAround(M.cursorMs, false);
}

function bindReplayControls() {
  const e = M.els;
  e.live.onclick = () => (M.live ? enterReplayPaused() : goLive());
  e.play.onclick = () => setPlaying(!M.playing);
  e.speed.onchange = () => {
    M.speed = Number(e.speed.value) || 1;
    if (M.speed !== 1) stopAutoAudio();
  };
  e.scrub.oninput = () => seekTo(Number(e.scrub.value));
}

function enterReplayPaused() {
  if (!M.win) return;
  enterReplay(M.win.toMs);
  renderFrame(true);
}

// ── Voice drawer ─────────────────────────────────────────────────────────
function isAirband(o) {
  const f = Number(o.freq_hz);
  return o.band === 'airband' || (f >= 108e6 && f <= 137e6);
}

// Playback checks every frame but never cancels an armed timer or in-flight fetch, so the
// window is refilled before the cursor reaches its edge. Only scrubbing is debounced.
function ensureVoiceAround(centerMs, force, playing = false) {
  if (!M.win || !Number.isFinite(centerMs)) return;
  const v = M.voice;
  const margin = 60_000;
  const lo = Math.max(M.win.fromMs, centerMs - VOICE_CHUNK_HALF_MS);
  const hi = Math.min(M.win.toMs, centerMs + VOICE_CHUNK_HALF_MS);
  const loOk = v.fromMs <= M.win.fromMs || centerMs - Math.max(VOICE_NEAR_MS + margin, VOICE_EDGE_MS) >= v.fromMs;
  const hiOk = v.toMs >= M.win.toMs || centerMs + Math.max(VOICE_NEAR_MS + margin, VOICE_EDGE_MS) <= v.toMs;
  const covered = v.fromMs != null && loOk && hiOk;
  if (!force && covered) return;
  if (force) {
    clearTimeout(v.timer);
    v.timer = null;
    fetchVoice(lo, hi);
    return;
  }
  if (playing) {
    if (v.timer || v.inflight || (v.errAt && performance.now() - v.errAt < 5000)) return;
    fetchVoice(lo, hi);
    return;
  }
  clearTimeout(v.timer);
  v.timer = setTimeout(() => {
    v.timer = null;
    fetchVoice(lo, hi);
  }, VOICE_SCRUB_DEBOUNCE_MS);
}

async function fetchVoice(fromMs, toMs) {
  if (!(toMs > fromMs)) return;
  const v = M.voice;
  const seq = ++v.seq;
  v.abort?.abort();
  const ctl = new AbortController();
  v.abort = ctl;
  v.inflight = true;
  const qs = new URLSearchParams({
    kind: 'voice',
    from: new Date(fromMs).toISOString(),
    to: new Date(toMs).toISOString(),
    source: state.source,
    limit: '500',
  });
  try {
    const res = await fetchJson('/api/v1/take?' + qs.toString(), { signal: ctl.signal });
    if (seq !== v.seq) return;
    v.items = (res.observations || [])
      .map(o => ({ ...o, t: Date.parse(o.ts) }))
      .filter(o => Number.isFinite(o.t))
      .sort((a, b) => a.t - b.t);
    v.fromMs = fromMs;
    v.toMs = toMs;
    v.err = null;
    v.errAt = 0;
    v.truncated = (res.observations || []).length >= 500;
  } catch (err) {
    if (seq !== v.seq || isAbort(err)) return;
    v.err = err.message || 'voice unavailable';
    v.errAt = performance.now();
    v.items = [];
  } finally {
    if (seq === v.seq) {
      v.inflight = false;
      v.abort = null;
    }
  }
  M.nearKey = '';
  renderVoiceList();
}

function visibleVoice() {
  return M.voice.items.filter(o => !M.airbandOnly || isAirband(o));
}

function renderVoiceList() {
  const list = M.els.voiceList;
  if (!list) return;
  const v = M.voice;
  const items = visibleVoice();
  M.els.voiceMeta.textContent = v.err
    ? `voice unavailable (${v.err})`
    : v.fromMs == null
    ? 'loading…'
    : `${items.length} clip${items.length === 1 ? '' : 's'} · ${fmtUtcSec(v.fromMs)}–${fmtUtcSec(v.toMs)}${v.truncated ? ' · newest 500' : ''} · highlight ±45 s`;
  list.textContent = '';
  if (!items.length) {
    const li = document.createElement('li');
    li.className = 'mx-voice-empty';
    li.textContent = v.err ? '' : 'No voice heard in this span.';
    list.appendChild(li);
    return;
  }
  const frag = document.createDocumentFragment();
  for (const o of items) {
    const li = document.createElement('li');
    li.className = 'mx-voice-item';
    li.dataset.id = o.id;
    li.dataset.t = String(o.t);
    const head = document.createElement('div');
    head.className = 'mx-voice-head';
    const url = findAudioUrl(o);
    if (url && isSafeArtifactUrl(url)) {
      const btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'mx-vplay';
      btn.textContent = '▶';
      btn.setAttribute('aria-label', 'Play clip');
      btn.onclick = ev => {
        ev.stopPropagation();
        toggleClip(o, url, btn, false);
      };
      head.appendChild(btn);
    }
    const freq = document.createElement('strong');
    freq.textContent = fmtMHz(o.freq_hz);
    const time = document.createElement('time');
    time.textContent = fmtUtcSec(o.t);
    time.title = `${fmtClockSec(o.t)} local`;
    const rx = document.createElement('span');
    rx.className = 'mx-vrx';
    rx.textContent = o.receiver_id || '—';
    head.append(freq, time, rx);
    const disp = voiceTranscriptDisplay(o);
    const q = document.createElement('blockquote');
    q.className = `${disp.cls}${disp.warn ? ' warn' : ''}`;
    q.textContent = disp.text;
    li.append(head, q);
    li.onclick = () => seekTo(o.t, { pause: true });
    frag.appendChild(li);
  }
  list.appendChild(frag);
  updateVoiceHighlight(M.live ? M.win?.toMs : M.cursorMs, true);
}

function updateVoiceHighlight(c, force = false) {
  const list = M.els.voiceList;
  if (!list || !Number.isFinite(c)) return;
  const near = visibleVoice().filter(o => Math.abs(o.t - c) <= VOICE_NEAR_MS).map(o => o.id);
  const key = near.join(',');
  if (!force && key === M.nearKey) return;
  M.nearKey = key;
  const set = new Set(near);
  let first = null;
  for (const li of list.children) {
    const on = set.has(li.dataset.id);
    li.classList.toggle('near', on);
    if (on && !first) first = li;
  }
  if (first && M.drawerOpen && !list.matches(':hover')) {
    first.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
  }
}

function toggleClip(o, url, btn, auto) {
  if (state.audio && state.audio.dataset?.clipId === o.id && !state.audio.paused) {
    stopAudio();
    return;
  }
  const a = new Audio(url);
  a.dataset.clipId = o.id;
  const reset = () => {
    if (btn) btn.textContent = '▶';
    if (M.autoAudio === a) M.autoAudio = null;
  };
  setActiveAudio(a, reset);
  M.autoAudio = auto ? a : null;
  a.onended = () => {
    reset();
    if (state.audio === a) {
      state.audio = null;
      state.audioCleanup = null;
    }
  };
  if (btn) btn.textContent = 'Ⅱ';
  a.play().catch(() => reset());
}

function stopAutoAudio() {
  if (M.autoAudio && state.audio === M.autoAudio) stopAudio();
  M.autoAudio = null;
}

function maybeAutoPlay(prev, cur) {
  if (!M.autoPlay || M.speed !== 1 || !M.playing || document.visibilityState !== 'visible') return;
  if (!Number.isFinite(prev) || cur <= prev) return;
  if (isAudioPlaying() || isLiveAudioActive()) return;
  const crossed = visibleVoice().filter(o => o.t > prev && o.t <= cur);
  const pick = crossed[crossed.length - 1];
  if (!pick) return;
  const url = findAudioUrl(pick);
  if (!url || !isSafeArtifactUrl(url)) return;
  const btn = M.els.voiceList?.querySelector(`li[data-id="${CSS.escape(pick.id)}"] .mx-vplay`);
  toggleClip(pick, url, btn, true);
}

function bindDrawer() {
  const e = M.els;
  const setDrawer = open => {
    M.drawerOpen = open;
    e.drawer.classList.toggle('collapsed', !open);
    e.collapse.setAttribute('aria-expanded', String(open));
    e.collapse.textContent = open ? '›' : '‹';
  };
  e.collapse.onclick = () => setDrawer(!M.drawerOpen);
  const panel = e.layers.closest('.mapx-panel');
  const toggle = panel.querySelector('#mx-panel-toggle');
  const setPanel = open => {
    panel.classList.toggle('collapsed', !open);
    toggle.setAttribute('aria-expanded', String(open));
  };
  toggle.onclick = () => setPanel(panel.classList.contains('collapsed'));
  if (window.matchMedia?.('(max-width: 900px)').matches) {
    setDrawer(false);
    setPanel(false);
  }
  e.autoplay.checked = false;
  e.autoplay.onchange = () => {
    M.autoPlay = e.autoplay.checked;
    if (!M.autoPlay) stopAutoAudio();
  };
  e.airband.onchange = () => {
    M.airbandOnly = e.airband.checked;
    M.nearKey = '';
    renderVoiceList();
  };
}

// ── Interactions: popups, hover tooltips & ruler ─────────────────────────
function openPopup(map, lngLat, el) {
  hideHover();
  M.popup?.remove();
  M.popup = new window.maplibregl.Popup({ closeButton: true, maxWidth: '300px', className: 'mx-popup' })
    .setLngLat(lngLat)
    .setDOMContent(el)
    .addTo(map);
}

function bindMapInteractions(map) {
  const clickable = ['ac-arrow', 'ac-circle', 'trk-line', 'rx-dot', 'dir-dot', 'aprs-dot', 'aprs-arc-line', 'prop-dot', 'prop-arc-line', 'apt-dot', 'rwy-line', 'asp-fill', 'excl-fill'];
  map.on('click', ev => {
    if (M.ruler.active) {
      rulerClick(ev);
      return;
    }
    const layers = clickable.filter(id => map.getLayer(id));
    const feats = map.queryRenderedFeatures(ev.point, { layers });
    if (!feats.length) return;
    const f = feats[0];
    const lid = f.layer.id;
    if (lid === 'ac-arrow' || lid === 'ac-circle' || lid === 'trk-line') {
      const ac = M.model.find(a => a.key === f.properties.key);
      if (!ac) return;
      const p = M.heads.get(ac.key) || ac.pts[ac.pts.length - 1];
      openPopup(map, ev.lngLat, aircraftPopup(ac, p));
    } else if (lid === 'rx-dot') {
      const rx = (M.overlays?.receivers || []).find(r => r.receiver_id === f.properties.id);
      if (rx) openPopup(map, ev.lngLat, receiverPopup(rx));
    } else if (lid === 'dir-dot') {
      const pins = (M.overlays?.directory_pins || []).filter(p => Number.isFinite(p.lat) && Number.isFinite(p.lon));
      const pin = pins[f.properties.idx];
      if (pin) openPopup(map, ev.lngLat, directoryPopup(pin));
    } else if (lid === 'aprs-dot') {
      const st = M.aprs?.stations?.[f.properties.idx];
      if (st) openPopup(map, ev.lngLat, aprsStationPopup(st));
    } else if (lid === 'aprs-arc-line') {
      const arc = M.aprs?.hop_arcs?.[f.properties.idx];
      hideHover();
      if (arc) openPopup(map, ev.lngLat, popupEl(aprsArcPopupHtml(arc)));
    } else if (lid === 'prop-arc-line') {
      const arc = M.prop?.arcs?.[f.properties.idx];
      hideHover();
      if (arc) openPopup(map, ev.lngLat, propPopup(arc, propArcSpot(M.prop, arc)));
    } else if (lid === 'prop-dot') {
      const p = f.properties;
      const arc = p.arc_idx != null && p.arc_idx !== '' ? M.prop?.arcs?.[Number(p.arc_idx)] : null;
      const sp = !arc && p.spot_idx != null && p.spot_idx !== '' ? M.prop?.spots?.[Number(p.spot_idx)] : null;
      if (arc) openPopup(map, ev.lngLat, propPopup(arc, propArcSpot(M.prop, arc)));
      else if (sp) openPopup(map, ev.lngLat, propPopup(spotAsArc(sp, p), sp));
    } else {
      openPopup(map, ev.lngLat, aviationPopup(f.properties));
    }
  });
  for (const id of clickable) {
    map.on('mouseenter', id, () => {
      if (!M.ruler.active) map.getCanvas().style.cursor = 'pointer';
    });
    map.on('mouseleave', id, () => {
      if (!M.ruler.active) map.getCanvas().style.cursor = '';
    });
  }
  // One hover popup is shared: an APRS arc drawn inside a coverage polygon owns it while hovered.
  map.on('mousemove', 'cov-fill', ev => {
    if (M.ruler.active || M.popup?.isOpen?.()) return;
    const arcLayers = ['aprs-arc-line', 'prop-arc-line'].filter(id => map.getLayer(id));
    if (arcLayers.length && map.queryRenderedFeatures(ev.point, { layers: arcLayers }).length) return;
    const f = ev.features?.[0];
    if (!f) return;
    const p = f.properties;
    const html =
      `<div class="mx-pop-h"><strong>${esc(p.receiver_id || 'receiver')}</strong><span>measured coverage</span></div>` +
      kv([
        ['Max range', `${fmtNum(p.max_range_km, 1)} km · ${fmtNum(p.max_range_nm, 1)} NM`],
        ['ADS-B points', Number(p.point_count).toLocaleString()],
        ['Sectors reached', `${p.sectors_reached}/36`],
      ]);
    showHover('cov', ev.lngLat, popupEl(html));
  });
  map.on('mouseleave', 'cov-fill', () => hideHover('cov'));
  map.on('mousemove', 'aprs-arc-line', ev => {
    if (M.ruler.active || M.popup?.isOpen?.()) return;
    const arc = M.aprs?.hop_arcs?.[ev.features?.[0]?.properties?.idx];
    if (!arc) return;
    showHover('aprs-arc', ev.lngLat, popupEl(aprsArcPopupHtml(arc)));
  });
  map.on('mouseleave', 'aprs-arc-line', () => hideHover('aprs-arc'));
  map.on('mousemove', 'prop-arc-line', ev => {
    if (M.ruler.active || M.popup?.isOpen?.()) return;
    const arc = M.prop?.arcs?.[ev.features?.[0]?.properties?.idx];
    if (!arc) return;
    showHover('prop-arc', ev.lngLat, propHoverEl(arc));
  });
  map.on('mouseleave', 'prop-arc-line', () => hideHover('prop-arc'));
  map.on('mousemove', ev => {
    if (!M.ruler.active || !M.ruler.a || M.ruler.b) return;
    M.ruler.hover = { lat: ev.lngLat.lat, lon: ev.lngLat.lng };
    renderRuler();
  });
}

function setRuler(on) {
  M.ruler = { active: !!on, a: null, b: null, hover: null };
  M.els.ruler.classList.toggle('on', M.ruler.active);
  M.els.ruler.setAttribute('aria-pressed', String(M.ruler.active));
  if (M.map) M.map.getCanvas().style.cursor = M.ruler.active ? 'crosshair' : '';
  closeMapPopups();
  renderRuler();
}

function rulerClick(ev) {
  const pt = { lat: ev.lngLat.lat, lon: ev.lngLat.lng };
  const r = M.ruler;
  if (ev.originalEvent?.shiftKey) {
    const q = qthOf(M.overlays, M.cfg);
    r.a = { lat: q.lat, lon: q.lon, qth: true };
    r.b = pt;
  } else if (!r.a || r.b) {
    r.a = pt;
    r.b = null;
  } else {
    r.b = pt;
  }
  r.hover = null;
  renderRuler();
}

function renderRuler() {
  const r = M.ruler;
  const out = M.els.readout;
  const end = r.b || r.hover;
  const feats = [];
  if (r.a) feats.push({ type: 'Feature', properties: {}, geometry: { type: 'Point', coordinates: [r.a.lon, r.a.lat] } });
  if (r.a && end) {
    feats.push({ type: 'Feature', properties: {}, geometry: { type: 'LineString', coordinates: greatCirclePoints(r.a.lat, r.a.lon, end.lat, end.lon, 64) } });
    if (r.b) feats.push({ type: 'Feature', properties: {}, geometry: { type: 'Point', coordinates: [r.b.lon, r.b.lat] } });
  }
  setSource(M.map, 'ov-ruler', { type: 'FeatureCollection', features: feats });
  if (!out) return;
  if (!r.active) {
    out.hidden = true;
    return;
  }
  out.hidden = false;
  if (!r.a || !end) {
    out.innerHTML = '<strong>Ruler</strong><span>Click two points · shift-click measures from the QTH · Esc to exit</span>';
    return;
  }
  const km = haversineKm(r.a.lat, r.a.lon, end.lat, end.lon);
  const brg = initialBearingDeg(r.a.lat, r.a.lon, end.lat, end.lon);
  const back = initialBearingDeg(end.lat, end.lon, r.a.lat, r.a.lon);
  out.innerHTML =
    `<strong>${esc(fmtNum(kmToNm(km), 2))} NM</strong>` +
    `<span>${esc(fmtNum(km, 2))} km · ${esc(fmtNum(brg, 1))}° true (back ${esc(fmtNum(back, 1))}°)</span>` +
    `<span>${esc(r.a.qth ? 'QTH' : latLonToMaidenhead(r.a.lat, r.a.lon))} → ${esc(latLonToMaidenhead(end.lat, end.lon))}${r.b ? '' : ' · click to pin'}</span>`;
}

function syncPulse() {
  const want = isMapVisible() && M.ready && layerOn('directory') && directoryFeatures(M.overlays).some(f => f.properties.recent);
  if (want && !M.pulseTimer) {
    const t0 = performance.now();
    M.pulseTimer = setInterval(() => {
      if (!M.map || !M.map.getLayer('dir-pulse')) return;
      const phase = ((performance.now() - t0) % 1800) / 1800;
      M.map.setPaintProperty('dir-pulse', 'circle-radius', 7 + phase * 13);
      M.map.setPaintProperty('dir-pulse', 'circle-stroke-opacity', 0.75 * (1 - phase));
    }, 90);
  } else if (!want && M.pulseTimer) {
    clearInterval(M.pulseTimer);
    M.pulseTimer = null;
  }
}

function renderFocusChip() {
  const el = M.els.focus;
  if (!el) return;
  if (!M.override && !M.focusIcao) {
    el.hidden = true;
    return;
  }
  el.hidden = false;
  el.innerHTML =
    `<span>Focused${M.focusIcao ? ` on <b>${esc(M.focusIcao.toUpperCase())}</b>` : ''}${M.override ? ` · ${esc(fmtUtcDateSec(M.override.fromMs))} → ${esc(fmtUtcSec(M.override.toMs))}` : ''}</span>` +
    `<button type="button" class="plainlink" id="mx-unfocus">back to live window</button>`;
  el.querySelector('#mx-unfocus').onclick = goLive;
}

// ── Public Map tab API ───────────────────────────────────────────────────
export async function showMapTab() {
  initMapTab();
  await ensureMainMap();
  if (!isMapVisible()) return;
  M.map?.resize();
  if (M.pendingCenter && M.ready) fitMain(false);
  const stale = !M.tracks || Date.now() - M.tracksAt > 15_000;
  refreshOverlays(false);
  if (stale && (M.live || !M.tracks)) loadTracks();
  else renderFrame(true);
  if (M.playing && !M.raf) {
    M.lastFrame = 0;
    M.raf = requestAnimationFrame(tick);
  }
  renderFocusChip();
  syncPulse();
}

export function hideMapTab() {
  if (M.raf) cancelAnimationFrame(M.raf);
  M.raf = 0;
  if (M.playing) {
    M.playing = false;
    renderFrame(false);
  }
  stopAutoAudio();
  closeMapPopups();
  clearInterval(M.pulseTimer);
  M.pulseTimer = null;
}

export function refreshMapIfVisible({ overlays = false, tracks = true } = {}) {
  if (!isMapVisible() || !M.built) return;
  if (overlays) refreshOverlays(true);
  else if (M.ready) pushAll();
  if (tracks && M.live) loadTracks();
}

export function onMapWindowChanged() {
  invalidateMapRequests();
  M.override = null;
  M.focusIcao = null;
  M.live = true;
  setPlaying(false);
  renderFocusChip();
  renderVoiceList();
  if (isMapVisible()) {
    refreshOverlays(false);
    loadTracks();
  }
}

// Next showMapTab refetches overlays instead of serving the TTL cache.
export function invalidateMapOverlays() {
  overlaysCache.at = 0;
}

export function openOnMap({ fromMs, toMs, icao, cursorMs } = {}) {
  initMapTab();
  const now = Date.now();
  let to = Number.isFinite(toMs) ? Math.min(toMs, now) : now;
  let from = Number.isFinite(fromMs) ? fromMs : to - 3600_000;
  if (to - from < 5 * 60_000) from = to - 5 * 60_000;
  if (to - from > MAX_ADSB_TRACK_WINDOW_MS) from = to - MAX_ADSB_TRACK_WINDOW_MS;
  M.override = { fromMs: from, toMs: to };
  M.focusIcao = icao ? String(icao).toLowerCase() : null;
  M.pendingFit = true;
  M.live = false;
  M.playing = false;
  M.cursorMs = Number.isFinite(cursorMs) ? Math.min(to, Math.max(from, cursorMs)) : to;
  invalidateMapRequests();
  M.tracks = null;
  renderFocusChip();
  // Entering the tab runs showMapTab, which loads the (now stale) window itself; only an
  // already-visible map needs the explicit reload.
  const wasVisible = isMapVisible();
  actions.switchTab(MODE_MAP);
  if (wasVisible && M.map) loadTracks();
}

// Centre the live map on a geolocated station (Stations & Directory "View on Map").
export function focusMapPoint({ lat, lon } = {}) {
  const la = Number(lat);
  const lo = Number(lon);
  if (!Number.isFinite(la) || !Number.isFinite(lo) || Math.abs(la) > 90 || Math.abs(lo) > 180) return;
  initMapTab();
  M.pendingCenter = { lat: la, lon: lo };
  const alreadyVisible = isMapVisible();
  actions.switchTab(MODE_MAP);
  if (alreadyVisible && M.ready) fitMain(false);
}

export function handleMapKey(e) {
  if (!isMapVisible() || !M.built) return false;
  if (e.key === 'Escape' && M.ruler.active) {
    setRuler(false);
    return true;
  }
  if (e.key === ' ') {
    setPlaying(!M.playing);
    return true;
  }
  return false;
}

// ── Sighting detail inset ────────────────────────────────────────────────
let inset = null;

export function destroyDetailMap() {
  if (!inset) return;
  inset.destroyed = true;
  try {
    inset.popup?.remove();
    inset.map?.remove();
  } catch (_) {}
  inset.root.remove();
  inset = null;
}

export function resizeDetailMap() {
  try {
    inset?.map?.resize();
  } catch (_) {}
}

function insetFootText(o) {
  const n = (o.primaryPoints || []).length;
  return o.ptsTotal && o.ptsTotal > n
    ? `ADS-B ground track (newest ${n.toLocaleString()} of ${o.ptsTotal.toLocaleString()} positions)`
    : `ADS-B ground track (${n.toLocaleString()} positions)`;
}

export function mountDetailMap(container, opts) {
  if (!container) return null;
  if (inset && !inset.destroyed && inset.key === opts.key) {
    container.appendChild(inset.root);
    inset.opts = opts;
    inset.foot.textContent = insetFootText(opts);
    resizeDetailMap();
    pushInsetData(inset);
    if (Date.now() - inset.bgAt > 30_000) loadInsetBackground(inset);
    return inset;
  }
  destroyDetailMap();
  const root = document.createElement('div');
  root.className = 'dmap-wrap';
  root.innerHTML =
    `<div class="dmap">` +
      `<div class="dmap-canvas"></div>` +
      `<div class="map-notice" hidden></div>` +
      `<button type="button" class="dmap-open">Open on Map ↗</button>` +
      `<div class="dmap-badge"></div>` +
    `</div>` +
    `<div class="figfoot"><span class="dmap-foot"></span><span>1090 MHz · Mode-S</span></div>`;
  container.appendChild(root);
  const handle = {
    key: opts.key,
    opts,
    root,
    canvas: root.querySelector('.dmap-canvas'),
    notice: root.querySelector('.map-notice'),
    badge: root.querySelector('.dmap-badge'),
    foot: root.querySelector('.dmap-foot'),
    map: null,
    ready: false,
    destroyed: false,
    bg: null,
    bgAt: 0,
    overlays: null,
    cfg: null,
    popup: null,
  };
  handle.foot.textContent = insetFootText(opts);
  root.querySelector('.dmap-open').onclick = () => handle.opts.onOpenOnMap?.();
  inset = handle;
  initInset(handle);
  return handle;
}

async function initInset(h) {
  const cfg = await loadMapConfig();
  if (h.destroyed) return;
  h.cfg = cfg;
  const fail = (title, detail) => {
    h.notice.hidden = false;
    h.notice.innerHTML = `<strong>${esc(title)}</strong><span>${esc(detail)}</span>`;
  };
  if (!libsReady()) return fail('Map library not loaded', 'The vendored MapLibre bundle did not load.');
  const gl = webglAvailable();
  if (gl !== true) return fail('Map unavailable — WebGL could not be initialised', `${gl}. Track statistics remain below.`);
  const ok = await probeBasemap(cfg);
  if (h.destroyed) return;
  const mode = ok ? 'pmtiles' : 'fallback';
  h.badge.textContent = mode === 'pmtiles' ? '' : 'offline graticule';
  const center = cfg.site_center || DEFAULT_CENTER;
  try {
    h.map = new window.maplibregl.Map({
      container: h.canvas,
      style: buildStyle(cfg, mode, 'inset'),
      center: [Number(center.lon) || DEFAULT_CENTER.lon, Number(center.lat) || DEFAULT_CENTER.lat],
      zoom: 9,
      maxZoom: 15,
      dragRotate: false,
      pitchWithRotate: false,
      touchPitch: false,
      fadeDuration: 0,
      cooperativeGestures: true,
      attributionControl: mode === 'pmtiles' ? { compact: true } : false,
    });
  } catch (err) {
    return fail('Map unavailable — WebGL could not be initialised', err.message || String(err));
  }
  const map = h.map;
  let fellBack = mode !== 'pmtiles';
  map.on('error', e => {
    const srcId = e?.sourceId || e?.source?.id;
    if (srcId === 'basemap' && !fellBack) {
      fellBack = true;
      h.badge.textContent = 'offline graticule';
      try {
        map.setStyle(buildStyle(cfg, 'fallback', 'inset'), { diff: false });
      } catch (_) {}
    }
  });
  map.on('styleimagemissing', () => addAircraftImages(map));
  map.on('style.load', () => {
    if (!h.ready || h.destroyed) return;
    addAircraftImages(map);
    pushInsetData(h);
  });
  map.on('load', () => {
    if (h.destroyed) return;
    addAircraftImages(map);
    h.ready = true;
    pushInsetData(h);
    fitInset(h);
  });
  map.on('click', ev => {
    const layers = ['ac-arrow', 'ac-circle', 'trk-line', 'rx-dot', 'apt-dot'].filter(id => map.getLayer(id));
    const f = map.queryRenderedFeatures(ev.point, { layers })[0];
    if (!f) return;
    let el = null;
    if (f.layer.id === 'rx-dot') {
      const rx = (h.overlays?.receivers || []).find(r => r.receiver_id === f.properties.id);
      if (rx) el = receiverPopup(rx);
    } else if (f.layer.id === 'apt-dot') {
      el = aviationPopup(f.properties);
    } else {
      const ac = (h.bg || []).find(a => a.key === f.properties.key);
      if (ac) el = aircraftPopup(ac, ac.pts[ac.pts.length - 1]);
    }
    if (!el) return;
    h.popup?.remove();
    h.popup = new window.maplibregl.Popup({ maxWidth: '280px', className: 'mx-popup' }).setLngLat(ev.lngLat).setDOMContent(el).addTo(map);
  });
  loadOverlays(false).then(ov => {
    if (h.destroyed) return;
    h.overlays = ov;
    pushInsetData(h);
  });
  loadInsetBackground(h);
}

async function loadInsetBackground(h) {
  const o = h.opts;
  if (!Number.isFinite(o.fromMs) || !Number.isFinite(o.toMs)) return;
  h.bgAt = Date.now();
  const toMs = o.toMs;
  const fromMs = Math.max(o.fromMs, toMs - MAX_ADSB_TRACK_WINDOW_MS);
  if (!(toMs > fromMs)) return;
  const qs = new URLSearchParams({
    from: new Date(fromMs).toISOString(),
    to: new Date(toMs).toISOString(),
    source: o.source || state.source,
    max_points_per_aircraft: '400',
  });
  try {
    const res = await fetchJson('/api/v1/adsb/tracks?' + qs.toString());
    if (h.destroyed) return;
    h.bg = buildTrackModel(res, { bg: true, bgExclude: aircraftKey(o.primaryIcao, o.source) }).slice(0, 40);
    pushInsetData(h);
  } catch (_) {}
}

function primaryModel(o) {
  const fake = {
    aircraft: [{ icao_hex: o.primaryIcao || 'primary', source: o.source, points: o.primaryPoints || [], untrusted_rf_content: [] }],
    gap_break_secs: DEFAULT_GAP_SECS,
  };
  return buildTrackModel(fake)[0] || null;
}

function pushInsetData(h) {
  const map = h.map;
  if (!map || !h.ready || h.destroyed) return;
  const o = h.opts;
  const prim = primaryModel(o);
  const primFeats = prim ? trailFeatures([prim], -Infinity, Infinity, null, {}) : [];
  setSource(map, 'ov-primary', { type: 'FeatureCollection', features: primFeats });
  const heads = [];
  if (prim) {
    prim.callsign = '';
    const last = prim.pts[prim.pts.length - 1];
    const f = headFeature(prim, last, { focus: 1, stale: 0 });
    f.properties.label = mapLabel(o.primaryLabel) || f.properties.label;
    heads.push(f);
  }
  const bg = h.bg || [];
  for (const ac of bg) heads.push(headFeature(ac, ac.pts[ac.pts.length - 1], { focus: 0, stale: 0 }));
  setSource(map, 'ov-aircraft', { type: 'FeatureCollection', features: heads });
  setSource(map, 'ov-tracks', { type: 'FeatureCollection', features: trailFeatures(bg, -Infinity, Infinity, null, {}) });
  const ob = o.orbitBox;
  setSource(map, 'ov-orbits', {
    type: 'FeatureCollection',
    features: ob && Number.isFinite(ob.lat) && Number.isFinite(ob.lon) && Number.isFinite(ob.km)
      ? [orbitBoxFeature(ob.lat, ob.lon, ob.km, `${fmtNum(ob.km, 1)} km box`)]
      : [],
  });
  if (h.overlays) {
    setSource(map, 'ov-aviation', {
      type: 'FeatureCollection',
      features: (h.overlays.aviation_overlays?.features || []).filter(f => f?.properties?.feature_kind !== 'airspace'),
    });
    setSource(map, 'ov-receivers', { type: 'FeatureCollection', features: receiverFeatures(h.overlays) });
  }
}

function fitInset(h) {
  const map = h.map;
  if (!map || !window.maplibregl) return;
  const pts = (h.opts.primaryPoints || []).filter(p => Number.isFinite(p.lat) && Number.isFinite(p.lon)).map(p => [p.lon, p.lat]);
  const qth = qthOf(h.overlays, h.cfg);
  if (!pts.length) {
    map.jumpTo({ center: [qth.lon, qth.lat], zoom: 9 });
    return;
  }
  const b = new window.maplibregl.LngLatBounds(pts[0], pts[0]);
  for (const p of pts) b.extend(p);
  const ob = h.opts.orbitBox;
  if (ob && Number.isFinite(ob.lat) && Number.isFinite(ob.lon)) b.extend([ob.lon, ob.lat]);
  map.fitBounds(b, { padding: 36, maxZoom: 12.5, duration: 0 });
}
