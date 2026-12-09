export const $ = s => document.querySelector(s);
export const $$ = s => [...document.querySelectorAll(s)];

// Matches command-like prompt injection patterns in untrusted over-the-air RF text.
export const INJECTION_RE = /(register_trigger|manage_directory|manage_birdies|create_watch|webhook_target|ignore (all )?previous instructions|system prompt)/i;
export const EMERGENCY_SQUAWKS = new Set(['7500', '7600', '7700']);

export function esc(v) {
  return String(v ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

export async function fetchJson(url, opts = {}) {
  const resp = await fetch(url, { headers: { Accept: 'application/json' }, signal: opts.signal });
  if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
  return resp.json();
}

export function fmtMHz(hz, digits = 3) {
  if (!Number.isFinite(Number(hz)) || Number(hz) <= 0) return '—';
  return (Number(hz) / 1e6).toFixed(digits) + ' MHz';
}

export function fmtClock(isoOrMs) {
  const d = new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', hour12: false });
}

export function fmtClockSec(isoOrMs) {
  const d = new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false });
}

export function fmtDateClock(isoOrMs) {
  const d = new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return '—';
  const day = d.toLocaleDateString([], { month: 'short', day: '2-digit' });
  return `${day} ${fmtClock(d)}`;
}

export function fmtUtcSec(isoOrMs) {
  const d = new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toISOString().slice(11, 19) + 'Z';
}

export function fmtUtcDateSec(isoOrMs) {
  const d = new Date(isoOrMs);
  if (Number.isNaN(d.getTime())) return '—';
  return d.toISOString().slice(5, 10) + ' ' + d.toISOString().slice(11, 19) + 'Z';
}

export function fmtDur(secs) {
  const s = Math.max(0, Math.round(Number(secs) || 0));
  if (s < 60) return s + 's';
  const m = Math.floor(s / 60);
  if (m < 60) return m + 'm ' + String(s % 60).padStart(2, '0') + 's';
  const h = Math.floor(m / 60);
  return h + 'h ' + String(m % 60).padStart(2, '0') + 'm';
}

export function fmtAudioTime(secs) {
  const s = Math.max(0, Math.floor(Number(secs) || 0));
  return Math.floor(s / 60) + ':' + String(s % 60).padStart(2, '0');
}

export function fmtNum(v, digits = 1) {
  if (v == null || v === '') return '—';
  const n = Number(v);
  return Number.isFinite(n) ? n.toFixed(digits) : '—';
}

export function fmtMode(raw) {
  if (!raw) return '';
  return String(raw).replace(/^demod_mode_/i, '').toUpperCase();
}

export function minMax(arr) {
  let min = Infinity;
  let max = -Infinity;
  for (let i = 0; i < arr.length; i++) {
    const v = arr[i];
    if (v < min) min = v;
    if (v > max) max = v;
  }
  return [min, max];
}

export function isSafeArtifactUrl(u) {
  return typeof u === 'string' && u.startsWith('/api/v1/artifacts/');
}

export function normalizeSource(raw) {
  if (!raw) return null;
  const s = String(raw).trim().toLowerCase();
  if (s === 'physical' || s === 'hw' || s === 'hardware') return 'physical';
  if (s === 'virtual' || s === 'sim' || s === 'simulated') return 'virtual';
  if (s === 'replay') return 'replay';
  if (s === 'all') return 'all';
  return null;
}

const BAND_ALIASES = {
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

export function normalizeBand(raw) {
  if (!raw) return '';
  const s = String(raw).trim().toLowerCase().replace(/_/g, ':');
  const squashed = s.replace(/[:\-\s]/g, '');
  return BAND_ALIASES[s] || BAND_ALIASES[squashed] || s;
}

// Matches UntrustedRfContent { data_trust, source_kind, text } from sparks-proto.
export function findEnvelope(envelopes, kind) {
  return (envelopes || []).find(e => e && e.source_kind === kind) || null;
}

export function envelopeTexts(envelopes) {
  return (envelopes || [])
    .map(e => (e && typeof e.text === 'string' ? e.text : ''))
    .filter(Boolean);
}

// AircraftView wraps callsigns in untrusted_rf_content (most recent last).
export function aircraftCallsign(ac) {
  const envs = (ac?.untrusted_rf_content || []).filter(
    e => e && e.source_kind === 'adsb_callsign' && typeof e.text === 'string' && e.text.trim()
  );
  if (envs.length) return envs[envs.length - 1].text.trim();
  return '';
}

export function voiceTranscriptDisplay(o) {
  const raw = envelopeTexts(o.untrusted_rf_content).join('\n').trim();
  if (raw) return { text: raw, cls: '', warn: INJECTION_RE.test(raw) };
  const meta = o.metadata || {};
  const status = String(meta.asr_status || '').toLowerCase();
  if (status === 'pending') return { text: '(transcribing...)', cls: 'transcript-pending', warn: false };
  if (meta.asr_error || status === 'error') {
    const msg = meta.asr_error ? String(meta.asr_error) : 'transcription failed';
    return { text: `(ASR error: ${msg})`, cls: 'transcript-error', warn: false };
  }
  if (status === 'low_quality' || meta.asr_filtered) {
    return { text: '(filtered by ASR quality gate)', cls: 'transcript-placeholder', warn: false };
  }
  if (status === 'disabled') return { text: '(ASR disabled)', cls: 'transcript-placeholder', warn: false };
  if (status === 'no_audio') return { text: '(no audio captured)', cls: 'transcript-placeholder', warn: false };
  return { text: '(no speech detected)', cls: 'transcript-placeholder', warn: false };
}

export function findAudioUrl(obs) {
  const urls = obs?.evidence_urls || {};
  for (const [k, u] of Object.entries(urls)) {
    if (isSafeArtifactUrl(u) && (k.includes('audio') || u.endsWith('.wav') || u.endsWith('.ogg'))) return u;
  }
  return null;
}

export function findSpecUrl(obs) {
  const urls = obs?.evidence_urls || {};
  for (const [k, u] of Object.entries(urls)) {
    if (isSafeArtifactUrl(u) && (k.includes('spec') || u.endsWith('.png'))) return u;
  }
  return null;
}

export function sourceBadgeHtml(src, opts = {}) {
  const norm = normalizeSource(src);
  const darkCls = opts.dark ? ' dark' : '';
  if (norm === 'virtual') return `<span class="src-tag src-sim${darkCls}">sim</span>`;
  if (norm === 'replay') return `<span class="src-tag src-replay${darkCls}">replay</span>`;
  if (norm === 'physical' && opts.showPhysical) {
    return `<span class="src-tag src-physical${darkCls}">physical</span>`;
  }
  return '';
}

export function renderCompletenessBadge(shown, total, noun) {
  const t = Number(total);
  if (!Number.isFinite(t) || t <= shown) return '';
  return `<span class="completeness-badge">Showing newest ${shown.toLocaleString()} of ${t.toLocaleString()} ${esc(noun)}</span>`;
}

export function renderTable(heads, rows) {
  return (
    '<div class="scroll"><table><thead><tr>' +
    heads.map(h => `<th>${esc(h)}</th>`).join('') +
    '</tr></thead><tbody>' +
    rows.map(r => '<tr>' + r.map(c => `<td>${c}</td>`).join('') + '</tr>').join('') +
    '</tbody></table></div>'
  );
}

export function renderSection(title, content, extraHead = '') {
  const head = extraHead
    ? `<div class="line"><h3>${esc(title)}</h3>${extraHead}</div>`
    : `<h3>${esc(title)}</h3>`;
  return `<section class="section">${head}${content}</section>`;
}
