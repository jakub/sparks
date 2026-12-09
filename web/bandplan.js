// US HF/VHF/UHF allocation table (ARRL band plans, FCC Part 97, NIST time signals, FAA/NTIA aviation,
// NOAA, FCC ISM/Part 15). Entries are nested by span: lookupBandplan() returns the narrowest match plus its parents.

const MHZ = 1e6;
const KHZ = 1e3;

function seg(loMHz, hiMHz, label, service, mode, kind = 'sub') {
  return { lo: Math.round(loMHz * MHZ), hi: Math.round(hiMHz * MHZ), label, service, mode, kind };
}

function spot(freqMHz, halfKHz, label, service, mode) {
  const f = Math.round(freqMHz * MHZ);
  const h = Math.round(halfKHz * KHZ);
  return { lo: f - h, hi: f + h, center: f, label, service, mode, kind: 'spot' };
}

// Weak-signal dial entries span the audio passband above the USB dial (FT8/FT4 0-3 kHz) so an RF
// decode frequency resolves to its dial, while the dial itself still matches. WSPR's passband is only
// +1.4..+1.6 kHz, so it gets a dial window plus a separate RF window (hidden from the ribbon) instead of
// one wide span that would swallow the neighbouring FT4 dial (10.1387 WSPR vs 10.140 FT4).
function dial(freqMHz, mode) {
  const f = Math.round(freqMHz * MHZ);
  const fixed = freqMHz.toFixed(4);
  const label = `${mode} ${mode === 'WSPR' || !fixed.endsWith('0') ? fixed : freqMHz.toFixed(3)}`;
  const base = { center: f, label, service: 'ARRL', mode, kind: 'spot', dial: true };
  if (mode !== 'WSPR') return [{ ...base, lo: f - 200, hi: f + 3_000 }];
  return [{ ...base, lo: f - 200, hi: f + 200 }, { ...base, lo: f + 1_400, hi: f + 1_600, ribbon: false }];
}

// Full US General/Extra privileges; sideband is LSB below 10 MHz except 60 m, which Part 97 fixes at USB.
export const HF_AMATEUR_BANDS = Object.freeze([
  { band: '160m', lo: 1_800_000, hi: 2_000_000, sideband: 'lsb' },
  { band: '80m', lo: 3_500_000, hi: 4_000_000, sideband: 'lsb' },
  { band: '60m', lo: 5_330_500, hi: 5_406_500, sideband: 'usb' },
  { band: '40m', lo: 7_000_000, hi: 7_300_000, sideband: 'lsb' },
  { band: '30m', lo: 10_100_000, hi: 10_150_000, sideband: 'usb' },
  { band: '20m', lo: 14_000_000, hi: 14_350_000, sideband: 'usb' },
  { band: '17m', lo: 18_068_000, hi: 18_168_000, sideband: 'usb' },
  { band: '15m', lo: 21_000_000, hi: 21_450_000, sideband: 'usb' },
  { band: '12m', lo: 24_890_000, hi: 24_990_000, sideband: 'usb' },
  { band: '10m', lo: 28_000_000, hi: 29_700_000, sideband: 'usb' },
]);

export function hfAmateurBand(freqHz) {
  const f = Number(freqHz);
  if (!Number.isFinite(f)) return null;
  return HF_AMATEUR_BANDS.find(b => f >= b.lo && f <= b.hi) || null;
}

const hfBand = b => seg(b.lo / MHZ, b.hi / MHZ, `${b.band} Amateur`, 'ARRL', b.sideband.toUpperCase(), 'band');

export const BANDPLAN = Object.freeze([
  seg(0.53, 1.7, 'AM Broadcast (MF)', 'FCC', 'AM', 'band'),
  ...HF_AMATEUR_BANDS.map(hfBand),
  seg(1.8, 1.84, '160m CW / Data', 'ARRL', 'CW'),
  seg(1.843, 2.0, '160m Phone (LSB)', 'ARRL', 'LSB'),
  seg(3.5, 3.6, '80m CW / Data', 'ARRL', 'CW'),
  seg(3.6, 4.0, '75m Phone (LSB)', 'ARRL', 'LSB'),
  seg(7.0, 7.125, '40m CW / Data', 'ARRL', 'CW'),
  seg(7.125, 7.3, '40m Phone (LSB)', 'ARRL', 'LSB'),
  seg(14.0, 14.15, '20m CW / Data', 'ARRL', 'CW'),
  seg(14.15, 14.35, '20m Phone (USB)', 'ARRL', 'USB'),
  seg(18.068, 18.11, '17m CW / Data', 'ARRL', 'CW'),
  seg(18.11, 18.168, '17m Phone (USB)', 'ARRL', 'USB'),
  seg(21.0, 21.2, '15m CW / Data', 'ARRL', 'CW'),
  seg(21.2, 21.45, '15m Phone (USB)', 'ARRL', 'USB'),
  seg(24.89, 24.93, '12m CW / Data', 'ARRL', 'CW'),
  seg(24.93, 24.99, '12m Phone (USB)', 'ARRL', 'USB'),
  seg(28.0, 28.3, '10m CW / Data', 'ARRL', 'CW'),
  seg(28.3, 29.0, '10m Phone (USB)', 'ARRL', 'USB'),
  seg(29.5, 29.7, '10m FM / Repeaters', 'ARRL', 'NFM'),
  spot(29.6, 6.25, '10m FM Calling 29.600', 'ARRL', 'NFM'),

  ...[1.84, 3.573, 5.357, 7.074, 10.136, 14.074, 18.1, 21.074, 24.915, 28.074].flatMap(f => dial(f, 'FT8')),
  ...[3.575, 7.0475, 10.14, 14.08, 18.104, 21.14, 24.919, 28.18].flatMap(f => dial(f, 'FT4')),
  ...[1.8366, 3.5686, 7.0386, 10.1387, 14.0956, 18.1046, 21.0946, 24.9246, 28.1246].flatMap(f => dial(f, 'WSPR')),

  spot(2.5, 5, 'WWV / WWVH 2.5 MHz', 'NIST', 'AM'),
  spot(5.0, 5, 'WWV / WWVH 5 MHz', 'NIST', 'AM'),
  spot(10.0, 5, 'WWV / WWVH 10 MHz', 'NIST', 'AM'),
  spot(15.0, 5, 'WWV / WWVH 15 MHz', 'NIST', 'AM'),
  spot(20.0, 5, 'WWV 20 MHz', 'NIST', 'AM'),
  spot(25.0, 5, 'WWV 25 MHz', 'NIST', 'AM'),

  seg(87.5, 108.0, 'FM Broadcast', 'ITU/FCC', 'WFM', 'band'),

  seg(108.0, 117.975, 'Aviation Nav (VOR / ILS LOC)', 'FAA', 'AM', 'band'),
  seg(118.0, 137.0, 'VHF Airband Voice', 'FAA', 'AM', 'band'),
  spot(121.5, 12.5, 'Guard / Emergency 121.5', 'FAA', 'AM'),
  spot(122.75, 4.2, 'Air-to-air 122.750', 'FAA', 'AM'),
  seg(136.0, 137.0, 'Airband datalink (ACARS/VDL)', 'FAA', 'AM'),

  seg(144.0, 148.0, '2m Amateur', 'ARRL', 'NFM', 'band'),
  seg(144.0, 144.3, '2m CW / SSB weak signal', 'ARRL', 'USB'),
  seg(144.3, 144.5, '2m OSCAR / simplex', 'ARRL', 'NFM'),
  spot(144.39, 6.25, 'APRS 144.390', 'ARRL', 'NFM'),
  seg(144.6, 144.9, '2m Repeater inputs', 'ARRL', 'NFM'),
  seg(144.9, 145.1, '2m Weak signal / FM simplex', 'ARRL', 'NFM'),
  seg(145.2, 145.5, '2m Repeater outputs', 'ARRL', 'NFM'),
  seg(145.8, 146.0, '2m Satellite (OSCAR)', 'ARRL', 'NFM'),
  seg(146.01, 146.37, '2m Repeater inputs', 'ARRL', 'NFM'),
  seg(146.4, 146.58, '2m FM simplex', 'ARRL', 'NFM'),
  spot(146.52, 6.25, 'National Calling 146.520', 'ARRL', 'NFM'),
  seg(146.61, 147.39, '2m Repeater outputs', 'ARRL', 'NFM'),
  seg(147.42, 147.57, '2m FM simplex', 'ARRL', 'NFM'),
  seg(147.6, 147.99, '2m Repeater inputs', 'ARRL', 'NFM'),

  seg(156.0, 162.025, 'Marine VHF', 'FCC', 'NFM', 'band'),
  spot(156.525, 6.25, 'Marine Ch 70 DSC', 'FCC', 'NFM'),
  spot(156.8, 6.25, 'Marine Ch 16 Distress', 'FCC', 'NFM'),

  seg(162.3875, 162.5625, 'NOAA Weather Radio', 'NOAA', 'NFM', 'band'),
  spot(162.4, 6.25, 'NOAA WX2 162.400', 'NOAA', 'NFM'),
  spot(162.425, 6.25, 'NOAA WX4 162.425', 'NOAA', 'NFM'),
  spot(162.45, 6.25, 'NOAA WX5 162.450', 'NOAA', 'NFM'),
  spot(162.475, 6.25, 'NOAA WX3 162.475', 'NOAA', 'NFM'),
  spot(162.5, 6.25, 'NOAA WX6 162.500', 'NOAA', 'NFM'),
  spot(162.525, 6.25, 'NOAA WX7 162.525', 'NOAA', 'NFM'),
  spot(162.55, 6.25, 'NOAA WX1 162.550', 'NOAA', 'NFM'),

  seg(222.0, 225.0, '1.25m Amateur', 'ARRL', 'NFM', 'band'),

  seg(420.0, 450.0, '70cm Amateur', 'ARRL', 'NFM', 'band'),
  seg(432.0, 432.3, '70cm CW / SSB weak signal', 'ARRL', 'USB'),
  seg(433.05, 434.79, '433 MHz Short-Range (US Part 15.231 / Region 1 ISM / 70cm Ham)', 'Part15/Ham', 'OOK'),
  spot(433.92, 25, '433.92 MHz Short-Range (US Part 15.231 / Region 1 ISM)', 'Part15/Ham', 'OOK'),
  seg(435.0, 438.0, '70cm Satellite', 'ARRL', 'NFM'),
  seg(442.0, 445.0, '70cm Repeater inputs/outputs (local coord)', 'ARRL', 'NFM'),
  seg(445.0, 447.0, '70cm Shared (Simplex / Auxiliary / Repeater)', 'ARRL', 'NFM'),
  spot(441.0, 6.25, 'DMR Simplex Calling 441.000 (CC1 · TS1 · TG99)', 'ARRL', 'DMR'),
  spot(446.0, 6.25, '70cm National Simplex 446.000', 'ARRL', 'NFM'),
  spot(446.5, 6.25, 'DMR Simplex 446.500 (CC1 · TS1 · TG99)', 'ARRL', 'DMR'),
  seg(447.0, 450.0, '70cm Repeater inputs/outputs (local coord)', 'ARRL', 'NFM'),

  seg(462.55, 462.725, 'FRS / GMRS', 'FCC', 'NFM', 'band'),
  seg(467.5625, 467.7125, 'FRS / GMRS (interstitial)', 'FCC', 'NFM', 'band'),

  seg(902.0, 928.0, '33cm Amateur', 'ARRL', 'NFM', 'band'),
  seg(902.0, 928.0, 'ISM 915 (LoRa / Part 15)', 'ISM', 'FSK'),

  seg(977.0, 979.0, 'UAT 978', 'FAA', 'UAT', 'band'),
  spot(978.0, 500, 'UAT 978.000', 'FAA', 'UAT'),
  seg(1087.0, 1093.0, 'ADS-B / Mode-S 1090ES', 'FAA', 'ADSB', 'band'),
  spot(1090.0, 1000, 'ADS-B 1090.000', 'FAA', 'ADSB'),
]);

export const SERVICE_COLORS = Object.freeze({
  FAA: '#5f8fb8',
  ARRL: '#4fa77f',
  NOAA: '#8a7fc0',
  ISM: '#c6821c',
  'Part15/Ham': '#c6821c',
  FCC: '#7d8f92',
  NIST: '#c9a43c',
});

function span(s) {
  return s.hi - s.lo;
}

export function lookupBandplan(freqHz) {
  const f = Number(freqHz);
  if (!Number.isFinite(f) || f <= 0) return null;
  const hits = BANDPLAN.filter(s => f >= s.lo && f <= s.hi);
  if (!hits.length) return null;
  hits.sort((a, b) => span(b) - span(a));
  const best = hits.reduce((a, b) => (span(b) <= span(a) ? b : a));
  return {
    label: best.label,
    service: best.service,
    mode: best.mode,
    kind: best.kind,
    lo: best.lo,
    hi: best.hi,
    path: hits.map(h => h.label),
  };
}

export function segmentsInRange(loHz, hiHz) {
  const lo = Number(loHz);
  const hi = Number(hiHz);
  if (!Number.isFinite(lo) || !Number.isFinite(hi) || hi <= lo) return [];
  return BANDPLAN.filter(s => s.ribbon !== false && s.hi >= lo && s.lo <= hi)
    .map(s => ({ ...s, color: SERVICE_COLORS[s.service] || SERVICE_COLORS.FCC }))
    .sort((a, b) => span(b) - span(a) || a.lo - b.lo);
}

// USB dial for an FT8/FT4/WSPR decode heard at rfHz; null when no dial entry covers it.
export function weakSignalDialHz(rfHz, mode = '') {
  const f = Number(rfHz);
  if (!Number.isFinite(f) || f <= 0) return null;
  const m = String(mode || '').toUpperCase();
  const hits = BANDPLAN.filter(s => s.dial && f >= s.lo && f <= s.hi && (!m || s.mode === m));
  if (!hits.length) return null;
  return hits.reduce((a, b) => (span(b) < span(a) ? b : a)).center;
}

export const NOMINAL_S1_DBFS = -105;
const DB_PER_S = 6;

// Relative S-meter: S1 sits at the local noise floor (or nominal -105 dBFS when the floor is
// unknown); 6 dB per S-unit up to S9, then dB over S9. This is not a calibrated dBm reading.
function finiteDb(v) {
  if (typeof v === 'number') return Number.isFinite(v) ? v : null;
  if (typeof v !== 'string' || !v.trim()) return null;
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
}

export function relativeSMeter(dbfs, noiseFloorDbfs) {
  const v = finiteDb(dbfs);
  if (v == null) return { label: '— (rel)', sUnits: 0, overDb: 0 };
  const nf = finiteDb(noiseFloorDbfs);
  const anchor = nf != null ? nf : NOMINAL_S1_DBFS;
  const above = v - anchor;
  if (above < 0) return { label: '~S0 (rel)', sUnits: 0, overDb: 0 };
  const s = 1 + above / DB_PER_S;
  if (s >= 9) {
    const overDb = Math.round(above - 8 * DB_PER_S);
    return { label: overDb > 0 ? `~S9+${overDb} (rel)` : '~S9 (rel)', sUnits: 9, overDb: Math.max(0, overDb) };
  }
  const sUnits = Math.floor(s);
  return { label: `~S${sUnits} (rel)`, sUnits, overDb: 0 };
}
