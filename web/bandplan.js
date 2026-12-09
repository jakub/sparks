// US VHF/UHF allocation table (ARRL band plans, FAA/NTIA aviation, NOAA, FCC ISM/Part 15).
// Entries are nested by span: lookupBandplan() returns the narrowest match plus its parents.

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

export const BANDPLAN = Object.freeze([
  seg(88.0, 108.0, 'FM Broadcast', 'FCC', 'WFM', 'band'),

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
  return BANDPLAN.filter(s => s.hi >= lo && s.lo <= hi)
    .map(s => ({ ...s, color: SERVICE_COLORS[s.service] || SERVICE_COLORS.FCC }))
    .sort((a, b) => span(b) - span(a) || a.lo - b.lo);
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
