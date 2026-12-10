use std::collections::HashMap;
use std::f64::consts::{PI, TAU};
use std::sync::OnceLock;

use serde::{Deserialize, Serialize};
use sparks_proto::pb;

use crate::{Complex32, complex_to_cu8};

pub const MODES_LONG_BYTES: usize = 14;
pub const ADSB_MAX_TRACKS: usize = 4_096;
pub const ADSB_TRACK_TTL_MS: i64 = 300_000;
pub const CPR_PAIR_WINDOW_MS: i64 = 10_000;
pub const LOCAL_CPR_MAX_RANGE_KM: f64 = 180.0;
/// Global (even/odd pair) fixes beyond this are mis-paired frames: no aircraft is above the radio
/// horizon that far out.
pub const GLOBAL_CPR_MAX_RANGE_KM: f64 = 600.0;
/// Single-bit-corrected frames from an unknown ICAO need at least this SNR.
pub const CRC_FIX_MIN_SNR_DB: f32 = 15.0;

const MODES_POLY: u32 = 0x1FF_F409;
const DATA_BITS: usize = 112;
/// Envelope grid: 4 samples/µs, i.e. two interleaved 2 MS/s phases offset by 0.25 µs. Each
/// sample is the mean magnitude over the 0.5 µs (one half-bit) window starting at it.
const ENV_RATE: u64 = 4_000_000;
const HALF_BIT: usize = 2;
const PREAMBLE_HALVES: usize = 16;
const FRAME_ENV: usize = (PREAMBLE_HALVES + 2 * DATA_BITS) * HALF_BIT;
const LOCAL_REF_MAX_AGE_MS: i64 = 600_000;
const EARTH_RADIUS_KM: f64 = 6_371.0;
const PURGE_EVERY_FRAMES: u64 = 1_024;
const AIS_CHARSET: &[u8; 64] = b"#ABCDEFGHIJKLMNOPQRSTUVWXYZ##### ###############0123456789######";

/// One accepted DF17/DF18 extended squitter, carrying the merged per-ICAO state after it was
/// applied. Field names follow `pb::AdsbFrameEvent`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DecodedAdsbFrame {
    /// Uppercase 24-bit address; non-ICAO (anonymous / TIS-B) addresses are prefixed with `~`.
    pub icao_hex: String,
    pub df: u8,
    pub type_code: u8,
    pub callsign: Option<String>,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub alt_baro_ft: Option<i32>,
    /// GNSS height from TC 20..22 airborne positions.
    pub alt_geom_ft: Option<i32>,
    pub gs_kt: Option<f32>,
    pub track_deg: Option<f32>,
    pub vert_rate_fpm: Option<i32>,
    pub on_ground: bool,
    pub squawk: Option<String>,
    pub snr_db: f32,
    pub ts_unix_ms: i64,
    pub raw_hex: String,
    /// The frame passed CRC only after a single-bit correction.
    pub crc_corrected: bool,
    /// True only when this specific frame decoded a fresh position fix (not a cached fix carried over from an earlier frame).
    pub position_updated: bool,
}

impl DecodedAdsbFrame {
    /// Proto event preserving optional telemetry presence; the caller fills
    /// `event_id`, `receiver_id` and `site_tag`.
    pub fn to_event(&self) -> pb::AdsbFrameEvent {
        pb::AdsbFrameEvent {
            ts_unix_ms: self.ts_unix_ms,
            icao_hex: self.icao_hex.clone(),
            callsign: self.callsign.clone().unwrap_or_default(),
            lat: self.lat.unwrap_or_default(),
            lon: self.lon.unwrap_or_default(),
            alt_baro_ft: self.alt_baro_ft,
            track_deg: self.track_deg,
            gs_kt: self.gs_kt,
            squawk: self.squawk.clone().unwrap_or_default(),
            on_ground: self.on_ground,
            snr_db: self.snr_db.is_finite().then_some(self.snr_db),
            ..Default::default()
        }
    }
}

/// Parses `8D4840D6...`, also accepting the `*...;` raw-feed framing.
pub fn parse_modes_hex(hex: &str) -> Option<[u8; MODES_LONG_BYTES]> {
    let hex = hex.trim().trim_start_matches('*').trim_end_matches(';');
    if hex.len() != 2 * MODES_LONG_BYTES {
        return None;
    }
    let mut out = [0u8; MODES_LONG_BYTES];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

fn to_hex(msg: &[u8]) -> String {
    msg.iter().map(|b| format!("{b:02X}")).collect()
}

fn bits(msg: &[u8; MODES_LONG_BYTES], start: usize, len: usize) -> u32 {
    (start..start + len).fold(0u32, |v, i| {
        (v << 1) | u32::from((msg[i / 8] >> (7 - i % 8)) & 1)
    })
}

/// Mode-S CRC-24 remainder of `data · x^24` modulo the generator `0x1FFF409`.
fn crc24(data: &[u8]) -> u32 {
    let mut crc = 0u32;
    for &b in data {
        crc ^= u32::from(b) << 16;
        for _ in 0..8 {
            crc <<= 1;
            if crc & 0x100_0000 != 0 {
                crc ^= MODES_POLY;
            }
        }
    }
    crc & 0xFF_FFFF
}

/// Zero for an intact DF17/DF18 frame (parity is the bare CRC, no address overlay).
fn syndrome(msg: &[u8; MODES_LONG_BYTES]) -> u32 {
    crc24(&msg[..11]) ^ u32::from_be_bytes([0, msg[11], msg[12], msg[13]])
}

fn single_bit_syndromes() -> &'static [u32; DATA_BITS] {
    static TABLE: OnceLock<[u32; DATA_BITS]> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut table = [0u32; DATA_BITS];
        for (bit, slot) in table.iter_mut().enumerate() {
            let mut msg = [0u8; MODES_LONG_BYTES];
            msg[bit / 8] = 0x80 >> (bit % 8);
            *slot = syndrome(&msg);
        }
        table
    })
}

/// Bit to flip for a single-bit error, never inside the 5-bit DF field.
fn correctable_bit(syn: u32) -> Option<usize> {
    single_bit_syndromes()
        .iter()
        .position(|&s| s == syn)
        .filter(|&bit| bit >= 5)
}

/// Gray-coded ID13 field to the hex-nibble Gillham layout `0xABCD` (squawk digits / Mode C).
fn decode_id13(id13: u32) -> u32 {
    const MAP: [(u32, u32); 12] = [
        (0x1000, 0x0010),
        (0x0800, 0x1000),
        (0x0400, 0x0020),
        (0x0200, 0x2000),
        (0x0100, 0x0040),
        (0x0080, 0x4000),
        (0x0020, 0x0100),
        (0x0010, 0x0001),
        (0x0008, 0x0200),
        (0x0004, 0x0002),
        (0x0002, 0x0400),
        (0x0001, 0x0004),
    ];
    MAP.iter()
        .filter(|(src, _)| id13 & src != 0)
        .fold(0, |acc, (_, dst)| acc | dst)
}

/// Gillham (Mode C) code in `decode_id13` layout to altitude in 100 ft units.
fn gillham_to_hundreds(mode_a: u32) -> Option<i32> {
    if mode_a & 0xFFFF_8889 != 0 || mode_a & 0x0000_00F0 == 0 {
        return None;
    }
    let mut one_hundreds = 0i32;
    for (mask, x) in [(0x0010, 7), (0x0020, 3), (0x0040, 1)] {
        if mode_a & mask != 0 {
            one_hundreds ^= x;
        }
    }
    if one_hundreds & 5 == 5 {
        one_hundreds ^= 2;
    }
    if one_hundreds > 5 {
        return None;
    }
    let mut five_hundreds = 0i32;
    for (mask, x) in [
        (0x0002, 0xFF),
        (0x0004, 0x7F),
        (0x1000, 0x3F),
        (0x2000, 0x1F),
        (0x4000, 0x0F),
        (0x0100, 0x07),
        (0x0200, 0x03),
        (0x0400, 0x01),
    ] {
        if mode_a & mask != 0 {
            five_hundreds ^= x;
        }
    }
    if five_hundreds & 1 != 0 {
        one_hundreds = 6 - one_hundreds;
    }
    Some(five_hundreds * 5 + one_hundreds - 13)
}

/// 12-bit ES altitude field: 25 ft steps when Q=1, Gillham 100 ft steps when Q=0.
fn decode_ac12(ac12: u32) -> Option<i32> {
    if ac12 == 0 {
        return None;
    }
    if ac12 & 0x10 != 0 {
        let n = ((ac12 & 0x0FE0) >> 1) | (ac12 & 0x000F);
        return Some(n as i32 * 25 - 1_000);
    }
    let n13 = ((ac12 & 0x0FC0) << 1) | (ac12 & 0x003F);
    gillham_to_hundreds(decode_id13(n13))
        .filter(|&h| h >= -12)
        .map(|h| h * 100)
}

/// 12-bit GNSS height (TC 20..22): straight unsigned binary height in meters, converted to feet.
fn decode_gnss_alt_ft(raw: u32) -> Option<i32> {
    (raw != 0).then(|| (f64::from(raw) / 0.3048).round() as i32)
}

/// Number of CPR longitude zones at `lat` (NZ = 15).
fn cpr_nl(lat: f64) -> i32 {
    let lat = lat.abs();
    if lat < 1e-9 {
        return 59;
    }
    if (lat - 87.0).abs() < 1e-9 {
        return 2;
    }
    if lat > 87.0 {
        return 1;
    }
    let a = 1.0 - (PI / 30.0).cos();
    let b = (PI / 180.0 * lat).cos().powi(2);
    (TAU / (1.0 - a / b).acos()).floor() as i32
}

fn normalize_lon(lon: f64) -> f64 {
    let lon = (lon + 180.0).rem_euclid(360.0) - 180.0;
    if lon == -180.0 { 180.0 } else { lon }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct CprFrame {
    lat: f64,
    lon: f64,
    ts_ms: i64,
}

fn cpr_fraction(raw: u32) -> f64 {
    f64::from(raw) / 131_072.0
}

/// Airborne global decode from an even/odd pair; `newest_odd` picks which frame's position is
/// reported.
fn cpr_global_airborne(even: CprFrame, odd: CprFrame, newest_odd: bool) -> Option<(f64, f64)> {
    let (dlat0, dlat1) = (360.0 / 60.0, 360.0 / 59.0);
    let j = (59.0 * even.lat - 60.0 * odd.lat + 0.5).floor();
    let wrap = |lat: f64| if lat >= 270.0 { lat - 360.0 } else { lat };
    let lat0 = wrap(dlat0 * (j.rem_euclid(60.0) + even.lat));
    let lat1 = wrap(dlat1 * (j.rem_euclid(59.0) + odd.lat));
    if lat0.abs() > 90.0 || lat1.abs() > 90.0 || cpr_nl(lat0) != cpr_nl(lat1) {
        return None;
    }
    let (lat, lon_cpr, nl) = if newest_odd {
        (lat1, odd.lon, cpr_nl(lat1))
    } else {
        (lat0, even.lon, cpr_nl(lat0))
    };
    let ni = (nl - i32::from(newest_odd)).max(1);
    let m = (even.lon * f64::from(nl - 1) - odd.lon * f64::from(nl) + 0.5).floor();
    let lon = 360.0 / f64::from(ni) * (m.rem_euclid(f64::from(ni)) + lon_cpr);
    Some((lat, normalize_lon(lon)))
}

/// Single-frame decode against a reference within half a zone; `span` is 360° airborne, 90°
/// surface.
fn cpr_local(ref_lat: f64, ref_lon: f64, frame: CprFrame, odd: bool, span: f64) -> (f64, f64) {
    let i = f64::from(u8::from(odd));
    let dlat = span / (60.0 - i);
    let j = (ref_lat / dlat).floor() + (ref_lat.rem_euclid(dlat) / dlat - frame.lat + 0.5).floor();
    let lat = dlat * (j + frame.lat);
    let dlon = span / (f64::from(cpr_nl(lat)) - i).max(1.0);
    let m = (ref_lon / dlon).floor() + (ref_lon.rem_euclid(dlon) / dlon - frame.lon + 0.5).floor();
    (lat, normalize_lon(dlon * (m + frame.lon)))
}

fn haversine_km(a: (f64, f64), b: (f64, f64)) -> f64 {
    let (la1, la2) = (a.0.to_radians(), b.0.to_radians());
    let dlat = la2 - la1;
    let dlon = (b.1 - a.1).to_radians();
    let h = (dlat / 2.0).sin().powi(2) + la1.cos() * la2.cos() * (dlon / 2.0).sin().powi(2);
    2.0 * EARTH_RADIUS_KM * h.sqrt().min(1.0).asin()
}

fn surface_speed_kt(movement: u32) -> Option<f32> {
    let m = movement as f32;
    match movement {
        1 => Some(0.0),
        2..=8 => Some(0.125 * (m - 1.0)),
        9..=12 => Some(1.0 + 0.25 * (m - 9.0)),
        13..=38 => Some(2.0 + 0.5 * (m - 13.0)),
        39..=93 => Some(15.0 + (m - 39.0)),
        94..=108 => Some(70.0 + 2.0 * (m - 94.0)),
        109..=123 => Some(100.0 + 5.0 * (m - 109.0)),
        124 => Some(175.0),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Fix {
    lat: f64,
    lon: f64,
    ts_ms: i64,
    /// Derived from a global decode (directly or by local chaining from one). Receiver-relative
    /// local fixes are provisional: they can sit in the wrong CPR zone, so they never seed later
    /// local decodes.
    anchored: bool,
}

#[derive(Debug, Clone, Default)]
struct Track {
    last_seen_ms: i64,
    callsign: Option<String>,
    even: Option<CprFrame>,
    odd: Option<CprFrame>,
    surface: bool,
    position: Option<Fix>,
    alt_baro_ft: Option<i32>,
    alt_baro_ms: i64,
    alt_geom_ft: Option<i32>,
    gs_kt: Option<f32>,
    track_deg: Option<f32>,
    vert_rate_fpm: Option<i32>,
    on_ground: bool,
    squawk: Option<String>,
}

/// Streaming box resampler from |IQ| at any input rate to the 4 MS/s half-bit envelope grid.
#[derive(Debug, Clone)]
struct EnvelopeStream {
    sample_rate_hz: u32,
    mags: Vec<f32>,
    mag_base: u64,
    input_count: u64,
    next_env: u64,
    env: Vec<f32>,
    env_base: u64,
    scan: u64,
    pending_byte: Option<u8>,
}

impl EnvelopeStream {
    fn new(sample_rate_hz: u32) -> Self {
        Self {
            sample_rate_hz,
            mags: Vec::new(),
            mag_base: 0,
            input_count: 0,
            next_env: 0,
            env: Vec::new(),
            env_base: 0,
            scan: 0,
            pending_byte: None,
        }
    }

    /// Appends the chunk; returns the absolute input index of its first complete sample.
    fn push_cu8(&mut self, cu8: &[u8]) -> u64 {
        let level = |b: u8| f32::from(b) - 127.5;
        let mag = |i: u8, q: u8| level(i).hypot(level(q)) / 127.5;
        let mut bytes = cu8;
        let first = self.input_count;
        if let (Some(i), Some((&q, rest))) = (self.pending_byte, bytes.split_first()) {
            self.mags.push(mag(i, q));
            self.pending_byte = None;
            bytes = rest;
        }
        self.mags
            .extend(bytes.as_chunks::<2>().0.iter().map(|iq| mag(iq[0], iq[1])));
        if bytes.len() % 2 == 1 {
            self.pending_byte = bytes.last().copied();
        }
        self.input_count = self.mag_base + self.mags.len() as u64;
        self.resample();
        first
    }

    fn resample(&mut self) {
        let fs = u128::from(self.sample_rate_hz);
        let rate = u128::from(ENV_RATE);
        let mut prefix = Vec::with_capacity(self.mags.len() + 1);
        prefix.push(0.0f64);
        let mut acc = 0.0f64;
        for &m in &self.mags {
            acc += f64::from(m);
            prefix.push(acc);
        }
        let base = self.mag_base;
        let mags = &self.mags;
        let integral = |num: u128| -> f64 {
            let q = (num / rate) as u64 - base;
            let frac = (num % rate) as f64 / rate as f64;
            let q = q as usize;
            prefix[q]
                + if frac > 0.0 {
                    frac * f64::from(mags[q])
                } else {
                    0.0
                }
        };
        let width = 2.0 * fs as f64 / rate as f64;
        let limit = u128::from(self.input_count) * rate;
        while u128::from(self.next_env + 2) * fs <= limit {
            let j = u128::from(self.next_env);
            let v = (integral((j + 2) * fs) - integral(j * fs)) / width;
            self.env.push(v as f32);
            self.next_env += 1;
        }
        let keep_from = (u128::from(self.next_env) * fs / rate) as u64;
        let drop = (keep_from - self.mag_base) as usize;
        self.mags.drain(..drop);
        self.mag_base = keep_from;
    }

    fn env_at(&self, abs: u64) -> &[f32] {
        &self.env[(abs - self.env_base) as usize..]
    }
}

const PREAMBLE: [u8; PREAMBLE_HALVES] = [1, 0, 1, 0, 0, 0, 0, 1, 0, 1, 0, 0, 0, 0, 0, 0];
/// Preamble half-bits with no pulse in themselves or either neighbour.
const QUIET: [usize; 6] = [4, 5, 11, 12, 13, 14];
/// Rows of the ISI fit: half-bits 0..15 (half-bit 15 would depend on the first data half-bit).
const FIT_ROWS: usize = PREAMBLE_HALVES - 1;
/// Grid offsets (0.25 µs each) tried around a preamble hit.
const CANDIDATE_SPAN: u64 = 4;
const FRAME_HALVES: usize = PREAMBLE_HALVES + 2 * DATA_BITS;

/// Envelope model for one candidate: each half-bit window sees
/// `prev·x[k-1] + cur·x[k] + next·x[k+1] + floor`, absorbing sampling-phase smear (a 2 MS/s
/// grid half a sample off a frame blends adjacent half-bits ~50/50).
#[derive(Debug, Clone, Copy)]
struct Taps {
    prev: f64,
    cur: f64,
    next: f64,
    floor: f64,
}

impl Taps {
    fn predict(&self, p: u8, c: u8, n: u8) -> f64 {
        self.prev * f64::from(p) + self.cur * f64::from(c) + self.next * f64::from(n) + self.floor
    }

    fn amplitude(&self) -> f64 {
        self.prev + self.cur + self.next
    }
}

fn half(w: &[f32], k: usize) -> f64 {
    f64::from(w[k * HALF_BIT])
}

fn preamble_score(w: &[f32]) -> Option<f64> {
    let pulses = [0, 2, 7, 9].map(|k| half(w, k));
    let quiet = QUIET.map(|k| half(w, k));
    let pmin = pulses.iter().copied().fold(f64::INFINITY, f64::min);
    let pmean = pulses.iter().sum::<f64>() / pulses.len() as f64;
    let qmax = quiet.iter().copied().fold(0.0, f64::max);
    let qmean = quiet.iter().sum::<f64>() / quiet.len() as f64;
    (pmin > qmax && pmean > 2.0 * qmean).then_some(pmean - qmax)
}

/// Least-squares tap fit over half-bits `0..rows` given the half-bit sequence `x`.
fn fit_taps(w: &[f32], rows: usize, x: impl Fn(usize) -> u8) -> Option<Taps> {
    let mut ata = [[0.0f64; 4]; 4];
    let mut atb = [0.0f64; 4];
    for k in 0..rows {
        let prev = if k == 0 { 0 } else { x(k - 1) };
        let r = [f64::from(prev), f64::from(x(k)), f64::from(x(k + 1)), 1.0];
        let h = half(w, k);
        for i in 0..4 {
            atb[i] += r[i] * h;
            for j in 0..4 {
                ata[i][j] += r[i] * r[j];
            }
        }
    }
    for col in 0..4 {
        let pivot = (col..4).max_by(|&a, &b| ata[a][col].abs().total_cmp(&ata[b][col].abs()))?;
        ata.swap(col, pivot);
        atb.swap(col, pivot);
        let d = ata[col][col];
        if d.abs() < 1e-12 {
            return None;
        }
        for r in 0..4 {
            if r != col {
                let f = ata[r][col] / d;
                let pivot_row = ata[col];
                ata[r]
                    .iter_mut()
                    .zip(pivot_row)
                    .for_each(|(v, p)| *v -= f * p);
                atb[r] -= f * atb[col];
            }
        }
    }
    let u: [f64; 4] = std::array::from_fn(|i| atb[i] / ata[i][i]);
    let taps = Taps {
        prev: u[0],
        cur: u[1],
        next: u[2],
        floor: u[3],
    };
    (taps.cur > 0.0 && taps.cur >= 0.5 * taps.prev.max(taps.next)).then_some(taps)
}

fn preamble_taps(w: &[f32]) -> Option<Taps> {
    fit_taps(w, FIT_ROWS, |k| PREAMBLE.get(k).copied().unwrap_or(0))
}

fn set_bit(msg: &mut [u8; MODES_LONG_BYTES], bit: usize) {
    msg[bit / 8] |= 0x80 >> (bit % 8);
}

/// Plain Manchester compare: no error propagation, but blind to phase smear.
fn demod_compare(w: &[f32]) -> [u8; MODES_LONG_BYTES] {
    let mut msg = [0u8; MODES_LONG_BYTES];
    for bit in 0..DATA_BITS {
        let k = PREAMBLE_HALVES + 2 * bit;
        if half(w, k) > half(w, k + 1) {
            set_bit(&mut msg, bit);
        }
    }
    msg
}

/// Maximum-likelihood bit sequence under the tap model: a 2-state Viterbi over bits, since each
/// half-bit observation depends only on the neighbouring bits.
fn demod_viterbi(w: &[f32], taps: &Taps) -> [u8; MODES_LONG_BYTES] {
    let sq = |k: usize, p: u8, c: u8, n: u8| (half(w, k) - taps.predict(p, c, n)).powi(2);
    let last = PREAMBLE_HALVES - 1;
    let mut cost = [0u8, 1].map(|q| {
        sq(last, PREAMBLE[last - 1], PREAMBLE[last], q)
            + sq(PREAMBLE_HALVES, PREAMBLE[last], q, 1 - q)
    });
    let mut paths = [0u128, 1];
    for bit in 1..DATA_BITS {
        let k = PREAMBLE_HALVES + 2 * bit;
        let step =
            |p: u8, q: u8| cost[usize::from(p)] + sq(k - 1, p, 1 - p, q) + sq(k, 1 - p, q, 1 - q);
        let mut next_cost = [0.0; 2];
        let mut next_paths = [0u128; 2];
        for q in [0u8, 1] {
            let p = u8::from(step(1, q) < step(0, q));
            next_cost[usize::from(q)] = step(p, q);
            next_paths[usize::from(q)] = (paths[usize::from(p)] << 1) | u128::from(q);
        }
        cost = next_cost;
        paths = next_paths;
    }
    let end = FRAME_HALVES - 1;
    let tail = |q: u8| cost[usize::from(q)] + sq(end, q, 1 - q, 0);
    let best = paths[usize::from(tail(1) < tail(0))];
    let mut msg = [0u8; MODES_LONG_BYTES];
    for bit in 0..DATA_BITS {
        if (best >> (DATA_BITS - 1 - bit)) & 1 == 1 {
            set_bit(&mut msg, bit);
        }
    }
    msg
}

fn frame_half(msg: &[u8; MODES_LONG_BYTES], k: usize) -> u8 {
    match k {
        _ if k < PREAMBLE_HALVES => PREAMBLE[k],
        _ if k < FRAME_HALVES => {
            let b = (k - PREAMBLE_HALVES) / 2;
            let bit = (msg[b / 8] >> (7 - b % 8)) & 1;
            if (k - PREAMBLE_HALVES).is_multiple_of(2) {
                bit
            } else {
                1 - bit
            }
        }
        _ => 0,
    }
}

/// Pulse power over the envelope model residual, scaled to per-sample IQ SNR.
fn estimate_snr_db(w: &[f32], taps: &Taps, msg: &[u8; MODES_LONG_BYTES]) -> f32 {
    let mut sq = 0.0;
    for k in 0..FRAME_HALVES {
        let p = if k == 0 { 0 } else { frame_half(msg, k - 1) };
        let r = half(w, k) - taps.predict(p, frame_half(msg, k), frame_half(msg, k + 1));
        sq += r * r;
    }
    let var = (sq / FRAME_HALVES as f64).max(1e-12);
    (10.0 * (taps.amplitude().powi(2) / (2.0 * var)).log10()).clamp(-10.0, 60.0) as f32
}

/// Native Mode-S 1090 MHz extended-squitter (DF17/DF18) demodulator, CRC-24 checker and
/// position/velocity/identity decoder with bounded per-ICAO state.
#[derive(Debug, Clone)]
pub struct AdsbDecoder {
    receiver: Option<(f64, f64)>,
    tracks: HashMap<u32, Track>,
    stream: Option<EnvelopeStream>,
    accepted: u64,
}

impl AdsbDecoder {
    /// `ref_lat`/`ref_lon` is the receiver position, used for single-frame CPR decoding and range
    /// sanity checks. Pass NaN to disable both; positions then need an even/odd pair first.
    pub fn new(ref_lat: f64, ref_lon: f64) -> Self {
        let valid = ref_lat.is_finite()
            && ref_lon.is_finite()
            && ref_lat.abs() <= 90.0
            && ref_lon.abs() <= 180.0;
        Self {
            receiver: valid.then_some((ref_lat, ref_lon)),
            tracks: HashMap::new(),
            stream: None,
            accepted: 0,
        }
    }

    /// Creates a decoder with no assumed receiver coordinates (decodes global CPR pairs anywhere
    /// on Earth without range-clipping against a default site).
    pub fn unlocated() -> Self {
        Self::new(f64::NAN, f64::NAN)
    }

    /// Median position of all globally-anchored aircraft fixes currently tracked, used to infer
    /// receiver location when no site coordinates were configured.
    pub fn inferred_receiver_position(&self) -> Option<(f64, f64)> {
        let mut lats = Vec::new();
        let mut lons = Vec::new();
        for track in self.tracks.values() {
            if let Some(fix) = track.position
                && fix.anchored
                && fix.lat.is_finite()
                && fix.lon.is_finite()
            {
                lats.push(fix.lat);
                lons.push(fix.lon);
            }
        }
        if lats.is_empty() {
            return None;
        }
        lats.sort_by(f64::total_cmp);
        lons.sort_by(f64::total_cmp);
        Some((lats[lats.len() / 2], lons[lons.len() / 2]))
    }

    pub fn track_count(&self) -> usize {
        self.tracks.len()
    }

    /// Demodulates raw `cu8` IQ. `wall_unix_ms` is the time of the chunk's first sample; frames
    /// that straddle chunk boundaries are decoded once the rest arrives. A change of
    /// `sample_rate_hz` restarts the sample stream but keeps aircraft state.
    pub fn process_cu8(
        &mut self,
        cu8: &[u8],
        sample_rate_hz: u32,
        wall_unix_ms: i64,
    ) -> Vec<DecodedAdsbFrame> {
        if sample_rate_hz == 0 {
            return Vec::new();
        }
        let mut stream = match self.stream.take() {
            Some(s) if s.sample_rate_hz == sample_rate_hz => s,
            _ => EnvelopeStream::new(sample_rate_hz),
        };
        let chunk_start = stream.push_cu8(cu8);
        let chunk_start_s = chunk_start as f64 / f64::from(sample_rate_hz);
        let env_end = stream.env_base + stream.env.len() as u64;
        let mut out = Vec::new();
        let mut i = stream.scan;
        while i + FRAME_ENV as u64 + CANDIDATE_SPAN <= env_end {
            if preamble_score(stream.env_at(i)).is_none() {
                i += 1;
                continue;
            }
            let mut starts: Vec<(f64, u64)> = (i..i + CANDIDATE_SPAN)
                .filter_map(|s| preamble_score(stream.env_at(s)).map(|score| (score, s)))
                .collect();
            starts.sort_by(|a, b| b.0.total_cmp(&a.0));
            let mut decoded = None;
            'search: for (_, start) in starts {
                let w = stream.env_at(start);
                let Some(taps) = preamble_taps(w) else {
                    continue;
                };
                let t = start as f64 / ENV_RATE as f64 - chunk_start_s;
                let ts = wall_unix_ms + (t * 1_000.0).round() as i64;
                let first = demod_viterbi(w, &taps);
                let refit = fit_taps(w, FRAME_HALVES, |k| frame_half(&first, k))
                    .map(|t| (t, demod_viterbi(w, &t)));
                let attempts = [Some((taps, demod_compare(w))), Some((taps, first)), refit];
                for (taps, msg) in attempts.into_iter().flatten() {
                    if !matches!(msg[0] >> 3, 17 | 18) {
                        continue;
                    }
                    let snr = estimate_snr_db(w, &taps, &msg);
                    if let Some(frame) = self.decode_frame_bytes(&msg, snr, ts) {
                        decoded = Some((start, frame));
                        break 'search;
                    }
                }
            }
            match decoded {
                Some((start, frame)) => {
                    out.push(frame);
                    i = start + FRAME_ENV as u64;
                }
                None => i += 1,
            }
        }
        stream.scan = i;
        let drop = (i.min(env_end) - stream.env_base) as usize;
        stream.env.drain(..drop);
        stream.env_base += drop as u64;
        self.stream = Some(stream);
        out
    }

    /// Validates (CRC-24, optional single-bit repair) and decodes one 112-bit frame, merging it
    /// into the per-ICAO state. Only DF17 and DF18 (CF 0, 1, 2, 5, 6) are accepted.
    pub fn decode_frame_bytes(
        &mut self,
        msg: &[u8; MODES_LONG_BYTES],
        snr_db: f32,
        wall_unix_ms: i64,
    ) -> Option<DecodedAdsbFrame> {
        let df = msg[0] >> 3;
        if df != 17 && df != 18 {
            return None;
        }
        let mut msg = *msg;
        let syn = syndrome(&msg);
        let corrected = syn != 0;
        if corrected {
            let bit = correctable_bit(syn)?;
            msg[bit / 8] ^= 0x80 >> (bit % 8);
        }
        let cf_or_ca = bits(&msg, 5, 3);
        let tc = bits(&msg, 32, 5) as u8;
        let imf_bit = match tc {
            0 | 9..=18 | 20..=22 => Some(39),
            5..=8 => Some(52),
            19 if (1..=4).contains(&bits(&msg, 37, 3)) => Some(40),
            28 if bits(&msg, 37, 3) == 1 => Some(87),
            29 => Some(82),
            31 => Some(87),
            _ => None,
        };
        let non_icao = df == 18
            && (matches!(cf_or_ca, 1 | 5)
                || matches!(cf_or_ca, 2 | 6) && imf_bit.is_some_and(|b| bits(&msg, b, 1) == 1));
        if df == 18 && !matches!(cf_or_ca, 0 | 1 | 2 | 5 | 6) {
            return None;
        }
        let addr = bits(&msg, 8, 24);
        let key = addr | (u32::from(non_icao) << 24);
        if self
            .tracks
            .get(&key)
            .is_some_and(|t| wall_unix_ms.saturating_sub(t.last_seen_ms) > ADSB_TRACK_TTL_MS)
        {
            self.tracks.remove(&key);
        }
        if corrected && snr_db < CRC_FIX_MIN_SNR_DB && !self.tracks.contains_key(&key) {
            return None;
        }

        self.make_room(key, wall_unix_ms);
        let receiver = self.receiver;
        let track = self.tracks.entry(key).or_default();
        track.last_seen_ms = wall_unix_ms;
        if df == 17 {
            match cf_or_ca {
                4 => track.on_ground = true,
                5 => track.on_ground = false,
                _ => {}
            }
        }
        if wall_unix_ms.saturating_sub(track.alt_baro_ms) > ADSB_TRACK_TTL_MS {
            track.alt_baro_ft = None;
        }
        let position_updated = apply_me(track, &msg, tc, wall_unix_ms, receiver);

        self.accepted += 1;
        if self.accepted.is_multiple_of(PURGE_EVERY_FRAMES) {
            self.tracks
                .retain(|_, t| wall_unix_ms - t.last_seen_ms <= ADSB_TRACK_TTL_MS);
        }
        let track = &self.tracks[&key];
        Some(DecodedAdsbFrame {
            icao_hex: format!("{}{addr:06X}", if non_icao { "~" } else { "" }),
            df,
            type_code: tc,
            callsign: track.callsign.clone(),
            lat: track.position.map(|p| p.lat),
            lon: track.position.map(|p| p.lon),
            alt_baro_ft: track.alt_baro_ft,
            alt_geom_ft: track.alt_geom_ft,
            gs_kt: track.gs_kt,
            track_deg: track.track_deg,
            vert_rate_fpm: track.vert_rate_fpm,
            on_ground: track.on_ground,
            squawk: track.squawk.clone(),
            snr_db,
            ts_unix_ms: wall_unix_ms,
            raw_hex: to_hex(&msg),
            crc_corrected: corrected,
            position_updated,
        })
    }

    fn make_room(&mut self, key: u32, now_ms: i64) {
        if self.tracks.len() < ADSB_MAX_TRACKS || self.tracks.contains_key(&key) {
            return;
        }
        self.tracks
            .retain(|_, t| now_ms - t.last_seen_ms <= ADSB_TRACK_TTL_MS);
        if self.tracks.len() >= ADSB_MAX_TRACKS
            && let Some(oldest) = self
                .tracks
                .iter()
                .min_by_key(|(_, t)| t.last_seen_ms)
                .map(|(&k, _)| k)
        {
            self.tracks.remove(&oldest);
        }
    }
}

fn apply_me(
    track: &mut Track,
    msg: &[u8; MODES_LONG_BYTES],
    tc: u8,
    now_ms: i64,
    receiver: Option<(f64, f64)>,
) -> bool {
    match tc {
        1..=4 => {
            let callsign: Option<String> = (0..8)
                .map(|k| AIS_CHARSET[bits(msg, 40 + 6 * k, 6) as usize])
                .map(|c| (c != b'#').then_some(c as char))
                .collect();
            if let Some(cs) = callsign.map(|s| s.trim_end().to_string())
                && !cs.is_empty()
            {
                track.callsign = Some(cs);
            }
            false
        }
        5..=8 => {
            track.on_ground = true;
            track.alt_baro_ft = None;
            track.vert_rate_fpm = None;
            track.gs_kt = surface_speed_kt(bits(msg, 37, 7)).or(track.gs_kt);
            if bits(msg, 44, 1) == 1 {
                track.track_deg = Some(bits(msg, 45, 7) as f32 * 360.0 / 128.0);
            }
            apply_position(track, msg, now_ms, receiver, true)
        }
        9..=18 => {
            track.on_ground = false;
            if let Some(alt) = decode_ac12(bits(msg, 40, 12)) {
                track.alt_baro_ft = Some(alt);
                track.alt_baro_ms = now_ms;
            }
            apply_position(track, msg, now_ms, receiver, false)
        }
        20..=22 => {
            track.on_ground = false;
            track.alt_geom_ft = decode_gnss_alt_ft(bits(msg, 40, 12)).or(track.alt_geom_ft);
            apply_position(track, msg, now_ms, receiver, false)
        }
        19 => {
            apply_velocity(track, msg);
            false
        }
        28 if bits(msg, 37, 3) == 1 => {
            let id = decode_id13(bits(msg, 43, 13));
            if id != 0 {
                track.squawk = Some(format!("{id:04x}"));
            }
            false
        }
        _ => false,
    }
}

fn apply_velocity(track: &mut Track, msg: &[u8; MODES_LONG_BYTES]) {
    let subtype = bits(msg, 37, 3);
    if !(1..=4).contains(&subtype) {
        return;
    }
    track.on_ground = false;
    let vr = bits(msg, 69, 9);
    if vr != 0 {
        let sign = if bits(msg, 68, 1) == 1 { -1 } else { 1 };
        track.vert_rate_fpm = Some(sign * (vr as i32 - 1) * 64);
    }
    if subtype != 1 && subtype != 2 {
        return;
    }
    let scale = if subtype == 2 { 4.0 } else { 1.0 };
    let (vew, vns) = (bits(msg, 46, 10), bits(msg, 57, 10));
    if vew != 0 && vns != 0 {
        let sign = |b: u32| if b == 1 { -1.0 } else { 1.0 };
        let vx = sign(bits(msg, 45, 1)) * f64::from(vew - 1) * scale;
        let vy = sign(bits(msg, 56, 1)) * f64::from(vns - 1) * scale;
        track.gs_kt = Some(vx.hypot(vy) as f32);
        track.track_deg = Some(vx.atan2(vy).to_degrees().rem_euclid(360.0) as f32);
    }
}

fn apply_position(
    track: &mut Track,
    msg: &[u8; MODES_LONG_BYTES],
    now_ms: i64,
    receiver: Option<(f64, f64)>,
    surface: bool,
) -> bool {
    let frame = CprFrame {
        lat: cpr_fraction(bits(msg, 54, 17)),
        lon: cpr_fraction(bits(msg, 71, 17)),
        ts_ms: now_ms,
    };
    let odd = bits(msg, 53, 1) == 1;
    if track.surface != surface {
        track.even = None;
        track.odd = None;
        track.surface = surface;
    }
    if odd {
        track.odd = Some(frame);
    } else {
        track.even = Some(frame);
    }

    let in_range =
        |pos: (f64, f64), max_km: f64| receiver.is_none_or(|r| haversine_km(r, pos) <= max_km);
    let global = match (track.even, track.odd) {
        (Some(e), Some(o)) if !surface && (e.ts_ms - o.ts_ms).abs() <= CPR_PAIR_WINDOW_MS => {
            cpr_global_airborne(e, o, odd)
        }
        _ => None,
    };
    if let Some((lat, lon)) = global {
        track.position = in_range((lat, lon), GLOBAL_CPR_MAX_RANGE_KM).then_some(Fix {
            lat,
            lon,
            ts_ms: now_ms,
            anchored: true,
        });
        return track.position.is_some();
    }
    let anchor = track
        .position
        .filter(|p| p.anchored && now_ms - p.ts_ms <= LOCAL_REF_MAX_AGE_MS)
        .map(|p| (p.lat, p.lon));
    let Some((reference, anchored)) = anchor.map(|a| (a, true)).or(receiver.map(|r| (r, false)))
    else {
        return false;
    };
    let span = if surface { 90.0 } else { 360.0 };
    let (lat, lon) = cpr_local(reference.0, reference.1, frame, odd, span);
    if haversine_km(reference, (lat, lon))
        <= if surface {
            45.0
        } else {
            LOCAL_CPR_MAX_RANGE_KM
        }
        && in_range((lat, lon), GLOBAL_CPR_MAX_RANGE_KM)
    {
        track.position = Some(Fix {
            lat,
            lon,
            ts_ms: now_ms,
            anchored,
        });
        return true;
    }
    false
}

/// Synthesizes clean-pulse Mode-S PPM bursts as `cu8` IQ for tests and evals.
///
/// Layout: 60 µs of noise, then frame `k` starting at `60 + k·200.37 µs` (the fractional spacing
/// walks the frame phase across the sample grid), then 60 µs of trailing noise. Pulses have
/// amplitude 0.7 FS with a per-frame carrier phase and are box-integrated over each sample period.
/// `snr_db` is pulse power over complex Gaussian noise power per input sample.
pub fn encode_modes_cu8(
    frames: &[&[u8; MODES_LONG_BYTES]],
    sample_rate_hz: u32,
    snr_db: f32,
) -> Vec<u8> {
    const LEAD_US: f64 = 60.0;
    const SPACING_US: f64 = 200.37;
    const AMPLITUDE: f64 = 0.7;
    let fs = f64::from(sample_rate_hz.max(1));
    let span_us = LEAD_US + frames.len() as f64 * SPACING_US + LEAD_US;
    let num_samples = (span_us * fs / 1e6).ceil() as usize;
    let mut coverage = vec![0.0f64; num_samples];
    let mut phase_of = vec![0.0f64; num_samples];

    for (k, msg) in frames.iter().enumerate() {
        let start_us = LEAD_US + k as f64 * SPACING_US;
        let phase = (k as f64 * 2.17).rem_euclid(TAU);
        let mut pulses: Vec<f64> = vec![0.0, 1.0, 3.5, 4.5];
        for bit in 0..DATA_BITS {
            let one = msg[bit / 8] & (0x80 >> (bit % 8)) != 0;
            pulses.push(8.0 + bit as f64 + if one { 0.0 } else { 0.5 });
        }
        for p in pulses {
            let (a, b) = ((start_us + p) * fs / 1e6, (start_us + p + 0.5) * fs / 1e6);
            let mut n = a.floor() as usize;
            while (n as f64) < b && n < num_samples {
                let overlap = (b.min(n as f64 + 1.0) - a.max(n as f64)).max(0.0);
                coverage[n] += overlap;
                phase_of[n] = phase;
                n += 1;
            }
        }
    }

    let sigma = AMPLITUDE * 10f64.powf(-f64::from(snr_db) / 20.0) / 2f64.sqrt();
    let mut state = 0x5EED_1090_u64;
    let mut next_unit = || {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) >> 11) as f64 / (1u64 << 53) as f64
    };
    let samples: Vec<Complex32> = coverage
        .iter()
        .zip(&phase_of)
        .map(|(&c, &ph)| {
            let r = (-2.0 * (1.0 - next_unit()).ln()).sqrt() * sigma;
            let theta = TAU * next_unit();
            let level = AMPLITUDE * c.min(1.0);
            Complex32::new(
                (level * ph.cos() + r * theta.cos()) as f32,
                (level * ph.sin() + r * theta.sin()) as f32,
            )
        })
        .collect();
    complex_to_cu8(&samples)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CALLSIGN: &str = "8D4840D6202CC371C32CE0576098";
    const POS_EVEN: &str = "8D40621D58C382D690C8AC2863A7";
    const POS_ODD: &str = "8D40621D58C386435CC412692AD6";
    const VELOCITY: &str = "8D485020994409940838175B284F";
    const REF: (f64, f64) = (52.258, 3.918);

    fn frame(hex: &str) -> [u8; MODES_LONG_BYTES] {
        parse_modes_hex(hex).unwrap()
    }

    fn close(a: f64, b: f64, tol: f64) -> bool {
        (a - b).abs() <= tol
    }

    #[test]
    fn crc_accepts_known_frames_and_table_is_unique() {
        for hex in [CALLSIGN, POS_EVEN, POS_ODD, VELOCITY] {
            assert_eq!(syndrome(&frame(hex)), 0, "{hex}");
        }
        let table = single_bit_syndromes();
        let mut sorted = table.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted.len(), DATA_BITS);
        assert!(!table.contains(&0));
    }

    #[test]
    fn decodes_callsign() {
        let mut dec = AdsbDecoder::new(REF.0, REF.1);
        let f = dec.decode_frame_bytes(&frame(CALLSIGN), 30.0, 1).unwrap();
        assert_eq!(f.icao_hex, "4840D6");
        assert_eq!(f.type_code, 4);
        assert_eq!(f.callsign.as_deref(), Some("KLM1023"));
        assert_eq!(f.raw_hex, CALLSIGN);
        assert!(!f.crc_corrected);
    }

    #[test]
    fn global_cpr_pair_decodes_without_reference() {
        let mut dec = AdsbDecoder::new(f64::NAN, f64::NAN);
        let odd = dec
            .decode_frame_bytes(&frame(POS_ODD), 30.0, 1_457_996_400_000)
            .unwrap();
        assert_eq!(odd.lat, None, "no reference, no single-frame position");
        assert_eq!(odd.alt_baro_ft, Some(38_000));
        let even = dec
            .decode_frame_bytes(&frame(POS_EVEN), 30.0, 1_457_996_402_000)
            .unwrap();
        assert_eq!(even.icao_hex, "40621D");
        assert!(close(even.lat.unwrap(), 52.257_202_148_437_5, 1e-9));
        assert!(close(even.lon.unwrap(), 3.919_372_558_593_75, 1e-9));
        assert_eq!(even.alt_baro_ft, Some(38_000));
        assert!(!even.on_ground);
    }

    #[test]
    fn global_fix_overrides_zone_ambiguous_local_fix() {
        // ~400 km south: farther than half an odd CPR zone, so the lone odd frame lands a zone off.
        let mut dec = AdsbDecoder::new(48.66, 3.92);
        let odd = dec.decode_frame_bytes(&frame(POS_ODD), 30.0, 0).unwrap();
        assert_eq!(odd.lat, None);
        assert!(!odd.position_updated);
        let even = dec
            .decode_frame_bytes(&frame(POS_EVEN), 30.0, 2_000)
            .unwrap();
        assert!(close(even.lat.unwrap(), 52.257_202_148_437_5, 1e-9));
    }

    #[test]
    fn out_of_range_global_fix_clears_position() {
        let mut dec = AdsbDecoder::new(0.0, 0.0);
        dec.decode_frame_bytes(&frame(POS_ODD), 30.0, 0).unwrap();
        let even = dec
            .decode_frame_bytes(&frame(POS_EVEN), 30.0, 2_000)
            .unwrap();
        assert_eq!(even.lat, None);
    }

    #[test]
    fn stale_cpr_pair_is_not_combined() {
        let mut dec = AdsbDecoder::new(f64::NAN, f64::NAN);
        dec.decode_frame_bytes(&frame(POS_ODD), 30.0, 0).unwrap();
        let even = dec
            .decode_frame_bytes(&frame(POS_EVEN), 30.0, CPR_PAIR_WINDOW_MS + 1)
            .unwrap();
        assert_eq!(even.lat, None);
    }

    #[test]
    fn local_cpr_decodes_single_frame_near_reference() {
        let mut dec = AdsbDecoder::new(REF.0, REF.1);
        let f = dec.decode_frame_bytes(&frame(POS_EVEN), 30.0, 0).unwrap();
        assert!(close(f.lat.unwrap(), 52.257_202_148_437_5, 1e-9));
        assert!(close(f.lon.unwrap(), 3.919_372_558_593_75, 1e-9));
    }

    #[test]
    fn decodes_airborne_velocity() {
        let mut dec = AdsbDecoder::new(REF.0, REF.1);
        let f = dec.decode_frame_bytes(&frame(VELOCITY), 30.0, 0).unwrap();
        assert_eq!(f.icao_hex, "485020");
        assert!(close(f64::from(f.gs_kt.unwrap()), 159.20, 0.01));
        assert!(close(f64::from(f.track_deg.unwrap()), 182.88, 0.01));
        assert_eq!(f.vert_rate_fpm, Some(-832));
    }

    #[test]
    fn merges_state_per_icao() {
        let mut dec = AdsbDecoder::new(REF.0, REF.1);
        let mut ident = frame(CALLSIGN);
        ident[1..4].copy_from_slice(&frame(POS_EVEN)[1..4]);
        let parity = crc24(&ident[..11]).to_be_bytes();
        ident[11..].copy_from_slice(&parity[1..]);
        dec.decode_frame_bytes(&ident, 30.0, 0).unwrap();
        let f = dec.decode_frame_bytes(&frame(POS_EVEN), 30.0, 5).unwrap();
        assert_eq!(f.callsign.as_deref(), Some("KLM1023"));
        assert!(f.lat.is_some());
        assert_eq!(dec.track_count(), 1);
    }

    #[test]
    fn single_bit_fix_respects_trust_policy() {
        let mut damaged = frame(CALLSIGN);
        damaged[7] ^= 0x10;
        let mut dec = AdsbDecoder::new(REF.0, REF.1);
        assert!(dec.decode_frame_bytes(&damaged, 5.0, 0).is_none());
        let fixed = dec.decode_frame_bytes(&damaged, 20.0, 0).unwrap();
        assert!(fixed.crc_corrected);
        assert_eq!(fixed.raw_hex, CALLSIGN);
        assert_eq!(fixed.callsign.as_deref(), Some("KLM1023"));

        let mut seen = AdsbDecoder::new(REF.0, REF.1);
        seen.decode_frame_bytes(&frame(CALLSIGN), 30.0, 0).unwrap();
        assert!(seen.decode_frame_bytes(&damaged, 5.0, 1).is_some());
    }

    #[test]
    fn df18_imf_and_airspeed_vertical_rates_follow_message_layout() {
        for cf in [2, 6] {
            for (tc, sub, bit) in [
                (11, 0, 39),
                (5, 0, 52),
                (19, 3, 40),
                (19, 4, 40),
                (28, 1, 87),
                (29, 0, 82),
                (31, 0, 87),
            ] {
                let mut msg = [0; MODES_LONG_BYTES];
                msg[0] = 18 << 3 | cf;
                msg[4] = tc << 3 | sub;
                set_bit(&mut msg, bit);
                set_bit(&mut msg, 76);
                let parity = crc24(&msg[..11]).to_be_bytes();
                msg[11..].copy_from_slice(&parity[1..]);
                let f = AdsbDecoder::new(0.0, 0.0)
                    .decode_frame_bytes(&msg, 30.0, 0)
                    .unwrap();
                assert!(f.icao_hex.starts_with('~'));
                if tc == 19 {
                    assert_eq!(f.vert_rate_fpm, Some(64));
                }
            }
        }
    }

    #[test]
    fn expired_address_cannot_authorize_crc_repair_or_supply_altitude() {
        let mut d = AdsbDecoder::new(0.0, 0.0);
        let mut msg = frame(POS_ODD);
        d.decode_frame_bytes(&msg, 30.0, 0).unwrap();
        msg[8] ^= 1;
        assert!(
            d.decode_frame_bytes(&msg, 0.0, ADSB_TRACK_TTL_MS + 1)
                .is_none()
        );
        msg = frame(POS_ODD);
        d.decode_frame_bytes(&msg, 30.0, 0).unwrap();
        msg[5] = 0;
        msg[6] &= 15;
        let crc = crc24(&msg[..11]).to_be_bytes();
        msg[11..].copy_from_slice(&crc[1..]);
        assert_eq!(
            d.decode_frame_bytes(&msg, 30.0, ADSB_TRACK_TTL_MS / 2)
                .unwrap()
                .alt_baro_ft,
            Some(38_000)
        );
        assert_eq!(
            d.decode_frame_bytes(&msg, 30.0, ADSB_TRACK_TTL_MS + 2)
                .unwrap()
                .alt_baro_ft,
            None
        );
    }

    #[test]
    fn rejects_bad_crc_and_other_formats() {
        let mut dec = AdsbDecoder::new(REF.0, REF.1);
        let mut two_bits = frame(CALLSIGN);
        two_bits[6] ^= 0x01;
        two_bits[9] ^= 0x40;
        assert!(dec.decode_frame_bytes(&two_bits, 40.0, 0).is_none());
        let mut df_bit = frame(CALLSIGN);
        df_bit[0] ^= 0x08;
        assert!(dec.decode_frame_bytes(&df_bit, 40.0, 0).is_none());
        let mut df11 = [0u8; MODES_LONG_BYTES];
        df11[0] = 11 << 3;
        assert!(dec.decode_frame_bytes(&df11, 40.0, 0).is_none());
        assert_eq!(dec.track_count(), 0);
    }

    #[test]
    fn gillham_altitudes_are_a_bijection() {
        let mut seen: Vec<i32> = (0u32..4_096)
            .filter(|ac12| ac12 & 0x10 == 0)
            .filter_map(decode_ac12)
            .collect();
        let total = seen.len();
        seen.sort_unstable();
        seen.dedup();
        assert_eq!(total, seen.len());
        assert_eq!(seen.len(), 1_280);
        assert_eq!((seen[0], *seen.last().unwrap()), (-1_200, 126_700));
        assert!(seen.windows(2).all(|w| w[1] - w[0] == 100));
        assert_eq!(decode_ac12(0xC38), Some(38_000));
    }

    #[test]
    fn decodes_squawk_from_emergency_status() {
        let mut msg = frame(CALLSIGN);
        msg[4] = (28 << 3) | 1;
        msg[5] = 0;
        msg[6] = 0;
        msg[7..11].fill(0);
        // Squawk 7700 → A=7 (A4 A2 A1), B=7, C=0, D=0.
        let id13: u32 = 0x0800 | 0x0200 | 0x0080 | 0x0020 | 0x0008 | 0x0002;
        for bit in 0..13 {
            if id13 & (1 << (12 - bit)) != 0 {
                let pos = 43 + bit;
                msg[pos / 8] |= 0x80 >> (pos % 8);
            }
        }
        let parity = crc24(&msg[..11]).to_be_bytes();
        msg[11..].copy_from_slice(&parity[1..]);
        let f = AdsbDecoder::new(REF.0, REF.1)
            .decode_frame_bytes(&msg, 30.0, 0)
            .unwrap();
        assert_eq!(f.squawk.as_deref(), Some("7700"));
    }

    fn scene() -> Vec<[u8; MODES_LONG_BYTES]> {
        [CALLSIGN, POS_ODD, POS_EVEN, VELOCITY]
            .iter()
            .cycle()
            .take(10)
            .map(|h| frame(h))
            .collect()
    }

    fn run_chunks(cu8: &[u8], rate: u32, sizes: &[usize]) -> Vec<DecodedAdsbFrame> {
        let mut dec = AdsbDecoder::new(REF.0, REF.1);
        let mut out = Vec::new();
        let (mut pos, mut i) = (0, 0);
        while pos < cu8.len() {
            let end = (pos + sizes[i % sizes.len()]).min(cu8.len());
            let t0 = 1_000_000 + (pos / 2) as i64 * 1_000 / i64::from(rate);
            out.extend(dec.process_cu8(&cu8[pos..end], rate, t0));
            pos = end;
            i += 1;
        }
        out
    }

    #[test]
    fn end_to_end_iq_at_2_0_and_2_4_msps() {
        let frames = scene();
        let refs: Vec<&[u8; MODES_LONG_BYTES]> = frames.iter().collect();
        for rate in [2_000_000u32, 2_400_000] {
            let cu8 = encode_modes_cu8(&refs, rate, 20.0);
            // Split inside frame 2's data block, then also feed ragged (odd-byte) chunks.
            let split = 2 * ((60.0 + 2.0 * 200.37 + 50.0) * f64::from(rate) / 1e6) as usize + 1;
            for sizes in [
                vec![cu8.len()],
                vec![split, cu8.len()],
                vec![1, 997, 4_096, 77],
            ] {
                let got = run_chunks(&cu8, rate, &sizes);
                let hex: Vec<&str> = got.iter().map(|f| f.raw_hex.as_str()).collect();
                let want: Vec<String> = frames.iter().map(|f| to_hex(f)).collect();
                assert_eq!(hex, want, "rate {rate} chunks {:?}", &sizes[..1]);
                assert!(got.iter().all(|f| !f.crc_corrected && f.snr_db > 10.0));
                let pos = got
                    .iter()
                    .find(|f| f.icao_hex == "40621D" && f.lat.is_some());
                let pos = pos.expect("position decoded");
                assert!(close(pos.lat.unwrap(), 52.2658, 1e-3), "lat {:?}", pos.lat);
                for (k, f) in got.iter().enumerate() {
                    let expected = 1_000_000 + ((60.0 + k as f64 * 200.37) / 1_000.0) as i64;
                    assert!((f.ts_unix_ms - expected).abs() <= 1, "ts {}", f.ts_unix_ms);
                }
            }
        }
    }

    #[test]
    fn weak_frames_decode_at_every_phase_and_noise_makes_no_ghosts() {
        let frames: Vec<[u8; MODES_LONG_BYTES]> = scene().into_iter().cycle().take(40).collect();
        let refs: Vec<&[u8; MODES_LONG_BYTES]> = frames.iter().collect();
        // 200.37 µs spacing sweeps every sub-sample phase, including the 2 MS/s half-sample worst
        // case where adjacent half-bits blend ~50/50.
        for (rate, snr_db, min_ok) in [(2_000_000u32, 16.0f32, 37), (2_400_000, 13.0, 37)] {
            let cu8 = encode_modes_cu8(&refs, rate, snr_db);
            let got = run_chunks(&cu8, rate, &[65_536]);
            assert!(
                got.len() >= min_ok,
                "{rate}: {} of 40 at {snr_db} dB",
                got.len()
            );
        }

        for rate in [2_000_000u32, 2_400_000] {
            for dbfs in [-25.0, -10.0, 0.0] {
                let noise = crate::VirtualIq::new(rate, 99)
                    .noise_floor_dbfs(dbfs)
                    .next_cu8(rate as usize / 4);
                assert!(
                    run_chunks(&noise, rate, &[262_144]).is_empty(),
                    "{rate} {dbfs}"
                );
            }
        }
    }

    #[test]
    fn proto_event_mirrors_fields() {
        let mut dec = AdsbDecoder::new(REF.0, REF.1);
        let f = dec.decode_frame_bytes(&frame(POS_EVEN), 21.5, 42).unwrap();
        assert!(f.position_updated);
        let ev = f.to_event();
        assert_eq!(ev.icao_hex, "40621D");
        assert_eq!(ev.alt_baro_ft, Some(38_000));
        assert_eq!(ev.track_deg, None);
        assert_eq!(ev.gs_kt, None);
        assert_eq!(ev.ts_unix_ms, 42);
        assert!(close(ev.lat, 52.2572, 1e-3));
        assert_eq!(ev.snr_db, Some(21.5));

        // Non-position follow-up frame retains cached track state but marks position_updated = false.
        let cs = dec.decode_frame_bytes(&frame(CALLSIGN), 20.0, 50).unwrap();
        assert!(!cs.position_updated);
    }

    #[test]
    fn surface_speed_and_gnss_altitude_match_icao_tables() {
        assert_eq!(surface_speed_kt(0), None);
        assert_eq!(surface_speed_kt(1), Some(0.0));
        assert_eq!(surface_speed_kt(2), Some(0.125));
        assert_eq!(surface_speed_kt(8), Some(0.875));
        assert_eq!(surface_speed_kt(9), Some(1.0));
        assert_eq!(surface_speed_kt(12), Some(1.75));
        assert_eq!(surface_speed_kt(13), Some(2.0));
        assert_eq!(surface_speed_kt(38), Some(14.5));
        assert_eq!(surface_speed_kt(39), Some(15.0));
        assert_eq!(surface_speed_kt(93), Some(69.0));
        assert_eq!(surface_speed_kt(94), Some(70.0));
        assert_eq!(surface_speed_kt(108), Some(98.0));
        assert_eq!(surface_speed_kt(109), Some(100.0));
        assert_eq!(surface_speed_kt(123), Some(170.0));
        assert_eq!(surface_speed_kt(124), Some(175.0));
        assert_eq!(surface_speed_kt(125), None);

        assert_eq!(decode_gnss_alt_ft(0), None);
        assert_eq!(decode_gnss_alt_ft(1000), Some(3_281));
        assert_eq!(decode_gnss_alt_ft(3048), Some(10_000));
    }
}
