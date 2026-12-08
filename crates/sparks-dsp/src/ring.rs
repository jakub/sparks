use std::collections::VecDeque;
use std::ops::Range;

use serde::Serialize;
use sparks_proto::BandPolicy;

use crate::{IqChunk, TuneParams};

pub const DEFAULT_RING_SECONDS: usize = 60;
pub const DEFAULT_RING_SAMPLE_RATE_HZ: usize = 2_400_000;
pub const DEFAULT_CAPACITY_BYTES: usize = DEFAULT_RING_SECONDS * DEFAULT_RING_SAMPLE_RATE_HZ * 2;

#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum RingError {
    #[error("tune rejected by band policy: {0}")]
    PolicyDenied(String),
    #[error("sample rate must be non-zero")]
    ZeroSampleRate,
    #[error("no active tune epoch")]
    NoActiveEpoch,
    #[error("cu8 buffer has odd length {0}")]
    OddLength(usize),
    #[error("sample seq {0} is not inside any retained epoch")]
    SeqNotRetained(u64),
    #[error("no retained epoch tuned to {0} Hz overlaps the requested window")]
    NoMatchingEpoch(u64),
    #[error("invalid window: t0 {t0} must be before t1 {t1}")]
    InvalidWindow { t0: i64, t1: i64 },
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TuneEpochHeader {
    pub epoch_id: u64,
    pub start_seq: u64,
    /// Exclusive.
    pub end_seq: u64,
    pub start_unix_ms: i64,
    pub center_freq_hz: u64,
    pub sample_rate_hz: u32,
    pub gain_db: f32,
    /// Samples lost between the previous epoch and this one.
    pub dropped_samples: u64,
}

impl TuneEpochHeader {
    pub fn tune(&self) -> TuneParams {
        TuneParams {
            center_freq_hz: self.center_freq_hz,
            sample_rate_hz: self.sample_rate_hz,
            gain_db: self.gain_db,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PreRoll {
    pub header: TuneEpochHeader,
    pub start_seq: u64,
    pub end_seq: u64,
    pub samples_cu8: Vec<u8>,
    /// The requested pre-roll reached behind the epoch start or evicted history and was shortened.
    pub clamped_to_epoch: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RewindResult {
    pub samples_cu8: Vec<u8>,
    pub sample_rate_hz: u32,
    pub center_freq_hz: u64,
    pub gain_db: f32,
    pub epoch_id: u64,
    /// Wall time of the first returned sample, if any.
    pub start_unix_ms: Option<f64>,
    pub partial_coverage: bool,
    /// The window straddles a retune or USB drop; only the matching epoch's samples are returned.
    pub epoch_gap: bool,
    /// Part of the window was already evicted from the ring.
    pub overrun: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DrainWindow {
    pub samples_cu8: Vec<u8>,
    pub start_unix_ms: f64,
    pub end_unix_ms: f64,
    pub next_seq: u64,
    pub epoch_id: u64,
    pub sample_rate_hz: u32,
    pub partial_coverage: bool,
    pub epoch_gap: bool,
}

#[derive(Debug)]
struct Chunk {
    start_seq: u64,
    start_unix_ms: f64,
    data: Vec<u8>,
}

impl Chunk {
    fn len_samples(&self) -> u64 {
        self.data.len() as u64 / 2
    }

    fn end_seq(&self) -> u64 {
        self.start_seq + self.len_samples()
    }
}

#[derive(Debug)]
struct Epoch {
    header: TuneEpochHeader,
    chunks: VecDeque<Chunk>,
}

impl Epoch {
    fn samples_to_ms(&self, samples: u64) -> f64 {
        samples as f64 * 1000.0 / f64::from(self.header.sample_rate_hz)
    }

    fn retained_start_seq(&self) -> u64 {
        self.chunks
            .front()
            .map_or(self.header.end_seq, |c| c.start_seq)
    }

    fn end_unix_ms(&self) -> f64 {
        self.chunks
            .back()
            .map_or(self.header.start_unix_ms as f64, |c| {
                c.start_unix_ms + self.samples_to_ms(c.len_samples())
            })
    }

    fn retained_start_unix_ms(&self) -> f64 {
        self.chunks
            .front()
            .map_or_else(|| self.end_unix_ms(), |c| c.start_unix_ms)
    }

    fn copy_seq_range(&self, start: u64, end: u64, out: &mut Vec<u8>) {
        for chunk in &self.chunks {
            let lo = start.max(chunk.start_seq);
            let hi = end.min(chunk.end_seq());
            if lo < hi {
                let a = ((lo - chunk.start_seq) * 2) as usize;
                let b = ((hi - chunk.start_seq) * 2) as usize;
                out.extend_from_slice(&chunk.data[a..b]);
            }
        }
    }
}

/// RAM ring of raw `cu8` IQ, segmented so that no read ever mixes samples from different tunings.
///
/// Sample sequence numbers are global and monotonic; a USB drop advances the sequence by the
/// number of lost samples so seq arithmetic stays aligned with the sample clock.
#[derive(Debug)]
pub struct TuneEpochRing {
    policy: BandPolicy,
    capacity_bytes: usize,
    used_bytes: usize,
    epochs: VecDeque<Epoch>,
    active: bool,
    next_seq: u64,
    next_epoch_id: u64,
}

impl TuneEpochRing {
    pub fn new(policy: BandPolicy, capacity_bytes: usize) -> Self {
        Self {
            policy,
            capacity_bytes: capacity_bytes.max(2) & !1,
            used_bytes: 0,
            epochs: VecDeque::new(),
            active: false,
            next_seq: 0,
            next_epoch_id: 0,
        }
    }

    pub fn with_default_capacity(policy: BandPolicy) -> Self {
        Self::new(policy, DEFAULT_CAPACITY_BYTES)
    }

    pub fn capacity_bytes(&self) -> usize {
        self.capacity_bytes
    }

    pub fn used_bytes(&self) -> usize {
        self.used_bytes
    }

    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    pub fn current_epoch(&self) -> Option<&TuneEpochHeader> {
        self.active
            .then(|| self.epochs.back())
            .flatten()
            .map(|e| &e.header)
    }

    pub fn epochs(&self) -> impl Iterator<Item = &TuneEpochHeader> {
        self.epochs.iter().map(|e| &e.header)
    }

    /// Ends the current active epoch (for example on USB disconnect) so the next ingested chunk
    /// opens a fresh epoch rather than stitching across the outage.
    pub fn end_epoch(&mut self) {
        self.active = false;
    }

    /// Starts a new epoch when the tuning changed or samples were dropped; otherwise returns the
    /// current one. A policy rejection deactivates the ring so later pushes cannot be attributed to
    /// the previous tuning.
    pub fn begin_epoch(
        &mut self,
        tune: TuneParams,
        wall_unix_ms: i64,
        dropped_samples: u64,
    ) -> Result<TuneEpochHeader, RingError> {
        if tune.sample_rate_hz == 0 {
            self.active = false;
            return Err(RingError::ZeroSampleRate);
        }
        if let Err(reason) = self
            .policy
            .check_span(tune.center_freq_hz, tune.sample_rate_hz)
        {
            self.active = false;
            return Err(RingError::PolicyDenied(reason));
        }
        if dropped_samples == 0
            && let Some(current) = self.current_epoch()
            && current.tune() == tune
        {
            return Ok(current.clone());
        }

        self.next_seq += dropped_samples;
        let header = TuneEpochHeader {
            epoch_id: self.next_epoch_id,
            start_seq: self.next_seq,
            end_seq: self.next_seq,
            start_unix_ms: wall_unix_ms,
            center_freq_hz: tune.center_freq_hz,
            sample_rate_hz: tune.sample_rate_hz,
            gain_db: tune.gain_db,
            dropped_samples,
        };
        self.next_epoch_id += 1;
        self.epochs.retain(|e| !e.chunks.is_empty());
        self.epochs.push_back(Epoch {
            header: header.clone(),
            chunks: VecDeque::new(),
        });
        self.active = true;
        Ok(header)
    }

    /// Appends samples to the active epoch; `wall_unix_ms` is the time of the first sample.
    pub fn push_samples(&mut self, cu8: &[u8], wall_unix_ms: i64) -> Result<Range<u64>, RingError> {
        if !self.active {
            return Err(RingError::NoActiveEpoch);
        }
        if !cu8.len().is_multiple_of(2) {
            return Err(RingError::OddLength(cu8.len()));
        }
        let start = self.next_seq;
        if cu8.is_empty() {
            return Ok(start..start);
        }
        let n = cu8.len() as u64 / 2;
        let epoch = self.epochs.back_mut().ok_or(RingError::NoActiveEpoch)?;
        epoch.chunks.push_back(Chunk {
            start_seq: start,
            start_unix_ms: wall_unix_ms as f64,
            data: cu8.to_vec(),
        });
        epoch.header.end_seq = start + n;
        self.next_seq += n;
        self.used_bytes += cu8.len();
        self.evict();
        Ok(start..start + n)
    }

    pub fn ingest(&mut self, chunk: &IqChunk) -> Result<Range<u64>, RingError> {
        self.begin_epoch(chunk.tune, chunk.wall_unix_ms, chunk.dropped_samples)?;
        self.push_samples(&chunk.samples_cu8, chunk.wall_unix_ms)
    }

    fn evict(&mut self) {
        while self.used_bytes > self.capacity_bytes {
            let excess = self.used_bytes - self.capacity_bytes;
            let Some(epoch) = self.epochs.front_mut() else {
                break;
            };
            let sample_rate_hz = f64::from(epoch.header.sample_rate_hz);
            let Some(chunk) = epoch.chunks.front_mut() else {
                if self.epochs.len() == 1 {
                    break;
                }
                self.epochs.pop_front();
                continue;
            };
            if chunk.data.len() <= excess {
                self.used_bytes -= chunk.data.len();
                epoch.chunks.pop_front();
            } else {
                let trim = excess.next_multiple_of(2);
                chunk.data.drain(..trim);
                let trimmed_samples = (trim / 2) as u64;
                chunk.start_seq += trimmed_samples;
                chunk.start_unix_ms += trimmed_samples as f64 * 1000.0 / sample_rate_hz;
                self.used_bytes -= trim;
            }
        }
        while self.epochs.len() > 1 && self.epochs.front().is_some_and(|e| e.chunks.is_empty()) {
            self.epochs.pop_front();
        }
    }

    pub fn drain_from(
        &self,
        epoch_id: u64,
        cursor_seq: Option<u64>,
        center_freq_hz: u64,
    ) -> Result<DrainWindow, RingError> {
        let epoch = self
            .epochs
            .iter()
            .find(|e| e.header.epoch_id == epoch_id && e.header.center_freq_hz == center_freq_hz)
            .ok_or(RingError::NoMatchingEpoch(center_freq_hz))?;
        let cursor = cursor_seq.unwrap_or(epoch.header.start_seq);
        if cursor > epoch.header.end_seq || cursor < epoch.header.start_seq {
            return Err(RingError::SeqNotRetained(cursor));
        }
        let start = cursor.max(epoch.retained_start_seq());
        let end = epoch.header.end_seq;
        let mut samples = Vec::with_capacity(((end - start) * 2) as usize);
        epoch.copy_seq_range(start, end, &mut samples);
        let start_unix_ms = epoch
            .chunks
            .iter()
            .find(|c| c.end_seq() > start)
            .map_or_else(
                || epoch.end_unix_ms(),
                |c| c.start_unix_ms + epoch.samples_to_ms(start.saturating_sub(c.start_seq)),
            );
        let gap = samples.len() as u64 / 2 != end - cursor;
        Ok(DrainWindow {
            samples_cu8: samples,
            start_unix_ms,
            end_unix_ms: epoch.end_unix_ms(),
            next_seq: end,
            epoch_id,
            sample_rate_hz: epoch.header.sample_rate_hz,
            partial_coverage: gap,
            epoch_gap: gap,
        })
    }

    /// Returns up to `pre_roll_ms` of samples ending at `current_seq`, never earlier than the start
    /// of the epoch containing `current_seq`.
    pub fn extract_pre_roll(
        &self,
        current_seq: u64,
        pre_roll_ms: u32,
    ) -> Result<PreRoll, RingError> {
        // Reverse search: at a retune boundary the seq belongs to the newer epoch, so the pre-roll is
        // empty instead of reaching into the old frequency.
        let epoch = self
            .epochs
            .iter()
            .rev()
            .find(|e| e.header.start_seq <= current_seq && current_seq <= e.header.end_seq)
            .ok_or(RingError::SeqNotRetained(current_seq))?;
        let header = &epoch.header;
        if current_seq < epoch.retained_start_seq() {
            return Err(RingError::SeqNotRetained(current_seq));
        }
        let wanted = u64::from(pre_roll_ms) * u64::from(header.sample_rate_hz) / 1000;
        let ideal_start = current_seq.saturating_sub(wanted);
        let start = ideal_start
            .max(header.start_seq)
            .max(epoch.retained_start_seq())
            .min(current_seq);
        let mut samples_cu8 = Vec::with_capacity(((current_seq - start) * 2) as usize);
        epoch.copy_seq_range(start, current_seq, &mut samples_cu8);
        Ok(PreRoll {
            header: header.clone(),
            start_seq: start,
            end_seq: current_seq,
            samples_cu8,
            clamped_to_epoch: start > ideal_start,
        })
    }

    /// Returns the samples in `[t0_unix_ms, t1_unix_ms)` from the most recent retained epoch tuned
    /// to `expected_center_hz`. Samples from other tunings are never included.
    pub fn rewind(
        &self,
        t0_unix_ms: i64,
        t1_unix_ms: i64,
        expected_center_hz: u64,
    ) -> Result<RewindResult, RingError> {
        self.rewind_matching(t0_unix_ms, t1_unix_ms, expected_center_hz, |e| {
            e.header.center_freq_hz == expected_center_hz
        })
    }

    /// Returns the samples in `[t0_unix_ms, t1_unix_ms)` from the most recent retained epoch whose
    /// passband covers `target_freq_hz` (preferring an exact center match when available).
    pub fn rewind_covering(
        &self,
        t0_unix_ms: i64,
        t1_unix_ms: i64,
        target_freq_hz: u64,
    ) -> Result<RewindResult, RingError> {
        if let Ok(exact) = self.rewind(t0_unix_ms, t1_unix_ms, target_freq_hz) {
            return Ok(exact);
        }
        self.rewind_matching(t0_unix_ms, t1_unix_ms, target_freq_hz, |e| {
            let half = u64::from(e.header.sample_rate_hz) / 2;
            e.header.center_freq_hz.abs_diff(target_freq_hz) <= half
        })
    }

    fn rewind_matching(
        &self,
        t0_unix_ms: i64,
        t1_unix_ms: i64,
        missing_freq_hz: u64,
        predicate: impl Fn(&Epoch) -> bool,
    ) -> Result<RewindResult, RingError> {
        if t0_unix_ms >= t1_unix_ms {
            return Err(RingError::InvalidWindow {
                t0: t0_unix_ms,
                t1: t1_unix_ms,
            });
        }
        let (t0, t1) = (t0_unix_ms as f64, t1_unix_ms as f64);
        let (index, epoch) = self
            .epochs
            .iter()
            .enumerate()
            .rev()
            .find(|(_, e)| {
                predicate(e)
                    && !e.chunks.is_empty()
                    && (e.header.start_unix_ms as f64) < t1
                    && e.end_unix_ms() > t0
            })
            .ok_or(RingError::NoMatchingEpoch(missing_freq_hz))?;
        let header = &epoch.header;
        let rate = f64::from(header.sample_rate_hz);

        const WALL_JITTER_MS: f64 = 20.0;
        let mut samples_cu8 = Vec::new();
        let mut start_unix_ms = None;
        let mut wall_end: Option<f64> = None;
        let mut internal_gap = false;
        let mut copied_through_seq = 0u64;
        for chunk in &epoch.chunks {
            let n = chunk.len_samples();
            internal_gap |= wall_end.is_some_and(|end| {
                chunk.start_unix_ms - end > WALL_JITTER_MS && end < t1 && chunk.start_unix_ms > t0
            });
            let end = chunk.start_unix_ms + epoch.samples_to_ms(n);
            wall_end = Some(wall_end.map_or(end, |previous| previous.max(end)));
            let index_at = |t: f64| {
                let i = ((t - chunk.start_unix_ms) * rate / 1000.0).ceil().max(0.0) as u64;
                i.min(n)
            };
            // Wall-clock jitter can make consecutive chunks overlap in time; seq order wins.
            let lo = index_at(t0).max(copied_through_seq.saturating_sub(chunk.start_seq));
            let hi = index_at(t1);
            if lo >= hi {
                continue;
            }
            internal_gap |= start_unix_ms.is_some() && chunk.start_seq + lo != copied_through_seq;
            let start_ms = chunk.start_unix_ms + epoch.samples_to_ms(lo);
            start_unix_ms.get_or_insert(start_ms);
            samples_cu8.extend_from_slice(&chunk.data[(lo * 2) as usize..(hi * 2) as usize]);
            copied_through_seq = chunk.start_seq + hi;
        }

        let expected_samples = ((t1 - t0) * rate / 1000.0).floor() as u64;
        let got_samples = samples_cu8.len() as u64 / 2;
        let tolerance =
            if got_samples > 0 && t0 >= epoch.retained_start_unix_ms() && t1 <= epoch.end_unix_ms()
            {
                (rate * WALL_JITTER_MS / 1000.0) as u64
            } else {
                (header.sample_rate_hz / 1000).max(2) as u64
            };
        let evicted_head = epoch.retained_start_seq() > header.start_seq;
        let later_epoch_exists = index + 1 < self.epochs.len();

        Ok(RewindResult {
            sample_rate_hz: header.sample_rate_hz,
            center_freq_hz: header.center_freq_hz,
            gain_db: header.gain_db,
            epoch_id: header.epoch_id,
            start_unix_ms,
            partial_coverage: internal_gap || got_samples + tolerance < expected_samples,
            epoch_gap: internal_gap
                || t0 < header.start_unix_ms as f64
                || (later_epoch_exists && t1 > epoch.end_unix_ms()),
            overrun: evicted_head && t0 < epoch.retained_start_unix_ms(),
            samples_cu8,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RATE: u32 = 240_000;
    const VHF_WX: u64 = 162_400_000;
    const VHF_AIR: u64 = 119_500_000;

    fn tune(center_freq_hz: u64) -> TuneParams {
        TuneParams {
            center_freq_hz,
            sample_rate_hz: RATE,
            gain_db: 30.0,
        }
    }

    /// Pushes `ms` of constant-valued samples in 100 ms chunks starting at `t0`.
    fn push_ms(ring: &mut TuneEpochRing, fill: u8, t0: i64, ms: i64) {
        let chunk_samples = RATE as usize / 10;
        for k in 0..ms / 100 {
            ring.push_samples(&vec![fill; chunk_samples * 2], t0 + k * 100)
                .unwrap();
        }
    }

    #[test]
    fn rewind_across_retune_returns_only_matching_epoch() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 10_000_000);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        push_ms(&mut ring, 10, 0, 1000);
        let second = ring.begin_epoch(tune(VHF_AIR), 1000, 0).unwrap();
        assert_eq!(second.epoch_id, 1);
        assert_eq!(second.start_seq, u64::from(RATE));
        push_ms(&mut ring, 200, 1000, 1000);

        let air = ring.rewind(500, 1500, VHF_AIR).unwrap();
        assert_eq!(air.center_freq_hz, VHF_AIR);
        assert!(air.epoch_gap);
        assert!(air.partial_coverage);
        assert!(!air.overrun);
        assert_eq!(air.samples_cu8.len(), RATE as usize); // 500 ms of IQ pairs
        assert!(air.samples_cu8.iter().all(|&b| b == 200));

        let wx = ring.rewind(500, 1500, VHF_WX).unwrap();
        assert!(wx.epoch_gap && wx.partial_coverage);
        assert_eq!(wx.samples_cu8.len(), RATE as usize);
        assert!(wx.samples_cu8.iter().all(|&b| b == 10));

        let inside = ring.rewind(1200, 1700, VHF_AIR).unwrap();
        assert!(!inside.epoch_gap && !inside.partial_coverage && !inside.overrun);
        assert_eq!(inside.start_unix_ms, Some(1200.0));

        assert_eq!(
            ring.rewind(0, 100, 433_920_000),
            Err(RingError::NoMatchingEpoch(433_920_000))
        );
    }

    #[test]
    fn drain_uses_sequence_even_when_next_block_arrives_late() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 8);
        let epoch = ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap().epoch_id;
        ring.push_samples(&[1; 4], 0).unwrap();
        let a = ring.drain_from(epoch, None, VHF_WX).unwrap();
        ring.push_samples(&[2; 8], 0).unwrap();
        let b = ring.drain_from(epoch, Some(a.next_seq), VHF_WX).unwrap();
        assert_eq!(b.samples_cu8, [2; 8]);
        assert!(!b.partial_coverage);
        assert!(
            ring.drain_from(epoch, Some(b.next_seq), VHF_WX)
                .unwrap()
                .samples_cu8
                .is_empty()
        );
        assert!(ring.drain_from(epoch, Some(0), VHF_WX).unwrap().epoch_gap);
        assert_eq!(
            ring.extract_pre_roll(1, 10),
            Err(RingError::SeqNotRetained(1))
        );
    }

    #[test]
    fn rewind_marks_internal_sequence_holes_even_when_sample_count_matches() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 1_000_000);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        for t in [0, 1000, 100] {
            push_ms(&mut ring, 1, t, 100);
        }
        for w in [
            ring.rewind(0, 200, VHF_WX),
            ring.rewind_covering(0, 200, VHF_WX + 100),
        ] {
            let w = w.unwrap();
            assert!(w.partial_coverage && w.epoch_gap);
        }
    }

    #[test]
    fn rewind_tolerates_usb_jitter_at_chunk_and_window_boundaries() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 1_000_000);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        for start in [0, 17, 25, 45, 53, 70] {
            ring.push_samples(&vec![128; (RATE as usize * 14 / 1000) * 2], start)
                .unwrap();
        }
        for (start, end) in [(0, 84), (7, 50)] {
            let result = ring.rewind(start, end, VHF_WX).unwrap();
            assert!(!result.partial_coverage && !result.epoch_gap);
        }
    }

    #[test]
    fn rewind_marks_a_sixty_ms_internal_gap() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 1_000_000);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        for start in [0, 160] {
            push_ms(&mut ring, 1, start, 100);
        }
        for (start, end) in [(0, 260), (90, 110), (115, 130), (150, 165)] {
            let result = ring.rewind(start, end, VHF_WX).unwrap();
            assert!(result.partial_coverage && result.epoch_gap);
        }
    }

    #[test]
    fn timestamp_overlap_cannot_hide_later_hole() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 1_000_000);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        for start in [0, 50, 200] {
            push_ms(&mut ring, 1, start, 100);
        }
        let w = ring.rewind(0, 300, VHF_WX).unwrap();
        assert_eq!(w.samples_cu8.len(), RATE as usize * 6 / 10);
        assert!(w.epoch_gap && w.partial_coverage);
    }

    #[test]
    fn rewind_flags_overrun_after_eviction() {
        let half_second_bytes = RATE as usize; // 0.5 s * RATE samples * 2 bytes
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), half_second_bytes);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        push_ms(&mut ring, 42, 0, 1000);
        assert_eq!(ring.used_bytes(), half_second_bytes);

        let r = ring.rewind(0, 1000, VHF_WX).unwrap();
        assert!(r.overrun && r.partial_coverage && !r.epoch_gap);
        assert_eq!(r.samples_cu8.len(), half_second_bytes);
        assert_eq!(r.start_unix_ms, Some(500.0));
    }

    #[test]
    fn eviction_drops_whole_old_epochs() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), RATE as usize);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        push_ms(&mut ring, 1, 0, 300);
        ring.begin_epoch(tune(VHF_AIR), 300, 0).unwrap();
        push_ms(&mut ring, 2, 300, 600);
        let ids: Vec<u64> = ring.epochs().map(|h| h.epoch_id).collect();
        assert_eq!(ids, vec![1]);
        assert!(matches!(
            ring.rewind(0, 300, VHF_WX),
            Err(RingError::NoMatchingEpoch(_))
        ));
    }

    #[test]
    fn pre_roll_is_clamped_to_current_epoch() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 10_000_000);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        push_ms(&mut ring, 10, 0, 1000);
        let boundary = ring.next_seq();

        let at_boundary_new = ring.begin_epoch(tune(VHF_AIR), 1000, 0).unwrap();
        assert_eq!(at_boundary_new.start_seq, boundary);
        let empty = ring.extract_pre_roll(boundary, 500).unwrap();
        assert!(empty.samples_cu8.is_empty() && empty.clamped_to_epoch);

        push_ms(&mut ring, 200, 1000, 100);
        let now = ring.next_seq();
        let pre = ring.extract_pre_roll(now, 500).unwrap();
        assert!(pre.clamped_to_epoch);
        assert_eq!(pre.start_seq, boundary);
        assert_eq!(pre.header.center_freq_hz, VHF_AIR);
        assert_eq!(pre.samples_cu8.len(), (RATE / 10 * 2) as usize);
        assert!(pre.samples_cu8.iter().all(|&b| b == 200));

        let old = ring.extract_pre_roll(boundary - 1000, 50).unwrap();
        assert!(!old.clamped_to_epoch);
        assert_eq!(old.header.center_freq_hz, VHF_WX);
        assert_eq!(old.samples_cu8.len(), (RATE / 20 * 2) as usize);
    }

    #[test]
    fn usb_drop_and_gain_change_start_new_epochs() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 10_000_000);
        let a = ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        push_ms(&mut ring, 1, 0, 100);
        assert_eq!(
            ring.begin_epoch(tune(VHF_WX), 100, 0).unwrap().epoch_id,
            a.epoch_id
        );

        let dropped = ring.begin_epoch(tune(VHF_WX), 150, 1234).unwrap();
        assert_eq!(dropped.epoch_id, a.epoch_id + 1);
        assert_eq!(dropped.start_seq, u64::from(RATE / 10) + 1234);
        push_ms(&mut ring, 2, 150, 100);

        let mut louder = tune(VHF_WX);
        louder.gain_db = 40.0;
        let g = ring.begin_epoch(louder, 250, 0).unwrap();
        assert_eq!(g.epoch_id, dropped.epoch_id + 1);

        let pre = ring
            .extract_pre_roll(dropped.start_seq + 100, 1000)
            .unwrap();
        assert_eq!(pre.start_seq, dropped.start_seq);
        assert!(pre.samples_cu8.iter().all(|&b| b == 2));
    }

    #[test]
    fn band_denylist_rejects_span_overlap_and_deactivates() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 1_000_000);
        ring.begin_epoch(tune(VHF_WX), 0, 0).unwrap();
        // 928.2 MHz center is outside the 929-932 MHz paging block, but a 2.4 MS/s span reaches 929.4 MHz.
        let paging_edge = TuneParams {
            center_freq_hz: 928_200_000,
            sample_rate_hz: 2_400_000,
            gain_db: 20.0,
        };
        assert!(matches!(
            ring.begin_epoch(paging_edge, 10, 0),
            Err(RingError::PolicyDenied(_))
        ));
        assert!(ring.current_epoch().is_none());
        assert_eq!(
            ring.push_samples(&[127, 127], 10),
            Err(RingError::NoActiveEpoch)
        );

        let narrow = TuneParams {
            sample_rate_hz: 240_000,
            ..paging_edge
        };
        assert!(ring.begin_epoch(narrow, 20, 0).is_ok());
    }

    #[test]
    fn ingest_rejects_odd_buffers() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 1_000);
        let chunk = IqChunk {
            tune: tune(VHF_WX),
            wall_unix_ms: 0,
            dropped_samples: 0,
            samples_cu8: vec![1, 2, 3],
        };
        assert_eq!(ring.ingest(&chunk), Err(RingError::OddLength(3)));
    }

    #[test]
    fn end_epoch_and_rewind_covering_report_partial_coverage() {
        let mut ring = TuneEpochRing::new(BandPolicy::default_rx_only(), 2_000_000);
        ring.begin_epoch(tune(119_687_500), 1_000, 0).unwrap();
        push_ms(&mut ring, 42, 1_000, 200);
        // Channel 119.6 MHz lies inside the 240 kS/s span centered at 119.6875 MHz,
        // while 119.2 MHz is outside the passband.
        assert!(ring.rewind_covering(900, 1_300, 119_200_000).is_err());
        let hit = ring.rewind_covering(900, 1_300, 119_600_000).unwrap();
        assert_eq!(hit.center_freq_hz, 119_687_500);
        assert!(hit.partial_coverage);
        assert!(!hit.samples_cu8.is_empty());

        // end_epoch closes active epoch so subsequent pushes must start a fresh epoch.
        ring.end_epoch();
        assert!(ring.current_epoch().is_none());
        assert_eq!(
            ring.push_samples(&[127, 127], 1_500),
            Err(RingError::NoActiveEpoch)
        );
    }
}
