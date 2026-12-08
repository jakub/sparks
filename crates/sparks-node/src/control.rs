use std::sync::Mutex;

use sparks_proto::{BandPolicy, pb};

use crate::capture::CapturedIq;
use crate::uplink::Uplink;
use crate::util::{lock, now_unix_ms};

pub const SUPPORTED_SAMPLE_RATE_HZ: u32 = 2_400_000;
pub const MAX_GAIN_DB: f32 = 49.6;
const TAP_EDGE_MARGIN_HZ: u64 = 100_000;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Tuning {
    pub center_freq_hz: u64,
    pub sample_rate_hz: u32,
    pub gain_db: f32,
}

#[derive(Debug, Clone)]
pub struct ReceiverState {
    pub caps: pb::ReceiverCapabilities,
    pub default_tuning: Tuning,
    pub default_band: String,
    pub tuning: Tuning,
    pub band: String,
    pub generation: u64,
    pub tune_epoch_id: u64,
    pub allocation: Option<pb::AllocationSpec>,
    offline_lease_ms: i64,
    pub hold_id: String,
    pub settled: bool,
    pub hardware_failed: bool,
    pub noise_floor_dbfs: f32,
    pub adc_clip_pct: f32,
    pub dropped_samples: u64,
}

impl ReceiverState {
    pub fn new(
        caps: pb::ReceiverCapabilities,
        default_tuning: Tuning,
        default_band: impl Into<String>,
    ) -> Self {
        let default_band = default_band.into();
        Self {
            caps,
            default_tuning,
            tuning: default_tuning,
            band: default_band.clone(),
            default_band,
            generation: 1,
            tune_epoch_id: 0,
            allocation: None,
            offline_lease_ms: 0,
            hold_id: String::new(),
            settled: false,
            hardware_failed: false,
            noise_floor_dbfs: f32::NEG_INFINITY,
            adc_clip_pct: 0.0,
            dropped_samples: 0,
        }
    }

    pub fn status(&self) -> pb::ReceiverStatus {
        pb::ReceiverStatus {
            receiver_id: self.caps.receiver_id.clone(),
            receiver_generation: self.generation,
            tune_epoch_id: self.tune_epoch_id,
            active_allocation_id: self
                .allocation
                .as_ref()
                .map(|a| a.allocation_id.clone())
                .unwrap_or_default(),
            center_freq_hz: self.tuning.center_freq_hz,
            sample_rate_hz: self.tuning.sample_rate_hz,
            gain_db: self.tuning.gain_db,
            adc_clip_pct: self.adc_clip_pct,
            noise_floor_dbfs: if self.noise_floor_dbfs.is_finite() {
                self.noise_floor_dbfs
            } else {
                0.0
            },
            settled: self.settled,
            hold_id: self.hold_id.clone(),
            dropped_samples: self.dropped_samples,
            hardware_failed: self.hardware_failed,
        }
    }

    fn revert_to_default(&mut self) {
        self.tuning = self.default_tuning;
        self.band = self.default_band.clone();
        self.allocation = None;
        self.offline_lease_ms = 0;
        self.generation += 1;
        self.settled = false;
    }

    fn hold_change(&self, hold_id: &str, active: bool) -> pb::HoldStateChange {
        pb::HoldStateChange {
            receiver_id: self.caps.receiver_id.clone(),
            receiver_generation: self.generation,
            hold_id: hold_id.to_string(),
            active,
            center_freq_hz: self.tuning.center_freq_hz,
            watch_id: self
                .allocation
                .as_ref()
                .and_then(|a| a.taps.first())
                .map(|t| t.watch_id.clone())
                .unwrap_or_default(),
            timestamp_unix_ms: now_unix_ms(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ReceiverProfile {
    pub tuner_model: &'static str,
    pub freq_range_hz: (u64, u64),
    pub antenna_desc: &'static str,
    pub bands: &'static [&'static str],
    pub filters: &'static [&'static str],
    pub bias_t_allowed: bool,
    pub gains_db: &'static [(&'static str, f32)],
    pub band_merits: &'static [(&'static str, f32)],
}

#[derive(Debug, Clone)]
pub struct ReceiverIdentity {
    pub receiver_id: String,
    pub node_id: String,
    pub site_tag: String,
    pub serial: String,
    pub lat: f64,
    pub lon: f64,
    pub is_virtual: bool,
}

impl ReceiverProfile {
    pub fn capabilities(&self, id: &ReceiverIdentity) -> pb::ReceiverCapabilities {
        pb::ReceiverCapabilities {
            receiver_id: id.receiver_id.clone(),
            node_id: id.node_id.clone(),
            serial: id.serial.clone(),
            site_tag: id.site_tag.clone(),
            lat: id.lat,
            lon: id.lon,
            tuner_model: self.tuner_model.into(),
            freq_min_hz: self.freq_range_hz.0,
            freq_max_hz: self.freq_range_hz.1,
            usable_bw_hz: 2_000_000,
            dc_notch_hz: 10_000,
            antenna_desc: self.antenna_desc.into(),
            supported_bands: self.bands.iter().map(|s| (*s).into()).collect(),
            filters: self.filters.iter().map(|s| (*s).into()).collect(),
            bias_t_allowed: self.bias_t_allowed,
            ppm: 0,
            fixed_gain_table: self
                .gains_db
                .iter()
                .map(|(k, v)| ((*k).into(), *v))
                .collect(),
            is_virtual: id.is_virtual,
            antenna_band_gain_db: self
                .band_merits
                .iter()
                .map(|(k, v)| ((*k).into(), *v))
                .collect(),
        }
    }
}

pub const PROFILE_BLOG_V4: ReceiverProfile = ReceiverProfile {
    tuner_model: "r828d_v4",
    freq_range_hz: (500_000, 1_766_000_000),
    antenna_desc: "Indoor vertical dipole (VHF/2m)",
    bands: &[
        "airband", "2m", "ham_2m", "noaa", "fm", "70cm", "ism433", "ism_433", "adsb", "hf",
    ],
    filters: &["am_notch", "fm_notch", "dab_notch"],
    bias_t_allowed: true,
    gains_db: &[
        ("airband", 29.7),
        ("2m", 32.8),
        ("ham_2m", 32.8),
        ("noaa", 29.7),
        ("fm", 19.7),
        ("70cm", 36.4),
        ("ism433", 32.8),
        ("ism_433", 32.8),
        ("adsb", 44.5),
        ("hf", 29.7),
    ],
    band_merits: &[
        ("2m", 3.0),
        ("noaa", 2.5),
        ("airband", 2.0),
        ("fm", 1.5),
        ("ism433", 0.5),
        ("adsb", -2.0),
    ],
};

pub const PROFILE_GENERIC_R820T2: ReceiverProfile = ReceiverProfile {
    tuner_model: "r820t2",
    freq_range_hz: (24_000_000, 1_766_000_000),
    antenna_desc: "Wideband Whip",
    bands: &[
        "airband", "2m", "ham_2m", "noaa", "marine", "70cm", "ism433", "ism_433", "ism915", "adsb",
    ],
    filters: &[],
    bias_t_allowed: false,
    gains_db: &[
        ("airband", 29.7),
        ("2m", 32.8),
        ("ham_2m", 32.8),
        ("noaa", 29.7),
        ("marine", 29.7),
        ("70cm", 36.4),
        ("ism433", 32.8),
        ("ism_433", 32.8),
        ("ism915", 36.4),
        ("adsb", 42.1),
    ],
    band_merits: &[],
};

/// Canonical band tags (matching Core's scheduler `NAMED_BANDS`) with their RF edges; nested
/// bands come before the band that contains them.
pub const CANONICAL_BANDS: &[(&str, u64, u64)] = &[
    ("fm", 87_500_000, 108_000_000),
    ("airband", 118_000_000, 137_000_000),
    ("2m", 144_000_000, 148_000_000),
    ("marine", 156_000_000, 162_025_000),
    ("noaa", 162_400_000, 162_550_000),
    ("ism433", 433_050_000, 434_790_000),
    ("70cm", 420_000_000, 450_000_000),
    ("ism915", 902_000_000, 928_000_000),
    ("adsb", 1_089_000_000, 1_091_000_000),
];

const FM_BROADCAST_HZ: (u64, u64) = (87_500_000, 108_000_000);

/// Folds band aliases (`ham_2m`, `ham:2m`, `ism_433`, `ism:433`, ...) onto canonical tags.
pub fn normalize_band(band: &str) -> String {
    let lower = band.trim().to_ascii_lowercase();
    let squashed: String = lower
        .chars()
        .filter(|c| !matches!(c, '_' | ':' | '-' | ' '))
        .collect();
    match squashed.as_str() {
        "ham2m" | "2m" | "vhf2m" => "2m".into(),
        "ham70cm" | "70cm" | "uhf70cm" => "70cm".into(),
        "ism433" => "ism433".into(),
        "ism915" => "ism915".into(),
        "ads" | "adsb" | "1090" | "modes" => "adsb".into(),
        "fmbroadcast" | "wfm" | "fm" | "rds" => "fm".into(),
        "noaa" | "wx" | "noaawx" => "noaa".into(),
        "air" | "airband" => "airband".into(),
        _ => lower,
    }
}

pub fn infer_allocation_band(spec: &pb::AllocationSpec, fallback: &str) -> String {
    let sample_freq = spec
        .taps
        .iter()
        .map(|t| t.freq_hz)
        .find(|&f| f > 0)
        .unwrap_or(spec.center_freq_hz);
    let inferred = (sample_freq > 0)
        .then(|| band_for_freq(sample_freq))
        .flatten()
        .or_else(|| band_for_freq(spec.center_freq_hz));
    let given = spec.band.trim();
    if !given.is_empty() {
        if let Some(inferred_band) = inferred {
            let norm = normalize_band(given);
            if let Some(&(_, lo, hi)) = CANONICAL_BANDS.iter().find(|(tag, _, _)| *tag == norm)
                && sample_freq > 0
                && !(lo..=hi).contains(&sample_freq)
            {
                return inferred_band.to_string();
            }
        }
        return spec.band.clone();
    }
    if let Some(band) = inferred {
        return band.to_string();
    }
    fallback.to_string()
}

pub fn band_for_freq(freq_hz: u64) -> Option<&'static str> {
    CANONICAL_BANDS
        .iter()
        .find(|(_, lo, hi)| (*lo..=*hi).contains(&freq_hz))
        .map(|(tag, _, _)| *tag)
}

pub fn supports_band(supported: &[String], band: &str) -> bool {
    let want = normalize_band(band);
    supported
        .iter()
        .any(|s| s == "*" || s.eq_ignore_ascii_case("wideband") || normalize_band(s) == want)
}

pub fn is_ism_band(band: &str) -> bool {
    matches!(normalize_band(band).as_str(), "ism433" | "ism915")
}

#[derive(Debug, Clone)]
pub struct Applied {
    pub receiver_id: String,
    pub tuning: Tuning,
    pub generation: u64,
    pub hold_changes: Vec<pb::HoldStateChange>,
}

pub fn validate_allocation(
    policy: &BandPolicy,
    caps: &pb::ReceiverCapabilities,
    spec: &pb::AllocationSpec,
) -> Result<(), String> {
    if spec.sample_rate_hz != SUPPORTED_SAMPLE_RATE_HZ {
        return Err(format!(
            "unsupported sample rate {} Hz; receivers run at {SUPPORTED_SAMPLE_RATE_HZ} Hz",
            spec.sample_rate_hz
        ));
    }
    if !spec.fixed_gain_db.is_finite() || !(0.0..=MAX_GAIN_DB).contains(&spec.fixed_gain_db) {
        return Err(format!(
            "fixed gain {} dB outside 0..={MAX_GAIN_DB} dB",
            spec.fixed_gain_db
        ));
    }
    policy.check_span(spec.center_freq_hz, spec.sample_rate_hz)?;
    if !(caps.freq_min_hz..=caps.freq_max_hz).contains(&spec.center_freq_hz) {
        return Err(format!(
            "center {} Hz outside receiver range {}..={} Hz",
            spec.center_freq_hz, caps.freq_min_hz, caps.freq_max_hz
        ));
    }
    if !spec.band.is_empty() && !supports_band(&caps.supported_bands, &spec.band) {
        return Err(format!(
            "receiver '{}' does not support band '{}'",
            caps.receiver_id, spec.band
        ));
    }
    let half_span = u64::from(spec.sample_rate_hz / 2).saturating_sub(TAP_EDGE_MARGIN_HZ);
    for tap in &spec.taps {
        if tap.freq_hz.abs_diff(spec.center_freq_hz) > half_span {
            return Err(format!(
                "tap '{}' at {} Hz lies outside the usable span around {} Hz",
                tap.tap_id, tap.freq_hz, spec.center_freq_hz
            ));
        }
        let mode = tap.mode();
        let wfm_outside_broadcast = mode == pb::DemodMode::WfmMpx
            && !(FM_BROADCAST_HZ.0..=FM_BROADCAST_HZ.1).contains(&tap.freq_hz);
        if mode == pb::DemodMode::Unspecified || wfm_outside_broadcast {
            return Err(format!(
                "tap '{}' requests unsupported demod mode {} at {} Hz",
                tap.tap_id,
                mode.as_str_name(),
                tap.freq_hz
            ));
        }
        if tap.dynamic_energy && tap.subband_end_hz < tap.subband_start_hz {
            return Err(format!(
                "tap '{}' has an inverted dynamic sub-band {}..{} Hz",
                tap.tap_id, tap.subband_start_hz, tap.subband_end_hz
            ));
        }
    }
    Ok(())
}

pub struct ControlPlane {
    node_id: String,
    site_tag: String,
    policy: BandPolicy,
    receivers: Vec<ReceiverState>,
    online: bool,
    offline_since_ms: Option<i64>,
}

impl ControlPlane {
    pub fn new(
        node_id: impl Into<String>,
        site_tag: impl Into<String>,
        receivers: Vec<ReceiverState>,
    ) -> Self {
        Self {
            node_id: node_id.into(),
            site_tag: site_tag.into(),
            policy: BandPolicy::default_rx_only(),
            receivers,
            online: false,
            offline_since_ms: None,
        }
    }

    pub fn set_online(&mut self, online: bool, now_ms: i64) {
        if self.online != online {
            self.offline_since_ms = (!online).then_some(now_ms);
            self.online = online;
        }
    }

    /// Expires allocations whose offline lease has elapsed while disconnected from Core.
    /// Returns `(receiver_id, default_tuning)` pairs that the caller should realize on hardware.
    pub fn expire_offline_allocations(&mut self, now_ms: i64) -> Vec<(String, Tuning)> {
        let Some(since) = self.offline_since_ms else {
            return Vec::new();
        };
        let mut expired = Vec::new();
        for rx in &mut self.receivers {
            if rx.allocation.is_some() && now_ms >= since.saturating_add(rx.offline_lease_ms) {
                rx.hold_id.clear();
                rx.revert_to_default();
                expired.push((rx.caps.receiver_id.clone(), rx.tuning));
            }
        }
        expired
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn site_tag(&self) -> &str {
        &self.site_tag
    }

    pub fn receiver(&self, receiver_id: &str) -> Option<&ReceiverState> {
        self.receivers
            .iter()
            .find(|r| r.caps.receiver_id == receiver_id)
    }

    pub fn receiver_mut(&mut self, receiver_id: &str) -> Option<&mut ReceiverState> {
        self.receivers
            .iter_mut()
            .find(|r| r.caps.receiver_id == receiver_id)
    }

    pub fn snapshot(&self, spool_evictions: u64) -> pb::ReceiverSnapshot {
        pb::ReceiverSnapshot {
            node_id: self.node_id.clone(),
            site_tag: self.site_tag.clone(),
            timestamp_unix_ms: now_unix_ms(),
            receivers: self.receivers.iter().map(|r| r.caps.clone()).collect(),
            statuses: self.statuses(),
            spool_evictions,
        }
    }

    pub fn statuses(&self) -> Vec<pb::ReceiverStatus> {
        self.receivers.iter().map(ReceiverState::status).collect()
    }

    fn target(&mut self, receiver_id: &str) -> Result<&mut ReceiverState, String> {
        self.receiver_mut(receiver_id)
            .ok_or_else(|| format!("unknown receiver '{receiver_id}'"))
    }

    pub fn apply(&mut self, cmd: &pb::ApplyAllocation) -> Result<Applied, String> {
        let spec = cmd
            .allocation
            .as_ref()
            .ok_or("apply_allocation carries no allocation")?;
        let policy = self.policy.clone();
        let rx = self.target(&spec.receiver_id)?;
        check_generation(rx, cmd.expected_generation)?;
        validate_allocation(&policy, &rx.caps, spec)?;

        let mut hold_changes = Vec::new();
        if !rx.hold_id.is_empty() && rx.hold_id != spec.hold_id {
            hold_changes.push(rx.hold_change(&rx.hold_id.clone(), false));
        }
        rx.tuning = Tuning {
            center_freq_hz: spec.center_freq_hz,
            sample_rate_hz: spec.sample_rate_hz,
            gain_db: spec.fixed_gain_db,
        };
        rx.band = infer_allocation_band(spec, &rx.default_band);
        rx.offline_lease_ms = spec
            .offline_deadline_unix_ms
            .saturating_sub(now_unix_ms())
            .max(0);
        rx.allocation = Some(spec.clone());
        rx.hold_id = spec.hold_id.clone();
        rx.generation += 1;
        rx.settled = false;
        if !rx.hold_id.is_empty() {
            hold_changes.push(rx.hold_change(&rx.hold_id.clone(), true));
        }
        Ok(applied(rx, hold_changes))
    }

    pub fn release(&mut self, cmd: &pb::ReleaseAllocation) -> Result<Applied, String> {
        let rx = self.target(&cmd.receiver_id)?;
        check_generation(rx, cmd.expected_generation)?;
        match &rx.allocation {
            Some(a) if a.allocation_id == cmd.allocation_id => {}
            Some(a) => {
                return Err(format!(
                    "allocation '{}' is not active; '{}' is",
                    cmd.allocation_id, a.allocation_id
                ));
            }
            None => return Err(format!("allocation '{}' is not active", cmd.allocation_id)),
        }
        let mut hold_changes = Vec::new();
        let released_hold = std::mem::take(&mut rx.hold_id);
        let before = rx.clone();
        rx.revert_to_default();
        if !released_hold.is_empty() {
            let mut change = before.hold_change(&released_hold, false);
            change.receiver_generation = rx.generation;
            hold_changes.push(change);
        }
        Ok(applied(rx, hold_changes))
    }

    pub fn revoke_hold(&mut self, cmd: &pb::RevokeHoldCover) -> Result<Applied, String> {
        let rx = self.target(&cmd.receiver_id)?;
        if rx.hold_id.is_empty() || rx.hold_id != cmd.hold_id {
            return Err(format!(
                "hold '{}' is not active on receiver '{}'",
                cmd.hold_id, cmd.receiver_id
            ));
        }
        let released_hold = std::mem::take(&mut rx.hold_id);
        let before = rx.clone();
        rx.revert_to_default();
        let mut change = before.hold_change(&released_hold, false);
        change.receiver_generation = rx.generation;
        Ok(applied(rx, vec![change]))
    }
}

fn check_generation(rx: &ReceiverState, expected: u64) -> Result<(), String> {
    if expected == rx.generation {
        Ok(())
    } else {
        Err(format!(
            "stale generation: command expected {expected}, receiver '{}' is at {}",
            rx.caps.receiver_id, rx.generation
        ))
    }
}

fn applied(rx: &ReceiverState, hold_changes: Vec<pb::HoldStateChange>) -> Applied {
    Applied {
        receiver_id: rx.caps.receiver_id.clone(),
        tuning: rx.tuning,
        generation: rx.generation,
        hold_changes,
    }
}

/// What a receiver backend must provide; everything else about the node is backend-agnostic.
pub trait Driver: Send + Sync + 'static {
    fn plane(&self) -> &Mutex<ControlPlane>;

    /// Moves the physical (or simulated) receiver to the tuning the plane has just committed.
    fn realize(&self, receiver_id: &str, tuning: &Tuning) -> anyhow::Result<()>;

    /// Applies default tuning after offline lease expiry; hardware drivers stage the tuning for
    /// reopen if the dongle is currently disconnected.
    fn realize_default(&self, receiver_id: &str, tuning: &Tuning) -> anyhow::Result<()> {
        self.realize(receiver_id, tuning)
    }

    fn capture(
        &self,
        request: &pb::CaptureRequest,
    ) -> impl Future<Output = anyhow::Result<CapturedIq>> + Send;

    /// Starts process-lifetime telemetry producers.
    fn start(self: &std::sync::Arc<Self>, uplink: Uplink);

    fn session_opened(&self) {}
}

pub struct Executed {
    pub result: pb::CommandResult,
    pub hold_changes: Vec<pb::HoldStateChange>,
}

fn target_receiver(payload: &pb::control_command::Payload) -> Option<&str> {
    use pb::control_command::Payload;
    match payload {
        Payload::ApplyAllocation(a) => a.allocation.as_ref().map(|s| s.receiver_id.as_str()),
        Payload::ReleaseAllocation(r) => Some(&r.receiver_id),
        Payload::RevokeHoldCover(r) => Some(&r.receiver_id),
        Payload::CaptureRequest(c) => Some(&c.receiver_id),
    }
}

pub fn receiver_generation<D: Driver>(driver: &D, receiver_id: &str) -> u64 {
    lock(driver.plane())
        .receiver(receiver_id)
        .map_or(0, |r| r.generation)
}

/// Runs an allocation-affecting command: validates, commits to the plane, realizes on the backend,
/// and rolls the plane back if the backend refuses.
pub fn execute<D: Driver>(driver: &D, command: &pb::ControlCommand) -> Executed {
    use pb::control_command::Payload;
    let reject = |error: String, generation: u64| Executed {
        result: pb::CommandResult {
            command_id: command.command_id.clone(),
            accepted: false,
            error,
            receiver_generation: generation,
        },
        hold_changes: Vec::new(),
    };
    let Some(payload) = &command.payload else {
        return reject("command carries no payload".into(), 0);
    };
    let receiver_id = target_receiver(payload).unwrap_or_default().to_string();

    let mut plane = lock(driver.plane());
    let backup = plane.receiver(&receiver_id).cloned();
    let outcome = match payload {
        Payload::ApplyAllocation(a) => plane.apply(a),
        Payload::ReleaseAllocation(r) => plane.release(r),
        Payload::RevokeHoldCover(r) => plane.revoke_hold(r),
        Payload::CaptureRequest(_) => Err("capture requests are not allocation commands".into()),
    };
    let generation_now =
        |plane: &ControlPlane| plane.receiver(&receiver_id).map_or(0, |r| r.generation);

    match outcome {
        Err(error) => {
            let generation = generation_now(&plane);
            reject(error, generation)
        }
        Ok(applied) => {
            drop(plane);
            let realized = match payload {
                Payload::ApplyAllocation(_) => {
                    driver.realize(&applied.receiver_id, &applied.tuning)
                }
                _ => driver.realize_default(&applied.receiver_id, &applied.tuning),
            };
            match realized {
                Ok(()) => Executed {
                    result: pb::CommandResult {
                        command_id: command.command_id.clone(),
                        accepted: true,
                        error: String::new(),
                        receiver_generation: applied.generation,
                    },
                    hold_changes: applied.hold_changes,
                },
                Err(error) => {
                    let mut plane = lock(driver.plane());
                    if let (Some(backup), Some(slot)) = (backup, plane.receiver_mut(&receiver_id))
                        && slot.generation == applied.generation
                    {
                        *slot = backup;
                    }
                    let generation = generation_now(&plane);
                    reject(format!("receiver refused tuning: {error:#}"), generation)
                }
            }
        }
    }
}

#[cfg(test)]
pub mod tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    pub const RX: &str = "phx-v4-01";

    pub fn caps() -> pb::ReceiverCapabilities {
        pb::ReceiverCapabilities {
            receiver_id: RX.into(),
            node_id: "node-test".into(),
            freq_min_hz: 500_000,
            freq_max_hz: 1_766_000_000,
            supported_bands: vec!["airband".into(), "ham_2m".into(), "noaa".into()],
            ..Default::default()
        }
    }

    pub fn state() -> ReceiverState {
        ReceiverState::new(
            caps(),
            Tuning {
                center_freq_hz: 162_475_000,
                sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
                gain_db: 29.7,
            },
            "noaa",
        )
    }

    pub fn spec(center_freq_hz: u64) -> pb::AllocationSpec {
        pb::AllocationSpec {
            allocation_id: "alloc-1".into(),
            receiver_id: RX.into(),
            receiver_generation: 1,
            center_freq_hz,
            sample_rate_hz: SUPPORTED_SAMPLE_RATE_HZ,
            fixed_gain_db: 29.7,
            band: "airband".into(),
            ..Default::default()
        }
    }

    pub fn apply(spec: pb::AllocationSpec, expected_generation: u64) -> pb::ApplyAllocation {
        pb::ApplyAllocation {
            allocation: Some(spec),
            expected_generation,
        }
    }

    pub fn command(payload: pb::control_command::Payload) -> pb::ControlCommand {
        pb::ControlCommand {
            command_id: "cmd-1".into(),
            payload: Some(payload),
        }
    }

    pub struct TestDriver {
        plane: Mutex<ControlPlane>,
        pub realized: AtomicUsize,
        pub refuse: AtomicBool,
        supersede: AtomicBool,
    }

    impl TestDriver {
        pub fn new() -> Self {
            Self {
                plane: Mutex::new(ControlPlane::new("node-test", "PHX", vec![state()])),
                realized: AtomicUsize::new(0),
                refuse: AtomicBool::new(false),
                supersede: AtomicBool::new(false),
            }
        }
    }

    impl Driver for TestDriver {
        fn plane(&self) -> &Mutex<ControlPlane> {
            &self.plane
        }

        fn realize(&self, _: &str, _: &Tuning) -> anyhow::Result<()> {
            let mut plane = self
                .plane
                .try_lock()
                .expect("plane locked during realization");
            if self.supersede.load(Ordering::SeqCst) {
                plane.receiver_mut(RX).unwrap().generation += 1;
            }
            self.realized.fetch_add(1, Ordering::SeqCst);
            if self.refuse.load(Ordering::SeqCst) {
                anyhow::bail!("usb stall");
            }
            Ok(())
        }

        fn realize_default(&self, _: &str, tuning: &Tuning) -> anyhow::Result<()> {
            assert_eq!(
                self.plane
                    .try_lock()
                    .unwrap()
                    .receiver(RX)
                    .unwrap()
                    .default_tuning,
                *tuning
            );
            Ok(())
        }

        async fn capture(&self, _: &pb::CaptureRequest) -> anyhow::Result<CapturedIq> {
            anyhow::bail!("not used")
        }

        fn start(self: &std::sync::Arc<Self>, _: Uplink) {}
    }

    #[test]
    fn whole_span_overlap_with_blocked_band_is_rejected() {
        let policy = BandPolicy::default_rx_only();
        let mut allocation = spec(928_200_000);
        allocation.band = String::new();
        let err = validate_allocation(&policy, &caps(), &allocation).unwrap_err();
        assert!(err.contains("pocsag_flex_929"), "{err}");

        let mut cellular = spec(850_000_000);
        cellular.band = String::new();
        assert!(validate_allocation(&policy, &caps(), &cellular).is_err());
        assert!(validate_allocation(&policy, &caps(), &spec(119_500_000)).is_ok());
    }

    #[test]
    fn rejects_bad_rate_gain_band_range_and_taps() {
        let policy = BandPolicy::default_rx_only();
        let mut a = spec(119_500_000);
        a.sample_rate_hz = 1_024_000;
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("sample rate")
        );

        let mut a = spec(119_500_000);
        a.fixed_gain_db = 60.0;
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("gain")
        );

        let mut a = spec(119_500_000);
        a.band = "adsb".into();
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("band")
        );

        let a = spec(100_000);
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("range")
        );

        let mut a = spec(119_500_000);
        a.taps.push(pb::TapSpec {
            tap_id: "far".into(),
            freq_hz: 121_000_000,
            mode: pb::DemodMode::Am as i32,
            ..Default::default()
        });
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("outside")
        );

        a.taps[0].freq_hz = 119_700_000;
        a.taps[0].mode = pb::DemodMode::WfmMpx as i32;
        assert!(
            validate_allocation(&policy, &caps(), &a)
                .unwrap_err()
                .contains("demod")
        );

        a.taps[0].mode = pb::DemodMode::Am as i32;
        assert!(validate_allocation(&policy, &caps(), &a).is_ok());
    }

    #[test]
    fn apply_bumps_generation_and_checks_expectation() {
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        let err = plane.apply(&apply(spec(119_500_000), 7)).unwrap_err();
        assert!(err.contains("stale generation"), "{err}");

        let applied = plane.apply(&apply(spec(119_500_000), 1)).unwrap();
        assert_eq!(applied.generation, 2);
        assert_eq!(applied.tuning.center_freq_hz, 119_500_000);
        let rx = plane.receiver(RX).unwrap();
        assert_eq!(rx.band, "airband");
        assert!(!rx.settled);
        assert_eq!(rx.status().active_allocation_id, "alloc-1");
    }

    #[test]
    fn release_reverts_to_default_tuning() {
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        plane.apply(&apply(spec(119_500_000), 1)).unwrap();

        let wrong = pb::ReleaseAllocation {
            receiver_id: RX.into(),
            allocation_id: "other".into(),
            expected_generation: 2,
        };
        assert!(plane.release(&wrong).is_err());

        let release = pb::ReleaseAllocation {
            allocation_id: "alloc-1".into(),
            ..wrong
        };
        let applied = plane.release(&release).unwrap();
        assert_eq!(applied.generation, 3);
        assert_eq!(applied.tuning.center_freq_hz, 162_475_000);
        assert!(plane.receiver(RX).unwrap().allocation.is_none());
    }

    #[test]
    fn hold_cover_lifecycle_emits_state_changes() {
        let mut plane = ControlPlane::new("n", "PHX", vec![state()]);
        let mut cover = spec(119_500_000);
        cover.hold_id = "hold-9".into();
        cover.taps.push(pb::TapSpec {
            tap_id: "t".into(),
            watch_id: "watch-2m".into(),
            freq_hz: 119_500_000,
            mode: pb::DemodMode::Am as i32,
            ..Default::default()
        });
        let applied = plane.apply(&apply(cover, 1)).unwrap();
        assert_eq!(applied.hold_changes.len(), 1);
        let on = &applied.hold_changes[0];
        assert!(on.active && on.hold_id == "hold-9" && on.watch_id == "watch-2m");
        assert_eq!(plane.receiver(RX).unwrap().status().hold_id, "hold-9");

        let wrong = pb::RevokeHoldCover {
            receiver_id: RX.into(),
            hold_id: "nope".into(),
        };
        assert!(plane.revoke_hold(&wrong).is_err());

        let revoked = plane
            .revoke_hold(&pb::RevokeHoldCover {
                hold_id: "hold-9".into(),
                ..wrong
            })
            .unwrap();
        assert!(!revoked.hold_changes[0].active);
        assert_eq!(revoked.generation, 3);
        assert_eq!(revoked.tuning.center_freq_hz, 162_475_000);
        assert!(plane.receiver(RX).unwrap().hold_id.is_empty());
    }

    #[test]
    fn execute_reports_accept_and_reject_results() {
        let driver = TestDriver::new();

        let ok = execute(
            &driver,
            &command(pb::control_command::Payload::ApplyAllocation(apply(
                spec(119_500_000),
                1,
            ))),
        );
        assert!(ok.result.accepted, "{:?}", ok.result);
        assert_eq!(ok.result.command_id, "cmd-1");
        assert_eq!(ok.result.receiver_generation, 2);
        assert_eq!(driver.realized.load(Ordering::SeqCst), 1);

        let blocked = execute(
            &driver,
            &command(pb::control_command::Payload::ApplyAllocation(apply(
                spec(930_000_000),
                2,
            ))),
        );
        assert!(!blocked.result.accepted);
        assert!(
            blocked.result.error.contains("blocked band"),
            "{:?}",
            blocked.result
        );
        assert_eq!(blocked.result.receiver_generation, 2);
        assert_eq!(driver.realized.load(Ordering::SeqCst), 1);

        let empty = execute(&driver, &pb::ControlCommand::default());
        assert!(!empty.result.accepted);
    }

    #[test]
    fn disconnected_release_and_revoke_stage_defaults() {
        use pb::control_command::Payload;
        for revoke in [false, true] {
            let d = TestDriver::new();
            let mut alloc = spec(119_500_000);
            alloc.hold_id = "hold".into();
            let accepted = execute(&d, &command(Payload::ApplyAllocation(apply(alloc, 1))));
            assert!(accepted.result.accepted);
            d.refuse.store(true, Ordering::SeqCst);
            let cmd = if revoke {
                Payload::RevokeHoldCover(pb::RevokeHoldCover {
                    receiver_id: RX.into(),
                    hold_id: "hold".into(),
                })
            } else {
                Payload::ReleaseAllocation(pb::ReleaseAllocation {
                    receiver_id: RX.into(),
                    allocation_id: "alloc-1".into(),
                    expected_generation: 2,
                })
            };
            assert!(execute(&d, &command(cmd)).result.accepted);
            assert!(lock(d.plane()).receiver(RX).unwrap().allocation.is_none());
        }
    }

    #[test]
    fn failed_realization_preserves_newer_generation() {
        let d = TestDriver::new();
        d.refuse.store(true, Ordering::SeqCst);
        d.supersede.store(true, Ordering::SeqCst);
        let result = execute(
            &d,
            &command(pb::control_command::Payload::ApplyAllocation(apply(
                spec(119_500_000),
                1,
            ))),
        );
        assert!(!result.result.accepted);
        assert_eq!(result.result.receiver_generation, 3);
    }

    #[test]
    fn execute_rolls_back_when_backend_refuses() {
        let driver = TestDriver::new();
        driver.refuse.store(true, Ordering::SeqCst);
        let refused = execute(
            &driver,
            &command(pb::control_command::Payload::ApplyAllocation(apply(
                spec(119_500_000),
                1,
            ))),
        );
        assert!(!refused.result.accepted);
        assert!(refused.result.error.contains("usb stall"));
        let plane = lock(driver.plane());
        let rx = plane.receiver(RX).unwrap();
        assert_eq!(rx.generation, 1);
        assert_eq!(rx.tuning.center_freq_hz, 162_475_000);
        assert!(rx.allocation.is_none());
    }

    #[test]
    fn band_aliases_normalize_to_canonical_tags() {
        for (alias, canon) in [
            ("ham_2m", "2m"),
            ("ham:2m", "2m"),
            ("2m", "2m"),
            ("ism_433", "ism433"),
            ("ism:433", "ism433"),
            ("ISM433", "ism433"),
            ("ham:70cm", "70cm"),
            ("airband", "airband"),
            ("weird", "weird"),
        ] {
            assert_eq!(normalize_band(alias), canon, "{alias}");
        }
        let legacy = vec!["ham_2m".to_string(), "ism_433".to_string()];
        assert!(supports_band(&legacy, "2m") && supports_band(&legacy, "ism433"));
        let canonical = vec!["2m".to_string()];
        assert!(supports_band(&canonical, "ham_2m"));
        assert!(!supports_band(&canonical, "airband"));
        assert!(supports_band(&["*".to_string()], "adsb"));
        assert!(supports_band(&["Wideband".to_string()], "fm"));
        assert_eq!(band_for_freq(146_520_000), Some("2m"));
        assert_eq!(band_for_freq(162_475_000), Some("noaa"));
        assert_eq!(band_for_freq(98_700_000), Some("fm"));
        assert_eq!(band_for_freq(50_000_000), None);
        assert_eq!(band_for_freq(433_920_000), Some("ism433"));
        assert_eq!(band_for_freq(446_000_000), Some("70cm"));
        assert!(is_ism_band("ism_433") && is_ism_band("ism915") && !is_ism_band("fm"));
    }

    #[test]
    fn validation_accepts_aliases_wildcards_and_fm_wfm_taps() {
        let policy = BandPolicy::default_rx_only();
        let mut a = spec(146_520_000);
        a.band = "2m".into();
        assert!(
            validate_allocation(&policy, &caps(), &a).is_ok(),
            "2m vs ham_2m caps"
        );

        let mut wide = caps();
        wide.supported_bands = vec!["wideband".into()];
        let mut fm = spec(98_700_000);
        fm.band = "fm".into();
        fm.taps.push(pb::TapSpec {
            tap_id: "rds".into(),
            freq_hz: 98_700_000,
            mode: pb::DemodMode::WfmMpx as i32,
            ..Default::default()
        });
        assert!(validate_allocation(&policy, &wide, &fm).is_ok());

        let mut v4 = PROFILE_BLOG_V4.capabilities(&ReceiverIdentity {
            receiver_id: RX.into(),
            node_id: "n".into(),
            site_tag: "PHX".into(),
            serial: "1".into(),
            lat: 0.0,
            lon: 0.0,
            is_virtual: false,
        });
        assert!(validate_allocation(&policy, &v4, &fm).is_ok());
        let mut ism = spec(433_920_000);
        ism.band = "ism_433".into();
        assert!(validate_allocation(&policy, &v4, &ism).is_ok());
        v4.supported_bands = vec!["ism433".into()];
        assert!(validate_allocation(&policy, &v4, &ism).is_ok());

        let mut inverted = spec(146_520_000);
        inverted.band = "2m".into();
        inverted.taps.push(pb::TapSpec {
            tap_id: "dyn".into(),
            freq_hz: 146_520_000,
            mode: pb::DemodMode::Nfm as i32,
            dynamic_energy: true,
            subband_start_hz: 146_600_000,
            subband_end_hz: 146_400_000,
            ..Default::default()
        });
        assert!(
            validate_allocation(&policy, &caps(), &inverted)
                .unwrap_err()
                .contains("inverted")
        );
    }

    #[test]
    fn infer_allocation_band_prefers_frequency_on_cross_band_conflict() {
        let mut s = spec(146_730_000);
        s.band = "airband".into();
        s.taps.clear();
        assert_eq!(infer_allocation_band(&s, ""), "2m");
        s.band = "ham_2m".into();
        assert_eq!(infer_allocation_band(&s, ""), "ham_2m");
        let mut ism = spec(433_920_000);
        ism.taps.clear();
        ism.band = "70cm".into();
        assert_eq!(infer_allocation_band(&ism, ""), "70cm");
        ism.band = "ism433".into();
        assert_eq!(infer_allocation_band(&ism, ""), "ism433");
    }

    #[test]
    fn offline_lease_expires_only_when_disconnected() {
        let mut p = ControlPlane::new("node-test", "PHX", vec![state()]);
        let now = now_unix_ms();
        let mut s = spec(119_200_000);
        s.band = "airband".into();
        s.offline_deadline_unix_ms = now + 15_000;
        p.apply(&pb::ApplyAllocation {
            allocation: Some(s),
            expected_generation: 1,
        })
        .unwrap();

        let lease = p.receiver(RX).unwrap().offline_lease_ms;
        assert!(lease > 3_000 && lease <= 15_000);
        let disconnect_at = now + 20 * 60_000;
        p.set_online(false, now);
        assert!(p.expire_offline_allocations(disconnect_at).is_empty());
        p.set_online(true, now);
        assert!(p.expire_offline_allocations(disconnect_at).is_empty());
        assert!(p.receiver(RX).unwrap().allocation.is_some());

        p.set_online(false, disconnect_at);
        assert!(
            p.expire_offline_allocations(disconnect_at + 3_000)
                .is_empty()
        );
        p.set_online(true, disconnect_at + 3_000);
        let next_disconnect = disconnect_at + 60_000;
        assert!(p.expire_offline_allocations(next_disconnect).is_empty());
        p.set_online(false, next_disconnect);
        p.set_online(false, next_disconnect + 3_000);
        assert!(
            p.expire_offline_allocations(next_disconnect + lease - 1)
                .is_empty()
        );
        let expired = p.expire_offline_allocations(next_disconnect + lease);
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].0, RX);
        let rx = p.receiver(RX).unwrap();
        assert!(rx.allocation.is_none());
        assert_eq!(rx.tuning, rx.default_tuning);
        assert_eq!(rx.generation, 3);
    }
}
