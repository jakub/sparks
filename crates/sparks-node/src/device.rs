use crate::rtlsdr::{BoardVariant, RtlSdr, TunerType};

/// Raw IQ sample format delivered by an SDR backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)]
pub enum SampleFormat {
    /// Unsigned 8-bit interleaved I/Q (RTL-SDR native).
    Cu8,
    /// Signed 16-bit interleaved I/Q (Airspy/SDRplay/HackRF/SoapySDR).
    Cs16,
    /// 32-bit floating-point complex I/Q.
    Cf32,
}

/// Hardware-queried capability descriptor for any SDR device family.
#[derive(Debug, Clone, PartialEq)]
pub struct DeviceCapabilityDescriptor {
    pub family: &'static str,
    pub tuner_model: String,
    pub serial: String,
    pub usb_path: String,
    pub freq_min_hz: u64,
    pub freq_max_hz: u64,
    pub supported_sample_rates_hz: Vec<u32>,
    pub supported_gains_db: Vec<f32>,
    pub sample_format: SampleFormat,
    pub has_direct_sampling: bool,
    pub has_bias_t: bool,
    pub has_builtin_hf_upconverter: bool,
}

/// Backend-agnostic SDR device control trait. RTL-SDR is the primary implementation; SoapySDR or
/// other device families implement this same trait when on the bench.
#[allow(dead_code)]
pub trait SdrDevice: Send {
    fn descriptor(&self) -> DeviceCapabilityDescriptor;
    fn set_sample_rate(&mut self, rate_hz: u32) -> anyhow::Result<()>;
    fn set_center_freq(&mut self, freq_hz: u64) -> anyhow::Result<()>;
    fn set_gain_db(&mut self, gain_db: f32) -> anyhow::Result<f32>;
    fn set_direct_sampling(&mut self, mode: u32) -> anyhow::Result<()>;
    fn set_ppm(&mut self, ppm: i32) -> anyhow::Result<()>;
    fn reset_buffer(&mut self) -> anyhow::Result<()>;
    fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize>;
}

/// Standard R820T2 / R828D manual gain steps in dB.
pub const RTL_R82XX_GAINS_DB: &[f32] = &[
    0.0, 0.9, 1.4, 2.7, 3.7, 7.7, 8.7, 12.5, 14.4, 15.7, 16.6, 19.7, 20.7, 22.9, 25.4, 28.0, 29.7,
    32.8, 33.8, 36.4, 37.2, 38.6, 40.2, 42.1, 43.4, 43.9, 44.5, 48.0, 49.6,
];

/// Standard RTL-SDR sample rates supported cleanly via integer or rational decimation.
pub const RTL_STANDARD_SAMPLE_RATES_HZ: &[u32] =
    &[240_000, 960_000, 2_000_000, 2_048_000, 2_400_000];

impl SdrDevice for RtlSdr {
    fn descriptor(&self) -> DeviceCapabilityDescriptor {
        let tuner = self.tuner_type();
        let is_v4 = tuner == TunerType::R828D;
        let gains: Vec<f32> = self
            .supported_gains()
            .iter()
            .map(|&tenths| tenths as f32 / 10.0)
            .collect();
        DeviceCapabilityDescriptor {
            family: "rtlsdr",
            tuner_model: match tuner {
                TunerType::R828D => "r828d_v4".into(),
                TunerType::R820T => "r820t2".into(),
                TunerType::E4000 => "e4000".into(),
                _ => "rtlsdr".into(),
            },
            serial: String::new(),
            usb_path: String::new(),
            freq_min_hz: if is_v4 { 500_000 } else { 24_000_000 },
            freq_max_hz: 1_766_000_000,
            supported_sample_rates_hz: RTL_STANDARD_SAMPLE_RATES_HZ.to_vec(),
            supported_gains_db: if gains.is_empty() {
                RTL_R82XX_GAINS_DB.to_vec()
            } else {
                gains
            },
            sample_format: SampleFormat::Cu8,
            has_direct_sampling: true,
            has_bias_t: is_v4,
            has_builtin_hf_upconverter: is_v4,
        }
    }

    fn set_sample_rate(&mut self, rate_hz: u32) -> anyhow::Result<()> {
        RtlSdr::set_sample_rate(self, rate_hz)
    }

    fn set_center_freq(&mut self, freq_hz: u64) -> anyhow::Result<()> {
        let f = u32::try_from(freq_hz)
            .map_err(|_| anyhow::anyhow!("frequency {freq_hz} Hz exceeds RTL-SDR u32 range"))?;
        RtlSdr::set_center_freq(self, f)
    }

    fn set_gain_db(&mut self, gain_db: f32) -> anyhow::Result<f32> {
        let tenths = (gain_db * 10.0).round() as i32;
        let actual = RtlSdr::set_gain_manual(self, tenths)?;
        Ok(actual as f32 / 10.0)
    }

    fn set_direct_sampling(&mut self, mode: u32) -> anyhow::Result<()> {
        RtlSdr::set_direct_sampling(self, mode)
    }

    fn set_ppm(&mut self, ppm: i32) -> anyhow::Result<()> {
        RtlSdr::set_freq_correction(self, ppm)
    }

    fn reset_buffer(&mut self) -> anyhow::Result<()> {
        RtlSdr::reset_buffer(self)
    }

    fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize> {
        RtlSdr::read_sync(self, buf)
    }
}

/// Builds a capability descriptor for a board variant before opening a device handle.
#[allow(dead_code)]
pub fn descriptor_for_board(
    board: BoardVariant,
    serial: &str,
    usb_path: &str,
) -> DeviceCapabilityDescriptor {
    let is_v4 = board == BoardVariant::RtlSdrBlogV4;
    DeviceCapabilityDescriptor {
        family: "rtlsdr",
        tuner_model: if is_v4 {
            "r828d_v4".into()
        } else {
            "r820t2".into()
        },
        serial: serial.into(),
        usb_path: usb_path.into(),
        freq_min_hz: if is_v4 { 500_000 } else { 24_000_000 },
        freq_max_hz: 1_766_000_000,
        supported_sample_rates_hz: RTL_STANDARD_SAMPLE_RATES_HZ.to_vec(),
        supported_gains_db: RTL_R82XX_GAINS_DB.to_vec(),
        sample_format: SampleFormat::Cu8,
        has_direct_sampling: true,
        has_bias_t: is_v4,
        has_builtin_hf_upconverter: is_v4,
    }
}
