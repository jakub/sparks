use std::ffi::{CStr, c_char, c_int, c_void};
use std::ptr;

use anyhow::{anyhow, bail};
use tracing::{debug, error, warn};

use crate::config::MAX_PPM;

#[repr(C)]
struct RtlSdrDev {
    _private: [u8; 0],
}

#[link(name = "rtlsdr")]
unsafe extern "C" {
    fn rtlsdr_get_device_count() -> u32;
    fn rtlsdr_get_device_usb_strings(
        index: u32,
        manufact: *mut c_char,
        product: *mut c_char,
        serial: *mut c_char,
    ) -> c_int;
    fn rtlsdr_open(dev: *mut *mut RtlSdrDev, index: u32) -> c_int;
    fn rtlsdr_close(dev: *mut RtlSdrDev) -> c_int;
    fn rtlsdr_set_center_freq(dev: *mut RtlSdrDev, freq: u32) -> c_int;
    fn rtlsdr_set_sample_rate(dev: *mut RtlSdrDev, rate: u32) -> c_int;
    fn rtlsdr_get_tuner_type(dev: *mut RtlSdrDev) -> c_int;
    fn rtlsdr_get_tuner_gains(dev: *mut RtlSdrDev, gains: *mut c_int) -> c_int;
    fn rtlsdr_set_tuner_gain_mode(dev: *mut RtlSdrDev, manual: c_int) -> c_int;
    fn rtlsdr_set_tuner_gain(dev: *mut RtlSdrDev, gain: c_int) -> c_int;
    fn rtlsdr_reset_buffer(dev: *mut RtlSdrDev) -> c_int;
    fn rtlsdr_set_freq_correction(dev: *mut RtlSdrDev, ppm: c_int) -> c_int;
    fn rtlsdr_set_bias_tee(dev: *mut RtlSdrDev, on: c_int) -> c_int;
    fn rtlsdr_set_tuner_bandwidth(dev: *mut RtlSdrDev, bw: u32) -> c_int;
    fn rtlsdr_set_agc_mode(dev: *mut RtlSdrDev, on: c_int) -> c_int;
    fn rtlsdr_set_direct_sampling(dev: *mut RtlSdrDev, on: c_int) -> c_int;
    fn rtlsdr_read_sync(
        dev: *mut RtlSdrDev,
        buf: *mut c_void,
        len: c_int,
        n_read: *mut c_int,
    ) -> c_int;
}

pub const READ_BLOCK_BYTES: usize = 65_536;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoardVariant {
    RtlSdrBlogV4,
    Generic,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TunerType {
    Unknown,
    E4000,
    Fc0012,
    Fc0013,
    Fc2580,
    R820T,
    R828D,
}

impl TunerType {
    fn from_raw(raw: c_int) -> Self {
        match raw {
            1 => Self::E4000,
            2 => Self::Fc0012,
            3 => Self::Fc0013,
            4 => Self::Fc2580,
            5 => Self::R820T,
            6 => Self::R828D,
            _ => Self::Unknown,
        }
    }
}

#[derive(Debug, Clone)]
pub struct DeviceDescriptor {
    pub index: u32,
    pub manufacturer: String,
    pub product: String,
    pub serial: String,
    pub board_variant: BoardVariant,
}

#[derive(Debug, Clone, Copy)]
pub enum DeviceId<'a> {
    Index(u32),
    Serial(&'a str),
}

fn c_buf_to_string(buf: &[c_char; 256]) -> String {
    unsafe { CStr::from_ptr(buf.as_ptr()) }
        .to_string_lossy()
        .trim()
        .to_string()
}

pub fn list_devices() -> Vec<DeviceDescriptor> {
    let count = unsafe { rtlsdr_get_device_count() };
    let mut out = Vec::with_capacity(count as usize);
    for index in 0..count {
        let mut mfg = [0 as c_char; 256];
        let mut prod = [0 as c_char; 256];
        let mut ser = [0 as c_char; 256];
        let rc = unsafe {
            rtlsdr_get_device_usb_strings(
                index,
                mfg.as_mut_ptr(),
                prod.as_mut_ptr(),
                ser.as_mut_ptr(),
            )
        };
        let (manufacturer, product, serial) = if rc == 0 {
            (
                c_buf_to_string(&mfg),
                c_buf_to_string(&prod),
                c_buf_to_string(&ser),
            )
        } else {
            (String::new(), String::new(), String::new())
        };
        let board_variant = if manufacturer.eq_ignore_ascii_case("RTLSDRBlog")
            && product.eq_ignore_ascii_case("Blog V4")
        {
            BoardVariant::RtlSdrBlogV4
        } else {
            BoardVariant::Generic
        };
        out.push(DeviceDescriptor {
            index,
            manufacturer,
            product,
            serial,
            board_variant,
        });
    }
    out
}

pub struct RtlSdr {
    dev: *mut RtlSdrDev,
    descriptor: DeviceDescriptor,
    gains: Vec<i32>,
    bias_t_energized: bool,
}

// librtlsdr device handles are used exclusively by a single owning reader thread.
unsafe impl Send for RtlSdr {}

impl RtlSdr {
    pub fn open(id: DeviceId<'_>) -> anyhow::Result<Self> {
        let devices = list_devices();
        if devices.is_empty() {
            bail!("no RTL-SDR devices found");
        }
        let descriptor = match id {
            DeviceId::Index(idx) => devices
                .into_iter()
                .find(|d| d.index == idx)
                .ok_or_else(|| anyhow!("no RTL-SDR at index {idx}"))?,
            DeviceId::Serial(serial) => devices
                .into_iter()
                .find(|d| d.serial == serial)
                .ok_or_else(|| anyhow!("no RTL-SDR with serial '{serial}'"))?,
        };

        let mut dev: *mut RtlSdrDev = ptr::null_mut();
        let rc = unsafe { rtlsdr_open(&mut dev, descriptor.index) };
        if rc != 0 || dev.is_null() {
            bail!("rtlsdr_open({}) failed with code {rc}", descriptor.index);
        }

        let gain_count = unsafe { rtlsdr_get_tuner_gains(dev, ptr::null_mut()) };
        let mut gains = Vec::new();
        if gain_count > 0 {
            let mut raw = vec![0 as c_int; gain_count as usize];
            let got = unsafe { rtlsdr_get_tuner_gains(dev, raw.as_mut_ptr()) };
            if got > 0 {
                gains = raw[..got as usize]
                    .iter()
                    .map(|&g| i32::from(g as i16))
                    .collect();
            }
        }

        // A previous process (or rtl_biast) may have left the bias-T latched on in the RTL2832U.
        let rc = unsafe { rtlsdr_set_bias_tee(dev, 0) };
        if rc != 0 {
            warn!(
                serial = descriptor.serial,
                "failed to force bias-T OFF on open (code {rc}); SMA may still carry DC"
            );
        }

        Ok(Self {
            dev,
            descriptor,
            gains,
            bias_t_energized: false,
        })
    }

    pub fn descriptor(&self) -> &DeviceDescriptor {
        &self.descriptor
    }

    pub fn board_variant(&self) -> BoardVariant {
        self.descriptor.board_variant
    }

    pub fn supported_gains(&self) -> &[i32] {
        &self.gains
    }

    pub fn tuner_type(&self) -> TunerType {
        let raw = unsafe { rtlsdr_get_tuner_type(self.dev) };
        TunerType::from_raw(raw)
    }

    pub fn set_sample_rate(&mut self, rate_hz: u32) -> anyhow::Result<()> {
        let rc = unsafe { rtlsdr_set_sample_rate(self.dev, rate_hz) };
        if rc != 0 {
            bail!("rtlsdr_set_sample_rate({rate_hz}) failed with code {rc}");
        }
        Ok(())
    }

    pub fn set_center_freq(&mut self, freq_hz: u32) -> anyhow::Result<()> {
        let rc = unsafe { rtlsdr_set_center_freq(self.dev, freq_hz) };
        if rc != 0 {
            bail!("rtlsdr_set_center_freq({freq_hz}) failed with code {rc}");
        }
        Ok(())
    }

    /// librtlsdr returns `-2` when the correction already equals `ppm` (a fresh handle sits at
    /// 0 ppm), which is success here.
    pub fn set_freq_correction(&mut self, ppm: i32) -> anyhow::Result<()> {
        if !(-MAX_PPM..=MAX_PPM).contains(&ppm) {
            bail!("ppm {ppm} outside -{MAX_PPM}..={MAX_PPM}");
        }
        match unsafe { rtlsdr_set_freq_correction(self.dev, ppm as c_int) } {
            0 => Ok(()),
            -2 => {
                debug!(ppm, "frequency correction already set");
                Ok(())
            }
            rc => bail!("rtlsdr_set_freq_correction({ppm}) failed with code {rc}"),
        }
    }

    pub fn set_bias_tee(&mut self, enabled: bool) -> anyhow::Result<()> {
        if enabled {
            self.bias_t_energized = true;
            warn!(
                serial = self.descriptor.serial,
                "BIAS-T ON: 4.5 V DC is live on the SMA center pin; a DC-shorted antenna, \
                 splitter or un-blocked input can be damaged"
            );
        }
        let rc = unsafe { rtlsdr_set_bias_tee(self.dev, c_int::from(enabled)) };
        if rc != 0 {
            bail!("rtlsdr_set_bias_tee({enabled}) failed with code {rc}");
        }
        if !enabled {
            self.bias_t_energized = false;
        }
        Ok(())
    }

    /// `0` restores librtlsdr's automatic IF bandwidth.
    pub fn set_tuner_bandwidth(&mut self, bw_hz: u32) -> anyhow::Result<()> {
        let rc = unsafe { rtlsdr_set_tuner_bandwidth(self.dev, bw_hz) };
        if rc != 0 {
            bail!("rtlsdr_set_tuner_bandwidth({bw_hz}) failed with code {rc}");
        }
        Ok(())
    }

    /// RTL2832U digital AGC; keep it off so PSD levels and SNR stay calibrated.
    pub fn set_agc_mode(&mut self, enabled: bool) -> anyhow::Result<()> {
        let rc = unsafe { rtlsdr_set_agc_mode(self.dev, c_int::from(enabled)) };
        if rc != 0 {
            bail!("rtlsdr_set_agc_mode({enabled}) failed with code {rc}");
        }
        Ok(())
    }

    /// `0` = off, `1` = I branch, `2` = Q branch.
    pub fn set_direct_sampling(&mut self, mode: u32) -> anyhow::Result<()> {
        if mode > 2 {
            bail!("direct sampling mode {mode} is not 0, 1 or 2");
        }
        let rc = unsafe { rtlsdr_set_direct_sampling(self.dev, mode as c_int) };
        if rc != 0 {
            bail!("rtlsdr_set_direct_sampling({mode}) failed with code {rc}");
        }
        Ok(())
    }

    pub fn nearest_gain(&self, gain_tenth_db: i32) -> i32 {
        self.gains
            .iter()
            .copied()
            .min_by_key(|g| (g - gain_tenth_db).abs())
            .unwrap_or(gain_tenth_db)
    }

    pub fn set_gain_manual(&mut self, gain_tenth_db: i32) -> anyhow::Result<i32> {
        let nearest = self.nearest_gain(gain_tenth_db);
        let rc = unsafe { rtlsdr_set_tuner_gain_mode(self.dev, 1) };
        if rc != 0 {
            bail!("rtlsdr_set_tuner_gain_mode(1) failed with code {rc}");
        }
        let rc = unsafe { rtlsdr_set_tuner_gain(self.dev, nearest as c_int) };
        if rc != 0 {
            bail!("rtlsdr_set_tuner_gain({nearest}) failed with code {rc}");
        }
        Ok(nearest)
    }

    pub fn reset_buffer(&mut self) -> anyhow::Result<()> {
        let rc = unsafe { rtlsdr_reset_buffer(self.dev) };
        if rc != 0 {
            bail!("rtlsdr_reset_buffer failed with code {rc}");
        }
        Ok(())
    }

    pub fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize> {
        let mut n_read: c_int = 0;
        let rc = unsafe {
            rtlsdr_read_sync(
                self.dev,
                buf.as_mut_ptr().cast::<c_void>(),
                buf.len() as c_int,
                &mut n_read,
            )
        };
        if rc != 0 {
            bail!("rtlsdr_read_sync failed with code {rc}");
        }
        Ok(n_read.max(0) as usize)
    }
}

impl Drop for RtlSdr {
    fn drop(&mut self) {
        if !self.dev.is_null() {
            unsafe {
                if self.bias_t_energized {
                    let rc = rtlsdr_set_bias_tee(self.dev, 0);
                    if rc == 0 {
                        warn!(
                            serial = self.descriptor.serial,
                            "bias-T switched OFF on close"
                        );
                    } else {
                        error!(
                            serial = self.descriptor.serial,
                            "failed to switch bias-T OFF on close (code {rc}); SMA may still carry DC"
                        );
                    }
                }
                let _ = rtlsdr_reset_buffer(self.dev);
                let _ = rtlsdr_close(self.dev);
            }
            self.dev = ptr::null_mut();
        }
    }
}
