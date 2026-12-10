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
}

#[repr(C)]
struct LibusbDeviceDescriptor {
    b_length: u8,
    b_descriptor_type: u8,
    bcd_usb: u16,
    b_device_class: u8,
    b_device_sub_class: u8,
    b_device_protocol: u8,
    b_max_packet_size0: u8,
    id_vendor: u16,
    id_product: u16,
    bcd_device: u16,
    i_manufacturer: u8,
    i_product: u8,
    i_serial_number: u8,
    b_num_configurations: u8,
}

#[link(name = "usb-1.0")]
unsafe extern "C" {
    fn libusb_init(ctx: *mut *mut c_void) -> c_int;
    fn libusb_exit(ctx: *mut c_void);
    fn libusb_get_device_list(ctx: *mut c_void, list: *mut *mut *mut c_void) -> isize;
    fn libusb_free_device_list(list: *mut *mut c_void, unref_devices: c_int);
    fn libusb_get_device_descriptor(dev: *mut c_void, desc: *mut LibusbDeviceDescriptor) -> c_int;
    fn libusb_get_bus_number(dev: *mut c_void) -> u8;
    fn libusb_get_port_numbers(dev: *mut c_void, ports: *mut u8, len: c_int) -> c_int;
    fn libusb_bulk_transfer(
        handle: *mut c_void,
        endpoint: u8,
        data: *mut u8,
        length: c_int,
        transferred: *mut c_int,
        timeout_ms: u32,
    ) -> c_int;
}

const LIBUSB_ERROR_TIMEOUT: c_int = -7;
const RTL_BULK_ENDPOINT: u8 = 0x81;

/// librtlsdr's `known_devices` table: its device index counts only these, in libusb list order.
const KNOWN_RTL_IDS: [(u16, u16); 42] = [
    (0x0bda, 0x2832),
    (0x0bda, 0x2838),
    (0x0413, 0x6680),
    (0x0413, 0x6f0f),
    (0x0458, 0x707f),
    (0x0ccd, 0x00a9),
    (0x0ccd, 0x00b3),
    (0x0ccd, 0x00b4),
    (0x0ccd, 0x00b5),
    (0x0ccd, 0x00b7),
    (0x0ccd, 0x00b8),
    (0x0ccd, 0x00b9),
    (0x0ccd, 0x00c0),
    (0x0ccd, 0x00c6),
    (0x0ccd, 0x00d3),
    (0x0ccd, 0x00d7),
    (0x0ccd, 0x00e0),
    (0x1554, 0x5020),
    (0x15f4, 0x0131),
    (0x15f4, 0x0133),
    (0x185b, 0x0620),
    (0x185b, 0x0650),
    (0x185b, 0x0680),
    (0x1b80, 0xd393),
    (0x1b80, 0xd394),
    (0x1b80, 0xd395),
    (0x1b80, 0xd397),
    (0x1b80, 0xd398),
    (0x1b80, 0xd39d),
    (0x1b80, 0xd3a4),
    (0x1b80, 0xd3a8),
    (0x1b80, 0xd3af),
    (0x1b80, 0xd3b0),
    (0x1d19, 0x1101),
    (0x1d19, 0x1102),
    (0x1d19, 0x1103),
    (0x1d19, 0x1104),
    (0x1f4d, 0xa803),
    (0x1f4d, 0xb803),
    (0x1f4d, 0xc803),
    (0x1f4d, 0xd286),
    (0x1f4d, 0xd803),
];

pub const READ_BLOCK_BYTES: usize = 65_536;
/// Longest one bulk read may block. librtlsdr's own `rtlsdr_read_sync` never times out, so a
/// wedged dongle would hang its reader thread with no way to notice.
pub const READ_TIMEOUT_MS: u32 = 1_000;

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceDescriptor {
    pub index: u32,
    pub manufacturer: String,
    pub product: String,
    pub serial: String,
    /// `{bus}-{port}.{port}…` as in sysfs; empty when libusb could not say.
    pub usb_path: String,
    pub board_variant: BoardVariant,
}

#[derive(Debug, Clone, Copy)]
pub enum DeviceId<'a> {
    Index(u32),
    Serial(&'a str),
    Physical(&'a PhysicalId),
}

/// Where one dongle is found again after a USB drop or a replug. Factory sticks share the serial
/// `00000001` and some have none, so the USB port path is the identity; a programmed serial no
/// other attached stick shared also follows the dongle to another port. A factory serial never
/// does: another stick with it can take the port's place between two enumerations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhysicalId {
    pub usb_path: String,
    pub serial: String,
    pub serial_unique: bool,
    /// Last resort when libusb gave no path and the serial is not unique.
    pub index: u32,
}

impl PhysicalId {
    pub fn of(device: &DeviceDescriptor, attached: &[DeviceDescriptor]) -> Self {
        let serial_unique = !is_factory_serial(&device.serial)
            && attached
                .iter()
                .filter(|d| d.serial == device.serial)
                .count()
                == 1;
        Self {
            usb_path: device.usb_path.clone(),
            serial: device.serial.clone(),
            serial_unique,
            index: device.index,
        }
    }

    /// Stops following the serial once two attached sticks share it, for good: either could be
    /// the one that comes back alone.
    pub fn note_attached(&mut self, attached: &[DeviceDescriptor]) -> bool {
        let shared = attached.iter().filter(|d| d.serial == self.serial).count() > 1;
        let demoted = self.serial_unique && shared;
        self.serial_unique &= !shared;
        demoted
    }

    pub fn find<'a>(&self, devices: &'a [DeviceDescriptor]) -> Option<&'a DeviceDescriptor> {
        if !self.usb_path.is_empty()
            && let Some(d) = devices.iter().find(|d| {
                d.usb_path == self.usb_path && (self.serial.is_empty() || d.serial == self.serial)
            })
        {
            return Some(d);
        }
        if self.serial_unique {
            let mut same = devices.iter().filter(|d| d.serial == self.serial);
            return match (same.next(), same.next()) {
                (Some(d), None) => Some(d),
                _ => None,
            };
        }
        if self.usb_path.is_empty() {
            return devices.iter().find(|d| d.index == self.index);
        }
        None
    }
}

/// A blank serial or the RTL2832U EEPROM default (`00000001`, some clones `00000000`): one that
/// any number of sticks share.
fn is_factory_serial(serial: &str) -> bool {
    serial.bytes().all(|b| b.is_ascii_digit()) && matches!(serial.trim_start_matches('0'), "" | "1")
}

fn c_buf_to_string(buf: &[c_char; 256]) -> String {
    unsafe { CStr::from_ptr(buf.as_ptr()) }
        .to_string_lossy()
        .trim()
        .to_string()
}

/// USB port paths of the RTL dongles in librtlsdr's index order, by the same libusb walk
/// librtlsdr does.
fn usb_paths() -> Vec<String> {
    let mut paths = Vec::new();
    unsafe {
        let mut ctx: *mut c_void = ptr::null_mut();
        if libusb_init(&mut ctx) != 0 {
            return paths;
        }
        let mut list: *mut *mut c_void = ptr::null_mut();
        let count = libusb_get_device_list(ctx, &mut list);
        for i in 0..count.max(0) as usize {
            let dev = *list.add(i);
            let mut desc = std::mem::zeroed::<LibusbDeviceDescriptor>();
            if libusb_get_device_descriptor(dev, &mut desc) != 0
                || !KNOWN_RTL_IDS.contains(&(desc.id_vendor, desc.id_product))
            {
                continue;
            }
            let mut ports = [0u8; 8];
            let n = libusb_get_port_numbers(dev, ports.as_mut_ptr(), ports.len() as c_int);
            let bus = libusb_get_bus_number(dev);
            paths.push(if n > 0 {
                let ports: Vec<String> = ports[..n as usize].iter().map(u8::to_string).collect();
                format!("{bus}-{}", ports.join("."))
            } else {
                String::new()
            });
        }
        if !list.is_null() {
            libusb_free_device_list(list, 1);
        }
        libusb_exit(ctx);
    }
    paths
}

pub fn list_devices() -> Vec<DeviceDescriptor> {
    let count = unsafe { rtlsdr_get_device_count() };
    let paths = usb_paths();
    let paths_match = paths.len() == count as usize;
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
        let usb_path = if paths_match {
            paths[index as usize].clone()
        } else {
            String::new()
        };
        out.push(DeviceDescriptor {
            index,
            manufacturer,
            product,
            serial,
            usb_path,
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
            DeviceId::Physical(id) => id
                .find(&devices)
                .cloned()
                .ok_or_else(|| anyhow!("no RTL-SDR at {id:?}"))?,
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

    /// One bulk read of up to `buf.len()` bytes that gives up after `timeout_ms`, returning
    /// whatever arrived (possibly nothing).
    pub fn read_timeout(&mut self, buf: &mut [u8], timeout_ms: u32) -> anyhow::Result<usize> {
        // `rtlsdr_read_sync` is this same bulk transfer with an infinite timeout. Both librtlsdr
        // (osmocom) and the rtl-sdr-blog fork lay `struct rtlsdr_dev` out as
        // `{ libusb_context *ctx; libusb_device_handle *devh; ... }`.
        let devh = unsafe { *self.dev.cast::<*mut c_void>().add(1) };
        let mut n_read: c_int = 0;
        let rc = unsafe {
            libusb_bulk_transfer(
                devh,
                RTL_BULK_ENDPOINT,
                buf.as_mut_ptr(),
                buf.len() as c_int,
                &mut n_read,
                timeout_ms,
            )
        };
        if rc != 0 && rc != LIBUSB_ERROR_TIMEOUT {
            bail!("USB bulk read failed with code {rc}");
        }
        Ok(n_read.max(0) as usize)
    }

    pub fn read_sync(&mut self, buf: &mut [u8]) -> anyhow::Result<usize> {
        self.read_timeout(buf, READ_TIMEOUT_MS)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn stick(index: u32, serial: &str, usb_path: &str) -> DeviceDescriptor {
        DeviceDescriptor {
            index,
            manufacturer: "Realtek".into(),
            product: "RTL2838UHIDIR".into(),
            serial: serial.into(),
            usb_path: usb_path.into(),
            board_variant: BoardVariant::Generic,
        }
    }

    #[test]
    fn sticks_sharing_the_factory_serial_are_found_by_port_whatever_their_index() {
        let attached = [stick(0, "00000001", "1-1.2"), stick(1, "00000001", "1-1.3")];
        let ids: Vec<PhysicalId> = attached
            .iter()
            .map(|d| PhysicalId::of(d, &attached))
            .collect();
        assert!(ids.iter().all(|id| !id.serial_unique));
        let swapped = [stick(0, "00000001", "1-1.3"), stick(1, "00000001", "1-1.2")];
        assert_eq!(ids[0].find(&swapped).map(|d| d.index), Some(1));
        assert_eq!(ids[1].find(&swapped).map(|d| d.index), Some(0));
        let one_left = [stick(0, "00000001", "1-1.3")];
        assert_eq!(ids[0].find(&one_left), None);
    }

    #[test]
    fn a_unique_serial_follows_its_stick_to_another_port() {
        let attached = [
            stick(0, "PHXROOF01", "1-1.2"),
            stick(1, "00000001", "1-1.3"),
        ];
        let roof = PhysicalId::of(&attached[0], &attached);
        assert!(roof.serial_unique);
        let moved = [stick(0, "00000001", "1-1.3"), stick(1, "PHXROOF01", "2-4")];
        assert_eq!(roof.find(&moved).map(|d| d.index), Some(1));
    }

    /// One factory-serial stick in port 1-1, then another stick with the same serial in port
    /// 1-2 after the first left, never both in one enumeration. The newcomer is not the first
    /// stick, whatever its board.
    #[test]
    fn a_factory_serial_never_follows_a_stick_to_another_port() {
        for serial in ["00000001", "00000000"] {
            let first = [stick(0, serial, "1-1")];
            let id = PhysicalId::of(&first[0], &first);
            assert!(!id.serial_unique, "{serial}");
            let generic = [stick(0, serial, "1-2")];
            assert_eq!(id.find(&generic), None, "{serial}");
            let v4 = [DeviceDescriptor {
                manufacturer: "RTLSDRBlog".into(),
                product: "Blog V4".into(),
                board_variant: BoardVariant::RtlSdrBlogV4,
                ..stick(0, serial, "1-2")
            }];
            assert_eq!(id.find(&v4), None, "{serial}");
            assert_eq!(id.find(&first).map(|d| d.index), Some(0), "{serial}");
        }
    }

    #[test]
    fn a_blank_serial_without_a_port_path_falls_back_to_its_index() {
        let attached = [stick(0, "", "")];
        let id = PhysicalId::of(&attached[0], &attached);
        assert_eq!(id.find(&attached).map(|d| d.index), Some(0));
        let with_path = [stick(0, "", "1-2")];
        let id = PhysicalId::of(&with_path[0], &with_path);
        assert_eq!(id.find(&[stick(0, "", "1-3")]), None);
    }
}
