use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::Value;

use crate::storage::{DirectoryChannel, DirectoryChannelInput};

pub const TONE_MODES: &[&str] = &["none", "tone", "tsql", "dcs", "cross"];
pub const CTCSS_MIN_HZ: f32 = 60.0;
pub const CTCSS_MAX_HZ: f32 = 260.0;
/// Largest import accepted in one call (CSV or JSON text).
pub const MAX_IMPORT_BYTES: usize = 1 << 20;
pub const MAX_IMPORT_ROWS: usize = 512;
/// Most source records (CSV data rows or JSON elements) read in one import.
pub const MAX_IMPORT_RECORDS: usize = 2_000;
/// TX and RX CTCSS tones at least this far apart are a split-PL (cross) pair.
pub const SPLIT_PL_MIN_HZ: f32 = 0.05;

/// Both tones present and at least [`SPLIT_PL_MIN_HZ`] apart (a `cross` pair, not `tsql`).
pub fn is_split_pl(tx: Option<f32>, rx: Option<f32>) -> bool {
    tx.zip(rx)
        .is_some_and(|(t, r)| (t - r).abs() >= SPLIT_PL_MIN_HZ)
}

pub const CHIRP_HEADER: [&str; 21] = [
    "Location",
    "Name",
    "Frequency",
    "Duplex",
    "Offset",
    "Tone",
    "rToneFreq",
    "cToneFreq",
    "DtcsCode",
    "DtcsPolarity",
    "RxDtcsCode",
    "CrossMode",
    "Mode",
    "TStep",
    "Skip",
    "Power",
    "Comment",
    "URCALL",
    "RPT1CALL",
    "RPT2CALL",
    "DVCODE",
];

const GMRS_RANGE_HZ: (i64, i64) = (462_500_000, 467_800_000);

/// US amateur and GMRS segments where a CHIRP export may leave TX enabled; every other channel
/// (airband, NOAA, broadcast, ISM) is exported receive-only.
const TX_ALLOWED_HZ: &[(i64, i64)] = &[
    (28_000_000, 29_700_000),
    (50_000_000, 54_000_000),
    (144_000_000, 148_000_000),
    (219_000_000, 225_000_000),
    (420_000_000, 450_000_000),
    GMRS_RANGE_HZ,
    (902_000_000, 928_000_000),
    (1_240_000_000, 1_300_000_000),
];

pub fn gmrs_range_hz() -> (i64, i64) {
    GMRS_RANGE_HZ
}

fn tx_allowed(freq_hz: i64) -> bool {
    TX_ALLOWED_HZ
        .iter()
        .any(|(lo, hi)| (*lo..=*hi).contains(&freq_hz))
}

/// Uppercase amateur (`W7ARA`, `KD7ABC`, `2E0XYZ`, `VE3ABC`) or GMRS (`WRAB123`) callsign with
/// one portable/repeater suffix (`/R`, `/M`, `/P`, `/7`, `/KT`: 1-4 ASCII alphanumerics)
/// dropped; `None` for anything else.
pub fn sanitize_callsign(raw: &str) -> Option<String> {
    let raw = raw.trim();
    let base = match raw.split_once('/') {
        None => raw,
        Some((base, suffix)) => {
            if !(1..=4).contains(&suffix.len())
                || !suffix.bytes().all(|c| c.is_ascii_alphanumeric())
            {
                return None;
            }
            base
        }
    };
    let base = base.to_ascii_uppercase();
    let b = base.as_bytes();
    if !(3..=7).contains(&b.len()) || !b.iter().all(u8::is_ascii_alphanumeric) {
        return None;
    }
    (is_amateur(b) || is_gmrs(b)).then_some(base)
}

/// Longest compound callsign (`VP2E/KD7ABCD/QRP`) [`compound_callsign`] accepts.
pub const MAX_COMPOUND_CALLSIGN_LEN: usize = 16;

/// Operating-condition suffixes that are never the base callsign of a compound call.
const PORTABLE_SUFFIXES: &[&str] = &[
    "P", "M", "MM", "AM", "QRP", "A", "B", "R", "T", "AG", "AE", "KT", "LH",
];

fn is_portable_suffix(seg: &str) -> bool {
    PORTABLE_SUFFIXES.contains(&seg) || (seg.len() == 1 && seg.as_bytes()[0].is_ascii_digit())
}

fn is_base_amateur(seg: &str) -> bool {
    (3..=7).contains(&seg.len()) && is_amateur(seg.as_bytes())
}

/// `(full, base)` of an upper-cased amateur callsign in plain (`W7ARA`), suffix (`W7ARA/P`),
/// prefix (`VE3/W7ARA`, `VP2E/W1AW`) or prefix+suffix (`VE3/W7ARA/P`) form. When both halves of
/// `A/B` look like amateur calls the right one is the base, unless it is a portable suffix.
pub fn compound_callsign(raw: &str) -> Option<(String, String)> {
    let full = raw.trim().to_ascii_uppercase();
    if full.is_empty()
        || full.len() > MAX_COMPOUND_CALLSIGN_LEN
        || !full.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'/')
    {
        return None;
    }
    let segs: Vec<&str> = full.split('/').collect();
    if segs.iter().any(|s| s.is_empty()) {
        return None;
    }
    let prefix_ok = |s: &str| s.len() <= 5 || is_base_amateur(s);
    let suffix_ok = |s: &str| s.len() <= 4;
    let base = match segs.as_slice() {
        [one] => sanitize_callsign(one)?,
        [a, b] if is_base_amateur(b) && !is_portable_suffix(b) && prefix_ok(a) => b.to_string(),
        [a, b] if suffix_ok(b) => sanitize_callsign(a)?,
        [p, b, s] if is_base_amateur(b) && p.len() <= 5 && suffix_ok(s) => b.to_string(),
        _ => return None,
    };
    Some((full, base))
}

fn is_amateur(b: &[u8]) -> bool {
    let suffix = b
        .iter()
        .rev()
        .take_while(|c| c.is_ascii_uppercase())
        .count();
    if !(1..=4).contains(&suffix) || suffix + 2 > b.len() {
        return false;
    }
    let head = &b[..b.len() - suffix];
    let (prefix, digit) = head.split_at(head.len() - 1);
    digit[0].is_ascii_digit()
        && (1..=3).contains(&prefix.len())
        && prefix.iter().any(u8::is_ascii_uppercase)
}

fn is_gmrs(b: &[u8]) -> bool {
    let letters = b.iter().take_while(|c| c.is_ascii_uppercase()).count();
    let digits = b.len() - letters;
    matches!((letters, digits), (4, 3) | (3, 4)) && b[letters..].iter().all(u8::is_ascii_digit)
}

/// Every distinct callsign token in free text (labels, CHIRP names), in order of appearance.
pub fn extract_callsigns(text: &str) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for token in text.split(|c: char| !c.is_ascii_alphanumeric() && c != '/') {
        if let Some(cs) = sanitize_callsign(token)
            && !out.contains(&cs)
        {
            out.push(cs);
        }
    }
    out
}

/// Printable single-line text capped at `max_bytes` UTF-8 bytes (never splitting a char).
pub fn clean_text(raw: &str, max_bytes: usize) -> String {
    let flat: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let mut out = flat.split_whitespace().collect::<Vec<_>>().join(" ");
    if out.len() > max_bytes {
        let mut end = max_bytes;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
        out.truncate(out.trim_end().len());
    }
    out
}

/// DCS codes are three octal digits (`023`); stored as the decimal number with those digits.
pub fn parse_dcs(raw: &str) -> Option<i16> {
    let digits = raw.trim().trim_start_matches(['D', 'd']).trim();
    let digits = digits
        .strip_suffix(['N', 'n', 'I', 'i'])
        .unwrap_or(digits)
        .trim();
    if digits.is_empty() || digits.len() > 3 || !digits.bytes().all(|b| (b'0'..=b'7').contains(&b))
    {
        return None;
    }
    digits.parse().ok()
}

pub fn valid_dcs(code: i16) -> bool {
    (0..=777).contains(&code) && code.to_string().bytes().all(|b| b <= b'7')
}

pub fn format_dcs(code: i16) -> String {
    format!("{code:03}")
}

pub fn round_tone(hz: f32) -> f32 {
    (hz * 10.0).round() / 10.0
}

pub fn valid_ctcss(hz: f32) -> bool {
    hz.is_finite() && (CTCSS_MIN_HZ..=CTCSS_MAX_HZ).contains(&hz)
}

fn parse_tone(raw: &str) -> Result<Option<f32>, String> {
    let t = raw.trim().trim_end_matches("Hz").trim();
    if t.is_empty() {
        return Ok(None);
    }
    let v: f32 = t
        .parse()
        .map_err(|_| format!("tone '{t}' is not a number"))?;
    if !valid_ctcss(v) {
        return Err(format!(
            "tone {v} Hz outside {CTCSS_MIN_HZ}..{CTCSS_MAX_HZ} Hz"
        ));
    }
    Ok(Some(round_tone(v)))
}

/// Parses `146.940000` (MHz) to whole hertz without float drift.
pub fn parse_mhz(raw: &str) -> Result<i64, String> {
    let t = raw.trim();
    let (whole, frac) = t.split_once('.').unwrap_or((t, ""));
    if (whole.is_empty() && frac.is_empty())
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !frac.bytes().all(|b| b.is_ascii_digit())
        || whole.len() > 5
    {
        return Err(format!("'{t}' is not a frequency in MHz"));
    }
    let mut frac6: String = frac.chars().take(6).collect();
    while frac6.len() < 6 {
        frac6.push('0');
    }
    let whole: i64 = if whole.is_empty() {
        0
    } else {
        whole
            .parse()
            .map_err(|_| format!("'{t}' is not a frequency"))?
    };
    let frac: i64 = frac6
        .parse()
        .map_err(|_| format!("'{t}' is not a frequency"))?;
    Ok(whole * 1_000_000 + frac)
}

pub fn format_mhz(hz: i64) -> String {
    let sign = if hz < 0 { "-" } else { "" };
    let a = hz.unsigned_abs();
    format!("{sign}{}.{:06}", a / 1_000_000, a % 1_000_000)
}

// ---------------------------------------------------------------------------------------------
// RFC 4180 CSV

/// Parses RFC 4180 CSV (quoted fields, doubled quotes, CRLF or LF, newlines inside quotes).
/// Blank lines are skipped.
pub fn parse_csv(text: &str) -> Result<Vec<Vec<String>>, String> {
    parse_csv_capped(text, usize::MAX)
}

/// [`parse_csv`] that stops with an error once more than `max_rows` rows (header included) are
/// read, before allocating the rest.
fn parse_csv_capped(text: &str, max_rows: usize) -> Result<Vec<Vec<String>>, String> {
    let too_many = || {
        format!(
            "at most {} data rows per import",
            max_rows.saturating_sub(1)
        )
    };
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut rows: Vec<Vec<String>> = Vec::new();
    let mut row: Vec<String> = Vec::new();
    let mut field = String::new();
    let mut in_quotes = false;
    let mut quoted_field = false;
    let mut chars = text.chars().peekable();
    let push_row = |row: &mut Vec<String>, rows: &mut Vec<Vec<String>>| {
        let r = std::mem::take(row);
        if !(r.len() == 1 && r[0].is_empty()) {
            rows.push(r);
        }
    };
    while let Some(c) = chars.next() {
        if in_quotes {
            match c {
                '"' if chars.peek() == Some(&'"') => {
                    chars.next();
                    field.push('"');
                }
                '"' => in_quotes = false,
                other => field.push(other),
            }
            continue;
        }
        match c {
            '"' if field.is_empty() && !quoted_field => {
                in_quotes = true;
                quoted_field = true;
            }
            ',' => {
                row.push(std::mem::take(&mut field));
                quoted_field = false;
            }
            '\r' if chars.peek() == Some(&'\n') => {}
            '\n' | '\r' => {
                row.push(std::mem::take(&mut field));
                quoted_field = false;
                push_row(&mut row, &mut rows);
                if rows.len() > max_rows {
                    return Err(too_many());
                }
            }
            other => field.push(other),
        }
    }
    if in_quotes {
        return Err("unterminated quoted field".into());
    }
    if !field.is_empty() || !row.is_empty() || quoted_field {
        row.push(field);
        push_row(&mut row, &mut rows);
        if rows.len() > max_rows {
            return Err(too_many());
        }
    }
    Ok(rows)
}

/// Neutralizes spreadsheet formula injection: text whose first non-blank character could start
/// a formula is prefixed with `'`, and control characters never reach the cell.
pub fn guard_formula(raw: &str) -> String {
    let flat: String = raw
        .chars()
        .map(|c| match c {
            '\t' | '\r' | '\n' => ' ',
            c if c.is_control() => ' ',
            c => c,
        })
        .collect();
    let starts_risky = raw
        .chars()
        .next()
        .is_some_and(|c| matches!(c, '=' | '+' | '-' | '@' | '\t' | '\r'))
        || flat
            .trim_start()
            .chars()
            .next()
            .is_some_and(|c| matches!(c, '=' | '+' | '-' | '@'));
    if starts_risky {
        format!("'{flat}")
    } else {
        flat
    }
}

pub fn csv_field(raw: &str) -> String {
    if raw.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", raw.replace('"', "\"\""))
    } else {
        raw.to_string()
    }
}

fn csv_line(fields: &[String]) -> String {
    let mut line = fields
        .iter()
        .map(|f| csv_field(f))
        .collect::<Vec<_>>()
        .join(",");
    line.push_str("\r\n");
    line
}

// ---------------------------------------------------------------------------------------------
// CHIRP export

fn chirp_mode(mode: &str, bw_hz: i32) -> Option<&'static str> {
    match mode {
        "am" => Some("AM"),
        "nfm" if bw_hz <= 12_500 => Some("NFM"),
        "nfm" | "aprs" => Some("FM"),
        "wfm" | "wfm_mpx" => Some("WFM"),
        "usb" | "ft8" | "ft4" | "wspr" => Some("USB"),
        "lsb" => Some("LSB"),
        "cw" => Some("CW"),
        _ => None,
    }
}

fn chirp_step(freq_hz: i64) -> &'static str {
    if freq_hz % 5_000 == 0 {
        "5.00"
    } else if freq_hz % 6_250 == 0 {
        "6.25"
    } else if freq_hz % 2_500 == 0 {
        "2.50"
    } else {
        "8.33"
    }
}

/// `(Duplex, Offset)` for CHIRP: receive-only when RX or TX falls outside amateur/GMRS
/// segments, `split` (absolute TX frequency) for an in-band cross-band pair more than 50 MHz
/// apart, otherwise `+`/`-` or simplex.
fn chirp_duplex(freq_hz: i64, offset_hz: Option<i64>) -> (&'static str, String) {
    let off = offset_hz.unwrap_or(0);
    if !tx_allowed(freq_hz) {
        return ("off", format_mhz(0));
    }
    if off == 0 {
        return ("", format_mhz(0));
    }
    let Some(tx) = freq_hz.checked_add(off).filter(|tx| tx_allowed(*tx)) else {
        return ("off", format_mhz(0));
    };
    let mag = off.unsigned_abs();
    if mag > 50_000_000 {
        return ("split", format_mhz(tx));
    }
    let mag = i64::try_from(mag).unwrap_or(i64::MAX);
    (if off > 0 { "+" } else { "-" }, format_mhz(mag))
}

struct ChirpTone {
    tone: &'static str,
    r_tone: f32,
    c_tone: f32,
    dtcs: i16,
    rx_dtcs: i16,
    cross: &'static str,
}

fn chirp_tone(ch: &DirectoryChannel) -> ChirpTone {
    let mut t = ChirpTone {
        tone: "",
        r_tone: 88.5,
        c_tone: 88.5,
        dtcs: 23,
        rx_dtcs: 23,
        cross: "Tone->Tone",
    };
    let tx = ch.tx_ctcss_hz.map(|v| v as f32).filter(|v| valid_ctcss(*v));
    let rx = ch.rx_ctcss_hz.map(|v| v as f32).filter(|v| valid_ctcss(*v));
    let dcs = ch.dcs_code.filter(|c| valid_dcs(*c));
    let split = is_split_pl(tx, rx);
    match ch.tone_mode.as_str() {
        "tsql" | "cross" if split => {
            t.tone = "Cross";
            t.r_tone = tx.unwrap_or(88.5);
            t.c_tone = rx.unwrap_or(88.5);
            t.cross = "Tone->Tone";
        }
        "tone" if tx.is_some() => {
            t.tone = "Tone";
            t.r_tone = tx.unwrap_or(88.5);
            t.c_tone = t.r_tone;
        }
        "tsql" if tx.or(rx).is_some() => {
            t.tone = "TSQL";
            t.r_tone = tx.or(rx).unwrap_or(88.5);
            t.c_tone = rx.or(tx).unwrap_or(88.5);
        }
        "dcs" if dcs.is_some() => {
            t.tone = "DTCS";
            t.dtcs = dcs.unwrap_or(23);
            t.rx_dtcs = t.dtcs;
        }
        "cross" => {
            t.tone = "Cross";
            t.r_tone = tx.unwrap_or(88.5);
            t.c_tone = rx.unwrap_or(88.5);
            if let Some(code) = dcs {
                t.dtcs = code;
                t.rx_dtcs = code;
            }
            t.cross = match (tx.is_some(), rx.is_some(), dcs.is_some()) {
                (true, true, _) => "Tone->Tone",
                (true, false, true) => "Tone->DTCS",
                (false, true, true) => "DTCS->Tone",
                (false, false, true) => "DTCS->",
                (true, false, false) => "Tone->",
                (false, true, false) => "->Tone",
                (false, false, false) => "Tone->Tone",
            };
        }
        _ => {}
    }
    t
}

/// CHIRP Next generic CSV for every voice channel (raw IQ / ADS-B rows are skipped), header
/// first, CRLF line endings. `Name` and `Comment` are formula-guarded.
pub fn chirp_csv(channels: &[DirectoryChannel]) -> String {
    let mut out = csv_line(&CHIRP_HEADER.map(String::from));
    let mut location = 0usize;
    for ch in channels {
        let Some(mode) = chirp_mode(&ch.mode, ch.bw_hz) else {
            continue;
        };
        let name_src = if ch.callsign.is_empty() {
            ch.label.as_str()
        } else {
            ch.callsign.as_str()
        };
        let name = guard_formula(&clean_text(name_src, 16));
        let comment = [ch.label.as_str(), ch.sponsor.as_str(), ch.callsign.as_str()]
            .iter()
            .map(|s| clean_text(s, 96))
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(" / ");
        let (duplex, offset) = chirp_duplex(ch.freq_hz, ch.offset_hz);
        let tone = chirp_tone(ch);
        let row = vec![
            location.to_string(),
            name,
            format_mhz(ch.freq_hz),
            duplex.to_string(),
            offset,
            tone.tone.to_string(),
            format!("{:.1}", tone.r_tone),
            format!("{:.1}", tone.c_tone),
            format_dcs(tone.dtcs),
            "NN".to_string(),
            format_dcs(tone.rx_dtcs),
            tone.cross.to_string(),
            mode.to_string(),
            chirp_step(ch.freq_hz).to_string(),
            String::new(),
            String::new(),
            guard_formula(&comment),
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        ];
        out.push_str(&csv_line(&row));
        location += 1;
    }
    out
}

// ---------------------------------------------------------------------------------------------
// Imports

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ImportRejection {
    /// 1-based row in the source (header = row 1 for CSV, element index + 1 for JSON).
    pub row: usize,
    pub error: String,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct ImportResult {
    #[serde(skip)]
    pub channels: Vec<DirectoryChannelInput>,
    pub rejected: Vec<ImportRejection>,
    pub skipped: Vec<ImportRejection>,
}

impl ImportResult {
    fn accept(&mut self, row: usize, ch: DirectoryChannelInput) {
        if let Err(e) = ch.validate() {
            let msg = match e {
                crate::storage::StorageError::Invalid(m) => m,
                other => other.to_string(),
            };
            self.reject(row, msg);
        } else if self
            .channels
            .iter()
            .any(|c| c.freq_hz == ch.freq_hz && c.mode == ch.mode)
        {
            self.reject(
                row,
                format!(
                    "duplicate channel {} MHz / {}",
                    format_mhz(ch.freq_hz),
                    ch.mode
                ),
            );
        } else if self.channels.len() >= MAX_IMPORT_ROWS {
            self.reject(row, format!("more than {MAX_IMPORT_ROWS} channels"));
        } else {
            self.channels.push(ch);
        }
    }

    fn reject(&mut self, row: usize, error: impl Into<String>) {
        self.rejected.push(ImportRejection {
            row,
            error: error.into(),
        });
    }

    fn skip(&mut self, row: usize, why: impl Into<String>) {
        self.skipped.push(ImportRejection {
            row,
            error: why.into(),
        });
    }
}

fn header_index(header: &[String]) -> BTreeMap<String, usize> {
    header
        .iter()
        .enumerate()
        .map(|(i, h)| (h.trim().to_ascii_lowercase(), i))
        .collect()
}

fn cell<'a>(row: &'a [String], idx: &BTreeMap<String, usize>, names: &[&str]) -> &'a str {
    names
        .iter()
        .find_map(|n| idx.get(&n.to_ascii_lowercase()))
        .and_then(|&i| row.get(i))
        .map_or("", |s| s.trim())
}

fn chirp_row(
    row: &[String],
    idx: &BTreeMap<String, usize>,
) -> Result<DirectoryChannelInput, String> {
    let freq_hz = parse_mhz(cell(row, idx, &["Frequency"]))?;
    let raw_mode = cell(row, idx, &["Mode"]);
    let (mode, bw_hz) = match raw_mode.to_ascii_uppercase().as_str() {
        "FM" | "" => ("nfm", 25_000),
        "NFM" => ("nfm", 12_500),
        "AM" => ("am", 25_000),
        "WFM" => ("wfm", 200_000),
        other => return Err(format!("unsupported CHIRP mode '{other}'")),
    };
    let offset_mhz = cell(row, idx, &["Offset"]);
    let offset = || -> Result<i64, String> {
        if offset_mhz.is_empty() {
            Ok(0)
        } else {
            parse_mhz(offset_mhz).map_err(|e| format!("Offset: {e}"))
        }
    };
    let offset_hz = match cell(row, idx, &["Duplex"]).to_ascii_lowercase().as_str() {
        "" => Some(0),
        "+" => Some(offset()?),
        "-" => Some(-offset()?),
        "split" => Some(offset()? - freq_hz),
        "off" => None,
        other => return Err(format!("unsupported Duplex '{other}'")),
    };
    let r_tone =
        || parse_tone(cell(row, idx, &["rToneFreq"])).map_err(|e| format!("rToneFreq: {e}"));
    let c_tone =
        || parse_tone(cell(row, idx, &["cToneFreq"])).map_err(|e| format!("cToneFreq: {e}"));
    let dtcs = |col: &str| -> Result<Option<i16>, String> {
        let raw = cell(row, idx, &[col]);
        if raw.is_empty() {
            return Ok(None);
        }
        parse_dcs(raw)
            .map(Some)
            .ok_or_else(|| format!("{col} '{raw}' is not a 3-digit octal DCS code"))
    };
    let (tone_mode, tx, rx, dcs) = match cell(row, idx, &["Tone"]).to_ascii_lowercase().as_str() {
        "" => ("none", None, None, None),
        "tone" => {
            let tx = r_tone()?.ok_or("Tone mode needs rToneFreq")?;
            ("tone", Some(tx), None, None)
        }
        "tsql" => {
            let t = c_tone()?.ok_or("TSQL mode needs cToneFreq")?;
            ("tsql", Some(t), Some(t), None)
        }
        "dtcs" => {
            let code = dtcs("DtcsCode")?.ok_or("DTCS mode needs DtcsCode")?;
            ("dcs", None, None, Some(code))
        }
        "cross" => {
            let cross = cell(row, idx, &["CrossMode"]);
            let (tx_kind, rx_kind) = cross.split_once("->").unwrap_or((cross, ""));
            let tx = if tx_kind.eq_ignore_ascii_case("tone") {
                r_tone()?
            } else {
                None
            };
            let rx = if rx_kind.eq_ignore_ascii_case("tone") {
                c_tone()?
            } else {
                None
            };
            let dcs = if tx_kind.eq_ignore_ascii_case("dtcs") {
                dtcs("DtcsCode")?
            } else if rx_kind.eq_ignore_ascii_case("dtcs") {
                dtcs("RxDtcsCode")?
            } else {
                None
            };
            if tx.is_none() && rx.is_none() && dcs.is_none() {
                return Err(format!("Cross mode '{cross}' carries no tone or DCS code"));
            }
            ("cross", tx, rx, dcs)
        }
        other => return Err(format!("unsupported Tone '{other}'")),
    };
    let name = clean_text(cell(row, idx, &["Name"]), 128);
    let comment = clean_text(cell(row, idx, &["Comment"]), 128);
    let label = if name.is_empty() {
        comment.clone()
    } else {
        name.clone()
    };
    let callsign = extract_callsigns(&name)
        .into_iter()
        .chain(extract_callsigns(&comment))
        .next();
    Ok(DirectoryChannelInput {
        freq_hz,
        bw_hz,
        mode: mode.into(),
        label,
        source_uri: Some("chirp:csv".into()),
        offset_hz,
        tone_mode: Some(tone_mode.into()),
        tx_ctcss_hz: tx,
        rx_ctcss_hz: rx,
        dcs_code: dcs,
        callsign,
        ..Default::default()
    })
}

/// CHIRP generic CSV to directory channels. Rows that fail validation are reported per row and
/// never abort the rest.
pub fn import_chirp(csv_text: &str) -> Result<ImportResult, String> {
    if csv_text.len() > MAX_IMPORT_BYTES {
        return Err(format!("csv_text exceeds {MAX_IMPORT_BYTES} bytes"));
    }
    let rows = parse_csv_capped(csv_text, MAX_IMPORT_RECORDS + 1)?;
    let Some((header, body)) = rows.split_first() else {
        return Err("csv_text is empty".into());
    };
    let idx = header_index(header);
    if !idx.contains_key("frequency") {
        return Err("CHIRP CSV header must include a Frequency column".into());
    }
    let mut out = ImportResult::default();
    for (i, row) in body.iter().enumerate() {
        let line = i + 2;
        match chirp_row(row, &idx) {
            Ok(ch) => out.accept(line, ch),
            Err(e) => out.reject(line, e),
        }
    }
    Ok(out)
}

fn json_scalar(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(if *b { "Yes" } else { "No" }.to_string()),
        _ => None,
    }
}

fn rb_get<'a>(rec: &'a BTreeMap<String, String>, names: &[&str]) -> &'a str {
    names
        .iter()
        .find_map(|n| rec.get(&n.to_ascii_lowercase()))
        .map_or("", |s| s.trim())
}

fn rb_coord(raw: &str, name: &str) -> Result<Option<f64>, String> {
    if raw.is_empty() {
        return Ok(None);
    }
    let v: f64 = raw
        .parse()
        .map_err(|_| format!("{name} '{raw}' is not a number"))?;
    if !v.is_finite() {
        return Err(format!("{name} '{raw}' is not finite"));
    }
    Ok(Some(v))
}

/// One RepeaterBook record (keys lowercased). `Ok(None)` means deliberately skipped.
fn rb_record(rec: &BTreeMap<String, String>) -> Result<Option<DirectoryChannelInput>, String> {
    let analog = rb_get(rec, &["FM Analog", "Analog"]);
    if analog.eq_ignore_ascii_case("no") {
        return Ok(None);
    }
    let status = rb_get(rec, &["Operational Status", "Status"]);
    if status.to_ascii_lowercase().contains("off") {
        return Ok(None);
    }
    let freq_hz = parse_mhz(rb_get(rec, &["Frequency", "Output Freq", "Output"]))
        .map_err(|e| format!("Frequency: {e}"))?;
    let input = rb_get(rec, &["Input Freq", "Input", "Input Frequency"]);
    let offset_hz = if input.is_empty() {
        let off = rb_get(rec, &["Offset"]);
        if off.is_empty() {
            None
        } else {
            let neg = off.starts_with('-');
            let mag = parse_mhz(off.trim_start_matches(['-', '+']))
                .map_err(|e| format!("Offset: {e}"))?;
            Some(if neg { -mag } else { mag })
        }
    } else {
        Some(parse_mhz(input).map_err(|e| format!("Input Freq: {e}"))? - freq_hz)
    };
    let pl_raw = rb_get(rec, &["PL", "Uplink Tone", "Tone", "CTCSS"]);
    let tsq_raw = rb_get(rec, &["TSQ", "Downlink Tone", "CTCSS Rx"]);
    let pl_dcs = (pl_raw.to_ascii_uppercase().starts_with('D')
        || pl_raw.to_ascii_uppercase().ends_with("DCS"))
    .then(|| parse_dcs(pl_raw.to_ascii_uppercase().trim_end_matches("DCS")))
    .flatten();
    let csq =
        |s: &str| s.is_empty() || s.eq_ignore_ascii_case("csq") || s.eq_ignore_ascii_case("none");
    let (tone_mode, tx, rx, dcs) = if let Some(code) = pl_dcs {
        ("dcs", None, None, Some(code))
    } else {
        let tx = if csq(pl_raw) {
            None
        } else {
            parse_tone(pl_raw).map_err(|e| format!("PL: {e}"))?
        };
        let rx = if csq(tsq_raw) {
            None
        } else {
            parse_tone(tsq_raw).map_err(|e| format!("TSQ: {e}"))?
        };
        match (tx, rx) {
            (None, None) => ("none", None, None, None),
            (Some(t), None) => ("tone", Some(t), None, None),
            (Some(t), Some(r)) if is_split_pl(Some(t), Some(r)) => {
                ("cross", Some(t), Some(r), None)
            }
            (Some(t), Some(r)) => ("tsql", Some(t), Some(r), None),
            (None, Some(r)) => ("cross", None, Some(r), None),
        }
    };
    let lat = rb_coord(rb_get(rec, &["Lat", "Latitude"]), "Lat")?;
    let lon = rb_coord(rb_get(rec, &["Long", "Lon", "Longitude"]), "Long")?;
    let (lat, lon) = match (lat, lon) {
        (Some(a), Some(b)) if a == 0.0 && b == 0.0 => (None, None),
        other => other,
    };
    crate::storage::validate_lat_lon(lat, lon).map_err(|e| e.to_string())?;
    let callsign = sanitize_callsign(rb_get(rec, &["Callsign", "Call"]));
    let place = [
        rb_get(rec, &["Nearest City", "City", "Location"]),
        rb_get(rec, &["Landmark"]),
    ]
    .into_iter()
    .find(|s| !s.is_empty())
    .unwrap_or("");
    let label = clean_text(
        &[callsign.as_deref().unwrap_or(""), place]
            .iter()
            .filter(|s| !s.is_empty())
            .copied()
            .collect::<Vec<_>>()
            .join(" "),
        128,
    );
    let narrow = rb_get(rec, &["FM Bandwidth", "Bandwidth"]);
    let bw_hz = if narrow.contains("12.5") || narrow.eq_ignore_ascii_case("narrow") {
        12_500
    } else {
        25_000
    };
    let sponsor = rec
        .contains_key("sponsor")
        .then(|| clean_text(rb_get(rec, &["Sponsor"]), 128));
    let rb_id = [rb_get(rec, &["State ID"]), rb_get(rec, &["Rptr ID"])];
    let source_uri = if rb_id.iter().all(|s| !s.is_empty()) {
        format!(
            "repeaterbook:{}-{}",
            clean_text(rb_id[0], 16),
            clean_text(rb_id[1], 16)
        )
    } else {
        "repeaterbook".to_string()
    };
    Ok(Some(DirectoryChannelInput {
        freq_hz,
        bw_hz,
        mode: "nfm".into(),
        label,
        source_uri: Some(source_uri),
        lat,
        lon,
        offset_hz,
        tone_mode: Some(tone_mode.into()),
        tx_ctcss_hz: tx,
        rx_ctcss_hz: rx,
        dcs_code: dcs,
        callsign,
        sponsor,
    }))
}

fn import_rb_maps(
    records: impl Iterator<Item = (usize, BTreeMap<String, String>)>,
) -> ImportResult {
    let mut out = ImportResult::default();
    for (row, rec) in records {
        match rb_record(&rec) {
            Ok(Some(ch)) => out.accept(row, ch),
            Ok(None) => out.skip(row, "off-air or digital-only (no FM analog)"),
            Err(e) => out.reject(row, e),
        }
    }
    out
}

/// RepeaterBook API records: a bare array or `{ "results": [...] }`.
pub fn import_repeaterbook_json(value: &Value) -> Result<ImportResult, String> {
    let records = match value {
        Value::Array(a) => a,
        Value::Object(o) => o
            .get("results")
            .and_then(Value::as_array)
            .ok_or("RepeaterBook JSON must be an array or an object with a results array")?,
        _ => {
            return Err(
                "RepeaterBook JSON must be an array or an object with a results array".into(),
            );
        }
    };
    if records.len() > MAX_IMPORT_RECORDS {
        return Err(format!(
            "at most {MAX_IMPORT_RECORDS} RepeaterBook records per import"
        ));
    }
    let mut maps = Vec::with_capacity(records.len());
    let mut bad = Vec::new();
    for (i, rec) in records.iter().enumerate() {
        match rec.as_object() {
            Some(o) => maps.push((
                i + 1,
                o.iter()
                    .filter_map(|(k, v)| json_scalar(v).map(|s| (k.trim().to_ascii_lowercase(), s)))
                    .collect(),
            )),
            None => bad.push(i + 1),
        }
    }
    let mut out = import_rb_maps(maps.into_iter());
    for row in bad {
        out.reject(row, "record is not a JSON object");
    }
    out.rejected.sort_by_key(|r| r.row);
    Ok(out)
}

pub fn import_repeaterbook_csv(csv_text: &str) -> Result<ImportResult, String> {
    if csv_text.len() > MAX_IMPORT_BYTES {
        return Err(format!("csv_text exceeds {MAX_IMPORT_BYTES} bytes"));
    }
    let rows = parse_csv_capped(csv_text, MAX_IMPORT_RECORDS + 1)?;
    let Some((header, body)) = rows.split_first() else {
        return Err("csv_text is empty".into());
    };
    let keys: Vec<String> = header
        .iter()
        .map(|h| h.trim().to_ascii_lowercase())
        .collect();
    if !keys
        .iter()
        .any(|k| matches!(k.as_str(), "frequency" | "output freq" | "output"))
    {
        return Err("RepeaterBook CSV header must include Frequency (or Output Freq)".into());
    }
    Ok(import_rb_maps(body.iter().enumerate().map(|(i, row)| {
        (
            i + 2,
            keys.iter()
                .cloned()
                .zip(row.iter().cloned())
                .collect::<BTreeMap<_, _>>(),
        )
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn channel(freq_hz: i64, mode: &str) -> DirectoryChannel {
        DirectoryChannel {
            id: 1,
            profile_name: "ham:phx_2m".into(),
            freq_hz,
            bw_hz: 25_000,
            mode: mode.into(),
            label: "W7ARA Repeater".into(),
            source_uri: None,
            updated_by: "t".into(),
            verified_at: None,
            last_heard_snr_db: None,
            lat: None,
            lon: None,
            maidenhead: None,
            offset_hz: None,
            tone_mode: "none".into(),
            tx_ctcss_hz: None,
            rx_ctcss_hz: None,
            dcs_code: None,
            callsign: String::new(),
            sponsor: String::new(),
        }
    }

    #[test]
    fn callsigns_are_validated_and_uppercased() {
        for ok in [
            "W7ARA", "w7ara", "KD7ABC", "N7X", "2E0ABC", "VE3ABC", "AA7A", "WRAB123", "KAE1234",
            "W7ARA/R",
        ] {
            assert!(sanitize_callsign(ok).is_some(), "{ok}");
        }
        assert_eq!(sanitize_callsign(" w7ara/m ").as_deref(), Some("W7ARA"));
        for ok in ["W7ARA/P", "W7ARA/7", "W7ARA/KT", "K7ABC/QRP1"] {
            assert!(sanitize_callsign(ok).is_some(), "{ok}");
        }
        for bad in [
            "",
            "W7",
            "REPEATER",
            "1234567",
            "W7ARA;DROP",
            "W7ARA/; DROP TABLE",
            "W7ARA/",
            "W7ARA/ROVER",
            "W7ARA/R/M",
            "W7ARA/-",
            "VE3/W7ARA",
            "IGNORE",
            "W77",
            "ABCDEFGH1",
            "73",
        ] {
            assert!(sanitize_callsign(bad).is_none(), "{bad}");
        }
        assert_eq!(
            extract_callsigns("W7ARA Repeater / ctl K7ABC, w7ara again"),
            vec!["W7ARA".to_string(), "K7ABC".to_string()]
        );
    }

    #[test]
    fn compound_callsigns_resolve_prefix_suffix_and_both() {
        for (raw, full, base) in [
            ("VE3/W7ARA", "VE3/W7ARA", "W7ARA"),
            ("dl/k1abc", "DL/K1ABC", "K1ABC"),
            ("G/W7ARA", "G/W7ARA", "W7ARA"),
            ("VP2E/W1AW", "VP2E/W1AW", "W1AW"),
            ("VP2M/W1AW", "VP2M/W1AW", "W1AW"),
            ("VE3/W7ARA/P", "VE3/W7ARA/P", "W7ARA"),
            ("W7ARA/P", "W7ARA/P", "W7ARA"),
            ("W7ARA/QRP", "W7ARA/QRP", "W7ARA"),
            ("W7ARA/7", "W7ARA/7", "W7ARA"),
            (" w7ara ", "W7ARA", "W7ARA"),
            ("VP2E/KD7ABCD/QRP", "VP2E/KD7ABCD/QRP", "KD7ABCD"),
        ] {
            assert_eq!(
                compound_callsign(raw),
                Some((full.to_string(), base.to_string())),
                "{raw}"
            );
        }
        for bad in [
            "",
            "/W7ARA",
            "W7ARA/",
            "VE3//W7ARA",
            "W7ARA/P/M",
            "VE3/W7ARA/P/M",
            "W7ARA/ROVER",
            "LONGPFX/W7ARA",
            "VE3/W7ARA;DROP",
            "VE3/REPEATER",
            "VP2E/KD7ABCD/QRPXX",
            "DM33",
        ] {
            assert!(compound_callsign(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn clean_text_caps_utf8_bytes_on_char_boundaries() {
        let ja = "東京".repeat(40);
        let out = clean_text(&ja, 128);
        assert!(out.len() <= 128, "{}", out.len());
        assert_eq!(out.len(), 126, "42 three-byte chars");
        assert!(ja.starts_with(&out));
        assert_eq!(clean_text("  a\tb\u{7}c  ", 128), "a b c");
        assert_eq!(clean_text("ab cd", 3), "ab");
        let label = clean_text(&"é".repeat(200), 128);
        assert!(
            DirectoryChannelInput {
                freq_hz: 146_520_000,
                bw_hz: 25_000,
                mode: "nfm".into(),
                label,
                ..Default::default()
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn chirp_duplex_never_enables_out_of_band_or_overflowing_tx() {
        assert_eq!(
            chirp_duplex(146_940_000, Some(-600_000)),
            ("-", "0.600000".into())
        );
        assert_eq!(
            chirp_duplex(146_340_000, Some(600_000)),
            ("+", "0.600000".into())
        );
        assert_eq!(chirp_duplex(146_520_000, Some(0)), ("", "0.000000".into()));
        assert_eq!(chirp_duplex(146_520_000, None), ("", "0.000000".into()));
        assert_eq!(
            chirp_duplex(146_520_000, Some(446_000_000 - 146_520_000)),
            ("split", "446.000000".into())
        );
        for (rx, off) in [
            (147_900_000, 5_000_000),
            (146_520_000, 500_000_000),
            (146_520_000, i64::MAX),
            (146_520_000, i64::MIN),
            (118_700_000, 600_000),
            (147_500_000, 1_000_000),
        ] {
            assert_eq!(
                chirp_duplex(rx, Some(off)),
                ("off", "0.000000".into()),
                "{rx} {off}"
            );
        }
    }

    #[test]
    fn split_pl_exports_as_cross_and_round_trips() {
        let mut split = channel(146_940_000, "nfm");
        split.offset_hz = Some(-600_000);
        split.tone_mode = "tsql".into();
        split.tx_ctcss_hz = Some(162.2);
        split.rx_ctcss_hz = Some(100.0);
        let mut same = channel(147_000_000, "nfm");
        same.offset_hz = Some(600_000);
        same.tone_mode = "tsql".into();
        same.tx_ctcss_hz = Some(100.0);
        same.rx_ctcss_hz = Some(100.0);
        let mut cross = split.clone();
        cross.freq_hz = 147_120_000;
        cross.tone_mode = "cross".into();
        let csv = chirp_csv(&[split, same, cross]);
        let rows = parse_csv(&csv).unwrap();
        for r in [&rows[1], &rows[3]] {
            assert_eq!(
                (r[5].as_str(), r[6].as_str(), r[7].as_str(), r[11].as_str()),
                ("Cross", "162.2", "100.0", "Tone->Tone"),
                "{r:?}"
            );
        }
        assert_eq!(
            (rows[2][5].as_str(), rows[2][7].as_str()),
            ("TSQL", "100.0")
        );
        let back = import_chirp(&csv).unwrap();
        assert!(back.rejected.is_empty(), "{:?}", back.rejected);
        let c = &back.channels[0];
        assert_eq!(
            (c.tone_mode.as_deref(), c.tx_ctcss_hz, c.rx_ctcss_hz),
            (Some("cross"), Some(162.2), Some(100.0))
        );
        let n = c.clone().normalize().unwrap();
        assert_eq!((n.tx_ctcss_hz, n.rx_ctcss_hz), (Some(162.2), Some(100.0)));
        assert_eq!(back.channels[1].tone_mode.as_deref(), Some("tsql"));

        let rb = import_repeaterbook_json(&json!([
            { "Frequency": "146.94000", "Input Freq": "146.34000", "PL": "162.2", "TSQ": "100.0" },
            { "Frequency": "147.00000", "Input Freq": "147.60000", "PL": "100.0", "TSQ": "100.0" }
        ]))
        .unwrap();
        assert_eq!(
            rb.channels
                .iter()
                .map(|c| (c.tone_mode.as_deref(), c.tx_ctcss_hz, c.rx_ctcss_hz))
                .collect::<Vec<_>>(),
            vec![
                (Some("cross"), Some(162.2), Some(100.0)),
                (Some("tsql"), Some(100.0), Some(100.0))
            ]
        );
    }

    #[test]
    fn csv_imports_cap_data_rows() {
        let mut chirp = String::from("Location,Name,Frequency\n");
        let mut rb = String::from("Frequency,Callsign\n");
        for _ in 0..MAX_IMPORT_RECORDS {
            chirp.push_str("0,x,abc\n");
            rb.push_str("abc,x\n");
        }
        let at_cap = import_chirp(&chirp).unwrap();
        assert_eq!(at_cap.rejected.len(), MAX_IMPORT_RECORDS);
        assert_eq!(
            import_repeaterbook_csv(&rb).unwrap().rejected.len(),
            MAX_IMPORT_RECORDS
        );
        chirp.push_str("0,x,abc");
        rb.push_str("abc,x\n");
        assert!(import_chirp(&chirp).unwrap_err().contains("2000"));
        assert!(import_repeaterbook_csv(&rb).unwrap_err().contains("2000"));
        let flood = format!("Frequency\n{}", "x\n".repeat(400_000));
        assert!(flood.len() <= MAX_IMPORT_BYTES);
        assert!(import_chirp(&flood).is_err());
        assert!(import_repeaterbook_csv(&flood).is_err());
    }

    #[test]
    fn mhz_and_dcs_parsing() {
        assert_eq!(parse_mhz("146.940000").unwrap(), 146_940_000);
        assert_eq!(parse_mhz("146.94").unwrap(), 146_940_000);
        assert_eq!(parse_mhz("0.600000").unwrap(), 600_000);
        assert_eq!(parse_mhz("462.5625").unwrap(), 462_562_500);
        assert!(parse_mhz("1e9").is_err());
        assert!(parse_mhz("abc").is_err());
        assert_eq!(format_mhz(146_940_000), "146.940000");
        assert_eq!(format_mhz(-600_000), "-0.600000");
        assert_eq!(parse_dcs("023"), Some(23));
        assert_eq!(parse_dcs("D754N"), Some(754));
        assert_eq!(parse_dcs("088"), None);
        assert_eq!(format_dcs(23), "023");
        assert!(valid_dcs(754) && !valid_dcs(780) && !valid_dcs(-1));
    }

    #[test]
    fn csv_reader_handles_quotes_crlf_and_embedded_newlines() {
        let rows =
            parse_csv("a,b,c\r\n\"x,1\",\"say \"\"hi\"\"\",\"two\nlines\"\r\n\r\n,,\n").unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[1], vec!["x,1", "say \"hi\"", "two\nlines"]);
        assert_eq!(rows[2], vec!["", "", ""]);
        assert!(parse_csv("\"open").is_err());
        assert_eq!(
            parse_csv("\u{feff}h\nv").unwrap(),
            vec![vec!["h"], vec!["v"]]
        );
    }

    #[test]
    fn formula_injection_is_neutralized() {
        for evil in [
            "=HYPERLINK(\"http://x\")",
            "+1+1",
            "-2+3",
            "@SUM(A1)",
            "\t=1",
            "\r=1",
            "  =cmd|' /C calc'!A0",
        ] {
            let g = guard_formula(evil);
            assert!(g.starts_with('\''), "{evil:?} -> {g:?}");
            assert!(!g.contains(['\t', '\r', '\n']), "{g:?}");
        }
        assert_eq!(guard_formula("W7ARA Repeater"), "W7ARA Repeater");
        assert_eq!(csv_field("a,\"b\""), "\"a,\"\"b\"\"\"");
    }

    #[test]
    fn chirp_modes_cover_hf_sideband_cw_and_weak_signal() {
        for (mode, want) in [
            ("usb", "USB"),
            ("lsb", "LSB"),
            ("cw", "CW"),
            ("ft8", "USB"),
            ("ft4", "USB"),
            ("wspr", "USB"),
        ] {
            assert_eq!(chirp_mode(mode, 2_800), Some(want), "{mode}");
        }
        assert_eq!(chirp_mode("raw_iq", 250_000), None);
    }

    #[test]
    fn chirp_export_maps_duplex_tone_mode_and_guards_text() {
        let mut w7ara = channel(146_940_000, "nfm");
        w7ara.offset_hz = Some(-600_000);
        w7ara.tone_mode = "tone".into();
        w7ara.tx_ctcss_hz = Some(162.2);
        w7ara.callsign = "W7ARA".into();
        w7ara.sponsor = "Arizona Repeater Association".into();
        let mut uhf = channel(449_500_000, "nfm");
        uhf.bw_hz = 12_500;
        uhf.offset_hz = Some(-5_000_000);
        uhf.tone_mode = "dcs".into();
        uhf.dcs_code = Some(23);
        uhf.label = "=cmd|' /C calc'!A0".into();
        let mut tsql = channel(147_300_000, "nfm");
        tsql.offset_hz = Some(600_000);
        tsql.tone_mode = "tsql".into();
        tsql.tx_ctcss_hz = Some(100.0);
        tsql.rx_ctcss_hz = Some(100.0);
        tsql.label = "@evil".into();
        let mut air = channel(118_700_000, "am");
        air.label = "KPHX Tower".into();
        let adsb = channel(1_090_000_000, "raw_adsb");
        let mut fm = channel(97_900_000, "wfm_mpx");
        fm.bw_hz = 200_000;
        let csv = chirp_csv(&[w7ara, uhf, tsql, air, adsb, fm]);
        let rows = parse_csv(&csv).unwrap();
        assert_eq!(rows[0], CHIRP_HEADER.map(String::from).to_vec());
        assert_eq!(rows.len(), 6, "raw_adsb row skipped: {csv}");
        assert!(csv.ends_with("\r\n"));
        let r = &rows[1];
        assert_eq!(
            &r[..13],
            &[
                "0",
                "W7ARA",
                "146.940000",
                "-",
                "0.600000",
                "Tone",
                "162.2",
                "162.2",
                "023",
                "NN",
                "023",
                "Tone->Tone",
                "FM"
            ]
        );
        assert_eq!(
            r[16],
            "W7ARA Repeater / Arizona Repeater Association / W7ARA"
        );
        let r = &rows[2];
        assert_eq!(
            (
                r[3].as_str(),
                r[4].as_str(),
                r[5].as_str(),
                r[8].as_str(),
                r[12].as_str()
            ),
            ("-", "5.000000", "DTCS", "023", "NFM")
        );
        assert!(r[1].starts_with('\'') && r[16].starts_with('\''), "{r:?}");
        let r = &rows[3];
        assert_eq!(
            (r[3].as_str(), r[5].as_str(), r[6].as_str(), r[7].as_str()),
            ("+", "TSQL", "100.0", "100.0")
        );
        assert!(r[1].starts_with("'@"));
        let r = &rows[4];
        assert_eq!(
            (r[3].as_str(), r[12].as_str(), r[5].as_str()),
            ("off", "AM", "")
        );
        assert_eq!(rows[5][12], "WFM");
        for row in &rows[1..] {
            for (i, f) in row.iter().enumerate() {
                if matches!(i, 1 | 16) {
                    assert!(!f.starts_with(['=', '+', '-', '@', '\t', '\r']), "{f:?}");
                }
            }
        }
    }

    #[test]
    fn chirp_round_trip_and_per_row_rejections() {
        let mut w7ara = channel(146_940_000, "nfm");
        w7ara.offset_hz = Some(-600_000);
        w7ara.tone_mode = "tone".into();
        w7ara.tx_ctcss_hz = Some(162.2);
        w7ara.callsign = "W7ARA".into();
        let mut cross = channel(445_000_000, "nfm");
        cross.bw_hz = 12_500;
        cross.offset_hz = Some(-5_000_000);
        cross.tone_mode = "cross".into();
        cross.tx_ctcss_hz = Some(100.0);
        cross.dcs_code = Some(754);
        cross.label = "Cross".into();
        let mut split = channel(146_520_000, "nfm");
        split.offset_hz = Some(446_000_000 - 146_520_000);
        split.label = "xband".into();
        let csv = chirp_csv(&[w7ara, cross, split]);
        let imported = import_chirp(&csv).unwrap();
        assert!(imported.rejected.is_empty(), "{:?}", imported.rejected);
        let c = &imported.channels;
        assert_eq!(c.len(), 3);
        assert_eq!(
            (
                c[0].freq_hz,
                c[0].offset_hz,
                c[0].tone_mode.as_deref(),
                c[0].tx_ctcss_hz
            ),
            (146_940_000, Some(-600_000), Some("tone"), Some(162.2))
        );
        assert_eq!(c[0].callsign.as_deref(), Some("W7ARA"));
        assert_eq!((c[0].mode.as_str(), c[0].bw_hz), ("nfm", 25_000));
        assert_eq!(
            (
                c[1].tone_mode.as_deref(),
                c[1].tx_ctcss_hz,
                c[1].dcs_code,
                c[1].bw_hz
            ),
            (Some("cross"), Some(100.0), Some(754), 12_500)
        );
        assert_eq!(c[2].offset_hz, Some(446_000_000 - 146_520_000));

        let bad = "Location,Name,Frequency,Duplex,Offset,Tone,rToneFreq,cToneFreq,DtcsCode,Mode\n\
                   0,ok,146.520000,,0.000000,,88.5,88.5,023,FM\n\
                   1,dmr,446.000000,,,,,,,DMR\n\
                   2,badtone,146.520000,,,Tone,999.0,88.5,023,NFM\n\
                   3,badfreq,abc,,,,,,,FM\n\
                   4,baddcs,146.700000,,,DTCS,88.5,88.5,089,FM\n\
                   5,dup,146.520000,,,,,,,FM\n\
                   6,=evil(),146.460000,+,0.600000,TSQL,88.5,123.0,023,FM\n";
        let r = import_chirp(bad).unwrap();
        assert_eq!(r.channels.len(), 2);
        let rows: Vec<usize> = r.rejected.iter().map(|x| x.row).collect();
        assert_eq!(rows, vec![3, 4, 5, 6, 7]);
        assert!(r.rejected[0].error.contains("DMR"));
        let evil = &r.channels[1];
        assert_eq!(
            (evil.tx_ctcss_hz, evil.rx_ctcss_hz, evil.offset_hz),
            (Some(123.0), Some(123.0), Some(600_000))
        );
        let again = chirp_csv(&[DirectoryChannel {
            label: evil.label.clone(),
            ..channel(146_460_000, "nfm")
        }]);
        assert!(again.contains("'=evil()"), "{again}");
        assert!(import_chirp("Name,Mode\nx,FM\n").is_err());
    }

    #[test]
    fn repeaterbook_json_and_csv_imports() {
        let json = json!({ "count": 4, "results": [
            { "State ID": "04", "Rptr ID": "7", "Frequency": "146.94000", "Input Freq": "146.34000", "PL": "162.2",
              "TSQ": "", "Callsign": "W7ARA", "Nearest City": "Phoenix", "Landmark": "South Mountain",
              "Lat": "33.3336", "Long": "-112.0628", "FM Analog": "Yes", "Operational Status": "On-air",
              "Sponsor": "Arizona Repeater Association" },
            { "Frequency": "449.42500", "Input Freq": "444.42500", "PL": "100.0", "TSQ": "100.0", "Callsign": "k7abc",
              "Lat": 33.5, "Long": -112.1, "FM Analog": "Yes", "FM Bandwidth": "12.5 kHz" },
            { "Frequency": "145.29000", "Input Freq": "144.69000", "PL": "D023", "Callsign": "N7DCS", "Lat": "", "Long": "" },
            { "Frequency": "440.00000", "FM Analog": "No", "Callsign": "DMR1" },
            { "Frequency": "147.00000", "Lat": "95.0", "Long": "-112.0" },
            "not an object"
        ]});
        let r = import_repeaterbook_json(&json).unwrap();
        assert_eq!(r.channels.len(), 3, "{r:?}");
        let w = &r.channels[0];
        assert_eq!(
            (
                w.freq_hz,
                w.offset_hz,
                w.tone_mode.as_deref(),
                w.tx_ctcss_hz
            ),
            (146_940_000, Some(-600_000), Some("tone"), Some(162.2))
        );
        assert_eq!(
            (w.callsign.as_deref(), w.sponsor.as_deref()),
            (Some("W7ARA"), Some("Arizona Repeater Association"))
        );
        assert_eq!((w.lat, w.lon), (Some(33.3336), Some(-112.0628)));
        assert_eq!(w.label, "W7ARA Phoenix");
        assert_eq!(w.source_uri.as_deref(), Some("repeaterbook:04-7"));
        let k = &r.channels[1];
        assert_eq!(
            (k.tone_mode.as_deref(), k.rx_ctcss_hz, k.bw_hz, k.offset_hz),
            (Some("tsql"), Some(100.0), 12_500, Some(-5_000_000))
        );
        assert_eq!(k.callsign.as_deref(), Some("K7ABC"));
        assert_eq!(
            (r.channels[2].tone_mode.as_deref(), r.channels[2].dcs_code),
            (Some("dcs"), Some(23))
        );
        assert_eq!(r.skipped.len(), 1);
        assert_eq!(
            r.rejected.iter().map(|x| x.row).collect::<Vec<_>>(),
            vec![5, 6]
        );
        assert!(import_repeaterbook_json(&json!("nope")).is_err());

        let csv = "Output Freq,Input Freq,Uplink Tone,Downlink Tone,Call,Location,Latitude,Longitude\n\
                   146.940,146.340,162.2,,W7ARA,Phoenix,33.3336,-112.0628\n\
                   147.000,147.600,abc,,K7XYZ,Mesa,,\n";
        let r = import_repeaterbook_csv(csv).unwrap();
        assert_eq!(r.channels.len(), 1);
        assert_eq!(r.channels[0].offset_hz, Some(-600_000));
        assert_eq!(r.rejected[0].row, 3);
        assert!(import_repeaterbook_csv("Callsign\nW7ARA\n").is_err());
    }
}
