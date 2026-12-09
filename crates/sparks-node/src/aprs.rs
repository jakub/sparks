use std::collections::HashMap;

use serde::Serialize;

pub const APRS_DEDUP_WINDOW_MS: i64 = 10_000;
const MAX_COMMENT_CHARS: usize = 200;
const MAX_RAW_CHARS: usize = 512;
const MAX_NAME_CHARS: usize = 9;
const MAX_PATH_HOPS: usize = 8;
const MAX_DEDUP_ENTRIES: usize = 4_096;
const MPH_TO_KT: f64 = 0.868_976;
const M_TO_FT: f64 = 3.280_84;
const MOBILE_SYMBOLS: &[u8] = b">kuvj'^sb<[O";

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct AprsWeather {
    pub temp_c: Option<f64>,
    pub wind_deg: Option<f64>,
    pub wind_kt: Option<f64>,
    pub gust_kt: Option<f64>,
    pub humidity_pct: Option<f64>,
    pub pressure_hpa: Option<f64>,
    pub rain_1h_mm: Option<f64>,
}

impl AprsWeather {
    fn is_empty(&self) -> bool {
        self == &Self::default()
    }
}

/// One decoded TNC2 monitor line. Every string is control-stripped and length-bounded; all of it
/// is untrusted over-the-air content.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct AprsPacket {
    pub source: String,
    pub destination: String,
    pub path: Vec<String>,
    pub used_hops: Vec<String>,
    pub packet_type: &'static str,
    pub station_kind: &'static str,
    pub lat: Option<f64>,
    pub lon: Option<f64>,
    pub alt_ft: Option<f64>,
    pub course_deg: Option<f64>,
    pub speed_kt: Option<f64>,
    pub symbol_table: Option<char>,
    pub symbol_code: Option<char>,
    pub comment: String,
    pub weather: Option<AprsWeather>,
    pub raw_tnc2: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub addressee: Option<String>,
    #[serde(skip)]
    pub info: String,
}

pub fn sanitize(text: &str, max: usize) -> String {
    let clean: String = text.chars().filter(|c| !c.is_control()).collect();
    let clean = clean.trim();
    match clean.char_indices().nth(max) {
        Some((i, _)) => clean[..i].trim_end().to_string(),
        None => clean.to_string(),
    }
}

fn sanitize_bytes(bytes: &[u8], max: usize) -> String {
    sanitize(&String::from_utf8_lossy(bytes), max)
}

/// Direwolf prints unprintable info bytes as `<0xNN>`; Mic-E needs them back.
fn unescape_direwolf(info: &str) -> Vec<u8> {
    let bytes = info.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'<'
            && bytes.len() >= i + 6
            && &bytes[i + 1..i + 3] == b"0x"
            && bytes[i + 5] == b'>'
            && let Some(v) = std::str::from_utf8(&bytes[i + 3..i + 5])
                .ok()
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        {
            out.push(v);
            i += 6;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

/// A station address as Core's `aprs::station_id` accepts it: 1-9 alphanumerics, then an
/// optional `-SSID` of 1-2 alphanumerics, uppercased.
fn callsign(token: &str) -> Option<String> {
    let t = token.to_ascii_uppercase();
    let (call, ssid) = match t.split_once('-') {
        Some((c, s)) => (c, Some(s)),
        None => (t.as_str(), None),
    };
    let alnum = |s: &str| s.bytes().all(|b| b.is_ascii_alphanumeric());
    let ok = (1..=MAX_NAME_CHARS).contains(&call.len())
        && alnum(call)
        && ssid.is_none_or(|s| (1..=2).contains(&s.len()) && alnum(s));
    ok.then_some(t)
}

/// Drops direwolf's `[0.4] ` / `[0L] ` channel and level prefix.
fn strip_channel_prefix(line: &str) -> &str {
    if let Some(rest) = line.strip_prefix('[')
        && let Some(end) = rest.find(']')
        && end <= 8
    {
        return rest[end + 1..].trim_start();
    }
    line
}

struct Position<'a> {
    lat: f64,
    lon: f64,
    symbol_table: u8,
    symbol_code: u8,
    course_deg: Option<f64>,
    speed_kt: Option<f64>,
    alt_ft: Option<f64>,
    compressed: bool,
    weather: AprsWeather,
    rest: &'a [u8],
}

/// Unsigned decimal digits only.
fn digits(bytes: &[u8]) -> Option<f64> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

/// `MM.mm` minutes. Trailing spaces are APRS position ambiguity and read as zeros.
fn minutes(bytes: &[u8]) -> Option<f64> {
    if bytes.len() != 5 || bytes[2] != b'.' {
        return None;
    }
    let mut text = String::with_capacity(5);
    for (i, &b) in bytes.iter().enumerate() {
        match b {
            b'.' if i == 2 => text.push('.'),
            b'0'..=b'9' => text.push(char::from(b)),
            b' ' => text.push('0'),
            _ => return None,
        }
    }
    text.parse().ok().filter(|m: &f64| (0.0..60.0).contains(m))
}

fn uncompressed_position(p: &[u8]) -> Option<Position<'_>> {
    if p.len() < 19 {
        return None;
    }
    let lat_deg = digits(&p[0..2])?;
    let lat_min = minutes(&p[2..7])?;
    let lon_deg = digits(&p[9..12])?;
    let lon_min = minutes(&p[12..17])?;
    let lat = match p[7] {
        b'N' | b'n' => 1.0,
        b'S' | b's' => -1.0,
        _ => return None,
    } * (lat_deg + lat_min / 60.0);
    let lon = match p[17] {
        b'E' | b'e' => 1.0,
        b'W' | b'w' => -1.0,
        _ => return None,
    } * (lon_deg + lon_min / 60.0);
    let symbol_code = p[18];
    let mut rest = &p[19..];
    let (mut course_deg, mut speed_kt) = (None, None);
    if symbol_code != b'_'
        && rest.len() >= 7
        && rest[3] == b'/'
        && rest[..3].iter().all(u8::is_ascii_digit)
        && rest[4..7].iter().all(u8::is_ascii_digit)
    {
        course_deg = digits(&rest[..3]).filter(|c| (1.0..=360.0).contains(c));
        speed_kt = digits(&rest[4..7]);
        rest = &rest[7..];
    }
    Some(Position {
        lat,
        lon,
        symbol_table: p[8],
        symbol_code,
        course_deg,
        speed_kt,
        alt_ft: None,
        compressed: false,
        weather: AprsWeather::default(),
        rest,
    })
}

fn base91(bytes: &[u8]) -> Option<f64> {
    bytes.iter().try_fold(0.0, |acc, &b| {
        (33..=123)
            .contains(&b)
            .then(|| acc * 91.0 + f64::from(b - 33))
    })
}

fn compressed_position(p: &[u8]) -> Option<Position<'_>> {
    if p.len() < 13 || !matches!(p[0], b'/' | b'\\' | b'A'..=b'Z' | b'a'..=b'j') {
        return None;
    }
    let lat = 90.0 - base91(&p[1..5])? / 380_926.0;
    let lon = -180.0 + base91(&p[5..9])? / 190_463.0;
    let (c, s, t) = (p[10], p[11], p[12]);
    let (mut course_deg, mut speed_kt, mut alt_ft) = (None, None, None);
    let mut weather = AprsWeather::default();
    if c != b' ' && (33..=123).contains(&c) && (33..=123).contains(&s) && t >= 33 {
        let (cv, sv) = (i32::from(c - 33), i32::from(s - 33));
        if (t - 33) & 0x18 == 0x10 {
            alt_ft = Some(1.002f64.powi(cv * 91 + sv));
        } else if cv <= 89 {
            let deg = if cv == 0 { 360.0 } else { f64::from(cv * 4) };
            let kt = 1.08f64.powi(sv) - 1.0;
            if p[9] == b'_' {
                weather.wind_deg = Some(deg);
                weather.wind_kt = Some(kt);
            } else {
                course_deg = Some(deg);
                speed_kt = Some(kt);
            }
        }
    }
    Some(Position {
        lat,
        lon,
        symbol_table: p[0],
        symbol_code: p[9],
        course_deg,
        speed_kt,
        alt_ft,
        compressed: true,
        weather,
        rest: &p[13..],
    })
}

fn position(p: &[u8]) -> Option<Position<'_>> {
    if p.first()?.is_ascii_digit() {
        uncompressed_position(p)
    } else {
        compressed_position(p)
    }
}

fn mic_e(destination: &str, info: &[u8]) -> Option<Position<'static>> {
    let dest = destination.split('-').next()?.as_bytes();
    if dest.len() != 6 || info.len() < 9 {
        return None;
    }
    if !info[1..=6].iter().all(|b| (28..=127).contains(b)) {
        return None;
    }
    let mut digits = [0u32; 6];
    for (d, &c) in digits.iter_mut().zip(dest) {
        *d = match c {
            b'0'..=b'9' => u32::from(c - b'0'),
            b'A'..=b'J' => u32::from(c - b'A'),
            b'P'..=b'Y' => u32::from(c - b'P'),
            b'K' | b'L' | b'Z' => 0,
            _ => return None,
        };
    }
    if digits[2] * 10 + digits[3] >= 60 {
        return None;
    }
    let flag = |c: u8| matches!(c, b'P'..=b'Z');
    let lat_abs = f64::from(digits[0] * 10 + digits[1])
        + (f64::from(digits[2] * 10 + digits[3]) + f64::from(digits[4] * 10 + digits[5]) / 100.0)
            / 60.0;
    let lat = if flag(dest[3]) { lat_abs } else { -lat_abs };
    let mut d = i32::from(info[1]) - 28;
    if flag(dest[4]) {
        d += 100;
    }
    if (180..=189).contains(&d) {
        d -= 80;
    } else if (190..=199).contains(&d) {
        d -= 190;
    }
    let mut m = i32::from(info[2]) - 28;
    if m >= 60 {
        m -= 60;
    }
    let h = i32::from(info[3]) - 28;
    if !(0..=179).contains(&d) || !(0..=59).contains(&m) || !(0..=99).contains(&h) {
        return None;
    }
    let lon_abs = f64::from(d) + (f64::from(m) + f64::from(h) / 100.0) / 60.0;
    let lon = if flag(dest[5]) { -lon_abs } else { lon_abs };
    let (sp, dc, se) = (
        i32::from(info[4]) - 28,
        i32::from(info[5]) - 28,
        i32::from(info[6]) - 28,
    );
    if sp < 0 || dc < 0 || se < 0 {
        return None;
    }
    let mut speed = sp * 10 + dc / 10;
    if speed >= 800 {
        speed -= 800;
    }
    let mut course = (dc % 10) * 100 + se;
    if course >= 400 {
        course -= 400;
    }
    let rest = &info[9..];
    let alt_ft = [0usize, 1].iter().find_map(|&o| {
        (rest.len() >= o + 4 && rest[o + 3] == b'}')
            .then(|| base91(&rest[o..o + 3]))
            .flatten()
            .map(|m| (m - 10_000.0) * M_TO_FT)
    });
    Some(Position {
        lat,
        lon,
        symbol_table: info[8],
        symbol_code: info[7],
        course_deg: Some(f64::from(course)).filter(|c| (1.0..=360.0).contains(c)),
        speed_kt: Some(f64::from(speed)),
        alt_ft,
        compressed: false,
        weather: AprsWeather::default(),
        rest: &[],
    })
}

fn find_altitude(rest: &[u8]) -> Option<f64> {
    let at = rest.windows(3).position(|w| w == b"/A=")?;
    let field = rest.get(at + 3..at + 9)?;
    let value = match field.split_first() {
        Some((b'-', tail)) => -digits(tail)?,
        _ => digits(field)?,
    };
    Some(value).filter(|ft| (-1_500.0..=200_000.0).contains(ft))
}

/// One fixed-width weather reading: `Ok(None)` when the sensor is absent (all dots or all
/// spaces), `Err` when the field is not weather data at all.
fn wx_value(field: &[u8], signed: bool) -> Result<Option<f64>, ()> {
    if field.iter().all(|b| *b == b'.') || field.iter().all(|b| *b == b' ') {
        return Ok(None);
    }
    match field.split_first() {
        Some((b'-', tail)) if signed => digits(tail).map(|v| Some(-v)).ok_or(()),
        _ => digits(field).map(Some).ok_or(()),
    }
}

/// Parses APRS weather fields (`c s g t r p P h b`, plus a leading `ddd/sss` wind) and returns
/// the readings with what follows them.
fn weather_fields(mut p: &[u8], leading_wind: bool, mut wx: AprsWeather) -> (AprsWeather, &[u8]) {
    if leading_wind
        && p.len() >= 7
        && p[3] == b'/'
        && let (Ok(dir), Ok(speed)) = (wx_value(&p[..3], false), wx_value(&p[4..7], false))
    {
        wx.wind_deg = dir.filter(|d| (0.0..=360.0).contains(d));
        wx.wind_kt = speed.map(|v| v * MPH_TO_KT);
        p = &p[7..];
    }
    while let Some(&key) = p.first() {
        let width = match key {
            b'c' | b's' | b'g' | b't' | b'r' | b'p' | b'P' | b'L' | b'l' | b'#' => 3,
            b'h' => 2,
            b'b' => 5,
            _ => break,
        };
        let Some(field) = p.get(1..=width) else { break };
        let Ok(v) = wx_value(field, key == b't') else {
            break;
        };
        match key {
            b'c' => wx.wind_deg = v.filter(|d| (0.0..=360.0).contains(d)),
            b's' => wx.wind_kt = v.map(|mph| mph * MPH_TO_KT),
            b'g' => wx.gust_kt = v.map(|mph| mph * MPH_TO_KT),
            b't' => {
                wx.temp_c = v
                    .map(|f| (f - 32.0) * 5.0 / 9.0)
                    .filter(|c| (-90.0..=70.0).contains(c));
            }
            b'r' => wx.rain_1h_mm = v.map(|hin| hin * 0.254),
            b'h' => {
                wx.humidity_pct = v
                    .map(|h| if h == 0.0 { 100.0 } else { h })
                    .filter(|h| (1.0..=100.0).contains(h));
            }
            b'b' => {
                wx.pressure_hpa = v
                    .map(|tenths| tenths / 10.0)
                    .filter(|hpa| (800.0..=1_100.0).contains(hpa));
            }
            _ => {}
        }
        p = &p[1 + width..];
    }
    (wx, p)
}

fn station_kind(packet_type: &str, symbol_code: Option<u8>) -> &'static str {
    if packet_type == "object" {
        return "object";
    }
    match symbol_code {
        Some(b'#' | b'&') => "digi",
        Some(b'_') => "weather",
        Some(c) if MOBILE_SYMBOLS.contains(&c) => "mobile",
        _ if packet_type == "weather" => "weather",
        _ => "fixed",
    }
}

fn valid_coords(lat: f64, lon: f64) -> bool {
    lat.is_finite()
        && lon.is_finite()
        && (-90.0..=90.0).contains(&lat)
        && (-180.0..=180.0).contains(&lon)
        && !(lat == 0.0 && lon == 0.0)
}

/// Parses one direwolf monitor line (`[0.4] SRC>DST,HOP*:INFO`). Banner, status and audio-level
/// lines, malformed headers and position reports with impossible coordinates yield `None`.
pub fn parse_aprs_tnc2_line(line: &str) -> Option<AprsPacket> {
    let line = strip_channel_prefix(line.trim());
    let (header, info) = line.split_once(':')?;
    let (source, route) = header.split_once('>')?;
    let source = callsign(source.trim())?;
    let mut hops = route.split(',');
    let destination = callsign(hops.next()?)?;
    let mut path = Vec::new();
    let mut last_used = None;
    for hop in hops {
        if path.len() >= MAX_PATH_HOPS {
            return None;
        }
        match hop.strip_suffix('*') {
            Some(name) => {
                last_used = Some(path.len());
                path.push(format!("{}*", callsign(name)?));
            }
            None => path.push(callsign(hop)?),
        }
    }
    // TNC2 marks only the last repeated hop; every hop before it was repeated too.
    let used_hops: Vec<String> = last_used.map_or_else(Vec::new, |last| {
        path[..=last]
            .iter()
            .map(|h| h.trim_end_matches('*').to_string())
            .collect()
    });
    let info_bytes = unescape_direwolf(info);
    let dti = *info_bytes.first()?;

    let mut packet_type = "other";
    let mut pos = None;
    let mut object_name = None;
    let mut addressee = None;
    let mut comment_bytes: &[u8] = &info_bytes[1..];
    match dti {
        b'!' | b'=' => {
            pos = Some(position(&info_bytes[1..])?);
            packet_type = "position";
        }
        b'/' | b'@' => {
            pos = Some(position(info_bytes.get(8..)?)?);
            packet_type = "position";
        }
        b'`' | b'\'' | 0x1c | 0x1d => {
            let p = mic_e(&destination, &info_bytes)?;
            comment_bytes = &info_bytes[9..];
            pos = Some(p);
            packet_type = "position";
        }
        b';' => {
            let name = info_bytes.get(1..10)?;
            if !matches!(info_bytes.get(10), Some(b'*' | b'_')) {
                return None;
            }
            object_name = Some(sanitize_bytes(name, MAX_NAME_CHARS));
            pos = Some(position(info_bytes.get(18..)?)?);
            packet_type = "object";
        }
        b')' => {
            let end = info_bytes
                .iter()
                .take(11)
                .skip(4)
                .position(|b| matches!(b, b'!' | b'_'))?
                + 4;
            object_name = Some(sanitize_bytes(&info_bytes[1..end], MAX_NAME_CHARS));
            pos = Some(position(&info_bytes[end + 1..])?);
            packet_type = "object";
        }
        b'_' => {
            let (wx, rest) = weather_fields(info_bytes.get(9..)?, false, AprsWeather::default());
            if wx.is_empty() {
                return None;
            }
            return Some(finish(
                Header {
                    source,
                    destination,
                    path,
                    used_hops,
                },
                "weather",
                None,
                Some(wx),
                rest,
                line,
                &info_bytes,
            ));
        }
        b'>' => packet_type = "status",
        b':' => {
            if info_bytes.get(10) != Some(&b':') {
                return None;
            }
            addressee = Some(sanitize_bytes(&info_bytes[1..10], MAX_NAME_CHARS));
            comment_bytes = &info_bytes[11..];
            packet_type = "message";
        }
        b'T' if info_bytes.get(1) == Some(&b'#') => packet_type = "telemetry",
        _ => {}
    }

    let mut weather = None;
    if let Some(p) = pos.as_mut() {
        if !valid_coords(p.lat, p.lon) {
            return None;
        }
        if dti != b'`' && dti != b'\'' && dti != 0x1c && dti != 0x1d {
            comment_bytes = p.rest;
        }
        if p.symbol_code == b'_' {
            let (wx, rest) =
                weather_fields(comment_bytes, !p.compressed, std::mem::take(&mut p.weather));
            comment_bytes = rest;
            if !wx.is_empty() {
                weather = Some(wx);
                packet_type = if packet_type == "object" {
                    "object"
                } else {
                    "weather"
                };
            }
        }
        if p.alt_ft.is_none() {
            p.alt_ft = find_altitude(comment_bytes);
        }
    }
    let mut packet = finish(
        Header {
            source,
            destination,
            path,
            used_hops,
        },
        packet_type,
        pos.as_ref(),
        weather,
        comment_bytes,
        line,
        &info_bytes,
    );
    packet.object_name = object_name.filter(|n| !n.is_empty());
    packet.addressee = addressee;
    Some(packet)
}

struct Header {
    source: String,
    destination: String,
    path: Vec<String>,
    used_hops: Vec<String>,
}

fn finish(
    header: Header,
    packet_type: &'static str,
    pos: Option<&Position<'_>>,
    weather: Option<AprsWeather>,
    comment: &[u8],
    line: &str,
    info: &[u8],
) -> AprsPacket {
    let symbol_code = pos.map(|p| p.symbol_code);
    let symbol = |b: u8| b.is_ascii_graphic().then_some(char::from(b));
    AprsPacket {
        source: header.source,
        destination: header.destination,
        path: header.path,
        used_hops: header.used_hops,
        packet_type,
        station_kind: station_kind(packet_type, symbol_code),
        lat: pos.map(|p| p.lat),
        lon: pos.map(|p| p.lon),
        alt_ft: pos.and_then(|p| p.alt_ft),
        course_deg: pos.and_then(|p| p.course_deg),
        speed_kt: pos.and_then(|p| p.speed_kt),
        symbol_table: pos.and_then(|p| symbol(p.symbol_table)),
        symbol_code: symbol_code.and_then(symbol),
        comment: sanitize_bytes(comment, MAX_COMMENT_CHARS),
        weather,
        raw_tnc2: sanitize(line, MAX_RAW_CHARS),
        object_name: None,
        addressee: None,
        info: sanitize_bytes(info, MAX_RAW_CHARS),
    }
}

/// Suppresses repeats of the same `(source, info)` inside [`APRS_DEDUP_WINDOW_MS`], so digipeater
/// echoes of a packet already heard first-hand are dropped.
#[derive(Debug, Default)]
pub struct AprsDedup {
    seen: HashMap<(String, String), i64>,
}

impl AprsDedup {
    pub fn accept(&mut self, packet: &AprsPacket, now_ms: i64) -> bool {
        self.seen
            .retain(|_, t| now_ms.saturating_sub(*t) < APRS_DEDUP_WINDOW_MS);
        let key = (packet.source.clone(), packet.info.clone());
        if self.seen.contains_key(&key) {
            return false;
        }
        if self.seen.len() >= MAX_DEDUP_ENTRIES
            && let Some(oldest) = self
                .seen
                .iter()
                .min_by_key(|(_, t)| **t)
                .map(|(k, _)| k.clone())
        {
            self.seen.remove(&oldest);
        }
        self.seen.insert(key, now_ms);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: Option<f64>, b: f64, tol: f64) -> bool {
        a.is_some_and(|a| (a - b).abs() < tol)
    }

    #[test]
    fn uncompressed_position_with_course_speed_and_altitude() {
        let p = parse_aprs_tnc2_line(
            "[0.4] K7ABC-9>APDR16,WIDE1-1,WIDE2-1:=3327.00N/11204.20W>090/045/A=001500 Driving",
        )
        .unwrap();
        assert_eq!(
            (p.source.as_str(), p.destination.as_str()),
            ("K7ABC-9", "APDR16")
        );
        assert_eq!(p.path, ["WIDE1-1", "WIDE2-1"]);
        assert!(p.used_hops.is_empty());
        assert_eq!(p.packet_type, "position");
        assert_eq!(p.station_kind, "mobile");
        assert!(close(p.lat, 33.45, 1e-6) && close(p.lon, -112.07, 1e-6));
        assert_eq!((p.course_deg, p.speed_kt), (Some(90.0), Some(45.0)));
        assert_eq!(p.alt_ft, Some(1_500.0));
        assert_eq!((p.symbol_table, p.symbol_code), (Some('/'), Some('>')));
        assert_eq!(p.comment, "/A=001500 Driving");

        let digi = parse_aprs_tnc2_line("W7DG>APN391:!3327.00N/11204.20W#PHG5360 Digi").unwrap();
        assert_eq!(digi.station_kind, "digi");
        let fixed = parse_aprs_tnc2_line("W7HM>APRS:@092345z3327.00N/11204.20W-Home").unwrap();
        assert_eq!(
            (fixed.station_kind, fixed.comment.as_str()),
            ("fixed", "Home")
        );
    }

    #[test]
    fn mic_e_position_decodes_destination_and_info() {
        let p = parse_aprs_tnc2_line("N7MIC-9>332UVT,WIDE1-1:`(\\0n\"O>/\">q}Mobile").unwrap();
        assert_eq!(p.packet_type, "position");
        assert!(close(p.lat, 33.0 + 25.64 / 60.0, 1e-6), "{:?}", p.lat);
        assert!(close(p.lon, -(112.0 + 4.20 / 60.0), 1e-6), "{:?}", p.lon);
        assert_eq!((p.speed_kt, p.course_deg), (Some(20.0), Some(251.0)));
        assert_eq!((p.symbol_table, p.symbol_code), (Some('/'), Some('>')));
        assert_eq!(p.station_kind, "mobile");
        assert!(close(p.alt_ft, 1_000.0 * M_TO_FT, 1e-6), "{:?}", p.alt_ft);
        assert_eq!(p.comment, "\">q}Mobile");

        let escaped =
            parse_aprs_tnc2_line("N7MIC-9>332UVT:'(\\0n\"O<0x6b>/").expect("<0xNN> is unescaped");
        assert_eq!(escaped.symbol_code, Some('k'));
        assert!(
            parse_aprs_tnc2_line("N7MIC>APRS:`(\\0n\"O>/").is_none(),
            "bad dest"
        );
    }

    #[test]
    fn compressed_base91_position() {
        let p = parse_aprs_tnc2_line("KC7CMP>APRS:=/5L!!<*e7>7P[Compressed").unwrap();
        assert!(close(p.lat, 49.5, 1e-4) && close(p.lon, -72.75, 1e-4));
        assert_eq!(p.course_deg, Some(88.0));
        assert!(close(p.speed_kt, 1.08f64.powi(47) - 1.0, 1e-9));
        assert_eq!((p.symbol_table, p.symbol_code), (Some('/'), Some('>')));
        assert_eq!(p.comment, "Compressed");
        let alt = parse_aprs_tnc2_line("KC7CMP>APRS:!/5L!!<*e7OS]S").unwrap();
        assert!(close(alt.alt_ft, 1.002f64.powi(50 * 91 + 60), 1e-6));
    }

    #[test]
    fn weather_packets_convert_units() {
        let p = parse_aprs_tnc2_line(
            "KD7WX>APRS,WIDE2-1:@092345z4903.50N/07201.75W_220/004g005t077r001p000P000h50b09900wRSW",
        )
        .unwrap();
        assert_eq!((p.packet_type, p.station_kind), ("weather", "weather"));
        let wx = p.weather.unwrap();
        assert_eq!(wx.wind_deg, Some(220.0));
        assert!(close(wx.wind_kt, 4.0 * MPH_TO_KT, 1e-9));
        assert!(close(wx.gust_kt, 5.0 * MPH_TO_KT, 1e-9));
        assert!(close(wx.temp_c, 25.0, 1e-9));
        assert!(close(wx.rain_1h_mm, 0.254, 1e-9));
        assert_eq!(
            (wx.humidity_pct, wx.pressure_hpa),
            (Some(50.0), Some(990.0))
        );
        assert_eq!(p.comment, "wRSW");

        let bare =
            parse_aprs_tnc2_line("KD7WX>APRS:_10090556c220s004g005t-05r...h00b10132").unwrap();
        let wx = bare.weather.unwrap();
        assert_eq!((bare.packet_type, bare.lat), ("weather", None));
        assert!(close(wx.temp_c, (-5.0 - 32.0) * 5.0 / 9.0, 1e-9));
        assert_eq!((wx.rain_1h_mm, wx.humidity_pct), (None, Some(100.0)));
        assert!(close(wx.pressure_hpa, 1_013.2, 1e-9));
    }

    #[test]
    fn objects_items_status_and_messages_are_classified() {
        let obj = parse_aprs_tnc2_line("N0OBJ>APRS:;LEADER   *092345z4903.50N/07201.75W>088/036")
            .unwrap();
        assert_eq!((obj.packet_type, obj.station_kind), ("object", "object"));
        assert_eq!(obj.object_name.as_deref(), Some("LEADER"));
        assert!(close(obj.lat, 49.058_333, 1e-5) && close(obj.lon, -72.029_167, 1e-5));
        assert_eq!((obj.course_deg, obj.speed_kt), (Some(88.0), Some(36.0)));
        let item = parse_aprs_tnc2_line("N0OBJ>APRS:)AID #2!4903.50N/07201.75WA").unwrap();
        assert_eq!(item.object_name.as_deref(), Some("AID #2"));
        assert_eq!(item.packet_type, "object");

        let status = parse_aprs_tnc2_line("N0ST>APRS:>Net tonight 1900").unwrap();
        assert_eq!((status.packet_type, status.lat), ("status", None));
        assert_eq!(status.comment, "Net tonight 1900");
        let msg = parse_aprs_tnc2_line("N0MSG>APRS::KB7XYZ-1 :hello there{12").unwrap();
        assert_eq!(msg.packet_type, "message");
        assert_eq!(msg.addressee.as_deref(), Some("KB7XYZ-1"));
        assert_eq!(msg.comment, "hello there{12");
        let tlm = parse_aprs_tnc2_line("N0TLM>APRS:T#005,199,000,255,073,123,01101001").unwrap();
        assert_eq!(tlm.packet_type, "telemetry");
    }

    #[test]
    fn digipeated_hops_are_split_out() {
        let p =
            parse_aprs_tnc2_line("[0.5] K7ABC>APRS,W7DIG-1*,WIDE1*,WIDE2-1:!3327.00N/11204.20W-Hi")
                .unwrap();
        assert_eq!(p.path, ["W7DIG-1*", "WIDE1*", "WIDE2-1"]);
        assert_eq!(p.used_hops, ["W7DIG-1", "WIDE1"]);

        let h_bit = parse_aprs_tnc2_line("SRC>DST,RPT1,RPT2*,RPT3:!3327.00N/11204.20W#").unwrap();
        assert_eq!(h_bit.path, ["RPT1", "RPT2*", "RPT3"]);
        assert_eq!(
            h_bit.used_hops,
            ["RPT1", "RPT2"],
            "hops before the last * were repeated"
        );
        let alias = parse_aprs_tnc2_line("SRC>DST,WIDE2*,WIDE2:!3327.00N/11204.20W#").unwrap();
        assert_eq!(alias.path, ["WIDE2*", "WIDE2"]);
        assert_eq!(alias.used_hops, ["WIDE2"]);
        let direct = parse_aprs_tnc2_line("SRC>DST,WIDE1-1:!3327.00N/11204.20W#").unwrap();
        assert!(direct.used_hops.is_empty());
    }

    #[test]
    fn callsigns_match_core_station_id_rules() {
        let p = parse_aprs_tnc2_line("k7abc-9>apdr16,wide1-1*:>hi").unwrap();
        assert_eq!(
            (p.source.as_str(), p.destination.as_str()),
            ("K7ABC-9", "APDR16")
        );
        assert_eq!(p.path, ["WIDE1-1*"]);
        assert!(parse_aprs_tnc2_line("K7ABCDEFG-15>APRS:>max length").is_some());
        for bad in [
            "-1>APRS:>x",
            "A->APRS:>x",
            "A--B>APRS:>x",
            "K7-1-2>APRS:>x",
            "K7ABC>APRS-123:>x",
            "K7ABC>APRS,A--B:>x",
            "K7ABC>APRS,-*:>x",
            "K7ABCDEFGH>APRS:>x",
        ] {
            assert!(parse_aprs_tnc2_line(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn uncompressed_coordinates_need_strict_digits() {
        for bad in [
            "K7ABC>APRS:!3327.00N/-1204.20W-",
            "K7ABC>APRS:!33-7.00N/11204.20W-",
            "K7ABC>APRS:!3327.0.N/11204.20W-",
            "K7ABC>APRS:!33.27.0N/11204.20W-",
            "K7ABC>APRS:!3360.00N/11204.20W-",
            "K7ABC>APRS:!3327.00N/11260.00W-",
            "K7ABC>APRS:!3327.00N/112-4.20W-",
            "K7ABC>APRS:!3+27.00N/11204.20W-",
        ] {
            assert!(parse_aprs_tnc2_line(bad).is_none(), "{bad}");
        }
        let ambiguous = parse_aprs_tnc2_line("K7ABC>APRS:!3327.  N/11204.  W-").unwrap();
        assert!(close(ambiguous.lat, 33.45, 1e-6) && close(ambiguous.lon, -112.066_667, 1e-5));
    }

    #[test]
    fn weather_fields_reject_malformed_and_negative_readings() {
        let wx = |line: &str| parse_aprs_tnc2_line(line).and_then(|p| p.weather);
        let partial = wx("KD7WX>APRS:_10090556c220s004t.05r.50h50").unwrap();
        assert_eq!(partial.temp_c, None, "t.05 is not a temperature");
        assert_eq!((partial.rain_1h_mm, partial.humidity_pct), (None, None));
        assert_eq!(partial.wind_deg, Some(220.0));

        let negative = wx("KD7WX>APRS:_10090556c-20s-05g-05r-01t050").unwrap_or_default();
        assert_eq!(
            (
                negative.wind_deg,
                negative.wind_kt,
                negative.gust_kt,
                negative.rain_1h_mm
            ),
            (None, None, None, None)
        );
        assert!(wx("KD7WX>APRS:_10090556r-01h50").is_none());

        let missing_wind = parse_aprs_tnc2_line(
            "KD7WX>APRS:!4903.50N/07201.75W_   /   g005t077r...p...P...h50b09900",
        )
        .unwrap();
        let w = missing_wind.weather.unwrap();
        assert_eq!((w.wind_deg, w.wind_kt), (None, None));
        assert!(close(w.gust_kt, 5.0 * MPH_TO_KT, 1e-9));
        assert!(close(w.temp_c, 25.0, 1e-9));
        assert_eq!((w.humidity_pct, w.pressure_hpa), (Some(50.0), Some(990.0)));
        let dotted = wx("KD7WX>APRS:!4903.50N/07201.75W_.../...t077").unwrap();
        assert_eq!((dotted.wind_deg, dotted.wind_kt), (None, None));
        assert!(close(dotted.temp_c, 25.0, 1e-9));

        let not_wx =
            parse_aprs_tnc2_line("KD7WX>APRS:!4903.50N/07201.75W_123/abc Not weather").unwrap();
        assert_eq!(not_wx.weather, None);
        assert_eq!(not_wx.comment, "123/abc Not weather");
        let half_dots = parse_aprs_tnc2_line("KD7WX>APRS:!4903.50N/07201.75W_1../005 x").unwrap();
        assert_eq!(half_dots.weather, None);
        assert_eq!(half_dots.comment, "1../005 x");
    }

    #[test]
    fn mic_e_rejects_bad_minutes_and_non_ascii_info() {
        assert!(
            parse_aprs_tnc2_line("N7MIC-9>336UVT:`(\\0n\"O>/").is_none(),
            "65 latitude minutes"
        );
        assert!(parse_aprs_tnc2_line("N7MIC-9>332UVT:`(\\0n\"O>/").is_some());
        for info in [
            "`(<0xc8>0n\"O>/",
            "`(\\0<0x80>\"O>/",
            "`(\\0n\"<0xff>>/",
            "`<0x1b>\\0n\"O>/",
        ] {
            let line = format!("N7MIC-9>332UVT:{info}");
            assert!(parse_aprs_tnc2_line(&line).is_none(), "{line}");
        }
    }

    #[test]
    fn compressed_due_north_and_weather_wind() {
        let north = parse_aprs_tnc2_line("KC7CMP>APRS:=/5L!!<*e7>!P[North").unwrap();
        assert_eq!(north.course_deg, Some(360.0));
        assert!(close(north.speed_kt, 1.08f64.powi(47) - 1.0, 1e-9));

        let wx = parse_aprs_tnc2_line("KC7CMP>APRS:=/5L!!<*e7_7P[g005t077").unwrap();
        assert_eq!((wx.packet_type, wx.station_kind), ("weather", "weather"));
        assert_eq!((wx.course_deg, wx.speed_kt), (None, None));
        let w = wx.weather.unwrap();
        assert_eq!(w.wind_deg, Some(88.0));
        assert!(close(w.wind_kt, 1.08f64.powi(47) - 1.0, 1e-9));
        assert!(close(w.gust_kt, 5.0 * MPH_TO_KT, 1e-9));
        assert!(close(w.temp_c, 25.0, 1e-9));
        let calm_north = parse_aprs_tnc2_line("KC7CMP>APRS:=/5L!!<*e7_!![").unwrap();
        let w = calm_north.weather.unwrap();
        assert_eq!((w.wind_deg, w.wind_kt), (Some(360.0), Some(0.0)));
    }

    #[test]
    fn dedup_drops_repeats_within_ten_seconds() {
        let direct = parse_aprs_tnc2_line("K7ABC>APRS,WIDE1-1:!3327.00N/11204.20W-Hi").unwrap();
        let echo = parse_aprs_tnc2_line("K7ABC>APRS,W7DIG*,WIDE1:!3327.00N/11204.20W-Hi").unwrap();
        let mut dedup = AprsDedup::default();
        assert!(dedup.accept(&direct, 1_000));
        assert!(!dedup.accept(&echo, 3_000), "digipeater echo");
        assert!(!dedup.accept(&direct, 1_000 + APRS_DEDUP_WINDOW_MS - 1));
        assert!(dedup.accept(&echo, 1_000 + APRS_DEDUP_WINDOW_MS));
        let other = parse_aprs_tnc2_line("K7ABC>APRS:!3327.00N/11204.20W-Bye").unwrap();
        assert!(dedup.accept(&other, 12_000));
    }

    #[test]
    fn invalid_coordinates_and_garbage_are_rejected() {
        for bad in [
            "",
            "Dire Wolf version 1.7",
            "Ready to accept KISS TCP client application 0 on port 8001 ...",
            "[0.4] K7ABC audio level = 45(12/10)   [NONE]   |||||||__",
            "K7ABC>APRS:!0000.00N/00000.00E-Null island",
            "K7ABC>APRS:!9500.00N/11204.20W-Too far north",
            "K7ABC>APRS:!3327.00N/18204.20W-Too far east",
            "K7ABC>APRS:!33XX.00N/11204.20W-garbled",
            "K7ABC>APRS:!3327.00N",
            "K7 ABC>APRS:>bad source",
            "K7ABC>APRS,BAD HOP:>bad path",
            "TOOLONGCALL>APRS:>x",
            "K7ABC>APRS:",
            "K7ABC>APRS:;SHORT",
        ] {
            assert!(parse_aprs_tnc2_line(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn control_characters_are_stripped_and_lengths_bounded() {
        let line = format!("K7ABC>APRS:>Hello\u{7}\u{1b}[31m World{}", "x".repeat(400));
        let p = parse_aprs_tnc2_line(&line).unwrap();
        assert!(p.comment.starts_with("Hello[31m World"));
        assert!(!p.comment.chars().any(char::is_control));
        assert_eq!(p.comment.chars().count(), MAX_COMMENT_CHARS);
        assert!(!p.raw_tnc2.chars().any(char::is_control));
        assert!(p.raw_tnc2.chars().count() <= MAX_RAW_CHARS);
        let json = serde_json::to_value(&p).unwrap();
        for key in [
            "source",
            "destination",
            "path",
            "used_hops",
            "packet_type",
            "station_kind",
            "lat",
            "lon",
            "alt_ft",
            "course_deg",
            "speed_kt",
            "symbol_table",
            "symbol_code",
            "comment",
            "weather",
            "raw_tnc2",
        ] {
            assert!(json.get(key).is_some(), "{key}");
        }
        assert!(json.get("info").is_none());
    }
}
