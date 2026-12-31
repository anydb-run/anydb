//! Self-contained HTTP/1.1 and AWS SigV4 client for the `S14` live S3 checks.

use std::{
  io::{Read, Write},
  net::{Shutdown as StdShutdown, SocketAddr, TcpStream},
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_base::crypto::{hmac_sha256, sha256};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const IO_TIMEOUT: Duration = Duration::from_secs(20);
const REGION: &str = "us-east-1";
const SERVICE: &str = "s3";
const SIGNED_HEADERS: &str = "host;x-amz-content-sha256;x-amz-date";

fn to_hex(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(raw.len() * 2);
  for &byte in raw {
    out.push(HEX[usize::from(byte >> 4)] as char);
    out.push(HEX[usize::from(byte & 0x0f)] as char);
  }
  out
}

fn hex_digit(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

fn percent_decode(raw: &str) -> Result<String, String> {
  if !raw.as_bytes().contains(&b'%') {
    return Ok(raw.to_owned());
  }
  let bytes = raw.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut idx = 0_usize;
  while idx < bytes.len() {
    if bytes[idx] == b'%' {
      let hi = *bytes
        .get(idx + 1)
        .ok_or_else(|| String::from("truncated percent escape"))?;
      let lo = *bytes
        .get(idx + 2)
        .ok_or_else(|| String::from("truncated percent escape"))?;
      let hi = hex_digit(hi).ok_or_else(|| String::from("invalid percent hex"))?;
      let lo = hex_digit(lo).ok_or_else(|| String::from("invalid percent hex"))?;
      out.push((hi << 4) | lo);
      idx += 3;
    } else {
      out.push(bytes[idx]);
      idx += 1;
    }
  }
  String::from_utf8(out).map_err(|_| String::from("non-UTF-8 percent-decoded component"))
}

fn uri_encode(raw: &str, encode_slash: bool) -> String {
  const HEX: &[u8; 16] = b"0123456789ABCDEF";
  let mut out = String::with_capacity(raw.len());
  for &byte in raw.as_bytes() {
    let keep = byte.is_ascii_alphanumeric()
      || matches!(byte, b'-' | b'_' | b'.' | b'~')
      || (!encode_slash && byte == b'/');
    if keep {
      out.push(char::from(byte));
    } else {
      out.push('%');
      out.push(char::from(HEX[usize::from(byte >> 4)]));
      out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
  }
  out
}

fn canonical_uri(raw_path: &str) -> Result<String, String> {
  if raw_path.is_empty() || raw_path == "/" {
    return Ok(String::from("/"));
  }
  let normalized = raw_path.strip_prefix('/').unwrap_or(raw_path);
  let mut out = String::with_capacity(normalized.len() + 1);
  for segment in normalized.split('/') {
    out.push('/');
    let decoded = percent_decode(segment)?;
    out.push_str(&uri_encode(&decoded, true));
  }
  Ok(out)
}

fn canonical_query(raw_query: &str) -> Result<String, String> {
  let mut pairs = Vec::new();
  for pair in raw_query.split('&') {
    if pair.is_empty() {
      continue;
    }
    let (key_raw, value_raw) = pair.split_once('=').unwrap_or((pair, ""));
    let key = uri_encode(&percent_decode(key_raw)?, true);
    let value = uri_encode(&percent_decode(value_raw)?, true);
    pairs.push((key, value));
  }
  pairs.sort();
  let mut out = String::new();
  for (idx, (key, value)) in pairs.iter().enumerate() {
    if idx > 0 {
      out.push('&');
    }
    out.push_str(key);
    out.push('=');
    out.push_str(value);
  }
  Ok(out)
}

/// Howard Hinnant's civil-from-days conversion for UTC timestamps.
fn civil_from_days(days: i64) -> (i64, u8, u8) {
  let z = days + 719_468;
  let era = z.div_euclid(146_097);
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let y = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let day = doy - (153 * mp + 2) / 5 + 1;
  let month = if mp < 10 { mp + 3 } else { mp - 9 };
  let year = y + i64::from(month <= 2);
  (year, month as u8, day as u8)
}

fn amz_date_now() -> (String, String) {
  let unix_sec = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_i64, |dur| {
      i64::try_from(dur.as_secs()).unwrap_or(i64::MAX)
    });
  let days = unix_sec.div_euclid(86_400);
  let rem = unix_sec.rem_euclid(86_400) as u32;
  let hour = (rem / 3_600) as u8;
  let minute = ((rem % 3_600) / 60) as u8;
  let second = (rem % 60) as u8;
  let (year, month, day) = civil_from_days(days);
  let date = format!("{year:04}{month:02}{day:02}");
  let amz_date = format!("{date}T{hour:02}{minute:02}{second:02}Z");
  (date, amz_date)
}

fn derive_signing_key(secret: &[u8], date: &str) -> [u8; 32] {
  let mut k_secret = Vec::with_capacity(4 + secret.len());
  k_secret.extend_from_slice(b"AWS4");
  k_secret.extend_from_slice(secret);
  let k_date = hmac_sha256(&k_secret, date.as_bytes());
  let k_region = hmac_sha256(&k_date, REGION.as_bytes());
  let k_service = hmac_sha256(&k_region, SERVICE.as_bytes());
  hmac_sha256(&k_service, b"aws4_request")
}

fn sign_headers(
  method: &str,
  host: &str,
  target: &str,
  access_key: &str,
  secret: &[u8],
  body: &[u8],
) -> Result<(String, String, String), String> {
  let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
  let (date, amz_date) = amz_date_now();
  let payload_hash = to_hex(&sha256(body));
  let canonical_hdrs =
    format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
  let canonical_req = format!(
    "{method}\n{}\n{}\n{canonical_hdrs}\n{SIGNED_HEADERS}\n{payload_hash}",
    canonical_uri(path)?,
    canonical_query(raw_query)?
  );
  let scope = format!("{date}/{REGION}/{SERVICE}/aws4_request");
  let request_hash = to_hex(&sha256(canonical_req.as_bytes()));
  let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{request_hash}");
  let k_signing = derive_signing_key(secret, &date);
  let signature = to_hex(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
  let authorization = format!(
    "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={SIGNED_HEADERS}, Signature={signature}"
  );
  Ok((authorization, amz_date, payload_hash))
}

fn split_status(raw: &str) -> Result<(u16, String), String> {
  let (head, body) = raw
    .split_once("\r\n\r\n")
    .ok_or_else(|| String::from("HTTP response has no header delimiter"))?;
  let status = head
    .lines()
    .next()
    .and_then(|line| line.split_whitespace().nth(1))
    .and_then(|code| code.parse::<u16>().ok())
    .ok_or_else(|| format!("invalid HTTP status line: {head}"))?;
  Ok((status, body.to_owned()))
}

/// Sends one raw HTTP/1.1 request and returns `(status, body)`.
pub(crate) fn http_raw(addr: SocketAddr, raw_request: &str) -> Result<(u16, String), String> {
  let mut stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
    .map_err(|err| format!("dial {addr}: {err}"))?;
  stream
    .set_read_timeout(Some(IO_TIMEOUT))
    .map_err(|err| err.to_string())?;
  stream
    .set_write_timeout(Some(IO_TIMEOUT))
    .map_err(|err| err.to_string())?;
  stream
    .write_all(raw_request.as_bytes())
    .map_err(|err| err.to_string())?;
  stream.flush().map_err(|err| err.to_string())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut raw = Vec::new();
  stream
    .read_to_end(&mut raw)
    .map_err(|err| err.to_string())?;
  let text = String::from_utf8_lossy(&raw);
  let (status, body) = split_status(&text)?;
  Ok((status, body))
}

/// Sends one SigV4-signed request to the S3 gateway and returns `(status, body)`.
pub(crate) fn sigv4_call(
  addr: SocketAddr,
  method: &str,
  target: &str,
  access_key: &str,
  secret: &[u8],
  body: &[u8],
) -> Result<(u16, String), String> {
  let host = addr.to_string();
  let (authorization, amz_date, payload_hash) =
    sign_headers(method, &host, target, access_key, secret, body)?;
  let head = format!(
    "{method} {target} HTTP/1.1\r\nHost: {host}\r\nAuthorization: {authorization}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
    .map_err(|err| format!("dial {addr}: {err}"))?;
  stream
    .set_read_timeout(Some(IO_TIMEOUT))
    .map_err(|err| err.to_string())?;
  stream
    .set_write_timeout(Some(IO_TIMEOUT))
    .map_err(|err| err.to_string())?;
  stream
    .write_all(head.as_bytes())
    .map_err(|err| err.to_string())?;
  stream.write_all(body).map_err(|err| err.to_string())?;
  stream.flush().map_err(|err| err.to_string())?;
  let _ = stream.shutdown(StdShutdown::Write);
  let mut raw = Vec::new();
  stream
    .read_to_end(&mut raw)
    .map_err(|err| err.to_string())?;
  let text = String::from_utf8_lossy(&raw);
  let (status, body) = split_status(&text)?;
  Ok((status, body))
}
