//! `inet` and `cidr` text and binary codecs.

use byte_hex::{decode_hex_array, hex_digit};

use super::*;

pub(crate) fn write_inet(out: &mut Vec<u8>, net: &IpNet) -> Result<()> {
  let ip = net.addr();
  let full = match ip {
    IpAddr::V4(_) => net.prefix_len() == 32,
    IpAddr::V6(_) => net.prefix_len() == 128,
  };
  // PostgreSQL omits the netmask when it covers the whole address.
  if full {
    write!(VecWriter(out), "{ip}")
  } else {
    write!(VecWriter(out), "{net}")
  }
  .map_err(|_| ProtoError::BadValue("inet"))
}

pub(crate) fn write_inet_binary(out: &mut Vec<u8>, net: &IpNet, is_cidr: bool) {
  match net.addr() {
    IpAddr::V4(ip) => {
      out.push(PGSQL_AF_INET);
      out.push(net.prefix_len());
      out.push(u8::from(is_cidr));
      out.push(4);
      out.extend_from_slice(&ip.octets());
    }
    IpAddr::V6(ip) => {
      out.push(PGSQL_AF_INET6);
      out.push(net.prefix_len());
      out.push(u8::from(is_cidr));
      out.push(16);
      out.extend_from_slice(&ip.octets());
    }
  }
}

pub(crate) fn write_cidr(out: &mut Vec<u8>, net: &IpNet) -> Result<()> {
  let net = net.trunc();
  write!(VecWriter(out), "{net}").map_err(|_| ProtoError::BadValue("cidr"))
}

/// Rejects a `cidr` value whose host bits are set.
pub(crate) fn require_cidr(net: IpNet) -> Result<IpNet> {
  if net.trunc() == net {
    Ok(net)
  } else {
    Err(ProtoError::BadValue("cidr"))
  }
}

pub(crate) fn read_inet_binary(raw: &[u8]) -> Result<IpNet> {
  let mut r = Reader::new(raw);
  let family = r.u8()?;
  let prefix_len = r.u8()?;
  let _cidr = r.u8()?;
  let len = usize::from(r.u8()?);
  let ip = match (family, len) {
    (PGSQL_AF_INET, 4) => {
      let octet_raw: [u8; 4] = fixed(r.take(4)?)?;
      IpAddr::from(octet_raw)
    }
    (PGSQL_AF_INET6, 16) => {
      let octet_raw: [u8; 16] = fixed(r.take(16)?)?;
      IpAddr::from(octet_raw)
    }
    _ => return Err(ProtoError::BadValue("inet")),
  };
  r.finish()?;
  IpNet::new(ip, prefix_len).map_err(|_| ProtoError::BadValue("inet"))
}

fn parse_hex_pair(pair: &[u8]) -> Option<u8> {
  decode_hex_array::<1>(pair).map(|[byte]| byte)
}

fn parse_hex_byte(part: &str, allow_single: bool) -> Option<u8> {
  let bytes = part.as_bytes();
  match bytes.len() {
    1 if allow_single => hex_digit(bytes[0]),
    2 => parse_hex_pair(bytes),
    _ => None,
  }
}

/// Parses a PostgreSQL `macaddr` string across all 7 standard PostgreSQL layouts.
pub(crate) fn parse_macaddr(text: &str) -> Result<[u8; 6]> {
  let s = text.trim_ascii();
  if let Some(addr) = parse_mac6_sep(s, ':').or_else(|| parse_mac6_sep(s, '-')) {
    return Ok(addr);
  }
  for sep in [':', '-'] {
    if let Some((left, right)) = s.split_once(sep)
      && left.len() == 6
      && right.len() == 6
      && let (Some(a), Some(b), Some(c), Some(d), Some(e), Some(f)) = (
        parse_hex_pair(&left.as_bytes()[0..2]),
        parse_hex_pair(&left.as_bytes()[2..4]),
        parse_hex_pair(&left.as_bytes()[4..6]),
        parse_hex_pair(&right.as_bytes()[0..2]),
        parse_hex_pair(&right.as_bytes()[2..4]),
        parse_hex_pair(&right.as_bytes()[4..6]),
      )
    {
      return Ok([a, b, c, d, e, f]);
    }
  }
  for sep in ['.', '-'] {
    if let Some(addr) = parse_mac3_pairs(s, sep) {
      return Ok(addr);
    }
  }
  let raw = s.as_bytes();
  if raw.len() == 12 {
    let mut out = [0_u8; 6];
    for (idx, slot) in out.iter_mut().enumerate() {
      *slot = parse_hex_pair(&raw[idx * 2..idx * 2 + 2]).ok_or(ProtoError::BadValue("macaddr"))?;
    }
    return Ok(out);
  }
  Err(ProtoError::BadValue("macaddr"))
}

fn parse_mac6_sep(s: &str, sep: char) -> Option<[u8; 6]> {
  let mut parts = s.split(sep);
  let mut out = [0_u8; 6];
  for slot in &mut out {
    *slot = parse_hex_byte(parts.next()?, true)?;
  }
  if parts.next().is_some() {
    return None;
  }
  Some(out)
}

fn parse_mac3_pairs(s: &str, sep: char) -> Option<[u8; 6]> {
  let mut parts = s.split(sep);
  let mut out = [0_u8; 6];
  for idx in 0..3 {
    let chunk = parts.next()?.as_bytes();
    if chunk.len() != 4 {
      return None;
    }
    out[idx * 2] = parse_hex_pair(&chunk[0..2])?;
    out[idx * 2 + 1] = parse_hex_pair(&chunk[2..4])?;
  }
  if parts.next().is_some() {
    return None;
  }
  Some(out)
}

/// Parses a PostgreSQL `macaddr8` string, applying EUI-64 expansion (`ff:fe`) on 6-byte inputs.
pub(crate) fn parse_macaddr8(text: &str) -> Result<[u8; 8]> {
  let bytes = text.trim_ascii().as_bytes();
  let mut out = [0_u8; 8];
  let mut count = 0_usize;
  let mut pos = 0_usize;
  let mut spacer: Option<u8> = None;
  while pos < bytes.len() {
    if count >= 8 || pos + 2 > bytes.len() {
      return Err(ProtoError::BadValue("macaddr8"));
    }
    out[count] = parse_hex_pair(&bytes[pos..pos + 2]).ok_or(ProtoError::BadValue("macaddr8"))?;
    count += 1;
    pos += 2;
    if pos < bytes.len() && matches!(bytes[pos], b':' | b'-' | b'.') {
      let sep = bytes[pos];
      if let Some(prev) = spacer {
        if prev != sep {
          return Err(ProtoError::BadValue("macaddr8"));
        }
      } else {
        spacer = Some(sep);
      }
      pos += 1;
      if pos == bytes.len() {
        return Err(ProtoError::BadValue("macaddr8"));
      }
    }
  }
  match count {
    8 => Ok(out),
    6 => Ok([out[0], out[1], out[2], 0xff, 0xfe, out[3], out[4], out[5]]),
    _ => Err(ProtoError::BadValue("macaddr8")),
  }
}

/// Reads PG `macaddr8` wire bytes (8-byte EUI-64 or 6-byte EUI-48 expanded with `ff:fe`).
pub(crate) fn read_macaddr8_binary(raw: &[u8]) -> Result<[u8; 8]> {
  match raw.len() {
    8 => fixed(raw),
    6 => Ok([raw[0], raw[1], raw[2], 0xff, 0xfe, raw[3], raw[4], raw[5]]),
    _ => Err(ProtoError::Eof {
      need: 8,
      got: raw.len(),
    }),
  }
}
