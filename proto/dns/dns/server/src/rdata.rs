//! Conversion between stored binary RDATA and `dns_wire::ResourceRecord`.

use anydb_dns_core::{RecordRecord, SynthRecord};
use dns_wire::{CLASS_IN, RData, ResourceRecord};

use crate::{
  config::SoaConfig,
  error::{Error, Result},
};

fn decode_wire_name(raw: &[u8], mut pos: usize) -> Result<(String, usize)> {
  let mut label_li = Vec::new();
  let mut wire_len = 1usize;
  loop {
    let Some(&len) = raw.get(pos) else {
      return Err(Error::Config("truncated wire name"));
    };
    pos += 1;
    if len == 0 {
      break;
    }
    if len & 0xC0 != 0 {
      return Err(Error::Config("compressed wire name unsupported"));
    }
    let len = usize::from(len);
    let end = pos
      .checked_add(len)
      .ok_or(Error::Config("wire name overflow"))?;
    let label = raw
      .get(pos..end)
      .ok_or(Error::Config("truncated wire label"))?;
    if label.contains(&0) {
      return Err(Error::Config("nul byte in wire label"));
    }
    wire_len = wire_len
      .checked_add(1 + len)
      .ok_or(Error::Config("wire name overflow"))?;
    if wire_len > dns_wire::MAX_NAME_LEN {
      return Err(Error::Config("wire name too long"));
    }
    label_li
      .push(String::from_utf8(label.to_vec()).map_err(|_| Error::Config("non-utf8 wire label"))?);
    pos = end;
  }
  Ok((label_li.join(".").to_ascii_lowercase(), pos))
}

fn decode_char_str(raw: &[u8], mut pos: usize) -> Result<(&[u8], usize)> {
  let Some(&len) = raw.get(pos) else {
    return Err(Error::Config("truncated char string"));
  };
  pos += 1;
  let end = pos
    .checked_add(usize::from(len))
    .ok_or(Error::Config("char string overflow"))?;
  let slice = raw
    .get(pos..end)
    .ok_or(Error::Config("truncated char string body"))?;
  Ok((slice, end))
}

/// Decodes one stored RDATA byte slice into a typed `dns_wire` value.
pub fn decode_rdata(rtype: u16, raw: &[u8]) -> Result<RData> {
  match rtype {
    1 => {
      let addr: [u8; 4] = raw
        .try_into()
        .map_err(|_| Error::Config("invalid A rdata"))?;
      Ok(RData::A(addr))
    }
    28 => {
      let addr: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::Config("invalid AAAA rdata"))?;
      Ok(RData::Aaaa(addr))
    }
    2 => {
      let (name, end) = decode_wire_name(raw, 0)?;
      if end != raw.len() {
        return Err(Error::Config("trailing NS rdata bytes"));
      }
      Ok(RData::Ns(name))
    }
    5 => {
      let (name, end) = decode_wire_name(raw, 0)?;
      if end != raw.len() {
        return Err(Error::Config("trailing CNAME rdata bytes"));
      }
      Ok(RData::Cname(name))
    }
    12 => {
      let (name, end) = decode_wire_name(raw, 0)?;
      if end != raw.len() {
        return Err(Error::Config("trailing PTR rdata bytes"));
      }
      Ok(RData::Ptr(name))
    }
    15 => {
      if raw.len() < 3 {
        return Err(Error::Config("truncated MX rdata"));
      }
      let pref = u16::from_be_bytes([raw[0], raw[1]]);
      let (exchange, end) = decode_wire_name(raw, 2)?;
      if end != raw.len() {
        return Err(Error::Config("trailing MX rdata bytes"));
      }
      Ok(RData::Mx { pref, exchange })
    }
    16 => Ok(RData::Txt(dns_wire::decode_txt(raw)?)),
    6 => {
      let (mname, pos) = decode_wire_name(raw, 0)?;
      let (rname, pos) = decode_wire_name(raw, pos)?;
      let tail = raw.get(pos..).ok_or(Error::Config("truncated SOA rdata"))?;
      if tail.len() != 20 {
        return Err(Error::Config("invalid SOA rdata length"));
      }
      Ok(RData::Soa {
        mname,
        rname,
        serial: u32::from_be_bytes(tail[0..4].try_into().map_err(|_| Error::Config("soa"))?),
        refresh: u32::from_be_bytes(tail[4..8].try_into().map_err(|_| Error::Config("soa"))?),
        retry: u32::from_be_bytes(tail[8..12].try_into().map_err(|_| Error::Config("soa"))?),
        expire: u32::from_be_bytes(tail[12..16].try_into().map_err(|_| Error::Config("soa"))?),
        minimum: u32::from_be_bytes(tail[16..20].try_into().map_err(|_| Error::Config("soa"))?),
      })
    }
    33 => {
      if raw.len() < 7 {
        return Err(Error::Config("truncated SRV rdata"));
      }
      let prio = u16::from_be_bytes([raw[0], raw[1]]);
      let weight = u16::from_be_bytes([raw[2], raw[3]]);
      let port = u16::from_be_bytes([raw[4], raw[5]]);
      let (target, end) = decode_wire_name(raw, 6)?;
      if end != raw.len() {
        return Err(Error::Config("trailing SRV rdata bytes"));
      }
      Ok(RData::Srv {
        prio,
        weight,
        port,
        target,
      })
    }
    52 => {
      if raw.len() < 3 {
        return Err(Error::Config("truncated TLSA rdata"));
      }
      Ok(RData::Tlsa {
        usage: raw[0],
        selector: raw[1],
        matching_type: raw[2],
        data: raw[3..].to_vec(),
      })
    }
    257 => {
      if raw.len() < 3 {
        return Err(Error::Config("truncated CAA rdata"));
      }
      let flags = raw[0];
      let tag_len = usize::from(raw[1]);
      let tag_end = 2usize
        .checked_add(tag_len)
        .ok_or(Error::Config("CAA tag overflow"))?;
      if tag_len == 0 || tag_end > raw.len() {
        return Err(Error::Config("invalid CAA tag"));
      }
      let tag = &raw[2..tag_end];
      if !tag.iter().all(|b| b.is_ascii_alphanumeric()) {
        return Err(Error::Config("invalid CAA tag"));
      }
      let tag_str =
        String::from_utf8(tag.to_vec()).map_err(|_| Error::Config("invalid CAA tag"))?;
      Ok(RData::Caa {
        flags,
        tag: tag_str,
        value: raw[tag_end..].to_vec(),
      })
    }
    13 => {
      let (cpu, pos) = decode_char_str(raw, 0)?;
      let (os, end) = decode_char_str(raw, pos)?;
      if end != raw.len() {
        return Err(Error::Config("trailing HINFO rdata bytes"));
      }
      Ok(RData::Hinfo {
        cpu: cpu.to_vec(),
        os: os.to_vec(),
      })
    }
    _ => Ok(RData::Raw {
      rtype,
      data: raw.to_vec(),
    }),
  }
}

/// Converts one explicit stored record into a wire resource record.
pub fn record_to_rr(record: &RecordRecord) -> Result<ResourceRecord> {
  Ok(ResourceRecord {
    name: record.owner_norm.clone(),
    rclass: CLASS_IN,
    ttl: record.ttl,
    rdata: decode_rdata(record.rtype, &record.rdata_wire)?,
  })
}

/// Converts one synthesized wire record into a wire resource record.
pub fn synth_to_rr(record: &SynthRecord) -> Result<ResourceRecord> {
  Ok(ResourceRecord {
    name: record.owner_norm.clone(),
    rclass: CLASS_IN,
    ttl: record.ttl,
    rdata: decode_rdata(record.rtype, &record.rdata_wire)?,
  })
}

/// Builds the default negative-cache SOA record for one zone apex.
pub fn default_soa_rr(zone_norm: &str, cfg: &SoaConfig) -> ResourceRecord {
  ResourceRecord {
    name: zone_norm.to_owned(),
    rclass: CLASS_IN,
    ttl: cfg.minimum,
    rdata: RData::Soa {
      mname: cfg.mname.clone(),
      rname: cfg.rname.clone(),
      serial: cfg.serial,
      refresh: cfg.refresh,
      retry: cfg.retry,
      expire: cfg.expire,
      minimum: cfg.minimum,
    },
  }
}

/// Builds a one-record SOA RDATA wire image from structured fields.
pub fn soa_rdata(cfg: &SoaConfig) -> Result<Vec<u8>> {
  let mut out = dns_wire::encode_name_wire(&cfg.mname)?;
  out.extend_from_slice(&dns_wire::encode_name_wire(&cfg.rname)?);
  out.extend_from_slice(&cfg.serial.to_be_bytes());
  out.extend_from_slice(&cfg.refresh.to_be_bytes());
  out.extend_from_slice(&cfg.retry.to_be_bytes());
  out.extend_from_slice(&cfg.expire.to_be_bytes());
  out.extend_from_slice(&cfg.minimum.to_be_bytes());
  Ok(out)
}
