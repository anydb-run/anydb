use alloc::{string::String, vec::Vec};
use core::str;

use crate::{
  error::{Error, Result},
  name::{NameTable, decode_name, encode_name},
  txt::{decode_char_str, decode_txt, encode_char_str, encode_txt},
  types::{EdnsOpt, HEADER_LEN, Header, QType, Question, RData, ResourceRecord},
};

const TCP_LEN_PREFIX: usize = 2;
const SOA_FIXED_LEN: usize = 20;
const SRV_FIXED_LEN: usize = 6;
const TLSA_MIN_LEN: usize = 3;
const CAA_MIN_LEN: usize = 2;
const MAX_CHAR_STR_LEN: usize = u8::MAX as usize;
const RFC8482_CPU: &[u8] = b"RFC8482";

/// Complete DNS message with header and all four sections.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Message {
  pub header: Header,
  pub question_li: Vec<Question>,
  pub answer_li: Vec<ResourceRecord>,
  pub authority_li: Vec<ResourceRecord>,
  pub additional_li: Vec<ResourceRecord>,
}

impl Message {
  /// Encodes the full message without applying a truncation limit.
  pub fn encode(&self) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(64);
    self.encode_inner(None, &mut out)?;
    Ok(out)
  }

  /// Encodes the full message into `out`, reusing its allocation.
  ///
  /// # Errors
  ///
  /// Returns any encoding failure without retaining a partial message.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    self.encode_inner(None, out)
  }

  /// Encodes the message into at most `max_len` bytes.
  ///
  /// When adding a record would exceed `max_len`, that record is rolled back,
  /// the header `TC` bit is set, remaining records are omitted, and section counts
  /// reflect only the entries written.
  pub fn encode_with_limit(&self, max_len: usize) -> Result<Vec<u8>> {
    if max_len < HEADER_LEN {
      return Err(Error::BufferTooSmall);
    }
    let mut out = Vec::with_capacity(max_len.min(512));
    self.encode_inner(Some(max_len), &mut out)?;
    Ok(out)
  }

  /// Encodes the message into at most `max_len` bytes, reusing `out`'s allocation.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BufferTooSmall`] when `max_len` cannot hold a header, or
  /// any encoding failure.
  pub fn encode_with_limit_into(&self, max_len: usize, out: &mut Vec<u8>) -> Result<()> {
    if max_len < HEADER_LEN {
      return Err(Error::BufferTooSmall);
    }
    self.encode_inner(Some(max_len), out)
  }

  fn encode_inner(&self, limit: Option<usize>, out: &mut Vec<u8>) -> Result<()> {
    let res = self.encode_inner_raw(limit, out);
    if res.is_err() {
      out.clear();
    }
    res
  }

  fn encode_inner_raw(&self, limit: Option<usize>, out: &mut Vec<u8>) -> Result<()> {
    out.clear();
    let cap = limit.map_or(64, |n| n.min(512));
    if out.capacity() < cap {
      out.reserve(cap);
    }
    out.resize(HEADER_LEN, 0);

    let mut table = NameTable::new();
    let mut header = self.header;
    let mut qdcount: u16 = 0;
    let mut ancount: u16 = 0;
    let mut nscount: u16 = 0;
    let mut arcount: u16 = 0;
    let mut truncated = false;

    for question in &self.question_li {
      let saved_len = out.len();
      encode_question(question, out, &mut table)?;
      if exceeds_limit(out.len(), limit) {
        rollback(out, &mut table, saved_len);
        truncated = true;
        break;
      }
      qdcount = qdcount.checked_add(1).ok_or(Error::CountOverflow)?;
    }

    if !truncated {
      let section_li = [
        (&self.answer_li, &mut ancount),
        (&self.authority_li, &mut nscount),
        (&self.additional_li, &mut arcount),
      ];
      'outer: for (rr_li, count) in section_li {
        for rr in rr_li {
          let saved_len = out.len();
          encode_rr(rr, out, &mut table)?;
          if exceeds_limit(out.len(), limit) {
            rollback(out, &mut table, saved_len);
            truncated = true;
            break 'outer;
          }
          *count = count.checked_add(1).ok_or(Error::CountOverflow)?;
        }
      }
    }

    if truncated {
      header.set_tc(true);
    }
    header.qdcount = qdcount;
    header.ancount = ancount;
    header.nscount = nscount;
    header.arcount = arcount;

    let mut head = [0u8; HEADER_LEN];
    header.encode(&mut head);
    out[..HEADER_LEN].copy_from_slice(&head);
    Ok(())
  }

  /// Decodes a complete DNS message from wire bytes.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let header = Header::decode(raw)?;
    let mut pos = HEADER_LEN;

    let qd = header.qdcount as usize;
    let an = header.ancount as usize;
    let ns = header.nscount as usize;
    let ar = header.arcount as usize;

    let mut question_li = Vec::with_capacity(qd.min(64));
    for _ in 0..qd {
      let (question, next) = decode_question(raw, pos)?;
      question_li.push(question);
      pos = next;
    }

    let (answer_li, pos) = decode_rr_section(raw, pos, an)?;
    let (authority_li, pos) = decode_rr_section(raw, pos, ns)?;
    let (additional_li, pos) = decode_rr_section(raw, pos, ar)?;

    if pos != raw.len() {
      return Err(Error::TrailingBytes);
    }

    Ok(Self {
      header,
      question_li,
      answer_li,
      authority_li,
      additional_li,
    })
  }
}

/// Builds the minimal RFC 8482 `HINFO` response payload (`CPU = "RFC8482"`, `OS = ""`).
#[inline]
pub fn hinfo_rfc8482() -> RData {
  RData::Hinfo {
    cpu: RFC8482_CPU.to_vec(),
    os: Vec::new(),
  }
}

/// Frames a DNS message with a 2-byte big-endian length prefix for TCP transport.
pub fn encode_tcp_frame(payload: &[u8]) -> Result<Vec<u8>> {
  let len = payload.len();
  if len == 0 || len > u16::MAX as usize {
    return Err(Error::InvalidFrameLen);
  }
  let mut out = Vec::with_capacity(TCP_LEN_PREFIX + len);
  out.extend_from_slice(&(len as u16).to_be_bytes());
  out.extend_from_slice(payload);
  Ok(out)
}

/// Reads the 2-byte big-endian length prefix of a DNS-over-TCP frame.
pub fn decode_tcp_frame_len(raw: &[u8]) -> Result<usize> {
  let prefix = raw.get(..TCP_LEN_PREFIX).ok_or(Error::Truncated)?;
  let len = u16::from_be_bytes([prefix[0], prefix[1]]) as usize;
  if len == 0 {
    return Err(Error::InvalidFrameLen);
  }
  Ok(len)
}

#[inline]
fn exceeds_limit(len: usize, limit: Option<usize>) -> bool {
  limit.is_some_and(|max_len| len > max_len)
}

#[inline]
fn rollback(out: &mut Vec<u8>, table: &mut NameTable, saved_len: usize) {
  out.truncate(saved_len);
  table.invalidate_from(saved_len);
}

fn encode_question(question: &Question, out: &mut Vec<u8>, table: &mut NameTable) -> Result<()> {
  encode_name(&question.name, out, Some(table))?;
  out.extend_from_slice(&question.qtype.to_be_bytes());
  out.extend_from_slice(&question.qclass.to_be_bytes());
  Ok(())
}

fn decode_question(raw: &[u8], pos: usize) -> Result<(Question, usize)> {
  let (name, pos) = decode_name(raw, pos)?;
  let tail = raw.get(pos..pos + 4).ok_or(Error::Truncated)?;
  let qtype = u16::from_be_bytes([tail[0], tail[1]]);
  let qclass = u16::from_be_bytes([tail[2], tail[3]]);
  Ok((
    Question {
      name,
      qtype,
      qclass,
    },
    pos + 4,
  ))
}

fn encode_rr(rr: &ResourceRecord, out: &mut Vec<u8>, table: &mut NameTable) -> Result<()> {
  let (rclass, ttl) = match rr.rdata {
    RData::Opt {
      udp_payload,
      ext_rcode_flags,
      ..
    } => {
      // RFC 6891 requires the OPT owner name to be root.
      out.push(0);
      (udp_payload, ext_rcode_flags)
    }
    _ => {
      encode_name(&rr.name, out, Some(table))?;
      (rr.rclass, rr.ttl)
    }
  };

  out.extend_from_slice(&rr.rtype().to_be_bytes());
  out.extend_from_slice(&rclass.to_be_bytes());
  out.extend_from_slice(&ttl.to_be_bytes());

  let rdlen_pos = out.len();
  out.extend_from_slice(&0u16.to_be_bytes());
  let rd_start = out.len();

  encode_rdata(&rr.rdata, out, table)?;

  let rdlen = out.len() - rd_start;
  if rdlen > u16::MAX as usize {
    return Err(Error::RDataTooLong);
  }
  out[rdlen_pos..rdlen_pos + 2].copy_from_slice(&(rdlen as u16).to_be_bytes());
  Ok(())
}

fn encode_rdata(rdata: &RData, out: &mut Vec<u8>, table: &mut NameTable) -> Result<()> {
  match rdata {
    RData::A(addr) => out.extend_from_slice(addr),
    RData::Aaaa(addr) => out.extend_from_slice(addr),
    RData::Ns(name) | RData::Cname(name) | RData::Ptr(name) => {
      encode_name(name, out, Some(table))?;
    }
    RData::Mx { pref, exchange } => {
      out.extend_from_slice(&pref.to_be_bytes());
      encode_name(exchange, out, Some(table))?;
    }
    RData::Txt(data) => encode_txt(data, out)?,
    RData::Soa {
      mname,
      rname,
      serial,
      refresh,
      retry,
      expire,
      minimum,
    } => {
      encode_name(mname, out, Some(table))?;
      encode_name(rname, out, Some(table))?;
      out.extend_from_slice(&serial.to_be_bytes());
      out.extend_from_slice(&refresh.to_be_bytes());
      out.extend_from_slice(&retry.to_be_bytes());
      out.extend_from_slice(&expire.to_be_bytes());
      out.extend_from_slice(&minimum.to_be_bytes());
    }
    RData::Srv {
      prio,
      weight,
      port,
      target,
    } => {
      out.extend_from_slice(&prio.to_be_bytes());
      out.extend_from_slice(&weight.to_be_bytes());
      out.extend_from_slice(&port.to_be_bytes());
      // RFC 2782 forbids compression for SRV target names.
      encode_name(target, out, None)?;
    }
    RData::Tlsa {
      usage,
      selector,
      matching_type,
      data,
    } => {
      out.push(*usage);
      out.push(*selector);
      out.push(*matching_type);
      out.extend_from_slice(data);
    }
    RData::Caa { flags, tag, value } => {
      if tag.is_empty()
        || tag.len() > MAX_CHAR_STR_LEN
        || !tag.bytes().all(|b| b.is_ascii_alphanumeric())
      {
        return Err(Error::InvalidCaaTag);
      }
      out.push(*flags);
      out.push(tag.len() as u8);
      out.extend_from_slice(tag.as_bytes());
      out.extend_from_slice(value);
    }
    RData::Hinfo { cpu, os } => {
      encode_char_str(cpu, out)?;
      encode_char_str(os, out)?;
    }
    RData::Opt { opt_li, .. } => {
      for opt in opt_li {
        if opt.data.len() > u16::MAX as usize {
          return Err(Error::InvalidOpt);
        }
        out.extend_from_slice(&opt.code.to_be_bytes());
        out.extend_from_slice(&(opt.data.len() as u16).to_be_bytes());
        out.extend_from_slice(&opt.data);
      }
    }
    RData::Raw { data, .. } => out.extend_from_slice(data),
  }
  Ok(())
}

fn decode_rr_section(
  raw: &[u8],
  mut pos: usize,
  count: usize,
) -> Result<(Vec<ResourceRecord>, usize)> {
  let mut rr_li = Vec::with_capacity(count.min(64));
  for _ in 0..count {
    let (rr, next) = decode_rr(raw, pos)?;
    rr_li.push(rr);
    pos = next;
  }
  Ok((rr_li, pos))
}

fn decode_rr(raw: &[u8], pos: usize) -> Result<(ResourceRecord, usize)> {
  let (name, pos) = decode_name(raw, pos)?;
  let fixed_end = pos.checked_add(10).ok_or(Error::Truncated)?;
  let fixed = raw.get(pos..fixed_end).ok_or(Error::Truncated)?;
  let rtype = u16::from_be_bytes([fixed[0], fixed[1]]);
  let rclass = u16::from_be_bytes([fixed[2], fixed[3]]);
  let ttl = u32::from_be_bytes([fixed[4], fixed[5], fixed[6], fixed[7]]);
  let rdlen = u16::from_be_bytes([fixed[8], fixed[9]]) as usize;

  let rd_start = fixed_end;
  let rd_end = rd_start.checked_add(rdlen).ok_or(Error::Truncated)?;
  if rd_end > raw.len() {
    return Err(Error::Truncated);
  }

  let rdata = decode_rdata(raw, &name, RrMeta { rtype, rclass, ttl }, rd_start, rd_end)?;
  Ok((
    ResourceRecord {
      name,
      rclass,
      ttl,
      rdata,
    },
    rd_end,
  ))
}

#[derive(Clone, Copy)]
struct RrMeta {
  rtype: u16,
  rclass: u16,
  ttl: u32,
}

fn decode_rdata(
  raw: &[u8],
  owner: &str,
  meta: RrMeta,
  rd_start: usize,
  rd_end: usize,
) -> Result<RData> {
  let slice = &raw[rd_start..rd_end];
  let Some(qtype) = QType::from_code(meta.rtype) else {
    return Ok(RData::Raw {
      rtype: meta.rtype,
      data: slice.to_vec(),
    });
  };

  match qtype {
    QType::A => {
      let addr: [u8; 4] = slice.try_into().map_err(|_| Error::InvalidRData)?;
      Ok(RData::A(addr))
    }
    QType::Aaaa => {
      let addr: [u8; 16] = slice.try_into().map_err(|_| Error::InvalidRData)?;
      Ok(RData::Aaaa(addr))
    }
    QType::Ns | QType::Cname | QType::Ptr => {
      let (name, end) = decode_name(raw, rd_start)?;
      if end != rd_end {
        return Err(Error::InvalidRData);
      }
      Ok(match qtype {
        QType::Ns => RData::Ns(name),
        QType::Cname => RData::Cname(name),
        _ => RData::Ptr(name),
      })
    }
    QType::Mx => {
      if slice.len() < 3 {
        return Err(Error::InvalidRData);
      }
      let pref = u16::from_be_bytes([slice[0], slice[1]]);
      let (exchange, end) = decode_name(raw, rd_start + 2)?;
      if end != rd_end {
        return Err(Error::InvalidRData);
      }
      Ok(RData::Mx { pref, exchange })
    }
    QType::Txt => Ok(RData::Txt(decode_txt(slice)?)),
    QType::Soa => {
      let (mname, pos) = decode_name(raw, rd_start)?;
      let (rname, pos) = decode_name(raw, pos)?;
      if rd_end.checked_sub(pos) != Some(SOA_FIXED_LEN) {
        return Err(Error::InvalidRData);
      }
      let fixed = &raw[pos..rd_end];
      let read_u32 = |off: usize| {
        u32::from_be_bytes([fixed[off], fixed[off + 1], fixed[off + 2], fixed[off + 3]])
      };
      Ok(RData::Soa {
        mname,
        rname,
        serial: read_u32(0),
        refresh: read_u32(4),
        retry: read_u32(8),
        expire: read_u32(12),
        minimum: read_u32(16),
      })
    }
    QType::Srv => {
      if slice.len() <= SRV_FIXED_LEN {
        return Err(Error::InvalidRData);
      }
      let prio = u16::from_be_bytes([slice[0], slice[1]]);
      let weight = u16::from_be_bytes([slice[2], slice[3]]);
      let port = u16::from_be_bytes([slice[4], slice[5]]);
      let (target, end) = decode_name(raw, rd_start + SRV_FIXED_LEN)?;
      if end != rd_end {
        return Err(Error::InvalidRData);
      }
      Ok(RData::Srv {
        prio,
        weight,
        port,
        target,
      })
    }
    QType::Tlsa => {
      if slice.len() < TLSA_MIN_LEN {
        return Err(Error::InvalidRData);
      }
      Ok(RData::Tlsa {
        usage: slice[0],
        selector: slice[1],
        matching_type: slice[2],
        data: slice[3..].to_vec(),
      })
    }
    QType::Caa => {
      if slice.len() < CAA_MIN_LEN {
        return Err(Error::InvalidRData);
      }
      let flags = slice[0];
      let tag_len = slice[1] as usize;
      let tag_end = 2usize.checked_add(tag_len).ok_or(Error::InvalidRData)?;
      if tag_len == 0 || tag_end > slice.len() {
        return Err(Error::InvalidCaaTag);
      }
      let tag_byte_li = &slice[2..tag_end];
      if !tag_byte_li.iter().all(|b| b.is_ascii_alphanumeric()) {
        return Err(Error::InvalidCaaTag);
      }
      let tag = String::from(str::from_utf8(tag_byte_li).map_err(|_| Error::InvalidCaaTag)?);
      Ok(RData::Caa {
        flags,
        tag,
        value: slice[tag_end..].to_vec(),
      })
    }
    QType::Hinfo => {
      let (cpu, pos) = decode_char_str(raw, rd_start, rd_end)?;
      let (os, end) = decode_char_str(raw, pos, rd_end)?;
      if end != rd_end {
        return Err(Error::InvalidRData);
      }
      Ok(RData::Hinfo {
        cpu: cpu.to_vec(),
        os: os.to_vec(),
      })
    }
    QType::Opt => {
      if !owner.is_empty() {
        return Err(Error::InvalidOpt);
      }
      let mut opt_li = Vec::new();
      let mut pos: usize = 0;
      while pos < slice.len() {
        if pos + 4 > slice.len() {
          return Err(Error::InvalidOpt);
        }
        let code = u16::from_be_bytes([slice[pos], slice[pos + 1]]);
        let len = u16::from_be_bytes([slice[pos + 2], slice[pos + 3]]) as usize;
        pos += 4;
        let end = pos.checked_add(len).ok_or(Error::InvalidOpt)?;
        if end > slice.len() {
          return Err(Error::InvalidOpt);
        }
        opt_li.push(EdnsOpt {
          code,
          data: slice[pos..end].to_vec(),
        });
        pos = end;
      }
      Ok(RData::Opt {
        udp_payload: meta.rclass,
        ext_rcode_flags: meta.ttl,
        opt_li,
      })
    }
    QType::Any => Ok(RData::Raw {
      rtype: meta.rtype,
      data: slice.to_vec(),
    }),
  }
}
