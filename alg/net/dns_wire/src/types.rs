use alloc::{string::String, vec::Vec};

use crate::error::{Error, Result};

/// Fixed length of a DNS message header in bytes.
pub const HEADER_LEN: usize = 12;
/// Recommended maximum EDNS0 UDP payload size (DNS Flag Day 2020).
pub const EDNS_UDP_MAX: u16 = 1232;
/// Maximum length of a single DNS label in bytes.
pub const MAX_LABEL_LEN: usize = 63;
/// Maximum wire length of a complete DNS domain name including the root byte.
pub const MAX_NAME_LEN: usize = 255;
/// Maximum number of compression pointer jumps allowed when decoding one name.
pub const MAX_PTR_JUMP: usize = 16;
/// Internet class code.
pub const CLASS_IN: u16 = 1;

/// Query/Response flag bit (1 = response).
pub const FLAG_QR: u16 = 0x8000;
/// Opcode bit mask inside header flags.
pub const FLAG_OPCODE_MASK: u16 = 0x7800;
/// Authoritative Answer flag bit.
pub const FLAG_AA: u16 = 0x0400;
/// TrunCation flag bit.
pub const FLAG_TC: u16 = 0x0200;
/// Recursion Desired flag bit.
pub const FLAG_RD: u16 = 0x0100;
/// Recursion Available flag bit.
pub const FLAG_RA: u16 = 0x0080;
/// Authentic Data flag bit.
pub const FLAG_AD: u16 = 0x0020;
/// Checking Disabled flag bit.
pub const FLAG_CD: u16 = 0x0010;
/// Base RCODE bit mask inside header flags.
pub const FLAG_RCODE_MASK: u16 = 0x000f;

/// Supported DNS record and query type codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum QType {
  A = 1,
  Ns = 2,
  Cname = 5,
  Soa = 6,
  Ptr = 12,
  Hinfo = 13,
  Mx = 15,
  Txt = 16,
  Aaaa = 28,
  Srv = 33,
  Opt = 41,
  Tlsa = 52,
  Any = 255,
  Caa = 257,
}

impl QType {
  /// Returns the numeric wire type code.
  #[inline]
  pub const fn code(self) -> u16 {
    self as u16
  }

  /// Maps a numeric wire type code to a known [`QType`].
  #[inline]
  pub const fn from_code(code: u16) -> Option<Self> {
    match code {
      1 => Some(Self::A),
      2 => Some(Self::Ns),
      5 => Some(Self::Cname),
      6 => Some(Self::Soa),
      12 => Some(Self::Ptr),
      13 => Some(Self::Hinfo),
      15 => Some(Self::Mx),
      16 => Some(Self::Txt),
      28 => Some(Self::Aaaa),
      33 => Some(Self::Srv),
      41 => Some(Self::Opt),
      52 => Some(Self::Tlsa),
      255 => Some(Self::Any),
      257 => Some(Self::Caa),
      _ => None,
    }
  }
}

/// DNS base response codes carried in the header flags field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum RCode {
  NoError = 0,
  FormErr = 1,
  ServFail = 2,
  NxDomain = 3,
  NotImp = 4,
  Refused = 5,
}

impl RCode {
  /// Returns the numeric 4-bit response code.
  #[inline]
  pub const fn code(self) -> u8 {
    self as u8
  }

  /// Maps a numeric response code to a known [`RCode`].
  #[inline]
  pub const fn from_code(code: u8) -> Option<Self> {
    match code {
      0 => Some(Self::NoError),
      1 => Some(Self::FormErr),
      2 => Some(Self::ServFail),
      3 => Some(Self::NxDomain),
      4 => Some(Self::NotImp),
      5 => Some(Self::Refused),
      _ => None,
    }
  }
}

/// Fixed 12-byte DNS message header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Header {
  pub id: u16,
  pub flags: u16,
  pub qdcount: u16,
  pub ancount: u16,
  pub nscount: u16,
  pub arcount: u16,
}

impl Header {
  #[inline]
  pub const fn is_response(self) -> bool {
    self.flags & FLAG_QR != 0
  }

  #[inline]
  pub const fn set_response(&mut self, val: bool) {
    self.set_flag(FLAG_QR, val);
  }

  #[inline]
  pub const fn opcode(self) -> u8 {
    ((self.flags & FLAG_OPCODE_MASK) >> 11) as u8
  }

  #[inline]
  pub const fn set_opcode(&mut self, opcode: u8) {
    self.flags = (self.flags & !FLAG_OPCODE_MASK) | (((opcode as u16) & 0x0f) << 11);
  }

  #[inline]
  pub const fn is_aa(self) -> bool {
    self.flags & FLAG_AA != 0
  }

  #[inline]
  pub const fn set_aa(&mut self, val: bool) {
    self.set_flag(FLAG_AA, val);
  }

  #[inline]
  pub const fn is_tc(self) -> bool {
    self.flags & FLAG_TC != 0
  }

  #[inline]
  pub const fn set_tc(&mut self, val: bool) {
    self.set_flag(FLAG_TC, val);
  }

  #[inline]
  pub const fn is_rd(self) -> bool {
    self.flags & FLAG_RD != 0
  }

  #[inline]
  pub const fn set_rd(&mut self, val: bool) {
    self.set_flag(FLAG_RD, val);
  }

  #[inline]
  pub const fn set_ra(&mut self, val: bool) {
    self.set_flag(FLAG_RA, val);
  }

  #[inline]
  pub const fn is_ad(self) -> bool {
    self.flags & FLAG_AD != 0
  }

  #[inline]
  pub const fn set_ad(&mut self, val: bool) {
    self.set_flag(FLAG_AD, val);
  }

  #[inline]
  pub const fn rcode_raw(self) -> u8 {
    (self.flags & FLAG_RCODE_MASK) as u8
  }

  #[inline]
  pub const fn rcode(self) -> Option<RCode> {
    RCode::from_code(self.rcode_raw())
  }

  #[inline]
  pub const fn set_rcode(&mut self, rcode: RCode) {
    self.flags = (self.flags & !FLAG_RCODE_MASK) | (rcode.code() as u16);
  }

  #[inline]
  const fn set_flag(&mut self, mask: u16, val: bool) {
    if val {
      self.flags |= mask;
    } else {
      self.flags &= !mask;
    }
  }

  /// Writes the header into a 12-byte big-endian buffer.
  #[inline]
  pub fn encode(&self, out: &mut [u8; HEADER_LEN]) {
    out[0..2].copy_from_slice(&self.id.to_be_bytes());
    out[2..4].copy_from_slice(&self.flags.to_be_bytes());
    out[4..6].copy_from_slice(&self.qdcount.to_be_bytes());
    out[6..8].copy_from_slice(&self.ancount.to_be_bytes());
    out[8..10].copy_from_slice(&self.nscount.to_be_bytes());
    out[10..12].copy_from_slice(&self.arcount.to_be_bytes());
  }

  /// Decodes a 12-byte big-endian header from the start of `raw`.
  #[inline]
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let head = raw.get(..HEADER_LEN).ok_or(Error::Truncated)?;
    let read_u16 = |offset: usize| u16::from_be_bytes([head[offset], head[offset + 1]]);
    Ok(Self {
      id: read_u16(0),
      flags: read_u16(2),
      qdcount: read_u16(4),
      ancount: read_u16(6),
      nscount: read_u16(8),
      arcount: read_u16(10),
    })
  }
}

/// DNS question section entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Question {
  pub name: String,
  pub qtype: u16,
  pub qclass: u16,
}

/// Single EDNS0 option carried inside an `OPT` pseudo-record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EdnsOpt {
  pub code: u16,
  pub data: Vec<u8>,
}

/// DNS resource record.
///
/// For [`RData::Opt`], `name` is always encoded as root (`.`), `rclass` carries
/// `udp_payload`, and `ttl` carries `ext_rcode_flags`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResourceRecord {
  pub name: String,
  pub rclass: u16,
  pub ttl: u32,
  pub rdata: RData,
}

impl ResourceRecord {
  /// Returns the numeric record type matching `self.rdata`.
  #[inline]
  pub const fn rtype(&self) -> u16 {
    self.rdata.rtype()
  }

  /// Constructs an EDNS0 `OPT` pseudo-record with the canonical root owner name.
  #[inline]
  pub const fn opt(udp_payload: u16, ext_rcode_flags: u32, opt_li: Vec<EdnsOpt>) -> Self {
    Self {
      name: String::new(),
      rclass: udp_payload,
      ttl: ext_rcode_flags,
      rdata: RData::Opt {
        udp_payload,
        ext_rcode_flags,
        opt_li,
      },
    }
  }
}

/// Decoded DNS resource record payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RData {
  A([u8; 4]),
  Aaaa([u8; 16]),
  Ns(String),
  Cname(String),
  Ptr(String),
  Mx {
    pref: u16,
    exchange: String,
  },
  Txt(Vec<u8>),
  Soa {
    mname: String,
    rname: String,
    serial: u32,
    refresh: u32,
    retry: u32,
    expire: u32,
    minimum: u32,
  },
  Srv {
    prio: u16,
    weight: u16,
    port: u16,
    target: String,
  },
  Tlsa {
    usage: u8,
    selector: u8,
    matching_type: u8,
    data: Vec<u8>,
  },
  Caa {
    flags: u8,
    tag: String,
    value: Vec<u8>,
  },
  Hinfo {
    cpu: Vec<u8>,
    os: Vec<u8>,
  },
  Opt {
    udp_payload: u16,
    ext_rcode_flags: u32,
    opt_li: Vec<EdnsOpt>,
  },
  Raw {
    rtype: u16,
    data: Vec<u8>,
  },
}

impl RData {
  /// Returns the numeric DNS record type code for this payload.
  #[inline]
  pub const fn rtype(&self) -> u16 {
    match self {
      Self::A(_) => QType::A.code(),
      Self::Aaaa(_) => QType::Aaaa.code(),
      Self::Ns(_) => QType::Ns.code(),
      Self::Cname(_) => QType::Cname.code(),
      Self::Ptr(_) => QType::Ptr.code(),
      Self::Mx { .. } => QType::Mx.code(),
      Self::Txt(_) => QType::Txt.code(),
      Self::Soa { .. } => QType::Soa.code(),
      Self::Srv { .. } => QType::Srv.code(),
      Self::Tlsa { .. } => QType::Tlsa.code(),
      Self::Caa { .. } => QType::Caa.code(),
      Self::Hinfo { .. } => QType::Hinfo.code(),
      Self::Opt { .. } => QType::Opt.code(),
      Self::Raw { rtype, .. } => *rtype,
    }
  }
}
