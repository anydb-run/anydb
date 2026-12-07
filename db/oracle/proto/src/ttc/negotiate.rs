//! TTC protocol and data type negotiation messages.

use crate::{
  Error, Reader, Result, TNS_CHARSET_AL32UTF8, TNS_DEFAULT_SDU, TNS_DEFAULT_TDU, TNS_VERSION_315,
  TNS_VERSION_COMPAT, TNS_VERSION_DESIRED, Writer,
};

/// Wire length of one protocol negotiation message.
pub const PROTOCOL_NEGOTIATION_LEN: usize = 18;
/// Wire length of one data type definition.
pub const DATA_TYPE_DEF_LEN: usize = 3;

/// Version, SDU and character set offered by one peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProtocolNegotiation {
  /// Protocol version.
  pub version: u16,
  /// Oldest compatible protocol version.
  pub version_compat: u16,
  /// Service option bits.
  pub service_option: u16,
  /// Oracle character set identifier.
  pub charset_id: u16,
  /// Negotiation flag word.
  pub flag: u16,
  /// Session data unit.
  pub sdu: u16,
  /// Transmission data unit.
  pub tdu: u16,
  /// Native protocol characteristic bits.
  pub nt_proto_characteristic: u16,
  /// Line turnaround value.
  pub line_turnaround: u16,
}

impl Default for ProtocolNegotiation {
  fn default() -> Self {
    Self {
      version: TNS_VERSION_DESIRED,
      version_compat: TNS_VERSION_COMPAT,
      service_option: 0,
      charset_id: TNS_CHARSET_AL32UTF8,
      flag: 0,
      sdu: TNS_DEFAULT_SDU,
      tdu: TNS_DEFAULT_TDU,
      nt_proto_characteristic: 0,
      line_turnaround: 0,
    }
  }
}

impl ProtocolNegotiation {
  /// Whether the peer negotiated the 32-bit TTC length extension.
  #[inline]
  #[must_use]
  pub const fn has_long_ttc_len(&self) -> bool {
    self.version >= TNS_VERSION_315
  }

  /// Encodes the message into exactly [`PROTOCOL_NEGOTIATION_LEN`] bytes.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when `out` is too short.
  pub fn encode_into(&self, out: &mut [u8]) -> Result<()> {
    let mut writer = Writer::new(out);
    for value in [
      self.version,
      self.version_compat,
      self.service_option,
      self.charset_id,
      self.flag,
      self.sdu,
      self.tdu,
      self.nt_proto_characteristic,
      self.line_turnaround,
    ] {
      writer.put_u16(value)?;
    }
    Ok(())
  }

  /// Decodes one protocol negotiation message.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when `buf` is short or
  /// [`Error::BadTtcLength`] when it carries trailing bytes.
  pub fn decode(buf: &[u8]) -> Result<Self> {
    let mut reader = Reader::new(buf);
    let version = reader.get_u16()?;
    let version_compat = reader.get_u16()?;
    let service_option = reader.get_u16()?;
    let charset_id = reader.get_u16()?;
    let flag = reader.get_u16()?;
    let sdu = reader.get_u16()?;
    let tdu = reader.get_u16()?;
    let nt_proto_characteristic = reader.get_u16()?;
    let line_turnaround = reader.get_u16()?;
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok(Self {
      version,
      version_compat,
      service_option,
      charset_id,
      flag,
      sdu,
      tdu,
      nt_proto_characteristic,
      line_turnaround,
    })
  }
}

/// Oracle TTC data type (`Dty`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum Dty {
  /// Variable-length character string.
  Varchar = 1,
  /// Oracle number.
  Number = 2,
  /// Binary integer.
  BinaryInteger = 3,
  /// Binary float.
  Float = 4,
  /// Fixed character string.
  Str = 5,
  /// Long character string.
  Long = 8,
  /// Variable character string.
  Vcs = 9,
  /// Date and time.
  DateTime = 12,
  /// Raw bytes.
  Raw = 23,
  /// Character large object.
  Clob = 112,
  /// Binary large object.
  Blob = 113,
  /// Timestamp with local time zone.
  Timestamp = 180,
  /// Timestamp with time zone.
  TimestampTz = 181,
}

impl Dty {
  /// Wire discriminant of this type.
  #[inline]
  #[must_use]
  pub const fn as_u8(self) -> u8 {
    self as u8
  }

  /// Decodes a wire discriminant.
  #[inline]
  #[must_use]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      1 => Some(Self::Varchar),
      2 => Some(Self::Number),
      3 => Some(Self::BinaryInteger),
      4 => Some(Self::Float),
      5 => Some(Self::Str),
      8 => Some(Self::Long),
      9 => Some(Self::Vcs),
      12 => Some(Self::DateTime),
      23 => Some(Self::Raw),
      112 => Some(Self::Clob),
      113 => Some(Self::Blob),
      180 => Some(Self::Timestamp),
      181 => Some(Self::TimestampTz),
      _ => None,
    }
  }
}

/// One negotiated data type with its precision and scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataTypeDef {
  /// Oracle data type.
  pub dty: Dty,
  /// Precision byte.
  pub precision: u8,
  /// Scale byte.
  pub scale: u8,
}

impl DataTypeDef {
  /// Builds one definition.
  #[inline]
  #[must_use]
  pub const fn new(dty: Dty, precision: u8, scale: u8) -> Self {
    Self {
      dty,
      precision,
      scale,
    }
  }
}

/// Data type negotiation advertised by one peer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataTypeNegotiation {
  /// Advertised type definitions in wire order.
  pub data_type_li: Vec<DataTypeDef>,
}

impl Default for DataTypeNegotiation {
  fn default() -> Self {
    Self {
      data_type_li: vec![
        DataTypeDef::new(Dty::Varchar, 0, 0),
        DataTypeDef::new(Dty::Number, 0, 0),
        DataTypeDef::new(Dty::Raw, 0, 0),
        DataTypeDef::new(Dty::Clob, 0, 0),
        DataTypeDef::new(Dty::Blob, 0, 0),
        DataTypeDef::new(Dty::Timestamp, 0, 0),
      ],
    }
  }
}

impl DataTypeNegotiation {
  /// Whether the peer advertised `dty`.
  #[must_use]
  pub fn contains(&self, dty: Dty) -> bool {
    self.data_type_li.iter().any(|def| def.dty == dty)
  }

  /// Appends the `u16` count and every definition to `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when the count does not fit a `u16`.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let cnt = u16::try_from(self.data_type_li.len())
      .map_err(|_| Error::TtcFrameTooLarge(self.data_type_li.len()))?;
    out.extend_from_slice(&cnt.to_be_bytes());
    for def in &self.data_type_li {
      out.push(def.dty.as_u8());
      out.push(def.precision);
      out.push(def.scale);
    }
    Ok(())
  }

  /// Decodes the count and every definition from `buf`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::NeedBytes`] when a definition is incomplete,
  /// [`Error::BadDty`] for an unknown type and [`Error::BadTtcLength`] when
  /// trailing bytes remain.
  pub fn decode(buf: &[u8]) -> Result<Self> {
    let mut reader = Reader::new(buf);
    let cnt = usize::from(reader.get_u16()?);
    if cnt
      .checked_mul(DATA_TYPE_DEF_LEN)
      .is_none_or(|need| need > reader.remaining())
    {
      return Err(Error::NeedBytes {
        need: cnt.saturating_mul(DATA_TYPE_DEF_LEN),
        got: reader.remaining(),
      });
    }
    let mut data_type_li = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      let raw = reader.get_u8()?;
      let dty = Dty::from_u8(raw).ok_or(Error::BadDty(raw))?;
      data_type_li.push(DataTypeDef::new(dty, reader.get_u8()?, reader.get_u8()?));
    }
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok(Self { data_type_li })
  }
}
