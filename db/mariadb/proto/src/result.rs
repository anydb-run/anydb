//! `OK`, `ERR` and `EOF` result frames.

use anydb_mariadb_err::Error as MariaDbError;

use crate::{
  buf::{Reader, read_lenenc_int, write_lenenc_int, write_u16_le},
  error::{Error, Result},
};

/// Header byte of an OK packet.
pub const OK_HEADER: u8 = 0x00;
/// Header byte of an EOF packet.
pub const EOF_HEADER: u8 = 0xfe;
/// Header byte of an ERR packet.
pub const ERR_HEADER: u8 = 0xff;

/// `ER_UNKNOWN_ERROR` used when no native diagnostic is available.
pub const ER_UNKNOWN_ERROR: u16 = 1105;
/// Generic SQLSTATE used with [`ER_UNKNOWN_ERROR`].
pub const SQLSTATE_GENERAL_ERROR: &[u8; 5] = b"HY000";
/// Message used with [`ER_UNKNOWN_ERROR`].
pub const UNKNOWN_ERROR_MESSAGE: &[u8] = b"Unknown error";

/// Shortest payload MySQL treats as an OK packet despite the `0xfe` header.
pub const DEPRECATE_EOF_MIN_LEN: usize = 9;

/// Whether `payload` is a legacy EOF packet rather than a deprecated-EOF OK.
#[must_use]
pub fn is_eof_packet(payload: &[u8]) -> bool {
  payload.first() == Some(&EOF_HEADER) && payload.len() < DEPRECATE_EOF_MIN_LEN
}

/// OK packet, also used as the deprecate-EOF result terminator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OkPacket<'a> {
  /// Header byte: [`OK_HEADER`] or [`EOF_HEADER`].
  pub header: u8,
  /// Affected row count.
  pub affected_row: u64,
  /// Last inserted auto-increment value.
  pub last_insert_id: u64,
  /// Server status bits.
  pub status: u16,
  /// Warning count.
  pub warning_count: u16,
  /// Opaque trailing info or session state data.
  pub info: &'a [u8],
}

impl<'a> OkPacket<'a> {
  /// Builds a plain OK packet.
  #[must_use]
  pub const fn new(affected_row: u64, last_insert_id: u64, status: u16) -> Self {
    Self {
      header: OK_HEADER,
      affected_row,
      last_insert_id,
      status,
      warning_count: 0,
      info: &[],
    }
  }

  /// Builds the deprecate-EOF result terminator.
  #[must_use]
  pub const fn eof(status: u16) -> Self {
    Self {
      header: EOF_HEADER,
      affected_row: 0,
      last_insert_id: 0,
      status,
      warning_count: 0,
      info: &[],
    }
  }

  /// Decodes the packet body.
  ///
  /// # Errors
  ///
  /// Returns an error for an unknown header or a malformed length-encoded
  /// integer. Call [`is_eof_packet`] first for a peer that has not negotiated
  /// `CLIENT_DEPRECATE_EOF`.
  pub fn decode(body: &'a [u8]) -> Result<Self> {
    let mut r = Reader::new(body);
    let header = r.u8()?;
    if header != OK_HEADER && header != EOF_HEADER {
      return Err(Error::BadValue("OK packet header"));
    }
    let affected_row = read_lenenc_int(&mut r)?;
    let last_insert_id = read_lenenc_int(&mut r)?;
    let status = r.u16_le()?;
    let warning_count = r.u16_le()?;
    Ok(Self {
      header,
      affected_row,
      last_insert_id,
      status,
      warning_count,
      info: r.rest(),
    })
  }

  /// Encodes the packet body.
  pub fn encode(&self, out: &mut Vec<u8>) {
    out.push(self.header);
    write_lenenc_int(out, self.affected_row);
    write_lenenc_int(out, self.last_insert_id);
    write_u16_le(out, self.status);
    write_u16_le(out, self.warning_count);
    out.extend_from_slice(self.info);
  }
}

/// Legacy EOF packet used before `CLIENT_DEPRECATE_EOF`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EofPacket {
  /// Warning count.
  pub warning_count: u16,
  /// Server status bits.
  pub status: u16,
}

impl EofPacket {
  /// Builds an EOF packet.
  #[must_use]
  pub const fn new(warning_count: u16, status: u16) -> Self {
    Self {
      warning_count,
      status,
    }
  }

  /// Decodes the packet body.
  ///
  /// # Errors
  ///
  /// Returns an error for a wrong header or a payload that is not five bytes.
  pub fn decode(body: &[u8]) -> Result<Self> {
    let mut r = Reader::new(body);
    if r.u8()? != EOF_HEADER {
      return Err(Error::BadValue("EOF packet header"));
    }
    let warning_count = r.u16_le()?;
    let status = r.u16_le()?;
    r.finish()?;
    Ok(Self {
      warning_count,
      status,
    })
  }

  /// Encodes the packet body.
  pub fn encode(&self, out: &mut Vec<u8>) {
    out.push(EOF_HEADER);
    write_u16_le(out, self.warning_count);
    write_u16_le(out, self.status);
  }
}

/// ERR packet carrying a native error code, SQLSTATE and message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrPacket<'a> {
  /// Native MariaDB error number.
  pub code: u16,
  /// Five-byte SQLSTATE, or empty when the peer did not send one.
  pub sqlstate: &'a [u8],
  /// Human readable message bytes.
  pub message: &'a [u8],
}

impl<'a> ErrPacket<'a> {
  /// Builds an ERR packet.
  #[must_use]
  pub const fn new(code: u16, sqlstate: &'a [u8], message: &'a [u8]) -> Self {
    Self {
      code,
      sqlstate,
      message,
    }
  }

  /// Maps a native MariaDB diagnostic onto the wire error frame.
  #[must_use]
  pub fn from_error(err: &MariaDbError) -> ErrPacket<'static> {
    match err {
      MariaDbError::Native {
        code,
        vendor_errno,
        message,
      } => {
        let wire_code = u16::try_from(*vendor_errno).unwrap_or(ER_UNKNOWN_ERROR);
        let sqlstate = if code.len() == SQLSTATE_GENERAL_ERROR.len() {
          code.as_bytes()
        } else {
          SQLSTATE_GENERAL_ERROR
        };
        ErrPacket {
          code: wire_code,
          sqlstate,
          message: message.as_bytes(),
        }
      }
      MariaDbError::Base(_) => ErrPacket {
        code: ER_UNKNOWN_ERROR,
        sqlstate: SQLSTATE_GENERAL_ERROR,
        message: UNKNOWN_ERROR_MESSAGE,
      },
    }
  }

  /// Decodes the packet body.
  ///
  /// # Errors
  ///
  /// Returns an error for a wrong header, a truncated code, or a SQLSTATE
  /// marker without five state bytes.
  pub fn decode(body: &'a [u8]) -> Result<Self> {
    let mut r = Reader::new(body);
    if r.u8()? != ERR_HEADER {
      return Err(Error::BadValue("ERR packet header"));
    }
    let code = r.u16_le()?;
    let sqlstate = if r.peek() == Some(b'#') {
      r.skip(1)?;
      r.take(SQLSTATE_GENERAL_ERROR.len())?
    } else {
      &[]
    };
    Ok(Self {
      code,
      sqlstate,
      message: r.rest(),
    })
  }

  /// Encodes the packet body.
  ///
  /// # Errors
  ///
  /// Returns an error when a non-empty SQLSTATE is not five bytes.
  pub fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
    if !self.sqlstate.is_empty() && self.sqlstate.len() != SQLSTATE_GENERAL_ERROR.len() {
      return Err(Error::BadValue("ERR packet SQLSTATE length"));
    }
    out.push(ERR_HEADER);
    write_u16_le(out, self.code);
    if !self.sqlstate.is_empty() {
      out.push(b'#');
      out.extend_from_slice(self.sqlstate);
    }
    out.extend_from_slice(self.message);
    Ok(())
  }
}
