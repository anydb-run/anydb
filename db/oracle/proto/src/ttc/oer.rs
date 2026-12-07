//! `ORA-xxxxx` error status packet codec.

use core::str::from_utf8;

use anydb_oracle_err::{OracleDiag, format_ora_code};

use crate::{
  Error, Reader, Result,
  ttc::{TtcFrame, TtcMsgKind, TtcWriter},
};

/// Length of the SQLSTATE field in an `OER` message.
pub const OER_SQLSTATE_LEN: usize = 5;

/// Oracle error status carried by a TTC error message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OerError<'a> {
  /// Numeric `ORA` number.
  pub vendor_errno: u32,
  /// Five-character SQLSTATE.
  pub sqlstate: &'a str,
  /// Client-visible message.
  pub message: &'a str,
}

impl<'a> OerError<'a> {
  /// Builds the wire diagnostic from a resolved catalogue row.
  #[must_use]
  pub fn from_diag(diag: &OracleDiag) -> OerError<'static> {
    OerError {
      vendor_errno: diag.vendor_errno,
      sqlstate: diag.sqlstate,
      message: diag.message,
    }
  }

  /// Canonical `ORA-xxxxx` spelling derived from the numeric code.
  #[must_use]
  pub fn code(&self) -> String {
    format_ora_code(self.vendor_errno)
  }

  /// Appends the error message to `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadSqlstate`] when the SQLSTATE is not five bytes,
  /// [`Error::TtcFrameTooLarge`] when the message does not fit its prefix, or
  /// the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let sqlstate = self.sqlstate.as_bytes();
    if sqlstate.len() != OER_SQLSTATE_LEN {
      return Err(Error::BadSqlstate("expected five bytes"));
    }
    let mut writer = TtcWriter::begin(TtcMsgKind::Error, out);
    writer.put_u32(self.vendor_errno);
    writer.put_bytes(sqlstate);
    writer.put_sized(self.message.as_bytes())?;
    writer.finish()
  }

  /// Decodes one TTC error message.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadTtcKind`] for another message, [`Error::BadUtf8`] for
  /// non-UTF-8 text, or a truncation and trailing-length failure.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (frame, consumed) = TtcFrame::decode(buf)?;
    if frame.kind != TtcMsgKind::Error {
      return Err(Error::BadTtcKind(frame.kind.as_u8()));
    }
    let mut reader = Reader::new(frame.body);
    let vendor_errno = reader.get_u32()?;
    let raw_state = reader.get_bytes(OER_SQLSTATE_LEN)?;
    let sqlstate = from_utf8(raw_state).map_err(|_| Error::BadUtf8)?;
    let raw_message = reader.get_sized()?;
    let message = from_utf8(raw_message).map_err(|_| Error::BadUtf8)?;
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok((
      Self {
        vendor_errno,
        sqlstate,
        message,
      },
      consumed,
    ))
  }
}
