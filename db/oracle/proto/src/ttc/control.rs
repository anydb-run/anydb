//! Transaction, cursor and session control calls.

use crate::{
  Error, Reader, Result,
  ttc::{TtcFunction, TtcRequest},
};

/// Commit or rollback request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransactionRequest {
  /// `OCOMMIT` or `OROLLBACK`.
  pub function: TtcFunction,
  /// Transaction flag byte.
  pub flag: u8,
}

impl TransactionRequest {
  /// Builds a commit or rollback request.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadFunction`] for any other opcode.
  pub fn new(function: TtcFunction, flag: u8) -> Result<Self> {
    if !function.is_transaction() {
      return Err(Error::BadFunction(function.as_u8()));
    }
    Ok(Self { function, flag })
  }

  /// Commit request with no extra flags.
  #[must_use]
  pub const fn commit() -> Self {
    Self {
      function: TtcFunction::Ocommit,
      flag: 0,
    }
  }

  /// Rollback request with no extra flags.
  #[must_use]
  pub const fn rollback() -> Self {
    Self {
      function: TtcFunction::Orollback,
      flag: 0,
    }
  }

  /// Appends the `OCOMMIT` or `OROLLBACK` frame to `out`.
  ///
  /// # Errors
  ///
  /// Returns the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let body = [self.flag];
    TtcRequest {
      function: self.function,
      body: &body,
    }
    .encode_into(out)
  }

  /// Decodes one commit or rollback frame.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadFunction`] for an unrelated opcode or
  /// [`Error::BadTtcLength`] when the body is not one flag byte.
  pub fn decode(buf: &[u8]) -> Result<(Self, usize)> {
    let (request, consumed) = TtcRequest::decode(buf)?;
    if !request.function.is_transaction() {
      return Err(Error::BadFunction(request.function.as_u8()));
    }
    let flag = *request.body.first().ok_or(Error::BadTtcLength)?;
    if request.body.len() != 1 {
      return Err(Error::BadTtcLength);
    }
    Ok((
      Self {
        function: request.function,
        flag,
      },
      consumed,
    ))
  }
}

/// Cursor and session control call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlRequest {
  /// `OOPEN` with the cursor identifier the client allocates.
  Open {
    /// Cursor identifier.
    cursor_id: u16,
  },
  /// `OCLOSE` with the cursor identifier.
  Close {
    /// Cursor identifier.
    cursor_id: u16,
  },
  /// `OPING` liveness probe.
  Ping,
  /// `OLOGOFF` session teardown.
  Logoff,
}

impl ControlRequest {
  /// TTC opcode of this control call.
  #[must_use]
  pub const fn function(&self) -> TtcFunction {
    match self {
      Self::Open { .. } => TtcFunction::Oopen,
      Self::Close { .. } => TtcFunction::Oclose,
      Self::Ping => TtcFunction::Oping,
      Self::Logoff => TtcFunction::Logoff,
    }
  }

  /// Appends the control frame to `out`.
  ///
  /// # Errors
  ///
  /// Returns the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    match self {
      Self::Open { cursor_id } | Self::Close { cursor_id } => {
        let body = cursor_id.to_be_bytes();
        TtcRequest {
          function: self.function(),
          body: &body,
        }
        .encode_into(out)
      }
      Self::Ping | Self::Logoff => TtcRequest {
        function: self.function(),
        body: &[],
      }
      .encode_into(out),
    }
  }

  /// Decodes one control frame.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadFunction`] for an unrelated opcode or
  /// [`Error::BadTtcLength`] when the body does not match the opcode.
  pub fn decode(buf: &[u8]) -> Result<(Self, usize)> {
    let (request, consumed) = TtcRequest::decode(buf)?;
    let call = match request.function {
      TtcFunction::Oopen => {
        let mut reader = Reader::new(request.body);
        let cursor_id = reader.get_u16()?;
        if !reader.is_empty() {
          return Err(Error::BadTtcLength);
        }
        Self::Open { cursor_id }
      }
      TtcFunction::Oclose => {
        let mut reader = Reader::new(request.body);
        let cursor_id = reader.get_u16()?;
        if !reader.is_empty() {
          return Err(Error::BadTtcLength);
        }
        Self::Close { cursor_id }
      }
      TtcFunction::Oping | TtcFunction::Logoff => {
        if !request.body.is_empty() {
          return Err(Error::BadTtcLength);
        }
        if request.function == TtcFunction::Oping {
          Self::Ping
        } else {
          Self::Logoff
        }
      }
      other => return Err(Error::BadFunction(other.as_u8())),
    };
    Ok((call, consumed))
  }
}
