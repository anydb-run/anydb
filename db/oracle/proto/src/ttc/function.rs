//! TTC function opcodes and request envelope.

use crate::{
  Error, Result,
  ttc::{TtcFrame, TtcMsgKind, TtcWriter},
};

/// `OLOGOFF` closes the session.
pub const TTC_FUNC_LOGOFF: u8 = 4;
/// `OCLOSE` closes a cursor.
pub const TTC_FUNC_OCLOSE: u8 = 9;
/// `OALL8` parses, binds, executes and fetches.
pub const TTC_FUNC_OALL8: u8 = 11;
/// `OCOMMIT` commits the current transaction.
pub const TTC_FUNC_OCOMMIT: u8 = 14;
/// `OPING` checks liveness.
pub const TTC_FUNC_OPING: u8 = 19;
/// `OROLLBACK` rolls the current transaction back.
pub const TTC_FUNC_OROLLBACK: u8 = 20;
/// `OOPEN` opens a cursor.
pub const TTC_FUNC_OOPEN: u8 = 22;
/// `OCILobRead2` reads a large object chunk.
pub const TTC_FUNC_LOB_READ2: u8 = 46;
/// `OCILobWrite2` writes a large object chunk.
pub const TTC_FUNC_LOB_WRITE2: u8 = 47;
/// `O5LOGON` authenticates a pre-12c client.
pub const TTC_FUNC_O5LOGON: u8 = 115;
/// Authentication phase one exchanges the session key.
pub const TTC_FUNC_AUTH_PHASE_ONE: u8 = 118;
/// `O7LOGON` authenticates a 12c-and-later client.
pub const TTC_FUNC_O7LOGON: u8 = 119;

/// TTC function opcode carried by a function message.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TtcFunction {
  /// Session logout.
  Logoff,
  /// Cursor close.
  Oclose,
  /// Parse, bind, execute and fetch.
  Oall8,
  /// Transaction commit.
  Ocommit,
  /// Liveness ping.
  Oping,
  /// Transaction rollback.
  Orollback,
  /// Cursor open.
  Oopen,
  /// Large object read.
  LobRead2,
  /// Large object write.
  LobWrite2,
  /// Pre-12c authentication.
  O5Logon,
  /// Authentication phase one.
  AuthPhaseOne,
  /// 12c-and-later authentication.
  O7Logon,
}

impl TtcFunction {
  /// Wire opcode of this function.
  #[inline]
  #[must_use]
  pub const fn as_u8(self) -> u8 {
    match self {
      Self::Logoff => TTC_FUNC_LOGOFF,
      Self::Oclose => TTC_FUNC_OCLOSE,
      Self::Oall8 => TTC_FUNC_OALL8,
      Self::Ocommit => TTC_FUNC_OCOMMIT,
      Self::Oping => TTC_FUNC_OPING,
      Self::Orollback => TTC_FUNC_OROLLBACK,
      Self::Oopen => TTC_FUNC_OOPEN,
      Self::LobRead2 => TTC_FUNC_LOB_READ2,
      Self::LobWrite2 => TTC_FUNC_LOB_WRITE2,
      Self::O5Logon => TTC_FUNC_O5LOGON,
      Self::AuthPhaseOne => TTC_FUNC_AUTH_PHASE_ONE,
      Self::O7Logon => TTC_FUNC_O7LOGON,
    }
  }

  /// Decodes a wire opcode.
  #[inline]
  #[must_use]
  pub const fn from_u8(raw: u8) -> Option<Self> {
    match raw {
      TTC_FUNC_LOGOFF => Some(Self::Logoff),
      TTC_FUNC_OCLOSE => Some(Self::Oclose),
      TTC_FUNC_OALL8 => Some(Self::Oall8),
      TTC_FUNC_OCOMMIT => Some(Self::Ocommit),
      TTC_FUNC_OPING => Some(Self::Oping),
      TTC_FUNC_OROLLBACK => Some(Self::Orollback),
      TTC_FUNC_OOPEN => Some(Self::Oopen),
      TTC_FUNC_LOB_READ2 => Some(Self::LobRead2),
      TTC_FUNC_LOB_WRITE2 => Some(Self::LobWrite2),
      TTC_FUNC_O5LOGON => Some(Self::O5Logon),
      TTC_FUNC_AUTH_PHASE_ONE => Some(Self::AuthPhaseOne),
      TTC_FUNC_O7LOGON => Some(Self::O7Logon),
      _ => None,
    }
  }

  /// Whether this opcode starts or ends a transaction.
  #[inline]
  #[must_use]
  pub const fn is_transaction(self) -> bool {
    matches!(self, Self::Ocommit | Self::Orollback)
  }

  /// Whether this opcode authenticates a session.
  #[inline]
  #[must_use]
  pub const fn is_auth(self) -> bool {
    matches!(self, Self::O5Logon | Self::O7Logon | Self::AuthPhaseOne)
  }
}

/// One function call borrowing its body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TtcRequest<'a> {
  /// Called function.
  pub function: TtcFunction,
  /// Function body following the opcode byte.
  pub body: &'a [u8],
}

impl<'a> TtcRequest<'a> {
  /// Appends the function frame to `out`.
  ///
  /// # Errors
  ///
  /// Returns the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let mut writer = TtcWriter::begin(TtcMsgKind::Function, out);
    writer.put_u8(self.function.as_u8());
    writer.put_bytes(self.body);
    writer.finish()
  }

  /// Decodes one function frame and reports the bytes consumed.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadTtcKind`] for a non-function frame,
  /// [`Error::NeedBytes`] for a missing opcode and [`Error::BadFunction`] for
  /// an unknown opcode.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (frame, consumed) = TtcFrame::decode(buf)?;
    if frame.kind != TtcMsgKind::Function {
      return Err(Error::BadTtcKind(frame.kind.as_u8()));
    }
    let opcode = *frame
      .body
      .first()
      .ok_or(Error::NeedBytes { need: 1, got: 0 })?;
    let function = TtcFunction::from_u8(opcode).ok_or(Error::BadFunction(opcode))?;
    Ok((
      Self {
        function,
        body: &frame.body[1..],
      },
      consumed,
    ))
  }
}
