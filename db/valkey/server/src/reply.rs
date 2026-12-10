//! Owned data-command replies encoded straight onto the wire buffer.
//!
//! Data commands never project through the Lua reply type; they build this
//! owned tree and let the shared session encoder copy it into the connection
//! buffer. Only the Lua boundary converts it back into a script reply.

use anydb_valkey_proto::RespFrame;

/// One owned RESP2/RESP3 reply of a data command.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum OwnedReply {
  /// RESP3 null, or a null bulk in RESP2.
  Null,
  /// Null bulk string.
  NullBulk,
  /// Integer reply.
  Integer(i64),
  /// Bulk string.
  Bulk(Vec<u8>),
  /// Simple status string.
  Simple(Vec<u8>),
  /// Error string.
  Error(Vec<u8>),
  /// Ordered array.
  Array(Vec<Self>),
  /// RESP3 map.
  Map(Vec<(Self, Self)>),
}

impl OwnedReply {
  /// Builds a status reply.
  #[inline]
  #[must_use]
  pub(crate) fn status(raw: impl Into<Vec<u8>>) -> Self {
    Self::Simple(raw.into())
  }

  /// Builds an error reply.
  #[inline]
  #[must_use]
  pub(crate) fn error(raw: impl Into<Vec<u8>>) -> Self {
    Self::Error(raw.into())
  }

  /// Borrows this reply as one protocol frame for the wire encoder.
  #[must_use]
  pub(crate) fn as_frame(&self) -> RespFrame<'_> {
    match self {
      Self::Null => RespFrame::Null,
      Self::NullBulk => RespFrame::Bulk(None),
      Self::Integer(raw) => RespFrame::Integer(*raw),
      Self::Bulk(raw) => RespFrame::Bulk(Some(raw)),
      Self::Simple(raw) => RespFrame::Simple(raw),
      Self::Error(raw) => RespFrame::Error(raw),
      Self::Array(item_li) => RespFrame::Array(Some(item_li.iter().map(Self::as_frame).collect())),
      Self::Map(pair_li) => RespFrame::Map(Some(
        pair_li
          .iter()
          .map(|(key, value)| (key.as_frame(), value.as_frame()))
          .collect(),
      )),
    }
  }
}

impl From<&OwnedReply> for anydb_valkey_lua::ScriptReply {
  fn from(reply: &OwnedReply) -> Self {
    match reply {
      OwnedReply::Null => Self::Null,
      OwnedReply::NullBulk => Self::NullBulk,
      OwnedReply::Integer(raw) => Self::Integer(*raw),
      OwnedReply::Bulk(raw) => Self::Bulk(raw.clone()),
      OwnedReply::Simple(raw) => Self::Simple(raw.clone()),
      OwnedReply::Error(raw) => Self::Error(raw.clone()),
      OwnedReply::Array(item_li) => Self::Array(item_li.iter().map(Self::from).collect()),
      OwnedReply::Map(pair_li) => Self::Map(
        pair_li
          .iter()
          .map(|(key, value)| (Self::from(key), Self::from(value)))
          .collect(),
      ),
    }
  }
}

impl From<OwnedReply> for anydb_valkey_lua::ScriptReply {
  fn from(reply: OwnedReply) -> Self {
    Self::from(&reply)
  }
}
