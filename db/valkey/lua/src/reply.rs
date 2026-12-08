//! Owned RESP replies and the exact Valkey <-> Lua conversion.
//!
//! `RespFrame` borrows the wire buffer, while script results outlive it, so the
//! runtime materializes this owned tree and lets the session encoder copy it
//! into the connection buffer.

use anydb_valkey_proto::{RespFrame, RespVersion};

use crate::{
  rt::number_text,
  value::{LuaKey, LuaTable, LuaValue},
};

/// One owned RESP2/RESP3 reply produced by a script.
#[derive(Debug, Clone, PartialEq)]
pub enum ScriptReply {
  /// RESP3 null (`_`), or a null bulk in RESP2.
  Null,
  /// Null bulk string (`$-1`).
  NullBulk,
  /// Null array (`*-1`).
  NullArray,
  /// RESP3 boolean, or an integer in RESP2.
  Bool(bool),
  /// Integer reply.
  Integer(i64),
  /// RESP3 double.
  Double(f64),
  /// Bulk string.
  Bulk(Vec<u8>),
  /// Simple status string.
  Simple(Vec<u8>),
  /// Error string.
  Error(Vec<u8>),
  /// RESP3 big number.
  BigNumber(Vec<u8>),
  /// RESP3 verbatim string.
  Verbatim(Vec<u8>),
  /// RESP3 blob error.
  BlobError(Vec<u8>),
  /// Ordered array.
  Array(Vec<Self>),
  /// RESP3 set.
  Set(Vec<Self>),
  /// RESP3 map.
  Map(Vec<(Self, Self)>),
}

impl ScriptReply {
  /// Builds a status reply.
  #[inline]
  #[must_use]
  pub fn status(raw: impl Into<Vec<u8>>) -> Self {
    Self::Simple(raw.into())
  }

  /// Builds an error reply.
  #[inline]
  #[must_use]
  pub fn error(raw: impl Into<Vec<u8>>) -> Self {
    Self::Error(raw.into())
  }

  /// Borrows this reply as one protocol frame for the wire encoder.
  #[must_use]
  pub fn as_frame(&self) -> RespFrame<'_> {
    match self {
      Self::Null => RespFrame::Null,
      Self::NullBulk => RespFrame::Bulk(None),
      Self::NullArray => RespFrame::Array(None),
      Self::Bool(raw) => RespFrame::Bool(*raw),
      Self::Integer(raw) => RespFrame::Integer(*raw),
      Self::Double(raw) => RespFrame::Double(*raw),
      Self::Bulk(raw) => RespFrame::Bulk(Some(raw)),
      Self::Simple(raw) => RespFrame::Simple(raw),
      Self::Error(raw) => RespFrame::Error(raw),
      Self::BigNumber(raw) => RespFrame::BigNumber(raw),
      Self::Verbatim(raw) => RespFrame::Verbatim(raw),
      Self::BlobError(raw) => RespFrame::BlobError(raw),
      Self::Array(item_li) => RespFrame::Array(Some(item_li.iter().map(Self::as_frame).collect())),
      Self::Set(item_li) => RespFrame::Set(Some(item_li.iter().map(Self::as_frame).collect())),
      Self::Map(pair_li) => RespFrame::Map(Some(
        pair_li
          .iter()
          .map(|(key, value)| (key.as_frame(), value.as_frame()))
          .collect(),
      )),
    }
  }
}

impl LuaValue {
  /// Projects one script value onto its RESP reply.
  #[must_use]
  pub fn to_reply(&self, version: RespVersion) -> ScriptReply {
    match self {
      Self::Nil | Self::Bool(false) => null_bulk(version),
      Self::Bool(true) => ScriptReply::Integer(1),
      Self::Number(raw) => ScriptReply::Integer(*raw as i64),
      Self::Str(raw) => ScriptReply::Bulk(raw.to_vec()),
      Self::Table(table) => table_reply(table, version),
    }
  }

  /// Converts one RESP reply into the value a script observes.
  #[must_use]
  pub fn from_reply(reply: &ScriptReply, version: RespVersion) -> Self {
    match reply {
      ScriptReply::Null | ScriptReply::NullBulk | ScriptReply::NullArray => Self::Bool(false),
      ScriptReply::Bool(raw) => match version {
        RespVersion::Resp2 => Self::Number(if *raw { 1.0 } else { 0.0 }),
        RespVersion::Resp3 => Self::Bool(*raw),
      },
      ScriptReply::Integer(raw) => Self::Number(*raw as f64),
      ScriptReply::Double(raw) => Self::Number(*raw),
      ScriptReply::Bulk(raw) | ScriptReply::BigNumber(raw) | ScriptReply::Verbatim(raw) => {
        Self::bytes(raw)
      }
      ScriptReply::Simple(raw) => status_table(raw),
      ScriptReply::Error(raw) | ScriptReply::BlobError(raw) => error_table(raw),
      ScriptReply::Array(item_li) | ScriptReply::Set(item_li) => Self::Table(Box::new(
        LuaTable::from_array(item_li.iter().map(|item| Self::from_reply(item, version))),
      )),
      ScriptReply::Map(pair_li) => {
        let mut table = LuaTable::new();
        for (key, value) in pair_li {
          let key = match Self::from_reply(key, version) {
            Self::Str(raw) => LuaKey::Str(raw),
            Self::Number(raw) => LuaKey::number(raw),
            Self::Bool(raw) => LuaKey::Bool(raw),
            Self::Nil | Self::Table(_) => continue,
          };
          table.set_key(key, Self::from_reply(value, version));
        }
        Self::Table(Box::new(table))
      }
    }
  }
}

/// Builds the `{ ok = text }` status table.
#[must_use]
pub fn status_table(raw: &[u8]) -> LuaValue {
  let mut table = LuaTable::new();
  table.set_key(LuaKey::text(b"ok"), LuaValue::bytes(raw));
  LuaValue::Table(Box::new(table))
}

/// Builds the `{ err = text }` error table.
#[must_use]
pub fn error_table(raw: &[u8]) -> LuaValue {
  let mut table = LuaTable::new();
  table.set_key(LuaKey::text(b"err"), LuaValue::bytes(raw));
  LuaValue::Table(Box::new(table))
}

fn null_bulk(version: RespVersion) -> ScriptReply {
  match version {
    RespVersion::Resp2 => ScriptReply::NullBulk,
    RespVersion::Resp3 => ScriptReply::Null,
  }
}

fn table_reply(table: &LuaTable, version: RespVersion) -> ScriptReply {
  if let Some(LuaValue::Str(raw)) = table.get_key(&LuaKey::text(b"err")) {
    return ScriptReply::Error(raw.to_vec());
  }
  if let Some(LuaValue::Str(raw)) = table.get_key(&LuaKey::text(b"ok")) {
    return ScriptReply::Simple(raw.to_vec());
  }
  if let Some(LuaValue::Table(map)) = table.get_key(&LuaKey::text(b"map")) {
    return ScriptReply::Map(
      map
        .entry_li()
        .map(|(key, value)| {
          let key_reply = match key {
            LuaKey::Bool(raw) => ScriptReply::Bulk(raw.to_string().into_bytes()),
            LuaKey::Number(raw) => ScriptReply::Bulk(number_text(*raw).into_bytes()),
            LuaKey::Str(raw) => ScriptReply::Bulk(raw.to_vec()),
          };
          (key_reply, value.to_reply(version))
        })
        .collect(),
    );
  }
  let len = table.array_len();
  let mut item_li = Vec::with_capacity(len);
  for idx in 1..=len {
    let value = table
      .get_key(&LuaKey::number(idx as f64))
      .cloned()
      .unwrap_or_default();
    item_li.push(value.to_reply(version));
  }
  ScriptReply::Array(item_li)
}
