//! Lua values and the `redis.call` reply projection.

use anydb_valkey_proto::RespFrame;
use ihash::{HashMap, HashMapExt};

/// One Lua 5.1 value held by the stack or a table.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum LuaValue {
  /// Lua `nil`.
  #[default]
  Nil,
  /// Lua boolean.
  Bool(bool),
  /// Lua number (the only numeric type in 5.1).
  Number(f64),
  /// Lua string.
  Str(Box<str>),
  /// Lua table.
  Table(Box<LuaTable>),
}

impl LuaValue {
  /// Lua truthiness: only `nil` and `false` are falsy.
  #[inline]
  #[must_use]
  pub const fn truthy(&self) -> bool {
    match self {
      Self::Nil | Self::Bool(false) => false,
      Self::Bool(true) | Self::Number(_) | Self::Str(_) | Self::Table(_) => true,
    }
  }

  /// Lua type name used in diagnostics.
  #[inline]
  #[must_use]
  pub const fn type_name(&self) -> &'static str {
    match self {
      Self::Nil => "nil",
      Self::Bool(_) => "boolean",
      Self::Number(_) => "number",
      Self::Str(_) => "string",
      Self::Table(_) => "table",
    }
  }

  /// Numeric projection used by arithmetic instructions.
  #[inline]
  #[must_use]
  pub const fn as_number(&self) -> Option<f64> {
    match self {
      Self::Number(raw) => Some(*raw),
      Self::Nil | Self::Bool(_) | Self::Str(_) | Self::Table(_) => None,
    }
  }

  /// Projects a Lua value onto a RESP reply frame.
  #[must_use]
  pub fn reply(&self) -> RespFrame<'_> {
    match self {
      Self::Nil => RespFrame::Null,
      Self::Bool(raw) => RespFrame::Bool(*raw),
      Self::Number(raw) => RespFrame::Integer(*raw as i64),
      Self::Str(raw) => RespFrame::Bulk(Some(raw.as_bytes())),
      Self::Table(table) => RespFrame::Array(Some(table.value_li().map(Self::reply).collect())),
    }
  }
}

/// Lua table backed by the project hash map.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LuaTable {
  entry: HashMap<Box<str>, LuaValue>,
}

impl LuaTable {
  /// Builds an empty table.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry: HashMap::new(),
    }
  }

  /// Reads one field.
  #[inline]
  #[must_use]
  pub fn get(&self, key: &str) -> Option<&LuaValue> {
    self.entry.get(key)
  }

  /// Writes one field.
  #[inline]
  pub fn set(&mut self, key: &str, value: LuaValue) {
    self.entry.insert(Box::from(key), value);
  }

  /// Number of fields.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.entry.len()
  }

  /// Whether the table has no field.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entry.is_empty()
  }

  /// Iterates field values in map order.
  #[inline]
  pub fn value_li(&self) -> impl Iterator<Item = &LuaValue> {
    self.entry.values()
  }

  /// Iterates field pairs in map order.
  #[inline]
  pub fn entry_li(&self) -> impl Iterator<Item = (&str, &LuaValue)> {
    self.entry.iter().map(|(key, value)| (key.as_ref(), value))
  }
}
