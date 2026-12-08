//! Dehydratable PL/SQL package session state.
//!
//! A package keeps mutable variables for the lifetime of one session. The
//! `IdleConnPool` may park that session and release the worker, so the values
//! are serialized into an explicit [`PackageState`] and restored on resume.
//! Decoding validates every length and count before allocating, which keeps a
//! corrupt or hostile payload from forcing a large allocation.

use core::str::from_utf8;
use std::collections::BTreeMap;

use anydb_base::OwnedDatum;

use crate::{Error, Result};

/// Maximum serialized package state size.
pub const MAX_PACKAGE_STATE_BYTES: usize = 1 << 20;

/// Maximum number of package variables in one state.
pub const MAX_PACKAGE_VAR_CNT: usize = 4096;

/// Maximum package or variable name length.
pub const MAX_PACKAGE_NAME_BYTES: usize = 256;

/// Maximum encoded text or byte string length.
pub const MAX_PACKAGE_TEXT_BYTES: usize = 1 << 16;

const MAGIC: [u8; 4] = *b"APLS";
const VERSION: u8 = 1;

/// Serializable variables of one package instance.
#[derive(Debug, Clone, PartialEq)]
pub struct PackageState {
  name: String,
  initialized: bool,
  var_li: BTreeMap<String, OwnedDatum>,
}

impl PackageState {
  /// Creates an empty state for `name`.
  #[must_use]
  pub fn new(name: impl Into<String>) -> Self {
    Self {
      name: name.into(),
      initialized: false,
      var_li: BTreeMap::new(),
    }
  }

  /// Package name.
  #[must_use]
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Whether the package initialization block has run.
  #[must_use]
  pub fn is_initialized(&self) -> bool {
    self.initialized
  }

  /// Records that the package initialization block has run.
  pub fn set_initialized(&mut self, initialized: bool) {
    self.initialized = initialized;
  }

  /// Value of one package variable.
  #[must_use]
  pub fn get(&self, name: &str) -> Option<&OwnedDatum> {
    self.var_li.get(name)
  }

  /// Whether one package variable is stored.
  #[must_use]
  pub fn contains(&self, name: &str) -> bool {
    self.var_li.contains_key(name)
  }

  /// Number of stored variables.
  #[must_use]
  pub fn len(&self) -> usize {
    self.var_li.len()
  }

  /// Whether no variable is stored.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.var_li.is_empty()
  }

  /// Iterates stored variables in name order.
  pub fn iter(&self) -> impl Iterator<Item = (&str, &OwnedDatum)> {
    self
      .var_li
      .iter()
      .map(|(name, value)| (name.as_str(), value))
  }

  /// Stores one package variable value.
  pub fn set(&mut self, name: impl Into<String>, value: OwnedDatum) -> Result<()> {
    let name = name.into();
    if name.len() > MAX_PACKAGE_NAME_BYTES {
      return Err(Error::StateTooLarge("package variable name"));
    }
    if !self.var_li.contains_key(&name) && self.var_li.len() >= MAX_PACKAGE_VAR_CNT {
      return Err(Error::StateTooLarge("package variable count"));
    }
    self.var_li.insert(name, value);
    Ok(())
  }

  /// Encodes the state into its canonical byte form.
  pub fn encode(&self) -> Result<Vec<u8>> {
    if self.name.len() > MAX_PACKAGE_NAME_BYTES {
      return Err(Error::StateTooLarge("package name"));
    }
    if self.var_li.len() > MAX_PACKAGE_VAR_CNT {
      return Err(Error::StateTooLarge("package variable count"));
    }
    let mut out = Vec::with_capacity(64);
    out.extend_from_slice(&MAGIC);
    out.push(VERSION);
    write_name(&mut out, &self.name)?;
    out.push(u8::from(self.initialized));
    write_u16(&mut out, self.var_li.len())?;
    for (name, value) in &self.var_li {
      if out.len() >= MAX_PACKAGE_STATE_BYTES {
        return Err(Error::StateTooLarge("package state bytes"));
      }
      write_name(&mut out, name)?;
      encode_datum(&mut out, value)?;
    }
    if out.len() > MAX_PACKAGE_STATE_BYTES {
      return Err(Error::StateTooLarge("package state bytes"));
    }
    Ok(out)
  }

  /// Decodes a state produced by [`Self::encode`].
  pub fn decode(bytes: &[u8]) -> Result<Self> {
    if bytes.len() > MAX_PACKAGE_STATE_BYTES {
      return Err(Error::StateTooLarge("package state bytes"));
    }
    let mut reader = Reader::new(bytes);
    let magic = reader.take(4)?;
    if magic != MAGIC {
      return Err(Error::StateCorrupt("bad magic"));
    }
    if reader.u8()? != VERSION {
      return Err(Error::StateCorrupt("unsupported version"));
    }
    let name = reader.name()?;
    let initialized = match reader.u8()? {
      0 => false,
      1 => true,
      _ => return Err(Error::StateCorrupt("bad initialization flag")),
    };
    let count = usize::from(reader.u16()?);
    if count > MAX_PACKAGE_VAR_CNT {
      return Err(Error::StateTooLarge("package variable count"));
    }
    if count.saturating_mul(3) > reader.remaining() {
      return Err(Error::StateCorrupt("variable count exceeds payload"));
    }
    let mut var_li = BTreeMap::new();
    for _ in 0..count {
      let var_name = reader.name()?;
      if var_li.contains_key(&var_name) {
        return Err(Error::StateCorrupt("duplicate variable name"));
      }
      let value = decode_datum(&mut reader)?;
      var_li.insert(var_name, value);
    }
    if reader.remaining() != 0 {
      return Err(Error::StateCorrupt("trailing bytes"));
    }
    Ok(Self {
      name,
      initialized,
      var_li,
    })
  }
}

fn write_name(out: &mut Vec<u8>, name: &str) -> Result<()> {
  if name.len() > MAX_PACKAGE_NAME_BYTES {
    return Err(Error::StateTooLarge("package variable name"));
  }
  ensure_room(out, name.len().saturating_add(2))?;
  write_u16(out, name.len())?;
  out.extend_from_slice(name.as_bytes());
  Ok(())
}

fn ensure_room(out: &[u8], extra: usize) -> Result<()> {
  if out.len().saturating_add(extra) > MAX_PACKAGE_STATE_BYTES {
    return Err(Error::StateTooLarge("package state bytes"));
  }
  Ok(())
}

fn write_u16(out: &mut Vec<u8>, value: usize) -> Result<()> {
  let value = u16::try_from(value).map_err(|_| Error::StateTooLarge("encoded length"))?;
  out.extend_from_slice(&value.to_le_bytes());
  Ok(())
}

fn encode_datum(out: &mut Vec<u8>, value: &OwnedDatum) -> Result<()> {
  match value {
    OwnedDatum::Null => out.push(0),
    OwnedDatum::Bool(inner) => {
      out.push(1);
      out.push(u8::from(*inner));
    }
    OwnedDatum::Int1(inner) => {
      out.push(2);
      out.push(*inner as u8);
    }
    OwnedDatum::Int2(inner) => {
      out.push(3);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    OwnedDatum::Int4(inner) => {
      out.push(4);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    OwnedDatum::Int8(inner) => {
      out.push(5);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    OwnedDatum::Int128(inner) => {
      out.push(6);
      out.extend_from_slice(&inner.get().to_le_bytes());
    }
    OwnedDatum::Uint1(inner) => {
      out.push(7);
      out.push(*inner);
    }
    OwnedDatum::Uint2(inner) => {
      out.push(8);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    OwnedDatum::Uint4(inner) => {
      out.push(9);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    OwnedDatum::Uint8(inner) => {
      out.push(10);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    OwnedDatum::Uint128(inner) => {
      out.push(11);
      out.extend_from_slice(&inner.get().to_le_bytes());
    }
    OwnedDatum::Float4(inner) => {
      out.push(12);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    OwnedDatum::Float8(inner) => {
      out.push(13);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    OwnedDatum::Text(text) => {
      out.push(14);
      write_text(out, text.as_bytes())?;
    }
    OwnedDatum::Bytea(blob) => {
      out.push(15);
      write_text(out, blob.as_slice())?;
    }
    OwnedDatum::Oid(inner) => {
      out.push(16);
      out.extend_from_slice(&inner.to_le_bytes());
    }
    _ => return Err(Error::StateDatum),
  }
  Ok(())
}

fn write_text(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
  if bytes.len() > MAX_PACKAGE_TEXT_BYTES {
    return Err(Error::StateTooLarge("package text bytes"));
  }
  let len = u32::try_from(bytes.len()).map_err(|_| Error::StateTooLarge("package text bytes"))?;
  ensure_room(out, bytes.len().saturating_add(4))?;
  out.extend_from_slice(&len.to_le_bytes());
  out.extend_from_slice(bytes);
  Ok(())
}

fn decode_datum(reader: &mut Reader<'_>) -> Result<OwnedDatum> {
  let tag = reader.u8()?;
  let value = match tag {
    0 => OwnedDatum::Null,
    1 => OwnedDatum::Bool(reader.u8()? != 0),
    2 => OwnedDatum::Int1(reader.u8()? as i8),
    3 => OwnedDatum::Int2(i16::from_le_bytes(reader.array()?)),
    4 => OwnedDatum::Int4(i32::from_le_bytes(reader.array()?)),
    5 => OwnedDatum::Int8(i64::from_le_bytes(reader.array()?)),
    6 => OwnedDatum::Int128(i128::from_le_bytes(reader.array()?).into()),
    7 => OwnedDatum::Uint1(reader.u8()?),
    8 => OwnedDatum::Uint2(u16::from_le_bytes(reader.array()?)),
    9 => OwnedDatum::Uint4(u32::from_le_bytes(reader.array()?)),
    10 => OwnedDatum::Uint8(u64::from_le_bytes(reader.array()?)),
    11 => OwnedDatum::Uint128(u128::from_le_bytes(reader.array()?).into()),
    12 => OwnedDatum::Float4(f32::from_le_bytes(reader.array()?)),
    13 => OwnedDatum::Float8(f64::from_le_bytes(reader.array()?)),
    14 => OwnedDatum::Text(
      from_utf8(reader.text()?)
        .map_err(|_| Error::StateCorrupt("text is not UTF-8"))?
        .to_owned()
        .into(),
    ),
    15 => OwnedDatum::Bytea(reader.text()?.to_vec().into()),
    16 => OwnedDatum::Oid(u32::from_le_bytes(reader.array()?)),
    _ => return Err(Error::StateCorrupt("unknown datum tag")),
  };
  Ok(value)
}

struct Reader<'a> {
  buf: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  fn new(buf: &'a [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  fn remaining(&self) -> usize {
    self.buf.len().saturating_sub(self.pos)
  }

  fn take(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self
      .pos
      .checked_add(len)
      .ok_or(Error::StateCorrupt("length overflow"))?;
    let slice = self
      .buf
      .get(self.pos..end)
      .ok_or(Error::StateCorrupt("truncated payload"))?;
    self.pos = end;
    Ok(slice)
  }

  fn u8(&mut self) -> Result<u8> {
    let slice = self.take(1)?;
    slice
      .first()
      .copied()
      .ok_or(Error::StateCorrupt("truncated payload"))
  }

  fn u16(&mut self) -> Result<u16> {
    Ok(u16::from_le_bytes(self.array()?))
  }

  fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
    let slice = self.take(N)?;
    slice
      .try_into()
      .map_err(|_| Error::StateCorrupt("truncated payload"))
  }

  fn name(&mut self) -> Result<String> {
    let len = usize::from(self.u16()?);
    if len > MAX_PACKAGE_NAME_BYTES {
      return Err(Error::StateTooLarge("package variable name"));
    }
    let slice = self.take(len)?;
    from_utf8(slice)
      .map(|text| text.to_owned())
      .map_err(|_| Error::StateCorrupt("name is not UTF-8"))
  }

  fn text(&mut self) -> Result<&'a [u8]> {
    let len = u32::from_le_bytes(self.array()?);
    let len = usize::try_from(len).map_err(|_| Error::StateCorrupt("text length overflow"))?;
    if len > MAX_PACKAGE_TEXT_BYTES {
      return Err(Error::StateTooLarge("package text bytes"));
    }
    self.take(len)
  }
}
