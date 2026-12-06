//! Encode and decode state for one Fory stream.

use super::{ForyDecode, ForyEncode, ForyTypeDef};
use crate::{
  error::{Error, Result},
  meta::{MAX_DEPTH, MetaRead, MetaWrite},
  schema::{FieldType, TypeDef},
  type_id as tid,
  wire::{Reader, read_root_header},
};

/// Writer state for one Fory stream.
#[derive(Debug)]
pub struct EncodeContext<'a> {
  out: &'a mut Vec<u8>,
  meta: MetaWrite,
}

impl<'a> EncodeContext<'a> {
  /// Wraps an output buffer.
  pub fn new(out: &'a mut Vec<u8>) -> Self {
    Self {
      out,
      meta: MetaWrite::default(),
    }
  }

  /// Borrows the output buffer.
  pub fn out(&mut self) -> &mut Vec<u8> {
    self.out
  }

  /// Writes a complete root payload.
  pub fn write_root<T: ForyEncode + ForyTypeDef>(&mut self, value: &T) -> Result<()> {
    self.out.push(tid::HEAD_XLANG);
    self.out.push(tid::REF_NOT_NULL as u8);
    let type_def = T::type_def()?;
    self.meta.write_type_info(self.out, &type_def)?;
    value.encode(self)
  }

  /// Writes a nested struct with its inline type metadata.
  pub fn write_struct<T: ForyEncode + ForyTypeDef>(&mut self, value: &T) -> Result<()> {
    let type_def = T::type_def()?;
    self.write_type_def(&type_def)?;
    value.encode(self)
  }

  /// Writes a non-null nested struct field.
  pub fn write_struct_field<T: ForyEncode + ForyTypeDef>(&mut self, value: &T) -> Result<()> {
    self.write_struct(value)
  }

  /// Writes an optional nested struct field.
  pub fn write_opt_struct_field<T: ForyEncode + ForyTypeDef>(
    &mut self,
    value: &Option<T>,
  ) -> Result<()> {
    match value {
      Some(value) => {
        self.out.push(tid::REF_NOT_NULL as u8);
        self.write_struct(value)
      }
      None => {
        self.out.push(tid::REF_NULL as u8);
        Ok(())
      }
    }
  }

  /// Writes one struct type header, reusing an existing table entry.
  pub(crate) fn write_type_def(&mut self, type_def: &TypeDef) -> Result<()> {
    self.meta.write_type_info(self.out, type_def)
  }

  pub(crate) fn push_bool(&mut self, value: bool) {
    self.out.push(u8::from(value));
  }

  pub(crate) fn push_i8(&mut self, value: i8) {
    self.out.push(value as u8);
  }

  pub(crate) fn push_u8(&mut self, value: u8) {
    self.out.push(value);
  }

  pub(crate) fn push_i16(&mut self, value: i16) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  pub(crate) fn push_u16(&mut self, value: u16) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  pub(crate) fn push_f32(&mut self, value: f32) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  pub(crate) fn push_f64(&mut self, value: f64) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  pub(crate) fn push_i128(&mut self, value: i128) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }

  pub(crate) fn push_u128(&mut self, value: u128) {
    self.out.extend_from_slice(&value.to_le_bytes());
  }
}

/// Reader state for one Fory stream.
#[derive(Debug)]
pub struct DecodeContext<'a> {
  reader: Reader<'a>,
  meta: MetaRead,
  depth: usize,
}

impl<'a> DecodeContext<'a> {
  /// Wraps an encoded payload.
  pub fn new(raw: &'a [u8]) -> Self {
    Self {
      reader: Reader::new(raw),
      meta: MetaRead::default(),
      depth: 0,
    }
  }

  /// Borrows the underlying reader.
  pub(crate) fn reader(&mut self) -> &mut Reader<'a> {
    &mut self.reader
  }

  /// Borrows the underlying reader without creating a new cursor.
  pub(crate) fn peek_reader(&self) -> &Reader<'a> {
    &self.reader
  }

  /// Runs `f` one nesting level deeper, restoring the depth on every path.
  pub(crate) fn with_depth<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
    if self.depth >= MAX_DEPTH {
      return Err(Error::Corrupt("value nesting exceeds the depth limit"));
    }
    self.depth += 1;
    let result = f(self);
    self.depth -= 1;
    result
  }

  /// Reads a complete root payload.
  pub fn read_root<T: ForyDecode<'a> + ForyTypeDef>(&mut self) -> Result<T> {
    read_root_header(&mut self.reader)?;
    let index = self.meta.read_type_info(&mut self.reader, self.depth)?;
    self.validate_wire(index, &T::type_def()?)?;
    let value = T::decode(self)?;
    if !self.reader.is_empty() {
      return Err(Error::Corrupt("trailing bytes after the root value"));
    }
    Ok(value)
  }

  /// Reads a nested struct with its inline type metadata.
  pub(crate) fn read_struct<T: ForyDecode<'a> + ForyTypeDef>(&mut self) -> Result<T> {
    if self.depth >= MAX_DEPTH {
      return Err(Error::Corrupt("struct nesting exceeds the depth limit"));
    }
    let index = self.meta.read_type_info(&mut self.reader, self.depth)?;
    self.validate_wire(index, &T::type_def()?)?;
    self.depth += 1;
    let value = T::decode(self);
    self.depth -= 1;
    value
  }

  /// Reads a non-null nested struct field.
  pub fn read_struct_field<T: ForyDecode<'a> + ForyTypeDef>(&mut self) -> Result<T> {
    self.read_struct()
  }

  /// Reads an optional nested struct field.
  pub fn read_opt_struct_field<T: ForyDecode<'a> + ForyTypeDef>(&mut self) -> Result<Option<T>> {
    let flag = self.reader.read_i8()?;
    match flag {
      tid::REF_NULL => Ok(None),
      tid::REF_NOT_NULL | tid::REF_VALUE => self.read_struct().map(Some),
      _ => Err(Error::Corrupt("optional struct reference flag is invalid")),
    }
  }

  /// Validates one inline collection element, key or value type header.
  ///
  /// A declared type must not carry metadata; an inline header must name the
  /// decoder's own wire kind, and a kind that describes a TypeDef must match
  /// the statically declared definition.
  pub(crate) fn validate_collection_type<T: ForyDecode<'a>>(
    &mut self,
    declared: bool,
  ) -> Result<()> {
    if declared {
      return if T::needs_type_info() {
        Err(Error::Corrupt(
          "collection element type metadata is required",
        ))
      } else {
        Ok(())
      };
    }
    let info = self.meta.read_wire_info(&mut self.reader, self.depth)?;
    if !tid::compatible_wire_id(T::fory_type_id(), info.id) {
      return Err(Error::Corrupt(
        "wire collection element type does not match",
      ));
    }
    if let Some(expected) = T::type_def_opt()? {
      let index = info.type_def.ok_or(Error::Corrupt(
        "collection element type metadata is missing",
      ))?;
      self.validate_wire(index, &expected)?;
    }
    Ok(())
  }

  fn validate_wire(&self, index: usize, expected: &TypeDef) -> Result<()> {
    let wire = self.meta.type_def(index)?;
    validate_typedef(wire, expected)
  }
}

/// Checks that the wire TypeDef matches the statically declared one.
///
/// A definition that is registered by name on the wire carries `u32::MAX`
/// instead of its numeric id, including a numeric definition that declares
/// name-identified fields; those compare by name, every other definition
/// compares by numeric id.
fn validate_typedef(wire: &TypeDef, expected: &TypeDef) -> Result<()> {
  if expected.is_named() {
    if wire.type_id != u32::MAX {
      return Err(Error::Corrupt(
        "wire type id does not match the declared type",
      ));
    }
    if wire.name != expected.name {
      return Err(Error::Corrupt(
        "wire type name does not match the declared type",
      ));
    }
  } else if wire.type_id != expected.type_id {
    return Err(Error::Corrupt(
      "wire type id does not match the declared type",
    ));
  }
  if wire.field_li.len() != expected.field_li.len() {
    return Err(Error::Corrupt(
      "wire field count does not match the declared type",
    ));
  }
  for (index, local) in expected.field_li.iter().enumerate() {
    let remote = wire.field_li.get(index).ok_or(Error::Corrupt(
      "wire field count does not match the declared type",
    ))?;
    if local.tag != remote.tag {
      return Err(Error::Corrupt("wire field tag order does not match"));
    }
    if local.nullable != remote.nullable {
      return Err(Error::Corrupt("wire field nullability does not match"));
    }
    if local.tag < 0 && wire.snake_name(index) != expected.snake_name(index) {
      return Err(Error::Corrupt("wire field name does not match"));
    }
    let local_wire = expected
      .wire_type(index)
      .ok_or(Error::Corrupt("wire field type is missing"))?;
    let remote_wire = wire
      .wire_type(index)
      .ok_or(Error::Corrupt("wire field type is missing"))?;
    validate_field_type(local_wire, remote_wire)?;
  }
  Ok(())
}

/// Checks one field or collection element type against the wire declaration.
///
/// Generic element, key and value types are compared recursively so a decoded
/// collection cannot borrow a body of a different element type, even when the
/// collection is empty.
fn validate_field_type(local: &FieldType, remote: &FieldType) -> Result<()> {
  if !tid::compatible_wire_id(local.id, remote.id) {
    return Err(Error::Corrupt("wire field type does not match"));
  }
  if local.nullable != remote.nullable {
    return Err(Error::Corrupt("wire field nullability does not match"));
  }
  if local.track_ref != remote.track_ref {
    return Err(Error::Corrupt(
      "wire field reference tracking does not match",
    ));
  }
  if local.generic_li.len() != remote.generic_li.len() {
    return Err(Error::Corrupt(
      "wire field generic type count does not match",
    ));
  }
  for (local, remote) in local.generic_li.iter().zip(&remote.generic_li) {
    validate_field_type(local, remote)?;
  }
  Ok(())
}
