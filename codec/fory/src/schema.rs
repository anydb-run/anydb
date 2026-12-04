//! Fory type model, canonical field ordering and TypeDef metadata.

use core::cmp::Ordering;

use anydb_base::ColId;
use ihash::HashMap;

use crate::{
  error::{Error, Result},
  hash::murmur3_x64_128,
  meta, type_id as tid,
  wire::{Reader, put_var_u32},
};

/// Largest field tag accepted by the Fory metadata grammar.
pub(crate) const MAX_FIELD_ID: i32 = (1 << 29) - 1;

/// One declared value type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForyType {
  /// Boolean.
  Bool,
  /// Signed 8-bit integer.
  I8,
  /// Unsigned 8-bit integer.
  U8,
  /// Signed 16-bit integer.
  I16,
  /// Unsigned 16-bit integer.
  U16,
  /// Signed 32-bit integer.
  I32,
  /// Unsigned 32-bit integer.
  U32,
  /// Signed 64-bit integer.
  I64,
  /// Unsigned 64-bit integer.
  U64,
  /// Signed 128-bit integer.
  I128,
  /// Unsigned 128-bit integer.
  U128,
  /// 32-bit float.
  F32,
  /// 64-bit float.
  F64,
  /// UTF-8 text.
  Text,
  /// Byte sequence.
  Bytes,
  /// 128-bit UUID carried as sixteen bytes.
  Uuid,
  /// Timestamp carried as seconds and nanoseconds.
  Timestamp,
  /// Arbitrary-precision decimal.
  Decimal,
  /// JSON text carried as a string.
  Json,
  /// JSON binary carried as bytes.
  Jsonb,
  /// Nullable wrapper for collection elements and map entries.
  Optional(Box<Self>),
  /// Homogeneous list.
  List(Box<Self>),
  /// Map with key and value types.
  Map(Box<Self>, Box<Self>),
  /// Nested struct identified by its Fory user type id.
  Struct(u32),
  /// Enum identified by its Fory user type id.
  Enum(u32),
}

impl ForyType {
  /// Removes one optional layer.
  pub fn base(&self) -> &Self {
    match self {
      Self::Optional(inner) => inner.base(),
      _ => self,
    }
  }

  /// Wire type id written into field metadata.
  pub fn wire_id(&self) -> u32 {
    match self {
      Self::Optional(inner) => inner.wire_id(),
      Self::Bool => tid::BOOL,
      Self::I8 => tid::INT8,
      Self::U8 => tid::UINT8,
      Self::I16 => tid::INT16,
      Self::U16 => tid::UINT16,
      Self::I32 => tid::VARINT32,
      Self::U32 => tid::VAR_UINT32,
      Self::I64 => tid::VARINT64,
      Self::U64 => tid::VAR_UINT64,
      Self::I128 => tid::INT128,
      Self::U128 => tid::U128,
      Self::F32 => tid::FLOAT32,
      Self::F64 => tid::FLOAT64,
      Self::Text | Self::Json => tid::STRING,
      Self::Bytes | Self::Uuid | Self::Jsonb => tid::BINARY,
      Self::Timestamp => tid::TIMESTAMP,
      Self::Decimal => tid::DECIMAL,
      Self::List(_) => tid::LIST,
      Self::Map(..) => tid::MAP,
      Self::Struct(_) => tid::COMPATIBLE_STRUCT,
      Self::Enum(_) => tid::ENUM,
    }
  }

  /// Whether the type is a Rust numeric or boolean primitive.
  pub fn is_primitive(&self) -> bool {
    matches!(
      self.base(),
      Self::Bool
        | Self::I8
        | Self::U8
        | Self::I16
        | Self::U16
        | Self::I32
        | Self::U32
        | Self::I64
        | Self::U64
        | Self::I128
        | Self::U128
        | Self::F32
        | Self::F64
    )
  }

  /// Whether the type uses Fory's compressed integer encoding.
  pub fn is_compressed(&self) -> bool {
    matches!(self.base(), Self::I32 | Self::U32 | Self::I64 | Self::U64)
  }

  /// Declared fixed width in bytes; zero for variable-width types.
  pub fn byte_len(&self) -> u8 {
    match self.base() {
      Self::Bool | Self::I8 | Self::U8 => 1,
      Self::I16 | Self::U16 => 2,
      Self::I32 | Self::U32 | Self::F32 => 4,
      Self::I64 | Self::U64 | Self::F64 | Self::Timestamp => 8,
      Self::I128 | Self::U128 | Self::Uuid => 16,
      _ => 0,
    }
  }

  /// Whether a collection owner must write this value's type metadata once.
  pub fn needs_type_info(&self) -> bool {
    matches!(self.base(), Self::Struct(_))
  }

  /// Field metadata for this type, optionally marked nullable.
  pub fn field_type(&self, nullable: bool) -> FieldType {
    match self {
      Self::Optional(inner) => inner.field_type(true),
      Self::List(elem) => FieldType::new(tid::LIST, nullable, false, vec![elem.field_type(false)]),
      Self::Map(key, value) => FieldType::new(
        tid::MAP,
        nullable,
        false,
        vec![key.field_type(false), value.field_type(false)],
      ),
      other => FieldType::new(other.wire_id(), nullable, false, Vec::new()),
    }
  }
}

/// One wire field or collection element type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldType {
  /// Wire type id.
  pub id: u32,
  /// Whether a null reference flag precedes the value.
  pub nullable: bool,
  /// Whether shared reference tracking is enabled.
  pub track_ref: bool,
  /// Generic element, key and value types.
  pub generic_li: Vec<FieldType>,
}

impl FieldType {
  /// Builds one field type.
  pub const fn new(id: u32, nullable: bool, track_ref: bool, generic_li: Vec<FieldType>) -> Self {
    Self {
      id,
      nullable,
      track_ref,
      generic_li,
    }
  }

  /// Writes this type in field-metadata position.
  pub(crate) fn put_meta(&self, out: &mut Vec<u8>, with_flag: bool) -> Result<()> {
    if with_flag {
      let mut header = self.id << 2;
      if self.nullable {
        header |= 2;
      }
      if self.track_ref {
        header |= 1;
      }
      put_var_u32(out, header);
    } else {
      out.push(self.id as u8);
    }
    match self.id {
      tid::LIST | tid::SET => {
        if let Some(generic) = self.generic_li.first() {
          generic.put_meta(out, true)?;
        } else {
          FieldType::new(tid::UNKNOWN, true, false, Vec::new()).put_meta(out, true)?;
        }
      }
      tid::MAP => {
        let key = self
          .generic_li
          .first()
          .ok_or(Error::Schema("map metadata has no key type"))?;
        let value = self
          .generic_li
          .get(1)
          .ok_or(Error::Schema("map metadata has no value type"))?;
        key.put_meta(out, true)?;
        value.put_meta(out, true)?;
      }
      _ => {}
    }
    Ok(())
  }

  /// Reads one type in field-metadata position.
  pub(crate) fn read_meta(
    reader: &mut Reader<'_>,
    with_flag: bool,
    nullable: bool,
  ) -> Result<Self> {
    let header = if with_flag {
      reader.read_var_u32()?
    } else {
      u32::from(reader.read_u8()?)
    };
    let (mut id, nullable, track_ref) = if with_flag {
      (header >> 2, header & 2 != 0, header & 1 != 0)
    } else {
      (header, nullable, false)
    };
    if id == tid::NAMED_ENUM {
      id = tid::ENUM;
    } else if id == tid::NAMED_UNION || id == tid::TYPED_UNION {
      id = tid::UNION;
    }
    let generic_li = match id {
      tid::LIST | tid::SET => vec![Self::read_meta(reader, true, false)?],
      tid::MAP => vec![
        Self::read_meta(reader, true, false)?,
        Self::read_meta(reader, true, false)?,
      ],
      _ => Vec::new(),
    };
    Ok(Self {
      id,
      nullable,
      track_ref,
      generic_li,
    })
  }

  /// Converts this wire type into the schema type model.
  pub fn to_type(&self) -> Result<ForyType> {
    let base = match self.id {
      tid::BOOL => ForyType::Bool,
      tid::INT8 => ForyType::I8,
      tid::UINT8 => ForyType::U8,
      tid::INT16 => ForyType::I16,
      tid::UINT16 => ForyType::U16,
      tid::INT32 | tid::VARINT32 => ForyType::I32,
      tid::UINT32 | tid::VAR_UINT32 => ForyType::U32,
      tid::INT64 | tid::VARINT64 | tid::TAGGED_INT64 => ForyType::I64,
      tid::UINT64 | tid::VAR_UINT64 | tid::TAGGED_UINT64 => ForyType::U64,
      tid::INT128 => ForyType::I128,
      tid::U128 => ForyType::U128,
      tid::FLOAT32 => ForyType::F32,
      tid::FLOAT64 => ForyType::F64,
      tid::STRING => ForyType::Text,
      tid::BINARY | tid::UINT8_ARRAY => ForyType::Bytes,
      tid::TIMESTAMP => ForyType::Timestamp,
      tid::DECIMAL => ForyType::Decimal,
      tid::LIST => ForyType::List(Box::new(generic_type(self, 0)?)),
      tid::MAP => ForyType::Map(
        Box::new(generic_type(self, 0)?),
        Box::new(generic_type(self, 1)?),
      ),
      tid::COMPATIBLE_STRUCT | tid::STRUCT | tid::NAMED_STRUCT | tid::NAMED_COMPATIBLE_STRUCT => {
        ForyType::Struct(u32::MAX)
      }
      tid::ENUM | tid::NAMED_ENUM => ForyType::Enum(u32::MAX),
      other => return Err(Error::UnsupportedType(other)),
    };
    Ok(base)
  }
}

fn generic_type(field_type: &FieldType, index: usize) -> Result<ForyType> {
  let generic = field_type
    .generic_li
    .get(index)
    .ok_or(Error::Schema("collection metadata has no element type"))?;
  let ty = generic.to_type()?;
  Ok(if generic.nullable {
    ForyType::Optional(Box::new(ty))
  } else {
    ty
  })
}

/// One declared field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDef {
  /// Tag id, or `-1` when the field is identified by name.
  pub tag: i32,
  /// Field name used for name-identified metadata.
  pub name: String,
  /// Declared value type.
  pub ty: ForyType,
  /// Whether an explicit null is admitted.
  pub nullable: bool,
}

impl FieldDef {
  /// Builds a tag-identified field.
  pub fn new(tag: ColId, name: &str, ty: ForyType, nullable: bool) -> Result<Self> {
    let tag = i32::try_from(tag.get()).map_err(|_| Error::Schema("field tag is outside i32"))?;
    if tag > MAX_FIELD_ID {
      return Err(Error::Schema("field tag exceeds the Fory limit"));
    }
    Ok(Self {
      tag,
      name: name.to_owned(),
      ty,
      nullable,
    })
  }

  /// Builds a name-identified field.
  pub fn by_name(name: &str, ty: ForyType, nullable: bool) -> Self {
    Self {
      tag: -1,
      name: name.to_owned(),
      ty,
      nullable,
    }
  }

  /// Field metadata for this field.
  pub fn field_type(&self) -> FieldType {
    self.ty.field_type(self.nullable)
  }

  /// Non-negative tag id.
  pub fn tag_id(&self) -> Option<u32> {
    u32::try_from(self.tag).ok()
  }
}

/// One struct or message definition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeDef {
  /// Fory user type id.
  pub type_id: u32,
  /// Message name.
  pub name: String,
  /// Fields in canonical wire order.
  pub field_li: Vec<FieldDef>,
  tag_index: HashMap<u32, usize>,
  name_index: HashMap<String, usize>,
}

impl TypeDef {
  /// Builds a definition and sorts its fields into canonical wire order.
  pub fn new(type_id: u32, name: &str, mut field_li: Vec<FieldDef>) -> Result<Self> {
    let mut tag_set = Vec::with_capacity(field_li.len());
    for field in &field_li {
      if field.tag < -1 || field.tag > MAX_FIELD_ID {
        return Err(Error::Schema("field tag is outside the Fory range"));
      }
      if field.tag >= 0 {
        if tag_set.contains(&field.tag) {
          return Err(Error::Schema("duplicate field tag id"));
        }
        tag_set.push(field.tag);
      }
    }
    sort_field_li(&mut field_li);
    Ok(Self::from_wire(type_id, name.to_owned(), field_li))
  }

  /// Builds a definition whose field order is already canonical.
  pub(crate) fn from_wire(type_id: u32, name: String, field_li: Vec<FieldDef>) -> Self {
    let mut tag_index = HashMap::default();
    let mut name_index = HashMap::default();
    for (index, field) in field_li.iter().enumerate() {
      if let Some(tag) = field.tag_id() {
        tag_index.insert(tag, index);
      }
      name_index.insert(field.name.clone(), index);
    }
    Self {
      type_id,
      name,
      field_li,
      tag_index,
      name_index,
    }
  }

  /// O(1) lookup of a field index by tag id.
  pub fn index_by_tag(&self, tag: u32) -> Option<usize> {
    self.tag_index.get(&tag).copied()
  }

  /// O(1) lookup of a field index by name.
  pub fn index_by_name(&self, name: &str) -> Option<usize> {
    self.name_index.get(name).copied()
  }

  /// Looks up a field by tag id.
  pub fn field_by_tag(&self, tag: u32) -> Option<&FieldDef> {
    self
      .index_by_tag(tag)
      .and_then(|index| self.field_li.get(index))
  }

  /// Looks up a field by name.
  pub fn field_by_name(&self, name: &str) -> Option<&FieldDef> {
    self
      .index_by_name(name)
      .and_then(|index| self.field_li.get(index))
  }

  /// Encoded TypeDef frame including the eight-byte header.
  pub fn bytes(&self) -> Result<Vec<u8>> {
    let body = self.body_bytes()?;
    let size = body.len();
    let inline = size.min(0xff) as u64;
    let mut hash_input = Vec::with_capacity(body.len() + 2);
    hash_input.extend_from_slice(&body);
    hash_input.push(inline as u8);
    hash_input.push((inline >> 8) as u8);
    let digest = murmur3_x64_128(&hash_input, 47).0 as i64;
    let hash = digest
      .wrapping_shl(meta::TYPE_META_HASH_SHIFT)
      .wrapping_abs() as u64;
    let header = hash as i64 | inline as i64;
    let mut out = Vec::with_capacity(8 + size);
    out.extend_from_slice(&header.to_le_bytes());
    if size >= meta::TYPE_META_SIZE_INLINE {
      let extra = u32::try_from(size - meta::TYPE_META_SIZE_INLINE)
        .map_err(|_| Error::Schema("metadata body is too large"))?;
      put_var_u32(&mut out, extra);
    }
    out.extend_from_slice(&body);
    Ok(out)
  }

  /// Encoded TypeDef body without the eight-byte header.
  pub(crate) fn body_bytes(&self) -> Result<Vec<u8>> {
    let field_count = self.field_li.len();
    if field_count > u32::MAX as usize {
      return Err(Error::Schema("too many fields"));
    }
    let mut out = Vec::new();
    let small = field_count.min(meta::SMALL_NUM_FIELDS) as u8;
    out.push(meta::STRUCT_FLAG | meta::COMPATIBLE_FLAG | small);
    if field_count >= meta::SMALL_NUM_FIELDS {
      put_var_u32(&mut out, (field_count - meta::SMALL_NUM_FIELDS) as u32);
    }
    put_var_u32(&mut out, self.type_id);
    for field in &self.field_li {
      meta::put_field(&mut out, field)?;
    }
    Ok(out)
  }

  /// Decodes a TypeDef frame including its eight-byte header.
  pub(crate) fn from_reader(reader: &mut Reader<'_>) -> Result<Self> {
    let header = reader.read_i64()?;
    if header & meta::RESERVED_META_MASK != 0 {
      return Err(Error::Corrupt("metadata header has reserved flags"));
    }
    if header & meta::COMPRESS_META_FLAG != 0 {
      return Err(Error::Corrupt("compressed metadata is unsupported"));
    }
    let mut size = (header & 0xff) as usize;
    if size == meta::TYPE_META_SIZE_INLINE {
      size = size
        .checked_add(reader.read_var_u32()? as usize)
        .ok_or(Error::Corrupt("metadata size overflows"))?;
    }
    let body = reader.take(size)?;
    validate_hash(header, body)?;
    let mut body_reader = Reader::new(body);
    let type_def = meta::read_body(&mut body_reader)?;
    if !body_reader.is_empty() {
      return Err(Error::Corrupt("metadata size does not match its body"));
    }
    Ok(type_def)
  }
}

fn validate_hash(header: i64, body: &[u8]) -> Result<()> {
  let hash_mask = u64::MAX << meta::TYPE_META_HASH_SHIFT;
  let low_bits = (header as u64) & !hash_mask;
  let mut hash_input = Vec::with_capacity(body.len() + 2);
  hash_input.extend_from_slice(body);
  hash_input.push(low_bits as u8);
  hash_input.push((low_bits >> 8) as u8);
  let digest = murmur3_x64_128(&hash_input, 47).0 as i64;
  let expected = digest
    .wrapping_shl(meta::TYPE_META_HASH_SHIFT)
    .wrapping_abs() as u64
    & hash_mask;
  if (header as u64) & hash_mask != expected {
    return Err(Error::Corrupt("metadata hash does not match its body"));
  }
  Ok(())
}

fn sort_field_li(field_li: &mut Vec<FieldDef>) {
  let mut primitive = Vec::new();
  let mut nullable_primitive = Vec::new();
  let mut non_primitive = Vec::new();
  for field in field_li.drain(..) {
    if !field.ty.is_primitive() {
      non_primitive.push(field);
    } else if field.nullable {
      nullable_primitive.push(field);
    } else {
      primitive.push(field);
    }
  }
  primitive.sort_by(numeric_order);
  nullable_primitive.sort_by(numeric_order);
  non_primitive.sort_by(non_primitive_order);
  field_li.extend(primitive);
  field_li.extend(nullable_primitive);
  field_li.extend(non_primitive);
}

fn numeric_order(left: &FieldDef, right: &FieldDef) -> Ordering {
  left
    .ty
    .is_compressed()
    .cmp(&right.ty.is_compressed())
    .then_with(|| right.ty.byte_len().cmp(&left.ty.byte_len()))
    .then_with(|| left.ty.wire_id().cmp(&right.ty.wire_id()))
    .then_with(|| tag_order(left, right))
}

fn non_primitive_order(left: &FieldDef, right: &FieldDef) -> Ordering {
  tag_order(left, right).then_with(|| left.name.cmp(&right.name))
}

fn tag_order(left: &FieldDef, right: &FieldDef) -> Ordering {
  match (left.tag_id(), right.tag_id()) {
    (Some(a), Some(b)) => a.cmp(&b),
    (Some(_), None) => Ordering::Less,
    (None, Some(_)) => Ordering::Greater,
    (None, None) => left.name.cmp(&right.name),
  }
}
