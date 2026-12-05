//! Fory type model, canonical field ordering and TypeDef metadata.

use core::{cmp::Ordering, mem};

use anydb_base::ColId;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  error::{Error, Result},
  hash::murmur3_x64_128_with_tail,
  ident::to_snake_case,
  meta::{self, MAX_TYPE_FIELD},
  type_id as tid,
  wire::{Reader, encode_var_u64, put_var_u32},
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
  /// Wire type with no local value mapping; it can only be skipped.
  Opaque,
}

impl ForyType {
  /// Removes one optional layer.
  pub(crate) fn base(&self) -> &Self {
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
      Self::Opaque => tid::UNKNOWN,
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

  /// Sort width of a fixed-size primitive; zero for every other type.
  ///
  /// This is only used to order fields canonically. Variable-width and
  /// length-prefixed types report zero and never rely on this value as a
  /// wire size.
  pub fn primitive_sort_size(&self) -> u8 {
    match self.base() {
      Self::Bool | Self::I8 | Self::U8 => 1,
      Self::I16 | Self::U16 => 2,
      Self::I32 | Self::U32 | Self::F32 => 4,
      Self::I64 | Self::U64 | Self::F64 => 8,
      Self::I128 | Self::U128 => 16,
      _ => 0,
    }
  }

  /// Field metadata for this type, optionally marked nullable.
  pub(crate) fn field_type(&self, nullable: bool) -> FieldType {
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
pub(crate) struct FieldType {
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
  pub(crate) const fn new(
    id: u32,
    nullable: bool,
    track_ref: bool,
    generic_li: Vec<FieldType>,
  ) -> Self {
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
    depth: usize,
  ) -> Result<Self> {
    if depth > meta::MAX_DEPTH {
      return Err(Error::Corrupt(
        "type metadata nesting exceeds the depth limit",
      ));
    }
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
      tid::LIST | tid::SET => vec![Self::read_meta(reader, true, false, depth + 1)?],
      tid::MAP => vec![
        Self::read_meta(reader, true, false, depth + 1)?,
        Self::read_meta(reader, true, false, depth + 1)?,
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
  pub(crate) fn to_type(&self) -> Result<ForyType> {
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
      _ => return Err(Error::UnsupportedType(self.id)),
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
    let (ty, nullable) = unwrap_optional(ty, nullable);
    Ok(Self {
      tag,
      name: name.to_owned(),
      ty,
      nullable,
    })
  }

  /// Builds a name-identified field.
  pub fn by_name(name: &str, ty: ForyType, nullable: bool) -> Self {
    let (ty, nullable) = unwrap_optional(ty, nullable);
    Self {
      tag: -1,
      name: name.to_owned(),
      ty,
      nullable,
    }
  }

  /// Field metadata for this field.
  pub(crate) fn field_type(&self) -> FieldType {
    self.ty.field_type(self.nullable)
  }

  /// Non-negative tag id.
  pub fn tag_id(&self) -> Option<u32> {
    u32::try_from(self.tag).ok()
  }
}

/// Ordering key that sorts fields into the canonical Fory wire order.
///
/// The codec uses it for `TypeDef` construction and the FDL generator reuses it
/// so both sides emit the same field order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldSortKey<'a> {
  /// Tag id, or a negative value for a name-identified field.
  pub tag: i64,
  /// Canonical snake_case name used to order name-identified fields.
  pub name: &'a str,
  /// Whether an explicit null is admitted.
  pub nullable: bool,
  /// Whether the value is a fixed-size numeric primitive.
  pub primitive: bool,
  /// Whether the value uses Fory's compressed integer encoding.
  pub compressed: bool,
  /// Fixed sort width of a primitive, zero otherwise.
  pub sort_size: u8,
  /// Wire type id used as the last numeric tie-breaker.
  pub wire_id: u32,
}

impl FieldSortKey<'_> {
  /// Compares two keys in canonical wire order.
  pub fn compare(&self, other: &Self) -> Ordering {
    let left_group = self.group();
    let right_group = other.group();
    left_group.cmp(&right_group).then_with(|| {
      if left_group == 2 {
        tag_order(self.tag, self.name, other.tag, other.name)
          .then_with(|| self.name.cmp(other.name))
      } else {
        self
          .compressed
          .cmp(&other.compressed)
          .then_with(|| other.sort_size.cmp(&self.sort_size))
          .then_with(|| self.wire_id.cmp(&other.wire_id))
          .then_with(|| tag_order(self.tag, self.name, other.tag, other.name))
      }
    })
  }

  fn group(&self) -> u8 {
    if !self.primitive {
      2
    } else if self.nullable {
      1
    } else {
      0
    }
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
  wire_li: Vec<FieldType>,
  tag_index: HashMap<u32, usize>,
  snake_name_li: Vec<String>,
  snake_index: HashMap<String, usize>,
}

impl TypeDef {
  /// Builds a definition and sorts its fields into canonical wire order.
  pub fn new(type_id: u32, name: &str, field_li: Vec<FieldDef>) -> Result<Self> {
    if type_id == u32::MAX || field_li.iter().any(|field| field.tag < 0) {
      split_type_name(name)?;
    }
    let mut field_li = field_li;
    for field in &mut field_li {
      if matches!(field.ty, ForyType::Optional(_)) {
        let ty = mem::replace(&mut field.ty, ForyType::Bool);
        let (ty, nullable) = unwrap_optional(ty, field.nullable);
        field.ty = ty;
        field.nullable = nullable;
      }
    }
    validate_field_li(&field_li)?;
    let field_li = sort_field_li(field_li);
    let wire_li = field_li.iter().map(FieldDef::field_type).collect();
    Ok(Self::from_wire(type_id, name.to_owned(), field_li, wire_li))
  }

  /// Builds a definition whose field order and wire types are authoritative.
  pub(crate) fn from_wire(
    type_id: u32,
    name: String,
    field_li: Vec<FieldDef>,
    wire_li: Vec<FieldType>,
  ) -> Self {
    let mut tag_index = HashMap::default();
    let mut snake_index = HashMap::default();
    let mut snake_name_li = Vec::with_capacity(field_li.len());
    for (index, field) in field_li.iter().enumerate() {
      if let Some(tag) = field.tag_id() {
        tag_index.insert(tag, index);
        snake_name_li.push(String::new());
        continue;
      }
      if field.name.is_empty() {
        snake_name_li.push(String::new());
      } else {
        let snake = to_snake_case(&field.name);
        snake_index.insert(snake.clone(), index);
        snake_name_li.push(snake);
      }
    }
    Self {
      type_id,
      name,
      field_li,
      wire_li,
      tag_index,
      snake_name_li,
      snake_index,
    }
  }

  /// Exact wire type of the field at `index`.
  pub(crate) fn wire_type(&self, index: usize) -> Option<&FieldType> {
    self.wire_li.get(index)
  }

  /// O(1) lookup of a field index by tag id.
  pub(crate) fn index_by_tag(&self, tag: u32) -> Option<usize> {
    self.tag_index.get(&tag).copied()
  }

  /// O(1) lookup of a field index by its snake_case name.
  pub fn index_by_snake_name(&self, name: &str) -> Option<usize> {
    self.snake_index.get(name).copied()
  }

  /// Precomputed snake_case name of a name-identified field.
  pub(crate) fn snake_name(&self, index: usize) -> &str {
    self.snake_name_li.get(index).map_or("", String::as_str)
  }

  /// Whether this definition registers by name instead of a numeric type id.
  ///
  /// A numeric id can still carry name-identified fields, which the wire
  /// grammar also registers by name.
  pub(crate) fn is_named(&self) -> bool {
    self.type_id == u32::MAX || self.field_li.iter().any(|field| field.tag < 0)
  }

  /// Appends the encoded TypeDef frame, including the eight-byte header.
  pub(crate) fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let start = out.len();
    out.extend_from_slice(&[0u8; 8]);
    let body_start = out.len();
    self.body_bin(out)?;
    let size = out.len() - body_start;
    let inline = size.min(0xff);
    let mut hash_start = body_start;
    if size >= meta::TYPE_META_SIZE_INLINE {
      let extra = u32::try_from(size - meta::TYPE_META_SIZE_INLINE)
        .map_err(|_| Error::Schema("metadata body is too large"))?;
      let mut prefix = [0u8; 10];
      let prefix_len = encode_var_u64(&mut prefix, u64::from(extra));
      let end = out.len();
      out.resize(end + prefix_len, 0);
      out.copy_within(body_start..end, body_start + prefix_len);
      if let Some(slot) = out.get_mut(body_start..body_start + prefix_len) {
        slot.copy_from_slice(&prefix[..prefix_len]);
      }
      hash_start = body_start + prefix_len;
    }
    let body = &out[hash_start..];
    let tail = [inline as u8, (inline >> 8) as u8];
    let digest = murmur3_x64_128_with_tail(body, tail, 47).0 as i64;
    let hash = digest
      .wrapping_shl(meta::TYPE_META_HASH_SHIFT)
      .wrapping_abs() as u64;
    let header = hash as i64 | inline as i64;
    if let Some(slot) = out.get_mut(start..start + 8) {
      slot.copy_from_slice(&header.to_le_bytes());
    }
    Ok(())
  }

  /// Appends the TypeDef body without the eight-byte header.
  fn body_bin(&self, out: &mut Vec<u8>) -> Result<()> {
    let field_count = self.field_li.len();
    if field_count > MAX_TYPE_FIELD {
      return Err(Error::Schema("too many fields"));
    }
    if self.wire_li.len() != field_count {
      return Err(Error::Schema(
        "field wire types do not match the field list",
      ));
    }
    let named = self.is_named();
    let mut header =
      meta::STRUCT_FLAG | meta::COMPATIBLE_FLAG | field_count.min(meta::SMALL_FIELD_CNT) as u8;
    if named {
      header |= meta::REGISTER_BY_NAME_FLAG;
    }
    out.push(header);
    if field_count >= meta::SMALL_FIELD_CNT {
      put_var_u32(out, (field_count - meta::SMALL_FIELD_CNT) as u32);
    }
    if named {
      let (namespace, name) = split_type_name(&self.name)?;
      meta::put_meta_string(out, namespace)?;
      meta::put_meta_string(out, name)?;
    } else {
      put_var_u32(out, self.type_id);
    }
    for (field, wire) in self.field_li.iter().zip(&self.wire_li) {
      meta::put_field(out, field, wire)?;
    }
    Ok(())
  }

  /// Decodes a TypeDef frame including its eight-byte header.
  pub(crate) fn from_reader(
    reader: &mut Reader<'_>,
    depth: usize,
    is_struct: bool,
  ) -> Result<Self> {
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
    if size > meta::MAX_TYPE_META_BYTE {
      return Err(Error::Corrupt("metadata body exceeds the size limit"));
    }
    let body = reader.take(size)?;
    validate_hash(header, body)?;
    let mut body_reader = Reader::new(body);
    let type_def = meta::read_body(&mut body_reader, depth, is_struct)?;
    if !body_reader.is_empty() {
      return Err(Error::Corrupt("metadata size does not match its body"));
    }
    Ok(type_def)
  }
}

/// Splits a declared type name into its Fory namespace and type name.
fn split_type_name(name: &str) -> Result<(&str, &str)> {
  match name.rsplit_once('.') {
    Some((namespace, local)) if !namespace.is_empty() && !local.is_empty() => {
      Ok((namespace, local))
    }
    Some(_) => Err(Error::Schema("name-registered type must have a name")),
    None if !name.is_empty() => Ok(("", name)),
    None => Err(Error::Schema("name-registered type must have a name")),
  }
}

/// Rejects the field shapes that the wire grammar cannot represent.
pub(crate) fn validate_field_li(field_li: &[FieldDef]) -> Result<()> {
  if field_li.len() > MAX_TYPE_FIELD {
    return Err(Error::Schema("type definition has too many fields"));
  }
  let mut tag_set: HashSet<u32> = HashSet::new();
  let mut name_set: HashSet<&str> = HashSet::new();
  let mut snake_set: HashSet<String> = HashSet::new();
  for field in field_li {
    if field.tag < -1 || field.tag > MAX_FIELD_ID {
      return Err(Error::Schema("field tag is outside the Fory range"));
    }
    if field.tag >= 0 {
      if !tag_set.insert(field.tag as u32) {
        return Err(Error::Schema("duplicate field tag id"));
      }
    } else {
      if field.name.is_empty() {
        return Err(Error::Schema("name-identified field must have a name"));
      }
      if !name_set.insert(field.name.as_str()) {
        return Err(Error::Schema("duplicate field name"));
      }
      if !snake_set.insert(to_snake_case(&field.name)) {
        return Err(Error::Schema("duplicate snake_case field name"));
      }
    }
  }
  Ok(())
}

fn unwrap_optional(mut ty: ForyType, mut nullable: bool) -> (ForyType, bool) {
  while let ForyType::Optional(inner) = ty {
    ty = *inner;
    nullable = true;
  }
  (ty, nullable)
}

fn validate_hash(header: i64, body: &[u8]) -> Result<()> {
  let hash_mask = u64::MAX << meta::TYPE_META_HASH_SHIFT;
  let low_bit = (header as u64) & !hash_mask;
  let tail = [low_bit as u8, (low_bit >> 8) as u8];
  let digest = murmur3_x64_128_with_tail(body, tail, 47).0 as i64;
  let expected = digest
    .wrapping_shl(meta::TYPE_META_HASH_SHIFT)
    .wrapping_abs() as u64
    & hash_mask;
  if (header as u64) & hash_mask != expected {
    return Err(Error::Corrupt("metadata hash does not match its body"));
  }
  Ok(())
}

fn sort_field_li(field_li: Vec<FieldDef>) -> Vec<FieldDef> {
  // Name-identified fields compare by their canonical snake_case name, as
  // Apache Fory does; precompute it once instead of per comparison.
  let snake_li: Vec<String> = field_li
    .iter()
    .map(|field| {
      if field.tag < 0 {
        to_snake_case(&field.name)
      } else {
        String::new()
      }
    })
    .collect();
  let mut pair_li: Vec<(FieldSortKey<'_>, FieldDef)> = field_li
    .into_iter()
    .zip(&snake_li)
    .map(|(field, name)| (sort_key(&field, name), field))
    .collect();
  pair_li.sort_by(|left, right| left.0.compare(&right.0));
  pair_li.into_iter().map(|(_, field)| field).collect()
}

fn sort_key<'a>(field: &FieldDef, name: &'a str) -> FieldSortKey<'a> {
  FieldSortKey {
    tag: i64::from(field.tag),
    name,
    nullable: field.nullable,
    primitive: field.ty.is_primitive(),
    compressed: field.ty.is_compressed(),
    sort_size: field.ty.primitive_sort_size(),
    wire_id: field.ty.wire_id(),
  }
}

fn tag_order(left_tag: i64, left_name: &str, right_tag: i64, right_name: &str) -> Ordering {
  match (left_tag >= 0, right_tag >= 0) {
    (true, true) => left_tag.cmp(&right_tag),
    (true, false) => Ordering::Less,
    (false, true) => Ordering::Greater,
    (false, false) => left_name.cmp(right_name),
  }
}
