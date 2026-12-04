//! Fory TypeDef metadata and the streaming MetaContext type table.

use core::str::from_utf8;

use ihash::HashMap;

use crate::{
  error::{Error, Result},
  schema::{FieldDef, FieldType, TypeDef},
  type_id as tid,
  wire::{Reader, put_var_u32},
};

/// Field count stored directly in the metadata header.
pub(crate) const SMALL_NUM_FIELDS: usize = 31;
/// Body size stored directly in the TypeDef header.
pub(crate) const TYPE_META_SIZE_INLINE: usize = 255;
/// High bits of the TypeDef header carrying the schema hash.
pub(crate) const TYPE_META_HASH_BITS: u32 = 52;
/// Left shift applied to the schema hash before it enters the header.
pub(crate) const TYPE_META_HASH_SHIFT: u32 = 64 - TYPE_META_HASH_BITS;
/// Struct metadata marker.
pub(crate) const STRUCT_FLAG: u8 = 0x80;
/// Compatible-struct metadata marker.
pub(crate) const COMPATIBLE_FLAG: u8 = 0x40;
/// Name-registration metadata marker.
pub(crate) const REGISTER_BY_NAME_FLAG: u8 = 0x20;
/// Field id mode marker in field-name encoding bits.
const FIELD_ID_ENCODING: u8 = 0b11;
/// Largest field id stored in four header bits.
const SMALL_FIELD_ID: u32 = 0b1111;
/// Reserved TypeDef header bits.
pub(crate) const RESERVED_META_MASK: i64 = 0b111 << 9;
/// Largest accepted field count in one TypeDef.
pub(crate) const MAX_TYPE_FIELDS: usize = 4096;
/// Compressed TypeDef marker.
pub(crate) const COMPRESS_META_FLAG: i64 = 1 << 8;

/// Writes one field into a TypeDef body.
pub(crate) fn put_field(out: &mut Vec<u8>, field: &FieldDef) -> Result<()> {
  let field_type = field.field_type();
  let mut header = (field.nullable as u8) << 1;
  if field.tag >= 0 {
    let tag = field.tag as u32;
    header |= FIELD_ID_ENCODING << 6;
    header |= (tag.min(SMALL_FIELD_ID) as u8) << 2;
    out.push(header);
    if tag >= SMALL_FIELD_ID {
      put_var_u32(out, tag - SMALL_FIELD_ID);
    }
    field_type.put_meta(out, false)?;
  } else {
    if field.name.is_empty() {
      return Err(Error::Schema("name-identified field must have a name"));
    }
    let name_len = field.name.len();
    let size = name_len.saturating_sub(1);
    header |= (size.min(0b1111) as u8) << 2;
    out.push(header);
    if size >= 0b1111 {
      put_var_u32(
        out,
        u32::try_from(size - 0b1111).map_err(|_| Error::Schema("field name is too long"))?,
      );
    }
    field_type.put_meta(out, false)?;
    out.extend_from_slice(field.name.as_bytes());
  }
  Ok(())
}

/// Reads one field from a TypeDef body.
pub(crate) fn read_field(reader: &mut Reader<'_>) -> Result<FieldDef> {
  let header = reader.read_u8()?;
  if header & 1 != 0 {
    return Err(Error::Corrupt("reference tracking is unsupported"));
  }
  let nullable = header & 2 != 0;
  let enc = (header >> 6) & 0b11;
  if enc == FIELD_ID_ENCODING {
    let mut tag = u32::from((header >> 2) & SMALL_FIELD_ID as u8);
    if tag == SMALL_FIELD_ID {
      tag = tag
        .checked_add(reader.read_var_u32()?)
        .ok_or(Error::Corrupt("field id overflows"))?;
    }
    let field_type = FieldType::read_meta(reader, false, nullable)?;
    return Ok(FieldDef {
      tag: i32::try_from(tag).map_err(|_| Error::Corrupt("field id exceeds i32"))?,
      name: String::new(),
      ty: field_type.to_type()?,
      nullable,
    });
  }
  let mut name_len = usize::from((header >> 2) & 0b1111);
  if name_len == 0b1111 {
    name_len = name_len
      .checked_add(reader.read_var_u32()? as usize)
      .ok_or(Error::Corrupt("field name length overflows"))?;
  }
  name_len += 1;
  let field_type = FieldType::read_meta(reader, false, nullable)?;
  let name = reader.take(name_len)?;
  if enc != 0 {
    return Err(Error::Corrupt("compressed field names are unsupported"));
  }
  let name = from_utf8(name).map_err(|_| Error::Corrupt("field name is not valid UTF-8"))?;
  Ok(FieldDef {
    tag: -1,
    name: name.to_owned(),
    ty: field_type.to_type()?,
    nullable,
  })
}

/// Reads a TypeDef body.
pub(crate) fn read_body(reader: &mut Reader<'_>) -> Result<TypeDef> {
  let meta_header = reader.read_u8()?;
  if meta_header & STRUCT_FLAG == 0 {
    let kind = meta_header & 0b1111;
    if meta_header & 0b0111_0000 != 0 || kind > 5 {
      return Err(Error::Corrupt("invalid non-struct TypeDef header"));
    }
    if matches!(kind, 1 | 3 | 5) {
      read_meta_string(reader)?;
      read_meta_string(reader)?;
    } else {
      let _ = reader.read_var_u32()?;
    }
    return Ok(TypeDef::from_wire(u32::MAX, String::new(), Vec::new()));
  }
  let mut field_count = usize::from(meta_header & SMALL_NUM_FIELDS as u8);
  if field_count == SMALL_NUM_FIELDS {
    field_count = field_count
      .checked_add(reader.read_var_u32()? as usize)
      .ok_or(Error::Corrupt("field count overflows"))?;
  }
  if field_count > MAX_TYPE_FIELDS || field_count > reader.remaining() {
    return Err(Error::Corrupt("field count exceeds the metadata body"));
  }
  let register_by_name = meta_header & REGISTER_BY_NAME_FLAG != 0;
  let name = if register_by_name {
    read_meta_string(reader)?;
    read_meta_string(reader)?
  } else {
    String::new()
  };
  let type_id = if register_by_name {
    u32::MAX
  } else {
    reader.read_var_u32()?
  };
  let mut field_li = Vec::with_capacity(field_count);
  for _ in 0..field_count {
    field_li.push(read_field(reader)?);
  }
  Ok(TypeDef::from_wire(type_id, name, field_li))
}

fn read_meta_string(reader: &mut Reader<'_>) -> Result<String> {
  let header = reader.read_u8()?;
  let encoding = header & 0b11;
  let mut len = usize::from(header >> 2);
  if len >= 0b111111 {
    len = len
      .checked_add(reader.read_var_u32()? as usize)
      .ok_or(Error::Corrupt("name length overflows"))?;
  }
  let bytes = reader.take(len)?;
  if encoding != 0 {
    return Err(Error::Corrupt("compressed type names are unsupported"));
  }
  from_utf8(bytes)
    .map(str::to_owned)
    .map_err(|_| Error::Corrupt("type name is not valid UTF-8"))
}

/// Streaming writer-side metadata table.
#[derive(Debug, Default)]
pub struct MetaWrite {
  index_map: HashMap<u32, u32>,
  next: u32,
}

impl MetaWrite {
  /// Writes a struct type header, inlining the TypeDef on first use.
  pub fn write_type_info(&mut self, out: &mut Vec<u8>, type_def: &TypeDef) -> Result<()> {
    out.push(tid::COMPATIBLE_STRUCT as u8);
    if let Some(&index) = self.index_map.get(&type_def.type_id) {
      put_var_u32(out, (index << 1) | 1);
      return Ok(());
    }
    let index = self.next;
    self.next = self.next.saturating_add(1);
    self.index_map.insert(type_def.type_id, index);
    put_var_u32(out, index << 1);
    out.extend_from_slice(&type_def.bytes()?);
    Ok(())
  }
}

/// Streaming reader-side metadata table.
#[derive(Debug, Default)]
pub struct MetaRead {
  type_def_li: Vec<TypeDef>,
}

/// One inline value type header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireInfo {
  /// Wire type id.
  pub id: u32,
  /// Struct TypeDef index when the value carries metadata.
  pub type_def: Option<usize>,
}

impl MetaRead {
  /// Reads a struct type header and returns its table index.
  pub fn read_type_info(&mut self, reader: &mut Reader<'_>) -> Result<usize> {
    let info = self.read_wire_info(reader)?;
    info.type_def.ok_or(Error::UnsupportedType(info.id))
  }

  /// Reads one value type header, retaining struct metadata.
  pub fn read_wire_info(&mut self, reader: &mut Reader<'_>) -> Result<WireInfo> {
    let id = u32::from(reader.read_u8()?);
    if !tid::is_struct(id) {
      if tid::is_enum(id) || tid::is_union(id) {
        let _ = reader.read_var_u32()?;
      }
      return Ok(WireInfo { id, type_def: None });
    }
    let marker = reader.read_var_u32()?;
    let index = (marker >> 1) as usize;
    if marker & 1 == 1 {
      if index >= self.type_def_li.len() {
        return Err(Error::Corrupt("metadata index is not defined"));
      }
      return Ok(WireInfo {
        id,
        type_def: Some(index),
      });
    }
    if index != self.type_def_li.len() {
      return Err(Error::Corrupt("metadata index is out of order"));
    }
    let type_def = TypeDef::from_reader(reader)?;
    self.type_def_li.push(type_def);
    Ok(WireInfo {
      id,
      type_def: Some(index),
    })
  }

  /// Borrows a decoded TypeDef.
  pub fn type_def(&self, index: usize) -> Result<&TypeDef> {
    self
      .type_def_li
      .get(index)
      .ok_or(Error::Corrupt("metadata index is not defined"))
  }
}

/// Catalog of TypeDefs shared out of band by table id and schema version.
#[derive(Debug, Clone, Default)]
pub struct TypeCatalog {
  type_def_map: HashMap<(u64, u32), TypeDef>,
  id_map: HashMap<u32, TypeDef>,
}

impl TypeCatalog {
  /// Empty catalog.
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers a schema version for one table.
  pub fn insert(&mut self, table_id: u64, schema_ver: u32, type_def: TypeDef) {
    self.id_map.insert(type_def.type_id, type_def.clone());
    self.type_def_map.insert((table_id, schema_ver), type_def);
  }

  /// Registers a nested struct definition by type id.
  pub fn insert_type(&mut self, type_def: TypeDef) {
    self.id_map.insert(type_def.type_id, type_def);
  }

  /// Looks up one table schema version.
  pub fn get(&self, table_id: u64, schema_ver: u32) -> Option<&TypeDef> {
    self.type_def_map.get(&(table_id, schema_ver))
  }

  /// Looks up one nested struct type.
  pub fn get_type(&self, type_id: u32) -> Option<&TypeDef> {
    self.id_map.get(&type_id)
  }
}
