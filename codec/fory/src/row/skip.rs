//! Wire skipping used to project away and evolve unselected columns.

use crate::{
  codec::{MAX_CONTAINER_ITEM, MAX_UNBACKED_ITEM},
  decimal,
  error::{Error, Result},
  meta::{MAX_DEPTH, MetaRead, TypeCatalog, WireInfo},
  schema::{FieldType, ForyType},
  type_id as tid,
  wire::Reader,
};

/// Reads one reference flag, accepting only the forward reference forms.
pub(crate) fn read_ref_flag(reader: &mut Reader<'_>) -> Result<bool> {
  match reader.read_i8()? {
    tid::REF_NULL => Ok(true),
    tid::REF_NOT_NULL | tid::REF_VALUE => Ok(false),
    tid::REF => Err(Error::Corrupt("back-references are unsupported")),
    _ => Err(Error::Corrupt("reference flag is invalid")),
  }
}

/// Skips one Fory string without decoding or validating its payload.
///
/// The length header is byte-sized for every encoding, so a skipped column may
/// hold non-ASCII Latin-1 or UTF-16 data without a UTF-8 conversion.
fn skip_str(reader: &mut Reader<'_>) -> Result<()> {
  let header = reader.read_var_u36()?;
  if header & 0b11 > 2 {
    return Err(Error::Corrupt("string encoding is unknown"));
  }
  let len = usize::try_from(header >> 2).map_err(|_| Error::Corrupt("string is too long"))?;
  reader.skip(len)
}

pub(crate) fn skip_field(
  reader: &mut Reader<'_>,
  wire: &FieldType,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
  depth: usize,
) -> Result<()> {
  if (wire.nullable || wire.track_ref) && read_ref_flag(reader)? {
    return Ok(());
  }
  skip_value(reader, wire, local, catalog, meta, depth)
}

pub(crate) fn skip_value(
  reader: &mut Reader<'_>,
  wire: &FieldType,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
  depth: usize,
) -> Result<()> {
  match wire.id {
    tid::BOOL | tid::INT8 | tid::UINT8 | tid::FLOAT8 => reader.skip(1),
    tid::INT16 | tid::UINT16 | tid::FLOAT16 | tid::BFLOAT16 => reader.skip(2),
    tid::INT32 | tid::UINT32 | tid::FLOAT32 => reader.skip(4),
    tid::INT64 | tid::UINT64 | tid::FLOAT64 => reader.skip(8),
    tid::INT128 | tid::U128 => reader.skip(16),
    tid::VARINT32 | tid::VAR_UINT32 => reader.read_var_u32().map(|_| ()),
    tid::VARINT64 | tid::VAR_UINT64 => reader.read_var_u64().map(|_| ()),
    tid::TAGGED_INT64 => reader.read_tagged_i64().map(|_| ()),
    tid::TAGGED_UINT64 => reader.read_tagged_u64().map(|_| ()),
    tid::STRING => skip_str(reader),
    tid::BINARY | tid::UINT8_ARRAY => reader.read_bin().map(|_| ()),
    tid::TIMESTAMP => reader.read_timestamp().map(|_| ()),
    tid::DATE => reader.read_var_i64().map(|_| ()),
    tid::DURATION => {
      reader.read_var_i64()?;
      reader.skip(4)
    }
    tid::DECIMAL => decimal::skip_numeric(reader),
    tid::NONE => Ok(()),
    tid::LIST | tid::SET => skip_list(reader, wire, local, catalog, meta, depth),
    tid::MAP => skip_map(reader, wire, local, catalog, meta, depth),
    tid::ENUM | tid::NAMED_ENUM => reader.read_var_u32().map(|_| ()),
    tid::UNION | tid::TYPED_UNION | tid::NAMED_UNION => skip_union(reader, catalog, meta, depth),
    id if tid::is_struct(id) => {
      let type_id = match local.map(ForyType::base) {
        Some(ForyType::Struct(type_id)) => *type_id,
        _ => u32::MAX,
      };
      skip_struct_value(reader, type_id, meta, catalog, depth)
    }
    id if tid::is_primitive_array(id) => {
      let len = reader.read_var_u32()? as usize;
      reader.skip(len)
    }
    other => Err(Error::UnsupportedType(other)),
  }
}

fn skip_struct_value(
  reader: &mut Reader<'_>,
  type_id: u32,
  meta: Option<&mut MetaRead>,
  catalog: Option<&TypeCatalog>,
  depth: usize,
) -> Result<()> {
  if let Some(meta) = meta {
    let info = meta.read_wire_info(reader, depth)?;
    if !tid::is_struct(info.id) {
      return Err(Error::UnsupportedType(info.id));
    }
    let index = info.type_def.ok_or(Error::UnsupportedType(info.id))?;
    skip_inline_struct(reader, meta, index, catalog, depth)
  } else {
    skip_struct_body(reader, type_id, catalog, depth)
  }
}

pub(crate) fn skip_inline_struct(
  reader: &mut Reader<'_>,
  meta: &mut MetaRead,
  index: usize,
  catalog: Option<&TypeCatalog>,
  depth: usize,
) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Corrupt("struct nesting exceeds the depth limit"));
  }
  // Clone the shared handle once so the mutable metadata borrow inside the
  // loop stays free and no wire type is rebuilt per field.
  let type_def = meta.type_def_rc(index)?;
  for (field_index, field) in type_def.field_li.iter().enumerate() {
    let wire = type_def
      .wire_type(field_index)
      .ok_or(Error::Corrupt("metadata field index is out of range"))?;
    skip_field(
      reader,
      wire,
      Some(&field.ty),
      catalog,
      Some(meta),
      depth + 1,
    )?;
  }
  Ok(())
}

pub(crate) fn skip_struct_body(
  reader: &mut Reader<'_>,
  type_id: u32,
  catalog: Option<&TypeCatalog>,
  depth: usize,
) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Corrupt("struct nesting exceeds the depth limit"));
  }
  let catalog = catalog.ok_or(Error::Schema("nested struct needs a type catalog"))?;
  let type_def = catalog
    .get_type(type_id)
    .ok_or(Error::Schema("nested struct type is not defined"))?;
  for (index, field) in type_def.field_li.iter().enumerate() {
    let wire = type_def
      .wire_type(index)
      .ok_or(Error::Corrupt("metadata field index is out of range"))?;
    skip_field(
      reader,
      wire,
      Some(&field.ty),
      Some(catalog),
      None,
      depth + 1,
    )?;
  }
  Ok(())
}

fn skip_list(
  reader: &mut Reader<'_>,
  wire: &FieldType,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
  depth: usize,
) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Corrupt("list nesting exceeds the depth limit"));
  }
  let len = reader.read_var_u32()? as usize;
  if len > MAX_CONTAINER_ITEM {
    return Err(Error::Corrupt("list length exceeds the container limit"));
  }
  if len == 0 {
    return Ok(());
  }
  let header = reader.read_u8()?;
  if header & tid::TRACKING_REF != 0 {
    return Err(Error::UnsupportedType(tid::LIST));
  }
  let has_null = header & tid::HAS_NULL != 0;
  let same_type = header & tid::IS_SAME_TYPE != 0;
  let declared = header & tid::DECL_ELEMENT_TYPE != 0;
  let local_elem = match local.map(ForyType::base) {
    Some(ForyType::List(elem)) => Some(elem.as_ref()),
    _ => None,
  };
  // A shared-schema body has no outer metadata table; inline element metadata
  // is self-contained, so a local table suffices to skip it.
  let mut local_meta = MetaRead::default();
  let mut meta = meta.or(Some(&mut local_meta));
  let mut unbacked = 0;
  if !same_type {
    for _ in 0..len {
      let before = reader.position();
      if has_null && read_ref_flag(reader)? {
        continue;
      }
      let info = meta
        .as_deref_mut()
        .ok_or(Error::UnsupportedType(tid::LIST))?
        .read_wire_info(reader, depth + 1)?;
      skip_info(
        reader,
        info,
        local_elem,
        catalog,
        meta.as_deref_mut(),
        depth + 1,
      )?;
      unbacked = track_unbacked(reader, before, unbacked)?;
    }
    return Ok(());
  }
  let elem_wire = if declared {
    let elem_wire = wire
      .generic_li
      .first()
      .cloned()
      .ok_or(Error::Corrupt("list element type is missing"))?;
    if tid::is_struct(elem_wire.id) {
      let type_id = match local_elem.map(ForyType::base) {
        Some(ForyType::Struct(type_id)) => *type_id,
        _ => u32::MAX,
      };
      for _ in 0..len {
        let before = reader.position();
        if has_null && read_ref_flag(reader)? {
          continue;
        }
        skip_struct_body(reader, type_id, catalog, depth + 1)?;
        unbacked = track_unbacked(reader, before, unbacked)?;
      }
      return Ok(());
    }
    elem_wire
  } else {
    let info = meta
      .as_deref_mut()
      .ok_or(Error::UnsupportedType(tid::LIST))?
      .read_wire_info(reader, depth + 1)?;
    let mut unbacked = 0;
    for _ in 0..len {
      let before = reader.position();
      if has_null && read_ref_flag(reader)? {
        continue;
      }
      skip_info(
        reader,
        info,
        local_elem,
        catalog,
        meta.as_deref_mut(),
        depth + 1,
      )?;
      unbacked = track_unbacked(reader, before, unbacked)?;
    }
    return Ok(());
  };
  for _ in 0..len {
    let before = reader.position();
    if has_null && read_ref_flag(reader)? {
      continue;
    }
    skip_value(
      reader,
      &elem_wire,
      local_elem,
      catalog,
      meta.as_deref_mut(),
      depth + 1,
    )?;
    unbacked = track_unbacked(reader, before, unbacked)?;
  }
  Ok(())
}

fn skip_info(
  reader: &mut Reader<'_>,
  info: WireInfo,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
  depth: usize,
) -> Result<()> {
  if tid::is_struct(info.id) {
    if let Some(index) = info.type_def {
      let meta = meta.ok_or(Error::UnsupportedType(info.id))?;
      return skip_inline_struct(reader, meta, index, catalog, depth);
    }
    let type_id = info
      .user_type_id
      .or_else(|| match local.map(ForyType::base) {
        Some(ForyType::Struct(type_id)) => Some(*type_id),
        _ => None,
      })
      .unwrap_or(u32::MAX);
    return skip_struct_body(reader, type_id, catalog, depth);
  }
  skip_value(
    reader,
    &FieldType::new(info.id, false, false, Vec::new()),
    local,
    catalog,
    meta,
    depth,
  )
}

fn skip_map(
  reader: &mut Reader<'_>,
  wire: &FieldType,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
  depth: usize,
) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Corrupt("map nesting exceeds the depth limit"));
  }
  let len = reader.read_var_u32()? as usize;
  if len > MAX_CONTAINER_ITEM {
    return Err(Error::Corrupt("map length exceeds the container limit"));
  }
  let (local_key, local_value) = match local.map(ForyType::base) {
    Some(ForyType::Map(key, value)) => (Some(key.as_ref()), Some(value.as_ref())),
    _ => (None, None),
  };
  let key_wire = wire.generic_li.first();
  let value_wire = wire.generic_li.get(1);
  let mut local_meta = MetaRead::default();
  let mut meta = meta.or(Some(&mut local_meta));
  let mut read = 0usize;
  let mut unbacked = 0;
  while read < len {
    let before = reader.position();
    let header = reader.read_u8()?;
    if header & (tid::TRACKING_REF | tid::TRACKING_VALUE_REF) != 0 {
      return Err(Error::UnsupportedType(tid::MAP));
    }
    let key_null = header & tid::KEY_NULL != 0;
    let value_null = header & tid::VALUE_NULL != 0;
    let key_declared = header & tid::DECL_KEY_TYPE != 0;
    let value_declared = header & tid::DECL_VALUE_TYPE != 0;
    if key_null && value_null {
      read += 1;
      continue;
    }
    if key_null {
      let value_entry = read_entry_wire(
        reader,
        value_declared,
        value_wire,
        meta.as_deref_mut(),
        depth + 1,
      )?;
      skip_entry(
        reader,
        &value_entry,
        local_value,
        catalog,
        meta.as_deref_mut(),
        depth + 1,
      )?;
      read += 1;
      unbacked = track_unbacked(reader, before, unbacked)?;
      continue;
    }
    if value_null {
      let key_entry = read_entry_wire(
        reader,
        key_declared,
        key_wire,
        meta.as_deref_mut(),
        depth + 1,
      )?;
      skip_entry(
        reader,
        &key_entry,
        local_key,
        catalog,
        meta.as_deref_mut(),
        depth + 1,
      )?;
      read += 1;
      unbacked = track_unbacked(reader, before, unbacked)?;
      continue;
    }
    let chunk = usize::from(reader.read_u8()?);
    if chunk == 0 || chunk > len - read {
      return Err(Error::Corrupt("map chunk exceeds the entry count"));
    }
    let key_entry = read_entry_wire(
      reader,
      key_declared,
      key_wire,
      meta.as_deref_mut(),
      depth + 1,
    )?;
    let value_entry = read_entry_wire(
      reader,
      value_declared,
      value_wire,
      meta.as_deref_mut(),
      depth + 1,
    )?;
    for _ in 0..chunk {
      let entry_start = reader.position();
      skip_entry(
        reader,
        &key_entry,
        local_key,
        catalog,
        meta.as_deref_mut(),
        depth + 1,
      )?;
      skip_entry(
        reader,
        &value_entry,
        local_value,
        catalog,
        meta.as_deref_mut(),
        depth + 1,
      )?;
      unbacked = track_unbacked(reader, entry_start, unbacked)?;
    }
    read += chunk;
  }
  Ok(())
}

struct EntryWire {
  wire: FieldType,
  info: Option<WireInfo>,
}

fn read_entry_wire(
  reader: &mut Reader<'_>,
  declared: bool,
  generic: Option<&FieldType>,
  meta: Option<&mut MetaRead>,
  depth: usize,
) -> Result<EntryWire> {
  if declared {
    let wire = generic
      .cloned()
      .ok_or(Error::Corrupt("map entry type is missing"))?;
    return Ok(EntryWire { wire, info: None });
  }
  let info = meta
    .ok_or(Error::UnsupportedType(tid::MAP))?
    .read_wire_info(reader, depth)?;
  Ok(EntryWire {
    wire: FieldType::new(info.id, false, false, Vec::new()),
    info: Some(info),
  })
}

fn skip_entry(
  reader: &mut Reader<'_>,
  entry: &EntryWire,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
  depth: usize,
) -> Result<()> {
  if let Some(info) = entry.info {
    return skip_info(reader, info, local, catalog, meta, depth);
  }
  if tid::is_struct(entry.wire.id) {
    let type_id = match local.map(ForyType::base) {
      Some(ForyType::Struct(type_id)) => *type_id,
      _ => u32::MAX,
    };
    return skip_struct_body(reader, type_id, catalog, depth);
  }
  skip_value(reader, &entry.wire, local, catalog, meta, depth)
}

fn skip_union(
  reader: &mut Reader<'_>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
  depth: usize,
) -> Result<()> {
  let _case = reader.read_var_u32()?;
  if read_ref_flag(reader)? {
    return Ok(());
  }
  // A shared-schema body has no outer metadata table; the union case metadata
  // is self-contained, so a local table suffices to skip it.
  let mut local_meta = MetaRead::default();
  let mut meta = meta.or(Some(&mut local_meta));
  let info = meta
    .as_deref_mut()
    .ok_or(Error::UnsupportedType(tid::UNION))?
    .read_wire_info(reader, depth + 1)?;
  skip_info(reader, info, None, catalog, meta, depth + 1)
}

fn track_unbacked(reader: &Reader<'_>, before: usize, unbacked: usize) -> Result<usize> {
  if reader.position() == before {
    let next = unbacked + 1;
    if next > MAX_UNBACKED_ITEM {
      return Err(Error::Corrupt("elements consume no wire bytes"));
    }
    Ok(next)
  } else {
    Ok(0)
  }
}
