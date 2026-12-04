//! Dynamic row encoding, Tag-ID projection and schema-evolution decoding.

use core::str;

use anydb_base::{ColId, Datum, PgNumeric, ROW_INLINE_LEN, RowSlice};
use jiff::Timestamp;
use smallvec::SmallVec;
use uuid::Uuid;

use crate::{
  decimal,
  error::{Error, Result},
  meta::{MetaRead, MetaWrite, TypeCatalog, WireInfo},
  schema::{FieldDef, FieldType, ForyType, TypeDef},
  type_id as tid,
  wire::{
    Reader, put_bytes, put_str, put_timestamp, put_var_i32, put_var_i64, put_var_u32, put_var_u64,
  },
};

/// Byte span of one encoded decimal value.
type NumericSpan = (usize, usize, usize);

/// Requested Tag-ID projection.
#[derive(Debug, Clone, Copy)]
pub enum Projection<'a> {
  /// Every local field.
  All,
  /// Fields listed in output order.
  TagList(&'a [ColId]),
  /// Fields selected by a dense bitmask indexed by Tag ID.
  Mask(&'a [u64]),
}

impl Projection<'_> {
  /// Whether a tag is selected.
  pub fn selected(&self, tag: u32) -> bool {
    match self {
      Self::All => true,
      Self::TagList(tag_li) => tag_li.iter().any(|item| item.get() == tag),
      Self::Mask(word_li) => word_li
        .get(tag as usize / 64)
        .is_some_and(|word| word & (1u64 << (tag % 64)) != 0),
    }
  }
}

/// One row decode request with remote and local schemas.
pub struct DecodeSpec<'a, 'r> {
  /// Schema the payload was written with.
  pub remote: &'a TypeDef,
  /// Schema the caller wants.
  pub local: &'a TypeDef,
  /// Nested struct catalog for shared-schema payloads.
  pub catalog: Option<&'a TypeCatalog>,
  /// Requested columns.
  pub projection: Projection<'a>,
  /// Value used for absent fields.
  pub missing: Datum<'r>,
}

/// Table-bound codec that shares the TypeDef graph out of band.
#[derive(Debug, Clone, Copy)]
pub struct TableCodec<'a> {
  /// Schema used for writes and for the local read target.
  pub schema: &'a TypeDef,
  /// Nested struct definitions shared with the table.
  pub catalog: &'a TypeCatalog,
}

impl<'a> TableCodec<'a> {
  /// Builds a table codec.
  pub const fn new(schema: &'a TypeDef, catalog: &'a TypeCatalog) -> Self {
    Self { schema, catalog }
  }

  /// Builds a table codec from one shared catalog version.
  pub fn from_catalog(catalog: &'a TypeCatalog, table_id: u64, schema_ver: u32) -> Result<Self> {
    let schema = catalog
      .get(table_id, schema_ver)
      .ok_or(Error::Schema("table schema version is not defined"))?;
    Ok(Self { schema, catalog })
  }

  /// Encodes one row body without per-row metadata.
  pub fn encode(&self, row: &RowSlice<'_>) -> Result<Vec<u8>> {
    encode_shared(row, self.schema, self.catalog)
  }

  /// Decodes one row body, filling absent fields with `missing`.
  pub fn decode<'r>(
    &self,
    bytes: &'r [u8],
    projection: Projection<'_>,
    missing: Datum<'r>,
    numeric_li: &'r mut Vec<PgNumeric>,
  ) -> Result<RowSlice<'r>> {
    let spec = DecodeSpec {
      remote: self.schema,
      local: self.schema,
      catalog: Some(self.catalog),
      projection,
      missing,
    };
    decode_shared(bytes, spec, numeric_li)
  }
}

/// Table-level MetaContext shared by every row of one table version.
#[derive(Debug, Clone, Default)]
pub struct MetaContext {
  catalog: TypeCatalog,
}

impl MetaContext {
  /// Empty context.
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers one schema version and its nested struct definitions.
  pub fn insert(&mut self, table_id: u64, schema_ver: u32, type_def: TypeDef) {
    self.catalog.insert(table_id, schema_ver, type_def);
  }

  /// Registers a nested struct definition by type id.
  pub fn insert_type(&mut self, type_def: TypeDef) {
    self.catalog.insert_type(type_def);
  }

  /// Borrows the shared catalog.
  pub fn catalog(&self) -> &TypeCatalog {
    &self.catalog
  }

  /// Builds a row codec for one shared table version.
  pub fn codec(&self, table_id: u64, schema_ver: u32) -> Result<TableCodec<'_>> {
    TableCodec::from_catalog(&self.catalog, table_id, schema_ver)
  }
}

/// Encodes a self-describing payload whose first value inlines the TypeDef.
pub fn encode_payload(
  row: &RowSlice<'_>,
  schema: &TypeDef,
  catalog: &TypeCatalog,
) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  out.push(tid::HEAD_XLANG);
  out.push(tid::REF_NOT_NULL as u8);
  let mut meta = MetaWrite::default();
  meta.write_type_info(&mut out, schema)?;
  encode_body(&mut out, schema, row, Some(catalog), Some(&mut meta))?;
  Ok(out)
}

/// Decodes a self-describing payload, mapping remote fields onto `local`.
pub fn decode_payload<'r>(
  bytes: &'r [u8],
  local: &TypeDef,
  projection: Projection<'_>,
  missing: Datum<'r>,
  numeric_li: &'r mut Vec<PgNumeric>,
) -> Result<RowSlice<'r>> {
  let mut reader = Reader::new(bytes);
  let head = reader.read_u8()?;
  if head & !(tid::HEAD_XLANG | tid::HEAD_OUT_OF_BAND) != 0 {
    return Err(Error::Corrupt("root header bitmap is invalid"));
  }
  if head & tid::HEAD_OUT_OF_BAND != 0 {
    return Err(Error::Corrupt("out-of-band payloads are unsupported"));
  }
  let flag = reader.read_i8()?;
  if flag == tid::REF_NULL {
    return Err(Error::Corrupt("root value is null"));
  }
  if flag != tid::REF_NOT_NULL && flag != tid::REF_VALUE {
    return Err(Error::Corrupt("root reference flag is invalid"));
  }
  let mut meta = MetaRead::default();
  let index = meta.read_type_info(&mut reader)?;
  let remote = meta.type_def(index)?.clone();
  let spec = DecodeSpec {
    remote: &remote,
    local,
    catalog: None,
    projection,
    missing,
  };
  let row = decode_body(&mut reader, &spec, Some(&mut meta), numeric_li)?;
  if !reader.is_empty() {
    return Err(Error::Corrupt("trailing bytes after the root row"));
  }
  Ok(row)
}

/// Encodes one row with the TypeDef already shared by the table catalog.
pub fn encode_shared(
  row: &RowSlice<'_>,
  schema: &TypeDef,
  catalog: &TypeCatalog,
) -> Result<Vec<u8>> {
  let mut out = Vec::new();
  encode_body(&mut out, schema, row, Some(catalog), None)?;
  Ok(out)
}

/// Decodes one shared-schema row from `remote` into `local`.
pub fn decode_shared<'r>(
  bytes: &'r [u8],
  spec: DecodeSpec<'_, 'r>,
  numeric_li: &'r mut Vec<PgNumeric>,
) -> Result<RowSlice<'r>> {
  let mut reader = Reader::new(bytes);
  let row = decode_body(&mut reader, &spec, None, numeric_li)?;
  if !reader.is_empty() {
    return Err(Error::Corrupt("trailing bytes after the shared row"));
  }
  Ok(row)
}

fn encode_body(
  out: &mut Vec<u8>,
  schema: &TypeDef,
  row: &RowSlice<'_>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaWrite>,
) -> Result<()> {
  let mut meta = meta;
  for (index, field) in schema.field_li.iter().enumerate() {
    let datum = row.get(index).unwrap_or(Datum::Null);
    if field.nullable {
      if datum.is_null() {
        out.push(tid::REF_NULL as u8);
        continue;
      }
      out.push(tid::REF_NOT_NULL as u8);
    } else if datum.is_null() {
      return Err(Error::Value("required field is missing"));
    }
    encode_value(out, &field.ty, datum, catalog, meta.as_deref_mut())?;
  }
  Ok(())
}

fn encode_value(
  out: &mut Vec<u8>,
  ty: &ForyType,
  datum: Datum<'_>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaWrite>,
) -> Result<()> {
  match ty.base() {
    ForyType::Bool => out.push(u8::from(datum_to_bool(datum)?)),
    ForyType::I8 => {
      let value = i8::try_from(datum_to_i128(datum)?)
        .map_err(|_| Error::Value("integer is outside the i8 range"))?;
      out.push(value as u8);
    }
    ForyType::U8 => {
      let value = u8::try_from(datum_to_u128(datum)?)
        .map_err(|_| Error::Value("integer is outside the u8 range"))?;
      out.push(value);
    }
    ForyType::I16 => {
      let value = i16::try_from(datum_to_i128(datum)?)
        .map_err(|_| Error::Value("integer is outside the i16 range"))?;
      out.extend_from_slice(&value.to_le_bytes());
    }
    ForyType::U16 => {
      let value = u16::try_from(datum_to_u128(datum)?)
        .map_err(|_| Error::Value("integer is outside the u16 range"))?;
      out.extend_from_slice(&value.to_le_bytes());
    }
    ForyType::I32 => {
      let value = i32::try_from(datum_to_i128(datum)?)
        .map_err(|_| Error::Value("integer is outside the i32 range"))?;
      put_var_i32(out, value);
    }
    ForyType::U32 => {
      let value = u32::try_from(datum_to_u128(datum)?)
        .map_err(|_| Error::Value("integer is outside the u32 range"))?;
      put_var_u32(out, value);
    }
    ForyType::I64 => {
      let value = i64::try_from(datum_to_i128(datum)?)
        .map_err(|_| Error::Value("integer is outside the i64 range"))?;
      put_var_i64(out, value);
    }
    ForyType::U64 => {
      let value = u64::try_from(datum_to_u128(datum)?)
        .map_err(|_| Error::Value("integer is outside the u64 range"))?;
      put_var_u64(out, value);
    }
    ForyType::I128 => out.extend_from_slice(&datum_to_i128(datum)?.to_le_bytes()),
    ForyType::U128 => out.extend_from_slice(&datum_to_u128(datum)?.to_le_bytes()),
    ForyType::F32 => {
      let value = datum_to_f64(datum)?;
      if value.is_finite() && (value < f64::from(f32::MIN) || value > f64::from(f32::MAX)) {
        return Err(Error::Value("float is outside the f32 range"));
      }
      out.extend_from_slice(&(value as f32).to_le_bytes());
    }
    ForyType::F64 => out.extend_from_slice(&datum_to_f64(datum)?.to_le_bytes()),
    ForyType::Text | ForyType::Json => {
      let text = datum
        .as_text()
        .or_else(|| datum.as_bytea().and_then(|raw| str::from_utf8(raw).ok()))
        .ok_or(Error::Value("value is not text"))?;
      put_str(out, text);
    }
    ForyType::Jsonb => match datum {
      Datum::Bytea(raw) => put_bytes(out, raw),
      Datum::Text(text) => put_bytes(out, text.as_bytes()),
      _ => return Err(Error::Value("value is not bytes")),
    },
    ForyType::Bytes => {
      let raw = datum.as_bytea().ok_or(Error::Value("value is not bytes"))?;
      put_bytes(out, raw);
    }
    ForyType::Uuid => match datum {
      Datum::Uuid(uuid) => put_bytes(out, uuid.as_bytes()),
      Datum::Bytea(raw) if raw.len() == 16 => put_bytes(out, raw),
      Datum::Bytea(_) => return Err(Error::Value("uuid payload is not sixteen bytes")),
      _ => return Err(Error::Value("value is not a uuid")),
    },
    ForyType::Timestamp => match datum {
      Datum::Timestamp(timestamp) => {
        put_timestamp(out, timestamp.as_second(), timestamp.subsec_nanosecond());
      }
      _ => return Err(Error::Value("value is not a timestamp")),
    },
    ForyType::Decimal => match datum {
      Datum::Numeric(value) => decimal::put_numeric(out, value)?,
      _ => return Err(Error::Value("value is not numeric")),
    },
    ForyType::Enum(_) => {
      let ordinal = match datum {
        Datum::Int1(value) => u32::try_from(value).map_err(|_| Error::Value("enum is negative"))?,
        Datum::Uint1(value) => u32::from(value),
        Datum::Int2(value) => u32::try_from(value).map_err(|_| Error::Value("enum is negative"))?,
        Datum::Uint2(value) => u32::from(value),
        Datum::Int4(value) => u32::try_from(value).map_err(|_| Error::Value("enum is negative"))?,
        Datum::Uint4(value) => value,
        Datum::Int8(value) => u32::try_from(value).map_err(|_| Error::Value("enum is negative"))?,
        Datum::Uint8(value) => {
          u32::try_from(value).map_err(|_| Error::Value("enum is too large"))?
        }
        _ => return Err(Error::Value("value is not an enum ordinal")),
      };
      put_var_u32(out, ordinal);
    }
    ForyType::Struct(type_id) => {
      let raw = datum
        .as_bytea()
        .ok_or(Error::Value("nested struct value is not a raw body"))?;
      let catalog = catalog.ok_or(Error::Schema("nested struct needs a type catalog"))?;
      let type_def = catalog
        .get_type(*type_id)
        .ok_or(Error::Schema("nested struct type is not defined"))?;
      if let Some(meta) = meta {
        meta.write_type_info(out, type_def)?;
      }
      out.extend_from_slice(raw);
    }
    ForyType::List(_) | ForyType::Map(..) => {
      let raw = datum
        .as_bytea()
        .ok_or(Error::Value("collection value is not a raw body"))?;
      out.extend_from_slice(raw);
    }
    ForyType::Optional(_) => return Err(Error::Value("nested optional value is unsupported")),
  }
  Ok(())
}

fn decode_body<'r>(
  reader: &mut Reader<'r>,
  spec: &DecodeSpec<'_, 'r>,
  meta: Option<&mut MetaRead>,
  numeric_li: &'r mut Vec<PgNumeric>,
) -> Result<RowSlice<'r>> {
  let local_len = spec.local.field_li.len();
  let mut slot_li: SmallVec<[usize; ROW_INLINE_LEN]> = SmallVec::with_capacity(local_len);
  slot_li.resize(local_len, usize::MAX);
  let out_len = match spec.projection {
    Projection::All => {
      for index in 0..local_len {
        if let Some(target) = slot_li.get_mut(index) {
          *target = index;
        }
      }
      local_len
    }
    Projection::TagList(tag_li) => {
      for (index, field) in spec.local.field_li.iter().enumerate() {
        if let Some(tag) = field.tag_id()
          && let Some(slot) = tag_li.iter().position(|item| item.get() == tag)
          && let Some(target) = slot_li.get_mut(index)
        {
          *target = slot;
        }
      }
      tag_li.len()
    }
    Projection::Mask(_) => {
      let mut next = 0;
      for (index, field) in spec.local.field_li.iter().enumerate() {
        if field
          .tag_id()
          .is_some_and(|tag| spec.projection.selected(tag))
          && let Some(target) = slot_li.get_mut(index)
        {
          *target = next;
          next += 1;
        }
      }
      next
    }
  };
  let tag_layout: Option<SmallVec<[u32; ROW_INLINE_LEN]>> = match spec.projection {
    Projection::TagList(tag_li) => Some(tag_li.iter().map(|item| item.get()).collect()),
    _ => None,
  };
  let mut out_li: SmallVec<[Datum<'r>; ROW_INLINE_LEN]> = SmallVec::with_capacity(out_len);
  out_li.resize(out_len, spec.missing);
  let mut numeric_span_li: SmallVec<[NumericSpan; 4]> = SmallVec::new();
  let mut meta = meta;

  let mut matched_name_li: SmallVec<[usize; 8]> = SmallVec::new();
  for remote_field in &spec.remote.field_li {
    let local_index = match remote_field.tag_id() {
      Some(tag) => spec.local.index_by_tag(tag),
      None => {
        let remote_name = to_snake_case(&remote_field.name);
        let found = spec
          .local
          .field_li
          .iter()
          .position(|field| field.tag < 0 && to_snake_case(&field.name) == remote_name);
        if let Some(index) = found {
          if matched_name_li.contains(&index) {
            return Err(Error::Corrupt(
              "remote name field matches an already used local field",
            ));
          }
          matched_name_li.push(index);
        }
        found
      }
    };
    let wire = remote_field.field_type();
    let Some(index) = local_index else {
      skip_field(
        reader,
        &wire,
        Some(&remote_field.ty),
        spec.catalog,
        meta.as_deref_mut(),
      )?;
      continue;
    };
    let Some(slot) = slot_li.get(index).copied() else {
      skip_field(
        reader,
        &wire,
        Some(&remote_field.ty),
        spec.catalog,
        meta.as_deref_mut(),
      )?;
      continue;
    };
    if slot == usize::MAX {
      skip_field(
        reader,
        &wire,
        Some(&remote_field.ty),
        spec.catalog,
        meta.as_deref_mut(),
      )?;
      continue;
    }
    if wire.nullable || wire.track_ref {
      let flag = reader.read_i8()?;
      if flag == tid::REF_NULL {
        store_datum(
          &mut out_li,
          slot,
          tag_layout.as_ref(),
          local_field_tag(spec.local.field_li.get(index)),
          Datum::Null,
        );
        continue;
      }
      if flag != tid::REF_NOT_NULL && flag != tid::REF_VALUE {
        return Err(Error::Corrupt("field reference flag is invalid"));
      }
    }
    let local_field = &spec.local.field_li[index];
    if matches!(local_field.ty.base(), ForyType::Decimal) {
      if wire.id != tid::DECIMAL {
        return Err(Error::UnsupportedType(wire.id));
      }
      let start = reader.position();
      decimal::skip_numeric(reader)?;
      let end = reader.position();
      record_numeric_slot(
        &mut numeric_span_li,
        slot,
        tag_layout.as_ref(),
        local_field_tag(Some(local_field)),
        start,
        end,
      );
      continue;
    }
    let value = decode_value(
      reader,
      &wire,
      &remote_field.ty,
      &local_field.ty,
      spec.catalog,
      meta.as_deref_mut(),
    )?;
    store_datum(
      &mut out_li,
      slot,
      tag_layout.as_ref(),
      local_field_tag(Some(local_field)),
      value,
    );
  }
  let base = numeric_li.len();
  for (_, start, end) in &numeric_span_li {
    let mut numeric_reader = Reader::new(reader.range(*start, *end)?);
    numeric_li.push(decimal::read_numeric(&mut numeric_reader)?);
  }
  for (offset, (slot, ..)) in numeric_span_li.iter().enumerate() {
    if let (Some(value), Some(target)) = (numeric_li.get(base + offset), out_li.get_mut(*slot)) {
      *target = Datum::Numeric(value);
    }
  }
  Ok(RowSlice::from_slice(&out_li))
}

fn decode_value<'r>(
  reader: &mut Reader<'r>,
  wire: &FieldType,
  remote: &ForyType,
  local: &ForyType,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
) -> Result<Datum<'r>> {
  match local.base() {
    ForyType::Bool => Ok(Datum::Bool(read_num(reader, wire.id)?.into_bool()?)),
    ForyType::I8 => Ok(Datum::Int1(
      read_num(reader, wire.id)?
        .into_i128()?
        .try_into()
        .map_err(|_| Error::Corrupt("integer is outside the i8 range"))?,
    )),
    ForyType::U8 => Ok(Datum::Uint1(
      read_num(reader, wire.id)?
        .into_u128()?
        .try_into()
        .map_err(|_| Error::Corrupt("integer is outside the u8 range"))?,
    )),
    ForyType::I16 => Ok(Datum::Int2(
      read_num(reader, wire.id)?
        .into_i128()?
        .try_into()
        .map_err(|_| Error::Corrupt("integer is outside the i16 range"))?,
    )),
    ForyType::U16 => Ok(Datum::Uint2(
      read_num(reader, wire.id)?
        .into_u128()?
        .try_into()
        .map_err(|_| Error::Corrupt("integer is outside the u16 range"))?,
    )),
    ForyType::I32 => Ok(Datum::Int4(
      read_num(reader, wire.id)?
        .into_i128()?
        .try_into()
        .map_err(|_| Error::Corrupt("integer is outside the i32 range"))?,
    )),
    ForyType::U32 => Ok(Datum::Uint4(
      read_num(reader, wire.id)?
        .into_u128()?
        .try_into()
        .map_err(|_| Error::Corrupt("integer is outside the u32 range"))?,
    )),
    ForyType::I64 => Ok(Datum::Int8(
      read_num(reader, wire.id)?
        .into_i128()?
        .try_into()
        .map_err(|_| Error::Corrupt("integer is outside the i64 range"))?,
    )),
    ForyType::U64 => Ok(Datum::Uint8(
      read_num(reader, wire.id)?
        .into_u128()?
        .try_into()
        .map_err(|_| Error::Corrupt("integer is outside the u64 range"))?,
    )),
    ForyType::I128 => Ok(Datum::Int128(read_num(reader, wire.id)?.into_i128()?)),
    ForyType::U128 => Ok(Datum::Uint128(read_num(reader, wire.id)?.into_u128()?)),
    ForyType::F32 => Ok(Datum::Float4(read_num(reader, wire.id)?.into_f64()? as f32)),
    ForyType::F64 => Ok(Datum::Float8(read_num(reader, wire.id)?.into_f64()?)),
    ForyType::Text | ForyType::Json => match wire.id {
      tid::STRING => Ok(Datum::Text(reader.read_str()?)),
      tid::BINARY | tid::UINT8_ARRAY => {
        let raw = reader.read_bytes()?;
        str::from_utf8(raw)
          .map(Datum::Text)
          .map_err(|_| Error::Corrupt("text payload is not valid UTF-8"))
      }
      other => Err(Error::UnsupportedType(other)),
    },
    ForyType::Jsonb | ForyType::Bytes => match wire.id {
      tid::BINARY | tid::UINT8_ARRAY => Ok(Datum::Bytea(reader.read_bytes()?)),
      _ => Err(Error::UnsupportedType(wire.id)),
    },
    ForyType::Uuid => {
      if !matches!(wire.id, tid::BINARY | tid::UINT8_ARRAY) {
        return Err(Error::UnsupportedType(wire.id));
      }
      let raw = reader.read_bytes()?;
      let raw: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::Corrupt("uuid payload is not sixteen bytes"))?;
      Ok(Datum::Uuid(Uuid::from_bytes(raw)))
    }
    ForyType::Timestamp => {
      if wire.id == tid::TIMESTAMP {
        let (seconds, nanos) = reader.read_timestamp()?;
        let timestamp = Timestamp::new(seconds, nanos as i32)
          .map_err(|_| Error::Corrupt("timestamp is out of range"))?;
        Ok(Datum::Timestamp(timestamp))
      } else {
        let micros = read_num(reader, wire.id)?.into_i128()?;
        let micros =
          i64::try_from(micros).map_err(|_| Error::Corrupt("timestamp is out of range"))?;
        let timestamp = Timestamp::from_microsecond(micros)
          .map_err(|_| Error::Corrupt("timestamp is out of range"))?;
        Ok(Datum::Timestamp(timestamp))
      }
    }
    ForyType::Decimal => Err(Error::Value("decimal values require a row context")),
    ForyType::Enum(_) => {
      if !tid::is_enum(wire.id) {
        return Err(Error::UnsupportedType(wire.id));
      }
      let ordinal = reader.read_var_u32()?;
      Ok(match i32::try_from(ordinal) {
        Ok(ordinal) => Datum::Int4(ordinal),
        Err(_) => Datum::Int8(i64::from(ordinal)),
      })
    }
    ForyType::Struct(type_id) => {
      let start = if let Some(meta) = meta {
        let info = meta.read_wire_info(reader)?;
        let index = info.type_def.ok_or(Error::UnsupportedType(info.id))?;
        let start = reader.position();
        skip_inline_struct(reader, meta, index, catalog)?;
        start
      } else {
        let type_id = match remote.base() {
          ForyType::Struct(type_id) => *type_id,
          _ => *type_id,
        };
        let start = reader.position();
        skip_struct_body(reader, type_id, catalog)?;
        start
      };
      let end = reader.position();
      Ok(Datum::Bytea(reader.range(start, end)?))
    }
    ForyType::List(_) => {
      if !matches!(wire.id, tid::LIST | tid::SET) {
        return Err(Error::UnsupportedType(wire.id));
      }
      let start = reader.position();
      skip_value(reader, wire, Some(remote), catalog, meta)?;
      let end = reader.position();
      Ok(Datum::Bytea(reader.range(start, end)?))
    }
    ForyType::Map(..) => {
      if wire.id != tid::MAP {
        return Err(Error::UnsupportedType(wire.id));
      }
      let start = reader.position();
      skip_value(reader, wire, Some(remote), catalog, meta)?;
      let end = reader.position();
      Ok(Datum::Bytea(reader.range(start, end)?))
    }
    ForyType::Optional(_) => Err(Error::Value("nested optional value is unsupported")),
  }
}

fn skip_field(
  reader: &mut Reader<'_>,
  wire: &FieldType,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
) -> Result<()> {
  if wire.nullable || wire.track_ref {
    let flag = reader.read_i8()?;
    if flag == tid::REF_NULL {
      return Ok(());
    }
  }
  skip_value(reader, wire, local, catalog, meta)
}

fn skip_value(
  reader: &mut Reader<'_>,
  wire: &FieldType,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
) -> Result<()> {
  match wire.id {
    tid::BOOL | tid::INT8 | tid::UINT8 => reader.skip(1),
    tid::INT16 | tid::UINT16 | tid::FLOAT16 | tid::BFLOAT16 => reader.skip(2),
    tid::INT32 | tid::UINT32 | tid::FLOAT32 => reader.skip(4),
    tid::INT64 | tid::UINT64 | tid::FLOAT64 => reader.skip(8),
    tid::INT128 | tid::U128 => reader.skip(16),
    tid::VARINT32 | tid::VAR_UINT32 => reader.read_var_u32().map(|_| ()),
    tid::VARINT64 | tid::VAR_UINT64 => reader.read_var_u64().map(|_| ()),
    tid::TAGGED_INT64 => reader.read_tagged_i64().map(|_| ()),
    tid::TAGGED_UINT64 => reader.read_tagged_u64().map(|_| ()),
    tid::STRING => reader.read_str().map(|_| ()),
    tid::BINARY | tid::UINT8_ARRAY => reader.read_bytes().map(|_| ()),
    tid::TIMESTAMP => reader.read_timestamp().map(|_| ()),
    tid::DATE => reader.read_var_i64().map(|_| ()),
    tid::DURATION => {
      reader.read_var_i64()?;
      reader.skip(4)
    }
    tid::DECIMAL => decimal::skip_numeric(reader),
    tid::NONE => Ok(()),
    tid::LIST | tid::SET => skip_list(reader, wire, local, catalog, meta),
    tid::MAP => skip_map(reader, wire, local, catalog, meta),
    tid::ENUM | tid::NAMED_ENUM => reader.read_var_u32().map(|_| ()),
    tid::UNION | tid::TYPED_UNION | tid::NAMED_UNION => skip_union(reader, meta),
    id if tid::is_struct(id) => {
      let type_id = match local.map(ForyType::base) {
        Some(ForyType::Struct(type_id)) => *type_id,
        _ => u32::MAX,
      };
      skip_struct_value(reader, type_id, meta, catalog)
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
) -> Result<()> {
  if let Some(meta) = meta {
    let info = meta.read_wire_info(reader)?;
    let index = info.type_def.ok_or(Error::UnsupportedType(info.id))?;
    skip_inline_struct(reader, meta, index, catalog)
  } else {
    skip_struct_body(reader, type_id, catalog)
  }
}

fn skip_inline_struct(
  reader: &mut Reader<'_>,
  meta: &mut MetaRead,
  index: usize,
  catalog: Option<&TypeCatalog>,
) -> Result<()> {
  let field_len = meta.type_def(index)?.field_li.len();
  for field_index in 0..field_len {
    let wire = {
      let type_def = meta.type_def(index)?;
      type_def
        .field_li
        .get(field_index)
        .ok_or(Error::Corrupt("metadata field index is out of range"))?
        .field_type()
    };
    skip_field(reader, &wire, None, catalog, Some(meta))?;
  }
  Ok(())
}

fn skip_struct_body(
  reader: &mut Reader<'_>,
  type_id: u32,
  catalog: Option<&TypeCatalog>,
) -> Result<()> {
  let catalog = catalog.ok_or(Error::Schema("nested struct needs a type catalog"))?;
  let type_def = catalog
    .get_type(type_id)
    .ok_or(Error::Schema("nested struct type is not defined"))?;
  for field in &type_def.field_li {
    let wire = field.field_type();
    skip_field(reader, &wire, Some(&field.ty), Some(catalog), None)?;
  }
  Ok(())
}

fn skip_list(
  reader: &mut Reader<'_>,
  wire: &FieldType,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
) -> Result<()> {
  let len = reader.read_var_u32()? as usize;
  if len == 0 {
    return Ok(());
  }
  let header = reader.read_u8()?;
  let has_null = header & tid::HAS_NULL != 0;
  let same_type = header & tid::IS_SAME_TYPE != 0;
  let declared = header & tid::DECL_ELEMENT_TYPE != 0;
  let local_elem = match local.map(ForyType::base) {
    Some(ForyType::List(elem)) => Some(elem.as_ref()),
    _ => None,
  };
  let mut meta = meta;
  if !same_type {
    for _ in 0..len {
      if has_null && reader.read_i8()? == tid::REF_NULL {
        continue;
      }
      let info = meta
        .as_deref_mut()
        .ok_or(Error::UnsupportedType(tid::LIST))?
        .read_wire_info(reader)?;
      skip_info(reader, info, catalog, meta.as_deref_mut())?;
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
      return Err(Error::Corrupt(
        "declared struct list elements are unsupported",
      ));
    }
    elem_wire
  } else {
    let info = meta
      .as_deref_mut()
      .ok_or(Error::UnsupportedType(tid::LIST))?
      .read_wire_info(reader)?;
    return skip_list_same_info(reader, len, has_null, info, catalog, meta.as_deref_mut());
  };
  for _ in 0..len {
    if has_null && reader.read_i8()? == tid::REF_NULL {
      continue;
    }
    skip_value(reader, &elem_wire, local_elem, catalog, meta.as_deref_mut())?;
  }
  Ok(())
}

fn skip_list_same_info(
  reader: &mut Reader<'_>,
  len: usize,
  has_null: bool,
  info: WireInfo,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
) -> Result<()> {
  let mut meta = meta;
  for _ in 0..len {
    if has_null && reader.read_i8()? == tid::REF_NULL {
      continue;
    }
    skip_info(reader, info, catalog, meta.as_deref_mut())?;
  }
  Ok(())
}

fn skip_info(
  reader: &mut Reader<'_>,
  info: WireInfo,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
) -> Result<()> {
  if let Some(index) = info.type_def {
    let meta = meta.ok_or(Error::UnsupportedType(info.id))?;
    return skip_inline_struct(reader, meta, index, catalog);
  }
  skip_value(
    reader,
    &FieldType::new(info.id, false, false, Vec::new()),
    None,
    catalog,
    meta,
  )
}

fn skip_map(
  reader: &mut Reader<'_>,
  wire: &FieldType,
  local: Option<&ForyType>,
  catalog: Option<&TypeCatalog>,
  meta: Option<&mut MetaRead>,
) -> Result<()> {
  let len = reader.read_var_u32()? as usize;
  let (local_key, local_value) = match local.map(ForyType::base) {
    Some(ForyType::Map(key, value)) => (Some(key.as_ref()), Some(value.as_ref())),
    _ => (None, None),
  };
  let key_wire = wire.generic_li.first();
  let value_wire = wire.generic_li.get(1);
  let mut meta = meta;
  let mut read = 0usize;
  while read < len {
    let header = reader.read_u8()?;
    let key_null = header & tid::KEY_NULL != 0;
    let value_null = header & tid::VALUE_NULL != 0;
    let key_declared = header & tid::DECL_KEY_TYPE != 0;
    let value_declared = header & tid::DECL_VALUE_TYPE != 0;
    if key_null && value_null {
      read += 1;
      continue;
    }
    if key_null {
      let value_entry = read_entry_wire(reader, value_declared, value_wire, meta.as_deref_mut())?;
      skip_entry(
        reader,
        &value_entry,
        local_value,
        catalog,
        meta.as_deref_mut(),
      )?;
      read += 1;
      continue;
    }
    if value_null {
      let key_entry = read_entry_wire(reader, key_declared, key_wire, meta.as_deref_mut())?;
      skip_entry(reader, &key_entry, local_key, catalog, meta.as_deref_mut())?;
      read += 1;
      continue;
    }
    let chunk = usize::from(reader.read_u8()?);
    if chunk == 0 || chunk > len - read {
      return Err(Error::Corrupt("map chunk exceeds the entry count"));
    }
    let key_entry = read_entry_wire(reader, key_declared, key_wire, meta.as_deref_mut())?;
    let value_entry = read_entry_wire(reader, value_declared, value_wire, meta.as_deref_mut())?;
    for _ in 0..chunk {
      skip_entry(reader, &key_entry, local_key, catalog, meta.as_deref_mut())?;
      skip_entry(
        reader,
        &value_entry,
        local_value,
        catalog,
        meta.as_deref_mut(),
      )?;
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
) -> Result<EntryWire> {
  if declared {
    let wire = generic
      .cloned()
      .ok_or(Error::Corrupt("map entry type is missing"))?;
    if tid::is_struct(wire.id) {
      return Err(Error::Corrupt(
        "declared struct map entries are unsupported",
      ));
    }
    return Ok(EntryWire { wire, info: None });
  }
  let info = meta
    .ok_or(Error::UnsupportedType(tid::MAP))?
    .read_wire_info(reader)?;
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
) -> Result<()> {
  if let Some(info) = entry.info {
    skip_info(reader, info, catalog, meta)
  } else {
    skip_value(reader, &entry.wire, local, catalog, meta)
  }
}

fn skip_union(reader: &mut Reader<'_>, meta: Option<&mut MetaRead>) -> Result<()> {
  let _ = reader.read_var_u32()?;
  let flag = reader.read_i8()?;
  if flag == tid::REF_NULL {
    return Ok(());
  }
  let mut meta = meta;
  let info = meta
    .as_deref_mut()
    .ok_or(Error::UnsupportedType(tid::UNION))?
    .read_wire_info(reader)?;
  skip_info(reader, info, None, meta)
}

enum Num {
  Signed(i128),
  Unsigned(u128),
  Float(f64),
  Bool(bool),
}

impl Num {
  fn into_i128(self) -> Result<i128> {
    match self {
      Self::Signed(value) => Ok(value),
      Self::Unsigned(value) => {
        i128::try_from(value).map_err(|_| Error::Corrupt("integer overflows i128"))
      }
      Self::Bool(value) => Ok(i128::from(value)),
      Self::Float(_) => Err(Error::Corrupt("float is not an integer")),
    }
  }

  fn into_u128(self) -> Result<u128> {
    match self {
      Self::Unsigned(value) => Ok(value),
      Self::Signed(value) => {
        u128::try_from(value).map_err(|_| Error::Corrupt("negative integer is not unsigned"))
      }
      Self::Bool(value) => Ok(u128::from(value)),
      Self::Float(_) => Err(Error::Corrupt("float is not an integer")),
    }
  }

  fn into_f64(self) -> Result<f64> {
    match self {
      Self::Float(value) => Ok(value),
      Self::Signed(value) => Ok(value as f64),
      Self::Unsigned(value) => Ok(value as f64),
      Self::Bool(value) => Ok(if value { 1.0 } else { 0.0 }),
    }
  }

  fn into_bool(self) -> Result<bool> {
    match self {
      Self::Bool(value) => Ok(value),
      Self::Signed(value) => Ok(value != 0),
      Self::Unsigned(value) => Ok(value != 0),
      Self::Float(_) => Err(Error::Corrupt("float is not a boolean")),
    }
  }
}

fn read_num(reader: &mut Reader<'_>, id: u32) -> Result<Num> {
  match id {
    tid::BOOL => Ok(Num::Bool(reader.read_u8()? != 0)),
    tid::INT8 => Ok(Num::Signed(i128::from(reader.read_i8()?))),
    tid::UINT8 => Ok(Num::Unsigned(u128::from(reader.read_u8()?))),
    tid::INT16 => Ok(Num::Signed(i128::from(reader.read_i16()?))),
    tid::UINT16 => Ok(Num::Unsigned(u128::from(reader.read_u16()?))),
    tid::INT32 => Ok(Num::Signed(i128::from(reader.read_i32()?))),
    tid::VARINT32 => Ok(Num::Signed(i128::from(reader.read_var_i32()?))),
    tid::UINT32 => Ok(Num::Unsigned(u128::from(reader.read_u32()?))),
    tid::VAR_UINT32 => Ok(Num::Unsigned(u128::from(reader.read_var_u32()?))),
    tid::INT64 => Ok(Num::Signed(i128::from(reader.read_i64()?))),
    tid::VARINT64 => Ok(Num::Signed(i128::from(reader.read_var_i64()?))),
    tid::TAGGED_INT64 => Ok(Num::Signed(i128::from(reader.read_tagged_i64()?))),
    tid::UINT64 => Ok(Num::Unsigned(u128::from(reader.read_u64()?))),
    tid::VAR_UINT64 => Ok(Num::Unsigned(u128::from(reader.read_var_u64()?))),
    tid::TAGGED_UINT64 => Ok(Num::Unsigned(u128::from(reader.read_tagged_u64()?))),
    tid::INT128 => Ok(Num::Signed(reader.read_i128()?)),
    tid::U128 => Ok(Num::Unsigned(reader.read_u128()?)),
    tid::FLOAT32 => Ok(Num::Float(f64::from(reader.read_f32()?))),
    tid::FLOAT64 => Ok(Num::Float(reader.read_f64()?)),
    other => Err(Error::UnsupportedType(other)),
  }
}

fn datum_to_bool(datum: Datum<'_>) -> Result<bool> {
  match datum {
    Datum::Bool(value) => Ok(value),
    Datum::Int1(value) => Ok(value != 0),
    Datum::Uint1(value) => Ok(value != 0),
    Datum::Int2(value) => Ok(value != 0),
    Datum::Uint2(value) => Ok(value != 0),
    Datum::Int4(value) => Ok(value != 0),
    Datum::Uint4(value) => Ok(value != 0),
    Datum::Int8(value) => Ok(value != 0),
    Datum::Uint8(value) => Ok(value != 0),
    _ => Err(Error::Value("value is not a boolean")),
  }
}

fn datum_to_i128(datum: Datum<'_>) -> Result<i128> {
  match datum {
    Datum::Bool(value) => Ok(i128::from(value)),
    Datum::Int1(value) => Ok(i128::from(value)),
    Datum::Uint1(value) => Ok(i128::from(value)),
    Datum::Int2(value) => Ok(i128::from(value)),
    Datum::Uint2(value) => Ok(i128::from(value)),
    Datum::Int4(value) => Ok(i128::from(value)),
    Datum::Uint4(value) => Ok(i128::from(value)),
    Datum::Int8(value) => Ok(i128::from(value)),
    Datum::Uint8(value) => Ok(i128::from(value)),
    Datum::Int128(value) => Ok(value),
    Datum::Uint128(value) => {
      i128::try_from(value).map_err(|_| Error::Value("unsigned overflows i128"))
    }
    _ => Err(Error::Value("value is not an integer")),
  }
}

fn datum_to_u128(datum: Datum<'_>) -> Result<u128> {
  match datum {
    Datum::Bool(value) => Ok(u128::from(value)),
    Datum::Int1(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint1(value) => Ok(u128::from(value)),
    Datum::Int2(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint2(value) => Ok(u128::from(value)),
    Datum::Int4(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint4(value) => Ok(u128::from(value)),
    Datum::Int8(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint8(value) => Ok(u128::from(value)),
    Datum::Int128(value) => {
      u128::try_from(value).map_err(|_| Error::Value("negative integer is not unsigned"))
    }
    Datum::Uint128(value) => Ok(value),
    _ => Err(Error::Value("value is not an integer")),
  }
}

fn datum_to_f64(datum: Datum<'_>) -> Result<f64> {
  match datum {
    Datum::Float4(value) => Ok(f64::from(value)),
    Datum::Float8(value) => Ok(value),
    other => Ok(datum_to_i128(other)? as f64),
  }
}

fn local_field_tag(field: Option<&FieldDef>) -> Option<u32> {
  field.and_then(FieldDef::tag_id)
}

fn store_datum<'r>(
  out_li: &mut SmallVec<[Datum<'r>; ROW_INLINE_LEN]>,
  slot: usize,
  tag_layout: Option<&SmallVec<[u32; ROW_INLINE_LEN]>>,
  tag: Option<u32>,
  value: Datum<'r>,
) {
  if let (Some(layout), Some(tag)) = (tag_layout, tag) {
    for (position, item) in layout.iter().enumerate() {
      if *item == tag
        && let Some(target) = out_li.get_mut(position)
      {
        *target = value;
      }
    }
  } else if let Some(target) = out_li.get_mut(slot) {
    *target = value;
  }
}

fn record_numeric_slot(
  numeric_span_li: &mut SmallVec<[NumericSpan; 4]>,
  slot: usize,
  tag_layout: Option<&SmallVec<[u32; ROW_INLINE_LEN]>>,
  tag: Option<u32>,
  start: usize,
  end: usize,
) {
  if let (Some(layout), Some(tag)) = (tag_layout, tag) {
    for (position, item) in layout.iter().enumerate() {
      if *item == tag {
        numeric_span_li.push((position, start, end));
      }
    }
  } else {
    numeric_span_li.push((slot, start, end));
  }
}

fn to_snake_case(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 4);
  for (index, ch) in name.chars().enumerate() {
    if ch.is_ascii_uppercase() {
      if index > 0 {
        out.push('_');
      }
      out.push(ch.to_ascii_lowercase());
    } else {
      out.push(ch);
    }
  }
  out
}
