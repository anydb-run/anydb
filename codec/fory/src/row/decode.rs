//! Dynamic row value decoding with projection and schema evolution.

use core::str;

use anydb_base::{Datum, ROW_INLINE_LEN, RowSlice, SqlDecimal};
use jiff::Timestamp;
use smallvec::SmallVec;
use uuid::Uuid;

use crate::{
  decimal,
  error::{Error, Result},
  meta::{MetaRead, TypeCatalog},
  row::{
    DecodeSpec, Projection,
    coerce::read_num,
    skip::{read_ref_flag, skip_field, skip_inline_struct, skip_struct_body, skip_value},
  },
  schema::{FieldDef, FieldType, ForyType},
  type_id as tid,
  wire::Reader,
};

/// Slot index paired with the index of its parsed decimal in `numeric_li`.
type NumericSlot = (usize, usize);

pub(crate) fn decode_body<'r>(
  reader: &mut Reader<'r>,
  spec: &DecodeSpec<'_, 'r>,
  meta: Option<&mut MetaRead>,
  numeric_li: &'r mut Vec<SqlDecimal>,
) -> Result<RowSlice<'r>> {
  let local_len = spec.local.field_li.len();
  let mut slot_li: SmallVec<[usize; ROW_INLINE_LEN]> = SmallVec::with_capacity(local_len);
  slot_li.resize(local_len, usize::MAX);
  let mut tag_layout: Option<SmallVec<[u32; ROW_INLINE_LEN]>> = None;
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
      let mut has_dup = false;
      for (slot, col) in tag_li.iter().enumerate() {
        let Some(index) = spec.local.index_by_tag(col.get()) else {
          continue;
        };
        if let Some(target) = slot_li.get_mut(index) {
          if *target != usize::MAX {
            has_dup = true;
          }
          *target = slot;
        }
      }
      if has_dup {
        tag_layout = Some(tag_li.iter().map(|item| item.get()).collect());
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
  let mut out_li: SmallVec<[Datum<'r>; ROW_INLINE_LEN]> = SmallVec::with_capacity(out_len);
  out_li.resize(out_len, spec.missing);
  let mut numeric_slot_li: SmallVec<[NumericSlot; 4]> = SmallVec::new();
  let mut meta = meta;

  let mut matched_name = SmallVec::<[u64; 1]>::new();
  for (remote_index, remote_field) in spec.remote.field_li.iter().enumerate() {
    let local_index = match remote_field.tag_id() {
      Some(tag) => spec.local.index_by_tag(tag),
      None => {
        let remote_name = spec.remote.snake_name(remote_index);
        let found = spec
          .local
          .index_by_snake_name(remote_name)
          .filter(|&index| {
            spec
              .local
              .field_li
              .get(index)
              .is_some_and(|field| field.tag < 0)
          });
        if let Some(index) = found
          && mark_index(&mut matched_name, index)
        {
          return Err(Error::Corrupt(
            "remote name field matches an already used local field",
          ));
        }
        found
      }
    };
    let wire = spec
      .remote
      .wire_type(remote_index)
      .ok_or(Error::Corrupt("wire field type is missing"))?;
    let Some(index) = local_index else {
      skip_field(
        reader,
        wire,
        Some(&remote_field.ty),
        spec.catalog,
        meta.as_deref_mut(),
        0,
      )?;
      continue;
    };
    let Some(slot) = slot_li.get(index).copied() else {
      skip_field(
        reader,
        wire,
        Some(&remote_field.ty),
        spec.catalog,
        meta.as_deref_mut(),
        0,
      )?;
      continue;
    };
    if slot == usize::MAX {
      skip_field(
        reader,
        wire,
        Some(&remote_field.ty),
        spec.catalog,
        meta.as_deref_mut(),
        0,
      )?;
      continue;
    }
    if (wire.nullable || wire.track_ref) && read_ref_flag(reader)? {
      store_datum(
        &mut out_li,
        slot,
        tag_layout.as_ref(),
        local_field_tag(spec.local.field_li.get(index)),
        Datum::Null,
      );
      continue;
    }
    let local_field = &spec.local.field_li[index];
    if matches!(local_field.ty.base(), ForyType::Decimal) {
      if wire.id != tid::DECIMAL {
        return Err(Error::UnsupportedType(wire.id));
      }
      let value = decimal::read_numeric(reader)?;
      let numeric_index = numeric_li.len();
      numeric_li.push(value);
      record_numeric_slot(
        &mut numeric_slot_li,
        slot,
        tag_layout.as_ref(),
        local_field_tag(Some(local_field)),
        numeric_index,
      );
      continue;
    }
    let value = decode_value(
      reader,
      wire,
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
  for (slot, numeric_index) in &numeric_slot_li {
    if let (Some(value), Some(target)) = (numeric_li.get(*numeric_index), out_li.get_mut(*slot)) {
      *target = Datum::Numeric(value);
    }
  }
  Ok(RowSlice::from_slice(&out_li))
}

/// Marks `index` in the bit map, returning whether it was already set.
fn mark_index(bit_li: &mut SmallVec<[u64; 1]>, index: usize) -> bool {
  let word = index / 64;
  let bit = 1u64 << (index % 64);
  while bit_li.len() <= word {
    bit_li.push(0);
  }
  let Some(slot) = bit_li.get_mut(word) else {
    return false;
  };
  let already = *slot & bit != 0;
  *slot |= bit;
  already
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
    ForyType::F32 => {
      let value = read_num(reader, wire.id)?.into_f64()?;
      if value.is_finite() && (value < f64::from(f32::MIN) || value > f64::from(f32::MAX)) {
        return Err(Error::Corrupt("float is outside the f32 range"));
      }
      Ok(Datum::Float4(value as f32))
    }
    ForyType::F64 => Ok(Datum::Float8(read_num(reader, wire.id)?.into_f64()?)),
    ForyType::Text | ForyType::Json => match wire.id {
      tid::STRING => Ok(Datum::Text(reader.read_str()?)),
      tid::BINARY | tid::UINT8_ARRAY => {
        let raw = reader.read_bin()?;
        str::from_utf8(raw)
          .map(Datum::Text)
          .map_err(|_| Error::Corrupt("text payload is not valid UTF-8"))
      }
      other => Err(Error::UnsupportedType(other)),
    },
    ForyType::Jsonb => match wire.id {
      tid::BINARY | tid::UINT8_ARRAY => Ok(Datum::Jsonb(reader.read_bin()?)),
      _ => Err(Error::UnsupportedType(wire.id)),
    },
    ForyType::Bytes => match wire.id {
      tid::BINARY | tid::UINT8_ARRAY => Ok(Datum::Bytea(reader.read_bin()?)),
      _ => Err(Error::UnsupportedType(wire.id)),
    },
    ForyType::Uuid => {
      if !matches!(wire.id, tid::BINARY | tid::UINT8_ARRAY) {
        return Err(Error::UnsupportedType(wire.id));
      }
      let raw = reader.read_bin()?;
      let raw: [u8; 16] = raw
        .try_into()
        .map_err(|_| Error::Corrupt("uuid payload is not sixteen bytes"))?;
      Ok(Datum::Uuid(Uuid::from_bytes(raw)))
    }
    ForyType::Timestamp => {
      if wire.id == tid::TIMESTAMP {
        let (sec, nano) = reader.read_timestamp()?;
        let timestamp = Timestamp::new(sec, nano as i32)
          .map_err(|_| Error::Corrupt("timestamp is out of range"))?;
        Ok(Datum::Timestamp(timestamp))
      } else {
        let micro = read_num(reader, wire.id)?.into_i128()?;
        let micro =
          i64::try_from(micro).map_err(|_| Error::Corrupt("timestamp is out of range"))?;
        let timestamp = Timestamp::from_microsecond(micro)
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
      if !tid::is_struct(wire.id) {
        return Err(Error::UnsupportedType(wire.id));
      }
      let start = if let Some(meta) = meta {
        let info = meta.read_wire_info(reader, 0)?;
        if !tid::is_struct(info.id) {
          return Err(Error::UnsupportedType(info.id));
        }
        let index = info.type_def.ok_or(Error::UnsupportedType(info.id))?;
        let start = reader.position();
        skip_inline_struct(reader, meta, index, catalog, 0)?;
        start
      } else {
        let type_id = match remote.base() {
          ForyType::Struct(type_id) => *type_id,
          _ => *type_id,
        };
        let start = reader.position();
        skip_struct_body(reader, type_id, catalog, 0)?;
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
      skip_value(reader, wire, Some(remote), catalog, meta, 0)?;
      let end = reader.position();
      Ok(Datum::Bytea(reader.range(start, end)?))
    }
    ForyType::Map(..) => {
      if wire.id != tid::MAP {
        return Err(Error::UnsupportedType(wire.id));
      }
      let start = reader.position();
      skip_value(reader, wire, Some(remote), catalog, meta, 0)?;
      let end = reader.position();
      Ok(Datum::Bytea(reader.range(start, end)?))
    }
    ForyType::Optional(_) => Err(Error::Value("nested optional value is unsupported")),
    ForyType::Opaque => Err(Error::UnsupportedType(wire.id)),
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
  numeric_slot_li: &mut SmallVec<[NumericSlot; 4]>,
  slot: usize,
  tag_layout: Option<&SmallVec<[u32; ROW_INLINE_LEN]>>,
  tag: Option<u32>,
  numeric_index: usize,
) {
  if let (Some(layout), Some(tag)) = (tag_layout, tag) {
    for (position, item) in layout.iter().enumerate() {
      if *item == tag {
        numeric_slot_li.push((position, numeric_index));
      }
    }
  } else {
    numeric_slot_li.push((slot, numeric_index));
  }
}
