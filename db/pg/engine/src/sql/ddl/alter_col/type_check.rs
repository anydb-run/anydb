//! Storage-encoding, typmod and string-rewrite checks for `ALTER COLUMN TYPE`.

use anydb_base::{Datum, SqlArrayBuilder, SqlDecimal};
use anydb_catalog::is_int_handle_type;
use anydb_pg_err::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
  SQLSTATE_STRING_DATA_LENGTH_MISMATCH, SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
};
use anydb_plan::numeric_bounds;
use anydb_spi_type::CharacterWidth;

use crate::sql::{ddl::prelude::*, dml_host::coerce_for_column};

/// Physical Row v2 payload and index-key equivalence class.
///
/// Mirrors `encode_v2_col` / `decode_v2_col` in `anydb_store::datum` and
/// `key_datum` in `anydb_index::key`: types in one class encode the same
/// value into identical row payload bytes and identical index key bytes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StorageEncoding {
  SignedInt,
  UnsignedInt,
  Float,
  Text,
}

/// Classifies one scalar type by its physical storage encoding.
const fn storage_encoding(ty: SqlType) -> Option<StorageEncoding> {
  match ty {
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Year => Some(StorageEncoding::SignedInt),
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 => {
      Some(StorageEncoding::UnsignedInt)
    }
    SqlType::Float4 | SqlType::Float8 => Some(StorageEncoding::Float),
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Clob
    | SqlType::Citext
    | SqlType::Hstore
    | SqlType::Unknown => Some(StorageEncoding::Text),
    _ => None,
  }
}

/// Order-preserving width rank inside one storage encoding class.
fn encoding_width(ty: SqlType) -> u8 {
  match ty {
    SqlType::Bool => 0,
    SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Year | SqlType::Uint2 => 2,
    SqlType::Int4 | SqlType::Uint4 => 4,
    SqlType::Int8 | SqlType::Uint8 => 8,
    SqlType::Float4 => 4,
    SqlType::Float8 => 8,
    _ => 0,
  }
}

/// Whether `ty` stores text without `character(n)` blank padding.
const fn is_unpadded_text(ty: SqlType) -> bool {
  matches!(storage_encoding(ty), Some(StorageEncoding::Text)) && !matches!(ty, SqlType::Bpchar)
}

/// Whether converting `old` to `target` drops `character(n)` blank padding.
pub(super) fn strips_bpchar_blanks(old: &ColumnMeta, target: &ColumnMeta) -> bool {
  old.elem_type.unwrap_or(old.pg_type) == SqlType::Bpchar
    && is_unpadded_text(target.elem_type.unwrap_or(target.pg_type))
}

/// Whether changing `old` to `new` alters the storage encoding class or
/// narrows an integer/float representation (disallowed on populated tables).
pub(super) fn encoding_or_narrowing_rewrite(old: &ColumnMeta, new: &ColumnMeta) -> bool {
  if old.pg_type == new.pg_type {
    if old.pg_type.is_array() || old.pg_type == SqlType::AnyArray {
      return old.elem_type != new.elem_type;
    }
    // `enum_type_oid` only tags a text-backed enum; payload bytes are identical.
    return false;
  }
  if old.elem_type != new.elem_type {
    // Blank-padded `character(n)[]` keeps the string-array payload encoding;
    // the rewrite path trims its elements and retags the array.
    return !(old.elem_type == Some(SqlType::Bpchar)
      && new.elem_type.is_some_and(is_unpadded_text));
  }
  // The string rewrite removes scalar CHAR padding before coercing to text.
  if old.pg_type == SqlType::Bpchar && matches!(new.pg_type, SqlType::Text | SqlType::Varchar) {
    return false;
  }
  let (Some(old_encoding), Some(new_encoding)) =
    (storage_encoding(old.pg_type), storage_encoding(new.pg_type))
  else {
    return true;
  };
  if old_encoding != new_encoding {
    return true;
  }
  match old_encoding {
    StorageEncoding::Text => false,
    StorageEncoding::SignedInt | StorageEncoding::UnsignedInt | StorageEncoding::Float => {
      encoding_width(new.pg_type) < encoding_width(old.pg_type)
    }
  }
}

/// Whether changing `old` to `new` switches a single-column primary key
/// between `CommonPk` and `IntPk`, altering `HandleLayout` / `HandleKind`.
pub(super) fn handle_layout_rewrite(
  scan_meta: &TableMeta,
  old: &ColumnMeta,
  new: &ColumnMeta,
) -> PgResult<bool> {
  let Some(pk_col_li) = scan_meta.pk_col_li().map_err(catalog_diag)? else {
    return Ok(false);
  };
  Ok(
    matches!(pk_col_li, [pk_col] if *pk_col == old.col_id)
      && is_int_handle_type(old.pg_type) != is_int_handle_type(new.pg_type),
  )
}

/// Declared bit width from `bit`/`varbit` typmod.
fn bit_width(col: &ColumnMeta) -> Option<usize> {
  match col.typmod {
    width if width > 0 => Some(width as usize),
    _ if col.pg_type == SqlType::Bit => Some(1),
    _ => None,
  }
}

/// Counts significant integer digits of one finite decimal value.
fn integer_digit_count(value: &SqlDecimal) -> usize {
  let mut raw = Vec::new();
  value.write_text_bytes(&mut raw);
  let raw = raw.strip_prefix(b"-").unwrap_or(&raw);
  let integer = raw.split(|byte| *byte == b'.').next().unwrap_or(raw);
  let first_significant = integer
    .iter()
    .position(|byte| *byte != b'0')
    .unwrap_or(integer.len());
  integer.len() - first_significant
}

/// Width of a narrowing `varchar(n)` target compared with the source column.
pub(super) fn varchar_narrowing(old: &ColumnMeta, target: &ColumnMeta) -> Option<CharacterWidth> {
  if !matches!(target.pg_type, SqlType::Varchar | SqlType::VarcharArray)
    && !(target.pg_type == SqlType::AnyArray && target.elem_type == Some(SqlType::Varchar))
  {
    return None;
  }
  let width = CharacterWidth::from_typmod(target.typmod)?;
  if old.pg_type == target.pg_type
    && CharacterWidth::from_typmod(old.typmod).is_some_and(|prev| prev.get() <= width.get())
  {
    return None;
  }
  Some(width)
}

/// String payload normalization applied while rewriting one column.
pub(super) struct StringRewrite {
  pub(super) width: Option<CharacterWidth>,
  pub(super) pad_char: bool,
  pub(super) strip_blanks: bool,
}

/// Whether one stored string value changes under `spec`.
pub(super) fn string_value_changes(
  target: &ColumnMeta,
  spec: &StringRewrite,
  value: &OwnedDatum,
) -> PgResult<bool> {
  let text_changes = |raw: &str| -> PgResult<bool> {
    if spec.pad_char {
      let Some(width) = CharacterWidth::from_typmod(target.typmod) else {
        return Ok(false);
      };
      let fitted = width.assign_fixed(raw).map_err(|_| {
        pg_error(
          SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
          format!("value too long for type character({})", width.get()),
        )
      })?;
      return Ok(fitted.len() != raw.len());
    }
    let base = if spec.strip_blanks {
      raw.trim_end_matches(' ')
    } else {
      raw
    };
    let fitted = match spec.width {
      Some(width) => width
        .assign(base)
        .map_err(|err| pg_error(SQLSTATE_STRING_DATA_RIGHT_TRUNCATION, err.to_string()))?,
      None => base,
    };
    Ok(fitted.len() != raw.len())
  };
  match value {
    OwnedDatum::Text(text) => text_changes(text.as_str()),
    // A blank-padded source array also changes its element tag.
    OwnedDatum::Array(_) if spec.strip_blanks => Ok(true),
    OwnedDatum::Array(arr) => {
      let view = arr.as_ref();
      let mut changed = false;
      for idx in 0..view.len() {
        if view.is_null(idx) {
          continue;
        }
        let text = view
          .get_str(idx)
          .ok_or_else(|| internal("invalid character array element"))?;
        changed |= text_changes(text)?;
      }
      Ok(changed)
    }
    _ => Ok(false),
  }
}

/// Drops `character(n)` blank padding and retags array elements for `target`.
pub(super) fn normalize_text_payload(
  target: &ColumnMeta,
  value: OwnedDatum,
) -> PgResult<OwnedDatum> {
  match value {
    OwnedDatum::Text(mut text) => {
      let keep = text.as_str().trim_end_matches(' ').len();
      text.truncate(keep);
      Ok(OwnedDatum::Text(text))
    }
    OwnedDatum::Array(arr) => {
      let elem = target.elem_type.unwrap_or(SqlType::Text);
      let view = arr.as_ref();
      let diag =
        |err: anydb_base::Error| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string());
      let dim_li: Vec<i32> = (0..view.ndim())
        .map(|axis| view.dim_len(axis).ok_or_else(|| internal("array shape")))
        .collect::<PgResult<_>>()?;
      let lbound_li: Vec<i32> = (0..view.ndim())
        .map(|axis| view.lbound(axis).ok_or_else(|| internal("array shape")))
        .collect::<PgResult<_>>()?;
      let mut builder = SqlArrayBuilder::with_dim_li(elem, &dim_li, &lbound_li, view.has_null(), 0)
        .map_err(diag)?;
      for idx in 0..view.len() {
        let item = view
          .get_str(idx)
          .map_or(Datum::Null, |s| Datum::Text(s.trim_end_matches(' ')));
        builder.push_datum(item).map_err(diag)?;
      }
      builder.finish().map(OwnedDatum::Array).map_err(diag)
    }
    other => Ok(other),
  }
}

/// Validates one stored value against a narrowed type modifier.
pub(super) fn validate_typmod_narrowing(
  old: &ColumnMeta,
  target: &ColumnMeta,
  value: &OwnedDatum,
) -> PgResult<()> {
  match target.pg_type {
    SqlType::Numeric => {
      let Some((precision, scale)) = numeric_bounds(target.typmod) else {
        return Ok(());
      };
      if numeric_bounds(old.typmod)
        .is_some_and(|(old_precision, old_scale)| precision >= old_precision && scale >= old_scale)
      {
        return Ok(());
      }
      let OwnedDatum::Numeric(decimal) = value else {
        return Ok(());
      };
      if !decimal.is_finite() {
        return Ok(());
      }
      let rounded = decimal.round(i64::from(scale));
      if !rounded.eq(decimal) {
        return Err(pg_error(
          SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
          format!("numeric value requires more than {scale} fractional digits"),
        ));
      }
      let max_integer_digits = usize::from(precision).saturating_sub(usize::from(scale));
      if integer_digit_count(&rounded) > max_integer_digits {
        return Err(pg_error(
          SQLSTATE_NUMERIC_VALUE_OUT_OF_RANGE,
          format!("numeric field overflow for type numeric({precision},{scale})"),
        ));
      }
    }
    SqlType::Bit | SqlType::VarBit => {
      let Some(width) = bit_width(target) else {
        return Ok(());
      };
      if bit_width(old).is_some_and(|old_width| old_width <= width) {
        return Ok(());
      }
      let len = match value {
        OwnedDatum::Bit(bits) => usize::try_from(bits.bit_len()).ok(),
        OwnedDatum::Text(text) => Some(text.as_str().len()),
        _ => None,
      };
      let Some(len) = len else {
        return Ok(());
      };
      if target.pg_type == SqlType::Bit && len != width {
        return Err(pg_error(
          SQLSTATE_STRING_DATA_LENGTH_MISMATCH,
          format!("bit string length {len} does not match type bit({width})"),
        ));
      }
      if len > width {
        return Err(pg_error(
          SQLSTATE_STRING_DATA_RIGHT_TRUNCATION,
          format!("bit string too long for type bit varying({width})"),
        ));
      }
    }
    SqlType::Vector => {
      let Ok(dim) = usize::try_from(target.typmod) else {
        return Ok(());
      };
      if dim == 0 {
        return Ok(());
      }
      if old.pg_type == SqlType::Vector && old.typmod == target.typmod {
        return Ok(());
      }
      let OwnedDatum::Vector(vec) = value else {
        return Ok(());
      };
      if vec.len() != dim {
        return Err(pg_error(
          SQLSTATE_DATA_EXCEPTION,
          format!("expected {dim} dimensions, not {}", vec.len()),
        ));
      }
    }
    _ => {}
  }
  Ok(())
}

/// Coerces one existing value to `new_col`'s declared type for `ALTER COLUMN TYPE`.
pub(super) fn coerce_column_value(new_col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if value.is_null() {
    return Ok(OwnedDatum::Null);
  }
  match (&value, new_col.pg_type) {
    (OwnedDatum::Bool(flag), ty) if ty.is_integer() => {
      coerce_for_column(new_col, OwnedDatum::Int8(i64::from(*flag)))
    }
    _ => coerce_for_column(new_col, value),
  }
}

/// Keeps `missing_val` strictly aligned with `new_col.pg_type` after
/// `ALTER COLUMN TYPE`.
pub(in super::super) fn sync_missing_val_for_type(
  old_col: &ColumnMeta,
  new_col: &mut ColumnMeta,
) -> PgResult<()> {
  let Some(existing) = new_col.missing_val.take() else {
    return Ok(());
  };
  if encoding_or_narrowing_rewrite(old_col, new_col) {
    // Only an empty table passed validation. No row needs the old value.
    return Ok(());
  }
  let existing = if strips_bpchar_blanks(old_col, new_col) {
    normalize_text_payload(new_col, existing)?
  } else {
    existing
  };
  let coerced = coerce_column_value(new_col, existing)?;
  validate_typmod_narrowing(old_col, new_col, &coerced)?;
  if matches!(&coerced, OwnedDatum::Numeric(dec) if !dec.is_finite()) {
    new_col.has_non_finite_numeric = true;
  }
  new_col.missing_val = (!coerced.is_null()).then_some(coerced);
  Ok(())
}
