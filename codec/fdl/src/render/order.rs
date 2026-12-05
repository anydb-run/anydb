//! Canonical field ordering shared with `anydb_fory::TypeDef`.

use anydb_fory::type_id as wire;

use crate::ast::{Field, Scalar, TypeExpr};

/// Field order used by `anydb_fory::TypeDef`: primitives first, then nullable
/// primitives, then every other value; each group follows the wire ordering.
pub(crate) fn canonical_order(field_li: &[Field<'_>]) -> Vec<usize> {
  let mut order_li: Vec<usize> = (0..field_li.len()).collect();
  order_li.sort_by(|left, right| {
    let left_field = &field_li[*left];
    let right_field = &field_li[*right];
    let left_group = group(left_field);
    let right_group = group(right_field);
    left_group.cmp(&right_group).then_with(|| {
      if left_group == 2 {
        left_field.tag.cmp(&right_field.tag)
      } else {
        is_compressed(&left_field.ty)
          .cmp(&is_compressed(&right_field.ty))
          .then_with(|| byte_len(&right_field.ty).cmp(&byte_len(&left_field.ty)))
          .then_with(|| wire_id(&left_field.ty).cmp(&wire_id(&right_field.ty)))
          .then_with(|| left_field.tag.cmp(&right_field.tag))
      }
    })
  });
  order_li
}

fn group(field: &Field<'_>) -> u8 {
  if !is_primitive(&field.ty) {
    2
  } else if field.optional {
    1
  } else {
    0
  }
}

fn is_primitive(ty: &TypeExpr<'_>) -> bool {
  matches!(
    ty,
    TypeExpr::Scalar(
      Scalar::Bool
        | Scalar::I8
        | Scalar::U8
        | Scalar::I16
        | Scalar::U16
        | Scalar::I32
        | Scalar::U32
        | Scalar::I64
        | Scalar::U64
        | Scalar::I128
        | Scalar::U128
        | Scalar::F32
        | Scalar::F64
    )
  )
}

fn is_compressed(ty: &TypeExpr<'_>) -> bool {
  matches!(
    ty,
    TypeExpr::Scalar(Scalar::I32 | Scalar::U32 | Scalar::I64 | Scalar::U64)
  )
}

fn byte_len(ty: &TypeExpr<'_>) -> u8 {
  match ty {
    TypeExpr::Scalar(kind) => match kind {
      Scalar::Bool | Scalar::I8 | Scalar::U8 => 1,
      Scalar::I16 | Scalar::U16 => 2,
      Scalar::I32 | Scalar::U32 | Scalar::F32 => 4,
      Scalar::I64 | Scalar::U64 | Scalar::F64 => 8,
      Scalar::I128 | Scalar::U128 => 16,
      _ => 0,
    },
    TypeExpr::Named(_) | TypeExpr::List(_) | TypeExpr::Map(..) => 0,
  }
}

/// Numeric wire id used only for deterministic ordering.
fn wire_id(ty: &TypeExpr<'_>) -> u32 {
  match ty {
    TypeExpr::Scalar(kind) => scalar_wire(*kind),
    TypeExpr::Named(_) => wire::COMPATIBLE_STRUCT,
    TypeExpr::List(_) => wire::LIST,
    TypeExpr::Map(..) => wire::MAP,
  }
}

/// Wire id of a scalar value type.
pub(crate) const fn scalar_wire(kind: Scalar) -> u32 {
  match kind {
    Scalar::Bool => wire::BOOL,
    Scalar::I8 => wire::INT8,
    Scalar::U8 => wire::UINT8,
    Scalar::I16 => wire::INT16,
    Scalar::U16 => wire::UINT16,
    Scalar::I32 => wire::VARINT32,
    Scalar::U32 => wire::VAR_UINT32,
    Scalar::I64 => wire::VARINT64,
    Scalar::U64 => wire::VAR_UINT64,
    Scalar::I128 => wire::INT128,
    Scalar::U128 => wire::U128,
    Scalar::F32 => wire::FLOAT32,
    Scalar::F64 => wire::FLOAT64,
    Scalar::Text | Scalar::Json => wire::STRING,
    Scalar::Bytes | Scalar::Uuid | Scalar::Jsonb => wire::BINARY,
    Scalar::Timestamp => wire::TIMESTAMP,
    Scalar::Decimal => wire::DECIMAL,
  }
}
