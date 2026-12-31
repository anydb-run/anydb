/// Returns `true` when `ty` is guaranteed to use one fixed exact `u64` sort prefix.
#[inline]
const fn is_exact_prefix_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Int8
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Oid
      | SqlType::Date
      | SqlType::Time
      | SqlType::Float4
      | SqlType::Float8
  )
}

/// Extracts the sort key of one selected row into compact storage.
///
/// Single-column fixed-width order-preserving keys (`Int*`, `Uint*`, `Bool`,
/// `Oid`, `Date`, `Time`, `Float*`) stay completely heap-free (`SortKey::Exact`),
/// while general and composite keys store only the key columns.
fn sort_key_of(chunk: &DataChunk, row: usize, key_li: &[SortKeySpec]) -> Result<(SortKey, u64)> {
  if let [key] = key_li {
    let ty = chunk
      .col_ty()
      .get(key.col)
      .copied()
      .unwrap_or(SqlType::Unknown);
    if is_exact_prefix_type(ty) {
      let value = chunk.datum(row, key.col).ok_or(Error::RowWidth)?;
      if value.is_null() {
        return Ok((SortKey::Exact { is_null: true }, 0));
      }
      if let Some(prefix) = sort_prefix_datum(value, key) {
        return Ok((SortKey::Exact { is_null: false }, prefix));
      }
    }
    let owned = chunk.owned(row, key.col).ok_or(Error::RowWidth)?;
    let prefix = sort_prefix_datum(owned.as_datum(), key).unwrap_or(0);
    return Ok((SortKey::Row(Box::new([owned])), prefix));
  }
  let mut out = Vec::with_capacity(key_li.len());
  for key in key_li {
    out.push(chunk.owned(row, key.col).ok_or(Error::RowWidth)?);
  }
  let prefix = key_li
    .first()
    .and_then(|key| sort_prefix_datum(out.first()?.as_datum(), key))
    .unwrap_or(0);
  Ok((SortKey::Row(out.into_boxed_slice()), prefix))
}

/// Compares NULL against non-NULL under `key`.
#[inline]
const fn cmp_null_vs_value(left_null: bool, key: &SortKeySpec) -> Ordering {
  let null_first = match key.null_order {
    NullOrder::First => true,
    NullOrder::Last => false,
    NullOrder::Default => matches!(key.dir, SortDir::Desc),
  };
  match (left_null, null_first) {
    (true, true) | (false, false) => Ordering::Less,
    (true, false) | (false, true) => Ordering::Greater,
  }
}

/// Compares two compact sort keys under `key_li`.
#[inline]
fn cmp_sort_key(
  left: &SortKey,
  right: &SortKey,
  key_li: &[SortKeySpec],
  left_prefix: u64,
  right_prefix: u64,
) -> Ordering {
  match (left, right) {
    (SortKey::Exact { is_null: l_null }, SortKey::Exact { is_null: r_null }) => {
      match (*l_null, *r_null) {
        (true, true) => Ordering::Equal,
        (true, false) => key_li
          .first()
          .map_or(Ordering::Greater, |k| cmp_null_vs_value(true, k)),
        (false, true) => key_li
          .first()
          .map_or(Ordering::Less, |k| cmp_null_vs_value(false, k)),
        (false, false) => left_prefix.cmp(&right_prefix),
      }
    }
    (SortKey::Row(left_row), SortKey::Row(right_row)) => {
      if key_li.len() == 1
        && left_row.first().is_some_and(|v| !v.is_null())
        && right_row.first().is_some_and(|v| !v.is_null())
      {
        let order = left_prefix.cmp(&right_prefix);
        if order != Ordering::Equal {
          return order;
        }
      }
      cmp_key_row(left_row, right_row, key_li)
    }
    _ => left_prefix.cmp(&right_prefix),
  }
}

/// Order-preserving 64-bit prefix of one supported borrowed key value.
#[inline]
fn sort_prefix_datum(value: Datum<'_>, key: &SortKeySpec) -> Option<u64> {
  let raw = match value {
    Datum::Bool(value) => u64::from(value),
    Datum::Int1(value) => order_i64(i64::from(value)),
    Datum::Int2(value) => order_i64(i64::from(value)),
    Datum::Int4(value) => order_i64(i64::from(value)),
    Datum::Int8(value) => order_i64(value),
    Datum::Uint1(value) => u64::from(value),
    Datum::Uint2(value) => u64::from(value),
    Datum::Uint4(value) | Datum::Oid(value) => u64::from(value),
    Datum::Uint8(value) => value,
    Datum::Date(value) => order_i64(i64::from(value)),
    Datum::Time(value) => order_i64(value),
    Datum::Float4(value) => order_f64(f64::from(value)),
    Datum::Float8(value) => order_f64(value),
    _ => return None,
  };
  Some(if key.dir == SortDir::Desc { !raw } else { raw })
}

#[inline]
const fn order_i64(value: i64) -> u64 {
  (value as u64) ^ (1_u64 << 63)
}

#[inline]
fn order_f64(value: f64) -> u64 {
  let bits = if value.is_nan() {
    f64::NAN.to_bits()
  } else if value == 0.0 {
    0
  } else {
    value.to_bits()
  };
  if bits & (1_u64 << 63) != 0 {
    !bits
  } else {
    bits | (1_u64 << 63)
  }
}
