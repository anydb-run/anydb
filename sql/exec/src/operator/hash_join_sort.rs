/// Extracts the sort key of one selected row into a compact value list.
///
/// Only the key columns are copied, in key order, so a sort never allocates a
/// slot for every column up to the largest key index.
fn sort_key_of(
  chunk: &DataChunk,
  row: usize,
  key_li: &[SortKeySpec],
) -> Result<(DataRow, u64)> {
  let mut out = Vec::with_capacity(key_li.len());
  for key in key_li {
    out.push(chunk.owned(row, key.col).ok_or(Error::RowWidth)?);
  }
  let prefix = key_li
    .first()
    .and_then(|key| sort_prefix(out.first()?, key))
    .unwrap_or(0);
  Ok((out, prefix))
}

/// Compares two compact key rows under `key_li`.
fn cmp_sort_row(
  left: &[OwnedDatum],
  right: &[OwnedDatum],
  key_li: &[SortKeySpec],
  left_prefix: u64,
  right_prefix: u64,
) -> Ordering {
  if key_li.len() == 1
    && left
      .first()
      .is_some_and(|value| !value.is_null())
    && right
      .first()
      .is_some_and(|value| !value.is_null())
  {
    let order = left_prefix.cmp(&right_prefix);
    if order != Ordering::Equal {
      return order;
    }
  }
  for ((left_value, right_value), key) in left.iter().zip(right).zip(key_li) {
    let order = match (left_value.is_null(), right_value.is_null()) {
      (true, true) => Ordering::Equal,
      (true, false) => match key.null_order {
        NullOrder::First => Ordering::Less,
        NullOrder::Last => Ordering::Greater,
        NullOrder::Default => match key.dir {
          SortDir::Desc => Ordering::Less,
          SortDir::Asc | SortDir::Default => Ordering::Greater,
        },
      },
      (false, true) => match key.null_order {
        NullOrder::First => Ordering::Greater,
        NullOrder::Last => Ordering::Less,
        NullOrder::Default => match key.dir {
          SortDir::Desc => Ordering::Greater,
          SortDir::Asc | SortDir::Default => Ordering::Less,
        },
      },
      (false, false) => {
        let order = cmp_datum(left_value, right_value);
        if key.dir == SortDir::Desc {
          order.reverse()
        } else {
          order
        }
      }
    };
    if order == Ordering::Equal {
      continue;
    }
    return order;
  }
  Ordering::Equal
}

/// Order-preserving 64-bit prefix of one supported key value.
fn sort_prefix(value: &OwnedDatum, key: &SortKeySpec) -> Option<u64> {
  let raw = match value {
    OwnedDatum::Bool(value) => u64::from(*value),
    OwnedDatum::Int1(value) => order_i64(i64::from(*value)),
    OwnedDatum::Int2(value) => order_i64(i64::from(*value)),
    OwnedDatum::Int4(value) => order_i64(i64::from(*value)),
    OwnedDatum::Int8(value) => order_i64(*value),
    OwnedDatum::Uint1(value) => u64::from(*value),
    OwnedDatum::Uint2(value) => u64::from(*value),
    OwnedDatum::Uint4(value) => u64::from(*value),
    OwnedDatum::Uint8(value) => *value,
    OwnedDatum::Date(value) => order_i64(i64::from(*value)),
    OwnedDatum::Time(value) => order_i64(*value),
    OwnedDatum::Float4(value) => order_f64(f64::from(*value)),
    OwnedDatum::Float8(value) => order_f64(*value),
    _ => return None,
  };
  Some(if key.dir == SortDir::Desc {
    !raw
  } else {
    raw
  })
}

#[inline]
fn order_i64(value: i64) -> u64 {
  (value as u64) ^ (1_u64 << 63)
}

#[inline]
fn order_f64(value: f64) -> u64 {
  let bits = if value == 0.0 {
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

