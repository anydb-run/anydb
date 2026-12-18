/// Materializes one owning row only for an expression that cannot read lanes.
fn owned_row(chunk: &DataChunk, row: usize) -> Result<DataRow> {
  let mut out = Vec::with_capacity(chunk.col_len());
  for col in 0..chunk.col_len() {
    out.push(chunk.owned(row, col).ok_or(Error::RowWidth)?);
  }
  Ok(out)
}

/// Heap bytes retained by one column batch.
///
/// Lane buffers cover the payload; the per-row handles and hash-chain links
/// are charged too so the resident table stays within the same budget.
fn estimate_chunk_byte(chunk: &DataChunk) -> usize {
  chunk.byte_len().saturating_add(
    chunk
      .row_len()
      .saturating_mul(size_of::<RowHandle>().saturating_add(size_of::<u32>().saturating_mul(2))),
  )
}

fn key_type_li(key_li: &[ScalarExpr], schema: &[SqlType]) -> Vec<SqlType> {
  key_li
    .iter()
    .map(|key| match key {
      ScalarExpr::Col(col) => schema.get(*col).copied().unwrap_or(SqlType::Unknown),
      _ => SqlType::Unknown,
    })
    .collect()
}

/// Whether a key type belongs to the exact integer hash domain.
fn is_integer_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Int8
      | SqlType::Int128
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Uint128
      | SqlType::Oid
  )
}

/// Hashes one encoded key with the same hasher the runtime filter uses.
fn hash_key_bytes(raw: &[u8]) -> u64 {
  use core::hash::Hasher as _;
  let mut hasher = IHasher::new();
  hasher.write(raw);
  hasher.finish()
}

/// Whether every join key is a plain column without evaluation.
fn key_li_is_col(key_li: &[ScalarExpr]) -> bool {
  key_li.iter().all(|key| matches!(key, ScalarExpr::Col(_)))
}

/// Join-key equality on borrowed lanes with a same-type fast path.
///
/// Text, integer, timestamp and numeric keys compare without owning a copy;
/// mixed widths and rare compound types fall back to [`cmp_datum`] so SQL
/// numeric normalization stays exact.
fn datum_eq(left: Datum<'_>, right: Datum<'_>) -> bool {
  match (left, right) {
    (Datum::Null, _) | (_, Datum::Null) => false,
    (Datum::Bool(left), Datum::Bool(right)) => left == right,
    (Datum::Int1(left), Datum::Int1(right)) => left == right,
    (Datum::Int2(left), Datum::Int2(right)) => left == right,
    (Datum::Int4(left), Datum::Int4(right)) => left == right,
    (Datum::Int8(left), Datum::Int8(right)) => left == right,
    (Datum::Uint1(left), Datum::Uint1(right)) => left == right,
    (Datum::Uint2(left), Datum::Uint2(right)) => left == right,
    (Datum::Uint4(left), Datum::Uint4(right)) => left == right,
    (Datum::Uint8(left), Datum::Uint8(right)) => left == right,
    (Datum::Int128(left), Datum::Int128(right)) => left.get() == right.get(),
    (Datum::Uint128(left), Datum::Uint128(right)) => left.get() == right.get(),
    (Datum::Float4(left), Datum::Float4(right)) => {
      left == right || (left.is_nan() && right.is_nan())
    }
    (Datum::Float8(left), Datum::Float8(right)) => {
      left == right || (left.is_nan() && right.is_nan())
    }
    (Datum::Text(left), Datum::Text(right)) => left == right,
    (Datum::Bytea(left), Datum::Bytea(right)) => left == right,
    (Datum::Uuid(left), Datum::Uuid(right)) => left == right,
    (Datum::Timestamp(left), Datum::Timestamp(right)) => left == right,
    (Datum::Date(left), Datum::Date(right)) => left == right,
    (Datum::Time(left), Datum::Time(right)) => left == right,
    (Datum::Oid(left), Datum::Oid(right)) => left == right,
    (Datum::Numeric(left), Datum::Numeric(right)) => left.cmp(right) == Ordering::Equal,
    (left, right) => cmp_datum(&left.into_owned(), &right.into_owned()) == Ordering::Equal,
  }
}
