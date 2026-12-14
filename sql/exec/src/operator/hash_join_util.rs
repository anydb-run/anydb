use ihash::IHasher;

/// Materializes one owning row only for an expression that cannot read lanes.
fn owned_row(chunk: &DataChunk, row: usize) -> Result<DataRow> {
  let mut out = Vec::with_capacity(chunk.col_len());
  for col in 0..chunk.col_len() {
    out.push(chunk.owned(row, col).ok_or(Error::RowWidth)?);
  }
  Ok(out)
}

/// Heap bytes retained by one column batch.
fn estimate_chunk_byte(chunk: &DataChunk) -> usize {
  chunk.byte_len()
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
