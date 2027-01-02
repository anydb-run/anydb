//! R2L1_10 spill text columns use the FSST short-text block codec.

use std::error;

use anydb_base::OwnedDatum;
use anydb_exec::{
  DataChunk, Error, decode_chunk, encode_chunk_range, pack_spill_block, unpack_spill_block,
};
use anydb_spi_type::SqlType;

#[test]
fn spill_text_column_roundtrip_keeps_nulls_and_rejects_truncation()
-> Result<(), Box<dyn error::Error>> {
  let mut row_li: Vec<Vec<OwnedDatum>> = (0..256)
    .map(|idx| {
      let tenant = if idx % 2 == 0 { "acme" } else { "globex" };
      let resource = match idx % 4 {
        0 => "users",
        1 => "orders",
        2 => "invoices",
        _ => "sessions",
      };
      vec![OwnedDatum::Text(
        format!(
          "https://api.example.com/v2/tenants/{tenant}/{resource}/{id:06}?region=us-east-1",
          id = idx * 17 + 1000
        )
        .into(),
      )]
    })
    .collect();
  row_li.push(vec![OwnedDatum::Null]);
  row_li.push(vec![OwnedDatum::Text(String::new().into())]);
  let col_ty = [SqlType::Text];
  let chunk = DataChunk::from_row_iter(col_ty.to_vec(), row_li.clone())?;
  let raw = encode_chunk_range(&col_ty, &chunk, 0, chunk.row_len())?;
  let back = decode_chunk(&col_ty, &raw, row_li.len())?;
  assert_eq!(back.row_iter().collect::<Vec<_>>(), row_li);

  let mut cut = raw.clone();
  cut.pop();
  assert!(matches!(
    decode_chunk(&col_ty, &cut, row_li.len()),
    Err(Error::CorruptSpill(_))
  ));
  Ok(())
}

#[test]
fn fd2_41_spill_block_v3_roundtrips_mixed_lanes_and_rejects_corruption()
-> Result<(), Box<dyn error::Error>> {
  let mut row_li: Vec<Vec<OwnedDatum>> = (0..256)
    .map(|idx| {
      let tenant = if idx % 2 == 0 { "acme" } else { "globex" };
      vec![
        OwnedDatum::Int8(i64::from(idx) * 13),
        OwnedDatum::Text(
          format!("https://api.example.com/v2/tenants/{tenant}/item/{idx:06}?region=us-east-1")
            .into(),
        ),
        OwnedDatum::Bytea(vec![(idx % 251) as u8; 48].into()),
      ]
    })
    .collect();
  row_li.push(vec![
    OwnedDatum::Null,
    OwnedDatum::Null,
    OwnedDatum::Bytea(Vec::new().into()),
  ]);
  let col_ty = [SqlType::Int8, SqlType::Text, SqlType::Bytea];
  let chunk = DataChunk::from_row_iter(col_ty.to_vec(), row_li.clone())?;
  let block = pack_spill_block(&col_ty, &chunk, 0, chunk.row_len())?;
  // Byte 8 carries `SPILL_BLOCK_V3_TAG` (0xFD), and the FSST `STXT` text lane sits
  // directly inside the block without an outer LZ4 re-compression layer.
  assert_eq!(block.get(8).copied(), Some(0xFD));
  assert!(block.windows(4).any(|win| win == b"STXT"));

  let decoded = unpack_spill_block(&col_ty, &block, row_li.len())?;
  assert_eq!(decoded.row_iter().collect::<Vec<_>>(), row_li);

  let mut bad_crc = block.clone();
  if let Some(last) = bad_crc.last_mut() {
    *last ^= 0x01;
  }
  assert!(unpack_spill_block(&col_ty, &bad_crc, row_li.len()).is_err());

  let mut bad_body = block;
  bad_body[10] ^= 0x40;
  assert!(unpack_spill_block(&col_ty, &bad_body, row_li.len()).is_err());

  // Non-FSST lanes exceeding `DEFAULT_MAX_FRAME_RAW_BYTES` (64 MiB) must fail closed at encode time
  // symmetrically with decode rather than producing an unreadable spill block.
  let col_bytea = [SqlType::Bytea];
  let big_cell = OwnedDatum::Bytea(vec![0xAB_u8; 1 << 20].into());
  let big_chunk = DataChunk::from_row_iter(col_bytea.to_vec(), vec![vec![big_cell]; 65])?;
  let err = pack_spill_block(&col_bytea, &big_chunk, 0, big_chunk.row_len())
    .expect_err("non-FSST lane > 64 MiB must fail at encode");
  assert!(matches!(err, Error::Frame(_)));
  Ok(())
}
