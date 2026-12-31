//! R2L1_10 spill text columns use the FSST short-text block codec.

use std::error;

use anydb_base::OwnedDatum;
use anydb_exec::{DataChunk, Error, decode_chunk, encode_chunk_range};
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
