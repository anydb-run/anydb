//! r18s2: strict GIN chunk, document row and exact-width handle value validation.

use anydb_base::{DatabaseId, IndexId, OrgId, TimeoutBudget};
use anydb_fts::{
  codec::{ROW_VERSION, decode_chunk, decode_doc, encode_chunk, encode_doc},
  error::Error as GinError,
  key::CHUNK_DOC_CNT,
  store::{GinDocAlloc, GinDocKey, GinStore, KvGinStore},
};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use roaring::RoaringBitmap;

use crate::support::{TestError, allocator, begin, gin, handle, run, write};

#[test]
fn decode_chunk_rejects_trailing_bytes() -> Result<(), TestError> {
  let mut bitmap = RoaringBitmap::new();
  bitmap.insert(0);
  bitmap.insert(u32::try_from(CHUNK_DOC_CNT - 1)?);
  let valid = encode_chunk(&bitmap)?;
  assert_eq!(decode_chunk(&valid)?, bitmap);

  let mut trailing = valid;
  trailing.push(0xAB);
  let err = decode_chunk(&trailing).expect_err("trailing chunk bytes must fail");
  assert!(matches!(err, GinError::CorruptRow(_)));
  Ok(())
}

#[test]
fn decode_chunk_rejects_offset_at_or_above_chunk_doc_cnt() -> Result<(), TestError> {
  let empty = RoaringBitmap::new();
  assert!(decode_chunk(&encode_chunk(&empty)?)?.is_empty());

  let mut out_of_range = RoaringBitmap::new();
  out_of_range.insert(u32::try_from(CHUNK_DOC_CNT)?);
  let raw = encode_chunk(&out_of_range)?;
  let err = decode_chunk(&raw).expect_err("offset equal to CHUNK_DOC_CNT must fail");
  assert!(matches!(err, GinError::CorruptRow(_)));

  let mut high = RoaringBitmap::new();
  high.insert(u32::MAX);
  let raw_high = encode_chunk(&high)?;
  let err_high = decode_chunk(&raw_high).expect_err("high offset must fail");
  assert!(matches!(err_high, GinError::CorruptRow(_)));
  Ok(())
}

#[test]
fn doc_codec_requires_handle_and_round_trips() -> Result<(), TestError> {
  let int_handle = Handle::Int(42);
  let encoded_int = encode_doc(7, &int_handle);
  assert_eq!(decode_doc(&encoded_int)?, (7, int_handle));

  let common_handle = Handle::Common(vec![0x80, 0x01, 0x02, 0x03]);
  let encoded_common = encode_doc(19, &common_handle);
  assert_eq!(decode_doc(&encoded_common)?, (19, common_handle));

  let mut legacy_no_handle = Vec::with_capacity(5);
  legacy_no_handle.push(ROW_VERSION);
  legacy_no_handle.extend_from_slice(&3_u32.to_be_bytes());
  let err = decode_doc(&legacy_no_handle).expect_err("document row without handle must fail");
  assert!(matches!(err, GinError::CorruptRow(_)));
  Ok(())
}

#[test]
fn handle_row_rejects_non_8_byte_doc_id() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = gin(1821)?;
    let alloc = allocator(&cluster)?;
    let row = handle(1);
    let mut wide = 1_u64.to_be_bytes().to_vec();
    wide.push(0xFF);
    let mut txn = begin(&cluster).await?;
    {
      let mut store = KvGinStore::new(&mut txn);
      store
        .put(&gin.key().handle_key(&row), &wide, TimeoutBudget::empty())
        .await?;
    }
    txn.commit().await?;

    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .insert_text(&mut store, &alloc, write(), &row, "alpha")
      .await
      .expect_err("9-byte handle doc_id value must fail");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok(())
  })
}

#[test]
fn sparse_chunk_round_trips_and_rejects_corrupt_eliasfano() -> Result<(), TestError> {
  use anydb_fts::codec::CODEC_ELIAS_FANO;

  // Sparse sorted document offsets spaced across the 64K chunk should compress
  // cleanly with `CODEC_ELIAS_FANO` when strictly smaller than roaring.
  let mut sparse = RoaringBitmap::new();
  for i in 0..200_u32 {
    sparse.insert(i * 300 + 7);
  }
  let encoded = encode_chunk(&sparse)?;
  let decoded = decode_chunk(&encoded)?;
  assert_eq!(decoded, sparse);

  // Explicit `CODEC_ELIAS_FANO` corruption must return `CorruptRow`, never panic.
  let bad_ef = [ROW_VERSION, CODEC_ELIAS_FANO, b'E', b'L', b'F', b'N', 99];
  assert!(matches!(
    decode_chunk(&bad_ef),
    Err(GinError::CorruptRow(_))
  ));
  Ok(())
}

#[test]
fn gv7_09_decode_doc_rejects_empty_common_handle_and_alloc_rejects_negative_table_id()
-> Result<(), TestError> {
  let mut empty_common = Vec::with_capacity(6);
  empty_common.push(ROW_VERSION);
  empty_common.extend_from_slice(&4_u32.to_be_bytes());
  empty_common.push(1);
  let err = decode_doc(&empty_common).expect_err("empty common handle must fail");
  assert!(matches!(err, GinError::CorruptRow(_)));

  run(async || {
    let cluster = MockKvCluster::new();
    let alloc = allocator(&cluster)?;
    let bad_key = GinDocKey::for_index(OrgId::new(1), DatabaseId::new(1), -1, IndexId::new(1));
    let err = alloc
      .next_doc_id(bad_key, 100, TimeoutBudget::empty())
      .await
      .expect_err("negative phys_table_id must fail");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok(())
  })
}
