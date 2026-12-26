//! Regression tests for `DF1_27`: slimmed 7B block / 15B index headers without constant-zero
//! reserved padding and `SstFooter` boundary checks on `index_len` and `(min_ts, max_ts)`.

use core::error::Error;

use anydb_kv_format::{
  BLOCK_HEADER_LEN, BlockBuilder, CompressionKind, DataBlock, EntryKind, FOOTER_LEN, FormatErr,
  INDEX_HEADER_LEN, MIN_BLOCK_SIZE, SstBuilder, SstFooter, SstIndex, SstIndexRef, SstStreamBuilder,
  crc32c,
};

type TestResult = Result<(), Box<dyn Error>>;

fn patch_footer_crc(footer: &mut [u8; FOOTER_LEN]) {
  let sum = crc32c(&footer[..FOOTER_LEN - 4]);
  footer[FOOTER_LEN - 4..].copy_from_slice(&sum.to_le_bytes());
}

#[test]
fn df1_27_block_and_index_headers_drop_reserved_padding() -> TestResult {
  assert_eq!(BLOCK_HEADER_LEN, 7);
  assert_eq!(INDEX_HEADER_LEN, 15);

  let mut bb = BlockBuilder::new();
  bb.push(b"alpha", EntryKind::Put, b"value-a")?;
  bb.push(b"beta", EntryKind::Put, b"value-b")?;
  let raw_block = bb.finish_with(CompressionKind::Raw)?;
  let block = DataBlock::decode(&raw_block)?;
  assert_eq!(
    block.get(b"alpha")?,
    Some((EntryKind::Put, b"value-a".to_vec()))
  );

  let mut built = SstBuilder::new(MIN_BLOCK_SIZE);
  for i in 0_u32..32 {
    built.push(
      format!("k:{i:04}").as_bytes(),
      EntryKind::Put,
      format!("v:{i:04}").as_bytes(),
    )?;
  }
  let sst = built.finish()?;
  let idx_start = sst.footer.index_off as usize;
  let idx_end = idx_start + sst.footer.index_len as usize;
  let idx_bytes = &sst.bytes[idx_start..idx_end];
  let idx_ref = SstIndexRef::decode_checked(idx_bytes)?;
  let idx_owned = SstIndex::decode_checked(idx_bytes)?;
  assert_eq!(idx_ref.entry_cnt(), idx_owned.entry_li.len());
  assert!(!idx_owned.entry_li.is_empty());
  Ok(())
}

#[test]
fn df1_27_sst_footer_rejects_zero_index_and_inverted_ts_bounds() -> TestResult {
  let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE).with_ts_and_flags(100, 200, 0);
  if let Some(block) = stream.push(b"k1", EntryKind::Put, b"v1")? {
    assert!(!block.is_empty());
  }
  let tail = stream.finish()?;
  assert_eq!(tail.footer.min_ts, 100);
  assert_eq!(tail.footer.max_ts, 200);
  assert!(tail.footer.index_len > 0);
  let decoded = SstFooter::decode(&tail.footer_bytes)?;
  assert_eq!(decoded, tail.footer);

  // Inverted non-zero timestamps (`min_ts > max_ts`) must be rejected.
  let mut bad_ts = tail.footer;
  bad_ts.min_ts = 250;
  bad_ts.max_ts = 200;
  let mut bad_ts_bytes = bad_ts.encode();
  patch_footer_crc(&mut bad_ts_bytes);
  assert!(matches!(
    SstFooter::decode(&bad_ts_bytes),
    Err(FormatErr::InvalidBlock(_))
  ));

  // Zero `index_len` is impossible for any valid SST and must be rejected.
  let mut zero_idx = tail.footer;
  zero_idx.index_len = 0;
  let mut zero_idx_bytes = zero_idx.encode();
  patch_footer_crc(&mut zero_idx_bytes);
  assert!(matches!(
    SstFooter::decode(&zero_idx_bytes),
    Err(FormatErr::InvalidBlock(_))
  ));

  // Unrecorded `0` on either timestamp side or equal bounds remains valid.
  let mut one_sided = tail.footer;
  one_sided.min_ts = 200;
  one_sided.max_ts = 0;
  let one_sided_bytes = one_sided.encode();
  assert_eq!(SstFooter::decode(&one_sided_bytes)?, one_sided);

  let mut equal_ts = tail.footer;
  equal_ts.min_ts = 300;
  equal_ts.max_ts = 300;
  let equal_ts_bytes = equal_ts.encode();
  assert_eq!(SstFooter::decode(&equal_ts_bytes)?, equal_ts);
  Ok(())
}
