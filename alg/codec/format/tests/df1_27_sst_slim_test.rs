//! Regression tests for `DF1_27`: slimmed 7B block / 15B index headers without constant-zero
//! reserved padding and `SstFooter` boundary checks on `index_len` and `(min_ts, max_ts)`.

use core::error::Error;

use anydb_kv_format::{
  BlockBuilder, CodecKind, DataBlock, EntryKind, FOOTER_LEN, FormatErr, MIN_BLOCK_SIZE, SstBuilder,
  SstFooter, SstIndex, SstIndexRef, SstStreamBuilder, crc32c,
};

type TestResult = Result<(), Box<dyn Error>>;

fn patch_footer_crc(footer: &mut [u8; FOOTER_LEN]) {
  let sum = crc32c(&footer[..FOOTER_LEN - 4]);
  footer[FOOTER_LEN - 4..].copy_from_slice(&sum.to_le_bytes());
}

#[test]
fn df1_27_block_and_index_headers_drop_reserved_padding() -> TestResult {
  let mut bb = BlockBuilder::new();
  bb.push(b"alpha", EntryKind::Put, b"value-a")?;
  bb.push(b"beta", EntryKind::Put, b"value-b")?;
  let raw_block = bb.finish_with(CodecKind::Raw)?;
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

  // Contradictory `(min_ts > 0, max_ts == 0)` must be rejected on both decode and build.
  let mut one_sided = tail.footer;
  one_sided.min_ts = 200;
  one_sided.max_ts = 0;
  let one_sided_bytes = one_sided.encode();
  assert!(matches!(
    SstFooter::decode(&one_sided_bytes),
    Err(FormatErr::InvalidBlock(_))
  ));

  let mut bad_build = SstStreamBuilder::new(MIN_BLOCK_SIZE).with_ts_and_flags(200, 0, 0);
  bad_build.push(b"k1", EntryKind::Put, b"v1")?;
  assert!(matches!(
    bad_build.finish(),
    Err(FormatErr::InvalidBlock(_))
  ));

  let mut inverted_build = SstStreamBuilder::new(MIN_BLOCK_SIZE).with_ts_and_flags(250, 200, 0);
  inverted_build.push(b"k1", EntryKind::Put, b"v1")?;
  assert!(matches!(
    inverted_build.finish(),
    Err(FormatErr::InvalidBlock(_))
  ));

  // Unrecorded `min_ts == 0` with recorded `max_ts > 0` or equal bounds remains valid.
  let mut min_zero = tail.footer;
  min_zero.min_ts = 0;
  min_zero.max_ts = 200;
  let min_zero_bytes = min_zero.encode();
  assert_eq!(SstFooter::decode(&min_zero_bytes)?, min_zero);

  let mut equal_ts = tail.footer;
  equal_ts.min_ts = 300;
  equal_ts.max_ts = 300;
  let equal_ts_bytes = equal_ts.encode();
  assert_eq!(SstFooter::decode(&equal_ts_bytes)?, equal_ts);
  Ok(())
}

#[test]
fn df1_27_empty_sst_old_ver_truncated_and_max_index_offset_boundaries() -> TestResult {
  use anydb_kv_format::{FORMAT_VER, SstFilterRef, slice_in_window};

  // Empty builders must be rejected rather than emitting invalid zero-entry SSTs.
  assert!(matches!(
    SstStreamBuilder::new(MIN_BLOCK_SIZE).finish(),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstBuilder::new(MIN_BLOCK_SIZE).finish(),
    Err(FormatErr::InvalidBlock(_))
  ));

  let mut built = SstBuilder::new(MIN_BLOCK_SIZE);
  for i in 0_u32..16 {
    built.push(
      format!("k:{i:04}").as_bytes(),
      EntryKind::Put,
      format!("v:{i:04}").as_bytes(),
    )?;
  }
  let sst = built.finish()?;
  let base_footer = sst.footer;
  let valid_bytes = base_footer.encode();

  // Truncated and oversized footers must be rejected with Truncated.
  assert!(matches!(SstFooter::decode(&[]), Err(FormatErr::Truncated)));
  assert!(matches!(
    SstFooter::decode(&valid_bytes[..FOOTER_LEN - 1]),
    Err(FormatErr::Truncated)
  ));
  let mut oversized = [0_u8; FOOTER_LEN + 1];
  oversized[..FOOTER_LEN].copy_from_slice(&valid_bytes);
  assert!(matches!(
    SstFooter::decode(&oversized),
    Err(FormatErr::Truncated)
  ));

  // Bad magic, legacy SST version (< FORMAT_VER), corrupt CRC, bad checksum codec, and
  // non-zero reserved bytes must all be rejected cleanly.
  let mut bad_magic = valid_bytes;
  bad_magic[0] ^= 0xff;
  assert!(matches!(
    SstFooter::decode(&bad_magic),
    Err(FormatErr::BadMagic)
  ));

  let mut old_ver = valid_bytes;
  old_ver[4..6].copy_from_slice(&(FORMAT_VER - 1).to_le_bytes());
  patch_footer_crc(&mut old_ver);
  assert!(matches!(
    SstFooter::decode(&old_ver),
    Err(FormatErr::UnsupportedVer(v)) if v == FORMAT_VER - 1
  ));

  let mut bad_crc = valid_bytes;
  bad_crc[FOOTER_LEN - 1] ^= 0x01;
  assert!(matches!(
    SstFooter::decode(&bad_crc),
    Err(FormatErr::CorruptCrc { .. })
  ));

  let mut bad_checksum = valid_bytes;
  bad_checksum[6] = 2;
  patch_footer_crc(&mut bad_checksum);
  assert!(matches!(
    SstFooter::decode(&bad_checksum),
    Err(FormatErr::UnsupportedCodec(2))
  ));

  let mut bad_reserved = valid_bytes;
  bad_reserved[7] = 1;
  patch_footer_crc(&mut bad_reserved);
  assert!(matches!(
    SstFooter::decode(&bad_reserved),
    Err(FormatErr::InvalidBlock(_))
  ));

  // Exact u64::MAX boundary on (filter_off + filter_len + index_len) decodes; overflow rejects.
  let mut max_ok = base_footer;
  max_ok.filter_off = u64::MAX - 10;
  max_ok.filter_len = 5;
  max_ok.index_len = 5;
  let max_ok_bytes = max_ok.encode();
  let max_decoded = SstFooter::decode(&max_ok_bytes)?;
  assert_eq!(max_decoded.index_off, u64::MAX - 5);

  let mut filter_overflow = base_footer;
  filter_overflow.filter_off = u64::MAX - 2;
  filter_overflow.filter_len = 4;
  filter_overflow.index_len = 1;
  assert!(matches!(
    SstFooter::decode(&filter_overflow.encode()),
    Err(FormatErr::Truncated)
  ));

  let mut index_overflow = base_footer;
  index_overflow.filter_off = u64::MAX - 6;
  index_overflow.filter_len = 4;
  index_overflow.index_len = 4;
  assert!(matches!(
    SstFooter::decode(&index_overflow.encode()),
    Err(FormatErr::Truncated)
  ));

  // Three-round footer encode/decode symmetry + full tail reopen point lookup.
  let mut cur_bytes = valid_bytes;
  for _ in 0..3 {
    let f = SstFooter::decode(&cur_bytes)?;
    assert_eq!(f, base_footer);
    cur_bytes = f.encode();
    assert_eq!(cur_bytes, valid_bytes);
    let flt_raw = slice_in_window(&sst.bytes, 0, f.filter_off, f.filter_len)
      .ok_or("filter slice out of tail window")?;
    let flt = SstFilterRef::decode(flt_raw)?;
    assert!(flt.may_contain(b"k:0005"));
    let idx_raw = slice_in_window(&sst.bytes, 0, f.index_off, f.index_len)
      .ok_or("index slice out of tail window")?;
    let idx = SstIndexRef::decode_checked(idx_raw)?;
    let handle = idx
      .find_handle(b"k:0005")?
      .ok_or("missing handle for k:0005")?;
    let blk_raw =
      slice_in_window(&sst.bytes, 0, handle.off, handle.len).ok_or("block slice out of window")?;
    let blk = DataBlock::decode(blk_raw)?;
    assert_eq!(
      blk.get(b"k:0005")?,
      Some((EntryKind::Put, b"v:0005".to_vec()))
    );
  }
  assert!(slice_in_window(&sst.bytes, 0, u64::MAX, 4).is_none());
  Ok(())
}
