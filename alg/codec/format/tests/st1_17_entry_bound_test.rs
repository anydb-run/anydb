//! Regression tests for ST1_17: exact single-entry SST/WAL block bounds, raw-length parity,
//! residual pre-push cutting, and compaction rewrite parity across compression codecs.

use core::error::Error;

use anydb_kv_format::{
  BLOCK_HEADER_LEN, BlockBuilder, BlockEntry, CodecKind, DEFAULT_MAX_BLOCK_RAW_LEN, DataBlock,
  DataBlockScanState, EntryKind, FOOTER_LEN, FormatErr, MAX_BLOCK_SIZE, MIN_BLOCK_SIZE, SstBuilder,
  SstFooter, SstIndexRef, SstStreamBuilder, WalOp, WalRecord, decode_wal_stream,
  encode_wal_frame_with,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const RESTART_INTERVAL: usize = 16;

fn prefix_varint_len(mut val: u32) -> usize {
  let mut n = 1;
  while val >= 0x80 {
    val >>= 7;
    n += 1;
  }
  n
}

fn prefix_elias_fano_bytes(len: usize, max_val: u64) -> usize {
  if len == 0 {
    return 32;
  }
  let ratio = max_val / (len as u64);
  let low_bit = if ratio == 0 {
    0
  } else {
    (63 - ratio.leading_zeros()) as u8
  };
  let max_high = if low_bit >= 64 { 0 } else { max_val >> low_bit };
  let lower_words = ((len as u64) * (low_bit as u64)).div_ceil(64) as usize;
  let upper_words = (len + (max_high as usize)).div_ceil(64);
  let select_len = len.div_ceil(256);
  32 + (lower_words + upper_words + select_len) * 8
}

fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
  a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

fn expected_raw_meta(entry_li: &[(&[u8], EntryKind, &[u8])]) -> (usize, usize, usize, usize) {
  let mut data_len = 0_usize;
  let mut prev_key: &[u8] = &[];
  let mut restart_cnt = 0_usize;
  let mut last_restart_off = 0_usize;
  for (idx, &(key, kind, val)) in entry_li.iter().enumerate() {
    let is_restart = idx.is_multiple_of(RESTART_INTERVAL);
    if is_restart {
      restart_cnt += 1;
      last_restart_off = data_len;
    }
    let shared = if is_restart {
      0
    } else {
      common_prefix_len(prev_key, key)
    };
    let suffix_len = key.len() - shared;
    let block_val_len = match kind {
      EntryKind::Put => 1 + val.len(),
      EntryKind::Delete => 1,
    };
    let added = prefix_varint_len(shared as u32)
      + prefix_varint_len(suffix_len as u32)
      + prefix_varint_len(block_val_len as u32)
      + suffix_len
      + block_val_len;
    data_len += added;
    prev_key = key;
  }
  let restart_bytes = if data_len <= u16::MAX as usize {
    restart_cnt * 2
  } else {
    prefix_elias_fano_bytes(restart_cnt, last_restart_off as u64)
  };
  let raw_len = data_len + restart_bytes + 24;
  (data_len, restart_cnt, last_restart_off, raw_len)
}

fn assert_block_parity(entry_li: &[(&[u8], EntryKind, &[u8])]) -> TestResult {
  let mut builder = BlockBuilder::new();
  for &(key, kind, val) in entry_li {
    builder.push(key, kind, val)?;
  }
  let (_, _, _, expected_raw) = expected_raw_meta(entry_li);
  assert_eq!(builder.raw_len(), expected_raw);
  let expected_est = expected_raw + BLOCK_HEADER_LEN + 4;
  assert_eq!(builder.estimated_size(), expected_est);
  let bytes = builder.finish_with(CodecKind::Raw)?;
  assert_eq!(bytes.len(), expected_est);
  let block = DataBlock::decode(&bytes)?;
  let mut cursor = block.cursor();
  let mut seen = 0_usize;
  while cursor.valid() {
    let _ = cursor.entry()?;
    seen += 1;
    if !cursor.advance() {
      break;
    }
  }
  assert_eq!(seen, entry_li.len());
  Ok(())
}

fn block_raw_len(raw: &[u8]) -> TestResult<usize> {
  let header = raw
    .get(3..7)
    .ok_or("block header shorter than raw_len field")?;
  Ok(u32::from_le_bytes(header.try_into()?) as usize)
}

fn decode_sst_block_li(raw: &[u8]) -> TestResult<Vec<Vec<BlockEntry>>> {
  if raw.len() < FOOTER_LEN {
    return Err("sst shorter than footer".into());
  }
  let footer = SstFooter::decode(&raw[raw.len() - FOOTER_LEN..])?;
  let idx_off = usize::try_from(footer.index_off)?;
  let idx_end = idx_off
    .checked_add(usize::try_from(footer.index_len)?)
    .ok_or("index range overflow")?;
  let index = SstIndexRef::decode_checked(
    raw
      .get(idx_off..idx_end)
      .ok_or("index slice out of bounds")?,
  )?;
  let mut handle_li = Vec::new();
  let mut cur = index.cursor();
  while cur.valid() {
    let (_, handle) = cur.entry()?;
    handle_li.push(handle);
    if !cur.advance() {
      break;
    }
  }
  let mut block_li = Vec::with_capacity(handle_li.len());
  for handle in handle_li {
    let off = usize::try_from(handle.off)?;
    let end = off
      .checked_add(usize::try_from(handle.len)?)
      .ok_or("block range overflow")?;
    let raw_block = raw.get(off..end).ok_or("block slice out of bounds")?;
    let raw_len = block_raw_len(raw_block)?;
    assert!(raw_len <= DEFAULT_MAX_BLOCK_RAW_LEN);
    let block = DataBlock::decode(raw_block)?;
    let mut entry_li = Vec::new();
    let mut state = DataBlockScanState::default();
    block.start_scan(&mut state)?;
    while let Some((key, kind, val)) = block.next_from(&mut state)? {
      entry_li.push(BlockEntry {
        key: key.to_vec(),
        kind,
        val: val.to_vec(),
      });
    }
    assert_eq!(state.decode_steps() as usize, entry_li.len());
    block_li.push(entry_li);
  }
  Ok(block_li)
}

fn stream_sst_bytes(
  entry_li: &[BlockEntry],
  block_size_byte: usize,
  codec: CodecKind,
) -> TestResult<Vec<u8>> {
  let mut builder = SstStreamBuilder::new(block_size_byte).with_compression(codec);
  let mut out = Vec::new();
  for entry in entry_li {
    if let Some(block) = builder.push(&entry.key, entry.kind, &entry.val)? {
      out.extend_from_slice(&block);
    }
  }
  let tail = builder.finish()?;
  if let Some(block) = tail.last_block {
    out.extend_from_slice(&block);
  }
  for part in tail.index_partitions {
    out.extend_from_slice(&part);
  }
  out.extend_from_slice(&tail.filter_bytes);
  out.extend_from_slice(&tail.index_bytes);
  out.extend_from_slice(&tail.footer_bytes);
  Ok(out)
}

#[test]
fn st1_17_exact_single_entry_boundary_round_trip() -> TestResult {
  let max_val = BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN;
  assert_eq!(max_val, DEFAULT_MAX_BLOCK_RAW_LEN - 80);
  assert_eq!(
    BlockBuilder::single_entry_worst_case_raw_len(1, EntryKind::Put, max_val),
    Some(DEFAULT_MAX_BLOCK_RAW_LEN)
  );
  assert_eq!(
    BlockBuilder::single_entry_worst_case_raw_len(1, EntryKind::Put, max_val + 1),
    Some(DEFAULT_MAX_BLOCK_RAW_LEN + 1)
  );
  BlockBuilder::validate_single_entry(1, EntryKind::Put, max_val)?;

  let key = b"k";
  let val = vec![b'x'; max_val];
  {
    let mut builder = BlockBuilder::new();
    builder.push(key, EntryKind::Put, &val)?;
    assert_eq!(builder.raw_len(), DEFAULT_MAX_BLOCK_RAW_LEN);
    assert_eq!(
      builder.estimated_size(),
      DEFAULT_MAX_BLOCK_RAW_LEN + BLOCK_HEADER_LEN + 4
    );
    let block_bytes = builder.finish_with(CodecKind::Raw)?;
    assert_eq!(
      block_bytes.len(),
      DEFAULT_MAX_BLOCK_RAW_LEN + BLOCK_HEADER_LEN + 4
    );
    let decoded = DataBlock::decode(&block_bytes)?;
    let cursor = decoded.cursor();
    assert!(cursor.valid());
    let (got_key, got_kind, got_val) = cursor.entry()?;
    assert_eq!(got_key, key);
    assert_eq!(got_kind, EntryKind::Put);
    assert_eq!(got_val.len(), max_val);
    assert_eq!(got_val, val.as_slice());
  }
  {
    let record = WalRecord::new(1, vec![WalOp::put(key.to_vec(), val.clone())])?;
    let frame = encode_wal_frame_with(&record, CodecKind::Raw)?;
    let recovery = decode_wal_stream(&frame)?;
    assert_eq!(recovery.record_li, vec![record]);
  }
  {
    let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE).with_compression(CodecKind::Raw);
    let emitted = stream.push(key, EntryKind::Put, &val)?;
    let tail = stream.finish()?;
    let mut block_li = Vec::new();
    if let Some(block) = emitted {
      block_li.push(block);
    }
    if let Some(block) = tail.last_block {
      block_li.push(block);
    }
    assert_eq!(block_li.len(), 1);
    assert_eq!(tail.entry_cnt, 1);
    let decoded = DataBlock::decode(&block_li[0])?;
    let cursor = decoded.cursor();
    assert!(cursor.valid());
    let (got_key, got_kind, got_val) = cursor.entry()?;
    assert_eq!(got_key, key);
    assert_eq!(got_kind, EntryKind::Put);
    assert_eq!(got_val.len(), max_val);
    assert_eq!(got_val, val.as_slice());
  }

  let over_val = vec![b'x'; max_val + 1];
  let mut builder = BlockBuilder::new();
  assert!(matches!(
    builder.push(key, EntryKind::Put, &over_val),
    Err(FormatErr::PayloadTooLarge { len, limit })
      if len == DEFAULT_MAX_BLOCK_RAW_LEN + 1 && limit == DEFAULT_MAX_BLOCK_RAW_LEN
  ));
  assert!(builder.is_empty());
  assert_eq!(builder.entry_cnt(), 0);

  assert!(matches!(
    WalRecord::new(2, vec![WalOp::put(key.to_vec(), over_val.clone())]),
    Err(FormatErr::WalTooLarge | FormatErr::PayloadTooLarge { .. })
  ));

  let mut stream = SstStreamBuilder::new(MIN_BLOCK_SIZE).with_compression(CodecKind::Raw);
  assert!(matches!(
    stream.push(key, EntryKind::Put, &over_val),
    Err(FormatErr::PayloadTooLarge { len, limit })
      if len == DEFAULT_MAX_BLOCK_RAW_LEN + 1 && limit == DEFAULT_MAX_BLOCK_RAW_LEN
  ));
  Ok(())
}

#[test]
fn st1_17_raw_len_and_estimated_size_match_finish_with_raw() -> TestResult {
  let small_key_li: Vec<Vec<u8>> = (0..40_u32)
    .map(|i| format!("k:{i:03}").into_bytes())
    .collect();
  let small_val_li: Vec<Vec<u8>> = (0..40_u32).map(|_| vec![b's'; 64]).collect();
  let small_entry_li: Vec<(&[u8], EntryKind, &[u8])> = small_key_li
    .iter()
    .zip(small_val_li.iter())
    .map(|(key, val)| (key.as_slice(), EntryKind::Put, val.as_slice()))
    .collect();
  let (small_data_len, ..) = expected_raw_meta(&small_entry_li);
  assert!(small_data_len <= u16::MAX as usize);
  assert_block_parity(&small_entry_li)?;

  let large_key_li: Vec<Vec<u8>> = (0..100_u32)
    .map(|i| format!("k:{i:04}").into_bytes())
    .collect();
  let large_val = vec![b'l'; 1024];
  let large_entry_li: Vec<(&[u8], EntryKind, &[u8])> = large_key_li
    .iter()
    .map(|key| (key.as_slice(), EntryKind::Put, large_val.as_slice()))
    .collect();
  let before_transition: Vec<_> = large_entry_li[..60].to_vec();
  let (before_data_len, ..) = expected_raw_meta(&before_transition);
  assert!(before_data_len <= u16::MAX as usize);
  assert_block_parity(&before_transition)?;
  let (after_data_len, ..) = expected_raw_meta(&large_entry_li);
  assert!(after_data_len > u16::MAX as usize);
  assert_block_parity(&large_entry_li)?;

  let boundary_key: &[u8] = b"b";
  let boundary_val = vec![b'b'; BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN];
  let boundary_entry_li = [(boundary_key, EntryKind::Put, boundary_val.as_slice())];
  let (_, _, _, boundary_raw) = expected_raw_meta(&boundary_entry_li);
  assert_eq!(boundary_raw, DEFAULT_MAX_BLOCK_RAW_LEN);
  assert_block_parity(&boundary_entry_li)?;
  Ok(())
}

#[test]
fn st1_17_block_builder_rejects_residual_entry_without_corruption() -> TestResult {
  let val_a = vec![b'A'; 8192];
  let residual_len = BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN - 4096;
  let val_b = vec![b'B'; residual_len];
  BlockBuilder::validate_single_entry(1, EntryKind::Put, residual_len)?;

  let mut builder = BlockBuilder::new();
  builder.push(b"a", EntryKind::Put, &val_a)?;
  let before_raw = builder.raw_len();
  assert!(matches!(
    builder.push(b"b", EntryKind::Put, &val_b),
    Err(FormatErr::PayloadTooLarge { len, limit })
      if len > DEFAULT_MAX_BLOCK_RAW_LEN && limit == DEFAULT_MAX_BLOCK_RAW_LEN
  ));
  assert_eq!(builder.entry_cnt(), 1);
  assert_eq!(builder.raw_len(), before_raw);
  let block_bytes = builder.finish_with(CodecKind::Raw)?;

  let mut fresh = BlockBuilder::new();
  fresh.push(b"a", EntryKind::Put, &val_a)?;
  let fresh_bytes = fresh.finish_with(CodecKind::Raw)?;
  assert_eq!(block_bytes, fresh_bytes);

  let decoded = DataBlock::decode(&block_bytes)?;
  let mut cursor = decoded.cursor();
  assert!(cursor.valid());
  let (got_key, got_kind, got_val) = cursor.entry()?;
  assert_eq!(got_key, b"a");
  assert_eq!(got_kind, EntryKind::Put);
  assert_eq!(got_val, val_a.as_slice());
  assert!(!cursor.advance());
  Ok(())
}

#[test]
fn st1_17_sst_stream_builder_cuts_before_residual_entry() -> TestResult {
  let val_a = vec![b'A'; 8192];
  let residual_len = BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN - 4096;
  let val_b = vec![b'B'; residual_len];

  let mut stream = SstStreamBuilder::new(MAX_BLOCK_SIZE).with_compression(CodecKind::Raw);
  assert!(stream.push(b"a", EntryKind::Put, &val_a)?.is_none());
  let emitted = stream
    .push(b"b", EntryKind::Put, &val_b)?
    .ok_or("expected pre-cut block for prior entry")?;
  let tail = stream.finish()?;
  assert_eq!(tail.entry_cnt, 2);
  let tail_block = tail.last_block.ok_or("expected trailing block")?;

  assert!(block_raw_len(&emitted)? <= DEFAULT_MAX_BLOCK_RAW_LEN);
  assert!(block_raw_len(&tail_block)? <= DEFAULT_MAX_BLOCK_RAW_LEN);

  let decoded_a = DataBlock::decode(&emitted)?;
  let entry_a_li = decoded_a.entry_li()?;
  assert_eq!(entry_a_li.len(), 1);
  assert_eq!(entry_a_li[0].key, b"a");
  assert_eq!(entry_a_li[0].val, val_a);

  let decoded_b = DataBlock::decode(&tail_block)?;
  let entry_b_li = decoded_b.entry_li()?;
  assert_eq!(entry_b_li.len(), 1);
  assert_eq!(entry_b_li[0].key, b"b");
  assert_eq!(entry_b_li[0].val, val_b);
  Ok(())
}

#[test]
fn st1_17_compaction_rewrite_parity_across_codecs() -> TestResult {
  let residual_len = BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN - 4096;
  let source = vec![
    BlockEntry {
      key: b"a0".to_vec(),
      kind: EntryKind::Put,
      val: vec![b'0'; 64],
    },
    BlockEntry {
      key: b"a1".to_vec(),
      kind: EntryKind::Put,
      val: vec![b'1'; 8192],
    },
    BlockEntry {
      key: b"a2".to_vec(),
      kind: EntryKind::Put,
      val: vec![b'2'; residual_len],
    },
    BlockEntry {
      key: b"a3".to_vec(),
      kind: EntryKind::Delete,
      val: Vec::new(),
    },
  ];

  let mut builder = SstBuilder::new(MAX_BLOCK_SIZE).with_compression(CodecKind::Raw);
  for entry in &source {
    builder.push(&entry.key, entry.kind, &entry.val)?;
  }
  let original = builder.finish()?.bytes;
  let original_block_li = decode_sst_block_li(&original)?;
  assert!(original_block_li.len() >= 2);
  let original_flat: Vec<BlockEntry> = original_block_li.into_iter().flatten().collect();
  assert_eq!(original_flat, source);
  drop(original);
  drop(original_flat);

  for codec in [CodecKind::Raw, CodecKind::Lz4Fast, CodecKind::MzstdFrame] {
    let rewritten = stream_sst_bytes(&source, MAX_BLOCK_SIZE, codec)?;
    let rewritten_block_li = decode_sst_block_li(&rewritten)?;
    assert!(rewritten_block_li.len() >= 2);
    let rewritten_flat: Vec<BlockEntry> = rewritten_block_li.into_iter().flatten().collect();
    assert_eq!(rewritten_flat, source);
  }
  Ok(())
}
