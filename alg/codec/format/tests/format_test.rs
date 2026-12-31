use anydb_kv_format::{
  BlockBuilder, BlockHandle, CodecKind, Crc32cHasher, DataBlock, EntryKind, FOOTER_LEN, FORMAT_VER,
  FilterKeyDomain, FormatErr, INDEX_HEADER_LEN, IndexEntry, MIN_BLOCK_SIZE, Manifest,
  ManifestCheckpoint, ManifestLimits, SstBuilder, SstFilter, SstFooter, SstIndex, SstIndexRef,
  SstMeta, VersionEdit, WAL_HEADER_LEN, WAL_MAGIC, WalOp, WalRecord, apply_version_edit,
  decode_manifest, decode_version_edit, decode_wal_stream, encode_manifest, encode_version_edit,
  encode_wal_frame,
};

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct ManifestV2 {
  shard_id: u64,
  epoch: u64,
  edit_seq: u64,
  next_sst_id: u64,
  wal_flushed_seq: u64,
  low_watermark_seq: u64,
  #[icode(default)]
  sst_li: Vec<SstMeta>,
  #[icode(default)]
  checkpoints: Vec<ManifestCheckpoint>,
  #[icode(default)]
  reserved_sst_floor: u64,
  #[icode(default)]
  wal_replay_seq: u64,
  // Forward-compatible extra field added in a newer release.
  #[icode(default)]
  region_tag: String,
}

#[test]
fn block_prefix_compression_binary_search_and_crc() {
  let mut builder = BlockBuilder::new();
  for i in 0..80_u32 {
    let key = format!("tenant:0001:row:{i:05}");
    if i % 10 == 0 {
      builder
        .push(key.as_bytes(), EntryKind::Delete, b"")
        .unwrap();
    } else {
      let val = format!("val-{i:05}");
      builder
        .push(key.as_bytes(), EntryKind::Put, val.as_bytes())
        .unwrap();
    }
  }
  let raw = builder.finish().unwrap();
  let block = DataBlock::decode(&raw).unwrap();
  assert_eq!(block.entry_li().unwrap().len(), 80);

  let hit = block.get(b"tenant:0001:row:00037").unwrap().unwrap();
  assert_eq!(hit, (EntryKind::Put, b"val-00037".to_vec()));
  let tomb = block.get(b"tenant:0001:row:00020").unwrap().unwrap();
  assert_eq!(tomb, (EntryKind::Delete, Vec::new()));
  assert!(block.get(b"tenant:0001:row:00099").unwrap().is_none());

  // Flip one byte to verify CRC rejection.
  let mut corrupt = raw;
  corrupt[10] ^= 0x55;
  assert!(matches!(
    DataBlock::decode(&corrupt),
    Err(FormatErr::CorruptCrc { .. })
  ));
}

#[test]
fn sst_filter_zero_false_negatives_and_low_fp() {
  let key_li: Vec<Vec<u8>> = (0..500_u32)
    .map(|i| format!("k:{i:06}").into_bytes())
    .collect();
  let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
  let filter = SstFilter::build(&ref_li, 10).unwrap();
  let encoded = filter.encode().unwrap();
  let decoded = SstFilter::decode(&encoded).unwrap();

  for k in &ref_li {
    assert!(decoded.may_contain(k));
  }
  let mut fp = 0_usize;
  for i in 1000..2000_u32 {
    let k = format!("miss:{i:06}");
    if decoded.may_contain(k.as_bytes()) {
      fp += 1;
    }
  }
  assert!(fp < 50, "unexpected false positive count {fp}/1000");

  let mut bad = encoded;
  bad[0] ^= 1;
  assert!(matches!(
    SstFilter::decode(&bad),
    Err(FormatErr::CorruptCrc { .. })
  ));
}

#[test]
fn sst_round_trip_and_exact_range_slices() {
  let mut builder = SstBuilder::new(MIN_BLOCK_SIZE);
  for i in 0..400_u32 {
    let k = format!("key:{i:06}");
    let v = format!("value-payload-{i:06}-xxxxxxxxxxxxxxxx");
    builder
      .push(k.as_bytes(), EntryKind::Put, v.as_bytes())
      .unwrap();
  }
  let built = builder.finish().unwrap();
  assert!(built.block_cnt >= 2);
  assert_eq!(built.entry_cnt, 400);

  // Decode footer from exact last 48 bytes.
  let f_start = built.bytes.len() - FOOTER_LEN;
  let footer = SstFooter::decode(&built.bytes[f_start..]).unwrap();
  assert_eq!(footer, built.footer);

  // Read bloom filter slice directly.
  let f_end = footer.filter_off as usize + footer.filter_len as usize;
  let filter = SstFilter::decode(&built.bytes[footer.filter_off as usize..f_end]).unwrap();
  assert!(filter.may_contain(b"key:000250"));

  // Read index slice directly and resolve exact data block.
  let i_end = footer.index_off as usize + footer.index_len as usize;
  let index = SstIndex::decode_checked(&built.bytes[footer.index_off as usize..i_end]).unwrap();
  let handle = index.find_handle(b"key:000250").unwrap();
  let b_start = handle.off as usize;
  let b_end = b_start + handle.len as usize;
  let block = DataBlock::decode(&built.bytes[b_start..b_end]).unwrap();
  let val = block.get(b"key:000250").unwrap().unwrap();
  assert_eq!(val.0, EntryKind::Put);
  assert_eq!(val.1, b"value-payload-000250-xxxxxxxxxxxxxxxx");
}

#[test]
fn wal_stream_recovery_and_corruption_detection() {
  let r1 = WalRecord::new(1, vec![WalOp::put(b"a".to_vec(), b"1".to_vec())]).unwrap();
  let r2 = WalRecord::new(
    2,
    vec![
      WalOp::put(b"b".to_vec(), b"2".to_vec()),
      WalOp::delete(b"a".to_vec()),
    ],
  )
  .unwrap();
  let mut stream = encode_wal_frame(&r1).unwrap();
  let valid_len = stream.len();
  stream.extend_from_slice(&encode_wal_frame(&r2).unwrap());

  // Full recovery.
  let full = decode_wal_stream(&stream).unwrap();
  assert!(!full.truncated_tail);
  assert_eq!(full.record_li, vec![r1.clone(), r2]);

  // Partial crash tail ignored safely.
  let torn = decode_wal_stream(&stream[..valid_len + 10]).unwrap();
  assert!(torn.truncated_tail);
  assert_eq!(torn.valid_byte, valid_len);
  assert_eq!(torn.record_li, vec![r1]);

  // Mid-stream payload bit flip rejected with CorruptCrc.
  let mut bad = stream;
  bad[valid_len - 1] ^= 0xFF;
  assert!(matches!(
    decode_wal_stream(&bad),
    Err(FormatErr::CorruptCrc { .. })
  ));
}

#[test]
fn manifest_icode_round_trip_and_v2_evolution() {
  let sst11 = SstMeta::new(
    11,
    0,
    b"a".to_vec(),
    b"z".to_vec(),
    8192,
    128,
    FilterKeyDomain::FullKey,
  );
  assert_eq!(sst11.sst_obj_key(42), "shard/42/sst/00000000000000000011");

  let mut virtual_sst = SstMeta::new(
    12,
    1,
    b"m".to_vec(),
    b"z".to_vec(),
    4096,
    64,
    FilterKeyDomain::FullKey,
  );
  virtual_sst.backing = Some((9, 77));
  assert_eq!(
    virtual_sst.sst_obj_key(42),
    "shard/9/sst/00000000000000000077"
  );

  let mut m = Manifest {
    shard_id: 42,
    epoch: 7,
    edit_seq: 3,
    next_sst_id: 12,
    wal_flushed_seq: 99,
    low_watermark_seq: 50,
    sst_li: vec![sst11],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let encoded = encode_manifest(&m).unwrap();
  let decoded = decode_manifest(&encoded).unwrap();
  assert_eq!(decoded, m);

  let edit = VersionEdit {
    shard_id: 42,
    edit_seq: 4,
    epoch: 7,
    next_sst_id: 13,
    wal_flushed_seq: 105,
    low_watermark_seq: 50,
    add_sst_li: vec![virtual_sst],
    del_sst_id_li: vec![11],
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let edit_bytes = encode_version_edit(&edit).unwrap();
  assert!(edit_bytes.len() <= 512);
  let decoded_edit = decode_version_edit(&edit_bytes).unwrap();
  assert_eq!(decoded_edit, edit);
  apply_version_edit(&mut m, &decoded_edit, ManifestLimits::default()).unwrap();
  assert_eq!(m.edit_seq, 4);
  assert_eq!(m.sst_li.len(), 1);
  assert_eq!(m.sst_li[0].sst_id, 12);

  // Older Manifest reader decodes a ManifestV2 payload with an appended field cleanly.
  let v2 = ManifestV2 {
    shard_id: 42,
    epoch: 8,
    edit_seq: 5,
    next_sst_id: 13,
    wal_flushed_seq: 100,
    low_watermark_seq: 55,
    sst_li: m.sst_li.clone(),
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
    region_tag: String::from("ap-east-1"),
  };
  let v2_bytes = icode::encode(&v2);
  let compat: Manifest = icode::decode(&v2_bytes).unwrap();
  assert_eq!(compat.epoch, 8);
  assert_eq!(compat.edit_seq, 5);
  assert_eq!(compat.wal_flushed_seq, 100);
  assert_eq!(compat.wal_replay_seq, v2.wal_replay_seq);
  assert_eq!(compat.sst_li, m.sst_li);

  // Newer ManifestV2 reader decodes an older Manifest payload with default `region_tag`.
  let v1_raw = icode::encode(&m);
  let upgraded: ManifestV2 = icode::decode(&v1_raw).unwrap();
  assert_eq!(upgraded.epoch, m.epoch);
  assert_eq!(upgraded.wal_replay_seq, m.wal_replay_seq);
  assert_eq!(upgraded.sst_li, m.sst_li);
  assert!(upgraded.region_tag.is_empty());
}

#[test]
fn wal_column_limit_is_inclusive_and_per_column() {
  let limit = WalRecord::COLUMN_LIMIT;
  let record = WalRecord::new(1, vec![WalOp::put(vec![1], vec![7; limit])]).unwrap();
  let frame = encode_wal_frame(&record).unwrap();
  assert_eq!(decode_wal_stream(&frame).unwrap().record_li, [record]);
  assert_eq!(
    WalRecord::new(
      2,
      vec![WalOp::delete(vec![0; limit]), WalOp::delete(vec![1])]
    ),
    Err(FormatErr::WalTooLarge)
  );
}

#[test]
fn valid_checksum_does_not_authorize_unknown_mutation() {
  // Compact record payload: op_cnt=1, kind=u8::MAX, key_len=1, key=[1].
  let payload = [1_u8, u8::MAX, 1_u8, 1_u8];
  let mut header_prefix = [0_u8; WAL_HEADER_LEN - 4];
  header_prefix[0..4].copy_from_slice(&WAL_MAGIC);
  header_prefix[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  header_prefix[6] = CodecKind::Raw.tag();
  header_prefix[7] = 0;
  header_prefix[8..12].copy_from_slice(&1_u32.to_le_bytes());
  header_prefix[12..20].copy_from_slice(&1_u64.to_le_bytes());
  header_prefix[20..24].copy_from_slice(&(payload.len() as u32).to_le_bytes());
  header_prefix[24..28].copy_from_slice(&(payload.len() as u32).to_le_bytes());
  let mut hasher = Crc32cHasher::new();
  hasher.update(&header_prefix);
  hasher.update(&payload);
  let mut raw = header_prefix.to_vec();
  raw.extend_from_slice(&hasher.finalize().to_le_bytes());
  raw.extend_from_slice(&payload);
  assert_eq!(decode_wal_stream(&raw), Err(FormatErr::InvalidWalOp));
}

#[test]
fn invalid_filter_budgets_and_out_of_order_block_push_are_rejected() {
  assert!(matches!(
    SstFilter::build(&[b"a"], 0),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstFilter::build(&[b"a"], 65),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstFilter::build_ribbon(&[b"a"], 0),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstFilter::build_ribbon(&[b"a"], 9),
    Err(FormatErr::InvalidBlock(_))
  ));

  let mut builder = BlockBuilder::new();
  builder.push(b"k2", EntryKind::Put, b"v2").unwrap();
  assert!(matches!(
    builder.push(b"k1", EntryKind::Put, b"v1"),
    Err(FormatErr::InvalidBlock(_))
  ));
}

#[test]
fn block_handle_rejects_section_longer_than_u32() {
  // The largest representable section is stored unchanged.
  let max = BlockHandle::new(7, u32::MAX as usize).unwrap();
  assert_eq!((max.off, max.len), (7, u32::MAX));
  // One byte more must fail instead of persisting a wrapped length.
  assert!(matches!(
    BlockHandle::new(7, u32::MAX as usize + 1),
    Err(FormatErr::InvalidBlock(_))
  ));
}

#[test]
fn index_block_handle_rejects_non_canonical_varint_zero_tail() {
  fn patch_handle_bytes(off: usize, len: usize, needle: &[u8], replacement: &[u8]) -> Vec<u8> {
    assert_eq!(needle.len(), replacement.len());
    let idx = SstIndex {
      entry_li: vec![IndexEntry {
        sep_key: b"key-non-canon".to_vec(),
        handle: BlockHandle::new(off, len).unwrap(),
      }],
    };
    let mut raw = idx.encode_checked().unwrap();
    let body_end = raw.len() - 4;
    let key_pos = raw[INDEX_HEADER_LEN..body_end]
      .windows(b"key-non-canon".len())
      .position(|w| w == b"key-non-canon")
      .unwrap()
      + INDEX_HEADER_LEN
      + b"key-non-canon".len();
    assert_eq!(&raw[key_pos..key_pos + needle.len()], needle);
    raw[key_pos..key_pos + needle.len()].copy_from_slice(replacement);

    let mut hasher = Crc32cHasher::new();
    hasher.update(&raw[..body_end]);
    raw[body_end..].copy_from_slice(&hasher.finalize().to_le_bytes());
    raw
  }

  // Non-canonical 2-byte zero `[0x80, 0x00]` in `off` and in `len`.
  let bad_off_2 = patch_handle_bytes(128, 1, &[0x80, 0x01], &[0x80, 0x00]);
  assert!(matches!(
    SstIndex::decode_checked(&bad_off_2),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstIndexRef::decode_checked(&bad_off_2)
      .unwrap()
      .find_handle(b"key-non-canon"),
    Err(FormatErr::InvalidBlock(_))
  ));

  let bad_len_2 = patch_handle_bytes(1, 128, &[0x01, 0x80, 0x01], &[0x01, 0x80, 0x00]);
  assert!(matches!(
    SstIndex::decode_checked(&bad_len_2),
    Err(FormatErr::InvalidBlock(_))
  ));

  // Non-canonical 3-byte `[0x81, 0x80, 0x00]` in `off`.
  let bad_off_3 = patch_handle_bytes(16384, 1, &[0x80, 0x80, 0x01], &[0x81, 0x80, 0x00]);
  assert!(matches!(
    SstIndex::decode_checked(&bad_off_3),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    SstIndexRef::decode_checked(&bad_off_3).unwrap().get(0),
    Err(FormatErr::InvalidBlock(_))
  ));
}

#[test]
fn data_block_sequential_scan_state_traverses_in_exact_linear_steps() {
  use anydb_kv_format::DataBlockScanState;

  let mut builder = BlockBuilder::new();
  let mut expected = Vec::with_capacity(1_024);
  for idx in 0..1_024_u32 {
    let key = format!("user/tenant-a/key-{idx:05}").into_bytes();
    let kind = if idx % 17 == 0 {
      EntryKind::Delete
    } else {
      EntryKind::Put
    };
    let val = if kind == EntryKind::Delete {
      Vec::new()
    } else {
      format!("val-{idx:05}-payload").into_bytes()
    };
    builder.push(&key, kind, &val).unwrap();
    expected.push((key, kind, val));
  }

  let raw = builder.finish().unwrap();
  let block = DataBlock::decode(&raw).unwrap();
  let mut state = DataBlockScanState::default();
  block.start_scan(&mut state).unwrap();

  let mut got = Vec::with_capacity(1_024);
  while let Some((k, kind, v)) = block.next_from(&mut state).unwrap() {
    got.push((k.to_vec(), kind, v.to_vec()));
  }

  assert_eq!(got, expected);
  assert_eq!(state.decode_steps(), 1_024);
}

#[test]
fn df1_04_reentrant_tls_codec_returns_busy_and_raw_stays_lock_free() {
  use std::borrow::Cow;

  use anydb_kv_format::{decode_payload, encode_payload};
  use tier_codec::with_local_tier_codec;

  let compressible = vec![b'a'; 2_048];
  let (kind, encoded) = encode_payload(CodecKind::Lz4Fast, &compressible).unwrap();
  assert_eq!(kind, CodecKind::Lz4Fast);

  // Re-entering TLS codec fails explicitly with CodecBusy instead of allocating a fallback,
  // while Raw encode/decode never touches TLS.
  with_local_tier_codec(|_| {
    let enc_busy = encode_payload(CodecKind::Lz4Fast, &compressible);
    assert!(matches!(enc_busy, Err(FormatErr::Codec(ref msg)) if msg.contains("busy")));

    let dec_busy = decode_payload(kind, &encoded, compressible.len(), 4_096);
    assert!(matches!(dec_busy, Err(FormatErr::Codec(ref msg)) if msg.contains("busy")));

    let (raw_k, raw_enc) = encode_payload(CodecKind::Raw, &compressible).unwrap();
    assert_eq!(raw_k, CodecKind::Raw);
    assert!(matches!(raw_enc, Cow::Borrowed(_)));

    let raw_dec = decode_payload(CodecKind::Raw, &compressible, compressible.len(), 4_096).unwrap();
    assert!(matches!(raw_dec, Cow::Borrowed(_)));
    Ok(())
  })
  .unwrap();

  // After releasing TLS borrow, three repeated rounds succeed and reject corrupted bytes,
  // without leaking small decode_payload bounds into subsequent TLS calls.
  for round in 0..3 {
    let mut input = compressible.clone();
    input[0] = b'a' + round;
    let (k, comp) = encode_payload(CodecKind::MzstdFrame, &input).unwrap();
    assert_eq!(k, CodecKind::MzstdFrame);
    let dec = decode_payload(k, &comp, input.len(), input.len()).unwrap();
    assert_eq!(dec.as_ref(), input.as_slice());

    let mut bad = comp.into_owned();
    bad[0] ^= 0xff;
    assert!(matches!(
      decode_payload(k, &bad, input.len(), 4_096),
      Err(FormatErr::Codec(_))
    ));
  }
  assert!(
    with_local_tier_codec(|c| Ok(c.max_frame_raw_bytes())).unwrap() >= 64 * 1024 * 1024,
    "temporary small decode bound must not persist on TLS codec"
  );
}
