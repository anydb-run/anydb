use anydb_kv_format::{
  BlockBuilder, CodecKind, Crc32cHasher, EntryKind, FORMAT_VER, FilterKeyDomain, FormatErr,
  Manifest, ManifestLimits, SstMeta, VersionEdit, WAL_HEADER_LEN, WAL_MAGIC, WAL_OP_PUT,
  WalDecodeLimits, WalOp, WalRecord, apply_version_edit, apply_version_edit_indexed,
  decode_sealed_wal_strict, decode_wal_stream, decode_wal_stream_with_limits, encode_wal_batch,
  encode_wal_frame, encode_wal_frame_with,
};
use icode::varint::push_var_u64;
use ihash::{HashSet, HashSetExt};

fn build_raw_wal_frame(first_seq: u64, body: &[u8]) -> Vec<u8> {
  let mut hdr = [0_u8; WAL_HEADER_LEN];
  hdr[0..4].copy_from_slice(&WAL_MAGIC);
  hdr[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  hdr[6] = CodecKind::Raw.tag();
  hdr[7] = 0;
  hdr[8..12].copy_from_slice(&1_u32.to_le_bytes());
  hdr[12..20].copy_from_slice(&first_seq.to_le_bytes());
  hdr[20..24].copy_from_slice(&(body.len() as u32).to_le_bytes());
  hdr[24..28].copy_from_slice(&(body.len() as u32).to_le_bytes());
  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr[..WAL_HEADER_LEN - 4]);
  hasher.update(body);
  hdr[28..32].copy_from_slice(&hasher.finalize().to_le_bytes());

  let mut out = Vec::with_capacity(WAL_HEADER_LEN + body.len());
  out.extend_from_slice(&hdr);
  out.extend_from_slice(body);
  out
}

#[test]
fn gv7_36_manifest_next_sst_id_overflow_fails_without_mutation() {
  let mut manifest = Manifest {
    shard_id: 1,
    epoch: 1,
    edit_seq: 0,
    next_sst_id: 10,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![SstMeta::new(
      5,
      0,
      (b"a".to_vec(), b"b".to_vec()),
      100,
      1,
      FilterKeyDomain::FullKey,
    )],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };
  let edit = VersionEdit {
    shard_id: 1,
    edit_seq: 1,
    epoch: 1,
    next_sst_id: u64::MAX,
    wal_flushed_seq: 5,
    low_watermark_seq: 0,
    add_sst_li: vec![SstMeta::new(
      u64::MAX,
      0,
      (b"c".to_vec(), b"d".to_vec()),
      100,
      1,
      FilterKeyDomain::FullKey,
    )],
    del_sst_id_li: vec![5],
    add_checkpoints: Vec::new(),
    del_checkpoint_id_li: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
  };

  let before = manifest.clone();
  assert!(matches!(
    apply_version_edit(&mut manifest, &edit, ManifestLimits::default()),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert_eq!(manifest, before);

  let mut live_ids = HashSet::new();
  live_ids.insert(5);
  assert!(matches!(
    apply_version_edit_indexed(
      &mut manifest,
      &edit,
      &mut live_ids,
      ManifestLimits::default()
    ),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert_eq!(manifest, before);
  assert!(live_ids.contains(&5));
  assert_eq!(live_ids.len(), 1);
}

#[test]
fn gv7_37_wal_column_limit_entry_validation_monotonic_and_sealed_eof() {
  // WalDecodeLimits::default().column_limit must match WalRecord::COLUMN_LIMIT.
  assert_eq!(
    WalDecodeLimits::default().column_limit,
    WalRecord::COLUMN_LIMIT
  );

  // Forged WAL frame with key + val exceeding BlockBuilder::validate_single_entry must fail on decode_ops_from.
  let oversized_val_len = BlockBuilder::MAX_SINGLE_ENTRY_VAL_LEN;
  let key = vec![b'k'; 256];
  assert!(
    BlockBuilder::validate_single_entry(key.len(), EntryKind::Put, oversized_val_len).is_err()
  );

  let mut body = Vec::with_capacity(oversized_val_len + key.len() + 32);
  push_var_u64(&mut body, 1); // op_cnt = 1
  body.push(WAL_OP_PUT);
  push_var_u64(&mut body, key.len() as u64);
  body.extend_from_slice(&key);
  push_var_u64(&mut body, oversized_val_len as u64);
  body.resize(body.len() + oversized_val_len, b'v');
  let forged_frame = build_raw_wal_frame(1, &body);
  assert!(matches!(
    decode_wal_stream(&forged_frame),
    Err(FormatErr::PayloadTooLarge { .. })
  ));

  // Cross-frame non-monotonic sequence numbers (equal or decreasing) must be rejected.
  let r1 = WalRecord::new(10, vec![WalOp::put(b"a".to_vec(), b"1".to_vec())]).unwrap();
  let r2 = WalRecord::new(11, vec![WalOp::put(b"b".to_vec(), b"2".to_vec())]).unwrap();
  let r_dup = WalRecord::new(11, vec![WalOp::put(b"c".to_vec(), b"3".to_vec())]).unwrap();
  let r_back = WalRecord::new(9, vec![WalOp::put(b"d".to_vec(), b"4".to_vec())]).unwrap();

  let batch_10_11 = encode_wal_batch(&[r1.clone(), r2.clone()], CodecKind::Raw).unwrap();
  let dup_stream = [
    batch_10_11.clone(),
    encode_wal_frame_with(&r_dup, CodecKind::Raw).unwrap(),
  ]
  .concat();
  assert!(matches!(
    decode_wal_stream(&dup_stream),
    Err(FormatErr::InvalidBlock(_))
  ));

  let back_stream = [
    encode_wal_frame_with(&r1, CodecKind::Raw).unwrap(),
    encode_wal_frame_with(&r_back, CodecKind::Raw).unwrap(),
  ]
  .concat();
  assert!(matches!(
    decode_wal_stream(&back_stream),
    Err(FormatErr::InvalidBlock(_))
  ));

  // Monotonic stream passes both decode_wal_stream_with_limits and decode_sealed_wal_strict.
  let r3 = WalRecord::new(12, vec![WalOp::delete(b"a".to_vec())]).unwrap();
  let good_stream = [batch_10_11, encode_wal_frame(&r3).unwrap()].concat();
  let rec = decode_wal_stream_with_limits(&good_stream, WalDecodeLimits::default()).unwrap();
  assert!(!rec.truncated_tail);
  assert_eq!(rec.valid_byte, good_stream.len());
  assert_eq!(rec.record_li, vec![r1, r2, r3]);
  assert_eq!(
    decode_sealed_wal_strict(&good_stream).unwrap(),
    rec.record_li
  );

  // Torn tail at EOF is tolerated by decode_wal_stream (truncated_tail = true) but rejected by decode_sealed_wal_strict.
  let torn = &good_stream[..good_stream.len() - 3];
  let torn_rec = decode_wal_stream(torn).unwrap();
  assert!(torn_rec.truncated_tail);
  assert_eq!(torn_rec.record_li.len(), 2);
  assert_eq!(decode_sealed_wal_strict(torn), Err(FormatErr::Truncated));
}
