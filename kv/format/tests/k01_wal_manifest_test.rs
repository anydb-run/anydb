use anydb_kv_format::{
  CompressionKind, Crc32cHasher, EntryKind, FORMAT_VER, FormatErr, INDEX_MAGIC, MIN_BLOCK_SIZE,
  Manifest, ManifestLimits, SstBuilder, SstFooter, SstIndexRef, SstMeta, VERSION_EDIT_MAGIC,
  VersionEdit, WAL_COMPRESS_THRESHOLD, WAL_FLAG_BATCH, WAL_FLAG_ENCRYPTED, WAL_HEADER_LEN,
  WAL_MAGIC, WalDecodeLimits, WalOp, WalRecord, apply_version_edit, apply_version_edit_indexed,
  crc32c, decode_manifest, decode_version_edit, decode_wal_stream, decode_wal_stream_with_limits,
  encode_manifest, encode_version_edit, encode_wal_batch, encode_wal_batch_ref_into,
  encode_wal_frame, encode_wal_frame_ref_into, encode_wal_frame_with, peek_wal_frame_codec,
};
use ihash::{HashSet, HashSetExt};

fn patch_wal_crc(buf: &mut [u8]) {
  let mut h = Crc32cHasher::new();
  h.update(&buf[0..WAL_HEADER_LEN - 4]);
  h.update(&buf[WAL_HEADER_LEN..]);
  let sum = h.finalize();
  buf[WAL_HEADER_LEN - 4..WAL_HEADER_LEN].copy_from_slice(&sum.to_le_bytes());
}

#[test]
fn wal_4k_boundary_codecs_batch_and_limits() {
  let small_rec = WalRecord::new(1, vec![WalOp::put(b"k".to_vec(), vec![b'a'; 1024])]).unwrap();
  assert!(icode::encode(&small_rec).len() < WAL_COMPRESS_THRESHOLD);
  let small_frame = encode_wal_frame(&small_rec).unwrap();
  assert_eq!(
    peek_wal_frame_codec(&small_frame).unwrap(),
    CompressionKind::Raw
  );
  assert_eq!(
    decode_wal_stream(&small_frame).unwrap().record_li,
    vec![small_rec]
  );

  let pattern = b"tenant-0007-shard-0042-payload-abcdefghijkl0123456789";
  let big_ops: Vec<WalOp> = (0..120_u32)
    .map(|i| {
      let mut val = Vec::with_capacity(pattern.len() * 2);
      val.extend_from_slice(pattern);
      val.extend_from_slice(pattern);
      WalOp::put(format!("key:{i:05}").into_bytes(), val)
    })
    .collect();
  let big_rec = WalRecord::new(2, big_ops).unwrap();
  assert!(icode::encode(&big_rec).len() >= WAL_COMPRESS_THRESHOLD);
  let big_frame = encode_wal_frame(&big_rec).unwrap();
  assert_eq!(
    peek_wal_frame_codec(&big_frame).unwrap(),
    CompressionKind::Lz4Frame
  );
  assert_eq!(
    decode_wal_stream(&big_frame).unwrap().record_li,
    vec![big_rec.clone()]
  );

  let r1_val = pattern.repeat(20);
  let r1 = WalRecord::new(10, vec![WalOp::put(b"a".to_vec(), r1_val)]).unwrap();
  let r1_raw_len = icode::encode(&r1).len();
  assert!(r1_raw_len >= 512);
  let r2 = WalRecord::new(11, vec![WalOp::delete(b"a".to_vec())]).unwrap();
  for codec in [
    CompressionKind::Raw,
    CompressionKind::Lz4Frame,
    CompressionKind::Mzstd,
  ] {
    let single = encode_wal_frame_with(&r1, codec).unwrap();
    let expected_codec = if codec == CompressionKind::Raw {
      CompressionKind::Raw
    } else {
      codec
    };
    assert_eq!(peek_wal_frame_codec(&single).unwrap(), expected_codec);
    assert_eq!(
      decode_wal_stream(&single).unwrap().record_li,
      vec![r1.clone()]
    );

    let batch = encode_wal_batch(&[r1.clone(), r2.clone()], codec).unwrap();
    assert_eq!(peek_wal_frame_codec(&batch).unwrap(), expected_codec);
    assert_eq!(
      decode_wal_stream(&batch).unwrap().record_li,
      vec![r1.clone(), r2.clone()]
    );
  }

  // Reject v1, unknown codec, oversized frame, aggregate budget, and corrupt CRC32C.
  let mut v1 = big_frame.clone();
  v1[4..6].copy_from_slice(&1_u16.to_le_bytes());
  patch_wal_crc(&mut v1);
  assert_eq!(decode_wal_stream(&v1), Err(FormatErr::UnsupportedVer(1)));

  let mut bad_codec = big_frame.clone();
  bad_codec[8] = 42;
  patch_wal_crc(&mut bad_codec);
  assert_eq!(
    decode_wal_stream(&bad_codec),
    Err(FormatErr::UnsupportedCodec(42))
  );

  let tight = WalDecodeLimits {
    column_limit: WalRecord::COLUMN_LIMIT,
    max_frame_raw_bytes: 512,
    max_total_bytes: 1024,
  };
  assert!(matches!(
    decode_wal_stream_with_limits(&big_frame, tight),
    Err(FormatErr::PayloadTooLarge { .. })
  ));

  let two_frames = [
    encode_wal_frame_with(&r1, CompressionKind::Raw).unwrap(),
    encode_wal_frame_with(&r1, CompressionKind::Raw).unwrap(),
  ]
  .concat();
  let total_tight = WalDecodeLimits {
    column_limit: WalRecord::COLUMN_LIMIT,
    max_frame_raw_bytes: r1_raw_len + 16,
    max_total_bytes: r1_raw_len + 16,
  };
  assert!(matches!(
    decode_wal_stream_with_limits(&two_frames, total_tight),
    Err(FormatErr::PayloadTooLarge { .. })
  ));
  assert_eq!(WAL_MAGIC, *b"AWAL");
}

#[test]
fn g00_version_edit_tlv_and_footer_incompat_flags_contract() {
  // 1. VersionEdit TLV preserves <128 skipping and rejects unknown >=128 tags.
  let mut m = Manifest {
    shard_id: 9,
    epoch: 2,
    edit_seq: 0,
    next_sst_id: 1,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: Vec::new(),
  };
  let edit = VersionEdit {
    shard_id: 9,
    edit_seq: 1,
    epoch: 2,
    next_sst_id: 2,
    wal_flushed_seq: 10,
    low_watermark_seq: 0,
    add_sst_li: vec![SstMeta::new(1, 0, b"a".to_vec(), b"z".to_vec(), 512, 8)],
    del_sst_id_li: Vec::new(),
  };
  let encoded = encode_version_edit(&edit).unwrap();
  assert_eq!(&encoded[0..4], &VERSION_EDIT_MAGIC);
  assert!(encoded.len() <= 512);
  let decoded = decode_version_edit(&encoded).unwrap();
  assert_eq!(decoded, edit);
  apply_version_edit(&mut m, &decoded, ManifestLimits::default()).unwrap();
  assert_eq!(m.sst_li[0].pool_id, 0);
  assert_eq!(m.sst_li[0].origin_shard, 0);

  // Inject optional TLV (tag=7 < 128) and verify forward-compatible skip.
  let mut with_opt = encoded[14..].to_vec();
  with_opt.push(7);
  with_opt.extend_from_slice(&3_u32.to_le_bytes());
  with_opt.extend_from_slice(b"opt");
  let reframe = |body: &[u8]| -> Vec<u8> {
    let mut hdr = [0_u8; 10];
    hdr[0..4].copy_from_slice(&VERSION_EDIT_MAGIC);
    hdr[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
    hdr[6..10].copy_from_slice(&(body.len() as u32).to_le_bytes());
    let mut h = Crc32cHasher::new();
    h.update(&hdr);
    h.update(body);
    let mut out = hdr.to_vec();
    out.extend_from_slice(&h.finalize().to_le_bytes());
    out.extend_from_slice(body);
    out
  };
  let opt_decoded = decode_version_edit(&reframe(&with_opt)).unwrap();
  assert_eq!(opt_decoded, edit);

  // Inject incompatible TLV (tag=200 >= 128) and verify strict rejection.
  let mut with_incompat = encoded[14..].to_vec();
  with_incompat.push(200);
  with_incompat.extend_from_slice(&2_u32.to_le_bytes());
  with_incompat.extend_from_slice(b"v2");
  assert!(matches!(
    decode_version_edit(&reframe(&with_incompat)),
    Err(FormatErr::InvalidBlock(_))
  ));

  // 2. SstFooter 64 B rejects unknown non-zero incompat_flags.
  let mut built = SstBuilder::new(MIN_BLOCK_SIZE);
  built.push(b"k1", EntryKind::Put, b"v1").unwrap();
  let sst = built.finish().unwrap();
  let mut bad_footer = sst.footer;
  assert_eq!(bad_footer.incompat_flags, 0);
  bad_footer.incompat_flags = 1;
  let bad_bytes = bad_footer.encode();
  assert_eq!(bad_bytes.len(), 64);
  assert!(matches!(
    SstFooter::decode(&bad_bytes),
    Err(FormatErr::InvalidBlock(_))
  ));
}

#[test]
fn sf14_wal_header_seq_bounds_into_reuse_and_g00_flags() {
  assert_eq!(WAL_HEADER_LEN, 44);
  let ops1 = vec![WalOp::put(b"a".to_vec(), b"1".to_vec())];
  let ops2 = vec![WalOp::put(b"b".to_vec(), b"2".to_vec())];
  let mut buf = Vec::with_capacity(256);
  let cap_before = buf.capacity();
  encode_wal_frame_ref_into(10, &ops1, &mut buf).unwrap();
  encode_wal_frame_ref_into(11, &ops2, &mut buf).unwrap();
  assert_eq!(buf.capacity(), cap_before);

  // Header encodes record_cnt=1, first_seq=10, last_seq=10 for first frame.
  assert_eq!(u32::from_le_bytes(buf[12..16].try_into().unwrap()), 1);
  assert_eq!(u64::from_le_bytes(buf[16..24].try_into().unwrap()), 10);
  assert_eq!(u64::from_le_bytes(buf[24..32].try_into().unwrap()), 10);

  let recovered = decode_wal_stream(&buf).unwrap();
  assert_eq!(recovered.record_li.len(), 2);
  assert_eq!(recovered.record_li[0].seq, 10);
  assert_eq!(recovered.record_li[1].seq, 11);

  // Tampering last_seq or setting unsupported phase-2 G00 WAL_FLAG_ENCRYPTED must reject.
  let mut single = Vec::new();
  encode_wal_frame_ref_into(42, &ops1, &mut single).unwrap();
  let mut enc_flag = single.clone();
  enc_flag[6..8].copy_from_slice(&WAL_FLAG_ENCRYPTED.to_le_bytes());
  let crc = crc32c(&[&enc_flag[..WAL_HEADER_LEN - 4], &enc_flag[WAL_HEADER_LEN..]].concat());
  enc_flag[WAL_HEADER_LEN - 4..WAL_HEADER_LEN].copy_from_slice(&crc.to_le_bytes());
  assert!(matches!(
    decode_wal_stream(&enc_flag),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert!(matches!(
    peek_wal_frame_codec(&enc_flag),
    Err(FormatErr::InvalidBlock(_))
  ));

  let mut bad_seq = single;
  bad_seq[24..32].copy_from_slice(&99_u64.to_le_bytes());
  let crc2 = crc32c(&[&bad_seq[..WAL_HEADER_LEN - 4], &bad_seq[WAL_HEADER_LEN..]].concat());
  bad_seq[WAL_HEADER_LEN - 4..WAL_HEADER_LEN].copy_from_slice(&crc2.to_le_bytes());
  assert!(matches!(
    decode_wal_stream(&bad_seq),
    Err(FormatErr::InvalidBlock(_))
  ));
}

#[test]
fn rv55_02_version_edit_rejects_duplicates_epoch_regression_and_invalid_meta() {
  let mut m = Manifest {
    shard_id: 4,
    epoch: 5,
    edit_seq: 1,
    next_sst_id: 10,
    wal_flushed_seq: 10,
    low_watermark_seq: 0,
    sst_li: vec![SstMeta::new(1, 0, b"a".to_vec(), b"b".to_vec(), 64, 1)],
  };

  // 1. Reject duplicate added sst_id within one VersionEdit.
  let dup_add = VersionEdit {
    shard_id: 4,
    edit_seq: 2,
    epoch: 5,
    next_sst_id: 10,
    wal_flushed_seq: 10,
    low_watermark_seq: 0,
    add_sst_li: vec![
      SstMeta::new(7, 0, b"c".to_vec(), b"d".to_vec(), 64, 1),
      SstMeta::new(7, 0, b"e".to_vec(), b"f".to_vec(), 64, 1),
    ],
    del_sst_id_li: Vec::new(),
  };
  assert!(matches!(
    apply_version_edit(&mut m, &dup_add, ManifestLimits::default()),
    Err(FormatErr::InvalidBlock(_))
  ));

  // 2. Reject duplicate deleted sst_id within one VersionEdit.
  let dup_del = VersionEdit {
    shard_id: 4,
    edit_seq: 2,
    epoch: 5,
    next_sst_id: 10,
    wal_flushed_seq: 10,
    low_watermark_seq: 0,
    add_sst_li: Vec::new(),
    del_sst_id_li: vec![1, 1],
  };
  assert!(matches!(
    apply_version_edit(&mut m, &dup_del, ManifestLimits::default()),
    Err(FormatErr::InvalidBlock(_))
  ));

  // 3. Reject stale epoch regression (`edit.epoch < manifest.epoch`).
  let stale_epoch = VersionEdit {
    shard_id: 4,
    edit_seq: 2,
    epoch: 4,
    next_sst_id: 10,
    wal_flushed_seq: 10,
    low_watermark_seq: 0,
    add_sst_li: vec![SstMeta::new(7, 0, b"c".to_vec(), b"d".to_vec(), 64, 1)],
    del_sst_id_li: Vec::new(),
  };
  assert!(matches!(
    apply_version_edit(&mut m, &stale_epoch, ManifestLimits::default()),
    Err(FormatErr::InvalidBlock(_))
  ));

  // 4. Reject invalid SstMeta range (`min_key > max_key`).
  let inverted_meta = VersionEdit {
    shard_id: 4,
    edit_seq: 2,
    epoch: 5,
    next_sst_id: 10,
    wal_flushed_seq: 10,
    low_watermark_seq: 0,
    add_sst_li: vec![SstMeta::new(7, 0, b"z".to_vec(), b"a".to_vec(), 64, 1)],
    del_sst_id_li: Vec::new(),
  };
  assert!(matches!(
    apply_version_edit(&mut m, &inverted_meta, ManifestLimits::default()),
    Err(FormatErr::InvalidBlock(_))
  ));

  // 5. Reject duplicate singleton TLV tag (EDIT_TAG_EDIT_SEQ = 129) inside AVED stream.
  let valid_edit = VersionEdit {
    shard_id: 4,
    edit_seq: 2,
    epoch: 5,
    next_sst_id: 10,
    wal_flushed_seq: 10,
    low_watermark_seq: 0,
    add_sst_li: vec![SstMeta::new(7, 0, b"c".to_vec(), b"d".to_vec(), 64, 1)],
    del_sst_id_li: Vec::new(),
  };
  let encoded = encode_version_edit(&valid_edit).unwrap();
  let mut dup_tlv_body = encoded[14..].to_vec();
  dup_tlv_body.push(129);
  dup_tlv_body.extend_from_slice(&8_u32.to_le_bytes());
  dup_tlv_body.extend_from_slice(&2_u64.to_le_bytes());
  let mut hdr = [0_u8; 10];
  hdr[0..4].copy_from_slice(&VERSION_EDIT_MAGIC);
  hdr[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  hdr[6..10].copy_from_slice(&(dup_tlv_body.len() as u32).to_le_bytes());
  let mut h = Crc32cHasher::new();
  h.update(&hdr);
  h.update(&dup_tlv_body);
  let mut dup_tlv_frame = hdr.to_vec();
  dup_tlv_frame.extend_from_slice(&h.finalize().to_le_bytes());
  dup_tlv_frame.extend_from_slice(&dup_tlv_body);
  assert!(matches!(
    decode_version_edit(&dup_tlv_frame),
    Err(FormatErr::InvalidBlock(_))
  ));

  // 6. Indexed O(|edit|) application on 10,000-SST Manifest stays exact and collision-safe.
  let mut big = Manifest {
    shard_id: 9,
    epoch: 1,
    edit_seq: 0,
    next_sst_id: 10_001,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: Vec::with_capacity(10_000),
  };
  let mut live_ids = HashSet::with_capacity(10_000);
  for id in 1..=10_000_u64 {
    live_ids.insert(id);
    big
      .sst_li
      .push(SstMeta::new(id, 1, b"a".to_vec(), b"z".to_vec(), 128, 1));
  }
  let one_edit = VersionEdit {
    shard_id: 9,
    edit_seq: 1,
    epoch: 1,
    next_sst_id: 10_002,
    wal_flushed_seq: 100,
    low_watermark_seq: 0,
    add_sst_li: vec![SstMeta::new(
      10_001,
      0,
      b"a".to_vec(),
      b"z".to_vec(),
      128,
      1,
    )],
    del_sst_id_li: Vec::new(),
  };
  apply_version_edit_indexed(
    &mut big,
    &one_edit,
    &mut live_ids,
    ManifestLimits::default(),
  )
  .unwrap();
  assert_eq!(big.sst_li.len(), 10_001);
  assert!(live_ids.contains(&10_001));
}

#[test]
fn rv55_05_rejects_empty_partitioned_index_and_non_monotonic_wal_batch() {
  // 1. Construct a valid-CRC AIDX frame with partitioned=true, entry_cnt=10, empty payload block.
  let empty_pb = prefix_block::BlockBuilder::new().finish();
  let mut raw_idx = Vec::new();
  raw_idx.extend_from_slice(&INDEX_MAGIC);
  raw_idx.extend_from_slice(&FORMAT_VER.to_le_bytes());
  raw_idx.push(1); // INDEX_FLAG_PARTITIONED
  raw_idx.push(0);
  raw_idx.extend_from_slice(&10_u32.to_le_bytes());
  raw_idx.extend_from_slice(&(empty_pb.len() as u32).to_le_bytes());
  raw_idx.extend_from_slice(&empty_pb);
  let sum = crc32c(&raw_idx);
  raw_idx.extend_from_slice(&sum.to_le_bytes());
  assert!(matches!(
    SstIndexRef::decode_checked(&raw_idx),
    Err(FormatErr::InvalidBlock(_))
  ));

  // 2. Non-monotonic WAL batch sequences [10, 5, 20] rejected on encode & decode.
  let r10 = WalRecord::new(10, vec![WalOp::put(b"a".to_vec(), b"1".to_vec())]).unwrap();
  let r05 = WalRecord::new(5, vec![WalOp::put(b"b".to_vec(), b"2".to_vec())]).unwrap();
  let r20 = WalRecord::new(20, vec![WalOp::put(b"c".to_vec(), b"3".to_vec())]).unwrap();
  assert!(matches!(
    encode_wal_batch(
      &[r10.clone(), r05.clone(), r20.clone()],
      CompressionKind::Raw
    ),
    Err(FormatErr::InvalidBlock(_))
  ));
  let ops_a = vec![WalOp::put(b"a".to_vec(), b"1".to_vec())];
  let ops_b = vec![WalOp::put(b"b".to_vec(), b"2".to_vec())];
  let mut into_buf = Vec::new();
  assert!(matches!(
    encode_wal_batch_ref_into(
      &[(10, ops_a.as_slice()), (10, ops_b.as_slice())],
      CompressionKind::Raw,
      &mut into_buf
    ),
    Err(FormatErr::InvalidBlock(_))
  ));

  // Craft a wire WAL_FLAG_BATCH frame declaring first_seq=10, last_seq=20 with inner seqs [10, 5, 20].
  let payload = icode::encode(&vec![r10, r05, r20]);
  let mut hdr = [0_u8; WAL_HEADER_LEN - 4];
  hdr[0..4].copy_from_slice(&WAL_MAGIC);
  hdr[4..6].copy_from_slice(&FORMAT_VER.to_le_bytes());
  hdr[6..8].copy_from_slice(&WAL_FLAG_BATCH.to_le_bytes());
  hdr[8] = CompressionKind::Raw as u8;
  hdr[12..16].copy_from_slice(&3_u32.to_le_bytes());
  hdr[16..24].copy_from_slice(&10_u64.to_le_bytes());
  hdr[24..32].copy_from_slice(&20_u64.to_le_bytes());
  hdr[32..36].copy_from_slice(&(payload.len() as u32).to_le_bytes());
  hdr[36..40].copy_from_slice(&(payload.len() as u32).to_le_bytes());
  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr);
  hasher.update(&payload);
  let mut forged = hdr.to_vec();
  forged.extend_from_slice(&hasher.finalize().to_le_bytes());
  forged.extend_from_slice(&payload);
  assert!(matches!(
    decode_wal_stream(&forged),
    Err(FormatErr::InvalidBlock(_))
  ));
}

#[test]
fn rl7_06_decode_manifest_rejects_duplicate_sst_id() {
  let manifest = Manifest {
    shard_id: 9,
    epoch: 1,
    edit_seq: 1,
    next_sst_id: 10,
    wal_flushed_seq: 0,
    low_watermark_seq: 0,
    sst_li: vec![
      SstMeta::new(7, 0, b"a".to_vec(), b"b".to_vec(), 64, 1),
      SstMeta::new(7, 1, b"c".to_vec(), b"d".to_vec(), 64, 1),
    ],
  };
  let encoded = encode_manifest(&manifest).unwrap();
  assert!(matches!(
    decode_manifest(&encoded),
    Err(FormatErr::InvalidBlock(_))
  ));
}

#[test]
fn rl7_06_apply_version_edit_leaves_manifest_unchanged_on_error() {
  let sst1 = SstMeta::new(1, 0, b"a".to_vec(), b"c".to_vec(), 64, 2);
  let mut manifest = Manifest {
    shard_id: 11,
    epoch: 2,
    edit_seq: 1,
    next_sst_id: 2,
    wal_flushed_seq: 10,
    low_watermark_seq: 1,
    sst_li: vec![sst1.clone()],
  };
  let snapshot = manifest.clone();

  let bad_del_edit = VersionEdit {
    shard_id: 11,
    edit_seq: 2,
    epoch: 2,
    next_sst_id: 2,
    wal_flushed_seq: 10,
    low_watermark_seq: 1,
    add_sst_li: Vec::new(),
    del_sst_id_li: vec![1, 999],
  };
  assert!(matches!(
    apply_version_edit(&mut manifest, &bad_del_edit, ManifestLimits::default()),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert_eq!(manifest, snapshot);

  let dup_add_edit = VersionEdit {
    shard_id: 11,
    edit_seq: 2,
    epoch: 2,
    next_sst_id: 3,
    wal_flushed_seq: 10,
    low_watermark_seq: 1,
    add_sst_li: vec![SstMeta::new(1, 0, b"d".to_vec(), b"e".to_vec(), 64, 1)],
    del_sst_id_li: Vec::new(),
  };
  assert!(matches!(
    apply_version_edit(&mut manifest, &dup_add_edit, ManifestLimits::default()),
    Err(FormatErr::InvalidBlock(_))
  ));
  assert_eq!(manifest, snapshot);
}
