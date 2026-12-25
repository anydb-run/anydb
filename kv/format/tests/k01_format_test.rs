use core::mem::size_of;

use anydb_kv_format::{
  BLOCK_HEADER_LEN, BlockBuilder, BlockHandle, COMPRESS_MIN_BYTES, CompressionKind, Crc32cHasher,
  DEFAULT_INDEX_INLINE_THRESHOLD, DEFAULT_INDEX_PARTITION_BYTES, DataBlock, EntryKind,
  FILTER_CHUNK_KEYS, FILTER_MAGIC, FOOTER_LEN, FORMAT_VER, FilterKind, FilterPolicy, FormatErr,
  INDEX_MAGIC, IndexEntry, MANIFEST_MAGIC, MIN_BLOCK_SIZE, Manifest, ManifestLimits, SstBuilder,
  SstFilter, SstFilterBuilder, SstFilterRef, SstFooter, SstIndex, SstIndexRef, SstMeta,
  SstStreamBuilder, VERSION_EDIT_MAGIC, VersionEdit, WAL_COMPRESS_THRESHOLD, WAL_FLAG_BATCH,
  WAL_FLAG_ENCRYPTED, WAL_HEADER_LEN, WAL_MAGIC, WalDecodeLimits, WalOp, WalRecord,
  apply_version_edit, apply_version_edit_indexed, crc32c, decode_manifest,
  decode_manifest_with_limits, decode_payload, decode_version_edit, decode_wal_stream,
  decode_wal_stream_with_limits, encode_manifest, encode_payload, encode_version_edit,
  encode_wal_batch, encode_wal_batch_ref_into, encode_wal_frame, encode_wal_frame_ref_into,
  encode_wal_frame_with, meets_saving_threshold, peek_block_codec, peek_wal_frame_codec,
  shortest_separator,
};
use ihash::{HashSet, HashSetExt, hash64};

fn pseudo_random(len: usize) -> Vec<u8> {
  let mut state = 0x9E37_79B9_7F4A_7C15_u64;
  let mut out = Vec::with_capacity(len);
  for _ in 0..len {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    out.push((state & 0xff) as u8);
  }
  out
}

fn patch_block_crc(buf: &mut [u8]) {
  let end = buf.len() - 4;
  let sum = crc32c(&buf[..end]);
  buf[end..].copy_from_slice(&sum.to_le_bytes());
}

fn patch_wal_crc(buf: &mut [u8]) {
  let mut h = Crc32cHasher::new();
  h.update(&buf[0..WAL_HEADER_LEN - 4]);
  h.update(&buf[WAL_HEADER_LEN..]);
  let sum = h.finalize();
  buf[WAL_HEADER_LEN - 4..WAL_HEADER_LEN].copy_from_slice(&sum.to_le_bytes());
}

#[test]
fn crc32c_matches_castagnoli_vector_and_error_size() {
  assert_eq!(crc32c(b"123456789"), 0xe306_9283);
  let mut h = Crc32cHasher::new();
  h.update(b"1234");
  h.update(b"56789");
  assert_eq!(h.finalize(), 0xe306_9283);
  assert!(size_of::<FormatErr>() <= 96);
}

#[test]
fn compression_threshold_and_saving_boundaries() {
  assert!(!meets_saving_threshold(COMPRESS_MIN_BYTES - 1, 10));
  assert!(!meets_saving_threshold(1000, 910)); // 9%
  assert!(meets_saving_threshold(1000, 900)); // 10%
  assert!(meets_saving_threshold(1000, 890)); // 11%

  let tiny = vec![b'a'; COMPRESS_MIN_BYTES - 1];
  for req in [
    CompressionKind::Raw,
    CompressionKind::Lz4Frame,
    CompressionKind::Mzstd,
  ] {
    let (actual, bytes) = encode_payload(req, &tiny).unwrap();
    assert_eq!(actual, CompressionKind::Raw);
    assert_eq!(bytes, tiny);
  }

  let compressible = vec![b'x'; 2048];
  let (lz4_kind, lz4_bytes) = encode_payload(CompressionKind::Lz4Frame, &compressible).unwrap();
  assert_eq!(lz4_kind, CompressionKind::Lz4Frame);
  assert_eq!(
    decode_payload(lz4_kind, &lz4_bytes, compressible.len(), 4096).unwrap(),
    compressible
  );

  let (zstd_kind, zstd_bytes) = encode_payload(CompressionKind::Mzstd, &compressible).unwrap();
  assert_eq!(zstd_kind, CompressionKind::Mzstd);
  assert_eq!(
    decode_payload(zstd_kind, &zstd_bytes, compressible.len(), 4096).unwrap(),
    compressible
  );

  let small_zstd = vec![b'z'; COMPRESS_MIN_BYTES];
  let (sk, sb) = encode_payload(CompressionKind::Mzstd, &small_zstd).unwrap();
  assert_eq!(sk, CompressionKind::Mzstd);
  assert_eq!(
    decode_payload(sk, &sb, small_zstd.len(), 1024).unwrap(),
    small_zstd
  );

  let noise = pseudo_random(4096);
  for req in [CompressionKind::Lz4Frame, CompressionKind::Mzstd] {
    let (actual, bytes) = encode_payload(req, &noise).unwrap();
    assert_eq!(actual, CompressionKind::Raw);
    assert_eq!(bytes, noise);
  }

  assert_eq!(
    CompressionKind::from_tag(99),
    Err(FormatErr::UnsupportedCodec(99))
  );
}

#[test]
fn data_block_all_codecs_and_rejections() {
  for codec in [
    CompressionKind::Raw,
    CompressionKind::Lz4Frame,
    CompressionKind::Mzstd,
  ] {
    let mut b = BlockBuilder::new();
    for i in 0..200_u32 {
      let k = format!("tenant:0007:table:0042:row:{i:06}");
      let v = format!("payload-{i:06}-{}", "a".repeat(24));
      b.push(k.as_bytes(), EntryKind::Put, v.as_bytes()).unwrap();
    }
    let raw = b.finish_with(codec).unwrap();
    assert_eq!(peek_block_codec(&raw).unwrap(), codec);
    let blk = DataBlock::decode(&raw).unwrap();
    assert_eq!(blk.codec(), codec);
    for i in [0_u32, 15, 16, 17, 159, 160, 199] {
      let k = format!("tenant:0007:table:0042:row:{i:06}");
      let v = format!("payload-{i:06}-{}", "a".repeat(24));
      assert_eq!(
        blk.get(k.as_bytes()).unwrap(),
        Some((EntryKind::Put, v.into_bytes()))
      );
    }

    // Legacy v1 rejection.
    let mut v1 = raw.clone();
    v1[0..2].copy_from_slice(&1_u16.to_le_bytes());
    patch_block_crc(&mut v1);
    assert_eq!(
      DataBlock::decode(&v1).err(),
      Some(FormatErr::UnsupportedVer(1))
    );

    // Unknown codec rejection.
    let mut bad_codec = raw.clone();
    bad_codec[2] = 7;
    patch_block_crc(&mut bad_codec);
    assert_eq!(
      DataBlock::decode(&bad_codec).err(),
      Some(FormatErr::UnsupportedCodec(7))
    );

    // Declared raw length above decode limit.
    let mut small_limit = raw.clone();
    assert!(matches!(
      DataBlock::decode_with_limit(&small_limit, 16),
      Err(FormatErr::PayloadTooLarge { .. })
    ));

    // Bit flip rejected by CRC32C before decompression.
    small_limit[BLOCK_HEADER_LEN] ^= 0x1;
    assert!(matches!(
      DataBlock::decode(&small_limit),
      Err(FormatErr::CorruptCrc { .. })
    ));
  }
  assert!(matches!(
    DataBlock::decode(&[0_u8; 4]),
    Err(FormatErr::Truncated)
  ));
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
fn prefix_separator_index_two_level_partitioned_limits_and_g00_compat() {
  let mut entries = Vec::with_capacity(500);
  let mut off = 0_usize;
  for i in 0..500_usize {
    let len = 100 + (i % 73);
    let last_k = format!("k:{:05}:9", i * 2 + 1).into_bytes();
    let sep_key = if i + 1 < 500 {
      let next_first = format!("k:{:05}:0", (i + 1) * 2).into_bytes();
      shortest_separator(&last_k, &next_first)
    } else {
      last_k
    };
    entries.push(IndexEntry {
      sep_key,
      handle: BlockHandle::new(off, len).unwrap(),
    });
    off += len;
  }
  let idx = SstIndex {
    entry_li: entries.clone(),
  };
  let raw = idx.encode_checked().unwrap();
  assert_eq!(&raw[0..4], &INDEX_MAGIC);

  let view = SstIndexRef::decode_checked(&raw).unwrap();
  assert!(!view.is_partitioned());
  assert_eq!(view.entry_cnt(), 500);
  for (i, e) in entries.iter().enumerate() {
    let got = view.get(i).unwrap().unwrap();
    assert_eq!(got.handle, e.handle);
    assert_eq!(got.sep_key, e.sep_key);
    let probe = format!("k:{:05}:0", i * 2).into_bytes();
    assert_eq!(view.find_handle(&probe).unwrap(), Some(e.handle));
  }
  assert_eq!(view.find_handle(b"z:99999").unwrap(), None);

  // Non-contiguous layout also round-trips accurately.
  let mut gapped = entries;
  for (i, e) in gapped.iter_mut().enumerate() {
    e.handle.off += (i as u64) * 17;
  }
  let gapped_idx = SstIndex { entry_li: gapped };
  let gapped_raw = gapped_idx.encode_checked().unwrap();
  assert_eq!(SstIndex::decode_checked(&gapped_raw).unwrap(), gapped_idx);

  assert!(matches!(
    SstIndexRef::decode_checked_with_limit(&raw, 100, usize::MAX),
    Err(FormatErr::PayloadTooLarge { .. })
  ));
  assert!(matches!(
    SstIndexRef::decode_checked_with_limit(&raw, usize::MAX, 32),
    Err(FormatErr::PayloadTooLarge { .. })
  ));
  let mut v1 = raw.clone();
  v1[4..6].copy_from_slice(&1_u16.to_le_bytes());
  patch_block_crc(&mut v1);
  assert_eq!(
    SstIndexRef::decode_checked(&v1).err(),
    Some(FormatErr::UnsupportedVer(1))
  );
  let mut bad = raw;
  bad[12] ^= 0xff;
  assert!(matches!(
    SstIndexRef::decode_checked(&bad),
    Err(FormatErr::CorruptCrc { .. })
  ));

  // Scale check: 128 MiB SST (8,192 x 16 KiB blocks, 64B keys sharing 48B prefix)
  // must achieve >= 70% index size reduction vs storing double uncompressed keys and
  // keep top-level partitioned AIDX <= 64 KiB for single-tail discovery.
  let block_cnt = 8192_usize;
  let mut big_entries = Vec::with_capacity(block_cnt);
  let mut big_firsts = Vec::with_capacity(block_cnt);
  for i in 0..block_cnt {
    let first = format!(
      "tenant/00000001/bucket/prod-data-shard-0001/row_{:015}",
      i * 100
    )
    .into_bytes();
    let last = format!(
      "tenant/00000001/bucket/prod-data-shard-0001/row_{:015}",
      i * 100 + 99
    )
    .into_bytes();
    assert_eq!(first.len(), 63);
    big_firsts.push((first, last));
  }
  for i in 0..block_cnt {
    let sep_key = if i + 1 < block_cnt {
      shortest_separator(&big_firsts[i].1, &big_firsts[i + 1].0)
    } else {
      big_firsts[i].1.clone()
    };
    big_entries.push(IndexEntry {
      sep_key,
      handle: BlockHandle::new(i * 16384, 16384).unwrap(),
    });
  }
  let big_idx = SstIndex {
    entry_li: big_entries.clone(),
  };
  let base_off = (block_cnt as u64) * 16384;
  let encoded = big_idx
    .encode_partitioned_at(
      base_off,
      DEFAULT_INDEX_PARTITION_BYTES,
      DEFAULT_INDEX_INLINE_THRESHOLD,
    )
    .unwrap();
  assert!(!encoded.partitions.is_empty());
  let top_ref = SstIndexRef::decode_checked(&encoded.top_bytes).unwrap();
  assert!(top_ref.is_partitioned());
  assert!(
    encoded.top_bytes.len() <= 16 * 1024,
    "top-level partitioned index {} B exceeded 16 KiB tail budget",
    encoded.top_bytes.len()
  );
  let total_idx_bytes: usize =
    encoded.top_bytes.len() + encoded.partitions.iter().map(|p| p.len()).sum::<usize>();
  let legacy_size_bytes = block_cnt * (63 + 63 + 12);
  assert!(
    total_idx_bytes * 100 <= legacy_size_bytes * 30,
    "expected >= 70% reduction: new={total_idx_bytes} vs legacy={legacy_size_bytes}"
  );

  // Lookup across partition boundaries resolves exact handle in <= 2 steps.
  for idx_pos in [0_usize, 1, 255, 256, 257, 4096, block_cnt - 1] {
    let part_handle = top_ref
      .find_handle(&big_firsts[idx_pos].0)
      .unwrap()
      .unwrap();
    let part_idx = (part_handle.off - base_off) as usize;
    let mut running = 0_usize;
    let part_bytes = encoded
      .partitions
      .iter()
      .find(|p| {
        let hit = running == part_idx;
        running += p.len();
        hit
      })
      .unwrap();
    assert_eq!(part_bytes.len(), part_handle.len as usize);
    let leaf = SstIndexRef::from_verified(part_bytes).unwrap();
    assert!(!leaf.is_partitioned());
    assert_eq!(
      leaf.find_handle(&big_firsts[idx_pos].0).unwrap(),
      Some(big_entries[idx_pos].handle)
    );
  }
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
fn chunked_filter_small_omit_levels_shared_prefix_and_uncompressed() {
  // Small SST (< 128 keys): omit returns true (no false negatives).
  let mut omit_b = SstFilterBuilder::new(FilterPolicy::for_level(1))
    .unwrap()
    .with_small_sst_omit(true);
  for i in 0..64_u32 {
    let k = format!("small:{i:04}");
    omit_b.push(k.as_bytes(), hash64(k.as_bytes())).unwrap();
  }
  let omitted = omit_b.finish().unwrap();
  assert!(omitted.is_omitted());
  let om_raw = omitted.encode().unwrap();
  assert_eq!(&om_raw[0..4], &FILTER_MAGIC);
  let om_ref = SstFilterRef::decode(&om_raw).unwrap();
  assert!(om_ref.is_omitted());
  assert!(om_ref.may_contain(b"small:0010"));
  assert!(om_ref.may_contain(b"missing"));

  // Small SST with omit=false degrades Bf8/Ribbon to FastLocalBloom.
  let mut deg_b = SstFilterBuilder::new(FilterPolicy::for_level(2)).unwrap();
  for i in 0..64_u32 {
    let k = format!("deg:{i:04}");
    deg_b.push(k.as_bytes(), hash64(k.as_bytes())).unwrap();
  }
  let deg = deg_b.finish().unwrap();
  assert_eq!(deg.kind(), FilterKind::FastLocalBloom);

  // Tiered level tags for >= 128 keys.
  for (lvl, expected) in [
    (0, FilterKind::FastLocalBloom),
    (1, FilterKind::Bf8),
    (2, FilterKind::Ribbon),
  ] {
    let mut b = SstFilterBuilder::new(FilterPolicy::for_level(lvl)).unwrap();
    for i in 0..300_u32 {
      let k = format!("lvl:{i:05}");
      b.push(k.as_bytes(), hash64(k.as_bytes())).unwrap();
    }
    let f = b.finish().unwrap();
    assert_eq!(f.kind(), expected);
  }

  // Adjacent chunks sharing a long prefix must reset prev=None per RangeDigest block.
  let prefix = "shared_tenant_namespace_prefix_0123456789_";
  let mut pb = SstFilterBuilder::new(FilterPolicy::for_level(1))
    .unwrap()
    .with_chunk_keys(200);
  for i in 0..400_u32 {
    let k = format!("{prefix}{i:05}");
    pb.push(k.as_bytes(), hash64(k.as_bytes())).unwrap();
  }
  let pf = pb.finish().unwrap();
  assert_eq!(pf.chunk_cnt(), 2);
  let pf_raw = pf.try_encode().unwrap();
  assert_eq!(&pf_raw[0..4], &FILTER_MAGIC);
  let pf_ref = SstFilterRef::decode(&pf_raw).unwrap();
  let d1 = pf_ref.chunk_range_digest(1).unwrap();
  assert!(d1.contains_prefix(b"shared_tenant_namespace_prefix_"));
  assert!(d1.may_have_range(
    format!("{prefix}00200").as_bytes(),
    format!("{prefix}00250").as_bytes()
  ));

  // Large 70,000-key SST chunked at 32 Ki reusing single Scratch.
  let mut big = SstFilterBuilder::new(FilterPolicy::for_level(1))
    .unwrap()
    .with_chunk_keys(FILTER_CHUNK_KEYS);
  for i in 0..70_000_u32 {
    let k = format!("big:{i:06}");
    big.push(k.as_bytes(), hash64(k.as_bytes())).unwrap();
  }
  let scratch_used = big.scratch_bytes();
  let bf = big.finish().unwrap();
  assert_eq!(bf.chunk_cnt(), 3);
  assert!(scratch_used < 2 * 1024 * 1024);
  let bf_raw = bf.try_encode().unwrap();
  let bf_ref = SstFilterRef::decode(&bf_raw).unwrap();
  for i in (0..70_000_u32).step_by(37) {
    let k = format!("big:{i:06}");
    assert!(bf_ref.may_contain(k.as_bytes()));
  }

  let mut corrupt = bf_raw;
  corrupt[16] ^= 0x55;
  assert!(matches!(
    SstFilterRef::decode(&corrupt),
    Err(FormatErr::CorruptCrc { .. })
  ));
  assert!(matches!(
    SstFilter::decode(&corrupt),
    Err(FormatErr::CorruptCrc { .. })
  ));
}

#[test]
fn sst_stream_matches_builder_and_manifest_limits() {
  let mut sb = SstStreamBuilder::new(MIN_BLOCK_SIZE).with_level(2).unwrap();
  let mut b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(2).unwrap();
  let mut streamed = Vec::new();
  for i in 0..600_u32 {
    let k = format!("row:{i:06}");
    let v = format!("value-{i:06}-{}", "v".repeat(48));
    if let Some(blk) = sb.push(k.as_bytes(), EntryKind::Put, v.as_bytes()).unwrap() {
      streamed.extend_from_slice(&blk);
    }
    b.push(k.as_bytes(), EntryKind::Put, v.as_bytes()).unwrap();
  }
  let tail = sb.finish().unwrap();
  if let Some(blk) = tail.last_block {
    streamed.extend_from_slice(&blk);
  }
  assert_eq!(&tail.filter_bytes[0..4], &FILTER_MAGIC);
  assert_eq!(&tail.index_bytes[0..4], &INDEX_MAGIC);
  for part in &tail.index_partitions {
    streamed.extend_from_slice(part);
  }
  streamed.extend_from_slice(&tail.filter_bytes);
  streamed.extend_from_slice(&tail.index_bytes);
  streamed.extend_from_slice(&tail.metaindex_bytes);
  streamed.extend_from_slice(&tail.footer_bytes);

  let built = b.finish().unwrap();
  assert_eq!(streamed, built.bytes);

  let f_start = built.bytes.len() - FOOTER_LEN;
  let footer = SstFooter::decode(&built.bytes[f_start..]).unwrap();
  assert_eq!(footer.ver, FORMAT_VER);

  let filter_end = footer.filter_off as usize + footer.filter_len as usize;
  let filter_ref =
    SstFilterRef::decode(&built.bytes[footer.filter_off as usize..filter_end]).unwrap();
  assert!(filter_ref.may_contain(b"row:000333"));

  let idx_end = footer.index_off as usize + footer.index_len as usize;
  let idx_ref =
    SstIndexRef::decode_checked(&built.bytes[footer.index_off as usize..idx_end]).unwrap();
  let handle = idx_ref.find_handle(b"row:000333").unwrap().unwrap();
  let blk =
    DataBlock::decode(&built.bytes[handle.off as usize..handle.off as usize + handle.len as usize])
      .unwrap();
  assert_eq!(blk.codec(), CompressionKind::Mzstd);
  assert_eq!(blk.get(b"row:000333").unwrap().unwrap().0, EntryKind::Put);

  // Manifest v2 bounds, trailing junk, v1 rejection, and corruption.
  let m = Manifest {
    shard_id: 7,
    epoch: 3,
    edit_seq: 0,
    next_sst_id: 9,
    wal_flushed_seq: 100,
    low_watermark_seq: 40,
    sst_li: vec![SstMeta::new(
      8,
      2,
      b"aaaa".to_vec(),
      b"zzzz".to_vec(),
      built.bytes.len() as u64,
      600,
    )],
  };
  let m_raw = encode_manifest(&m).unwrap();
  assert_eq!(&m_raw[0..4], &MANIFEST_MAGIC);

  assert!(matches!(
    decode_manifest_with_limits(
      &m_raw,
      ManifestLimits {
        max_sst_cnt: 0,
        ..ManifestLimits::default()
      }
    ),
    Err(FormatErr::PayloadTooLarge { .. })
  ));
  assert!(matches!(
    decode_manifest_with_limits(
      &m_raw,
      ManifestLimits {
        max_key_bytes: 2,
        ..ManifestLimits::default()
      }
    ),
    Err(FormatErr::PayloadTooLarge { .. })
  ));
  assert!(matches!(
    decode_manifest_with_limits(
      &m_raw,
      ManifestLimits {
        max_total_bytes: 4,
        ..ManifestLimits::default()
      }
    ),
    Err(FormatErr::PayloadTooLarge { .. })
  ));
  let mut trailing = m_raw.clone();
  trailing.push(0);
  assert!(matches!(
    decode_manifest_with_limits(&trailing, ManifestLimits::default()),
    Err(FormatErr::InvalidBlock(_))
  ));
  let mut m_v1 = m_raw.clone();
  m_v1[4..6].copy_from_slice(&1_u16.to_le_bytes());
  assert_eq!(
    decode_manifest_with_limits(&m_v1, ManifestLimits::default()),
    Err(FormatErr::UnsupportedVer(1))
  );
  let mut m_bad = m_raw;
  m_bad[14] ^= 0xff;
  assert!(matches!(
    decode_manifest_with_limits(&m_bad, ManifestLimits::default()),
    Err(FormatErr::CorruptCrc { .. })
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
