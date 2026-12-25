use core::mem::size_of;

use anydb_kv_format::{
  BLOCK_HEADER_LEN, BlockBuilder, BlockHandle, COMPRESS_MIN_BYTES, CompressionKind, Crc32cHasher,
  DataBlock, EntryKind, FILTER_CHUNK_KEYS, FILTER_MAGIC, FOOTER_LEN, FORMAT_VER, FilterKind,
  FilterPolicy, FormatErr, INDEX_MAGIC, IndexEntry, MANIFEST_MAGIC, MIN_BLOCK_SIZE, Manifest,
  ManifestLimits, SstBuilder, SstFilter, SstFilterBuilder, SstFilterRef, SstFooter, SstIndex,
  SstIndexRef, SstMeta, SstStreamBuilder, WAL_COMPRESS_THRESHOLD, WAL_MAGIC, WalDecodeLimits,
  WalOp, WalRecord, crc32c, decode_manifest_with_limits, decode_payload, decode_wal_stream,
  decode_wal_stream_with_limits, encode_manifest, encode_payload, encode_wal_batch,
  encode_wal_frame, encode_wal_frame_with, meets_saving_threshold, peek_block_codec,
  peek_wal_frame_codec,
};
use ihash::hash64;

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
  h.update(&buf[0..16]);
  h.update(&buf[20..]);
  let sum = h.finalize();
  buf[16..20].copy_from_slice(&sum.to_le_bytes());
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
  bad_codec[6] = 42;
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
fn eliasfano_flat_index_zero_offset_error_and_limits() {
  let mut entries = Vec::with_capacity(500);
  let mut off = 0_usize;
  for i in 0..500_usize {
    let len = 100 + (i % 73);
    entries.push(IndexEntry {
      first_key: format!("k:{:05}:0", i * 2).into_bytes(),
      last_key: format!("k:{:05}:9", i * 2 + 1).into_bytes(),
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
  assert_eq!(view.len(), 500);
  for (i, e) in entries.iter().enumerate() {
    let got = view.get(i).unwrap();
    assert_eq!(got.handle, e.handle);
    assert_eq!(got.first_key, e.first_key.as_slice());
    assert_eq!(got.last_key, e.last_key.as_slice());
    assert_eq!(view.find_block(&e.first_key).unwrap().handle, e.handle);
  }
  assert!(view.find_block(b"z:99999").is_none());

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
  streamed.extend_from_slice(&tail.filter_bytes);
  streamed.extend_from_slice(&tail.index_bytes);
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
  let entry = idx_ref.find_block(b"row:000333").unwrap();
  let blk = DataBlock::decode(
    &built.bytes[entry.handle.off as usize..entry.handle.off as usize + entry.handle.len as usize],
  )
  .unwrap();
  assert_eq!(blk.codec(), CompressionKind::Mzstd);
  assert_eq!(blk.get(b"row:000333").unwrap().unwrap().0, EntryKind::Put);

  // Manifest v2 bounds, trailing junk, v1 rejection, and corruption.
  let m = Manifest {
    shard_id: 7,
    epoch: 3,
    next_sst_id: 9,
    wal_flushed_seq: 100,
    low_watermark_seq: 40,
    sst_li: vec![SstMeta {
      sst_id: 8,
      level: 2,
      obj_key: String::from("shard/7/sst/8"),
      min_key: b"aaaa".to_vec(),
      max_key: b"zzzz".to_vec(),
      size_byte: built.bytes.len() as u64,
      entry_cnt: 600,
    }],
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
