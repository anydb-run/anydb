use anydb_kv_format::{
  BLOCK_HEADER_LEN, BlockBuilder, BlockHandle, COMPRESS_MIN_BYTES, CodecKind, Crc32cHasher,
  DEFAULT_INDEX_INLINE_THRESHOLD, DEFAULT_INDEX_PARTITION_BYTES, DataBlock, EntryKind,
  FILTER_CHUNK_KEYS, FILTER_MAGIC, FOOTER_LEN, FORMAT_VER, FilterKeyDomain, FilterKind,
  FilterPolicy, FormatErr, INDEX_MAGIC, IndexEntry, MANIFEST_MAGIC, MIN_BLOCK_SIZE, Manifest,
  ManifestLimits, SstBuilder, SstFilter, SstFilterBuilder, SstFilterRef, SstFooter, SstIndex,
  SstIndexRef, SstMeta, SstStreamBuilder, crc32c, decode_manifest_with_limits, decode_payload,
  encode_manifest, encode_payload, peek_block_codec, shortest_separator,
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

#[test]
fn crc32c_matches_castagnoli_vector_and_error_size() {
  assert_eq!(crc32c(b"123456789"), 0xe306_9283);
  let mut h = Crc32cHasher::new();
  h.update(b"1234");
  h.update(b"56789");
  assert_eq!(h.finalize(), 0xe306_9283);
}

#[test]
fn compression_threshold_and_saving_boundaries() {
  // The 10% saving threshold is enforced inside the codec: an incompressible 2048-byte
  // buffer saves far less than 10% and must fall back to Raw framing.
  let incompressible = pseudo_random(2048);
  for req in [CodecKind::Lz4Fast, CodecKind::MzstdFrame] {
    let (actual, bytes) = encode_payload(req, &incompressible).unwrap();
    assert_eq!(actual, CodecKind::Raw);
    assert_eq!(bytes.as_ref(), incompressible.as_slice());
  }

  let tiny = vec![b'a'; COMPRESS_MIN_BYTES - 1];
  for req in [CodecKind::Raw, CodecKind::Lz4Fast, CodecKind::MzstdFrame] {
    let (actual, bytes) = encode_payload(req, &tiny).unwrap();
    assert_eq!(actual, CodecKind::Raw);
    assert_eq!(bytes.as_ref(), tiny.as_slice());
  }

  let compressible = vec![b'x'; 2048];
  let (lz4_kind, lz4_bytes) = encode_payload(CodecKind::Lz4Fast, &compressible).unwrap();
  assert_eq!(lz4_kind, CodecKind::Lz4Fast);
  assert_eq!(
    decode_payload(lz4_kind, &lz4_bytes, compressible.len(), 4096)
      .unwrap()
      .as_ref(),
    compressible.as_slice()
  );

  let (zstd_kind, zstd_bytes) = encode_payload(CodecKind::MzstdFrame, &compressible).unwrap();
  assert_eq!(zstd_kind, CodecKind::MzstdFrame);
  assert_eq!(
    decode_payload(zstd_kind, &zstd_bytes, compressible.len(), 4096)
      .unwrap()
      .as_ref(),
    compressible.as_slice()
  );

  let small_zstd = vec![b'z'; COMPRESS_MIN_BYTES];
  let (sk, sb) = encode_payload(CodecKind::MzstdFrame, &small_zstd).unwrap();
  assert_eq!(sk, CodecKind::MzstdFrame);
  assert_eq!(
    decode_payload(sk, &sb, small_zstd.len(), 1024)
      .unwrap()
      .as_ref(),
    small_zstd.as_slice()
  );

  let noise = pseudo_random(4096);
  for req in [CodecKind::Lz4Fast, CodecKind::MzstdFrame] {
    let (actual, bytes) = encode_payload(req, &noise).unwrap();
    assert_eq!(actual, CodecKind::Raw);
    assert_eq!(bytes.as_ref(), noise.as_slice());
  }

  assert!(CodecKind::from_tag(99).is_err());
  assert_eq!(
    decode_payload(
      CodecKind::MzstdSolidSubBlock,
      &compressible,
      compressible.len(),
      4096
    )
    .err(),
    Some(FormatErr::UnsupportedCodec(3))
  );
}

#[test]
fn data_block_all_codecs_and_rejections() {
  for codec in [CodecKind::Raw, CodecKind::Lz4Fast, CodecKind::MzstdFrame] {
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

    // Unknown and solid sub-block codec tag rejection.
    for tag in [3_u8, 7_u8, 99_u8] {
      let mut bad_codec = raw.clone();
      bad_codec[2] = tag;
      patch_block_crc(&mut bad_codec);
      assert_eq!(
        DataBlock::decode(&bad_codec).err(),
        Some(FormatErr::UnsupportedCodec(tag))
      );
      assert_eq!(
        peek_block_codec(&bad_codec).err(),
        Some(FormatErr::UnsupportedCodec(tag))
      );
    }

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
  assert_eq!(blk.codec(), CodecKind::MzstdFrame);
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
      FilterKeyDomain::FullKey,
    )],
    checkpoints: Vec::new(),
    reserved_sst_floor: 0,
    wal_replay_seq: 0,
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
