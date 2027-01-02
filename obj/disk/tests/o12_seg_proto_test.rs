use anydb_obj_disk::seg_proto::{
  FRAME_FLAG_BLOCK_CRC32C, FRAME_FLAG_HIGH_ENTROPY, ForeignFsKind, FormatGuardError, FrameHeader,
  FrameMeta, SEAL_PROTO_VERSION, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_MAGIC, SUPERBLOCK_SLOT_OFFSETS,
  SealFooter, SealMetaExt, SegProtoErr, SegmentHeader, Superblock, select_superblock_quorum,
  verify_raw_volume_safe_to_format,
  wire::{
    FRAME_FLAG_ENCRYPTED, SB_COMPAT_GEO_LOCALITY, SB_INCOMPAT_ENVELOPE_ENC,
    SB_INCOMPAT_MULTI_REGION,
  },
};
use anydb_spi_obj::{CodecKind, StreamClass};
use zerocopy::IntoBytes;

#[test]
fn superblock_four_slot_quorum_and_corruption() {
  let cluster_uuid = [3u8; 16];
  let vol_uuid = [7u8; 16];
  let sb1 = Superblock::new(cluster_uuid, vol_uuid, 1 << 30, 16 << 20, 16_384);
  let mut sb2 = sb1;
  sb2.active_seg_id.set(2);
  sb2.advance_chain();

  let s0 = sb2.to_bytes_for_copy(0);
  let s1 = sb2.to_bytes_for_copy(1);
  let s2 = sb2.to_bytes_for_copy(2);
  let s3 = sb2.to_bytes_for_copy(3);

  let q = select_superblock_quorum([&s0, &s1, &s2, &s3]).unwrap();
  assert_eq!(q.sb.seq.get(), 2);
  assert_eq!(q.sb.active_seg_id.get(), 2);
  assert_eq!(q.sb.cluster_uuid, cluster_uuid);
  assert_eq!(q.sb.parent_checksum, sb1.checksum);
  assert_eq!(q.needs_repair, [false, false, false, false]);

  // Flip 1 bit in slot 3 -> 3/4 quorum still selects seq=2 and flags slot 3 for repair.
  let mut bad_s3 = s3;
  bad_s3[30] ^= 0x01;
  assert_eq!(
    Superblock::decode_slot(&bad_s3, 3),
    Err(SegProtoErr::ChecksumMismatch)
  );
  let q_repair = select_superblock_quorum([&s0, &s1, &s2, &bad_s3]).unwrap();
  assert_eq!(q_repair.sb.seq.get(), 2);
  assert_eq!(q_repair.needs_repair, [false, false, false, true]);

  // Misdirected read returning copy=0 bytes in slot 1 is rejected.
  assert_eq!(
    Superblock::decode_slot(&s0, 1),
    Err(SegProtoErr::InvalidField("copy"))
  );

  // Unknown incompat flags must fail; compat flags mount cleanly.
  assert_eq!(sb1.incompat_flags.get(), 0);
  assert_eq!(sb1.compat_flags.get(), 0);
  for incompat in [1_u32 << 0, 1_u32 << 1, 1_u32 << 3] {
    let mut incompat_sb = sb1;
    incompat_sb.incompat_flags.set(incompat);
    let bad_flags = incompat_sb.to_bytes_for_copy(0);
    assert_eq!(
      Superblock::decode_slot(&bad_flags, 0),
      Err(SegProtoErr::IncompatibleFlags(incompat))
    );
  }
  let mut compat_sb = sb1;
  compat_sb.compat_flags.set(1_u32 << 0);
  compat_sb.reserved[..8].copy_from_slice(&[1, 0, 2, 0, 3, 0, 1, 0]);
  let compat_bytes = compat_sb.to_bytes_for_copy(0);
  let compat_dec = Superblock::decode_slot(&compat_bytes, 0).unwrap();
  assert_eq!(compat_dec.compat_flags.get(), 1_u32 << 0);

  // Truncated buffer rejected.
  assert!(matches!(
    Superblock::decode(&s0[..128]),
    Err(SegProtoErr::Truncated { .. })
  ));
}

#[test]
fn segment_frame_and_seal_ext_roundtrip() {
  let mut sh = SegmentHeader::new(11, 16 << 20, 99, 2, StreamClass::Fresh, 42);
  let sh_bytes = sh.to_bytes_sealed();
  let sh_dec = SegmentHeader::decode(&sh_bytes).unwrap();
  assert_eq!(sh_dec.seg_id.get(), 11);
  assert_eq!(sh_dec.tier_id.get(), 2);
  assert_eq!(sh_dec.dict_id.get(), 42);
  assert_eq!(sh_dec.stream_class, StreamClass::Fresh.tag());

  let key = b"obj/k0001";
  let payload = b"compressed-or-raw-payload";
  let fh = FrameHeader::new(
    FrameMeta {
      key_len: key.len() as u16,
      codec: CodecKind::Lz4Fast,
      stream_class: StreamClass::ColdRepack,
      tier_id: 3,
      dict_id: 77,
      flags: FRAME_FLAG_HIGH_ENTROPY,
      raw_len: 1024,
    },
    key,
    payload,
  );
  let mut fh_dec = FrameHeader::decode(fh.as_bytes()).unwrap();
  assert_eq!(fh_dec.codec_kind(), Ok(CodecKind::Lz4Fast));
  assert_eq!(fh_dec.stream(), Ok(StreamClass::ColdRepack));
  assert_eq!(fh_dec.tier_id.get(), 3);
  assert_eq!(fh_dec.dict_id.get(), 77);
  assert_eq!(fh_dec.verify_record(key, payload), Ok(()));

  // Invalid codec / stream_class wire tags must return explicit errors instead of falling back.
  fh_dec.codec = 0xFE;
  fh_dec.stream_class = 0xFD;
  assert_eq!(fh_dec.codec_kind(), Err(SegProtoErr::InvalidField("codec")));
  assert_eq!(
    fh_dec.stream(),
    Err(SegProtoErr::InvalidField("stream_class"))
  );

  let mut corrupt = payload.to_vec();
  corrupt[0] ^= 0x80;
  assert_eq!(
    fh_dec.verify_record(key, &corrupt),
    Err(SegProtoErr::ChecksumMismatch)
  );
  let mut corrupt_key = *key;
  corrupt_key[0] ^= 0x01;
  assert_eq!(
    fh_dec.verify_record(&corrupt_key, payload),
    Err(SegProtoErr::ChecksumMismatch)
  );

  // Unknown frame flag bits must fail decode cleanly.
  let unknown_flag = 1_u32 << 2;
  let bad_flag_fh = FrameHeader::new(
    FrameMeta {
      key_len: key.len() as u16,
      codec: CodecKind::Raw,
      stream_class: StreamClass::Fresh,
      tier_id: 0,
      dict_id: 0,
      flags: unknown_flag,
      raw_len: payload.len() as u32,
    },
    key,
    payload,
  );
  assert_eq!(
    FrameHeader::decode(bad_flag_fh.as_bytes()),
    Err(SegProtoErr::IncompatibleFlags(unknown_flag))
  );

  let empty_ext = SealMetaExt::default();
  assert!(empty_ext.encode().is_empty());
  assert_eq!(SealMetaExt::decode(&[]), Ok(SealMetaExt::default()));

  let ext = SealMetaExt {
    tier_id: Some(4),
    dict_id: Some(55),
  };
  let ext_bytes = ext.encode();
  assert!(ext_bytes.len() <= 12, "compact ext len {}", ext_bytes.len());
  let ext_dec = SealMetaExt::decode(&ext_bytes).unwrap();
  assert_eq!(ext_dec, ext);

  // Reject truncated legacy payloads (strict decode) while ignoring trailing future columns.
  #[derive(icode::Encode)]
  struct SealMetaExtVPrev {
    tier_id: Option<u16>,
  }
  #[derive(icode::Encode)]
  struct SealMetaExtVNext {
    tier_id: Option<u16>,
    dict_id: Option<u32>,
    extra_epoch: Option<u64>,
  }
  let v_prev_bytes = icode::encode(&SealMetaExtVPrev { tier_id: Some(9) });
  assert_eq!(
    SealMetaExt::decode(&v_prev_bytes),
    Err(SegProtoErr::CorruptExtTlv)
  );
  let v_next_bytes = icode::encode(&SealMetaExtVNext {
    tier_id: Some(4),
    dict_id: Some(55),
    extra_epoch: Some(777),
  });
  assert_eq!(
    SealMetaExt::decode(&v_next_bytes),
    Err(SegProtoErr::CorruptExtTlv)
  );
  assert_eq!(
    SealMetaExt::decode(&[0x01]),
    Err(SegProtoErr::CorruptExtTlv)
  );

  assert_eq!(SEAL_PROTO_VERSION, 4);
  let mut sf = SealFooter {
    magic: *b"ANYDBSL1",
    version: SEAL_PROTO_VERSION.into(),
    incompat_flags: 0.into(),
    seg_id: 11.into(),
    seg_gen: 3.into(),
    meta_start: 1024.into(),
    committed_end: 960.into(),
    live_count: 5.into(),
    ext_len: (ext_bytes.len() as u32).into(),
    meta_crc32c: 0x1234_5678.into(),
    crc32c: 0.into(),
  };
  let sf_bytes = sf.to_bytes_sealed();
  let sf_dec = SealFooter::decode(&sf_bytes).unwrap();
  assert_eq!(sf_dec.seg_gen.get(), 3);
  assert_eq!(sf_dec.committed_end.get(), 960);
  assert_eq!(sf_dec.live_count.get(), 5);
  assert_eq!(sf_dec.ext_len.get() as usize, ext_bytes.len());
  let seg_bytes = 1024 + ext_bytes.len() as u64 + 64;
  let (meta_off, meta_len) = sf_dec.validate_bounds(seg_bytes).unwrap();
  assert!(meta_off < seg_bytes && meta_len == ext_bytes.len());

  let mut sf_v2 = sf;
  sf_v2.version.set(2);
  let sf_v2_bytes = sf_v2.to_bytes_sealed();
  assert_eq!(
    SealFooter::decode(&sf_v2_bytes),
    Err(SegProtoErr::UnsupportedVersion(2))
  );
}

#[test]
fn raw_format_guard_blocks_all_foreign_and_dirty_disks() {
  let zeroed = vec![0u8; SUPERBLOCK_GUARD_SIZE];
  assert_eq!(verify_raw_volume_safe_to_format(&zeroed), Ok(()));

  assert!(matches!(
    verify_raw_volume_safe_to_format(&zeroed[..4096]),
    Err(FormatGuardError::BufferTooSmall { .. })
  ));

  // Existing AnyDB superblock at all 4 slots.
  for slot in SUPERBLOCK_SLOT_OFFSETS {
    let mut buf = zeroed.clone();
    buf[slot as usize..slot as usize + 8].copy_from_slice(&SUPERBLOCK_MAGIC);
    assert_eq!(
      verify_raw_volume_safe_to_format(&buf),
      Err(FormatGuardError::ExistingAnyDbSuperblock { slot_offset: slot })
    );
  }

  type FsCase<'a> = (ForeignFsKind, usize, &'a [u8]);
  let cases: &[FsCase<'_>] = &[
    (ForeignFsKind::Xfs, 0, b"XFSB"),
    (ForeignFsKind::Luks, 0, b"LUKS\xba\xbe"),
    (ForeignFsKind::Ntfs, 3, b"NTFS    "),
    (ForeignFsKind::Apfs, 32, b"NXSB"),
    (ForeignFsKind::Gpt, 512, b"EFI PART"),
    (ForeignFsKind::Lvm2Pv, 512, b"LABELONE"),
    (ForeignFsKind::Ext, 0x438, &[0x53, 0xEF]),
    (ForeignFsKind::Btrfs, 0x10040, b"_BHRfS_M"),
    (ForeignFsKind::Mbr, 510, &[0x55, 0xAA]),
  ];
  for &(kind, off, sig) in cases {
    let mut buf = zeroed.clone();
    buf[off..off + sig.len()].copy_from_slice(sig);
    assert_eq!(
      verify_raw_volume_safe_to_format(&buf),
      Err(FormatGuardError::ForeignSignature {
        kind,
        offset: off as u64,
      })
    );
  }

  // Residual single non-zero byte at arbitrary offset.
  let mut dirty = zeroed;
  dirty[199_999] = 0x42;
  assert_eq!(
    verify_raw_volume_safe_to_format(&dirty),
    Err(FormatGuardError::NonZeroResidualData {
      first_nonzero_offset: 199_999,
    })
  );
}

#[test]
fn g00_reserved_flags_are_disjoint_and_wire_compatible() {
  assert_eq!(SB_INCOMPAT_ENVELOPE_ENC, 1_u32 << 0);
  assert_eq!(SB_INCOMPAT_MULTI_REGION, 1_u32 << 1);
  assert_eq!(SB_COMPAT_GEO_LOCALITY, 1_u32 << 0);
  assert_eq!(FRAME_FLAG_ENCRYPTED, 1_u32 << 2);

  let sb_incompat_union = SB_INCOMPAT_ENVELOPE_ENC | SB_INCOMPAT_MULTI_REGION;
  assert_eq!(sb_incompat_union.count_ones(), 2);
  assert_ne!(SB_COMPAT_GEO_LOCALITY, 0);

  let frame_flag_union = FRAME_FLAG_HIGH_ENTROPY | FRAME_FLAG_ENCRYPTED | FRAME_FLAG_BLOCK_CRC32C;
  assert_eq!(frame_flag_union.count_ones(), 3);

  let sb = Superblock::new([1u8; 16], [2u8; 16], 1 << 30, 16 << 20, 16_384);
  assert_eq!(sb.incompat_flags.get(), 0);
  assert_eq!(sb.compat_flags.get(), 0);
  for incompat in [SB_INCOMPAT_ENVELOPE_ENC, SB_INCOMPAT_MULTI_REGION] {
    let mut flagged = sb;
    flagged.incompat_flags.set(incompat);
    let bytes = flagged.to_bytes_for_copy(0);
    assert_eq!(
      Superblock::decode_slot(&bytes, 0),
      Err(SegProtoErr::IncompatibleFlags(incompat))
    );
  }
  let mut geo_sb = sb;
  geo_sb.compat_flags.set(SB_COMPAT_GEO_LOCALITY);
  geo_sb.reserved[..8].copy_from_slice(&[10, 0, 20, 0, 30, 0, 1, 0]);
  let geo_bytes = geo_sb.to_bytes_for_copy(0);
  let geo_dec = Superblock::decode_slot(&geo_bytes, 0).unwrap();
  assert_eq!(geo_dec.compat_flags.get(), SB_COMPAT_GEO_LOCALITY);
  assert_eq!(&geo_dec.reserved[..8], &[10, 0, 20, 0, 30, 0, 1, 0]);

  let key = b"g00/obj/key";
  let payload = b"frame-payload";
  let enc_fh = FrameHeader::new(
    FrameMeta {
      key_len: key.len() as u16,
      codec: CodecKind::Raw,
      stream_class: StreamClass::Fresh,
      tier_id: 0,
      dict_id: 0,
      flags: FRAME_FLAG_ENCRYPTED,
      raw_len: payload.len() as u32,
    },
    key,
    payload,
  );
  assert_eq!(
    FrameHeader::decode(enc_fh.as_bytes()),
    Err(SegProtoErr::IncompatibleFlags(FRAME_FLAG_ENCRYPTED))
  );

  let phase1_fh = FrameHeader::new(
    FrameMeta {
      key_len: key.len() as u16,
      codec: CodecKind::Raw,
      stream_class: StreamClass::Fresh,
      tier_id: 0,
      dict_id: 0,
      flags: FRAME_FLAG_HIGH_ENTROPY | FRAME_FLAG_BLOCK_CRC32C,
      raw_len: payload.len() as u32,
    },
    key,
    payload,
  );
  let dec_fh = FrameHeader::decode(phase1_fh.as_bytes()).unwrap();
  assert_eq!(
    dec_fh.flags.get(),
    FRAME_FLAG_HIGH_ENTROPY | FRAME_FLAG_BLOCK_CRC32C
  );

  // FD2_11: non-zero enc_alg or reserved bytes when compat_flags == 0 must fail cleanly.
  let mut bad_enc_sb = sb;
  bad_enc_sb.enc_alg = 1;
  let bad_enc_bytes = bad_enc_sb.to_bytes_for_copy(0);
  assert_eq!(
    Superblock::decode_slot(&bad_enc_bytes, 0),
    Err(SegProtoErr::IncompatibleFlags(SB_INCOMPAT_ENVELOPE_ENC))
  );

  let mut bad_rsv_sb = sb;
  bad_rsv_sb.reserved[0] = 0xAA;
  let bad_rsv_bytes = bad_rsv_sb.to_bytes_for_copy(0);
  assert_eq!(
    Superblock::decode_slot(&bad_rsv_bytes, 0),
    Err(SegProtoErr::InvalidField("reserved"))
  );

  // GV9_28: non-zero region_scope must fail closed until multi-region semantics are implemented.
  for scope in [1_u8, 2, u8::MAX] {
    let mut region_sb = sb;
    region_sb.region_scope = scope;
    let region_bytes = region_sb.to_bytes_for_copy(0);
    assert_eq!(
      Superblock::decode_slot(&region_bytes, 0),
      Err(SegProtoErr::IncompatibleFlags(SB_INCOMPAT_MULTI_REGION))
    );
  }

  let mut seg_hdr = SegmentHeader::new(7, 64 * 1024, 1, 0, StreamClass::Fresh, 0);
  seg_hdr.enc_alg = 1;
  let seg_bytes = seg_hdr.to_bytes_sealed();
  assert_eq!(
    SegmentHeader::decode(&seg_bytes),
    Err(SegProtoErr::IncompatibleFlags(SB_INCOMPAT_ENVELOPE_ENC))
  );

  // Reject non-zero region_id or geo_zone_hash when single-region / compat_flags == 0.
  let mut bad_region_id_sb = sb;
  bad_region_id_sb.region_id.set(7);
  let bad_region_id_bytes = bad_region_id_sb.to_bytes_for_copy(0);
  assert_eq!(
    Superblock::decode_slot(&bad_region_id_bytes, 0),
    Err(SegProtoErr::IncompatibleFlags(SB_INCOMPAT_MULTI_REGION))
  );

  let mut bad_geo_sb = sb;
  bad_geo_sb.geo_zone_hash.set(0x1234);
  let bad_geo_bytes = bad_geo_sb.to_bytes_for_copy(0);
  assert_eq!(
    Superblock::decode_slot(&bad_geo_bytes, 0),
    Err(SegProtoErr::IncompatibleFlags(SB_INCOMPAT_MULTI_REGION))
  );

  // Reject unknown stream_class tag in SegmentHeader.
  let mut bad_stream_seg = SegmentHeader::new(8, 64 * 1024, 1, 0, StreamClass::Fresh, 0);
  bad_stream_seg.stream_class = 0xFE;
  let bad_stream_bytes = bad_stream_seg.to_bytes_sealed();
  assert_eq!(
    SegmentHeader::decode(&bad_stream_bytes),
    Err(SegProtoErr::InvalidField("stream_class"))
  );

  // Reject SealFooter whose committed_end overlaps meta_start.
  let overlap_sf = SealFooter {
    magic: *b"ANYDBSL1",
    version: SEAL_PROTO_VERSION.into(),
    incompat_flags: 0.into(),
    seg_id: 11.into(),
    seg_gen: 1.into(),
    meta_start: 1024.into(),
    committed_end: 1025.into(),
    live_count: 1.into(),
    ext_len: 0.into(),
    meta_crc32c: 0.into(),
    crc32c: 0.into(),
  };
  assert_eq!(
    overlap_sf.validate_bounds(1024 + 64),
    Err(SegProtoErr::InvalidField("committed_end"))
  );
}
