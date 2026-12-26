use core::mem::size_of;

use anydb_obj_disk::seg_proto::{
  Bf8Header, FRAME_FLAG_HIGH_ENTROPY, ForeignFsKind, FormatGuardError, FrameHeader, FrameMeta,
  SEAL_PROTO_VERSION, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_MAGIC, SUPERBLOCK_SLOT_OFFSETS, SealFooter,
  SealMetaExt, SealSlot, SegProtoErr, SegmentHeader, Superblock, select_superblock_quorum,
  verify_raw_volume_safe_to_format,
};
use anydb_spi_obj::{CodecKind, StreamClass};
use zerocopy::IntoBytes;

#[test]
fn wire_struct_sizes_and_alignment() {
  assert_eq!(size_of::<Superblock>(), 256);
  assert_eq!(size_of::<SegmentHeader>(), 64);
  assert_eq!(size_of::<FrameHeader>(), 32);
  assert_eq!(size_of::<FrameHeader>() % 16, 0);
  assert_eq!(size_of::<SealFooter>(), 64);
  assert_eq!(size_of::<Bf8Header>(), 20);
  assert_eq!(size_of::<SealSlot>(), 16);
  assert!(size_of::<SegProtoErr>() <= 24);
  assert!(size_of::<FormatGuardError>() <= 24);
}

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

  // Native #[icode(default)] forward/backward schema compatibility.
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
    Ok(SealMetaExt {
      tier_id: Some(9),
      dict_id: None,
    })
  );
  let v_next_bytes = icode::encode(&SealMetaExtVNext {
    tier_id: Some(4),
    dict_id: Some(55),
    extra_epoch: Some(777),
  });
  assert_eq!(SealMetaExt::decode(&v_next_bytes), Ok(ext));
  assert_eq!(
    SealMetaExt::decode(&[0x01]),
    Err(SegProtoErr::CorruptExtTlv)
  );

  let mut sf = SealFooter {
    magic: *b"ANYDBSL1",
    version: SEAL_PROTO_VERSION.into(),
    incompat_flags: 0.into(),
    seg_id: 11.into(),
    meta_start: 1024.into(),
    live_count: 5.into(),
    filter_len: 128.into(),
    mph_len: 64.into(),
    entries_len: 80.into(),
    ext_len: (ext_bytes.len() as u32).into(),
    meta_crc32c: 0x1234_5678.into(),
    reserved: 0.into(),
    crc32c: 0.into(),
  };
  let sf_bytes = sf.to_bytes_sealed();
  let sf_dec = SealFooter::decode(&sf_bytes).unwrap();
  assert_eq!(sf_dec.live_count.get(), 5);
  assert_eq!(sf_dec.ext_len.get() as usize, ext_bytes.len());
  let seg_bytes = 1024 + 128 + 64 + 80 + ext_bytes.len() as u64 + 64;
  let (meta_off, meta_len) = sf_dec.validate_bounds(seg_bytes).unwrap();
  assert!(meta_off < seg_bytes && meta_len > 0);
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
