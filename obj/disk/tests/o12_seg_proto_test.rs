use core::mem::size_of;

use anydb_obj_disk::seg_proto::{
  FRAME_FLAG_HIGH_ENTROPY, ForeignFsKind, FormatGuardError, FrameHeader, FrameMeta,
  SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_MAGIC, SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET,
  SealFooter, SealMetaExt, SegProtoErr, SegmentHeader, Superblock, select_newest_superblock,
  verify_raw_volume_safe_to_format,
};
use anydb_spi_obj::{CodecKind, StreamClass};
use zerocopy::IntoBytes;

#[test]
fn wire_struct_sizes_and_alignment() {
  assert_eq!(size_of::<Superblock>(), 128);
  assert_eq!(size_of::<SegmentHeader>(), 64);
  assert_eq!(size_of::<FrameHeader>(), 48);
  assert_eq!(size_of::<FrameHeader>() % 16, 0);
  assert_eq!(size_of::<SealFooter>(), 64);
  assert!(size_of::<SegProtoErr>() <= 24);
  assert!(size_of::<FormatGuardError>() <= 24);
}

#[test]
fn superblock_dual_slot_alternation_and_corruption() {
  let mut sba = Superblock::new([7u8; 16], 1 << 30, 16 << 20, 16_384);
  sba.seq.set(5);
  let bytes_a = sba.to_bytes_sealed();

  let mut sbb = sba;
  sbb.seq.set(6);
  sbb.active_seg_id.set(2);
  let bytes_b = sbb.to_bytes_sealed();

  let (winner, next_off) = select_newest_superblock(&bytes_a, &bytes_b).unwrap();
  assert_eq!(winner.seq.get(), 6);
  assert_eq!(winner.active_seg_id.get(), 2);
  assert_eq!(next_off, SUPERBLOCK_SLOT_A_OFFSET);

  // Flip 1 bit in newer slot B -> falls back to slot A.
  let mut bad_b = bytes_b;
  bad_b[30] ^= 0x01;
  assert_eq!(
    Superblock::decode(&bad_b),
    Err(SegProtoErr::ChecksumMismatch)
  );
  let (fallback, next_after_a) = select_newest_superblock(&bytes_a, &bad_b).unwrap();
  assert_eq!(fallback.seq.get(), 5);
  assert_eq!(next_after_a, SUPERBLOCK_SLOT_B_OFFSET);

  // Unknown incompat flag must fail.
  let mut incompat_sb = sba;
  incompat_sb.incompat_flags.set(1 << 3);
  let bad_flags = incompat_sb.to_bytes_sealed();
  assert_eq!(
    Superblock::decode(&bad_flags),
    Err(SegProtoErr::IncompatibleFlags(1 << 3))
  );

  // Truncated buffer rejected.
  assert!(matches!(
    Superblock::decode(&bytes_a[..64]),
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

  let payload = b"compressed-or-raw-payload";
  let fh = FrameHeader::new(
    FrameMeta {
      key_len: 9,
      codec: CodecKind::Lz4Fast,
      stream_class: StreamClass::ColdRepack,
      tier_id: 3,
      dict_id: 77,
      flags: FRAME_FLAG_HIGH_ENTROPY,
      seq: 123,
      raw_len: 1024,
    },
    payload,
  );
  let fh_dec = FrameHeader::decode(fh.as_bytes()).unwrap();
  assert_eq!(fh_dec.codec_kind(), CodecKind::Lz4Fast);
  assert_eq!(fh_dec.stream(), StreamClass::ColdRepack);
  assert_eq!(fh_dec.tier_id.get(), 3);
  assert_eq!(fh_dec.dict_id.get(), 77);
  assert!(fh_dec.verify_payload(payload).is_ok());

  let mut corrupt = payload.to_vec();
  corrupt[0] ^= 0x80;
  assert_eq!(
    fh_dec.verify_payload(&corrupt),
    Err(SegProtoErr::ChecksumMismatch)
  );

  let ext = SealMetaExt {
    tier_id: Some(4),
    dict_id: Some(55),
    unknown_tlvs: vec![(999, vec![1, 2, 3, 4])],
  };
  let ext_bytes = ext.encode();
  let ext_dec = SealMetaExt::decode(&ext_bytes).unwrap();
  assert_eq!(ext_dec, ext);

  let mut sf = SealFooter {
    magic: *b"ANYDBSL1",
    version: 1.into(),
    seg_id: 11.into(),
    live_count: 5.into(),
    filter_offset: 1024.into(),
    filter_len: 128.into(),
    mph_offset: 1152.into(),
    mph_len: 64.into(),
    entries_offset: 1216.into(),
    entries_len: 256.into(),
    ext_offset: 1472.into(),
    ext_len: (ext_bytes.len() as u32).into(),
    incompat_flags: 0.into(),
    crc32c: 0.into(),
  };
  let sf_bytes = sf.to_bytes_sealed();
  let sf_dec = SealFooter::decode(&sf_bytes).unwrap();
  assert_eq!(sf_dec.live_count.get(), 5);
  assert_eq!(sf_dec.ext_len.get() as usize, ext_bytes.len());
}

#[test]
fn raw_format_guard_blocks_all_foreign_and_dirty_disks() {
  let zeroed = vec![0u8; SUPERBLOCK_GUARD_SIZE];
  assert!(verify_raw_volume_safe_to_format(&zeroed).is_ok());

  assert!(matches!(
    verify_raw_volume_safe_to_format(&zeroed[..4096]),
    Err(FormatGuardError::BufferTooSmall { .. })
  ));

  // Existing AnyDB superblock at Slot A and Slot B.
  for slot in [SUPERBLOCK_SLOT_A_OFFSET, SUPERBLOCK_SLOT_B_OFFSET] {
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
