//! Acceptance tests for DF1_22 + FD2_31: unified 24B AnyFrame v1 ACMP envelope, named
//! `icode` wire structs with strict `decode_exact`, unknown incompat-bit rejection, and
//! detailed error diagnostics.

use core::error::Error;

use anydb_kv_compact_spi::{
  ANYFRAME_HDR_LEN, AcmpCorruptKind, COMPACTIONS_MAGIC, COMPACTIONS_VER, CheckpointWire,
  CompactionRange, CompactionsBodyWire, CompactionsRecord, FrameError, HEADER_LEN,
  INCOMPAT_CANONICAL_STRICT, INCOMPAT_COMPRESSED, INCOMPAT_DETACHED_PAYLOAD, INCOMPAT_ENCRYPTED,
  INCOMPAT_HAS_EXT_HDR, INCOMPAT_HAS_TLV_TAIL, INCOMPAT_KNOWN_MASK, JobExtMeta, JobExtWire,
  JobTierSpec, JobWire, KeyRangeWire, LevelSstWire, OutputSstStatsMeta, OutputSstStatsWire,
  SubcompactionCheckpoint, TierSpecWire, decode_anyframe, decode_record, decode_record_detailed,
  encode_record,
};
use anydb_kv_format::{CodecKind, FilterKeyDomain};
use anydb_spi_compact::{
  CompactErr, CompactState, CompactionJob, CompactionJobState, CompactionManifestFence,
  GcWatermark, SstId,
};
use anydb_spi_type::{Epoch, JobId, ShardId};
use crc32c_simd::crc32c;
use icode::Encode;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn wrap_acmp_frame(body: &[u8]) -> Vec<u8> {
  wrap_acmp_frame_with(
    COMPACTIONS_MAGIC,
    COMPACTIONS_VER,
    INCOMPAT_CANONICAL_STRICT,
    body,
  )
}

fn wrap_acmp_frame_with(magic: [u8; 4], ver: u16, incompat_flags: u16, body: &[u8]) -> Vec<u8> {
  let mut hdr = [0_u8; ANYFRAME_HDR_LEN];
  hdr[0..4].copy_from_slice(&magic);
  hdr[4..6].copy_from_slice(&ver.to_le_bytes());
  hdr[10..12].copy_from_slice(&incompat_flags.to_le_bytes());
  hdr[12..16].copy_from_slice(&(body.len() as u32).to_le_bytes());
  hdr[16..20].copy_from_slice(&crc32c(body).to_le_bytes());
  let hdr_crc = crc32c(&hdr[..20]);
  hdr[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
  let mut out = Vec::with_capacity(ANYFRAME_HDR_LEN + body.len());
  out.extend_from_slice(&hdr);
  out.extend_from_slice(body);
  out
}

const _: () = assert!(HEADER_LEN == 24);

#[test]
fn df1_22_anyframe_v1_header_and_full_record_roundtrip() -> TestResult {
  let job_id = JobId::new(9).ok_or("invalid job id")?;
  let mut key_start = b"k0".to_vec();
  key_start.resize(key_start.len() + 13, 0);
  let mut key_end = b"k9".to_vec();
  key_end.resize(key_end.len() + 13, 0);
  let rec = CompactionsRecord {
    state: CompactState {
      version: 12,
      epoch: Epoch(4),
      manifest_fence: CompactionManifestFence {
        compactor_epoch: Epoch(4),
        manifest_ver: 99,
        min_l0_ulid_ms: 123_456,
      },
      next_job_id: 10,
      job_li: vec![CompactionJob {
        id: job_id,
        shard: ShardId::new(2),
        input_sst_li: vec![SstId(11), SstId(12), SstId(13)],
        output_sst_li: vec![SstId(21), SstId(22)],
        target_level: 2,
        state: CompactionJobState::Running,
        worker_id: Some("worker-a".into()),
        epoch: Epoch(4),
        manifest_ver: 99,
        published_manifest_ver: Some(100),
        heartbeat_ms: 7_000,
        err_msg: Some("retry-note".into()),
      }],
      watermark: GcWatermark {
        min_wal_seq: 55,
        min_manifest_ver: 88,
      },
    },
    protected_sst_li: vec![SstId(1), SstId(2), SstId(3)],
    next_sst_id: 30,
    next_group_id: 5,
    job_ext_li: vec![JobExtMeta {
      job_id,
      group_id: Some(4),
      part_idx: 1,
      part_cnt: 3,
      key_range: CompactionRange {
        start_key: Some(key_start),
        end_key: Some(key_end),
      },
      tier_spec: Some(JobTierSpec::for_level(2).with_key_domain(FilterKeyDomain::UserKeyPrefix)),
      max_output_bytes: 8 * 1024 * 1024,
      can_drop_tombstones: true,
      input_level_li: vec![(0, SstId(11)), (1, SstId(12)), (1, SstId(13))],
      mvcc_gc: Some((Epoch(4), 500)),
      checkpoint: Some(SubcompactionCheckpoint {
        resume_after_key: Some(b"k4".to_vec()),
        flushed_output_sst_li: vec![SstId(21)],
        processed_entry_cnt: 4096,
        flushed_byte: 512 * 1024,
      }),
    }],
    output_stats_li: vec![OutputSstStatsMeta {
      sst_id: SstId(21),
      entry_cnt: 4096,
      tombstone_cnt: 128,
      mvcc_tombstone_cnt: 64,
    }],
  };

  let raw = encode_record(&rec)?;
  assert_eq!(&raw[0..4], &COMPACTIONS_MAGIC);
  assert_eq!(u16::from_le_bytes([raw[4], raw[5]]), COMPACTIONS_VER);
  assert_eq!(
    u16::from_le_bytes([raw[10], raw[11]]),
    INCOMPAT_CANONICAL_STRICT
  );
  assert_eq!(
    u32::from_le_bytes(raw[12..16].try_into()?),
    u32::try_from(raw.len() - HEADER_LEN)?
  );
  assert_eq!(
    u32::from_le_bytes(raw[16..20].try_into()?),
    crc32c(&raw[HEADER_LEN..])
  );
  assert_eq!(
    u32::from_le_bytes(raw[20..24].try_into()?),
    crc32c(&raw[..20])
  );

  let decoded = decode_record_detailed(&raw).map_err(|e| e.to_string())?;
  assert_eq!(decoded, rec);
  assert_eq!(decoded.job_ext_li[0].mvcc_safe_point(Epoch(4)), Some(500));
  assert_eq!(decoded.job_ext_li[0].mvcc_safe_point(Epoch(5)), None);
  let legacy = wrap_acmp_frame_with(
    COMPACTIONS_MAGIC,
    COMPACTIONS_VER - 1,
    INCOMPAT_CANONICAL_STRICT,
    &raw[HEADER_LEN..],
  );
  assert_eq!(
    decode_record_detailed(&legacy),
    Err(AcmpCorruptKind::UnsupportedVersion {
      expected: COMPACTIONS_VER,
      actual: COMPACTIONS_VER - 1,
    })
  );
  assert!(matches!(
    decode_record(&legacy),
    Err(CompactErr::CorruptFormat)
  ));
  Ok(())
}

#[test]
fn df1_22_gv7_70_rejects_truncated_wire_schemas_without_default_fallback() -> TestResult {
  #[derive(Encode)]
  struct KeyRangeWirePrev {
    start_key: Option<Vec<u8>>,
  }
  #[derive(Encode)]
  struct TierSpecWirePrev {
    block_size_byte: u32,
    compression: u8,
    filter: u8,
    filter_param: u8,
    range_digest_max_len: u8,
    small_sst_omit_filter: bool,
  }
  #[derive(Encode)]
  struct CheckpointWirePrev {
    resume_after_key: Option<Vec<u8>>,
    flushed_output_sst_li: Vec<u64>,
    processed_entry_cnt: u64,
  }
  #[derive(Encode)]
  struct JobExtWirePrev {
    job_id: u64,
    group_id: Option<u64>,
    part_idx: u32,
    part_cnt: u32,
    key_range: KeyRangeWirePrev,
    tier_spec: Option<TierSpecWirePrev>,
    max_output_bytes: u64,
    can_drop_tombstones: bool,
    input_level_li: Vec<LevelSstWire>,
  }
  #[derive(Encode)]
  struct JobWirePrev {
    id: u64,
    shard: u64,
    target_level: u8,
    state: u8,
    input_sst_li: Vec<u64>,
    output_sst_li: Vec<u64>,
    worker_id: Option<String>,
    epoch: u64,
    manifest_ver: u64,
    published_manifest_ver: Option<u64>,
    heartbeat_ms: u64,
  }
  #[derive(Encode)]
  struct BodyWirePrev {
    compactor_epoch: u64,
    manifest_ver: u64,
    min_l0_ulid_ms: u64,
    version: u64,
    next_job_id: u64,
    next_sst_id: u64,
    next_group_id: u64,
    min_wal_seq: u64,
    min_manifest_ver: u64,
    protected_sst_li: Vec<u64>,
    jobs: Vec<JobWirePrev>,
  }

  let prev_body = BodyWirePrev {
    compactor_epoch: 1,
    manifest_ver: 22,
    min_l0_ulid_ms: 0,
    version: 3,
    next_job_id: 2,
    next_sst_id: 9,
    next_group_id: 4,
    min_wal_seq: 11,
    min_manifest_ver: 22,
    protected_sst_li: vec![7],
    jobs: vec![JobWirePrev {
      id: 1,
      shard: 0,
      target_level: 1,
      state: CompactionJobState::Submitted as u8,
      input_sst_li: vec![7],
      output_sst_li: Vec::new(),
      worker_id: None,
      epoch: 1,
      manifest_ver: 22,
      published_manifest_ver: None,
      heartbeat_ms: 0,
    }],
  };
  let prev_frame = wrap_acmp_frame(&icode::encode(&prev_body));
  assert_eq!(
    decode_record_detailed(&prev_frame),
    Err(AcmpCorruptKind::PayloadDecode),
    "truncated CompactionsBodyWire missing tail fields must fail decode"
  );

  let prev_range = KeyRangeWirePrev {
    start_key: Some(b"a".to_vec()),
  };
  assert!(icode::decode_exact::<KeyRangeWire>(&icode::encode(&prev_range)).is_err());

  let prev_tier = TierSpecWirePrev {
    block_size_byte: 16 * 1024,
    compression: CodecKind::Lz4Fast.tag(),
    filter: 2,
    filter_param: 10,
    range_digest_max_len: 16,
    small_sst_omit_filter: false,
  };
  assert!(icode::decode_exact::<TierSpecWire>(&icode::encode(&prev_tier)).is_err());

  let prev_ext = JobExtWirePrev {
    job_id: 1,
    group_id: Some(2),
    part_idx: 0,
    part_cnt: 2,
    key_range: KeyRangeWirePrev {
      start_key: Some(b"a".to_vec()),
    },
    tier_spec: Some(prev_tier),
    max_output_bytes: 1024,
    can_drop_tombstones: false,
    input_level_li: vec![LevelSstWire {
      level: 0,
      sst_id: 7,
    }],
  };
  assert!(icode::decode_exact::<JobExtWire>(&icode::encode(&prev_ext)).is_err());

  let prev_ckpt = CheckpointWirePrev {
    resume_after_key: Some(b"m".to_vec()),
    flushed_output_sst_li: vec![15],
    processed_entry_cnt: 99,
  };
  assert!(icode::decode_exact::<CheckpointWire>(&icode::encode(&prev_ckpt)).is_err());

  let prev_job = JobWirePrev {
    id: 1,
    shard: 0,
    target_level: 1,
    state: CompactionJobState::Submitted as u8,
    input_sst_li: vec![7],
    output_sst_li: Vec::new(),
    worker_id: None,
    epoch: 1,
    manifest_ver: 22,
    published_manifest_ver: None,
    heartbeat_ms: 0,
  };
  assert!(icode::decode_exact::<JobWire>(&icode::encode(&prev_job)).is_err());

  let full_body = CompactionsBodyWire {
    compactor_epoch: 2,
    manifest_ver: 50,
    min_l0_ulid_ms: 700,
    version: 8,
    next_job_id: 5,
    next_sst_id: 20,
    next_group_id: 3,
    min_wal_seq: 1,
    min_manifest_ver: 2,
    protected_sst_li: vec![10],
    jobs: Vec::new(),
    job_ext_li: vec![JobExtWire {
      job_id: 4,
      group_id: None,
      part_idx: 0,
      part_cnt: 1,
      key_range: KeyRangeWire {
        start_key: Some([b"b".as_slice(), &[0_u8; 13]].concat()),
        end_key: Some([b"z".as_slice(), &[0_u8; 13]].concat()),
      },
      tier_spec: Some(TierSpecWire {
        block_size_byte: 16 * 1024,
        compression: CodecKind::Lz4Fast.tag(),
        filter: 2,
        filter_param: 10,
        range_digest_max_len: 16,
        small_sst_omit_filter: false,
        key_domain: 1,
      }),
      max_output_bytes: 0,
      can_drop_tombstones: true,
      input_level_li: Vec::new(),
      checkpoint: None,
      mvcc_gc: None,
    }],
    output_stats_li: vec![OutputSstStatsWire {
      sst_id: 9,
      entry_cnt: 12,
      tombstone_cnt: 3,
      mvcc_tombstone_cnt: 2,
    }],
    epoch_pending: false,
  };
  let body_bytes = icode::encode(&full_body);
  let full_frame = wrap_acmp_frame(&body_bytes);
  let dec = decode_record_detailed(&full_frame).map_err(|e| e.to_string())?;
  assert_eq!(dec.state.version, 8);
  assert_eq!(dec.job_ext_li.len(), 1);
  assert_eq!(
    dec.job_ext_li[0].job_id,
    JobId::new(4).ok_or("invalid job id")?
  );
  assert!(dec.job_ext_li[0].can_drop_tombstones);
  assert_eq!(dec.output_stats_li.len(), 1);

  // Unknown incompat bit must be rejected strictly.
  let unknown_incompat = wrap_acmp_frame_with(
    COMPACTIONS_MAGIC,
    COMPACTIONS_VER,
    INCOMPAT_CANONICAL_STRICT | (1 << 15),
    &body_bytes,
  );
  assert_eq!(
    decode_record_detailed(&unknown_incompat),
    Err(AcmpCorruptKind::InvalidFrame)
  );

  // Extra trailing bytes beyond payload_len must be rejected.
  let mut trailing = full_frame.clone();
  trailing.push(0xAA);
  assert_eq!(
    decode_record_detailed(&trailing),
    Err(AcmpCorruptKind::InvalidFrame)
  );

  // Extra trailing bytes inside AnyFrame payload must be rejected by decode_exact.
  let mut extra_body = body_bytes.clone();
  extra_body.extend_from_slice(&[0x00, 0x01]);
  let extra_frame = wrap_acmp_frame(&extra_body);
  assert_eq!(
    decode_record_detailed(&extra_frame),
    Err(AcmpCorruptKind::PayloadDecode)
  );

  let mut reserved_body = full_body;
  reserved_body.epoch_pending = true;
  let reserved = wrap_acmp_frame(&icode::encode(&reserved_body));
  assert_eq!(
    decode_record_detailed(&reserved),
    Err(AcmpCorruptKind::EpochTransition(Epoch(2))),
  );
  Ok(())
}

#[test]
fn df1_22_detailed_rejection_diagnostics() -> TestResult {
  assert_eq!(
    decode_record_detailed(b"short"),
    Err(AcmpCorruptKind::TruncatedHeader {
      need: HEADER_LEN,
      got: 5,
    })
  );

  let valid = encode_record(&CompactionsRecord::default())?;
  let bad_magic = wrap_acmp_frame_with(
    *b"NOPE",
    COMPACTIONS_VER,
    INCOMPAT_CANONICAL_STRICT,
    &valid[HEADER_LEN..],
  );
  assert_eq!(
    decode_record_detailed(&bad_magic),
    Err(AcmpCorruptKind::InvalidMagic)
  );

  let mut bad_hdr_crc = valid.clone();
  bad_hdr_crc[8] ^= 0x40;
  assert!(matches!(
    decode_record_detailed(&bad_hdr_crc),
    Err(AcmpCorruptKind::ChecksumMismatch { .. })
  ));
  assert!(matches!(
    decode_record(&bad_hdr_crc),
    Err(CompactErr::CorruptFormat)
  ));

  let mut bad_body_crc = valid.clone();
  let last = bad_body_crc.len() - 1;
  bad_body_crc[last] ^= 0x01;
  assert!(matches!(
    decode_record_detailed(&bad_body_crc),
    Err(AcmpCorruptKind::ChecksumMismatch { .. })
  ));

  let wrong_ver = wrap_acmp_frame_with(
    COMPACTIONS_MAGIC,
    COMPACTIONS_VER + 1,
    INCOMPAT_CANONICAL_STRICT,
    &valid[HEADER_LEN..],
  );
  assert_eq!(
    decode_record_detailed(&wrong_ver),
    Err(AcmpCorruptKind::UnsupportedVersion {
      expected: COMPACTIONS_VER,
      actual: COMPACTIONS_VER + 1,
    })
  );
  assert!(matches!(
    decode_record(&wrong_ver),
    Err(CompactErr::CorruptFormat)
  ));

  let corrupt_body = wrap_acmp_frame(&[0xFF, 0xFF]);
  assert_eq!(
    decode_record_detailed(&corrupt_body),
    Err(AcmpCorruptKind::PayloadDecode)
  );

  let bad_job = CompactionsBodyWire {
    jobs: vec![JobWire {
      id: 0,
      ..JobWire::default()
    }],
    ..CompactionsBodyWire::default()
  };
  let bad_job_frame = wrap_acmp_frame(&icode::encode(&bad_job));
  assert_eq!(
    decode_record_detailed(&bad_job_frame),
    Err(AcmpCorruptKind::InvalidJobId)
  );
  assert!(matches!(
    decode_record(&bad_job_frame),
    Err(CompactErr::InvalidInput(_))
  ));

  let bad_range = CompactionsBodyWire {
    job_ext_li: vec![JobExtWire {
      job_id: 1,
      key_range: KeyRangeWire {
        start_key: Some(b"z".to_vec()),
        end_key: Some(b"a".to_vec()),
      },
      ..JobExtWire::default()
    }],
    ..CompactionsBodyWire::default()
  };
  let bad_range_frame = wrap_acmp_frame(&icode::encode(&bad_range));
  assert_eq!(
    decode_record_detailed(&bad_range_frame),
    Err(AcmpCorruptKind::InvalidKeyRange)
  );
  assert!(matches!(
    decode_record(&bad_range_frame),
    Err(CompactErr::InvalidInput(_))
  ));

  let bad_stats = CompactionsBodyWire {
    output_stats_li: vec![OutputSstStatsWire {
      sst_id: 1,
      entry_cnt: 5,
      tombstone_cnt: 6,
      mvcc_tombstone_cnt: 0,
    }],
    ..CompactionsBodyWire::default()
  };
  let bad_stats_frame = wrap_acmp_frame(&icode::encode(&bad_stats));
  assert_eq!(
    decode_record_detailed(&bad_stats_frame),
    Err(AcmpCorruptKind::InvalidOutputStats)
  );

  // Even when caller allows INCOMPAT_KNOWN_MASK, compressed/encrypted/ext/tlv/detached
  // incompat bits with zero algorithm nibbles must be rejected, and missing
  // INCOMPAT_CANONICAL_STRICT must also fail closed.
  let missing_strict =
    wrap_acmp_frame_with(COMPACTIONS_MAGIC, COMPACTIONS_VER, 0, &valid[HEADER_LEN..]);
  assert_eq!(
    decode_anyframe(
      &missing_strict,
      COMPACTIONS_MAGIC,
      COMPACTIONS_VER,
      INCOMPAT_CANONICAL_STRICT,
      1024 * 1024,
    ),
    Err(FrameError::InvalidHeader)
  );
  assert_eq!(
    decode_record_detailed(&missing_strict),
    Err(AcmpCorruptKind::InvalidFrame)
  );

  for (flag, expected_err) in [
    (INCOMPAT_COMPRESSED, FrameError::InvalidHeader),
    (INCOMPAT_ENCRYPTED, FrameError::InvalidHeader),
    (INCOMPAT_HAS_EXT_HDR, FrameError::InvalidHeader),
    (INCOMPAT_HAS_TLV_TAIL, FrameError::InvalidHeader),
    (INCOMPAT_DETACHED_PAYLOAD, FrameError::DetachedPayload),
  ] {
    let forged = wrap_acmp_frame_with(
      COMPACTIONS_MAGIC,
      COMPACTIONS_VER,
      INCOMPAT_CANONICAL_STRICT | flag,
      &valid[HEADER_LEN..],
    );
    assert_eq!(
      decode_anyframe(
        &forged,
        COMPACTIONS_MAGIC,
        COMPACTIONS_VER,
        INCOMPAT_KNOWN_MASK,
        1024 * 1024,
      ),
      Err(expected_err)
    );
  }
  Ok(())
}
