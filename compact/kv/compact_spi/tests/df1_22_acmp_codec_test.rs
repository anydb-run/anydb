//! Acceptance tests for DF1_22: 34B flagless ACMP header, named `icode` wire structs with
//! `#[icode(default)]` bidirectional evolution, zero-alloc SST slices, and detailed error diagnostics.

use core::error::Error;

use anydb_kv_compact_spi::{
  AcmpCorruptKind, COMPACTIONS_MAGIC, COMPACTIONS_VER, CheckpointWire, CompactionRange,
  CompactionsBodyWire, CompactionsRecord, HEADER_LEN, JobExtMeta, JobExtWire, JobTierSpec, JobWire,
  KeyRangeWire, LevelSstWire, SubcompactionCheckpoint, TierSpecWire, decode_record,
  decode_record_detailed, encode_record,
};
use anydb_kv_format::{CodecKind, FilterKeyDomain};
use anydb_spi_compact::{
  CompactErr, CompactState, CompactionJob, CompactionJobState, CompactionManifestFence,
  GcWatermark, SstId,
};
use anydb_spi_type::{Epoch, JobId, ShardId};
use crc32c_simd::Crc32cHasher;
use icode::{Decode, Encode};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn wrap_acmp_frame(epoch: u64, manifest_ver: u64, min_l0_ulid_ms: u64, body: &[u8]) -> Vec<u8> {
  wrap_acmp_frame_with_ver(COMPACTIONS_VER, epoch, manifest_ver, min_l0_ulid_ms, body)
}

fn wrap_acmp_frame_with_ver(
  ver: u16,
  epoch: u64,
  manifest_ver: u64,
  min_l0_ulid_ms: u64,
  body: &[u8],
) -> Vec<u8> {
  let mut prefix = Vec::with_capacity(30);
  prefix.extend_from_slice(&COMPACTIONS_MAGIC);
  prefix.extend_from_slice(&ver.to_le_bytes());
  prefix.extend_from_slice(&epoch.to_le_bytes());
  prefix.extend_from_slice(&manifest_ver.to_le_bytes());
  prefix.extend_from_slice(&min_l0_ulid_ms.to_le_bytes());
  let mut hasher = Crc32cHasher::new();
  hasher.update(&prefix);
  hasher.update(body);
  let crc = hasher.finalize();

  let mut out = Vec::with_capacity(HEADER_LEN + body.len());
  out.extend_from_slice(&prefix);
  out.extend_from_slice(&crc.to_le_bytes());
  out.extend_from_slice(body);
  out
}

#[test]
fn df1_22_header_34_bytes_no_flags_and_full_record_roundtrip() -> TestResult {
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
  };

  let raw = encode_record(&rec)?;
  assert_eq!(&raw[0..4], &COMPACTIONS_MAGIC);
  assert_eq!(u16::from_le_bytes([raw[4], raw[5]]), COMPACTIONS_VER);
  assert_eq!(u64::from_le_bytes(raw[6..14].try_into()?), 4);
  assert_eq!(u64::from_le_bytes(raw[14..22].try_into()?), 99);
  assert_eq!(u64::from_le_bytes(raw[22..30].try_into()?), 123_456);

  let mut hasher = Crc32cHasher::new();
  hasher.update(&raw[..30]);
  hasher.update(&raw[34..]);
  assert_eq!(
    u32::from_le_bytes(raw[30..34].try_into()?),
    hasher.finalize()
  );

  let decoded = decode_record_detailed(&raw).map_err(|e| e.to_string())?;
  assert_eq!(decoded, rec);
  assert_eq!(decoded.job_ext_li[0].mvcc_safe_point(Epoch(4)), Some(500));
  assert_eq!(decoded.job_ext_li[0].mvcc_safe_point(Epoch(5)), None);
  let legacy = wrap_acmp_frame_with_ver(7, 4, 99, 123_456, &raw[HEADER_LEN..]);
  assert_eq!(
    decode_record_detailed(&legacy),
    Err(AcmpCorruptKind::UnsupportedVersion {
      expected: COMPACTIONS_VER,
      actual: 7,
    })
  );
  assert!(matches!(
    decode_record(&legacy),
    Err(CompactErr::CorruptFormat)
  ));
  Ok(())
}

#[test]
fn df1_22_icode_default_bidirectional_evolution() -> TestResult {
  // Older wire schemas missing `#[icode(default)]` tail columns.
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
  let prev_frame = wrap_acmp_frame(1, 22, 0, &icode::encode(&prev_body));
  let dec_from_prev = decode_record_detailed(&prev_frame).map_err(|e| e.to_string())?;
  assert_eq!(dec_from_prev.state.version, 3);
  assert_eq!(dec_from_prev.state.job_li.len(), 1);
  assert!(dec_from_prev.state.job_li[0].err_msg.is_none());
  assert!(dec_from_prev.job_ext_li.is_empty());

  let prev_ext = JobExtWirePrev {
    job_id: 1,
    group_id: Some(2),
    part_idx: 0,
    part_cnt: 2,
    key_range: KeyRangeWirePrev {
      start_key: Some(b"a".to_vec()),
    },
    tier_spec: Some(TierSpecWirePrev {
      block_size_byte: 16 * 1024,
      compression: CodecKind::Lz4Fast.tag(),
      filter: 2,
      filter_param: 10,
      range_digest_max_len: 16,
      small_sst_omit_filter: false,
    }),
    max_output_bytes: 1024,
    can_drop_tombstones: false,
    input_level_li: vec![LevelSstWire {
      level: 0,
      sst_id: 7,
    }],
  };
  let dec_ext: JobExtWire = icode::decode(&icode::encode(&prev_ext))?;
  assert_eq!(dec_ext.key_range.end_key, None);
  assert_eq!(dec_ext.tier_spec.ok_or("missing tier_spec")?.key_domain, 0);
  assert!(dec_ext.checkpoint.is_none());

  let prev_ckpt = CheckpointWirePrev {
    resume_after_key: Some(b"m".to_vec()),
    flushed_output_sst_li: vec![15],
    processed_entry_cnt: 99,
  };
  let dec_ckpt: CheckpointWire = icode::decode(&icode::encode(&prev_ckpt))?;
  assert_eq!(dec_ckpt.flushed_byte, 0);

  // Future wire schemas adding trailing `#[icode(default)]` fields.
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct JobExtWireNext {
    job_id: u64,
    group_id: Option<u64>,
    part_idx: u32,
    part_cnt: u32,
    key_range: KeyRangeWire,
    tier_spec: Option<TierSpecWire>,
    max_output_bytes: u64,
    can_drop_tombstones: bool,
    input_level_li: Vec<LevelSstWire>,
    checkpoint: Option<CheckpointWire>,
    mvcc_gc: Option<(u64, u64)>,
    future_priority: u32,
  }
  #[derive(Encode, Decode, Default)]
  #[icode(default)]
  struct BodyWireNext {
    version: u64,
    next_job_id: u64,
    next_sst_id: u64,
    next_group_id: u64,
    min_wal_seq: u64,
    min_manifest_ver: u64,
    protected_sst_li: Vec<u64>,
    jobs: Vec<JobWire>,
    job_ext_li: Vec<JobExtWireNext>,
    epoch_pending: bool,
    future_cluster_note: Option<String>,
  }

  let mut next_body = BodyWireNext {
    version: 8,
    next_job_id: 5,
    next_sst_id: 20,
    next_group_id: 3,
    min_wal_seq: 1,
    min_manifest_ver: 2,
    protected_sst_li: vec![10],
    jobs: Vec::new(),
    job_ext_li: vec![JobExtWireNext {
      job_id: 4,
      group_id: None,
      part_idx: 0,
      part_cnt: 1,
      key_range: KeyRangeWire {
        start_key: Some(b"b".to_vec()),
        end_key: Some(b"z".to_vec()),
      },
      tier_spec: None,
      max_output_bytes: 0,
      can_drop_tombstones: true,
      input_level_li: Vec::new(),
      checkpoint: None,
      mvcc_gc: None,
      future_priority: 99,
    }],
    epoch_pending: false,
    future_cluster_note: Some("phase-next".to_owned()),
  };
  let next_frame = wrap_acmp_frame(2, 50, 700, &icode::encode(&next_body));
  let dec_from_next = decode_record_detailed(&next_frame).map_err(|e| e.to_string())?;
  assert_eq!(dec_from_next.state.version, 8);
  assert_eq!(dec_from_next.job_ext_li.len(), 1);
  assert_eq!(
    dec_from_next.job_ext_li[0].job_id,
    JobId::new(4).ok_or("invalid job id")?
  );
  assert!(dec_from_next.job_ext_li[0].can_drop_tombstones);

  // Unknown fields must not mask a reservation, even if both schemas have evolved.
  next_body.epoch_pending = true;
  let reserved = wrap_acmp_frame(2, 50, 700, &icode::encode(&next_body));
  assert_eq!(
    decode_record_detailed(&reserved),
    Err(AcmpCorruptKind::EpochTransition(Epoch(2))),
  );
  Ok(())
}

#[test]
fn ul1_29_older_v8_body_with_extensions_and_no_pending_flag_roundtrips() -> TestResult {
  #[derive(Encode, Decode, Default, PartialEq, Eq, Debug)]
  #[icode(default)]
  struct BodyBeforeHandover {
    version: u64,
    next_job_id: u64,
    next_sst_id: u64,
    next_group_id: u64,
    min_wal_seq: u64,
    min_manifest_ver: u64,
    protected_sst_li: Vec<u64>,
    jobs: Vec<JobWire>,
    job_ext_li: Vec<JobExtWire>,
  }

  let body = BodyBeforeHandover {
    version: 8,
    next_job_id: 5,
    next_sst_id: 20,
    next_group_id: 3,
    job_ext_li: vec![JobExtWire {
      job_id: 4,
      part_cnt: 1,
      can_drop_tombstones: true,
      mvcc_gc: Some((2, 500)),
      ..JobExtWire::default()
    }],
    jobs: vec![JobWire {
      id: 4,
      state: CompactionJobState::Submitted as u8,
      ..JobWire::default()
    }],
    ..BodyBeforeHandover::default()
  };
  let encoded = icode::encode(&body);
  let old = wrap_acmp_frame_with_ver(8, 2, 50, 700, &encoded);
  let rec = decode_record_detailed(&old).map_err(|e| e.to_string())?;
  assert_eq!(rec.job_ext_li[0].mvcc_safe_point(Epoch(2)), Some(500));
  let written = encode_record(&rec)?;
  assert_eq!(
    icode::decode::<BodyBeforeHandover>(&written[HEADER_LEN..])?,
    body
  );
  let legacy = wrap_acmp_frame_with_ver(7, 2, 50, 700, &encoded);
  assert_eq!(
    decode_record_detailed(&legacy),
    Err(AcmpCorruptKind::UnsupportedVersion {
      expected: COMPACTIONS_VER,
      actual: 7,
    })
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

  let mut bad_magic = vec![0_u8; HEADER_LEN];
  bad_magic[..4].copy_from_slice(b"NOPE");
  assert_eq!(
    decode_record_detailed(&bad_magic),
    Err(AcmpCorruptKind::InvalidMagic)
  );

  let valid = encode_record(&CompactionsRecord::default())?;
  let mut bad_crc = valid.clone();
  bad_crc[8] ^= 0x40;
  assert!(matches!(
    decode_record_detailed(&bad_crc),
    Err(AcmpCorruptKind::ChecksumMismatch { .. })
  ));
  assert!(matches!(
    decode_record(&bad_crc),
    Err(CompactErr::CorruptFormat)
  ));

  let wrong_ver = wrap_acmp_frame_with_ver(COMPACTIONS_VER + 1, 0, 0, 0, &valid[HEADER_LEN..]);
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

  let corrupt_body = wrap_acmp_frame(0, 0, 0, &[0xFF, 0xFF]);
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
  let bad_job_frame = wrap_acmp_frame(0, 0, 0, &icode::encode(&bad_job));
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
  let bad_range_frame = wrap_acmp_frame(0, 0, 0, &icode::encode(&bad_range));
  assert_eq!(
    decode_record_detailed(&bad_range_frame),
    Err(AcmpCorruptKind::InvalidKeyRange)
  );
  assert!(matches!(
    decode_record(&bad_range_frame),
    Err(CompactErr::InvalidInput(_))
  ));
  Ok(())
}
