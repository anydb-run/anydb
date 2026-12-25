//! Explicit versioned binary codec for `.compactions` CAS objects (`ACMP` v6) using
//! `crc32c_simd` and `icode`.
//!
//! Header layout (`36` bytes):
//! `magic(4) | ver(2) | flags(2) | compactor_epoch(8) | manifest_ver(8) | min_l0_ulid_ms(8) | crc32c(4)`
//!
//! Persisting `compactor_epoch`, `manifest_ver`, `min_l0_ulid_ms`, and extended subcompaction
//! metadata directly inside the Castagnoli CRC32C envelope guarantees atomic CAS consistency.

use anydb_spi_compact::{
  CompactErr, CompactResult, CompactState, CompactionJob, CompactionJobState,
  CompactionManifestFence, GcWatermark, SstId,
};
use anydb_spi_type::{Epoch, JobId, ShardId};
use crc32c_simd::Crc32cHasher;

use crate::subtask::{
  CompactionRange, JobCompressionKind, JobExtMeta, JobFilterKind, JobKeyDomain, JobTierSpec,
  SubcompactionCheckpoint,
};

/// Four-byte format magic for `.compactions` objects.
pub const COMPACTIONS_MAGIC: [u8; 4] = *b"ACMP";
/// Supported binary format version (`crc32c_simd` + `icode` payload with subcompaction metadata).
pub const COMPACTIONS_VER: u16 = 7;
/// Fixed `.compactions` CAS header length in bytes.
pub const HEADER_LEN: usize = 36;

type JobWireRef<'a> = (
  (u64, u64, u8, u8),
  Vec<u64>,
  Vec<u64>,
  Option<&'a str>,
  (u64, u64, Option<u64>, u64, Option<&'a str>),
);
type TierWire = (u32, u8, u8, u8, u8, bool, u8);
type CkptWireRef<'a> = (Option<&'a [u8]>, Vec<u64>, u64, u64);
type ExtWireRef<'a> = (
  (u64, Option<u64>, u32, u32),
  (Option<&'a [u8]>, Option<&'a [u8]>),
  Option<TierWire>,
  (u64, bool, Vec<(u8, u64)>, Option<CkptWireRef<'a>>),
);
type BodyWireV6Ref<'a> = (
  u64,
  u64,
  u64,
  u64,
  u64,
  u64,
  Vec<u64>,
  Vec<JobWireRef<'a>>,
  Vec<ExtWireRef<'a>>,
);

type JobWireOwned = (
  (u64, u64, u8, u8),
  Vec<u64>,
  Vec<u64>,
  Option<String>,
  (u64, u64, Option<u64>, u64, Option<String>),
);
type CkptWireOwned = (Option<Vec<u8>>, Vec<u64>, u64, u64);
type ExtWireOwned = (
  (u64, Option<u64>, u32, u32),
  (Option<Vec<u8>>, Option<Vec<u8>>),
  Option<TierWire>,
  (u64, bool, Vec<(u8, u64)>, Option<CkptWireOwned>),
);
type BodyWireV6Owned = (
  u64,
  u64,
  u64,
  u64,
  u64,
  u64,
  Vec<u64>,
  Vec<JobWireOwned>,
  Vec<ExtWireOwned>,
);

/// Persisted `.compactions` CAS record combining [`CompactState`], SST pins, monotonic IDs, and
/// subcompaction/tier metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionsRecord {
  /// Authoritative SPI coordinator state (including header fence fields).
  pub state: CompactState,
  /// Explicit SST pins protected from garbage collection.
  pub protected_sst_li: Vec<SstId>,
  /// Monotonic next output SST ID persisted alongside `.compactions` CAS versions.
  pub next_sst_id: u64,
  /// Monotonic next subcompaction group identifier.
  pub next_group_id: u64,
  /// Per-job extended metadata (range bounds, tier spec, incremental checkpoints).
  pub job_ext_li: Vec<JobExtMeta>,
}

impl Default for CompactionsRecord {
  fn default() -> Self {
    Self {
      state: CompactState::default(),
      protected_sst_li: Vec::new(),
      next_sst_id: 1,
      next_group_id: 1,
      job_ext_li: Vec::new(),
    }
  }
}

/// Encodes `state` into an `ACMP` CAS payload with header fence fields.
pub fn encode_state(state: &CompactState) -> CompactResult<Vec<u8>> {
  let rec = CompactionsRecord {
    state: state.clone(),
    ..CompactionsRecord::default()
  };
  encode_record(&rec)
}

/// Encodes a full [`CompactionsRecord`] into an `ACMP` CAS payload via `icode` and `crc32c_simd`.
pub fn encode_record(rec: &CompactionsRecord) -> CompactResult<Vec<u8>> {
  let state = &rec.state;
  if state.manifest_fence.compactor_epoch != state.epoch {
    return Err(CompactErr::StaleEpoch {
      expected: state.epoch,
      actual: state.manifest_fence.compactor_epoch,
    });
  }

  let protected: Vec<u64> = rec.protected_sst_li.iter().map(|s| s.0).collect();
  let jobs: Vec<JobWireRef<'_>> = state
    .job_li
    .iter()
    .map(|job| {
      (
        (job.id.get(), job.shard.0, job.target_level, job.state as u8),
        job.input_sst_li.iter().map(|s| s.0).collect(),
        job.output_sst_li.iter().map(|s| s.0).collect(),
        job.worker_id.as_deref(),
        (
          job.epoch.0,
          job.manifest_ver,
          job.published_manifest_ver,
          job.heartbeat_ms,
          job.err_msg.as_deref(),
        ),
      )
    })
    .collect();

  let ext_li: Vec<ExtWireRef<'_>> = rec
    .job_ext_li
    .iter()
    .map(|ext| {
      let tier = ext.tier_spec.map(|t| {
        (
          t.block_size_byte,
          t.compression as u8,
          t.filter as u8,
          t.filter_param,
          t.range_digest_max_len,
          t.small_sst_omit_filter,
          t.key_domain as u8,
        )
      });
      let ckpt = ext.checkpoint.as_ref().map(|c| {
        (
          c.resume_after_key.as_deref(),
          c.flushed_output_sst_li.iter().map(|s| s.0).collect(),
          c.processed_entry_cnt,
          c.flushed_byte,
        )
      });
      let levels: Vec<(u8, u64)> = ext
        .input_level_li
        .iter()
        .map(|&(lvl, sid)| (lvl, sid.0))
        .collect();
      (
        (ext.job_id.get(), ext.group_id, ext.part_idx, ext.part_cnt),
        (
          ext.key_range.start_key.as_deref(),
          ext.key_range.end_key.as_deref(),
        ),
        tier,
        (ext.max_output_bytes, ext.can_drop_tombstones, levels, ckpt),
      )
    })
    .collect();

  let wire: BodyWireV6Ref<'_> = (
    state.version,
    state.next_job_id,
    rec.next_sst_id.max(1),
    rec.next_group_id.max(1),
    state.watermark.min_wal_seq,
    state.watermark.min_manifest_ver,
    protected,
    jobs,
    ext_li,
  );
  let body = icode::encode(&wire);

  let mut prefix = Vec::with_capacity(32);
  prefix.extend_from_slice(&COMPACTIONS_MAGIC);
  prefix.extend_from_slice(&COMPACTIONS_VER.to_le_bytes());
  prefix.extend_from_slice(&0_u16.to_le_bytes());
  prefix.extend_from_slice(&state.manifest_fence.compactor_epoch.0.to_le_bytes());
  prefix.extend_from_slice(&state.manifest_fence.manifest_ver.to_le_bytes());
  prefix.extend_from_slice(&state.manifest_fence.min_l0_ulid_ms.to_le_bytes());

  let mut hasher = Crc32cHasher::new();
  hasher.update(&prefix);
  hasher.update(&body);
  let crc = hasher.finalize();

  let mut out = Vec::with_capacity(HEADER_LEN + body.len());
  out.extend_from_slice(&prefix);
  out.extend_from_slice(&crc.to_le_bytes());
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes and verifies an `ACMP` CAS payload into [`CompactState`].
pub fn decode_state(raw: &[u8]) -> CompactResult<CompactState> {
  decode_record(raw).map(|rec| rec.state)
}

/// Decodes and verifies an `ACMP` CAS payload into [`CompactionsRecord`].
pub fn decode_record(raw: &[u8]) -> CompactResult<CompactionsRecord> {
  if raw.len() < HEADER_LEN || raw[..4] != COMPACTIONS_MAGIC {
    return Err(CompactErr::CorruptFormat);
  }
  let expected_crc = u32::from_le_bytes([raw[32], raw[33], raw[34], raw[35]]);
  let body = &raw[HEADER_LEN..];

  let mut hasher = Crc32cHasher::new();
  hasher.update(&raw[..32]);
  hasher.update(body);
  if hasher.finalize() != expected_crc {
    return Err(CompactErr::CorruptFormat);
  }

  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != COMPACTIONS_VER {
    return Err(CompactErr::CorruptFormat);
  }
  let flags = u16::from_le_bytes([raw[6], raw[7]]);
  if flags != 0 {
    return Err(CompactErr::CorruptFormat);
  }
  let compactor_epoch = Epoch(read_arr_u64(&raw[8..16])?);
  let manifest_ver = read_arr_u64(&raw[16..24])?;
  let min_l0_ulid_ms = read_arr_u64(&raw[24..32])?;

  let (
    version,
    next_job_id,
    next_sst_id_raw,
    next_group_id_raw,
    min_wal_seq,
    min_manifest_ver,
    protected_raw,
    jobs_raw,
    ext_raw,
  ) = icode::decode::<BodyWireV6Owned>(body).map_err(|_| CompactErr::CorruptFormat)?;

  let protected_sst_li: Vec<SstId> = protected_raw.into_iter().map(SstId).collect();
  let job_li = decode_jobs(jobs_raw)?;
  let job_ext_li = decode_ext_li(ext_raw)?;

  Ok(CompactionsRecord {
    state: CompactState {
      version,
      epoch: compactor_epoch,
      manifest_fence: CompactionManifestFence {
        compactor_epoch,
        manifest_ver,
        min_l0_ulid_ms,
      },
      next_job_id,
      job_li,
      watermark: GcWatermark {
        min_wal_seq,
        min_manifest_ver,
      },
    },
    protected_sst_li,
    next_sst_id: next_sst_id_raw.max(1),
    next_group_id: next_group_id_raw.max(1),
    job_ext_li,
  })
}

fn decode_jobs(jobs_raw: Vec<JobWireOwned>) -> CompactResult<Vec<CompactionJob>> {
  let mut job_li = Vec::with_capacity(jobs_raw.len());
  for (
    (id_raw, shard_raw, target_level, state_tag),
    in_raw,
    out_raw,
    worker_id,
    (ep_raw, job_manifest_ver, published_manifest_ver, heartbeat_ms, err_msg),
  ) in jobs_raw
  {
    let id = JobId::new(id_raw).ok_or(CompactErr::CorruptFormat)?;
    let state = CompactionJobState::from_tag(state_tag).ok_or(CompactErr::CorruptFormat)?;
    job_li.push(CompactionJob {
      id,
      shard: ShardId::new(shard_raw),
      input_sst_li: in_raw.into_iter().map(SstId).collect(),
      output_sst_li: out_raw.into_iter().map(SstId).collect(),
      target_level,
      state,
      worker_id: worker_id.map(String::into_boxed_str),
      epoch: Epoch(ep_raw),
      manifest_ver: job_manifest_ver,
      published_manifest_ver,
      heartbeat_ms,
      err_msg: err_msg.map(String::into_boxed_str),
    });
  }
  Ok(job_li)
}

fn decode_ext_li(ext_raw: Vec<ExtWireOwned>) -> CompactResult<Vec<JobExtMeta>> {
  let mut out = Vec::with_capacity(ext_raw.len());
  for (
    (job_id_raw, group_id, part_idx, part_cnt),
    (start_key, end_key),
    tier_raw,
    (max_out, can_drop_tombstones, levels_raw, ckpt),
  ) in ext_raw
  {
    let job_id = JobId::new(job_id_raw).ok_or(CompactErr::CorruptFormat)?;
    let key_range = CompactionRange { start_key, end_key };
    key_range
      .validate()
      .map_err(|_| CompactErr::CorruptFormat)?;
    let tier_spec = match tier_raw {
      None => None,
      Some((blk, comp_tag, flt_tag, flt_param, rng_max, small_omit, domain_tag)) => {
        Some(JobTierSpec {
          block_size_byte: blk,
          compression: JobCompressionKind::from_tag(comp_tag)?,
          filter: JobFilterKind::from_tag(flt_tag)?,
          filter_param: flt_param,
          range_digest_max_len: rng_max,
          small_sst_omit_filter: small_omit,
          key_domain: JobKeyDomain::from_tag(domain_tag)?,
        })
      }
    };
    let checkpoint = ckpt.map(|(resume_after_key, flushed_raw, entry_cnt, flushed_byte)| {
      SubcompactionCheckpoint {
        resume_after_key,
        flushed_output_sst_li: flushed_raw.into_iter().map(SstId).collect(),
        processed_entry_cnt: entry_cnt,
        flushed_byte,
      }
    });
    let input_level_li = levels_raw
      .into_iter()
      .map(|(lvl, sid)| (lvl, SstId(sid)))
      .collect();
    out.push(JobExtMeta {
      job_id,
      group_id,
      part_idx,
      part_cnt,
      key_range,
      tier_spec,
      max_output_bytes: max_out,
      can_drop_tombstones,
      input_level_li,
      checkpoint,
    });
  }
  Ok(out)
}

fn read_arr_u64(slice: &[u8]) -> CompactResult<u64> {
  let arr: [u8; 8] = slice.try_into().map_err(|_| CompactErr::CorruptFormat)?;
  Ok(u64::from_le_bytes(arr))
}
