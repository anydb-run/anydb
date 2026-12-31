//! Explicit versioned binary codec for `.compactions` CAS objects (`ACMP`, `COMPACTIONS_VER = 8`)
//! using `crc32c_simd` and `icode`.
//!
//! Header layout (`34` bytes, big-picture wire frame without dead `flags` bytes):
//! `magic(4) | ver(2) | compactor_epoch(8) | manifest_ver(8) | min_l0_ulid_ms(8) | crc32c(4)`
//!
//! Persisting `compactor_epoch`, `manifest_ver`, `min_l0_ulid_ms`, and extended subcompaction
//! metadata directly inside the Castagnoli CRC32C envelope guarantees atomic CAS consistency.

use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  mem::{align_of, size_of},
  slice,
};

use anydb_kv_format::{CodecKind, FilterKeyDomain, FilterPolicy};
use anydb_spi_compact::{
  CompactErr, CompactResult, CompactState, CompactionJob, CompactionJobState,
  CompactionManifestFence, GcWatermark, SstId,
};
use anydb_spi_type::{Epoch, JobId, ShardId};
use crc32c_simd::Crc32cHasher;
use icode::{Decode, Encode};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::{U16, U32, U64},
};

use crate::subtask::{CompactionRange, JobExtMeta, JobTierSpec, SubcompactionCheckpoint};

/// Four-byte format magic for `.compactions` objects.
pub const COMPACTIONS_MAGIC: [u8; 4] = *b"ACMP";
/// Supported binary format version (`crc32c_simd` + `icode` payload with subcompaction metadata).
pub const COMPACTIONS_VER: u16 = 8;
/// Fixed `.compactions` CAS header length in bytes (no dead `flags` field).
pub const HEADER_LEN: usize = 34;

const HEADER_CRC_COVER: usize = 30;

const _: () = {
  assert!(size_of::<SstId>() == size_of::<u64>());
  assert!(align_of::<SstId>() == align_of::<u64>());
};

/// Fixed 34-byte `.compactions` CAS header layout (`magic | ver | epoch | manifest_ver | min_l0_ulid_ms | crc32c`).
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, IntoBytes, Immutable, KnownLayout, Unaligned,
)]
#[repr(C)]
struct AcmpHeader {
  magic: [u8; 4],
  ver: U16,
  compactor_epoch: U64,
  manifest_ver: U64,
  min_l0_ulid_ms: U64,
  crc32c: U32,
}

const _: () = assert!(size_of::<AcmpHeader>() == HEADER_LEN);

impl AcmpHeader {
  #[inline]
  const fn new(fence: CompactionManifestFence) -> Self {
    Self {
      magic: COMPACTIONS_MAGIC,
      ver: U16::new(COMPACTIONS_VER),
      compactor_epoch: U64::new(fence.compactor_epoch.0),
      manifest_ver: U64::new(fence.manifest_ver),
      min_l0_ulid_ms: U64::new(fence.min_l0_ulid_ms),
      crc32c: U32::ZERO,
    }
  }
}

#[inline]
const fn sst_slice_as_u64(s: &[SstId]) -> &[u64] {
  // SAFETY: `SstId` is `#[repr(transparent)]` over `u64` (verified by compile-time assertions
  // above), so `[SstId]` and `[u64]` have identical size, alignment, and element layout.
  unsafe { slice::from_raw_parts(s.as_ptr().cast::<u64>(), s.len()) }
}

/// Detailed reason explaining why decoding an `ACMP` CAS frame failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcmpCorruptKind {
  /// Input buffer is shorter than [`HEADER_LEN`].
  TruncatedHeader {
    /// Minimum header size required (`HEADER_LEN`).
    need: usize,
    /// Actual byte length supplied.
    got: usize,
  },
  /// Leading four bytes do not match [`COMPACTIONS_MAGIC`].
  InvalidMagic,
  /// Castagnoli CRC32C check over header prefix and `icode` body failed.
  ChecksumMismatch {
    /// Stored checksum in header bytes `30..34`.
    expected: u32,
    /// Computed checksum over bytes `0..30` concatenated with body.
    actual: u32,
  },
  /// Header version field does not match [`COMPACTIONS_VER`].
  UnsupportedVersion {
    /// Expected version ([`COMPACTIONS_VER`]).
    expected: u16,
    /// Actual version recorded in header bytes `4..6`.
    actual: u16,
  },
  /// `icode` body deserialization failed or exceeded limits.
  PayloadDecode,
  /// The head is reserved for a recoverable handover to this epoch.
  EpochTransition(Epoch),
  /// Decoded compaction job carried an invalid zero `JobId`.
  InvalidJobId,
  /// Decoded compaction job carried an unrecognized state discriminant.
  InvalidJobState(u8),
  /// Decoded subcompaction range violated `start_key < end_key`.
  InvalidKeyRange,
  /// Decoded tier spec carried an unrecognized compression, filter, or key-domain tag.
  InvalidTierTag,
}

impl Display for AcmpCorruptKind {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::TruncatedHeader { need, got } => {
        write!(f, "truncated ACMP header: need {need} bytes, got {got}")
      }
      Self::InvalidMagic => f.write_str("invalid ACMP header magic"),
      Self::ChecksumMismatch { expected, actual } => {
        write!(
          f,
          "ACMP CRC32C mismatch: expected {expected:#010x}, got {actual:#010x}"
        )
      }
      Self::UnsupportedVersion { expected, actual } => {
        write!(
          f,
          "unsupported ACMP version: expected {expected}, got {actual}"
        )
      }
      Self::EpochTransition(epoch) => write!(f, "ACMP epoch {} transition pending", epoch.0),
      Self::PayloadDecode => f.write_str("corrupt ACMP icode payload"),
      Self::InvalidJobId => f.write_str("invalid zero JobId in ACMP record"),
      Self::InvalidJobState(tag) => write!(f, "invalid job state tag {tag} in ACMP record"),
      Self::InvalidKeyRange => f.write_str("invalid key range in ACMP job extension"),
      Self::InvalidTierTag => f.write_str("invalid tier spec tag in ACMP job extension"),
    }
  }
}

impl AcmpCorruptKind {
  fn into_compact_err(self) -> CompactErr {
    match self {
      Self::TruncatedHeader { .. }
      | Self::InvalidMagic
      | Self::ChecksumMismatch { .. }
      | Self::UnsupportedVersion { .. }
      | Self::PayloadDecode => CompactErr::CorruptFormat,
      Self::EpochTransition(_) => CompactErr::Unavailable(self.to_string().into()),
      Self::InvalidJobId
      | Self::InvalidJobState(_)
      | Self::InvalidKeyRange
      | Self::InvalidTierTag => CompactErr::InvalidInput(Box::from(self.to_string())),
    }
  }
}

/// Named `icode` wire representation of [`CompactionRange`] with `#[icode(default)]` tail evolution.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct KeyRangeWire {
  /// Inclusive start user key bound.
  pub start_key: Option<Vec<u8>>,
  /// Exclusive end user key bound.
  #[icode(default)]
  pub end_key: Option<Vec<u8>>,
}

#[derive(Encode)]
struct KeyRangeWireView<'a> {
  start_key: Option<&'a [u8]>,
  #[icode(default)]
  end_key: Option<&'a [u8]>,
}

/// Named `icode` wire representation of [`JobTierSpec`] with `#[icode(default)]` tail evolution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
pub struct TierSpecWire {
  /// Target uncompressed data block size in bytes.
  pub block_size_byte: u32,
  /// Block compression codec tag (`CodecKind`).
  pub compression: u8,
  /// Static point-filter strategy tag (`FilterPolicy`).
  pub filter: u8,
  /// `bits_per_key` or `result_bits`.
  pub filter_param: u8,
  /// `RangeDigest` prefix cap in bytes.
  pub range_digest_max_len: u8,
  /// Omit static filter blocks on small SSTs.
  pub small_sst_omit_filter: bool,
  /// Point-filter key hash domain tag (`FilterKeyDomain`).
  #[icode(default)]
  pub key_domain: u8,
}

#[inline]
const fn filter_policy_to_wire(policy: FilterPolicy) -> (u8, u8) {
  match policy {
    FilterPolicy::Omit => (0, 0),
    FilterPolicy::FastLocalBloom { bits_per_key } => (1, bits_per_key),
    FilterPolicy::Bf8 {
      fallback_bits_per_key,
    } => (2, fallback_bits_per_key),
    FilterPolicy::Ribbon { result_bits } => (3, result_bits),
  }
}

#[inline]
const fn filter_policy_from_wire(tag: u8, param: u8) -> Result<FilterPolicy, AcmpCorruptKind> {
  match tag {
    0 => Ok(FilterPolicy::Omit),
    1 if param >= 1 && param <= 64 => Ok(FilterPolicy::FastLocalBloom {
      bits_per_key: param,
    }),
    2 if param >= 1 && param <= 64 => Ok(FilterPolicy::Bf8 {
      fallback_bits_per_key: param,
    }),
    3 if param >= 1 && param <= 8 => Ok(FilterPolicy::Ribbon { result_bits: param }),
    _ => Err(AcmpCorruptKind::InvalidTierTag),
  }
}

/// Named `icode` wire representation of [`SubcompactionCheckpoint`] with `#[icode(default)]` tail evolution.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct CheckpointWire {
  /// Largest flushed user key covered by checkpoint outputs.
  pub resume_after_key: Option<Vec<u8>>,
  /// Output SST identifiers durably written so far.
  pub flushed_output_sst_li: Vec<u64>,
  /// Count of deduplicated entries flushed so far.
  pub processed_entry_cnt: u64,
  /// Cumulative encoded bytes flushed so far.
  #[icode(default)]
  pub flushed_byte: u64,
}

#[derive(Encode)]
struct CheckpointWireView<'a> {
  resume_after_key: Option<&'a [u8]>,
  flushed_output_sst_li: &'a [u64],
  processed_entry_cnt: u64,
  #[icode(default)]
  flushed_byte: u64,
}

/// Named `icode` wire pair recording `(level, sst_id)` input precedence metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
pub struct LevelSstWire {
  /// Source LSM level of the input SST.
  pub level: u8,
  /// Input SST numeric identifier.
  pub sst_id: u64,
}

/// Named `icode` wire representation of [`JobExtMeta`] with `#[icode(default)]` tail evolution.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct JobExtWire {
  /// Job identifier matching [`CompactionJob::id`].
  pub job_id: u64,
  /// Optional shared subcompaction group identifier.
  pub group_id: Option<u64>,
  /// Zero-based partition index within the subcompaction group.
  pub part_idx: u32,
  /// Total partition count in the subcompaction group.
  pub part_cnt: u32,
  /// Half-open user key interval owned by this job.
  pub key_range: KeyRangeWire,
  /// Optional tiered SST encoding policy.
  pub tier_spec: Option<TierSpecWire>,
  /// Per-output SST byte quota (`0` disables incremental splitting).
  pub max_output_bytes: u64,
  /// Whether tombstones may be dropped safely.
  pub can_drop_tombstones: bool,
  /// Authoritative `(level, sst_id)` input pairs.
  pub input_level_li: Vec<LevelSstWire>,
  /// Optional incremental resume checkpoint.
  #[icode(default)]
  pub checkpoint: Option<CheckpointWire>,
  /// Optional (compactor epoch, GC safe point) bound to this job.
  #[icode(default)]
  pub mvcc_gc: Option<(u64, u64)>,
}

#[derive(Encode)]
struct JobExtWireView<'a> {
  job_id: u64,
  group_id: Option<u64>,
  part_idx: u32,
  part_cnt: u32,
  key_range: KeyRangeWireView<'a>,
  tier_spec: Option<TierSpecWire>,
  max_output_bytes: u64,
  can_drop_tombstones: bool,
  input_level_li: Vec<LevelSstWire>,
  #[icode(default)]
  checkpoint: Option<CheckpointWireView<'a>>,
  #[icode(default)]
  mvcc_gc: Option<(u64, u64)>,
}

/// Named `icode` wire representation of [`CompactionJob`] with `#[icode(default)]` tail evolution.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct JobWire {
  /// Non-zero compaction job identifier.
  pub id: u64,
  /// Target shard identifier.
  pub shard: u64,
  /// Target output LSM level.
  pub target_level: u8,
  /// Lifecycle state tag ([`CompactionJobState`]).
  pub state: u8,
  /// Input SST numeric identifiers.
  pub input_sst_li: Vec<u64>,
  /// Output SST numeric identifiers.
  pub output_sst_li: Vec<u64>,
  /// Assigned worker lease holder identifier.
  pub worker_id: Option<String>,
  /// Epoch under which the job ran.
  pub epoch: u64,
  /// Manifest version observed when the job started.
  pub manifest_ver: u64,
  /// Manifest version published when the job committed.
  pub published_manifest_ver: Option<u64>,
  /// Last worker heartbeat timestamp in milliseconds.
  pub heartbeat_ms: u64,
  /// Terminal failure message when the job failed.
  #[icode(default)]
  pub err_msg: Option<String>,
}

#[derive(Encode)]
struct JobWireView<'a> {
  id: u64,
  shard: u64,
  target_level: u8,
  state: u8,
  input_sst_li: &'a [u64],
  output_sst_li: &'a [u64],
  worker_id: Option<&'a str>,
  epoch: u64,
  manifest_ver: u64,
  published_manifest_ver: Option<u64>,
  heartbeat_ms: u64,
  #[icode(default)]
  err_msg: Option<&'a str>,
}

/// Named `icode` root payload for [`COMPACTIONS_VER`] `.compactions` CAS bodies.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct CompactionsBodyWire {
  /// Monotonic coordinator CAS state version.
  pub version: u64,
  /// Next job ID sequence counter.
  pub next_job_id: u64,
  /// Next SST ID sequence counter.
  pub next_sst_id: u64,
  /// Next subcompaction group ID counter.
  pub next_group_id: u64,
  /// Protected GC WAL sequence floor.
  pub min_wal_seq: u64,
  /// Protected GC manifest version floor.
  pub min_manifest_ver: u64,
  /// Explicitly pinned SST identifiers.
  pub protected_sst_li: Vec<u64>,
  /// Tracked compaction jobs.
  pub jobs: Vec<JobWire>,
  /// Extended subcompaction and tier metadata entries.
  #[icode(default)]
  pub job_ext_li: Vec<JobExtWire>,
  /// The header epoch is reserved but not yet published to workers.
  #[icode(default)]
  pub epoch_pending: bool,
}

#[derive(Encode)]
struct CompactionsBodyWireView<'a> {
  version: u64,
  next_job_id: u64,
  next_sst_id: u64,
  next_group_id: u64,
  min_wal_seq: u64,
  min_manifest_ver: u64,
  protected_sst_li: &'a [u64],
  jobs: Vec<JobWireView<'a>>,
  #[icode(default)]
  job_ext_li: Vec<JobExtWireView<'a>>,
  #[icode(default)]
  epoch_pending: bool,
}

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
  encode_head(rec, false)
}

pub(crate) fn encode_head(rec: &CompactionsRecord, epoch_pending: bool) -> CompactResult<Vec<u8>> {
  let state = &rec.state;
  if state.manifest_fence.compactor_epoch != state.epoch {
    return Err(CompactErr::StaleEpoch {
      expected: state.epoch,
      actual: state.manifest_fence.compactor_epoch,
    });
  }

  let jobs: Vec<JobWireView<'_>> = state
    .job_li
    .iter()
    .map(|job| JobWireView {
      id: job.id.get(),
      shard: job.shard.0,
      target_level: job.target_level,
      state: job.state as u8,
      input_sst_li: sst_slice_as_u64(&job.input_sst_li),
      output_sst_li: sst_slice_as_u64(&job.output_sst_li),
      worker_id: job.worker_id.as_deref(),
      epoch: job.epoch.0,
      manifest_ver: job.manifest_ver,
      published_manifest_ver: job.published_manifest_ver,
      heartbeat_ms: job.heartbeat_ms,
      err_msg: job.err_msg.as_deref(),
    })
    .collect();

  let job_ext_li: Vec<JobExtWireView<'_>> = rec
    .job_ext_li
    .iter()
    .map(|ext| {
      let tier_spec = ext.tier_spec.map(|t| {
        let (filter, filter_param) = filter_policy_to_wire(t.filter);
        TierSpecWire {
          block_size_byte: t.block_size_byte,
          compression: t.compression.tag(),
          filter,
          filter_param,
          range_digest_max_len: t.range_digest_max_len,
          small_sst_omit_filter: t.small_sst_omit_filter,
          key_domain: t.key_domain as u8,
        }
      });
      let checkpoint = ext.checkpoint.as_ref().map(|c| CheckpointWireView {
        resume_after_key: c.resume_after_key.as_deref(),
        flushed_output_sst_li: sst_slice_as_u64(&c.flushed_output_sst_li),
        processed_entry_cnt: c.processed_entry_cnt,
        flushed_byte: c.flushed_byte,
      });
      let input_level_li = ext
        .input_level_li
        .iter()
        .map(|&(level, sid)| LevelSstWire {
          level,
          sst_id: sid.0,
        })
        .collect();
      JobExtWireView {
        job_id: ext.job_id.get(),
        group_id: ext.group_id,
        part_idx: ext.part_idx,
        part_cnt: ext.part_cnt,
        key_range: KeyRangeWireView {
          start_key: ext.key_range.start_key.as_deref(),
          end_key: ext.key_range.end_key.as_deref(),
        },
        tier_spec,
        max_output_bytes: ext.max_output_bytes,
        can_drop_tombstones: ext.can_drop_tombstones,
        input_level_li,
        checkpoint,
        mvcc_gc: ext.mvcc_gc.map(|(epoch, ts)| (epoch.0, ts)),
      }
    })
    .collect();

  let wire = CompactionsBodyWireView {
    version: state.version,
    next_job_id: state.next_job_id,
    next_sst_id: rec.next_sst_id.max(1),
    next_group_id: rec.next_group_id.max(1),
    min_wal_seq: state.watermark.min_wal_seq,
    min_manifest_ver: state.watermark.min_manifest_ver,
    protected_sst_li: sst_slice_as_u64(&rec.protected_sst_li),
    jobs,
    job_ext_li,
    epoch_pending,
  };
  let body = icode::encode(&wire);
  let mut hdr = AcmpHeader::new(state.manifest_fence);

  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr.as_bytes()[..HEADER_CRC_COVER]);
  hasher.update(&body);
  hdr.crc32c = U32::new(hasher.finalize());

  let mut out = Vec::with_capacity(HEADER_LEN + body.len());
  out.extend_from_slice(hdr.as_bytes());
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes and verifies an `ACMP` CAS payload into [`CompactState`].
pub fn decode_state(raw: &[u8]) -> CompactResult<CompactState> {
  decode_record(raw).map(|rec| rec.state)
}

#[derive(Clone, Copy)]
pub(crate) enum HeadRead {
  Inspect,
  Update,
  Advance(Epoch),
}

/// Only the same explicit epoch request may resume a reserved head.
pub(crate) fn decode_head(raw: &[u8], mode: HeadRead) -> CompactResult<(CompactionsRecord, bool)> {
  let (rec, pending) = decode_frame(raw).map_err(AcmpCorruptKind::into_compact_err)?;
  if pending && !matches!(mode, HeadRead::Advance(epoch) if epoch == rec.state.epoch) {
    return Err(AcmpCorruptKind::EpochTransition(rec.state.epoch).into_compact_err());
  }
  Ok((rec, pending))
}

/// Decodes and verifies an `ACMP` CAS payload into [`CompactionsRecord`].
pub fn decode_record(raw: &[u8]) -> CompactResult<CompactionsRecord> {
  decode_record_detailed(raw).map_err(AcmpCorruptKind::into_compact_err)
}

/// Decodes and verifies an `ACMP` CAS payload, returning a structured [`AcmpCorruptKind`] on failure.
pub fn decode_record_detailed(raw: &[u8]) -> Result<CompactionsRecord, AcmpCorruptKind> {
  let (rec, pending) = decode_frame(raw)?;
  if pending {
    return Err(AcmpCorruptKind::EpochTransition(rec.state.epoch));
  }
  Ok(rec)
}

fn decode_frame(raw: &[u8]) -> Result<(CompactionsRecord, bool), AcmpCorruptKind> {
  let Ok((hdr, body)) = AcmpHeader::ref_from_prefix(raw) else {
    return Err(AcmpCorruptKind::TruncatedHeader {
      need: HEADER_LEN,
      got: raw.len(),
    });
  };
  if hdr.magic != COMPACTIONS_MAGIC {
    return Err(AcmpCorruptKind::InvalidMagic);
  }
  let expected_crc = hdr.crc32c.get();

  let mut hasher = Crc32cHasher::new();
  hasher.update(&hdr.as_bytes()[..HEADER_CRC_COVER]);
  hasher.update(body);
  let actual_crc = hasher.finalize();
  if actual_crc != expected_crc {
    return Err(AcmpCorruptKind::ChecksumMismatch {
      expected: expected_crc,
      actual: actual_crc,
    });
  }

  let ver = hdr.ver.get();
  if ver != COMPACTIONS_VER {
    return Err(AcmpCorruptKind::UnsupportedVersion {
      expected: COMPACTIONS_VER,
      actual: ver,
    });
  }
  let compactor_epoch = Epoch(hdr.compactor_epoch.get());
  let manifest_ver = hdr.manifest_ver.get();
  let min_l0_ulid_ms = hdr.min_l0_ulid_ms.get();

  let wire =
    icode::decode::<CompactionsBodyWire>(body).map_err(|_| AcmpCorruptKind::PayloadDecode)?;

  let protected_sst_li: Vec<SstId> = wire.protected_sst_li.into_iter().map(SstId).collect();
  let job_li = decode_jobs(wire.jobs)?;
  let job_ext_li = decode_ext_li(wire.job_ext_li)?;

  let rec = CompactionsRecord {
    state: CompactState {
      version: wire.version,
      epoch: compactor_epoch,
      manifest_fence: CompactionManifestFence {
        compactor_epoch,
        manifest_ver,
        min_l0_ulid_ms,
      },
      next_job_id: wire.next_job_id,
      job_li,
      watermark: GcWatermark {
        min_wal_seq: wire.min_wal_seq,
        min_manifest_ver: wire.min_manifest_ver,
      },
    },
    protected_sst_li,
    next_sst_id: wire.next_sst_id.max(1),
    next_group_id: wire.next_group_id.max(1),
    job_ext_li,
  };
  Ok((rec, wire.epoch_pending))
}

fn decode_jobs(jobs_raw: Vec<JobWire>) -> Result<Vec<CompactionJob>, AcmpCorruptKind> {
  let mut job_li = Vec::with_capacity(jobs_raw.len());
  for j in jobs_raw {
    let id = JobId::new(j.id).ok_or(AcmpCorruptKind::InvalidJobId)?;
    let state =
      CompactionJobState::from_tag(j.state).ok_or(AcmpCorruptKind::InvalidJobState(j.state))?;
    job_li.push(CompactionJob {
      id,
      shard: ShardId::new(j.shard),
      input_sst_li: j.input_sst_li.into_iter().map(SstId).collect(),
      output_sst_li: j.output_sst_li.into_iter().map(SstId).collect(),
      target_level: j.target_level,
      state,
      worker_id: j.worker_id.map(String::into_boxed_str),
      epoch: Epoch(j.epoch),
      manifest_ver: j.manifest_ver,
      published_manifest_ver: j.published_manifest_ver,
      heartbeat_ms: j.heartbeat_ms,
      err_msg: j.err_msg.map(String::into_boxed_str),
    });
  }
  Ok(job_li)
}

fn decode_ext_li(ext_raw: Vec<JobExtWire>) -> Result<Vec<JobExtMeta>, AcmpCorruptKind> {
  let mut out = Vec::with_capacity(ext_raw.len());
  for ext in ext_raw {
    let job_id = JobId::new(ext.job_id).ok_or(AcmpCorruptKind::InvalidJobId)?;
    let key_range = CompactionRange {
      start_key: ext.key_range.start_key,
      end_key: ext.key_range.end_key,
    };
    let tier_spec = match ext.tier_spec {
      None => None,
      Some(t) => {
        let compression = match CodecKind::from_tag(t.compression) {
          Ok(CodecKind::Raw) => CodecKind::Raw,
          Ok(CodecKind::Lz4Fast) => CodecKind::Lz4Fast,
          Ok(CodecKind::MzstdFrame) => CodecKind::MzstdFrame,
          Ok(CodecKind::MzstdSolidSubBlock) | Err(_) => {
            return Err(AcmpCorruptKind::InvalidTierTag);
          }
        };
        Some(JobTierSpec {
          block_size_byte: t.block_size_byte,
          compression,
          filter: filter_policy_from_wire(t.filter, t.filter_param)?,
          range_digest_max_len: t.range_digest_max_len,
          small_sst_omit_filter: t.small_sst_omit_filter,
          key_domain: FilterKeyDomain::from_tag(t.key_domain)
            .map_err(|_| AcmpCorruptKind::InvalidTierTag)?,
        })
      }
    };
    key_range
      .validate_subcompaction_boundary(JobTierSpec::domain(tier_spec))
      .map_err(|_| AcmpCorruptKind::InvalidKeyRange)?;
    let checkpoint = ext.checkpoint.map(|c| SubcompactionCheckpoint {
      resume_after_key: c.resume_after_key,
      flushed_output_sst_li: c.flushed_output_sst_li.into_iter().map(SstId).collect(),
      processed_entry_cnt: c.processed_entry_cnt,
      flushed_byte: c.flushed_byte,
    });
    let input_level_li = ext
      .input_level_li
      .into_iter()
      .map(|entry| (entry.level, SstId(entry.sst_id)))
      .collect();
    out.push(JobExtMeta {
      job_id,
      group_id: ext.group_id,
      part_idx: ext.part_idx,
      part_cnt: ext.part_cnt,
      key_range,
      tier_spec,
      max_output_bytes: ext.max_output_bytes,
      can_drop_tombstones: ext.can_drop_tombstones,
      input_level_li,
      checkpoint,
      mvcc_gc: ext.mvcc_gc.map(|(epoch, ts)| (Epoch(epoch), ts)),
    });
  }
  Ok(out)
}
