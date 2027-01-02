//! Unified `AnyFrame v1` + strict `icode::decode_exact` codec for `.compactions` CAS objects
//! (`ACMP`, `COMPACTIONS_VER = 9`).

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
use icode::{Decode, Encode};

use crate::{
  frame::{
    ANYFRAME_HDR_LEN, FrameError, INCOMPAT_CANONICAL_STRICT, decode_anyframe, encode_anyframe,
  },
  subtask::{CompactionRange, JobExtMeta, JobTierSpec, SubcompactionCheckpoint},
};

/// Four-byte format magic for `.compactions` objects.
pub const COMPACTIONS_MAGIC: [u8; 4] = *b"ACMP";
/// Supported `AnyFrame v1` format version for `.compactions` CAS bodies.
pub const COMPACTIONS_VER: u16 = 9;
/// Fixed `AnyFrame v1` header length in bytes.
pub const HEADER_LEN: usize = ANYFRAME_HDR_LEN;

const MAX_ACMP_PAYLOAD_BYTES: usize = 64 * 1024 * 1024;

const _: () = {
  assert!(size_of::<SstId>() == size_of::<u64>());
  assert!(align_of::<SstId>() == align_of::<u64>());
};

#[inline]
const fn sst_slice_as_u64(s: &[SstId]) -> &[u64] {
  // SAFETY: `SstId` is `#[repr(transparent)]` over `u64` (verified by compile-time assertions
  // above), so `[SstId]` and `[u64]` have identical size, alignment, and element layout.
  unsafe { slice::from_raw_parts(s.as_ptr().cast::<u64>(), s.len()) }
}

/// Detailed reason explaining why decoding an `ACMP` CAS frame failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AcmpCorruptKind {
  /// Input buffer is shorter than [`HEADER_LEN`] or declared `payload_len`.
  TruncatedHeader {
    /// Minimum header size required (`HEADER_LEN`).
    need: usize,
    /// Actual byte length supplied.
    got: usize,
  },
  /// Leading four bytes do not match [`COMPACTIONS_MAGIC`].
  InvalidMagic,
  /// Castagnoli CRC32C check over header or payload failed.
  ChecksumMismatch {
    /// Stored checksum in `AnyFrame v1` header.
    expected: u32,
    /// Computed CRC32C checksum.
    actual: u32,
  },
  /// Header version field does not match [`COMPACTIONS_VER`].
  UnsupportedVersion {
    /// Expected version ([`COMPACTIONS_VER`]).
    expected: u16,
    /// Actual version recorded in header.
    actual: u16,
  },
  /// `AnyFrame v1` header invariants, unknown `incompat_flags`, or trailing bytes rejected.
  InvalidFrame,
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
  /// Decoded output SST stats carried an invalid `SstId` or inconsistent tombstone counts.
  InvalidOutputStats,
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
      Self::InvalidFrame => f.write_str("invalid ACMP AnyFrame v1 envelope"),
      Self::EpochTransition(epoch) => write!(f, "ACMP epoch {} transition pending", epoch.0),
      Self::PayloadDecode => f.write_str("corrupt ACMP icode payload"),
      Self::InvalidJobId => f.write_str("invalid zero JobId in ACMP record"),
      Self::InvalidJobState(tag) => write!(f, "invalid job state tag {tag} in ACMP record"),
      Self::InvalidKeyRange => f.write_str("invalid key range in ACMP job extension"),
      Self::InvalidTierTag => f.write_str("invalid tier spec tag in ACMP job extension"),
      Self::InvalidOutputStats => f.write_str("invalid output SST stats in ACMP record"),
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
      | Self::InvalidFrame
      | Self::PayloadDecode
      | Self::InvalidOutputStats => CompactErr::CorruptFormat,
      Self::EpochTransition(_) => CompactErr::Unavailable(self.to_string().into()),
      Self::InvalidJobId
      | Self::InvalidJobState(_)
      | Self::InvalidKeyRange
      | Self::InvalidTierTag => CompactErr::InvalidInput(Box::from(self.to_string())),
    }
  }
}

/// Named `icode` wire representation of [`CompactionRange`] requiring full-field decoding.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct KeyRangeWire {
  /// Inclusive start user key bound.
  pub start_key: Option<Vec<u8>>,
  /// Exclusive end user key bound.
  pub end_key: Option<Vec<u8>>,
}

#[derive(Encode)]
struct KeyRangeWireView<'a> {
  start_key: Option<&'a [u8]>,
  end_key: Option<&'a [u8]>,
}

/// Named `icode` wire representation of [`JobTierSpec`] requiring full-field decoding.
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

/// Named `icode` wire representation of [`SubcompactionCheckpoint`] requiring full-field decoding.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct CheckpointWire {
  /// Largest flushed user key covered by checkpoint outputs.
  pub resume_after_key: Option<Vec<u8>>,
  /// Output SST identifiers durably written so far.
  pub flushed_output_sst_li: Vec<u64>,
  /// Count of deduplicated entries flushed so far.
  pub processed_entry_cnt: u64,
  /// Cumulative encoded bytes flushed so far.
  pub flushed_byte: u64,
}

#[derive(Encode)]
struct CheckpointWireView<'a> {
  resume_after_key: Option<&'a [u8]>,
  flushed_output_sst_li: &'a [u64],
  processed_entry_cnt: u64,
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

/// Named `icode` wire representation of persisted output SST entry/tombstone counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Encode, Decode)]
pub struct OutputSstStatsWire {
  /// Output SST numeric identifier.
  pub sst_id: u64,
  /// Total entries written into the output SST.
  pub entry_cnt: u64,
  /// Total physical + logical tombstones in the output SST.
  pub tombstone_cnt: u64,
  /// Logical MVCC tombstones (`0x00`/`0x02`) in the output SST.
  pub mvcc_tombstone_cnt: u64,
}

/// Persisted output SST entry and tombstone counts embedded in [`CompactionsRecord`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OutputSstStatsMeta {
  /// Output SST identifier.
  pub sst_id: SstId,
  /// Total entries written into the output SST.
  pub entry_cnt: u64,
  /// Total physical + logical tombstones in the output SST.
  pub tombstone_cnt: u64,
  /// Logical MVCC tombstones (`0x00`/`0x02`) in the output SST.
  pub mvcc_tombstone_cnt: u64,
}

/// Named `icode` wire representation of [`JobExtMeta`] requiring full-field decoding.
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
  pub checkpoint: Option<CheckpointWire>,
  /// Optional (compactor epoch, GC safe point) bound to this job.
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
  checkpoint: Option<CheckpointWireView<'a>>,
  mvcc_gc: Option<(u64, u64)>,
}

/// Named `icode` wire representation of [`CompactionJob`] requiring full-field decoding.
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
  err_msg: Option<&'a str>,
}

/// Named `icode` root payload for [`COMPACTIONS_VER`] `.compactions` CAS bodies.
#[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
pub struct CompactionsBodyWire {
  /// Authoritative compactor epoch bound to this head.
  pub compactor_epoch: u64,
  /// Manifest edit sequence fence bound to this head.
  pub manifest_ver: u64,
  /// Monotonic L0 ULID millisecond fence bound to this head.
  pub min_l0_ulid_ms: u64,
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
  pub job_ext_li: Vec<JobExtWire>,
  /// In-flight output SST tombstone accounting entries.
  pub output_stats_li: Vec<OutputSstStatsWire>,
  /// The header epoch is reserved but not yet published to workers.
  pub epoch_pending: bool,
}

#[derive(Encode)]
struct CompactionsBodyWireView<'a> {
  compactor_epoch: u64,
  manifest_ver: u64,
  min_l0_ulid_ms: u64,
  version: u64,
  next_job_id: u64,
  next_sst_id: u64,
  next_group_id: u64,
  min_wal_seq: u64,
  min_manifest_ver: u64,
  protected_sst_li: &'a [u64],
  jobs: Vec<JobWireView<'a>>,
  job_ext_li: Vec<JobExtWireView<'a>>,
  output_stats_li: Vec<OutputSstStatsWire>,
  epoch_pending: bool,
}

/// Persisted `.compactions` CAS record combining [`CompactState`], SST pins, monotonic IDs, and
/// subcompaction/tier/output-stats metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionsRecord {
  /// Authoritative SPI coordinator state (including fence fields).
  pub state: CompactState,
  /// Explicit SST pins protected from garbage collection.
  pub protected_sst_li: Vec<SstId>,
  /// Monotonic next output SST ID persisted alongside `.compactions` CAS versions.
  pub next_sst_id: u64,
  /// Monotonic next subcompaction group identifier.
  pub next_group_id: u64,
  /// Per-job extended metadata (range bounds, tier spec, incremental checkpoints).
  pub job_ext_li: Vec<JobExtMeta>,
  /// Per-output SST entry/tombstone counts pending Manifest publish.
  pub output_stats_li: Vec<OutputSstStatsMeta>,
}

impl Default for CompactionsRecord {
  fn default() -> Self {
    Self {
      state: CompactState::default(),
      protected_sst_li: Vec::new(),
      next_sst_id: 1,
      next_group_id: 1,
      job_ext_li: Vec::new(),
      output_stats_li: Vec::new(),
    }
  }
}

/// Encodes `state` into an `ACMP` CAS payload.
pub fn encode_state(state: &CompactState) -> CompactResult<Vec<u8>> {
  let rec = CompactionsRecord {
    state: state.clone(),
    ..CompactionsRecord::default()
  };
  encode_record(&rec)
}

/// Encodes a full [`CompactionsRecord`] into an `ACMP` `AnyFrame v1` envelope via `icode`.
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

  let output_stats_li: Vec<OutputSstStatsWire> = rec
    .output_stats_li
    .iter()
    .map(|s| OutputSstStatsWire {
      sst_id: s.sst_id.0,
      entry_cnt: s.entry_cnt,
      tombstone_cnt: s.tombstone_cnt,
      mvcc_tombstone_cnt: s.mvcc_tombstone_cnt,
    })
    .collect();

  let wire = CompactionsBodyWireView {
    compactor_epoch: state.manifest_fence.compactor_epoch.0,
    manifest_ver: state.manifest_fence.manifest_ver,
    min_l0_ulid_ms: state.manifest_fence.min_l0_ulid_ms,
    version: state.version,
    next_job_id: state.next_job_id,
    next_sst_id: rec.next_sst_id.max(1),
    next_group_id: rec.next_group_id.max(1),
    min_wal_seq: state.watermark.min_wal_seq,
    min_manifest_ver: state.watermark.min_manifest_ver,
    protected_sst_li: sst_slice_as_u64(&rec.protected_sst_li),
    jobs,
    job_ext_li,
    output_stats_li,
    epoch_pending,
  };
  let body = icode::encode(&wire);
  encode_anyframe(COMPACTIONS_MAGIC, COMPACTIONS_VER, &body).map_err(CompactErr::from)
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

fn map_frame_err(raw_len: usize, err: FrameError) -> AcmpCorruptKind {
  match err {
    FrameError::Truncated => AcmpCorruptKind::TruncatedHeader {
      need: HEADER_LEN,
      got: raw_len,
    },
    FrameError::MagicMismatch => AcmpCorruptKind::InvalidMagic,
    FrameError::HeaderChecksumMismatch { expected, actual }
    | FrameError::PayloadChecksumMismatch { expected, actual } => {
      AcmpCorruptKind::ChecksumMismatch { expected, actual }
    }
    FrameError::UnsupportedVersion { expected, actual } => {
      AcmpCorruptKind::UnsupportedVersion { expected, actual }
    }
    FrameError::UnknownIncompatFlags(_)
    | FrameError::InvalidHeader
    | FrameError::TrailingBytes
    | FrameError::PayloadTooLarge => AcmpCorruptKind::InvalidFrame,
  }
}

fn decode_frame(raw: &[u8]) -> Result<(CompactionsRecord, bool), AcmpCorruptKind> {
  let frame = decode_anyframe(
    raw,
    COMPACTIONS_MAGIC,
    COMPACTIONS_VER,
    INCOMPAT_CANONICAL_STRICT,
    MAX_ACMP_PAYLOAD_BYTES,
  )
  .map_err(|err| map_frame_err(raw.len(), err))?;

  let wire = icode::decode_exact::<CompactionsBodyWire>(frame.payload)
    .map_err(|_| AcmpCorruptKind::PayloadDecode)?;

  let compactor_epoch = Epoch(wire.compactor_epoch);
  let protected_sst_li: Vec<SstId> = wire.protected_sst_li.into_iter().map(SstId).collect();
  let job_li = decode_jobs(wire.jobs)?;
  let job_ext_li = decode_ext_li(wire.job_ext_li)?;
  let output_stats_li = decode_output_stats(wire.output_stats_li)?;

  let rec = CompactionsRecord {
    state: CompactState {
      version: wire.version,
      epoch: compactor_epoch,
      manifest_fence: CompactionManifestFence {
        compactor_epoch,
        manifest_ver: wire.manifest_ver,
        min_l0_ulid_ms: wire.min_l0_ulid_ms,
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
    output_stats_li,
  };
  Ok((rec, wire.epoch_pending))
}

fn decode_output_stats(
  raw: Vec<OutputSstStatsWire>,
) -> Result<Vec<OutputSstStatsMeta>, AcmpCorruptKind> {
  let mut out = Vec::with_capacity(raw.len());
  for s in raw {
    if s.sst_id == 0 || s.tombstone_cnt > s.entry_cnt || s.mvcc_tombstone_cnt > s.tombstone_cnt {
      return Err(AcmpCorruptKind::InvalidOutputStats);
    }
    out.push(OutputSstStatsMeta {
      sst_id: SstId(s.sst_id),
      entry_cnt: s.entry_cnt,
      tombstone_cnt: s.tombstone_cnt,
      mvcc_tombstone_cnt: s.mvcc_tombstone_cnt,
    });
  }
  Ok(out)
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
