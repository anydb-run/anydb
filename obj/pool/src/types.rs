//! Configuration, lifecycle state, placement metadata, and codec dispatch for EC pools.

use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  time::Duration,
};

use anydb_obj_ec::{EcCodec, EcProfile};
use anydb_spi_obj::{Checksum, ChecksumAlg, CodecKind, ObjKey, StreamClass};
use anydb_spi_type::{Epoch, PoolId, SetId};

use crate::{
  error::{PoolErr, PoolResult},
  health::HealthCfg,
};

/// Default logical chunk size for hot objects (512 KiB = 2 * 256 KiB) before compression and EC striping.
pub const DEFAULT_HOT_CHUNK_BYTE: usize = 512 * 1024;
/// Reserved cold-tier logical chunk size hook (1536 KiB = 6 * 256 KiB).
pub const DEFAULT_COLD_CHUNK_BYTE: usize = 1536 * 1024;
/// Maximum payload size stored inline inside pool catalog metadata without EC shard fan-out (16 KiB).
pub const MAX_INLINE_ITEM_BYTES: usize = 16 * 1024;
/// Phase-1 erasure coding algorithm identifier (`ec_simd` Cauchy Reed-Solomon = 1).
pub const POOL_ALG_EC_SIMD: u8 = 1;
/// Reserved pool stripe header flag for Phase-2 envelope encryption (`G06`, written as 0 in Phase 1).
pub const POOL_STRIPE_FLAG_ENCRYPTED: u8 = 1 << 0;
/// Default storage class / tier label attached to pools when unspecified.
pub const DEFAULT_POOL_TIER: &str = "standard";
/// Default soft ceiling on `data_cnt + parity_cnt` per pool.
pub const DEFAULT_MAX_EC_WIDTH: u16 = 32;
/// Protocol hard ceiling on `data_cnt + parity_cnt` (GF(2^8) limit).
pub const HARD_MAX_EC_WIDTH: u16 = 255;

/// Storage placement tier across the 3-tier object size boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjStorageTier {
  /// Small payload (`<= 16 KiB`) eligible for metadata inlining or `blob_pack` aggregation.
  Inline,
  /// Medium payload (`16 KiB + 1 ..= 1 MiB`) routed through `blob_pack` contiguous volumes.
  Packed,
  /// Large payload (`> 1 MiB`) stored as stripe-aligned EC chunks.
  ErasureCoded,
}

/// Classifies `size_bytes` into its 3-tier storage placement policy (`<= 16 KiB`, `16 KiB..=1 MiB`, `> 1 MiB`).
#[inline]
#[must_use]
pub const fn classify_obj_tier(size_bytes: usize) -> ObjStorageTier {
  if size_bytes <= MAX_INLINE_ITEM_BYTES {
    ObjStorageTier::Inline
  } else if size_bytes <= 1024 * 1024 {
    ObjStorageTier::Packed
  } else {
    ObjStorageTier::ErasureCoded
  }
}

/// Computes an effective chunk limit dynamically aligned to an integer multiple of `profile.stripe_byte`.
#[inline]
#[must_use]
pub const fn chunk_limit_for_profile(profile: EcProfile, stream_class: StreamClass) -> usize {
  let base = match stream_class {
    StreamClass::ColdRepack => DEFAULT_COLD_CHUNK_BYTE,
    _ => DEFAULT_HOT_CHUNK_BYTE,
  };
  let stripe = profile.stripe_byte as usize;
  if stripe == 0 {
    return base;
  }
  if base <= stripe {
    stripe
  } else {
    (base / stripe) * stripe
  }
}

/// Online lifecycle state of an erasure-coded storage pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum PoolState {
  /// Accepts both new writes and reads.
  #[default]
  Active = 1,
  /// Rejects new writes while continuing to serve reads for existing objects.
  Draining = 2,
  /// Fully retired; rejects both writes and reads.
  Decommissioned = 3,
}

impl PoolState {
  /// Returns the canonical wire/catalog byte tag for this state.
  #[inline]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Parses a catalog byte tag into [`PoolState`].
  pub fn from_tag(tag: u8) -> PoolResult<Self> {
    match tag {
      1 => Ok(Self::Active),
      2 => Ok(Self::Draining),
      3 => Ok(Self::Decommissioned),
      other => Err(PoolErr::InvalidProfile(
        format!("unknown pool state tag {other}").into(),
      )),
    }
  }
}

impl Display for PoolState {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    match self {
      Self::Active => f.write_str("active"),
      Self::Draining => f.write_str("draining"),
      Self::Decommissioned => f.write_str("decommissioned"),
    }
  }
}

/// Cluster-wide pool runtime configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClusterCfg {
  /// Default checksum algorithm applied to newly written objects.
  pub checksum_alg: ChecksumAlg,
  /// Maximum allowed `data_cnt + parity_cnt` per pool (capped at [`HARD_MAX_EC_WIDTH`]).
  pub max_ec_width: u16,
  /// Slow-drive and consecutive-fault circuit breaker settings.
  pub health: HealthCfg,
  /// Per-drive hard read timeout before aborting stalled I/O and recording a fault.
  pub read_timeout: Duration,
  /// Optional delay before launching hedged parity reads (`None` uses `health.slow_threshold`).
  pub hedge_delay: Option<Duration>,
  /// Grace window keeping deleted/overwritten EC shards until in-flight readers drain.
  pub gc_grace: Duration,
}

impl Default for ClusterCfg {
  fn default() -> Self {
    Self {
      checksum_alg: ChecksumAlg::default(),
      max_ec_width: DEFAULT_MAX_EC_WIDTH,
      health: HealthCfg::default(),
      read_timeout: Duration::from_secs(2),
      hedge_delay: None,
      gc_grace: Duration::from_secs(30),
    }
  }
}

/// Constructs a `1+0` single-drive bypass profile without invoking `ec_simd`.
#[inline]
pub const fn single_drive_profile(stripe_byte: u32) -> EcProfile {
  EcProfile {
    data_cnt: 1,
    parity_cnt: 0,
    stripe_byte,
  }
}

/// Per-pool encoding strategy supporting `1+0` direct bypass and arbitrary `K+M` Cauchy RS.
#[derive(Debug, Clone)]
pub(crate) enum PoolCodec {
  Direct { stripe_byte: u32 },
  Ec(EcCodec),
}

impl PoolCodec {
  pub(crate) fn profile(&self) -> EcProfile {
    match self {
      Self::Direct { stripe_byte } => single_drive_profile(*stripe_byte),
      Self::Ec(codec) => codec.profile(),
    }
  }

  pub(crate) fn write_quorum(&self) -> usize {
    match self {
      Self::Direct { .. } => 1,
      Self::Ec(codec) => {
        let p = codec.profile();
        usize::from(p.data_cnt) + usize::from(p.data_cnt == p.parity_cnt)
      }
    }
  }

  pub(crate) fn encode(&self, data: &[u8]) -> PoolResult<Vec<Vec<u8>>> {
    match self {
      Self::Direct { .. } => Ok(vec![data.to_vec()]),
      Self::Ec(codec) => Ok(codec.encode(data)?),
    }
  }

  pub(crate) fn reconstruct_data(
    &self,
    shard_li: &mut [Option<Vec<u8>>],
    orig_len: usize,
  ) -> PoolResult<Vec<u8>> {
    match self {
      Self::Direct { .. } => {
        let Some(buf) = shard_li.first_mut().and_then(Option::take) else {
          return Err(PoolErr::Ec(anydb_obj_ec::EcErr::TooManyMissing {
            missing: 1,
            max_parity: 0,
          }));
        };
        if buf.len() != orig_len {
          return Err(PoolErr::Ec(anydb_obj_ec::EcErr::ShardLenMismatch));
        }
        Ok(buf)
      }
      Self::Ec(codec) => Ok(codec.reconstruct_data_only(shard_li, orig_len)?),
    }
  }
}

/// Validates an explicit per-pool `K+M` profile against soft and hard width bounds.
///
/// Allows `K >= 1`, `M >= 0` (`M = 0` restricted to `1+0`), removes `K >= M`
/// restriction so `1+2` triple-replica style pools are supported, and enforces
/// `K + M <= max_width <= 255`.
pub(crate) fn validate_pool_profile(profile: EcProfile, max_width: u16) -> PoolResult<PoolCodec> {
  if profile.data_cnt == 0 {
    return Err(PoolErr::InvalidProfile("data_cnt must be >= 1".into()));
  }
  if profile.stripe_byte < 64
    || !profile
      .stripe_byte
      .is_multiple_of(u32::from(profile.data_cnt))
  {
    return Err(PoolErr::InvalidProfile(
      format!(
        "stripe_byte {} must be >= 64 and divisible by data_cnt {}",
        profile.stripe_byte, profile.data_cnt
      )
      .into(),
    ));
  }
  if profile.parity_cnt == 0 {
    if profile.data_cnt != 1 {
      return Err(PoolErr::InvalidProfile(
        format!(
          "parity_cnt = 0 is only permitted for 1+0 bypass, got {}+0",
          profile.data_cnt
        )
        .into(),
      ));
    }
    return Ok(PoolCodec::Direct {
      stripe_byte: profile.stripe_byte,
    });
  }
  let total = u16::from(profile.data_cnt) + u16::from(profile.parity_cnt);
  let limit = max_width.min(HARD_MAX_EC_WIDTH);
  if total > limit || total > HARD_MAX_EC_WIDTH {
    return Err(PoolErr::InvalidProfile(
      format!("pool width {total} exceeds configured max_ec_width {limit}").into(),
    ));
  }
  let codec = EcCodec::new(profile)?;
  Ok(PoolCodec::Ec(codec))
}

/// Single storage drive participating in an erasure set.
#[derive(Debug, Clone)]
pub struct DriveSpec<B> {
  /// Stable unique endpoint identifier for this drive.
  pub endpoint: Box<str>,
  /// Whether this drive is currently reachable.
  pub online: bool,
  /// Backing per-core object store handle.
  pub store: B,
}

impl<B> DriveSpec<B> {
  /// Constructs a healthy drive descriptor.
  pub fn new(endpoint: impl Into<Box<str>>, store: B) -> Self {
    Self {
      endpoint: endpoint.into(),
      online: true,
      store,
    }
  }
}

/// Fixed-width erasure set holding exactly `data_cnt + parity_cnt` drives.
#[derive(Debug, Clone)]
pub struct ErasureSetCfg<B> {
  /// Identifier unique within its owning pool.
  pub set_id: SetId,
  /// Ordered drives backing data shards `0..data_cnt` and parity shards `data_cnt..total`.
  pub drive_li: Vec<DriveSpec<B>>,
}

/// Interleaves per-host drive lists round-robin by drive slot across hosts.
///
/// For 3 hosts with 2 drives each (`[h1:[d0,d1], h2:[d0,d1], h3:[d0,d1]]`),
/// produces `[h1#d0, h2#d0, h3#d0, h1#d1, h2#d1, h3#d1]`, ensuring losing any
/// single host drops at most 1 drive per stripe half (e.g. 4 of 6 slots remain).
#[must_use]
pub fn interleave_host_drives<B>(host_drive_li: Vec<Vec<DriveSpec<B>>>) -> Vec<DriveSpec<B>> {
  let max_drives = host_drive_li.iter().map(Vec::len).max().unwrap_or(0);
  let total_drives: usize = host_drive_li.iter().map(Vec::len).sum();
  let mut out = Vec::with_capacity(total_drives);
  let mut iter_li: Vec<_> = host_drive_li
    .into_iter()
    .map(IntoIterator::into_iter)
    .collect();
  for _ in 0..max_drives {
    for iter in &mut iter_li {
      if let Some(drive) = iter.next() {
        out.push(drive);
      }
    }
  }
  out
}

/// Builds an [`ErasureSetCfg`] with host-interleaved drive placement.
pub fn host_interleaved_set<B>(
  set_id: SetId,
  host_drive_li: Vec<Vec<DriveSpec<B>>>,
) -> PoolResult<ErasureSetCfg<B>> {
  if host_drive_li.is_empty() {
    return Err(PoolErr::EmptyConfig);
  }
  let drive_li = interleave_host_drives(host_drive_li);
  if drive_li.is_empty() {
    return Err(PoolErr::EmptyConfig);
  }
  Ok(ErasureSetCfg { set_id, drive_li })
}

/// Immutable erasure-coded storage pool descriptor.
#[derive(Debug, Clone)]
pub struct PoolCfg<B> {
  /// Unique identifier for this pool.
  pub pool_id: PoolId,
  /// Erasure coding layout fixed for the lifetime of this pool.
  pub profile: EcProfile,
  /// Relative write weight used when routing new objects (`0` drains writes).
  pub weight: u32,
  /// Optional storage class tier label (defaults to `standard`).
  pub tier: Box<str>,
  /// Erasure sets owned by this pool.
  pub set_li: Vec<ErasureSetCfg<B>>,
}

impl<B> PoolCfg<B> {
  /// Constructs a pool descriptor with the default `standard` tier label.
  pub fn new(
    pool_id: PoolId,
    profile: EcProfile,
    weight: u32,
    set_li: Vec<ErasureSetCfg<B>>,
  ) -> Self {
    Self {
      pool_id,
      profile,
      weight,
      tier: DEFAULT_POOL_TIER.into(),
      set_li,
    }
  }

  /// Overrides the pool storage tier label.
  pub fn with_tier(mut self, tier: impl Into<Box<str>>) -> Self {
    self.tier = tier.into();
    self
  }
}

/// Placement metadata enabling in-place reads after online pool expansion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObjLocator {
  /// Pool where the object shards live.
  pub pool_id: PoolId,
  /// Erasure set inside `pool_id` where the object shards live.
  pub set_id: SetId,
  /// Locked `K+M` layout recorded with this object version.
  pub profile: EcProfile,
  /// Original unpadded payload length in bytes.
  pub orig_len: u64,
  /// Deterministic content/version tag.
  pub etag: u64,
  /// Algorithm-tagged checksum over the full original payload.
  pub checksum: Checksum,
  /// Fencing epoch recorded with the write.
  pub epoch: Epoch,
  /// Monotonic object version assigned by the pool cluster.
  pub version: u64,
  /// Compression codec recorded with the logical object.
  pub codec: CodecKind,
  /// High-entropy hint preserved for tiering/repack.
  pub high_entropy_hint: bool,
  /// Lifecycle stream classification assigned on write.
  pub stream_class: StreamClass,
}

/// Per-chunk compression and post-compression CRC32C verification metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkMeta {
  /// Original uncompressed length of this logical chunk in bytes.
  pub raw_len: u32,
  /// Stored compressed (or raw fallback) byte length encoded into EC shards.
  pub stored_len: u32,
  /// Post-compression CRC32C verified after EC reconstruction and before decompression.
  pub stored_crc32c: u32,
  /// Compression codec applied to this chunk.
  pub codec: CodecKind,
  /// Caller or entropy-probed high-entropy flag for this chunk.
  pub high_entropy_hint: bool,
  /// Reserved `TierProfile` identifier hook (`0` = default hot tier).
  pub tier_id: u16,
  /// Reserved shared Zstd dictionary identifier hook (`0` = none).
  pub dict_id: u32,
}

/// Validated candidate pool waiting for atomic routing table swap.
#[derive(Debug)]
pub struct ExpandTicket<B> {
  pub(crate) expected_gen: u64,
  pub(crate) cfg: PoolCfg<B>,
}

/// Authoritative dual-view logical-vs-physical pool storage telemetry (`S11`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolStorageStats {
  /// Number of live ordinary EC objects tracked across the catalog (excludes pack containers).
  pub live_obj_cnt: u64,
  /// Logical uncompressed user object bytes across live ordinary EC objects.
  pub logical_bytes: u64,
  /// Post-compression stored payload bytes before EC striping (ordinary EC objects).
  pub stored_bytes: u64,
  /// Physical shard bytes encoded across all data and parity drives (ordinary EC objects).
  pub physical_shard_bytes: u64,
  /// Cumulative physical pack volume bytes across tracked packs.
  pub pack_total_bytes: u64,
  /// Live needle bytes inside tracked pack volumes.
  pub pack_live_bytes: u64,
  /// Total logical bytes referenced across dedup-tracked blobs.
  pub dedup_logical_bytes: u64,
  /// Unique deduplicated blob bytes stored once.
  pub dedup_unique_bytes: u64,
}

impl PoolStorageStats {
  /// Ratio of post-compression stored bytes over logical uncompressed bytes (`stored / logical`).
  #[must_use]
  pub fn compression_ratio(&self) -> f64 {
    if self.logical_bytes == 0 {
      1.0
    } else {
      self.stored_bytes as f64 / self.logical_bytes as f64
    }
  }

  /// Ratio of EC physical shard bytes over post-compression stored bytes (`physical / stored`).
  #[must_use]
  pub fn erasure_amplification(&self) -> f64 {
    if self.stored_bytes == 0 {
      1.0
    } else {
      self.physical_shard_bytes as f64 / self.stored_bytes as f64
    }
  }

  /// End-to-end physical-vs-logical storage amplification (`physical / logical`).
  #[must_use]
  pub fn overall_space_amplification(&self) -> f64 {
    if self.logical_bytes == 0 {
      1.0
    } else {
      self.physical_shard_bytes as f64 / self.logical_bytes as f64
    }
  }

  /// Fraction of live needle bytes inside tracked pack volumes (`pack_live / pack_total`).
  #[must_use]
  pub fn pack_survival_ratio(&self) -> f64 {
    if self.pack_total_bytes == 0 {
      1.0
    } else {
      self.pack_live_bytes as f64 / self.pack_total_bytes as f64
    }
  }

  /// Content-addressable deduplication space reduction (`dedup_logical / dedup_unique`).
  #[must_use]
  pub fn blob_dedup_ratio(&self) -> f64 {
    if self.dedup_unique_bytes == 0 {
      1.0
    } else {
      self.dedup_logical_bytes as f64 / self.dedup_unique_bytes as f64
    }
  }
}

/// Chunk-level shard layout resolved for background EC healing (`SY1_43`).
#[derive(Debug, Clone)]
pub struct EcChunkHealSpec {
  /// Zero-based logical chunk index.
  pub chunk_idx: usize,
  /// Post-compression stored length passed to `EcCodec::reconstruct_shards`.
  pub stored_len: usize,
  /// Ordered shard keys aligned 1-to-1 with [`EcObjHealPlan::drive_li`].
  pub shard_key_li: Vec<ObjKey>,
}

/// Resolved erasure-set heal plan for one live non-inline object (`SY1_43`).
#[derive(Debug, Clone)]
pub struct EcObjHealPlan<B> {
  /// Committed catalog version of the object.
  pub version: u64,
  /// Erasure profile governing all chunks of the object.
  pub profile: EcProfile,
  /// Ordered erasure-set drives (length equals `profile.total_cnt()`).
  pub drive_li: Vec<B>,
  /// `true` when every drive in the erasure set is configured online.
  pub all_online: bool,
  /// `true` when every drive is online and not circuit-broken.
  pub all_healthy: bool,
  /// Ordered chunk specifications to scrub or repair.
  pub chunks: Vec<EcChunkHealSpec>,
}

pub(crate) fn entry_storage_metrics(
  profile: EcProfile,
  chunks: &[ChunkMeta],
  inline_len: Option<usize>,
) -> (u64, u64) {
  if let Some(len) = inline_len {
    let n = len as u64;
    return (n, n);
  }
  let mut stored = 0_u64;
  let mut phys = 0_u64;
  let direct = profile.data_cnt == 1 && profile.parity_cnt == 0;
  let total_shards = u64::from(profile.data_cnt).saturating_add(u64::from(profile.parity_cnt));
  for c in chunks {
    let slen = u64::from(c.stored_len);
    stored = stored.saturating_add(slen);
    let c_phys = if direct {
      slen
    } else {
      profile.shard_len(slen).saturating_mul(total_shards)
    };
    phys = phys.saturating_add(c_phys);
  }
  (stored, phys)
}
