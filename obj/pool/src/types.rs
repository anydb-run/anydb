//! Configuration, lifecycle state, placement metadata, and codec dispatch for EC pools.

mod fault_domain;
mod metrics;

use core::{
  fmt::{Display, Formatter, Result as FmtResult},
  time::Duration,
};

use anydb_spi_obj::{ChecksumAlg, StreamClass};
use anydb_spi_type::{PoolId, SetId};
use ec_simd::{EcCodec, EcErr, EcProfile};
pub(crate) use fault_domain::{
  WriteDurabilityPlan, drive_fault_domain, max_survivable_domain_losses, plan_fault_domain_write,
  resolve_drive_fault_domain, validate_cluster_fault_domain, verify_confirmed_fault_domain_budget,
};
pub(crate) use metrics::entry_storage_metrics;
pub use metrics::{
  ChunkMeta, EcChunkHealSpec, EcObjHealPlan, ExpandTicket, ObjLocator, PoolStorageStats,
};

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
/// Reserved Phase-2 LRC erasure coding algorithm identifier (`2`, adaptive local parity groups).
pub const POOL_ALG_EC_LRC: u8 = 2;
/// Reserved pool stripe header flag for Phase-2 envelope encryption (`G06`, written as 0 in Phase 1).
pub const POOL_STRIPE_FLAG_ENCRYPTED: u8 = 1 << 0;
/// Default storage class / tier label attached to pools when unspecified.
pub const DEFAULT_POOL_TIER: &str = "standard";
/// Default soft ceiling on `data_cnt + parity_cnt` per pool.
pub const DEFAULT_MAX_EC_WIDTH: u16 = 32;
/// Protocol hard ceiling on `data_cnt + parity_cnt` (GF(2^8) limit).
pub const HARD_MAX_EC_WIDTH: u16 = 255;
/// Default delay before launching hedged parity reads on tail-latency stragglers.
pub(crate) const DEFAULT_HEDGE_DELAY: Duration = Duration::from_millis(25);
/// Default single-object byte ceiling permitted for unary [`crate::PoolCluster::get_ec_versioned`].
pub const DEFAULT_MAX_UNARY_READ_BYTES: usize = 64 * 1024 * 1024;
/// Default per-core concurrent read memory budget in bytes (`256 MiB`).
pub const DEFAULT_CORE_READ_BUDGET_BYTES: usize = 256 * 1024 * 1024;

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

/// Adaptive LRC stripe alignment reservation descriptor (`FD2_28`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LrcLayoutHint {
  /// Number of data shards partitioned across local parity groups.
  pub data_cnt: u8,
  /// Number of local parity groups (`0` when pure Cauchy RS).
  pub local_group_cnt: u8,
  /// Number of local parity shards per group.
  pub local_parity_cnt: u8,
  /// Number of global parity shards.
  pub global_parity_cnt: u8,
  /// Minimum aligned stripe unit in bytes preserving both RS and LRC group divisibility.
  pub stripe_align_byte: u32,
}

impl LrcLayoutHint {
  /// Builds an [`LrcLayoutHint`] anchored to `profile` with `local_group_cnt` local parity groups.
  #[inline]
  #[must_use]
  pub const fn from_profile(profile: EcProfile, local_group_cnt: u8, local_parity_cnt: u8) -> Self {
    Self {
      data_cnt: profile.data_cnt,
      local_group_cnt,
      local_parity_cnt: if local_group_cnt == 0 {
        0
      } else {
        local_parity_cnt
      },
      global_parity_cnt: profile.parity_cnt,
      stripe_align_byte: adaptive_lrc_stripe_align(profile, local_group_cnt),
    }
  }

  /// Validates group divisibility, parity bounds, width ceiling (`<= 255`), and stripe alignment.
  #[inline]
  #[must_use]
  pub const fn is_valid(&self) -> bool {
    if self.data_cnt == 0 || self.stripe_align_byte < 64 {
      return false;
    }
    let data_u32 = self.data_cnt as u32;
    if !self.stripe_align_byte.is_multiple_of(data_u32) {
      return false;
    }
    if self.local_group_cnt == 0 {
      return self.local_parity_cnt == 0
        && (self.data_cnt as u16) + (self.global_parity_cnt as u16) <= HARD_MAX_EC_WIDTH;
    }
    if self.local_parity_cnt == 0 || !self.data_cnt.is_multiple_of(self.local_group_cnt) {
      return false;
    }
    let local_total = (self.local_group_cnt as u16) * (self.local_parity_cnt as u16);
    let total = (self.data_cnt as u16) + local_total + (self.global_parity_cnt as u16);
    if total > HARD_MAX_EC_WIDTH {
      return false;
    }
    let lrc_unit = (self.local_group_cnt as u32) * 16;
    self.stripe_align_byte.is_multiple_of(lrc_unit)
  }
}

const fn gcd_u32(mut a: u32, mut b: u32) -> u32 {
  while b != 0 {
    let r = a % b;
    a = b;
    b = r;
  }
  a
}

const fn lcm_u32_checked(a: u32, b: u32) -> Option<u32> {
  if a == 0 || b == 0 {
    return None;
  }
  (a / gcd_u32(a, b)).checked_mul(b)
}

/// Computes the adaptive stripe alignment unit reserving divisibility for future LRC groups.
#[inline]
#[must_use]
pub const fn adaptive_lrc_stripe_align(profile: EcProfile, local_group_cnt: u8) -> u32 {
  let base = profile.stripe_byte;
  if local_group_cnt == 0 {
    return base;
  }
  let group_align = (local_group_cnt as u32) * 16;
  match lcm_u32_checked(base, group_align) {
    Some(align) => align,
    None => base,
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
  /// Optional delay before launching hedged parity reads (`None` falls back to `health.slow_threshold`).
  pub hedge_delay: Option<Duration>,
  /// Grace window keeping deleted/overwritten EC shards until in-flight readers drain.
  pub gc_grace: Duration,
  /// Required distinct failure-domain loss tolerance (`0` keeps current solvability only).
  pub fault_domain_budget: u8,
  /// Optional metadata quorum cap that must be at least `fault_domain_budget`.
  pub meta_fault_tolerance: Option<u8>,
  /// Maximum object size in bytes allowed for unary `get_ec_versioned` / `range_read_ec` reads.
  pub max_unary_read_bytes: usize,
  /// Optional per-cluster override for total concurrent read memory budget in bytes (`None` shares the per-core 256 MiB pool).
  pub read_budget_bytes: Option<usize>,
}

impl Default for ClusterCfg {
  fn default() -> Self {
    Self {
      checksum_alg: ChecksumAlg::default(),
      max_ec_width: DEFAULT_MAX_EC_WIDTH,
      health: HealthCfg::default(),
      read_timeout: Duration::from_secs(2),
      hedge_delay: Some(DEFAULT_HEDGE_DELAY),
      gc_grace: Duration::from_secs(30),
      fault_domain_budget: 0,
      meta_fault_tolerance: None,
      max_unary_read_bytes: DEFAULT_MAX_UNARY_READ_BYTES,
      read_budget_bytes: None,
    }
  }
}

impl ClusterCfg {
  /// Sets the synchronous distinct failure-domain loss budget.
  #[must_use]
  pub const fn with_fault_domain_budget(mut self, budget: u8) -> Self {
    self.fault_domain_budget = budget;
    self
  }

  /// Sets the metadata quorum fault tolerance cap.
  #[must_use]
  pub const fn with_meta_fault_tolerance(mut self, tolerance: Option<u8>) -> Self {
    self.meta_fault_tolerance = tolerance;
    self
  }

  /// Returns `true` when no extra fault-domain margin is required.
  #[must_use]
  pub const fn is_zero_fault_tolerance(&self) -> bool {
    self.fault_domain_budget == 0
  }

  /// Computes how many largest replica domains a majority quorum can lose while surviving.
  #[must_use]
  pub fn meta_quorum_fault_tolerance(domain_replica_counts: &[usize]) -> u8 {
    let total: usize = domain_replica_counts.iter().sum();
    if total == 0 {
      return 0;
    }
    let quorum = total / 2 + 1;
    let mut counts = domain_replica_counts.to_vec();
    counts.sort_unstable_by(|a, b| b.cmp(a));
    let mut remaining = total;
    let mut dropped = 0_usize;
    for count in counts {
      if remaining.saturating_sub(count) < quorum {
        break;
      }
      remaining -= count;
      dropped += 1;
    }
    u8::try_from(dropped).unwrap_or(u8::MAX)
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

  pub(crate) fn write_quorum<D: AsRef<str>>(
    &self,
    domains: &[D],
    budget: u8,
    meta_fault_tolerance: Option<u8>,
  ) -> PoolResult<usize> {
    plan_fault_domain_write(self.profile(), domains, budget, meta_fault_tolerance)
  }

  pub(crate) fn encode_into_strided(
    &self,
    data: &[u8],
    dst: &mut [u8],
    shard_stride: usize,
    shard_off: usize,
  ) -> PoolResult<usize> {
    match self {
      Self::Direct { .. } => {
        let end = shard_off
          .checked_add(data.len())
          .filter(|&e| e <= shard_stride && e <= dst.len())
          .ok_or(PoolErr::Ec(EcErr::ShardLenMismatch))?;
        dst[shard_off..end].copy_from_slice(data);
        Ok(data.len())
      }
      Self::Ec(codec) => Ok(codec.encode_into_strided_slice(data, dst, shard_stride, shard_off)?),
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
          return Err(PoolErr::Ec(EcErr::TooManyMissing {
            missing: 1,
            max_parity: 0,
          }));
        };
        if buf.len() != orig_len {
          return Err(PoolErr::Ec(EcErr::ShardLenMismatch));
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
  let base_lrc = LrcLayoutHint::from_profile(profile, 0, 0);
  if !base_lrc.is_valid() {
    return Err(PoolErr::InvalidProfile(
      "profile violates base LRC stripe alignment invariants".into(),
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

/// Store-less candidate pool layout used for side-effect-free expansion preflight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolLayout {
  /// Unique identifier claimed by this candidate pool.
  pub pool_id: PoolId,
  /// Erasure coding layout fixed for the lifetime of this pool.
  pub profile: EcProfile,
  /// Relative write weight used when routing new objects (`0` is rejected on expansion).
  pub weight: u32,
  /// Erasure sets claimed by this candidate pool.
  pub set_li: Vec<SetLayout>,
}

/// One erasure set inside a [`PoolLayout`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetLayout {
  /// Identifier unique within its owning pool.
  pub set_id: SetId,
  /// Ordered drive endpoints backing data shards followed by parity shards.
  pub endpoint_li: Vec<Box<str>>,
}

impl<B> ErasureSetCfg<B> {
  /// Returns the maximum number of domain losses this set tolerates with the full placement.
  #[must_use]
  pub fn max_fault_domain_tolerance(&self, profile: EcProfile) -> u8 {
    if profile.parity_cnt == 0 {
      return 0;
    }
    let domains: Vec<&str> = self
      .drive_li
      .iter()
      .map(|drive| drive_fault_domain(&drive.endpoint))
      .collect();
    let slots: Vec<usize> = (0..self.drive_li.len()).collect();
    max_survivable_domain_losses(&domains, &slots, usize::from(profile.data_cnt))
  }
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

  /// Derives the adaptive [`LrcLayoutHint`] anchored to this pool's erasure profile.
  #[inline]
  #[must_use]
  pub const fn lrc_layout_hint(&self, local_group_cnt: u8, local_parity_cnt: u8) -> LrcLayoutHint {
    LrcLayoutHint::from_profile(self.profile, local_group_cnt, local_parity_cnt)
  }

  /// Validates that this pool's `stripe_byte` satisfies the derived [`LrcLayoutHint`] alignment.
  pub fn validate_lrc_alignment(
    &self,
    local_group_cnt: u8,
    local_parity_cnt: u8,
  ) -> PoolResult<LrcLayoutHint> {
    let hint = self.lrc_layout_hint(local_group_cnt, local_parity_cnt);
    if !hint.is_valid() {
      return Err(PoolErr::InvalidProfile(
        format!(
          "invalid LRC layout hint for {}+{} (groups={local_group_cnt}, local_parity={local_parity_cnt})",
          self.profile.data_cnt, self.profile.parity_cnt
        )
        .into(),
      ));
    }
    if !self
      .profile
      .stripe_byte
      .is_multiple_of(hint.stripe_align_byte)
    {
      return Err(PoolErr::InvalidProfile(
        format!(
          "stripe_byte {} is not aligned to LRC unit {}",
          self.profile.stripe_byte, hint.stripe_align_byte
        )
        .into(),
      ));
    }
    Ok(hint)
  }

  /// Projects this configuration into a store-less [`PoolLayout`].
  #[must_use]
  pub fn layout(&self) -> PoolLayout {
    PoolLayout {
      pool_id: self.pool_id,
      profile: self.profile,
      weight: self.weight,
      set_li: self
        .set_li
        .iter()
        .map(|set| SetLayout {
          set_id: set.set_id,
          endpoint_li: set
            .drive_li
            .iter()
            .map(|drive| drive.endpoint.clone())
            .collect(),
        })
        .collect(),
    }
  }

  /// Returns the minimum full-placement domain loss tolerance across all sets.
  #[must_use]
  pub fn max_fault_domain_tolerance(&self) -> u8 {
    if self.profile.parity_cnt == 0 || self.set_li.is_empty() {
      return 0;
    }
    self
      .set_li
      .iter()
      .map(|set| set.max_fault_domain_tolerance(self.profile))
      .min()
      .unwrap_or(0)
  }

  /// Validates every set against `budget` and `meta_fault_tolerance`.
  pub fn validate_fault_domain_budget(
    &self,
    budget: u8,
    meta_fault_tolerance: Option<u8>,
  ) -> PoolResult<u8> {
    if self.set_li.is_empty() {
      return Err(PoolErr::EmptyConfig);
    }
    for set in &self.set_li {
      let domains: Vec<&str> = set
        .drive_li
        .iter()
        .map(|d| drive_fault_domain(&d.endpoint))
        .collect();
      plan_fault_domain_write(self.profile, &domains, budget, meta_fault_tolerance)?;
    }
    let achieved = self.max_fault_domain_tolerance();
    Ok(meta_fault_tolerance.map_or(achieved, |mf| achieved.min(mf)))
  }
}
