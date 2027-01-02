//! Object placement locators, chunk metadata, heal plans, and pool storage telemetry.

use anydb_spi_obj::{Checksum, CodecKind, ObjKey, StreamClass};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;

use super::PoolCfg;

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
  /// 128-bit content digest persisted in `POBJ` v5 (`content_digest`).
  pub content_digest: [u8; 16],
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
  /// Post-compression CRC32C checksum over this chunk's stored payload, if available.
  pub stored_crc32c: Option<u32>,
  /// Ordered shard keys aligned 1-to-1 with [`EcObjHealPlan::drive_li`].
  pub shard_key_li: Vec<ObjKey>,
}

/// Resolved erasure-set heal plan for one live non-inline object (`SY1_43`).
#[derive(Debug, Clone)]
pub struct EcObjHealPlan<B> {
  /// Pool where the object shards live.
  pub pool_id: PoolId,
  /// Erasure set inside `pool_id` where the object shards live.
  pub set_id: SetId,
  /// Committed catalog version of the object.
  pub version: u64,
  /// Erasure profile governing all chunks of the object.
  pub profile: EcProfile,
  /// Ordered erasure-set drives (length equals `profile.total_cnt()`).
  pub drive_li: Vec<B>,
  /// Per-drive online flag aligned 1-to-1 with [`Self::drive_li`].
  pub drive_online_li: Vec<bool>,
  /// Per-drive online and non-circuit-broken flag aligned 1-to-1 with [`Self::drive_li`].
  pub drive_healthy_li: Vec<bool>,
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
