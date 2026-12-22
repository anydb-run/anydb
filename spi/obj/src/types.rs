//! Identifiers, keys, metadata and request modes for object storage.

use core::fmt::{Display, Formatter, Result as FmtResult};

use crate::{
  checksum::{Checksum, ChecksumAlg},
  error::{ObjErr, ObjResult},
};

/// Maximum payload size accepted by single-frame small-object `put` (4 MiB).
pub const MAX_SMALL_OBJ_BYTE: usize = 4 * 1024 * 1024;
/// Default streaming chunk size (256 KiB).
pub const DEFAULT_CHUNK_BYTE: usize = 256 * 1024;
/// Hard ceiling on simultaneously in-flight streaming chunks.
pub const MAX_INFLIGHT_CHUNKS: usize = 8;

/// Identifier of one immutable erasure-coded storage pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PoolId(pub u32);

/// Identifier of one erasure set within a storage pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct SetId(pub u32);

/// Monotonic fencing epoch used to reject writes from stale shard owners.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Epoch(pub u64);

impl Display for Epoch {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    write!(f, "{}", self.0)
  }
}

/// Validated relative object key using forward slashes as separators.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObjKey(Box<str>);

impl ObjKey {
  /// Validates and wraps a raw object key string.
  ///
  /// Rejects empty keys, leading slashes, NUL bytes, backslashes, trailing
  /// slashes, empty segments and dot segments (`.` or `..`).
  pub fn parse(raw: &str) -> ObjResult<Self> {
    if raw.is_empty() || raw.starts_with('/') || raw.ends_with('/') {
      return Err(ObjErr::InvalidKey);
    }
    if raw.as_bytes().iter().any(|b| *b == 0 || *b == b'\\') {
      return Err(ObjErr::InvalidKey);
    }
    if raw
      .split('/')
      .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
      return Err(ObjErr::InvalidKey);
    }
    Ok(Self(raw.into()))
  }

  /// Borrows the validated key text.
  #[inline]
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

impl Display for ObjKey {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.0)
  }
}

/// Metadata recorded for one committed object version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjMeta {
  /// Validated object key.
  pub key: ObjKey,
  /// Payload length in bytes.
  pub size_byte: u64,
  /// Deterministic content hash / version tag for cache validation.
  pub etag: u64,
  /// Algorithm-tagged checksum over the full payload.
  pub checksum: Checksum,
  /// Fencing epoch that produced this version.
  pub epoch: Epoch,
  /// Monotonic object version counter assigned by the store.
  pub version: u64,
}

/// Write precondition enforced atomically by the object store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PutMode {
  /// Unconditionally replaces any existing version.
  Overwrite,
  /// Succeeds only when the key does not exist yet.
  IfAbsent,
  /// Succeeds only when `epoch` is at least the fenced epoch of `scope`.
  Fence {
    /// Fencing scope identifier (for example a shard id string).
    scope: Box<str>,
    /// Epoch presented by the writer.
    epoch: Epoch,
  },
}

/// Exact half-open byte slice `[off, off + len)` requested from an object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeSpec {
  /// Starting byte offset.
  pub off: u64,
  /// Number of bytes requested.
  pub len: u32,
}

impl RangeSpec {
  /// Validates `[off, off + len)` against `total` object bytes.
  ///
  /// Returns `(start, end)` offsets when the range lies inside the object.
  pub fn resolve(self, total: u64) -> ObjResult<(u64, u64)> {
    if self.len == 0 {
      return Err(ObjErr::InvalidRange);
    }
    let end = self
      .off
      .checked_add(u64::from(self.len))
      .ok_or(ObjErr::InvalidRange)?;
    if end > total {
      return Err(ObjErr::InvalidRange);
    }
    Ok((self.off, end))
  }
}

/// Opaque lexicographical pagination cursor returned by `list_page`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ListCursor(Box<str>);

impl ListCursor {
  /// Wraps a key string as an exclusive pagination cursor.
  pub fn new(raw: impl Into<Box<str>>) -> Self {
    Self(raw.into())
  }

  /// Borrows the cursor key text.
  #[inline]
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

impl Display for ListCursor {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.0)
  }
}

/// Paginated prefix listing request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPageReq {
  /// Key prefix filter.
  pub prefix: Box<str>,
  /// Exclusive lower bound cursor from the previous page.
  pub start_after: Option<ListCursor>,
  /// Maximum number of items returned (`0` yields an empty non-truncated page).
  pub limit: usize,
}

impl ListPageReq {
  /// Creates a first-page prefix listing request without a cursor.
  pub fn prefix(prefix: &str, limit: usize) -> Self {
    Self {
      prefix: Box::from(prefix),
      start_after: None,
      limit,
    }
  }
}

/// Lifecycle state of one erasure-coded storage pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ObjPoolState {
  /// Accepting both new writes and reads.
  #[default]
  Active,
  /// Serving reads while draining data off the pool.
  Draining,
  /// Fully drained and retired from placement.
  Decommissioned,
}

/// Pool geometry, health, and capacity summary aligned with online hot expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjPoolStat {
  /// Immutable storage pool identifier.
  pub pool_id: PoolId,
  /// Current pool lifecycle state.
  pub state: ObjPoolState,
  /// Topology generation carrying this pool definition.
  pub generation: u64,
  /// Data shards per erasure set.
  pub data_cnt: u16,
  /// Parity shards per erasure set.
  pub parity_cnt: u16,
  /// Erasure stripe width in bytes.
  pub stripe_byte: u32,
  /// Number of erasure sets in this pool.
  pub set_cnt: u32,
  /// Currently online drives across all sets.
  pub online_drive_cnt: u32,
  /// Total configured drives across all sets.
  pub total_drive_cnt: u32,
  /// Relative placement weight for new objects.
  pub weight: u32,
  /// Storage tier tag (for example `hot`, `warm`, `cold`).
  pub tier: Box<str>,
  /// Occupied bytes across live objects.
  pub used_byte: u64,
  /// Raw total usable pool capacity in bytes.
  pub total_byte: u64,
  /// Remaining available capacity in bytes.
  pub avail_byte: u64,
  /// Live object count owned by this pool.
  pub obj_cnt: u64,
  /// Number of erasure sets currently running degraded.
  pub degraded_set_cnt: u32,
  /// Whether losing a single host would risk quorum or durability.
  pub host_failure_risk: bool,
  /// Whether draining has completed with zero remaining live objects.
  pub draining_complete: bool,
}

/// One page of lexicographically ordered object metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPage {
  /// Page entries strictly ordered by key.
  pub item_li: Vec<ObjMeta>,
  /// Cursor pointing at the last entry when `truncated` is `true`.
  pub next_cursor: Option<ListCursor>,
  /// Whether additional matching objects remain after this page.
  pub truncated: bool,
}

/// Header describing a bounded-window streaming upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamPutInit {
  /// Destination object key.
  pub key: ObjKey,
  /// Precondition checked before atomic publish.
  pub mode: PutMode,
  /// Maximum bytes per chunk (`1..=MAX_SMALL_OBJ_BYTE`).
  pub chunk_byte: usize,
  /// Maximum in-flight unacknowledged chunks (`1..=MAX_INFLIGHT_CHUNKS`).
  pub max_inflight: usize,
  /// Checksum algorithm used to protect streamed bytes.
  pub checksum_alg: ChecksumAlg,
}

impl StreamPutInit {
  /// Creates a validated default-sized streaming upload descriptor.
  pub fn new(key: ObjKey, mode: PutMode) -> Self {
    Self {
      key,
      mode,
      chunk_byte: DEFAULT_CHUNK_BYTE,
      max_inflight: MAX_INFLIGHT_CHUNKS,
      checksum_alg: ChecksumAlg::default(),
    }
  }

  /// Overrides the checksum algorithm used for the streaming upload.
  #[inline]
  pub const fn with_checksum_alg(mut self, alg: ChecksumAlg) -> Self {
    self.checksum_alg = alg;
    self
  }

  /// Validates chunk size and in-flight window bounds.
  pub fn validate(&self) -> ObjResult<()> {
    if self.chunk_byte == 0 || self.chunk_byte > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::InvalidArg(
        format!(
          "chunk_byte {} outside 1..={MAX_SMALL_OBJ_BYTE}",
          self.chunk_byte
        )
        .into(),
      ));
    }
    if self.max_inflight == 0 || self.max_inflight > MAX_INFLIGHT_CHUNKS {
      return Err(ObjErr::InvalidArg(
        format!(
          "max_inflight {} outside 1..={MAX_INFLIGHT_CHUNKS}",
          self.max_inflight
        )
        .into(),
      ));
    }
    Ok(())
  }
}

/// Header describing a bounded-window streaming download.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamGetReq {
  /// Source object key.
  pub key: ObjKey,
  /// Optional byte subrange; `None` reads the entire object.
  pub range: Option<RangeSpec>,
  /// Maximum bytes per delivered chunk (`1..=MAX_SMALL_OBJ_BYTE`).
  pub chunk_byte: usize,
  /// Maximum in-flight chunks (`1..=MAX_INFLIGHT_CHUNKS`).
  pub max_inflight: usize,
}

impl StreamGetReq {
  /// Creates a full-object streaming download descriptor with default bounds.
  pub fn new(key: ObjKey) -> Self {
    Self {
      key,
      range: None,
      chunk_byte: DEFAULT_CHUNK_BYTE,
      max_inflight: MAX_INFLIGHT_CHUNKS,
    }
  }

  /// Validates chunk size and in-flight window bounds.
  pub fn validate(&self) -> ObjResult<()> {
    if self.chunk_byte == 0 || self.chunk_byte > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::InvalidArg(
        format!(
          "chunk_byte {} outside 1..={MAX_SMALL_OBJ_BYTE}",
          self.chunk_byte
        )
        .into(),
      ));
    }
    if self.max_inflight == 0 || self.max_inflight > MAX_INFLIGHT_CHUNKS {
      return Err(ObjErr::InvalidArg(
        format!(
          "max_inflight {} outside 1..={MAX_INFLIGHT_CHUNKS}",
          self.max_inflight
        )
        .into(),
      ));
    }
    Ok(())
  }
}
