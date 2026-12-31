//! Identifiers, keys, metadata and request modes for object storage.

use core::fmt::{Display, Formatter, Result as FmtResult};

use anydb_spi_type::Epoch;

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

/// Physical or simulated backing kind of a [`crate::store::VolStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum VolKind {
  /// Raw block device accessed via direct I/O (for example Linux LVM LV).
  RawBlock = 1,
  /// Preallocated segment files inside a filesystem directory.
  #[default]
  DirSeg = 2,
  /// Deterministic in-memory volume double for tests and conformance checks.
  Mem = 3,
}

impl VolKind {
  /// Parses a byte tag into [`VolKind`].
  #[inline]
  pub const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      1 => Some(Self::RawBlock),
      2 => Some(Self::DirSeg),
      3 => Some(Self::Mem),
      _ => None,
    }
  }
}

/// Compression codec tag carried across pool and disk object metadata.
///
/// Pure marker enum without any concrete codec implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum CodecKind {
  /// Uncompressed raw bytes (used for EC shards and high-entropy payloads).
  #[default]
  Raw = 0,
  /// Fast LZ4 frame compression.
  Lz4Fast = 1,
  /// Micro-Zstd standalone frame compression.
  MzstdFrame = 2,
  /// Micro-Zstd solid sub-block sharing a segment dictionary.
  MzstdSolidSubBlock = 3,
}

impl CodecKind {
  /// Returns the canonical wire and on-disk tag byte.
  #[inline]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Parses a byte tag into [`CodecKind`].
  #[inline]
  pub const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      0 => Some(Self::Raw),
      1 => Some(Self::Lz4Fast),
      2 => Some(Self::MzstdFrame),
      3 => Some(Self::MzstdSolidSubBlock),
      _ => None,
    }
  }

  /// Maps this object codec tag to its canonical [`CodecTier`].
  #[inline]
  pub const fn codec_tier(self) -> CodecTier {
    match self {
      Self::Raw | Self::Lz4Fast => CodecTier::Hot,
      Self::MzstdFrame => CodecTier::Warm,
      Self::MzstdSolidSubBlock => CodecTier::Cold,
    }
  }
}

/// Canonical storage tier category associated with an object [`CodecKind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum CodecTier {
  /// Low-latency foreground tier (`Raw` / `Lz4Fast`).
  #[default]
  Hot,
  /// Balanced compression-ratio tier (`MzstdFrame`).
  Warm,
  /// High-ratio archival tier (`MzstdSolidSubBlock`).
  Cold,
}

/// Generates `tier_profile_for_codec`, `to_tier_codec`, and `from_tier_codec`
/// for crates bridging `anydb_spi_obj::CodecKind` to concrete `tier_codec` types.
#[macro_export]
macro_rules! define_tier_codec_map {
  ($tier_codec:path, $tier_profile:path) => {
    #[inline]
    pub(crate) fn tier_profile_for_codec(codec: $crate::CodecKind) -> $tier_profile {
      use $tier_profile as TierProfile;
      match codec.codec_tier() {
        $crate::CodecTier::Hot => TierProfile::Hot,
        $crate::CodecTier::Warm => TierProfile::Warm,
        $crate::CodecTier::Cold => TierProfile::Cold,
      }
    }

    #[inline]
    pub(crate) fn to_tier_codec(codec: $crate::CodecKind) -> $tier_codec {
      use $tier_codec as TierCodec;
      match codec {
        $crate::CodecKind::Raw => TierCodec::Raw,
        $crate::CodecKind::Lz4Fast => TierCodec::Lz4Fast,
        $crate::CodecKind::MzstdFrame => TierCodec::MzstdFrame,
        $crate::CodecKind::MzstdSolidSubBlock => TierCodec::MzstdSolidSubBlock,
      }
    }

    #[inline]
    pub(crate) fn from_tier_codec(codec: $tier_codec) -> $crate::CodecKind {
      use $tier_codec as TierCodec;
      match codec {
        TierCodec::Raw => $crate::CodecKind::Raw,
        TierCodec::Lz4Fast => $crate::CodecKind::Lz4Fast,
        TierCodec::MzstdFrame => $crate::CodecKind::MzstdFrame,
        TierCodec::MzstdSolidSubBlock => $crate::CodecKind::MzstdSolidSubBlock,
      }
    }
  };
}

/// Write workload lifecycle classification for segment placement and tiering hints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(u8)]
pub enum StreamClass {
  /// Latency-sensitive journal or WAL segment.
  Journal = 0,
  /// Foreground fresh object write stream.
  #[default]
  Fresh = 1,
  /// Garbage-collection rewrite stream.
  GcRewrite = 2,
  /// Background cold-tier repacking stream.
  ColdRepack = 3,
}

impl StreamClass {
  /// Returns the canonical wire and on-disk tag byte.
  #[inline]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Returns the default storage compression codec for this lifecycle stream.
  #[inline]
  const fn default_codec(self) -> CodecKind {
    match self {
      Self::ColdRepack => CodecKind::MzstdFrame,
      Self::Journal | Self::Fresh | Self::GcRewrite => CodecKind::Lz4Fast,
    }
  }

  /// Parses a byte tag into [`StreamClass`].
  #[inline]
  pub const fn from_tag(tag: u8) -> Option<Self> {
    match tag {
      0 => Some(Self::Journal),
      1 => Some(Self::Fresh),
      2 => Some(Self::GcRewrite),
      3 => Some(Self::ColdRepack),
      _ => None,
    }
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
  /// Compression codec tag recorded with the stored payload.
  pub codec: CodecKind,
  /// Whether upstream entropy probing marked this object as high-entropy.
  pub high_entropy_hint: bool,
  /// Lifecycle stream classification assigned on write.
  pub stream_class: StreamClass,
}

impl ObjMeta {
  /// Constructs metadata with default raw/fresh compression tags.
  pub const fn new(
    key: ObjKey,
    size_byte: u64,
    etag: u64,
    checksum: Checksum,
    epoch: Epoch,
    version: u64,
  ) -> Self {
    Self {
      key,
      size_byte,
      etag,
      checksum,
      epoch,
      version,
      codec: CodecKind::Raw,
      high_entropy_hint: false,
      stream_class: StreamClass::Fresh,
    }
  }

  /// Sets the compression codec tag.
  #[inline]
  #[must_use]
  pub const fn with_codec(mut self, codec: CodecKind) -> Self {
    self.codec = codec;
    self
  }

  /// Sets the high-entropy hint flag.
  #[inline]
  #[must_use]
  pub const fn with_high_entropy_hint(mut self, high_entropy_hint: bool) -> Self {
    self.high_entropy_hint = high_entropy_hint;
    self
  }

  /// Sets the lifecycle stream classification.
  ///
  /// When `codec` matches the previous stream's compression default (for example
  /// explicit [`CodecKind::Lz4Fast`] on [`StreamClass::Fresh`]), updates `codec`
  /// to `stream_class.default_codec()` while preserving [`CodecKind::Raw`]
  /// (including [`PutCond::default()`]) and custom codec overrides.
  #[inline]
  #[must_use]
  pub const fn with_stream_class(mut self, stream_class: StreamClass) -> Self {
    if self.codec as u8 == self.stream_class.default_codec() as u8 {
      self.codec = stream_class.default_codec();
    }
    self.stream_class = stream_class;
    self
  }
}

/// Payload bytes and object metadata read atomically from the same generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjData {
  /// Metadata recorded for the read object generation.
  pub meta: ObjMeta,
  /// Complete object payload belonging to `meta`.
  pub data: Vec<u8>,
}

/// Fencing epoch precondition verified atomically without advancing the stored fence.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FenceReq {
  /// Fencing scope identifier (for example a shard id string).
  pub scope: Box<str>,
  /// Epoch presented by the writer (rejected if strictly less than the fenced epoch).
  pub epoch: Epoch,
}

impl FenceReq {
  /// Creates a fencing precondition for `scope` and `epoch`.
  pub fn new(scope: impl Into<Box<str>>, epoch: Epoch) -> Self {
    Self {
      scope: scope.into(),
      epoch,
    }
  }
}

/// Object existence or exact version precondition enforced atomically on write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum PutMatch {
  /// Unconditionally replaces any existing version or inserts a new object.
  #[default]
  Overwrite,
  /// Succeeds only when no live object exists at the target key.
  IfAbsent,
  /// Succeeds only when the current live version equals the expected value (`0` if absent).
  IfVersion(u64),
}

/// Orthogonal write preconditions and storage metadata hints enforced atomically by [`crate::store::ObjStore::put`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutCond {
  /// Optional fencing epoch check; `put` never implicitly advances the stored fence epoch.
  pub fence: Option<FenceReq>,
  /// Existence or exact version precondition.
  pub match_cond: PutMatch,
  /// Requested storage compression codec (`Raw` avoids double compression on disk).
  pub codec: CodecKind,
  /// Hint marking incompressible / high-entropy payloads for cold-tier migration.
  pub high_entropy_hint: bool,
  /// Lifecycle stream classification for placement and GC policy.
  pub stream_class: StreamClass,
}

impl Default for PutCond {
  #[inline]
  fn default() -> Self {
    Self {
      fence: None,
      match_cond: PutMatch::Overwrite,
      codec: CodecKind::Raw,
      high_entropy_hint: false,
      stream_class: StreamClass::default(),
    }
  }
}

impl PutCond {
  /// Unconditional overwrite with default metadata hints.
  #[inline]
  pub fn overwrite() -> Self {
    Self::default()
  }

  /// Exclusive insert that fails with [`ObjErr::AlreadyExists`] if a live object exists.
  #[inline]
  pub fn if_absent() -> Self {
    Self {
      match_cond: PutMatch::IfAbsent,
      ..Self::default()
    }
  }

  /// Compare-and-swap write that succeeds only if the live object's version equals `expected`.
  #[inline]
  pub fn if_version(expected: u64) -> Self {
    Self {
      match_cond: PutMatch::IfVersion(expected),
      ..Self::default()
    }
  }

  /// Fenced overwrite bound to `(scope, epoch)` without implicitly bumping the fence.
  pub fn fence(scope: impl Into<Box<str>>, epoch: Epoch) -> Self {
    Self {
      fence: Some(FenceReq::new(scope, epoch)),
      ..Self::default()
    }
  }

  /// Attaches an epoch fence precondition.
  #[must_use]
  pub fn with_fence(mut self, scope: impl Into<Box<str>>, epoch: Epoch) -> Self {
    self.fence = Some(FenceReq::new(scope, epoch));
    self
  }

  /// Sets the existence or version match precondition.
  #[inline]
  #[must_use]
  pub const fn with_match(mut self, match_cond: PutMatch) -> Self {
    self.match_cond = match_cond;
    self
  }

  /// Sets the compression codec hint.
  #[inline]
  #[must_use]
  pub const fn with_codec(mut self, codec: CodecKind) -> Self {
    self.codec = codec;
    self
  }

  /// Sets the high-entropy hint flag.
  #[inline]
  #[must_use]
  pub const fn with_high_entropy_hint(mut self, high_entropy_hint: bool) -> Self {
    self.high_entropy_hint = high_entropy_hint;
    self
  }

  /// Sets the lifecycle stream classification.
  ///
  /// When `codec` matches the previous stream's compression default (for example
  /// explicit [`CodecKind::Lz4Fast`] on [`StreamClass::Fresh`]), updates `codec`
  /// to `stream_class.default_codec()` while preserving [`CodecKind::Raw`]
  /// (including [`PutCond::default()`]) and custom codec overrides.
  #[inline]
  #[must_use]
  pub const fn with_stream_class(mut self, stream_class: StreamClass) -> Self {
    if self.codec as u8 == self.stream_class.default_codec() as u8 {
      self.codec = stream_class.default_codec();
    }
    self.stream_class = stream_class;
    self
  }
}

/// Existence or exact version precondition enforced atomically on deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum DeleteMatch {
  /// Deletes any live object at `key`, returning `false` when already absent.
  #[default]
  Any,
  /// Deletes only when the current live version equals the expected value (`false` otherwise).
  IfVersion(u64),
}

/// Atomic preconditions enforced by [`crate::store::ObjStore::delete`].
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DeleteCond {
  /// Optional fencing epoch check; `delete` never implicitly advances the stored fence epoch.
  pub fence: Option<FenceReq>,
  /// Existence or exact version precondition.
  pub match_cond: DeleteMatch,
}

impl DeleteCond {
  /// Unconditional delete returning `false` if no live object exists.
  #[inline]
  pub const fn any() -> Self {
    Self {
      fence: None,
      match_cond: DeleteMatch::Any,
    }
  }

  /// Compare-and-delete that removes the object only when its live version equals `expected`.
  #[inline]
  pub const fn if_version(expected: u64) -> Self {
    Self {
      fence: None,
      match_cond: DeleteMatch::IfVersion(expected),
    }
  }

  /// Fenced unconditional delete bound to `(scope, epoch)` without bumping the stored fence.
  pub fn fence(scope: impl Into<Box<str>>, epoch: Epoch) -> Self {
    Self {
      fence: Some(FenceReq::new(scope, epoch)),
      match_cond: DeleteMatch::Any,
    }
  }

  /// Attaches an epoch fence precondition.
  #[must_use]
  pub fn with_fence(mut self, scope: impl Into<Box<str>>, epoch: Epoch) -> Self {
    self.fence = Some(FenceReq::new(scope, epoch));
    self
  }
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

impl ListPage {
  /// Check ordering, bounds and cursor progress before consuming any entry.
  /// Final pages may carry a redundant cursor. Do not follow it.
  #[must_use]
  pub fn valid_for(&self, req: &ListPageReq) -> bool {
    if self.item_li.len() > req.limit {
      return false;
    }
    let mut prev = req.start_after.as_ref().map(ListCursor::as_str);
    for item in &self.item_li {
      let key = item.key.as_str();
      if !key.starts_with(req.prefix.as_ref()) || prev.is_some_and(|last| key <= last) {
        return false;
      }
      prev = Some(key);
    }
    !self.truncated
      || (!self.item_li.is_empty() && self.next_cursor.as_ref().map(ListCursor::as_str) == prev)
  }
}

/// Header describing a bounded-window streaming upload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamPutInit {
  /// Destination object key.
  pub key: ObjKey,
  /// Preconditions and compression metadata enforced before atomic publish.
  pub cond: PutCond,
  /// Maximum bytes per chunk (`1..=MAX_SMALL_OBJ_BYTE`).
  pub chunk_byte: usize,
  /// Maximum in-flight unacknowledged chunks (`1..=MAX_INFLIGHT_CHUNKS`).
  pub max_inflight: usize,
  /// Checksum algorithm used to protect streamed bytes.
  pub checksum_alg: ChecksumAlg,
}

impl StreamPutInit {
  /// Creates a validated default-sized streaming upload descriptor.
  pub fn new(key: ObjKey, cond: PutCond) -> Self {
    Self {
      key,
      cond,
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

/// Physical needle coordinates inside a sealed `BlobPack` volume.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PackedNeedleRef {
  /// Logical blob identifier hashed into the pack volume index.
  pub blob_id: u64,
  /// Immutable pack volume identifier.
  pub pack_id: u64,
  /// Byte offset of the needle header inside the sealed pack volume.
  pub offset: u64,
  /// Unpadded logical payload length in bytes.
  pub len: u32,
}

/// Borrowed `(blob_id, payload)` needle entry submitted to a packed batch write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackWriteItem<'a> {
  /// Logical blob identifier hashed into the pack volume index.
  pub blob_id: u64,
  /// Uncompressed payload bytes for this needle.
  pub data: &'a [u8],
}

/// Sealed `BlobPack` volume metadata paired with exact per-needle locators.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackSealResult {
  /// Committed pool metadata of the sealed pack volume object.
  pub meta: ObjMeta,
  /// Immutable pack volume identifier.
  pub pack_id: u64,
  /// Total logical payload bytes across all needles in this pack.
  pub live_bytes: u64,
  /// Exact `(blob_id, pack_id, offset, len)` locators in append order.
  pub needles: Vec<PackedNeedleRef>,
}

/// Summary pack and deduplication storage telemetry tracked by an [`crate::ObjStore`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjStorageStats {
  /// Cumulative physical pack volume bytes across tracked packs.
  pub pack_total_bytes: u64,
  /// Live needle bytes inside tracked pack volumes.
  pub pack_live_bytes: u64,
  /// Total logical bytes referenced across dedup-tracked blobs.
  pub dedup_logical_bytes: u64,
  /// Unique deduplicated blob bytes stored once.
  pub dedup_unique_bytes: u64,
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
