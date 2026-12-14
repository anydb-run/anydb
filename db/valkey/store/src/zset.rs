//! Valkey sorted-set layout, sortable scores, inline payloads and command types.
//!
//! A sorted set keeps two parallel rows per member. The `D` row
//! `V{ver}D{member}` carries the raw little-endian score for O(1) `ZSCORE` and
//! `ZINCRBY`; the `I` row `V{ver}I{sortable}{member}` carries an order-preserving
//! IEEE-754 encoding of the same score, so the natural lexicographic order of
//! the index rows is exactly the `(score, member)` order Valkey exposes. Small
//! sets stay inline in the metadata extension until
//! [`crate::CONTAINER_INLINE_MAX_BYTES`].
//!
//! An adaptive bucket count tree (`T` rows) is materialized lazily on the first
//! rank query of a large set. Its bucket deltas are spread over
//! [`ZSET_BCT_SHARD_CNT`] shards, which keeps hot score buckets from
//! serializing on a single row.

use anydb_base::{TenantId, WireReader, xxh3_64};
use anydb_tuple::{decode_comparable_f64, encode_value_f64};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  Error, Result, ValkeyMeta,
  key::{ByteRange, INLINE_MAX_ITEMS, SubTag, chunk_end, set_index_end, sub_key},
  phys_db::PhysDb,
};

/// Encoding tag of an inline sorted set.
pub const ZSET_ENC_INLINE: u8 = 0;
/// Encoding tag of an externally stored sorted set.
pub const ZSET_ENC_EXTERNAL: u8 = 1;
/// Largest cardinality that keeps the adaptive bucket count tree absent.
pub const ZSET_BCT_MIN_CARD: u64 = 8_192;
/// Level tag of the dynamic leaf anchors.
pub const ZSET_BCT_LEVEL_LEAF: u8 = 0;
/// Level tag of the root anchors grouping consecutive leaves.
pub const ZSET_BCT_LEVEL_ROOT: u8 = 1;
/// Leaves covered by one root anchor.
pub const ZSET_BCT_ROOT_FANOUT: u64 = 32;
/// Largest element count of one leaf before it splits at its local median.
pub const ZSET_BCT_LEAF_MAX: u64 = 4_096;
/// Smallest element count of one leaf before it merges with a neighbour.
pub const ZSET_BCT_LEAF_MIN: u64 = 512;
/// Anchor delta rows kept per leaf bucket.
///
/// Every leaf bucket spreads its count over this many shard rows keyed by the
/// sortable score of the contributing element, so concurrent writers of one hot
/// score bucket stage their deltas on distinct rows instead of serializing on a
/// single anchor row. A bucket total is always the sum of its shard rows.
pub const ZSET_BCT_SHARD_CNT: u8 = 16;
/// Rows read by one page of a full sorted-set sweep.
pub(crate) const ZSET_SWEEP_PAGE: u32 = 1_024;
/// Encoded width of one dynamic anchor record.
pub(crate) const ZSET_ANCHOR_BYTES: usize = 16;

/// One sorted-set element with its score.
#[derive(Debug, Clone, PartialEq)]
pub struct ZItem {
  /// Element score.
  pub score: f64,
  /// Element bytes.
  pub member: Vec<u8>,
}

impl ZItem {
  /// Builds one element.
  #[inline]
  #[must_use]
  pub fn new(score: f64, member: Vec<u8>) -> Self {
    Self { score, member }
  }
}

/// Options of one `ZADD` call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ZAddCfg {
  /// Only add members that do not exist yet.
  pub nx: bool,
  /// Only update members that already exist.
  pub xx: bool,
  /// Only update when the new score is greater than the current one.
  pub gt: bool,
  /// Only update when the new score is less than the current one.
  pub lt: bool,
  /// Count score updates as changes.
  pub ch: bool,
  /// Return the resulting score instead of a counter.
  pub incr: bool,
}

/// Counters reported by one `ZADD` call.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct ZAddOutcome {
  /// Number of newly inserted members.
  pub added: u64,
  /// Number of members whose score actually changed.
  pub changed: u64,
  /// Resulting score of the single `INCR` element.
  pub score: Option<f64>,
}

/// Inclusive or exclusive floating-point bound of a score range.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ZScoreBound {
  /// Unbounded negative side.
  NegInf,
  /// Unbounded positive side.
  PosInf,
  /// Inclusive bound.
  Incl(f64),
  /// Exclusive bound.
  Excl(f64),
}

/// Inclusive or exclusive byte bound of a lexicographic range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ZLexBound {
  /// Unbounded negative side.
  NegInf,
  /// Unbounded positive side.
  PosInf,
  /// Inclusive bound.
  Incl(Vec<u8>),
  /// Exclusive bound.
  Excl(Vec<u8>),
}

/// Selector of one `ZRANGE` family call.
#[derive(Debug, Clone, PartialEq)]
pub enum ZRangeBy {
  /// Zero-based rank interval; negative values count from the end.
  Index {
    /// First rank.
    start: i64,
    /// Last rank.
    stop: i64,
  },
  /// Score interval.
  Score {
    /// Lower bound.
    min: ZScoreBound,
    /// Upper bound.
    max: ZScoreBound,
  },
  /// Member byte interval.
  Lex {
    /// Lower bound.
    min: ZLexBound,
    /// Upper bound.
    max: ZLexBound,
  },
}

/// Presentation options of one `ZRANGE` family call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ZRangeCfg {
  /// Return elements from the highest score down.
  pub rev: bool,
  /// Skip/take pair applied after ordering.
  pub limit: Option<(usize, usize)>,
  /// Whether a score is part of the wire reply.
  pub with_score: bool,
}

/// Rank and score of one member.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ZRankOutcome {
  /// Zero-based rank in ascending order.
  pub rank: u64,
  /// Member score.
  pub score: f64,
}

/// Aggregation used by the sorted-set algebra commands.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ZAggregate {
  /// Add the weighted scores.
  #[default]
  Sum,
  /// Keep the smallest weighted score.
  Min,
  /// Keep the largest weighted score.
  Max,
}

/// Result shape of one `ZRANDMEMBER`.
#[derive(Debug, Clone, PartialEq)]
pub enum ZRandMember {
  /// Single element form, `None` when the key is missing.
  Item(Option<ZItem>),
  /// Element list form; a negative count repeats with replacement.
  ItemList(Vec<ZItem>),
}

/// Opaque `ZSCAN` cursor built from the last examined index row.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ZScanCursor {
  /// Last returned element; `None` starts a fresh scan.
  pub after: Option<ZItem>,
}

impl ZScanCursor {
  /// Cursor that starts a fresh scan.
  #[inline]
  #[must_use]
  pub const fn start() -> Self {
    Self { after: None }
  }

  /// Whether this cursor starts a fresh scan.
  #[inline]
  #[must_use]
  pub fn is_start(&self) -> bool {
    self.after.is_none()
  }
}

/// Options of one `ZSCAN` page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ZScanCfg {
  /// Optional glob matched against element bytes.
  pub pattern: Option<Vec<u8>>,
  /// Maximum number of matched elements returned.
  pub count: usize,
}

/// One `ZSCAN` page and its continuation cursor.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ZScanPage {
  /// Cursor to pass to the next call; [`ZScanCursor::start`] means finished.
  pub cursor: ZScanCursor,
  /// Matched elements of this page.
  pub item_li: Vec<ZItem>,
}

/// Normalizes a score, rejecting `NaN` and collapsing negative zero.
#[inline]
pub(crate) fn zset_score_norm(score: f64) -> Result<f64> {
  if score.is_nan() {
    return Err(Error::BadFloat);
  }
  Ok(if score == 0.0 { 0.0 } else { score })
}

/// Maps a score onto the order-preserving unsigned 64-bit encoding.
///
/// The tuple codec already implements the TiKV comparable float encoding:
/// flipping every bit of a negative value and only the sign bit of a
/// non-negative value turns IEEE-754 total order into unsigned integer order,
/// so `-inf < finite < +inf` compares exactly like a big-endian byte string.
#[inline]
#[must_use]
pub fn zset_sortable_encode(score: f64) -> u64 {
  encode_value_f64(score)
}

/// Inverse of [`zset_sortable_encode`].
#[inline]
#[must_use]
pub fn zset_sortable_decode(sortable: u64) -> f64 {
  decode_comparable_f64(sortable)
}

/// Fixed external sorted-set header carried in `ValkeyMeta::ext_header`.
///
/// A geo container is an ordinary sorted set over 52-bit geohash scores, so the
/// same fixed header serves both. The record counts the materialized dynamic
/// anchors so a rebuild knows how many rows to reclaim without scanning the
/// whole tree.
#[repr(C)]
#[derive(
  Debug,
  Clone,
  Copy,
  Default,
  PartialEq,
  Eq,
  FromBytes,
  Immutable,
  IntoBytes,
  KnownLayout,
  Unaligned,
)]
pub(crate) struct ZSetHeader {
  /// Number of leaf anchor rows.
  pub leaf_cnt: U64,
}

impl ZSetHeader {
  /// Encodes the header into one metadata row.
  pub(crate) fn encode(self, meta: &mut ValkeyMeta) {
    meta.ext_header.clear();
    meta.ext_header.extend_from_slice(self.as_bytes());
  }
}

/// Fixed record of an external sorted set that never materialized a tree.
#[must_use]
pub fn zset_meta_empty() -> Vec<u8> {
  ZSetHeader::default().as_bytes().to_vec()
}

/// One dynamic bucket anchor: first score of the bucket and its element count.
#[repr(C)]
#[derive(
  Debug,
  Clone,
  Copy,
  Default,
  PartialEq,
  Eq,
  FromBytes,
  Immutable,
  IntoBytes,
  KnownLayout,
  Unaligned,
)]
pub(crate) struct ZBctAnchor {
  /// First sortable score covered by this bucket.
  pub start: U64,
  /// Number of elements covered by this bucket.
  pub count: U64,
}

impl ZBctAnchor {
  /// Builds one anchor record.
  #[inline]
  #[must_use]
  pub(crate) const fn new(start: u64, count: u64) -> Self {
    Self {
      start: U64::new(start),
      count: U64::new(count),
    }
  }

  /// Decodes one stored anchor record.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let (anchor, rest) = Self::read_from_prefix(raw).map_err(|_| Error::CorruptZSet)?;
    if !rest.is_empty() || raw.len() != ZSET_ANCHOR_BYTES {
      return Err(Error::CorruptZSet);
    }
    Ok(anchor)
  }
}

/// Whether one metadata row is an inline sorted set.
#[inline]
pub(crate) fn zset_is_inline(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == ZSET_ENC_INLINE
}

/// Whether one metadata row is an external sorted set.
#[inline]
pub(crate) fn zset_is_external(meta: &ValkeyMeta) -> bool {
  meta.encoding_tag() == ZSET_ENC_EXTERNAL
}

/// Serialized byte count of the inline element sequence in `ext_header`.
#[inline]
pub(crate) fn zset_inline_encoded_len(item_li: &[ZItem]) -> usize {
  item_li.iter().fold(4_usize, |len, item| {
    len
      .saturating_add(4)
      .saturating_add(item.member.len())
      .saturating_add(8)
  })
}

/// Whether one sorted set still fits inline.
///
/// The member length is only compared as a `usize`, so a member larger than
/// the container inline cap promotes to an external row instead of failing a
/// `u16` cast.
#[inline]
pub(crate) fn zset_inline_fits(item_li: &[ZItem], inline_max: usize) -> bool {
  item_li.len() <= INLINE_MAX_ITEMS && zset_inline_encoded_len(item_li) <= inline_max
}

/// Encodes the inline element sequence carried in `ext_header`.
///
/// Only called once [`zset_inline_fits`] returned `true`. Lengths use four
/// bytes so a member is never limited by a narrow cast.
pub(crate) fn zset_inline_encode(item_li: &[ZItem]) -> Result<Vec<u8>> {
  let cnt = u32::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
  let mut out = Vec::with_capacity(zset_inline_encoded_len(item_li));
  out.extend_from_slice(&cnt.to_be_bytes());
  for item in item_li {
    let len = u32::try_from(item.member.len()).map_err(|_| Error::TooLarge)?;
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&item.member);
    out.extend_from_slice(&zset_score_encode(item.score));
  }
  Ok(out)
}

/// Decodes an inline element sequence produced by [`zset_inline_encode`].
pub fn zset_inline_decode(raw: &[u8]) -> Result<Vec<ZItem>> {
  let mut reader = WireReader::new(raw);
  let cnt = usize::try_from(reader.u32().map_err(|_| Error::CorruptZSet)?)
    .map_err(|_| Error::CorruptZSet)?;
  let mut out = Vec::with_capacity(cnt.min(INLINE_MAX_ITEMS));
  for _ in 0..cnt {
    let len = usize::try_from(reader.u32().map_err(|_| Error::CorruptZSet)?)
      .map_err(|_| Error::CorruptZSet)?;
    let member = reader.take(len).map_err(|_| Error::CorruptZSet)?.to_vec();
    let score = zset_score_decode(reader.take(8).map_err(|_| Error::CorruptZSet)?)?;
    out.push(ZItem { score, member });
  }
  if !reader.is_empty() {
    return Err(Error::CorruptZSet);
  }
  Ok(out)
}

/// Sorts elements into the native `(score, member)` order.
pub(crate) fn zset_item_sort(item_li: &mut [ZItem]) {
  item_li.sort_by(|left, right| {
    left
      .score
      .total_cmp(&right.score)
      .then_with(|| left.member.cmp(&right.member))
  });
}

/// Builds the primary `D` score row of one member.
#[must_use]
pub fn zset_data_key(tenant_id: TenantId, phys: PhysDb, version: u64, member: &[u8]) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Data, member)
}

/// Builds one `I` score-order index row.
#[must_use]
pub fn zset_index_key(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  sortable: u64,
  member: &[u8],
) -> Vec<u8> {
  let mut payload = Vec::with_capacity(8 + member.len());
  payload.extend_from_slice(&sortable.to_be_bytes());
  payload.extend_from_slice(member);
  sub_key(tenant_id, phys, version, SubTag::Index, &payload)
}

/// Builds the inclusive start of the score-order index of one version.
#[must_use]
pub fn zset_index_start(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Index, b"")
}

/// Builds the exclusive end of the score-order index of one version.
#[must_use]
pub fn zset_index_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  set_index_end(tenant_id, phys, version)
}

/// Builds the inclusive start of the primary rows of one version.
#[must_use]
pub fn zset_data_start(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Data, b"")
}

/// Builds the exclusive end of the primary rows of one version.
#[must_use]
pub fn zset_data_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  chunk_end(tenant_id, phys, version)
}

/// Builds one dynamic anchor row keyed by level and first score.
#[must_use]
pub fn zset_bct_key(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  level: u8,
  start: u64,
) -> Vec<u8> {
  let mut payload = [0_u8; 9];
  payload[0] = level;
  payload[1..9].copy_from_slice(&start.to_be_bytes());
  sub_key(tenant_id, phys, version, SubTag::Bct, &payload)
}

/// Builds the common prefix of every anchor row of one version.
#[must_use]
pub(crate) fn zset_bct_row_prefix(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Bct, b"")
}

/// Builds one leaf shard delta row keyed by level, bucket start and shard.
///
/// The ten-byte payload appends the shard index to the plain anchor layout, so
/// every shard row of one bucket sorts between the plain rows of its own start
/// and the next bucket.
#[must_use]
pub(crate) fn zset_bct_shard_key(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  start: u64,
  shard: u8,
) -> Vec<u8> {
  let mut payload = [0_u8; 10];
  payload[0] = ZSET_BCT_LEVEL_LEAF;
  payload[1..9].copy_from_slice(&start.to_be_bytes());
  payload[9] = shard;
  sub_key(tenant_id, phys, version, SubTag::Bct, &payload)
}

/// Selects the shard row of one sortable score.
///
/// The mapping depends on the score bytes only, so every writer of one element
/// always lands on the same shard row while distinct scores spread evenly.
#[inline]
#[must_use]
pub(crate) fn zset_bct_shard_of(sortable: u64) -> u8 {
  (xxh3_64(&sortable.to_be_bytes()) % u64::from(ZSET_BCT_SHARD_CNT)) as u8
}

/// Strips one leaf shard row into its bucket start and shard index.
///
/// A plain nine-byte anchor row (a bucket kept whole in one row) decodes as
/// shard zero, so a tree written before a split never reads as two buckets.
pub(crate) fn zset_bct_shard_decode(prefix: &[u8], key: &[u8]) -> Result<(u64, u8)> {
  let payload = key.strip_prefix(prefix).ok_or(Error::CorruptZSet)?;
  if payload.first().copied() != Some(ZSET_BCT_LEVEL_LEAF) {
    return Err(Error::CorruptZSet);
  }
  let raw: [u8; 8] = payload
    .get(1..9)
    .ok_or(Error::CorruptZSet)?
    .try_into()
    .map_err(|_| Error::CorruptZSet)?;
  let shard = payload.get(9).copied().unwrap_or(0);
  if shard >= ZSET_BCT_SHARD_CNT {
    return Err(Error::CorruptZSet);
  }
  Ok((u64::from_be_bytes(raw), shard))
}

/// Builds the exclusive end of one anchor level.
#[must_use]
pub(crate) fn zset_bct_level_end(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  level: u8,
) -> Vec<u8> {
  let mut payload = [0_u8; 9];
  payload[0] = level.saturating_add(1);
  sub_key(tenant_id, phys, version, SubTag::Bct, &payload)
}

/// Builds the prefix that bounds one anchor level.
#[must_use]
pub(crate) fn zset_bct_prefix(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  level: u8,
  start: u64,
) -> Vec<u8> {
  let mut payload = [0_u8; 9];
  payload[0] = level;
  payload[1..9].copy_from_slice(&start.to_be_bytes());
  sub_key(tenant_id, phys, version, SubTag::Bct, &payload)
}

/// Strips one index row into its sortable score and member bytes.
pub(crate) fn zset_index_decode(prefix: &[u8], key: &[u8]) -> Result<(u64, Vec<u8>)> {
  let payload = key.strip_prefix(prefix).ok_or(Error::CorruptZSet)?;
  let raw_bit: [u8; 8] = payload
    .get(..8)
    .ok_or(Error::CorruptZSet)?
    .try_into()
    .map_err(|_| Error::CorruptZSet)?;
  let member = payload.get(8..).ok_or(Error::CorruptZSet)?.to_vec();
  Ok((u64::from_be_bytes(raw_bit), member))
}

/// Strips one anchor row into its level and first score.
pub(crate) fn zset_bct_decode(prefix: &[u8], key: &[u8]) -> Result<(u8, u64)> {
  let payload = key.strip_prefix(prefix).ok_or(Error::CorruptZSet)?;
  let level = *payload.first().ok_or(Error::CorruptZSet)?;
  let raw: [u8; 8] = payload
    .get(1..9)
    .ok_or(Error::CorruptZSet)?
    .try_into()
    .map_err(|_| Error::CorruptZSet)?;
  Ok((level, u64::from_be_bytes(raw)))
}

/// Encodes one stored score as the shared little-endian representation.
#[inline]
#[must_use]
pub(crate) fn zset_score_encode(score: f64) -> [u8; 8] {
  score.to_le_bytes()
}

/// Decodes one stored score from the shared little-endian representation.
///
/// A stored `NaN` is corruption and negative zero collapses onto positive zero,
/// so every reader observes the same canonical score.
pub fn zset_score_decode(raw: &[u8]) -> Result<f64> {
  let bit: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptZSet)?;
  let score = f64::from_le_bytes(bit);
  if score.is_nan() {
    return Err(Error::CorruptZSet);
  }
  Ok(if score == 0.0 { 0.0 } else { score })
}

/// Shifts one counter without wrapping below zero.
#[inline]
pub(crate) fn zset_count_shift(cur: u64, delta: i64) -> u64 {
  if delta >= 0 {
    cur.saturating_add(u64::try_from(delta).unwrap_or(u64::MAX))
  } else {
    cur.saturating_sub(delta.unsigned_abs())
  }
}

/// Builds the score-order range of a `BYSCORE` selector.
pub(crate) fn zset_score_range(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  min: ZScoreBound,
  max: ZScoreBound,
) -> Option<ByteRange> {
  let start = zset_score_lower(tenant_id, phys, version, min)?;
  let end = zset_score_upper(tenant_id, phys, version, max)?;
  (start < end).then_some((start, end))
}

fn zset_score_lower(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  min: ZScoreBound,
) -> Option<Vec<u8>> {
  match min {
    ZScoreBound::NegInf => Some(zset_index_start(tenant_id, phys, version)),
    // An unbounded positive side as a lower bound still admits elements whose
    // stored score is exactly `+inf`, so the range starts at that encoding.
    ZScoreBound::PosInf => Some(zset_index_key(
      tenant_id,
      phys,
      version,
      zset_sortable_encode(f64::INFINITY),
      b"",
    )),
    ZScoreBound::Incl(score) => {
      let sortable = zset_sortable_encode(zset_score_norm(score).ok()?);
      Some(zset_index_key(tenant_id, phys, version, sortable, b""))
    }
    ZScoreBound::Excl(score) => {
      let sortable = zset_sortable_encode(zset_score_norm(score).ok()?);
      let next = sortable.checked_add(1)?;
      Some(zset_index_key(tenant_id, phys, version, next, b""))
    }
  }
}

fn zset_score_upper(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  max: ZScoreBound,
) -> Option<Vec<u8>> {
  match max {
    ZScoreBound::PosInf => Some(zset_index_end(tenant_id, phys, version)),
    // Symmetrically, `-inf` as the upper bound keeps elements scored `-inf`.
    ZScoreBound::NegInf => Some(zset_index_key(
      tenant_id,
      phys,
      version,
      zset_sortable_encode(f64::NEG_INFINITY).saturating_add(1),
      b"",
    )),
    ZScoreBound::Incl(score) => {
      let sortable = zset_sortable_encode(zset_score_norm(score).ok()?);
      match sortable.checked_add(1) {
        Some(next) => Some(zset_index_key(tenant_id, phys, version, next, b"")),
        None => Some(zset_index_end(tenant_id, phys, version)),
      }
    }
    ZScoreBound::Excl(score) => {
      let sortable = zset_sortable_encode(zset_score_norm(score).ok()?);
      Some(zset_index_key(tenant_id, phys, version, sortable, b""))
    }
  }
}

/// Builds the primary-row range of a `BYLEX` selector.
pub(crate) fn zset_lex_range(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  min: &ZLexBound,
  max: &ZLexBound,
) -> Option<ByteRange> {
  let start = match min {
    ZLexBound::NegInf => zset_data_start(tenant_id, phys, version),
    ZLexBound::PosInf => return None,
    ZLexBound::Incl(member) => zset_data_key(tenant_id, phys, version, member),
    ZLexBound::Excl(member) => {
      let mut key = zset_data_key(tenant_id, phys, version, member);
      key.push(0);
      key
    }
  };
  let end = match max {
    ZLexBound::PosInf => zset_data_end(tenant_id, phys, version),
    ZLexBound::NegInf => return None,
    ZLexBound::Incl(member) => {
      let mut key = zset_data_key(tenant_id, phys, version, member);
      key.push(0);
      key
    }
    ZLexBound::Excl(member) => zset_data_key(tenant_id, phys, version, member),
  };
  (start < end).then_some((start, end))
}
