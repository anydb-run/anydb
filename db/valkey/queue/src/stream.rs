//! Stream identifiers, entries, consumer-group rows and physical key layout.
//!
//! Stream entries live under the versioned `D` data family keyed by a
//! 16-byte big-endian `(milliseconds, sequence)` identifier, so a plain range
//! scan visits entries in logical order. Consumer groups, their consumers and
//! both pending-entry indexes live under the `G` sub-key family, length
//! prefixed so that one group name can never be a byte prefix of another.

use core::{
  fmt::{self, Display, Formatter},
  time::Duration,
};

use ihash::HashMap;

use crate::error::{Error, Result};

/// Byte width of one encoded stream identifier.
pub(crate) const STREAM_ID_LEN: usize = 16;
/// Byte width of one encoded group metadata row.
pub(crate) const GROUP_META_LEN: usize = 40;
/// Byte width of one encoded consumer metadata row.
pub(crate) const CONSUMER_META_LEN: usize = 24;
/// Byte width of the stream-specific metadata extension.
pub(crate) const STREAM_STATE_LEN: usize = 48;

/// One millisecond-sequence stream identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct StreamId {
  /// Milliseconds part.
  pub ms: u64,
  /// Sequence part inside the millisecond.
  pub seq: u64,
}

impl StreamId {
  /// Smallest identifier.
  pub const ZERO: Self = Self { ms: 0, seq: 0 };
  /// Largest identifier.
  pub const MAX: Self = Self {
    ms: u64::MAX,
    seq: u64::MAX,
  };

  /// Builds one identifier.
  #[inline]
  #[must_use]
  pub const fn new(ms: u64, seq: u64) -> Self {
    Self { ms, seq }
  }

  /// Parses a textual `ms-seq` identifier.
  ///
  /// A bare milliseconds part is shorthand for a zero sequence number, so
  /// `XADD key 0 field value` parses as `0-0` just like Valkey.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    match raw.iter().position(|byte| *byte == b'-') {
      Some(dash) => {
        let ms = parse_u64(raw.get(..dash).ok_or(Error::InvalidId)?)?;
        let seq = parse_u64(raw.get(dash + 1..).ok_or(Error::InvalidId)?)?;
        Ok(Self { ms, seq })
      }
      None => Ok(Self {
        ms: parse_u64(raw)?,
        seq: 0,
      }),
    }
  }

  /// Encodes the identifier into its 16-byte ordered key payload.
  #[inline]
  #[must_use]
  pub fn encode(&self) -> [u8; STREAM_ID_LEN] {
    encode_id(*self)
  }

  /// Decodes one ordered key payload.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let ms = read_u64(raw, 0)?;
    let seq = read_u64(raw, 8)?;
    Ok(Self { ms, seq })
  }

  /// Successor identifier, or `None` at the maximum.
  #[inline]
  #[must_use]
  pub fn succ(&self) -> Option<Self> {
    if self.seq != u64::MAX {
      return Some(Self::new(self.ms, self.seq + 1));
    }
    if self.ms != u64::MAX {
      return Some(Self::new(self.ms + 1, 0));
    }
    None
  }
}

impl Display for StreamId {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}-{}", self.ms, self.seq)
  }
}

/// One inclusive or exclusive range endpoint of a stream identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdBound {
  /// The smallest identifier, `-`.
  Minus,
  /// The largest identifier, `+`.
  Plus,
  /// Inclusive `id`.
  Included(StreamId),
  /// Exclusive `(id`.
  Excluded(StreamId),
}

impl IdBound {
  /// Parses one textual range endpoint.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b"-" {
      return Ok(Self::Minus);
    }
    if raw == b"+" {
      return Ok(Self::Plus);
    }
    if let Some(rest) = raw.strip_prefix(b"(") {
      return Ok(Self::Excluded(StreamId::parse(rest)?));
    }
    Ok(Self::Included(StreamId::parse(raw)?))
  }
}

/// Identifier supplied to `XADD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddId {
  /// Fully automatic `*`.
  Auto,
  /// Partial automatic `<ms>-*`.
  AutoSeq(u64),
  /// Explicit `ms-seq`.
  Explicit(StreamId),
}

impl AddId {
  /// Parses one textual `XADD` identifier.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b"*" {
      return Ok(Self::Auto);
    }
    if let Some(ms_raw) = raw.strip_suffix(b"-*") {
      return Ok(Self::AutoSeq(parse_u64(ms_raw)?));
    }
    Ok(Self::Explicit(StreamId::parse(raw)?))
  }
}

/// Identifier supplied to `XREAD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamReadId {
  /// Read entries strictly after this identifier.
  Id(StreamId),
  /// Read only entries appended after the command starts, `$`.
  Last,
}

impl StreamReadId {
  /// Parses one textual read identifier.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b"$" {
      return Ok(Self::Last);
    }
    Ok(Self::Id(StreamId::parse(raw)?))
  }
}

/// Initial last-delivered identifier of a new consumer group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupStart {
  /// Current stream tail, `$`.
  Last,
  /// Explicit identifier.
  Id(StreamId),
}

impl GroupStart {
  /// Parses one textual group start.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b"$" {
      return Ok(Self::Last);
    }
    Ok(Self::Id(StreamId::parse(raw)?))
  }
}

/// Identifier supplied to `XREADGROUP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupReadId {
  /// New entries after the group tail, `>`.
  New,
  /// History of the consumer pending list after one identifier.
  History(StreamId),
}

impl GroupReadId {
  /// Parses one textual read identifier.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b">" {
      return Ok(Self::New);
    }
    Ok(Self::History(StreamId::parse(raw)?))
  }
}

/// One stream entry: identifier plus its flat field/value sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamEntry {
  /// Entry identifier.
  pub id: StreamId,
  /// Flat field/value sequence.
  pub field_li: Vec<Vec<u8>>,
}

/// Entries returned for one stream key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRead {
  /// Stream key.
  pub key: Vec<u8>,
  /// Entries in stream order.
  pub entry_li: Vec<StreamEntry>,
}

/// Trimming criterion of `XADD` and `XTRIM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimBy {
  /// Keep at most this many entries.
  MaxLen(u64),
  /// Drop every entry older than this identifier.
  MinId(StreamId),
}

/// One bounded trimming request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrimCfg {
  /// Trimming criterion.
  pub by: TrimBy,
  /// Approximate mode, `~`.
  pub approx: bool,
  /// Explicit work bound, valid only in approximate mode.
  pub limit: Option<usize>,
}

/// Options of `XADD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XAddCfg {
  /// Do not create a missing stream, `NOMKSTREAM`.
  pub nomkstream: bool,
  /// Trimming request applied after the append.
  pub trim: Option<TrimCfg>,
}

/// Snapshot of the `XINFO STREAM` fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamInfo {
  /// Number of live entries.
  pub len: u64,
  /// Oldest live entry.
  pub first: Option<StreamEntry>,
  /// Newest live entry.
  pub last: Option<StreamEntry>,
  /// Last generated identifier.
  pub last_id: StreamId,
  /// Largest identifier deleted so far.
  pub max_deleted_id: StreamId,
  /// Total number of entries ever added.
  pub entries_added: u64,
  /// Number of consumer groups.
  pub group_cnt: u64,
}

/// Snapshot of one `XINFO GROUPS` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupInfo {
  /// Group name.
  pub name: Vec<u8>,
  /// Number of consumers.
  pub consumer_cnt: u64,
  /// Number of pending entries.
  pub pending: u64,
  /// Last delivered identifier.
  pub last_delivered_id: StreamId,
  /// Number of entries read by the group, or `-1` when unknown.
  pub entries_read: i64,
  /// Entries added but not delivered yet.
  pub lag: u64,
}

/// Snapshot of one `XINFO CONSUMERS` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerInfo {
  /// Consumer name.
  pub name: Vec<u8>,
  /// Number of pending entries owned by the consumer.
  pub pending: u64,
  /// Milliseconds since the last attempted interaction.
  pub idle_ms: u64,
  /// Milliseconds since the last successful interaction.
  pub inactive_ms: u64,
}

/// One `XPENDING` summary row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerPending {
  /// Consumer name.
  pub name: Vec<u8>,
  /// Pending entries owned by the consumer.
  pub cnt: u64,
}

/// Summary returned by `XPENDING` without a range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSummary {
  /// Total pending entries.
  pub cnt: u64,
  /// Smallest pending identifier.
  pub min_id: Option<StreamId>,
  /// Largest pending identifier.
  pub max_id: Option<StreamId>,
  /// Per-consumer pending counts.
  pub consumer_pending_li: Vec<ConsumerPending>,
}

/// One extended `XPENDING` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingEntry {
  /// Pending identifier.
  pub id: StreamId,
  /// Consumer currently owning the entry.
  pub consumer: Vec<u8>,
  /// Milliseconds since the last delivery.
  pub idle_ms: u64,
  /// Delivery counter.
  pub delivery_cnt: u64,
}

/// Extended `XPENDING` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRangeCfg {
  /// Minimum idle time filter.
  pub idle_ms: Option<u64>,
  /// Inclusive or exclusive lower identifier.
  pub start: IdBound,
  /// Inclusive or exclusive upper identifier.
  pub end: IdBound,
  /// Maximum number of rows.
  pub count: usize,
  /// Optional consumer filter.
  pub consumer: Option<Vec<u8>>,
}

/// Options of `XCLAIM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XClaimCfg {
  /// Minimum idle time a pending entry must have before it can be claimed.
  pub min_idle_ms: u64,
  /// Reset the idle time relative to now.
  pub idle_ms: Option<u64>,
  /// Set the absolute last-delivery time.
  pub time_ms: Option<u64>,
  /// Set the delivery counter instead of incrementing it.
  pub retry_count: Option<u64>,
  /// Create a pending row for an identifier that is not pending yet.
  pub force: bool,
  /// Return identifiers only, without entry payloads.
  pub justid: bool,
  /// Optionally advance the group last-delivered identifier.
  pub last_id: Option<StreamId>,
}

/// One entry returned by `XCLAIM` or `XAUTOCLAIM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedEntry {
  /// Claimed identifier.
  pub id: StreamId,
  /// Entry payload, absent under `JUSTID` or when the entry was deleted.
  pub entry: Option<StreamEntry>,
}

/// Options of `XAUTOCLAIM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XAutoClaimCfg {
  /// Maximum number of claimed entries.
  pub count: usize,
  /// Minimum idle time a pending entry must have before it can be claimed.
  pub min_idle_ms: u64,
  /// Return identifiers only, without entry payloads.
  pub justid: bool,
}

/// Result of `XAUTOCLAIM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XAutoClaimOutcome {
  /// Cursor to resume the next scan from.
  pub next_start: StreamId,
  /// Claimed entries in identifier order.
  pub entry_li: Vec<ClaimedEntry>,
  /// Identifiers removed from the pending list because their entry is gone.
  pub deleted_id_li: Vec<StreamId>,
}

/// Options of `XREAD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XReadCfg {
  /// Maximum entries returned per key.
  pub count: Option<usize>,
  /// Optional client deadline; zero blocks forever.
  pub block: Option<Duration>,
}

/// Options of `XREADGROUP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XReadGroupCfg {
  /// Maximum entries returned per key.
  pub count: Option<usize>,
  /// Optional client deadline; zero blocks forever.
  pub block: Option<Duration>,
  /// Skip pending-entry creation, `NOACK`.
  pub noack: bool,
}

/// Stream-specific metadata extension.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamState {
  /// Last generated identifier.
  pub last_id: StreamId,
  /// Total number of entries ever added.
  pub entries_added: u64,
  /// Largest identifier deleted so far.
  pub max_deleted_id: StreamId,
  /// Number of consumer groups.
  pub group_cnt: u64,
}

impl StreamState {
  /// Empty stream state.
  pub(crate) const fn new() -> Self {
    Self {
      last_id: StreamId::ZERO,
      entries_added: 0,
      max_deleted_id: StreamId::ZERO,
      group_cnt: 0,
    }
  }

  /// Serializes the extension bytes.
  pub(crate) fn encode(&self) -> [u8; STREAM_STATE_LEN] {
    let mut out = [0_u8; STREAM_STATE_LEN];
    write_u64(&mut out, 0, self.last_id.ms);
    write_u64(&mut out, 8, self.last_id.seq);
    write_u64(&mut out, 16, self.entries_added);
    write_u64(&mut out, 24, self.max_deleted_id.ms);
    write_u64(&mut out, 32, self.max_deleted_id.seq);
    write_u64(&mut out, 40, self.group_cnt);
    out
  }

  /// Reads the extension bytes.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != STREAM_STATE_LEN {
      return Err(Error::CorruptStream);
    }
    Ok(Self {
      last_id: StreamId::new(read_u64(raw, 0)?, read_u64(raw, 8)?),
      entries_added: read_u64(raw, 16)?,
      max_deleted_id: StreamId::new(read_u64(raw, 24)?, read_u64(raw, 32)?),
      group_cnt: read_u64(raw, 40)?,
    })
  }
}

/// Group metadata row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GroupMeta {
  /// Last delivered identifier.
  pub last_id: StreamId,
  /// Number of entries read by the group.
  pub entries_read: i64,
  /// Number of pending entries owned by the group.
  pub pel_cnt: u64,
  /// Number of consumers.
  pub consumer_cnt: u64,
}

impl GroupMeta {
  /// Serializes the group row.
  pub(crate) fn encode(&self) -> [u8; GROUP_META_LEN] {
    let mut out = [0_u8; GROUP_META_LEN];
    write_u64(&mut out, 0, self.last_id.ms);
    write_u64(&mut out, 8, self.last_id.seq);
    write_i64(&mut out, 16, self.entries_read);
    write_u64(&mut out, 24, self.pel_cnt);
    write_u64(&mut out, 32, self.consumer_cnt);
    out
  }

  /// Reads one group row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != GROUP_META_LEN {
      return Err(Error::CorruptStream);
    }
    Ok(Self {
      last_id: StreamId::new(read_u64(raw, 0)?, read_u64(raw, 8)?),
      entries_read: read_i64(raw, 16)?,
      pel_cnt: read_u64(raw, 24)?,
      consumer_cnt: read_u64(raw, 32)?,
    })
  }
}

/// Consumer metadata row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ConsumerMeta {
  /// Last attempted interaction.
  pub seen_ms: u64,
  /// Last successful interaction.
  pub active_ms: u64,
  /// Number of pending entries owned by the consumer.
  pub pel_cnt: u64,
}

impl ConsumerMeta {
  /// Serializes the consumer row.
  pub(crate) fn encode(&self) -> [u8; CONSUMER_META_LEN] {
    let mut out = [0_u8; CONSUMER_META_LEN];
    write_u64(&mut out, 0, self.seen_ms);
    write_u64(&mut out, 8, self.active_ms);
    write_u64(&mut out, 16, self.pel_cnt);
    out
  }

  /// Reads one consumer row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != CONSUMER_META_LEN {
      return Err(Error::CorruptStream);
    }
    Ok(Self {
      seen_ms: read_u64(raw, 0)?,
      active_ms: read_u64(raw, 8)?,
      pel_cnt: read_u64(raw, 16)?,
    })
  }
}

/// One group-wide pending entry row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingMeta {
  /// Consumer currently owning the entry.
  pub consumer: Vec<u8>,
  /// Last delivery time.
  pub delivery_ms: u64,
  /// Delivery counter.
  pub delivery_cnt: u64,
}

impl PendingMeta {
  /// Serializes the pending row.
  pub(crate) fn encode(&self) -> Result<Vec<u8>> {
    let len = u16::try_from(self.consumer.len()).map_err(|_| Error::BadOption)?;
    let mut out = Vec::with_capacity(2 + self.consumer.len() + 16);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&self.consumer);
    out.extend_from_slice(&self.delivery_ms.to_be_bytes());
    out.extend_from_slice(&self.delivery_cnt.to_be_bytes());
    Ok(out)
  }

  /// Reads one pending row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let len = usize::from(read_u16(raw, 0)?);
    let consumer_end = 2_usize.checked_add(len).ok_or(Error::CorruptStream)?;
    let consumer = raw
      .get(2..consumer_end)
      .ok_or(Error::CorruptStream)?
      .to_vec();
    Ok(Self {
      consumer,
      delivery_ms: read_u64(raw, consumer_end)?,
      delivery_cnt: read_u64(raw, consumer_end + 8)?,
    })
  }
}

/// Encodes one identifier into its ordered 16-byte payload.
#[inline]
pub(crate) fn encode_id(id: StreamId) -> [u8; STREAM_ID_LEN] {
  let mut out = [0_u8; STREAM_ID_LEN];
  write_u64(&mut out, 0, id.ms);
  write_u64(&mut out, 8, id.seq);
  out
}

/// Bounds one count argument against the configured ceiling.
pub(crate) fn check_count(count: Option<usize>, max: usize) -> Result<usize> {
  let limit = count.unwrap_or(max);
  if limit > max {
    return Err(Error::BadCount);
  }
  Ok(limit)
}

/// Deduplicates one identifier sequence while preserving its order.
pub(crate) fn unique_id_li(id_li: &[StreamId]) -> Vec<StreamId> {
  let mut out = Vec::with_capacity(id_li.len());
  for id in id_li {
    if !out.contains(id) {
      out.push(*id);
    }
  }
  out
}

/// Accumulates one signed pending-count delta per consumer.
pub(crate) fn add_consumer_delta(delta: &mut HashMap<Vec<u8>, i64>, consumer: &[u8], value: i64) {
  let slot = delta.entry(consumer.to_vec()).or_insert(0);
  *slot = slot.saturating_add(value);
}

fn parse_u64(raw: &[u8]) -> Result<u64> {
  if raw.is_empty() {
    return Err(Error::InvalidId);
  }
  let mut out = 0_u64;
  for byte in raw {
    if !byte.is_ascii_digit() {
      return Err(Error::InvalidId);
    }
    out = out
      .checked_mul(10)
      .and_then(|value| value.checked_add(u64::from(byte - b'0')))
      .ok_or(Error::InvalidId)?;
  }
  Ok(out)
}

pub(crate) fn read_u16(raw: &[u8], off: usize) -> Result<u16> {
  let end = off.checked_add(2).ok_or(Error::CorruptStream)?;
  let raw: [u8; 2] = raw
    .get(off..end)
    .ok_or(Error::CorruptStream)?
    .try_into()
    .map_err(|_| Error::CorruptStream)?;
  Ok(u16::from_be_bytes(raw))
}

fn read_u64(raw: &[u8], off: usize) -> Result<u64> {
  let end = off.checked_add(8).ok_or(Error::CorruptStream)?;
  let raw: [u8; 8] = raw
    .get(off..end)
    .ok_or(Error::CorruptStream)?
    .try_into()
    .map_err(|_| Error::CorruptStream)?;
  Ok(u64::from_be_bytes(raw))
}

fn read_i64(raw: &[u8], off: usize) -> Result<i64> {
  let end = off.checked_add(8).ok_or(Error::CorruptStream)?;
  let raw: [u8; 8] = raw
    .get(off..end)
    .ok_or(Error::CorruptStream)?
    .try_into()
    .map_err(|_| Error::CorruptStream)?;
  Ok(i64::from_be_bytes(raw))
}

fn write_u64(out: &mut [u8], off: usize, value: u64) {
  if let Some(slot) = out.get_mut(off..off + 8) {
    slot.copy_from_slice(&value.to_be_bytes());
  }
}

fn write_i64(out: &mut [u8], off: usize, value: i64) {
  if let Some(slot) = out.get_mut(off..off + 8) {
    slot.copy_from_slice(&value.to_be_bytes());
  }
}
