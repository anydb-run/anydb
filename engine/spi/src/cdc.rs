//! Shared CDC mutation batch, anti-loop origin tagging and replication SPI traits.

use core::{future::Future, num::NonZeroU8};

use anydb_base::{EngineKind, Error, Tso};
use hio_sync::AbortToken;

/// Anti-loop `txn_source` ceiling supported by TiKV CDC (`1..=15` reserved for inbound replicas).
pub const MAX_REPLICA_SOURCE_TAG: u8 = 15;

/// Validated non-zero anti-loop `txn_source` tag.
///
/// The private field and the `1..=15` constructor invariant make an illegal
/// tag unrepresentable: `CdcOrigin` still fits in one byte thanks to the
/// `NonZeroU8` niche, and no caller can build a replica origin that TiKV CDC
/// would either ignore or confuse with its reserved high bits.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReplicaTag(NonZeroU8);

impl ReplicaTag {
  /// Smallest valid tag, used by single-source default configurations.
  pub const MIN: Self = match NonZeroU8::new(1) {
    Some(tag) => Self(tag),
    None => unreachable!(),
  };

  /// Validates a replica source tag in `1..=15`.
  ///
  /// # Errors
  ///
  /// Rejects zero (local origin) and any value above the TiKV-reserved range.
  pub const fn new(tag: u8) -> Result<Self, Error> {
    if tag == 0 || tag > MAX_REPLICA_SOURCE_TAG {
      return Err(Error::Scope("cdc replica source tag must be in 1..=15"));
    }
    match NonZeroU8::new(tag) {
      Some(tag) => Ok(Self(tag)),
      None => Err(Error::Scope("cdc replica source tag must be in 1..=15")),
    }
  }

  /// Numeric low-byte tag written onto TiKV mutation requests.
  #[inline]
  #[must_use]
  pub const fn get(self) -> u8 {
    self.0.get()
  }
}

/// Origin of a storage mutation used by `engine/cdc` to suppress replication echo loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CdcOrigin {
  /// Locally originated write (`txn_source == 0`).
  #[default]
  Local,
  /// Inbound replication write tagged with low-byte `txn_source` in `1..=15`.
  Replica(ReplicaTag),
}

impl CdcOrigin {
  /// Validates a replica source tag in `1..=15`.
  ///
  /// # Errors
  ///
  /// Forwards the [`ReplicaTag::new`] validation failure.
  pub fn replica(tag: u8) -> Result<Self, Error> {
    match ReplicaTag::new(tag) {
      Ok(tag) => Ok(Self::Replica(tag)),
      Err(err) => Err(err),
    }
  }

  /// Decodes a raw TiKV `txn_source` using the TiKV 9 low-byte mask.
  ///
  /// TiKV reserves the high bits for flags such as `LOSSY_DDL_REORG_SOURCE`,
  /// so only `raw & 0xFF` carries the anti-loop tag.
  #[inline]
  #[must_use]
  pub fn from_txn_source(raw: u64) -> Self {
    let low = (raw & 0xFF) as u8;
    match ReplicaTag::new(low) {
      Ok(tag) => Self::Replica(tag),
      Err(_) => Self::Local,
    }
  }

  /// Whether this write came from a remote replication source.
  #[inline]
  #[must_use]
  pub const fn is_replica(self) -> bool {
    matches!(self, Self::Replica(_))
  }

  /// Numeric `txn_source` value encoded into TiKV mutation requests.
  #[inline]
  #[must_use]
  pub const fn txn_source(self) -> u8 {
    match self {
      Self::Local => 0,
      Self::Replica(tag) => tag.get(),
    }
  }
}

/// Mutation operation kind inside a logical change batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChangeOp {
  /// Key insert or overwrite.
  Put,
  /// Key deletion.
  Delete,
}

/// One key-level logical mutation ordered by TiKV CDC `ResolvedTs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogicalMutation<'a> {
  /// Put or delete operation.
  pub op: ChangeOp,
  /// Physical TiKV key without API v2 keyspace prefix.
  pub key: &'a [u8],
  /// Committed after-image bytes for `Put`.
  pub value: Option<&'a [u8]>,
  /// Previous value when `OldValueCache` or fallback lookup succeeded.
  pub old_value: Option<&'a [u8]>,
  /// Transaction start TSO.
  pub start_ts: Tso,
  /// Transaction commit TSO.
  pub commit_ts: Tso,
  /// Write origin tag for bidirectional anti-loop filtering.
  pub origin: CdcOrigin,
}

/// Ordered slice of committed changes emitted by `engine/cdc` or decoded by a replica stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogicalBatch<'a> {
  /// Engine keyspace owning these changes.
  pub engine: EngineKind,
  /// Safe watermark up to which all committed transactions are present.
  pub resolved_ts: Tso,
  /// Ordered mutations belonging to this watermark batch.
  pub mutation_li: &'a [LogicalMutation<'a>],
}

/// Inbound replica applier SPI driven by external primary replication streams.
///
/// Each engine owns its native record format and checkpoint: PostgreSQL uses
/// `pgoutput` frames with a WAL LSN, MariaDB uses GTID, Oracle uses SCN and
/// Valkey uses `(replid, offset)`. The TiKV-shaped [`LogicalBatch`] stays on the
/// outbound [`ReplSinkSpi`] side only.
pub trait ReplSourceSpi {
  /// Engine receiving inbound replicated changes.
  const ENGINE: EngineKind;

  /// Borrowed native batch of one upstream commit.
  type Batch<'a>
  where
    Self: 'a;

  /// Native durable checkpoint of the upstream stream.
  type Checkpoint: Copy + PartialEq + Eq;

  /// Non-zero `txn_source` tag written onto TiKV mutations to prevent CDC echo loops.
  fn txn_source_tag(&self) -> ReplicaTag;

  /// Applies a decoded upstream batch transactionally and returns its checkpoint.
  fn apply_batch<'a>(
    &'a mut self,
    batch: &'a Self::Batch<'a>,
    abort: &'a AbortToken,
  ) -> impl Future<Output = Result<Self::Checkpoint, Error>> + 'a;

  /// Last durably persisted source checkpoint.
  fn checkpoint(&self) -> Self::Checkpoint;
}

/// Outbound replication encoder SPI driven by `engine/cdc` `ResolvedTs` change streams.
pub trait ReplSinkSpi {
  /// Engine emitting outbound replicated changes.
  const ENGINE: EngineKind;

  /// Wire frame or protocol event yielded to a subscriber socket.
  type Frame<'a>
  where
    Self: 'a;

  /// Encodes one ordered CDC batch into a protocol-native outbound frame.
  fn encode_batch<'a>(
    &'a mut self,
    batch: &LogicalBatch<'_>,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<Option<Self::Frame<'a>>, Error>>;

  /// Advances the durable subscriber confirmation watermark for the PD 9 GC safe point.
  fn ack_watermark(&mut self, confirmed_ts: Tso) -> impl Future<Output = Result<(), Error>>;
}
