//! Shared CDC mutation batch, anti-loop origin tagging and replication SPI traits.

use core::future::Future;

use anydb_base::{EngineKind, Error, Tso};
use hio_sync::AbortToken;

/// Anti-loop `txn_source` ceiling supported by TiKV CDC (`1..=15` reserved for inbound replicas).
pub const MAX_REPLICA_SOURCE_TAG: u8 = 15;

/// Origin of a storage mutation used by `engine/cdc` to suppress replication echo loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CdcOrigin {
  /// Locally originated write (`txn_source == 0`).
  #[default]
  Local,
  /// Inbound replication write tagged with low-byte `txn_source` in `1..=15`.
  Replica(u8),
}

impl CdcOrigin {
  /// Validates a replica source tag in `1..=15`.
  pub const fn replica(tag: u8) -> Result<Self, Error> {
    if tag == 0 || tag > MAX_REPLICA_SOURCE_TAG {
      return Err(Error::Scope("cdc replica source tag must be in 1..=15"));
    }
    Ok(Self::Replica(tag))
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
      Self::Replica(tag) => tag,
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
pub trait ReplSourceSpi {
  /// Engine receiving inbound replicated changes.
  const ENGINE: EngineKind;

  /// Non-zero `txn_source` tag written onto TiKV mutations to prevent CDC echo loops.
  fn txn_source_tag(&self) -> u8;

  /// Applies a decoded upstream batch transactionally and returns the persisted checkpoint TSO.
  fn apply_batch(
    &mut self,
    batch: &LogicalBatch<'_>,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<Tso, Error>>;

  /// Last durably persisted source checkpoint TSO.
  fn checkpoint_ts(&self) -> Tso;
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

  /// Advances the durable subscriber confirmation watermark (feeding PD `ServiceSafePointV2`).
  fn ack_watermark(&mut self, confirmed_ts: Tso) -> impl Future<Output = Result<(), Error>>;
}
