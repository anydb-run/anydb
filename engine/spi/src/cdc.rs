//! Shared CDC mutation batch, anti-loop origin tagging and replication SPI traits.

use core::{future::Future, num::NonZeroU8};

use anydb_base::{EngineKind, Error, TimeoutBudget, Tso};
use hio_sync::AbortToken;

/// Anti-loop `txn_source` ceiling supported by TiKV CDC (`1..=15` reserved for inbound replicas).
const MAX_REPLICA_SOURCE_TAG: u8 = 15;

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
  pub const MIN: Self = Self(NonZeroU8::MIN);

  /// Validates a replica source tag in `1..=15`.
  ///
  /// # Errors
  ///
  /// Rejects zero (local origin) and any value above the TiKV-reserved range.
  pub const fn new(tag: u8) -> Result<Self, Error> {
    if tag == 0 || tag > MAX_REPLICA_SOURCE_TAG {
      return Err(Error::Scope("cdc replica source tag must be in 1..=15"));
    }
    Ok(Self(NonZeroU8::MIN.saturating_add(tag - 1)))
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

/// Committed payload of one logical mutation.
///
/// The enum keeps an after-image-less `Put` unrepresentable: only [`Self::Put`]
/// carries bytes, so a consumer never has to treat a missing value as an empty
/// one or silently skip an illegal combination.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationChange<'a> {
  /// Key insert or overwrite with its committed after-image.
  Put(&'a [u8]),
  /// Key deletion; no after-image exists.
  Delete,
}

impl<'a> MutationChange<'a> {
  /// Operation kind of this change.
  #[inline]
  #[must_use]
  pub const fn op(&self) -> ChangeOp {
    match self {
      Self::Put(_) => ChangeOp::Put,
      Self::Delete => ChangeOp::Delete,
    }
  }

  /// Committed after-image, `None` for a deletion.
  #[inline]
  #[must_use]
  pub const fn value(&self) -> Option<&'a [u8]> {
    match self {
      Self::Put(value) => Some(*value),
      Self::Delete => None,
    }
  }
}

/// One key-level logical mutation ordered by TiKV CDC `ResolvedTs`.
///
/// [`Self::change`] keeps an after-image-less put unrepresentable:
///
/// ```compile_fail
/// use anydb_base::Tso;
/// use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalMutation};
///
/// let mutation = LogicalMutation {
///   op: ChangeOp::Put,
///   key: b"k",
///   value: None,
///   old_value: None,
///   start_ts: Tso::ZERO,
///   commit_ts: Tso::ZERO,
///   origin: CdcOrigin::Local,
/// };
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogicalMutation<'a> {
  /// Physical TiKV key without API v2 keyspace prefix.
  pub key: &'a [u8],
  /// Put or delete payload; a put always carries its after-image.
  pub change: MutationChange<'a>,
  /// Previous value when `OldValueCache` or fallback lookup succeeded.
  pub old_value: Option<&'a [u8]>,
  /// Transaction start TSO.
  pub start_ts: Tso,
  /// Transaction commit TSO.
  pub commit_ts: Tso,
  /// Write origin tag for bidirectional anti-loop filtering.
  pub origin: CdcOrigin,
}

impl<'a> LogicalMutation<'a> {
  /// Operation kind derived from [`Self::change`].
  #[inline]
  #[must_use]
  pub const fn op(&self) -> ChangeOp {
    self.change.op()
  }

  /// Committed after-image, `None` for a deletion.
  #[inline]
  #[must_use]
  pub const fn value(&self) -> Option<&'a [u8]> {
    self.change.value()
  }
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
  type Batch<'b>;

  /// Native durable checkpoint of the upstream stream.
  type Checkpoint: Copy + PartialEq + Eq;

  /// Non-zero `txn_source` tag written onto TiKV mutations to prevent CDC echo loops.
  fn txn_source_tag(&self) -> ReplicaTag;

  /// Applies a decoded upstream batch transactionally and returns its checkpoint.
  fn apply_batch<'a, 'b>(
    &'a mut self,
    batch: &'b Self::Batch<'b>,
    abort: &'b AbortToken,
  ) -> impl Future<Output = Result<Self::Checkpoint, Error>> + use<'a, 'b, Self>;

  /// Last durably persisted source checkpoint.
  fn checkpoint(&self) -> Self::Checkpoint;
}

/// One inbound DDL statement applied inside a caller-opened engine transaction.
///
/// The statement stays engine-agnostic: `commit_scn` carries the upstream
/// commit position in the source engine's own space (an Oracle SCN, a WAL LSN
/// or a GTID-derived sequence), while `sql` is the decoded statement text. The
/// applier never parses or rewrites it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DdlStatement<'a> {
  /// Tenant owning the target keyspace.
  pub tenant_id: u64,
  /// Database owning the target keyspace.
  pub db_id: u64,
  /// Upstream commit position of the schema change.
  pub commit_scn: u64,
  /// Decoded DDL text.
  pub sql: &'a str,
}

/// Inbound DDL applier SPI shared by every replicated engine.
///
/// A DDL group must run inside the transaction the caller already opened for
/// the same upstream batch, so schema changes, row changes and the replication
/// checkpoint commit or roll back together. The SPI therefore receives a
/// borrowed transaction handle; it must never begin, commit or roll back a
/// transaction of its own.
///
/// Engines without a real DDL executor keep the default method and fail
/// loudly with [`Error::Unsupported`] instead of silently skipping schema
/// changes.
pub trait ReplDdlSpi {
  /// Engine receiving inbound DDL.
  const ENGINE: EngineKind;

  /// Caller-opened transaction handle shared with same-batch row mutations.
  ///
  /// The applier binds this to its native transaction type, for example a
  /// storage `SqlTxn`, so one transaction carries DML, DDL and the checkpoint.
  type Txn;

  /// Applies one ordered DDL group inside `txn`.
  ///
  /// # Errors
  ///
  /// The default implementation returns [`Error::Unsupported`]; a real
  /// executor returns its own failure, which rolls the whole batch back.
  fn apply_ddl<'a, 'b>(
    &'a mut self,
    _txn: &'b mut Self::Txn,
    _ddl_li: &'b [DdlStatement<'b>],
  ) -> impl Future<Output = Result<(), Error>> + use<'a, 'b, Self> {
    async {
      Err(Error::Unsupported(
        "inbound DDL executor is not implemented",
      ))
    }
  }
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
  fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
    timeout: TimeoutBudget,
    abort: &'b AbortToken,
  ) -> impl Future<Output = Result<Option<Self::Frame<'a>>, Error>> + use<'a, 'b, Self>;

  /// Advances the durable subscriber confirmation watermark for the PD 9 GC safe point.
  fn ack_watermark(
    &mut self,
    confirmed_ts: Tso,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> impl Future<Output = Result<(), Error>>;
}
