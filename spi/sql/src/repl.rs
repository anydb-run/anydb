//! Anti-loop origin tagging, logical change batches, DDL replication, and `!Send` replication SPIs.

use core::{future::Future, num::NonZeroU8};

use anydb_spi_rel::{SchemaFence, TableMeta};
use anydb_spi_type::{CommitTs, DatabaseId, EngineId, TableId, TenantId};

use crate::error::{SqlErr, SqlResult};

/// Maximum anti-loop `txn_source` tag reserved for inbound replication streams (`1..=15`).
const MAX_REPLICA_SOURCE_TAG: u8 = 15;

/// Validated non-zero anti-loop replication source tag in `1..=15`.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReplicaTag(NonZeroU8);

impl ReplicaTag {
  /// Smallest valid replica tag.
  pub const MIN: Self = Self(NonZeroU8::MIN);

  /// Validates a replica source tag in `1..=15`.
  #[inline]
  pub const fn new(tag: u8) -> SqlResult<Self> {
    if tag == 0 || tag > MAX_REPLICA_SOURCE_TAG {
      return Err(SqlErr::InvalidReplicaTag(tag));
    }
    Ok(Self(NonZeroU8::MIN.saturating_add(tag - 1)))
  }

  /// Numeric low-byte tag written onto replicated mutations.
  #[inline]
  #[must_use]
  pub const fn get(self) -> u8 {
    self.0.get()
  }
}

/// Origin of a mutation used to suppress bidirectional replication echo loops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub enum CdcOrigin {
  /// Locally originated write (`txn_source == 0`).
  #[default]
  Local,
  /// Inbound replication write tagged with `1..=15`.
  Replica(ReplicaTag),
}

impl CdcOrigin {
  /// Decodes a raw `txn_source` value using its low-byte anti-loop tag mask.
  #[inline]
  #[must_use]
  pub const fn from_txn_source(raw: u64) -> Self {
    let low = (raw & 0xFF) as u8;
    if low == 0 || low > MAX_REPLICA_SOURCE_TAG {
      Self::Local
    } else {
      Self::Replica(ReplicaTag(NonZeroU8::MIN.saturating_add(low - 1)))
    }
  }

  /// Whether this mutation originated from a remote replica.
  #[inline]
  #[must_use]
  pub const fn is_replica(self) -> bool {
    matches!(self, Self::Replica(_))
  }

  /// Numeric low-byte `txn_source` value.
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChangeOp {
  /// Key insert or overwrite.
  Put,
  /// Key deletion.
  Delete,
}

/// Committed payload of one logical mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationChange<'a> {
  /// Insert or overwrite carrying its committed after-image.
  Put(&'a [u8]),
  /// Deletion with no after-image.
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

  /// Committed after-image, or `None` for a deletion.
  #[inline]
  #[must_use]
  pub const fn value(&self) -> Option<&'a [u8]> {
    match self {
      Self::Put(val) => Some(*val),
      Self::Delete => None,
    }
  }
}

/// One table-scoped logical mutation ordered by commit watermark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogicalMutation<'a> {
  /// Target relational table identifier.
  pub table_id: TableId,
  /// Encoded row or key bytes.
  pub key: &'a [u8],
  /// Put or delete payload.
  pub change: MutationChange<'a>,
  /// Optional previous value captured before commit.
  pub old_value: Option<&'a [u8]>,
  /// Transaction start timestamp.
  pub start_ts: CommitTs,
  /// Transaction commit timestamp.
  pub commit_ts: CommitTs,
  /// Write origin tag for anti-loop suppression.
  pub origin: CdcOrigin,
}

impl<'a> LogicalMutation<'a> {
  /// Operation kind derived from [`Self::change`].
  #[inline]
  #[must_use]
  pub const fn op(&self) -> ChangeOp {
    self.change.op()
  }

  /// Committed after-image, or `None` for a deletion.
  #[inline]
  #[must_use]
  pub const fn value(&self) -> Option<&'a [u8]> {
    self.change.value()
  }
}

/// Ordered slice of committed logical mutations emitted up to `resolved_ts`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogicalBatch<'a> {
  /// Engine owning these changes.
  pub engine: EngineId,
  /// Tenant container owning these changes.
  pub tenant_id: TenantId,
  /// Database owning these changes.
  pub db_id: DatabaseId,
  /// Safe watermark up to which all committed transactions are included.
  pub resolved_ts: CommitTs,
  /// Ordered mutations belonging to this watermark batch.
  pub mutation_li: &'a [LogicalMutation<'a>],
}

/// One inbound DDL statement applied inside a caller-opened engine transaction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DdlStatement<'a> {
  /// Schema version fence identifying tenant, database, schema, table, and version.
  pub fence: SchemaFence,
  /// Upstream commit timestamp of the schema change.
  pub commit_ts: CommitTs,
  /// Decoded DDL statement text.
  pub sql: &'a str,
  /// Optional updated table descriptor accompanying the DDL statement.
  pub table_meta: Option<&'a TableMeta>,
}

/// Per-core `!Send` inbound replica applier SPI driven by primary replication streams.
pub trait ReplSourceSpi {
  /// Engine receiving inbound replicated changes.
  const ENGINE: EngineId;

  /// Borrowed native batch representing one upstream commit or watermark frame.
  type Batch<'b>;

  /// Native durable checkpoint type of the upstream stream.
  type Checkpoint: Copy + PartialEq + Eq;

  /// Non-zero anti-loop source tag written onto applied mutations.
  fn txn_source_tag(&self) -> ReplicaTag;

  /// Applies a decoded upstream batch and returns the advanced durable checkpoint.
  fn apply_batch<'a, 'b>(
    &'a mut self,
    batch: &'b Self::Batch<'b>,
  ) -> impl Future<Output = SqlResult<Self::Checkpoint>> + use<'a, 'b, Self>;

  /// Last durably persisted source checkpoint.
  fn checkpoint(&self) -> Self::Checkpoint;
}

/// Per-core `!Send` inbound DDL applier SPI sharing the caller's batch transaction.
pub trait ReplDdlSpi {
  /// Engine receiving inbound DDL.
  const ENGINE: EngineId;

  /// Caller-opened transaction handle shared with same-batch DML mutations.
  type Txn;

  /// Applies an ordered DDL group inside `txn` without committing or rolling back independently.
  fn apply_ddl<'a, 'b>(
    &'a mut self,
    _txn: &'b mut Self::Txn,
    _ddl_li: &'b [DdlStatement<'b>],
  ) -> impl Future<Output = SqlResult<()>> + use<'a, 'b, Self> {
    async {
      Err(SqlErr::Unsupported(
        "inbound DDL executor is not implemented".into(),
      ))
    }
  }
}

/// Per-core `!Send` outbound replication encoder SPI driven by logical CDC batches.
pub trait ReplSinkSpi {
  /// Engine emitting outbound replicated changes.
  const ENGINE: EngineId;

  /// Outbound wire frame yielded to a downstream subscriber.
  type Frame<'a>
  where
    Self: 'a;

  /// Encodes one ordered logical batch into an outbound frame.
  fn encode_batch<'a, 'b>(
    &'a mut self,
    batch: &'b LogicalBatch<'b>,
  ) -> impl Future<Output = SqlResult<Option<Self::Frame<'a>>>> + use<'a, 'b, Self>;

  /// Advances the durable subscriber confirmation watermark.
  fn ack_watermark(&mut self, confirmed_ts: CommitTs) -> impl Future<Output = SqlResult<()>>;
}
