//! Anti-loop origin tagging, logical change batches, and `!Send` replication sink SPI.

use core::{
  future::Future,
  num::{NonZeroU8, NonZeroU64},
};

use anydb_spi_type::{CommitTs, DatabaseId, EngineId, TableId, TenantId};

use crate::Result;

/// Maximum anti-loop `txn_source` tag reserved for inbound replication streams (`1..=15`).
const MAX_REPLICA_SOURCE_TAG: u8 = 15;

/// Validated non-zero anti-loop replication source tag in `1..=15`.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReplicaTag(NonZeroU8);

impl ReplicaTag {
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
  /// Inbound replication write carrying a wide source identifier (`>= 16`).
  ReplicaWide(NonZeroU64),
}

impl CdcOrigin {
  /// Decodes a raw `txn_source` value, never folding any non-zero source into [`Self::Local`].
  #[inline]
  #[must_use]
  pub const fn from_txn_source(raw: u64) -> Self {
    let Some(nz) = NonZeroU64::new(raw) else {
      return Self::Local;
    };
    if raw <= MAX_REPLICA_SOURCE_TAG as u64 {
      let low = raw.to_le_bytes()[0];
      Self::Replica(ReplicaTag(NonZeroU8::MIN.saturating_add(low - 1)))
    } else {
      Self::ReplicaWide(nz)
    }
  }

  /// Whether this mutation originated from a remote replica.
  #[inline]
  #[must_use]
  pub const fn is_replica(self) -> bool {
    matches!(self, Self::Replica(_) | Self::ReplicaWide(_))
  }
}

/// Single-track committed payload of one logical mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationChange<'a> {
  /// Insert or overwrite carrying its committed after-image.
  Put(&'a [u8]),
  /// Deletion with no after-image.
  Delete,
}

impl<'a> MutationChange<'a> {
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
  ) -> impl Future<Output = Result<Option<Self::Frame<'a>>>> + use<'a, 'b, Self>;

  /// Advances the durable subscriber confirmation watermark.
  fn ack_watermark(&mut self, confirmed_ts: CommitTs) -> impl Future<Output = Result<()>>;
}
