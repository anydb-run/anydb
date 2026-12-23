//! Configuration, change record and ordered batch types for [`super::CdcPipeline`].

use anydb_base::Tso;
use anydb_spi_sql::{CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, MutationChange};
use anydb_spi_type::{CommitTs, DatabaseId, EngineId, KeyspaceSlot, TableId, TenantId};

use crate::{Error, Result, safepoint::tso_to_hlc};

/// Default maximum number of changes emitted by one [`crate::CdcPipeline::poll`].
pub const DEFAULT_BATCH_MAX: usize = 1024;

/// Default capacity bound of the ordered spill buffer.
pub const DEFAULT_SPILL_CAP: usize = 8192;

/// Default payload byte bound of the ordered spill buffer.
const DEFAULT_SPILL_MAX_BYTES: usize = 64 << 20;

/// Logical half-open key range observed by one feed.
pub type CdcKeyRange = (Vec<u8>, Vec<u8>);

/// Immutable configuration of one keyspace CDC subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineCfg {
  /// Logical keyspace slot; `Sys` is the control plane, `Engine` a data plane.
  pub slot: KeyspaceSlot,
  /// Tenant container associated with emitted logical batches.
  pub tenant_id: TenantId,
  /// Database associated with emitted logical batches.
  pub db_id: DatabaseId,
  /// First commit timestamp to deliver.
  pub start_ts: Tso,
  /// Whether writes tagged by an inbound replica are suppressed.
  pub filter_loop: bool,
  /// Whether previous values are requested when supported by the backend.
  pub old_value: bool,
  /// Maximum changes per emitted batch.
  pub batch_max: usize,
  /// Maximum changes waiting in the reorder heap and spill buffer.
  pub spill_cap: usize,
  /// Maximum payload bytes waiting in the reorder heap and spill buffer.
  pub spill_max_bytes: usize,
  /// Sorted, disjoint logical key ranges observed by the feed.
  ///
  /// An empty list subscribes to the whole keyspace. A narrowed list lets the
  /// source drop unrelated physical ranges and lets the pipeline filter the
  /// high-frequency coordination tables that share one source range with the
  /// metadata prefix.
  pub key_range_li: Vec<CdcKeyRange>,
}

impl PipelineCfg {
  /// Builds anti-loop, old-value-enabled defaults for one engine keyspace.
  #[must_use]
  pub const fn new(engine: EngineId, start_ts: Tso) -> Self {
    Self::for_slot(KeyspaceSlot::Engine(engine), start_ts)
  }

  /// Builds defaults for an explicit keyspace slot.
  #[must_use]
  pub const fn for_slot(slot: KeyspaceSlot, start_ts: Tso) -> Self {
    Self {
      slot,
      tenant_id: TenantId::ROOT,
      db_id: DatabaseId::new(0),
      start_ts,
      filter_loop: true,
      old_value: true,
      batch_max: DEFAULT_BATCH_MAX,
      spill_cap: DEFAULT_SPILL_CAP,
      spill_max_bytes: DEFAULT_SPILL_MAX_BYTES,
      key_range_li: Vec::new(),
    }
  }

  /// Restricts the feed to the logical key range `[start, end)`.
  #[must_use]
  pub fn with_key_range(mut self, start: Vec<u8>, end: Vec<u8>) -> Self {
    self.key_range_li.push((start, end));
    self
  }

  /// Engine of the subscribed keyspace, or `None` for the control plane.
  #[inline]
  #[must_use]
  pub const fn engine(&self) -> Option<EngineId> {
    match self.slot {
      KeyspaceSlot::Sys => None,
      KeyspaceSlot::Engine(engine) => Some(engine),
    }
  }
}

/// One owned committed mutation emitted by the pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcChange {
  /// Put or delete operation.
  pub op: ChangeOp,
  /// Logical key without the API v2 keyspace prefix.
  pub key: Vec<u8>,
  /// After-image for a put, absent for a delete.
  pub value: Option<Vec<u8>>,
  /// Before-image when supplied by the source.
  pub old_value: Option<Vec<u8>>,
  /// Transaction start timestamp.
  pub start_ts: Tso,
  /// Transaction commit timestamp.
  pub commit_ts: Tso,
  /// Origin tag used for anti-loop suppression.
  pub origin: CdcOrigin,
}

impl CdcChange {
  /// Builds one locally originated put change.
  #[must_use]
  pub fn put(key: Vec<u8>, value: Vec<u8>, start_ts: Tso, commit_ts: Tso) -> Self {
    Self {
      op: ChangeOp::Put,
      key,
      value: Some(value),
      old_value: None,
      start_ts,
      commit_ts,
      origin: CdcOrigin::Local,
    }
  }

  /// Builds one locally originated delete change.
  #[must_use]
  pub fn delete(key: Vec<u8>, start_ts: Tso, commit_ts: Tso) -> Self {
    Self {
      op: ChangeOp::Delete,
      key,
      value: None,
      old_value: None,
      start_ts,
      commit_ts,
      origin: CdcOrigin::Local,
    }
  }

  /// Borrows this change as an SPI payload.
  ///
  /// The event conversion always pairs a `Put` with an after-image, so the
  /// fallback is defensive only and never drops a committed value.
  #[must_use]
  pub fn mutation_change(&self) -> MutationChange<'_> {
    match self.op {
      ChangeOp::Put => match self.value.as_deref() {
        Some(value) => MutationChange::Put(value),
        None => MutationChange::Put(&[]),
      },
      ChangeOp::Delete => MutationChange::Delete,
    }
  }
}

/// One ordered batch of owned changes together with its safe watermark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcChangeBatch {
  /// Logical keyspace slot the changes were read from.
  pub slot: KeyspaceSlot,
  /// Watermark up to which every committed transaction is present.
  pub resolved_ts: Tso,
  /// Changes ordered by `(commit_ts, start_ts)`.
  pub change_li: Vec<CdcChange>,
}

impl CdcChangeBatch {
  /// Number of changes in the batch.
  #[inline]
  pub fn len(&self) -> usize {
    self.change_li.len()
  }

  /// Whether the batch carries no change.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.change_li.is_empty()
  }

  /// Engine of the batch, or `None` for the `_sys` control plane.
  #[inline]
  #[must_use]
  pub const fn engine(&self) -> Option<EngineId> {
    match self.slot {
      KeyspaceSlot::Sys => None,
      KeyspaceSlot::Engine(engine) => Some(engine),
    }
  }

  /// Whether this batch ends every transaction it carries.
  ///
  /// A non-final slice of a transaction larger than `batch_max` keeps
  /// `resolved_ts` below its commit timestamp. The whole batch is therefore
  /// complete exactly when its watermark covers the last change commit.
  #[must_use]
  pub fn txn_complete(&self) -> bool {
    match self.change_li.last() {
      Some(last) => self.resolved_ts >= last.commit_ts,
      None => true,
    }
  }

  /// Borrows the batch as SPI mutations without copying key or value bytes.
  #[must_use]
  pub fn mutation_li(&self) -> Vec<LogicalMutation<'_>> {
    self
      .change_li
      .iter()
      .map(|change| LogicalMutation {
        table_id: TableId::new(0),
        key: &change.key,
        change: change.mutation_change(),
        old_value: change.old_value.as_deref(),
        start_ts: CommitTs::new(tso_to_hlc(change.start_ts)),
        commit_ts: CommitTs::new(tso_to_hlc(change.commit_ts)),
        origin: change.origin,
      })
      .collect()
  }

  /// Runs `emit` with the SPI view of this batch.
  ///
  /// # Errors
  ///
  /// Returns [`Error::SysSlotForSink`] because the shared `LogicalBatch`
  /// contract has no control-plane variant.
  pub fn logical<R>(&self, emit: impl FnOnce(LogicalBatch<'_>) -> R) -> Result<R> {
    let engine = self.engine().ok_or(Error::SysSlotForSink)?;
    let mutation_li = self.mutation_li();
    Ok(emit(LogicalBatch {
      engine,
      tenant_id: TenantId::ROOT,
      db_id: DatabaseId::new(0),
      resolved_ts: CommitTs::new(tso_to_hlc(self.resolved_ts)),
      mutation_li: &mutation_li,
    }))
  }
}
