//! Keyspace-scoped ordered `EventFeedV2` pipeline.
//!
//! [`CdcPipeline`] multiplexes one TiKV 9 `EventFeedV2` stream over the shared
//! [`anydb_kv::TiKvTransport`] of a [`anydb_kv::KeyspaceHandle`]. Committed rows
//! are released only below the region/store `ResolvedTs`, sorted by
//! `(commit_ts, start_ts)` and turned into an `anydb_engine_spi::LogicalBatch`
//! whose mutations borrow the pipeline's owned spill buffer.
//!
//! Replica-originated writes (`txn_source` in `1..=15`) are dropped before they
//! can reach a `ReplSinkSpi`, so an inbound `ReplSourceSpi` apply can never Echo
//! back through the outbound replication stream.

use std::collections::VecDeque;

use anydb_base::{EngineKind, Tso};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSinkSpi};
use anydb_kv::{
  CdcClient, CdcEvent, CdcOp, CdcSource, GcPd, GrpcCdcSource, KeyspaceCodec, KeyspaceHandle,
  KvIdentity, OldValueCache,
};
use hio_sync::{AbortSource, AbortToken};

use crate::{Error, Result, SafePointRegistration};

/// Default maximum number of changes emitted by one [`CdcPipeline::poll`].
pub const DEFAULT_BATCH_MAX: usize = 1024;

/// Default capacity of the ordered spill buffer.
pub const DEFAULT_SPILL_CAP: usize = 8192;

/// Immutable configuration of one keyspace CDC subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelineCfg {
  /// Engine owning the subscribed keyspace.
  pub engine: EngineKind,
  /// First commit timestamp to deliver.
  pub start_ts: Tso,
  /// Whether writes tagged by an inbound replica are suppressed.
  pub filter_loop: bool,
  /// Whether previous values are requested from TiKV.
  pub old_value: bool,
  /// Maximum changes per emitted batch.
  pub batch_max: usize,
  /// Maximum changes retained in the spill buffer.
  pub spill_cap: usize,
}

impl PipelineCfg {
  /// Builds anti-loop, old-value-enabled defaults for `engine`.
  #[must_use]
  pub const fn new(engine: EngineKind, start_ts: Tso) -> Self {
    Self {
      engine,
      start_ts,
      filter_loop: true,
      old_value: true,
      batch_max: DEFAULT_BATCH_MAX,
      spill_cap: DEFAULT_SPILL_CAP,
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
  /// Before-image when TiKV or the fallback lookup supplied one.
  pub old_value: Option<Vec<u8>>,
  /// Transaction start timestamp.
  pub start_ts: Tso,
  /// Transaction commit timestamp.
  pub commit_ts: Tso,
  /// Origin tag used for anti-loop suppression.
  pub origin: CdcOrigin,
}

/// One ordered batch of owned changes together with its safe watermark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcChangeBatch {
  /// Engine owning the subscribed keyspace.
  pub engine: EngineKind,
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

  /// Borrows the batch as SPI mutations without copying key or value bytes.
  #[must_use]
  pub fn mutation_li(&self) -> Vec<LogicalMutation<'_>> {
    self
      .change_li
      .iter()
      .map(|change| LogicalMutation {
        op: change.op,
        key: &change.key,
        value: change.value.as_deref(),
        old_value: change.old_value.as_deref(),
        start_ts: change.start_ts,
        commit_ts: change.commit_ts,
        origin: change.origin,
      })
      .collect()
  }

  /// Runs `emit` with the SPI view of this batch.
  ///
  /// The slice lives for the duration of the callback only, matching the
  /// borrowed `LogicalBatch` contract without a self-referential struct.
  pub fn logical<R>(&self, emit: impl FnOnce(LogicalBatch<'_>) -> R) -> R {
    let mutation_li = self.mutation_li();
    emit(LogicalBatch {
      engine: self.engine,
      resolved_ts: self.resolved_ts,
      mutation_li: &mutation_li,
    })
  }
}

/// Ordered change pipeline for one API v2 keyspace.
pub struct CdcPipeline<S> {
  client: CdcClient<S>,
  engine: EngineKind,
  filter_loop: bool,
  batch_max: usize,
  spill_cap: usize,
  spill_li: VecDeque<(Tso, CdcChange)>,
  source_resolved_ts: Tso,
  emitted_ts: Tso,
  abort: AbortSource,
}

impl<S: CdcSource> CdcPipeline<S> {
  /// Subscribes `source` to `keyspace`.
  pub fn new(source: S, keyspace: KeyspaceCodec, cfg: PipelineCfg) -> Self {
    let batch_max = cfg.batch_max.max(1);
    Self {
      client: CdcClient::subscribe(
        source,
        keyspace,
        cfg.start_ts.get(),
        cfg.filter_loop,
        cfg.old_value,
      ),
      engine: cfg.engine,
      filter_loop: cfg.filter_loop,
      batch_max,
      spill_cap: cfg.spill_cap.max(batch_max),
      spill_li: VecDeque::new(),
      source_resolved_ts: cfg.start_ts,
      emitted_ts: cfg.start_ts,
      abort: AbortSource::new(),
    }
  }

  /// Engine owning the subscription.
  #[inline]
  pub const fn engine(&self) -> EngineKind {
    self.engine
  }

  /// Latest safe watermark emitted by the pipeline.
  #[inline]
  pub const fn resolved_ts(&self) -> Tso {
    self.emitted_ts
  }

  /// Last commit timestamp delivered by the underlying client.
  #[inline]
  pub const fn checkpoint_ts(&self) -> Tso {
    Tso::new(self.client.checkpoint_ts())
  }

  /// Number of changes waiting in the bounded spill buffer.
  #[inline]
  pub fn spill_cnt(&self) -> usize {
    self.spill_li.len()
  }

  /// Whether a change is buffered above the emitted watermark.
  #[inline]
  pub fn has_spill(&self) -> bool {
    !self.spill_li.is_empty()
  }

  /// Bounded old-value cache serving cold point-lookup fallbacks.
  #[inline]
  pub const fn old_value_cache(&self) -> &OldValueCache {
    self.client.old_value_cache()
  }

  /// Cancellation token handed to a replication sink.
  #[inline]
  pub fn abort_token(&self) -> AbortToken {
    self.abort.token()
  }

  /// Cancels the pipeline; the next sink call observes the abort.
  #[inline]
  pub fn abort(&self) {
    self.abort.abort();
  }

  /// Renews `registration` at the last emitted watermark.
  ///
  /// # Errors
  ///
  /// Forwards the PD service safe-point failure.
  pub async fn arm_safe_point<P: GcPd>(
    &self,
    pd: &P,
    registration: &SafePointRegistration,
  ) -> Result<Tso> {
    registration.arm_default(pd, self.emitted_ts).await
  }

  /// Fetches committed rows and emits at most `batch_max` ordered changes.
  ///
  /// # Errors
  ///
  /// Returns [`Error::SpillOverflow`] when one source poll produces more
  /// changes than the configured spill capacity. Buffered changes are retained,
  /// so a subsequent poll drains them instead of losing data. A regressed
  /// source watermark returns [`Error::ResolvedTsRegressed`].
  pub async fn poll(&mut self) -> Result<CdcChangeBatch> {
    if self.spill_li.is_empty() {
      let raw = self.client.poll().await?;
      let source_ts = Tso::new(raw.resolved_ts);
      if source_ts < self.source_resolved_ts {
        return Err(Error::ResolvedTsRegressed {
          prev: self.source_resolved_ts.get(),
          next: source_ts.get(),
        });
      }
      self.source_resolved_ts = source_ts;
      for event in raw.event_li {
        let change = change_of(event);
        if self.filter_loop && change.origin.is_replica() {
          continue;
        }
        self.spill_li.push_back((source_ts, change));
      }
      if self.spill_li.len() > self.spill_cap {
        return Err(Error::SpillOverflow {
          cap: self.spill_cap,
        });
      }
    }
    let take = self.batch_max.min(self.spill_li.len());
    let mut change_li = Vec::with_capacity(take);
    for _ in 0..take {
      if let Some((_, change)) = self.spill_li.pop_front() {
        change_li.push(change);
      }
    }
    change_li.sort_by_key(|change| (change.commit_ts, change.start_ts));
    // A partially drained source batch must not expose the full source
    // watermark: a subscriber persisting it could skip the still-buffered tail.
    let batch_ts = if change_li.is_empty() || self.spill_li.is_empty() {
      self.source_resolved_ts
    } else {
      change_li
        .last()
        .map_or(self.source_resolved_ts, |change| change.commit_ts)
    };
    if batch_ts < self.emitted_ts {
      return Err(Error::ResolvedTsRegressed {
        prev: self.emitted_ts.get(),
        next: batch_ts.get(),
      });
    }
    self.emitted_ts = batch_ts;
    Ok(CdcChangeBatch {
      engine: self.engine,
      resolved_ts: batch_ts,
      change_li,
    })
  }

  /// Polls one batch and forwards its `LogicalBatch` view to `sink`.
  ///
  /// An empty poll returns `None` without invoking the sink.
  ///
  /// # Errors
  ///
  /// Forwards every [`Self::poll`] failure and the sink encoding failure.
  pub async fn emit<Sink: ReplSinkSpi>(
    &mut self,
    sink: &mut Sink,
  ) -> Result<Option<CdcChangeBatch>> {
    let abort = self.abort.token();
    self.emit_with(sink, &abort).await
  }

  /// Polls one batch and forwards it to `sink` under an external abort token.
  ///
  /// # Errors
  ///
  /// Forwards every [`Self::poll`] failure and the sink encoding failure.
  pub async fn emit_with<Sink: ReplSinkSpi>(
    &mut self,
    sink: &mut Sink,
    abort: &AbortToken,
  ) -> Result<Option<CdcChangeBatch>> {
    let batch = self.poll().await?;
    if batch.is_empty() {
      return Ok(None);
    }
    let mutation_li = batch.mutation_li();
    let logical = LogicalBatch {
      engine: batch.engine,
      resolved_ts: batch.resolved_ts,
      mutation_li: &mutation_li,
    };
    sink.encode_batch(&logical, abort).await?;
    Ok(Some(batch))
  }
}

impl CdcPipeline<GrpcCdcSource> {
  /// Subscribes a [`KeyspaceHandle`] and multiplexes over its shared transport.
  ///
  /// The handle already carries the keyspace codec, so the same function serves
  /// `_sys`, `_pg`, `_mariadb`, `_oracle` and `_valkey`.
  pub fn from_handle(handle: &KeyspaceHandle, cfg: PipelineCfg) -> Self {
    let keyspace = handle.keyspace().clone();
    Self::new(handle.cdc_source(), keyspace, cfg)
  }
}

/// Maps a raw TiKV `txn_source` to its anti-loop origin.
///
/// Only `1..=15` is reserved for inbound replicas; zero and any out-of-range
/// value are local writes.
#[must_use]
pub fn origin_of(txn_source: u64) -> CdcOrigin {
  let Ok(tag) = u8::try_from(txn_source) else {
    return CdcOrigin::Local;
  };
  CdcOrigin::replica(tag).unwrap_or(CdcOrigin::Local)
}

/// Converts one client event into the owned pipeline view.
fn change_of(event: CdcEvent) -> CdcChange {
  let op = match event.op {
    CdcOp::Delete => ChangeOp::Delete,
    CdcOp::Insert | CdcOp::Update => ChangeOp::Put,
  };
  let value = match op {
    ChangeOp::Delete => None,
    ChangeOp::Put => Some(event.value),
  };
  CdcChange {
    op,
    key: event.key,
    value,
    old_value: event.old_value,
    start_ts: Tso::new(event.start_ts),
    commit_ts: Tso::new(event.commit_ts),
    origin: origin_of(event.txn_source),
  }
}
