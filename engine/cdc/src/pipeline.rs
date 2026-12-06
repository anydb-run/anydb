//! Keyspace-scoped ordered `EventFeedV2` pipeline.
//!
//! [`CdcPipeline`] multiplexes one TiKV 9 `EventFeedV2` stream over the shared
//! [`anydb_kv::TiKvTransport`] of a [`anydb_kv::TiKvClient`]. Committed rows
//! are released only below the region/store `ResolvedTs`, sorted by
//! `(commit_ts, start_ts)` and turned into an `anydb_engine_spi::LogicalBatch`
//! whose mutations borrow the pipeline's owned spill buffer.
//!
//! Batches are cut on whole transaction boundaries. When one transaction alone
//! exceeds `batch_max` it is streamed in ordered slices, but the emitted
//! watermark then stays at the previous value until the last row of that
//! transaction leaves the buffer, so a subscriber can never persist a
//! watermark that skips a still-buffered row.
//!
//! Replica-originated writes (`txn_source` low byte in `1..=15`) are dropped
//! before they can reach a `ReplSinkSpi`, so an inbound `ReplSourceSpi` apply
//! can never echo back through the outbound replication stream.

use std::collections::VecDeque;

use anydb_base::{EngineKind, KeyspaceSlot, TimeoutBudget, Tso};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSinkSpi};
use anydb_kv::{
  CdcClient, CdcEvent, CdcOp, CdcSource, GcPd, GrpcCdcSource, KeyspaceCodec, KvIdentity, TiKvClient,
};
use hio::{Either, select};
use hio_sync::{AbortSource, AbortToken};

use crate::{Error, Result, SafePointRegistration};

/// Default maximum number of changes emitted by one [`CdcPipeline::poll`].
pub const DEFAULT_BATCH_MAX: usize = 1024;

/// Default soft capacity hint of the ordered spill buffer.
pub const DEFAULT_SPILL_CAP: usize = 8192;

/// Immutable configuration of one keyspace CDC subscription.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelineCfg {
  /// Logical keyspace slot; `Sys` is the control plane, `Engine` a data plane.
  pub slot: KeyspaceSlot,
  /// Engine owning the subscribed keyspace.
  ///
  /// A `Sys` subscription carries a nominal engine because the shared
  /// `LogicalBatch` view has no control-plane variant; [`CdcPipeline::slot`]
  /// remains the authoritative identity.
  pub engine: EngineKind,
  /// First commit timestamp to deliver.
  pub start_ts: Tso,
  /// Whether writes tagged by an inbound replica are suppressed.
  pub filter_loop: bool,
  /// Whether previous values are requested from TiKV.
  pub old_value: bool,
  /// Maximum changes per emitted batch.
  pub batch_max: usize,
  /// Soft capacity hint of the ordered spill buffer.
  pub spill_cap: usize,
}

impl PipelineCfg {
  /// Builds anti-loop, old-value-enabled defaults for one engine keyspace.
  #[must_use]
  pub const fn new(engine: EngineKind, start_ts: Tso) -> Self {
    Self::for_slot(KeyspaceSlot::Engine(engine), start_ts)
  }

  /// Builds defaults for an explicit keyspace slot.
  #[must_use]
  pub const fn for_slot(slot: KeyspaceSlot, start_ts: Tso) -> Self {
    let engine = match slot {
      KeyspaceSlot::Engine(engine) => engine,
      KeyspaceSlot::Sys => EngineKind::Pg,
    };
    Self {
      slot,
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
  keyspace: KeyspaceCodec,
  slot: KeyspaceSlot,
  engine: EngineKind,
  filter_loop: bool,
  batch_max: usize,
  spill_cap: usize,
  spill_li: VecDeque<CdcChange>,
  source_resolved_ts: Tso,
  emitted_ts: Tso,
  abort: AbortSource,
}

impl<S: CdcSource> CdcPipeline<S> {
  /// Subscribes `source` to `keyspace`.
  pub fn new(source: S, keyspace: KeyspaceCodec, cfg: PipelineCfg) -> Self {
    let batch_max = cfg.batch_max.max(1);
    let slot = cfg.slot;
    let engine = match slot {
      KeyspaceSlot::Engine(engine) => engine,
      KeyspaceSlot::Sys => cfg.engine,
    };
    Self {
      client: CdcClient::subscribe(
        source,
        keyspace.clone(),
        cfg.start_ts.get(),
        cfg.filter_loop,
        cfg.old_value,
      ),
      keyspace,
      slot,
      engine,
      filter_loop: cfg.filter_loop,
      batch_max,
      spill_cap: cfg.spill_cap,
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

  /// Logical keyspace slot of the subscription.
  #[inline]
  pub const fn slot(&self) -> KeyspaceSlot {
    self.slot
  }

  /// Subscribed keyspace codec.
  #[inline]
  pub const fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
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

  /// Number of changes waiting in the ordered spill buffer.
  #[inline]
  pub fn spill_cnt(&self) -> usize {
    self.spill_li.len()
  }

  /// Soft capacity hint of the spill buffer.
  #[inline]
  pub const fn spill_cap(&self) -> usize {
    self.spill_cap
  }

  /// Whether a change is buffered above the emitted watermark.
  #[inline]
  pub fn has_spill(&self) -> bool {
    !self.spill_li.is_empty()
  }

  /// Number of cached old-value fallback entries.
  #[inline]
  pub fn old_value_cache_len(&self) -> usize {
    self.client.old_value_cache().len()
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

  /// Renews `registration` at the last emitted watermark minus one.
  ///
  /// Registering `emitted_ts - 1` keeps the previous MVCC version readable for
  /// old-value lookups, matching the TiKV client and PG slot paths.
  ///
  /// # Errors
  ///
  /// Rejects a zero watermark and a registration for another keyspace or slot,
  /// then forwards the PD GC barrier failure.
  pub async fn arm_safe_point<P: GcPd>(
    &self,
    pd: &P,
    registration: &SafePointRegistration,
  ) -> Result<Tso> {
    if !registration.matches(&self.keyspace, self.slot) {
      return Err(Error::SafePointMismatch);
    }
    if self.emitted_ts == Tso::ZERO {
      return Err(Error::ZeroSafePoint);
    }
    registration
      .arm_default(pd, Tso::new(self.emitted_ts.get().saturating_sub(1)))
      .await
  }

  /// Fetches committed rows into the spill buffer.
  ///
  /// The pending gRPC poll races both the pipeline's own abort signal and the
  /// caller's external token, so an idle `EventFeedV2` stream never blocks a
  /// graceful shutdown.
  async fn fetch(&mut self, external: Option<&AbortToken>) -> Result<()> {
    if self.abort.is_aborted() || external.is_some_and(AbortToken::is_aborted) {
      return Err(Error::Aborted);
    }
    let abort = self.abort.token();
    let inner = select(self.client.poll(), abort.aborted());
    let raw = match external {
      Some(external) => match select(inner, external.aborted()).await {
        Either::Left(Either::Left(result)) => result?,
        Either::Left(Either::Right(())) | Either::Right(()) => {
          return Err(Error::Aborted);
        }
      },
      None => match inner.await {
        Either::Left(result) => result?,
        Either::Right(()) => return Err(Error::Aborted),
      },
    };
    // Zero means the frame carried no watermark hint, not a regression.
    if raw.resolved_ts != 0 {
      self.source_resolved_ts = self.source_resolved_ts.max(Tso::new(raw.resolved_ts));
    }
    for event in raw.event_li {
      let change = change_of(event);
      if change.commit_ts < self.emitted_ts {
        return Err(Error::ResolvedTsRegressed {
          prev: self.emitted_ts.get(),
          next: change.commit_ts.get(),
        });
      }
      if self.filter_loop && change.origin.is_replica() {
        continue;
      }
      self.spill_li.push_back(change);
    }
    Ok(())
  }

  /// Plans the next slice without mutating the buffer.
  ///
  /// The slice always ends on a whole transaction boundary unless one
  /// transaction alone exceeds `batch_max`. The returned watermark only
  /// advances past commits whose every row leaves in this slice.
  fn plan_batch(&self) -> (usize, Tso) {
    let len = self.spill_li.len();
    if len == 0 {
      return (0, self.source_resolved_ts.max(self.emitted_ts));
    }
    let mut take = 0_usize;
    while take < len {
      let key = txn_key(&self.spill_li[take]);
      let mut end = take;
      while end < len && txn_key(&self.spill_li[end]) == key {
        end += 1;
      }
      let txn_len = end - take;
      if take == 0 {
        take = if txn_len <= self.batch_max {
          end
        } else {
          self.batch_max
        };
      } else if take + txn_len <= self.batch_max {
        take = end;
      } else {
        break;
      }
      if take >= self.batch_max {
        break;
      }
    }
    let last = self.spill_li[take - 1].commit_ts;
    let batch_ts = if take == len {
      self.source_resolved_ts.max(last)
    } else if self.spill_li[take].commit_ts > last {
      last
    } else {
      // A same-transaction remainder is still buffered: never advance to its
      // commit timestamp yet.
      self.emitted_ts
    };
    (take, batch_ts)
  }

  /// Fetches committed rows and emits at most one transaction-aligned batch.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Aborted`] when the pipeline was cancelled and
  /// [`Error::ResolvedTsRegressed`] when the source delivered a change below
  /// the emitted watermark.
  pub async fn poll(&mut self) -> Result<CdcChangeBatch> {
    if self.abort.is_aborted() {
      return Err(Error::Aborted);
    }
    if self.spill_li.is_empty() {
      self.fetch(None).await?;
    }
    let (take, batch_ts) = self.plan_batch();
    if batch_ts < self.emitted_ts {
      return Err(Error::ResolvedTsRegressed {
        prev: self.emitted_ts.get(),
        next: batch_ts.get(),
      });
    }
    let change_li: Vec<CdcChange> = self.spill_li.drain(..take).collect();
    self.emitted_ts = batch_ts;
    Ok(CdcChangeBatch {
      engine: self.engine,
      resolved_ts: batch_ts,
      change_li,
    })
  }

  /// Polls one batch and forwards its `LogicalBatch` view to `sink`.
  ///
  /// An empty poll returns `None` without invoking the sink. The encoded frame
  /// is returned to the caller instead of being dropped.
  ///
  /// # Errors
  ///
  /// Forwards every [`Self::poll`] failure and the sink encoding failure.
  pub async fn emit<'a, Sink: ReplSinkSpi>(
    &'a mut self,
    sink: &'a mut Sink,
    timeout: TimeoutBudget,
  ) -> Result<Option<(Tso, Option<Sink::Frame<'a>>)>> {
    let abort = self.abort.token();
    self.emit_with(sink, timeout, &abort).await
  }

  /// Polls one batch and forwards it to `sink` under an external abort token.
  ///
  /// The spill buffer and emitted watermark are committed only after
  /// `encode_batch` succeeds, so a failed or cancelled sink call can be retried
  /// without losing a batch.
  ///
  /// # Errors
  ///
  /// Forwards every [`Self::poll`] failure and the sink encoding failure.
  pub async fn emit_with<'a, Sink: ReplSinkSpi>(
    &'a mut self,
    sink: &'a mut Sink,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<(Tso, Option<Sink::Frame<'a>>)>> {
    if abort.is_aborted() || self.abort.is_aborted() {
      return Err(Error::Aborted);
    }
    if self.spill_li.is_empty() {
      self.fetch(Some(abort)).await?;
    }
    let (take, batch_ts) = self.plan_batch();
    if batch_ts < self.emitted_ts {
      return Err(Error::ResolvedTsRegressed {
        prev: self.emitted_ts.get(),
        next: batch_ts.get(),
      });
    }
    if take == 0 {
      return Ok(None);
    }
    let change_li: Vec<CdcChange> = self.spill_li.iter().take(take).cloned().collect();
    let batch = CdcChangeBatch {
      engine: self.engine,
      resolved_ts: batch_ts,
      change_li,
    };
    let mutation_li = batch.mutation_li();
    let logical = LogicalBatch {
      engine: batch.engine,
      resolved_ts: batch.resolved_ts,
      mutation_li: &mutation_li,
    };
    let frame = sink.encode_batch(&logical, timeout, abort).await?;
    self.spill_li.drain(..take);
    self.emitted_ts = batch_ts;
    Ok(Some((batch_ts, frame)))
  }
}

impl CdcPipeline<GrpcCdcSource> {
  /// Subscribes a [`TiKvClient`] and multiplexes over its shared transport.
  ///
  /// The slot is taken from the client so a pipeline can never be silently
  /// bound to another engine's keyspace.
  pub fn from_client(client: &TiKvClient, cfg: PipelineCfg) -> Self {
    let keyspace = client.keyspace().clone();
    let mut cfg = cfg;
    if let Some(slot) = client.slot() {
      cfg.slot = slot;
    }
    Self::new(client.cdc_source(), keyspace, cfg)
  }
}

/// Maps a raw TiKV `txn_source` to its anti-loop origin.
///
/// Only the low byte carries the tag; TiKV reserves the high bits for flags
/// such as `LOSSY_DDL_REORG_SOURCE`.
#[must_use]
pub fn origin_of(txn_source: u64) -> CdcOrigin {
  CdcOrigin::from_txn_source(txn_source)
}

/// Transaction identity used to keep a batch on whole-transaction boundaries.
#[inline]
fn txn_key(change: &CdcChange) -> (u64, u64) {
  (change.commit_ts.get(), change.start_ts.get())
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
