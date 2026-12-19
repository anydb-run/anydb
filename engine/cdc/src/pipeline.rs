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
//! Big-transaction slice contract: every slice preserves the transaction row
//! order and its `(commit_ts, start_ts)` identity; a non-final slice carries
//! `resolved_ts < commit_ts` (the previous emitted watermark), while the final
//! slice carries `resolved_ts >= commit_ts` and is the only slice allowed to
//! advance the durable watermark. Subscribers must project all slices of one
//! transaction exactly once, in order, and may use [`CdcChangeBatch::txn_complete`]
//! or the same `resolved_ts` comparison to detect the final slice.
//!
//! Replica-originated writes (`txn_source` low byte in `1..=15`) are dropped
//! before they can reach a `ReplSinkSpi`, so an inbound `ReplSourceSpi` apply
//! can never echo back through the outbound replication stream.

use std::{collections::VecDeque, future::poll_fn, task::Poll};

use anydb_base::{EngineKind, KeyspaceSlot, TimeoutBudget, Tso, cpu};
use anydb_engine_spi::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi,
};
use anydb_kv::{
  CdcClient, CdcEvent, CdcOp, CdcSource, GcPd, GrpcCdcSource, KeyspaceCodec, KvIdentity, TiKvClient,
};
use hio::{Either, select};
use hio_sync::{AbortSource, AbortToken};

use crate::{Error, ResolvedHeap, Result, SafePointRegistration};

/// Default maximum number of changes emitted by one [`CdcPipeline::poll`].
pub const DEFAULT_BATCH_MAX: usize = 1024;

/// Default capacity bound of the ordered spill buffer.
pub const DEFAULT_SPILL_CAP: usize = 8192;

/// Logical half-open key range observed by one feed.
pub type CdcKeyRange = (Vec<u8>, Vec<u8>);

/// Immutable configuration of one keyspace CDC subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineCfg {
  /// Logical keyspace slot; `Sys` is the control plane, `Engine` a data plane.
  pub slot: KeyspaceSlot,
  /// First commit timestamp to deliver.
  pub start_ts: Tso,
  /// Whether writes tagged by an inbound replica are suppressed.
  pub filter_loop: bool,
  /// Whether previous values are requested from TiKV.
  pub old_value: bool,
  /// Maximum changes per emitted batch.
  pub batch_max: usize,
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
  pub const fn new(engine: EngineKind, start_ts: Tso) -> Self {
    Self::for_slot(KeyspaceSlot::Engine(engine), start_ts)
  }

  /// Builds defaults for an explicit keyspace slot.
  #[must_use]
  pub const fn for_slot(slot: KeyspaceSlot, start_ts: Tso) -> Self {
    Self {
      slot,
      start_ts,
      filter_loop: true,
      old_value: true,
      batch_max: DEFAULT_BATCH_MAX,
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
  pub const fn engine(&self) -> Option<EngineKind> {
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
  /// Before-image when TiKV or the fallback lookup supplied one.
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
  pub const fn engine(&self) -> Option<EngineKind> {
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
        key: &change.key,
        change: change.mutation_change(),
        old_value: change.old_value.as_deref(),
        start_ts: change.start_ts,
        commit_ts: change.commit_ts,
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
      resolved_ts: self.resolved_ts,
      mutation_li: &mutation_li,
    }))
  }
}

/// Ordered change pipeline for one API v2 keyspace.
pub struct CdcPipeline<S> {
  client_li: Vec<CdcClient<S>>,
  keyspace: KeyspaceCodec,
  slot: KeyspaceSlot,
  filter_loop: bool,
  batch_max: usize,
  spill_li: VecDeque<CdcChange>,
  key_range_li: Vec<CdcKeyRange>,
  client_resolved_li: Vec<Tso>,
  event_heap: ResolvedHeap<CdcEvent>,
  source_resolved_ts: Tso,
  emitted_ts: Tso,
  abort: AbortSource,
}

impl<S: CdcSource> CdcPipeline<S> {
  /// Builds one pipeline around already constructed per-range clients.
  fn from_clients(client_li: Vec<CdcClient<S>>, keyspace: KeyspaceCodec, cfg: PipelineCfg) -> Self {
    let client_resolved_li = vec![cfg.start_ts; client_li.len()];
    Self {
      client_li,
      keyspace,
      slot: cfg.slot,
      filter_loop: cfg.filter_loop,
      batch_max: cfg.batch_max.max(1),
      spill_li: VecDeque::new(),
      key_range_li: cfg.key_range_li,
      client_resolved_li,
      event_heap: ResolvedHeap::new(),
      source_resolved_ts: cfg.start_ts,
      emitted_ts: cfg.start_ts,
      abort: AbortSource::new(),
    }
  }

  /// Engine owning the subscription, or `None` for the `_sys` control plane.
  #[inline]
  #[must_use]
  pub const fn engine(&self) -> Option<EngineKind> {
    match self.slot {
      KeyspaceSlot::Sys => None,
      KeyspaceSlot::Engine(engine) => Some(engine),
    }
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

  /// Last commit timestamp delivered by the underlying clients.
  #[inline]
  pub fn checkpoint_ts(&self) -> Tso {
    self
      .client_li
      .iter()
      .map(|client| Tso::new(client.checkpoint_ts()))
      .min()
      .unwrap_or(self.emitted_ts)
  }

  /// Number of changes waiting in the ordered spill buffer.
  #[inline]
  pub fn spill_cnt(&self) -> usize {
    self.spill_li.len()
  }

  /// Whether a change is buffered above the emitted watermark.
  #[inline]
  pub fn has_spill(&self) -> bool {
    !self.spill_li.is_empty()
  }

  /// Whether `key` falls inside one of the configured logical ranges.
  #[inline]
  fn accepts(&self, key: &[u8]) -> bool {
    self.key_range_li.is_empty()
      || self
        .key_range_li
        .iter()
        .any(|(start, end)| key >= start.as_slice() && key < end.as_slice())
  }

  /// Number of cached old-value fallback entries.
  #[inline]
  pub fn old_value_cache_len(&self) -> usize {
    self
      .client_li
      .iter()
      .map(|client| client.old_value_cache().len())
      .sum()
  }

  /// Subscribes `source` to `keyspace`.
  pub fn new(source: S, keyspace: KeyspaceCodec, cfg: PipelineCfg) -> Self
  where
    S: Clone,
  {
    let client_li = if cfg.key_range_li.is_empty() {
      vec![CdcClient::subscribe(
        source,
        keyspace.clone(),
        cfg.start_ts.get(),
        cfg.filter_loop,
        cfg.old_value,
      )]
    } else if cfg.key_range_li.len() == 1 {
      let (start, end) = &cfg.key_range_li[0];
      vec![CdcClient::subscribe_range(
        source,
        keyspace.clone(),
        cfg.start_ts.get(),
        cfg.filter_loop,
        cfg.old_value,
        (start, end),
      )]
    } else {
      cfg
        .key_range_li
        .iter()
        .map(|(start, end)| {
          CdcClient::subscribe_range(
            source.clone(),
            keyspace.clone(),
            cfg.start_ts.get(),
            cfg.filter_loop,
            cfg.old_value,
            (start, end),
          )
        })
        .collect()
    };
    Self::from_clients(client_li, keyspace, cfg)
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
    // Poll every per-range client concurrently and collect every sub-future
    // that is ready in the same wakeup. Pending clients are cancelled and
    // retried by the next fetch, so a slow range cannot head-of-line block a
    // ready range.
    let ready_li = {
      let mut fut_li: Vec<_> = self
        .client_li
        .iter_mut()
        .map(|client| Box::pin(client.poll()))
        .collect();
      let race = poll_fn(|cx| {
        let mut ready = Vec::new();
        for (idx, fut) in fut_li.iter_mut().enumerate() {
          if let Poll::Ready(result) = fut.as_mut().poll(cx) {
            ready.push((idx, result));
          }
        }
        if ready.is_empty() {
          Poll::Pending
        } else {
          Poll::Ready(ready)
        }
      });
      let inner = select(race, abort.aborted());
      match external {
        Some(external) => match select(inner, external.aborted()).await {
          Either::Left(Either::Left(ready)) => ready,
          Either::Left(Either::Right(())) | Either::Right(()) => {
            return Err(Error::Aborted);
          }
        },
        None => match inner.await {
          Either::Left(ready) => ready,
          Either::Right(()) => return Err(Error::Aborted),
        },
      }
    };
    let mut event_li = Vec::new();
    let mut first_err = None;
    for (idx, result) in ready_li {
      match result {
        Ok(batch) => {
          self.client_resolved_li[idx] =
            self.client_resolved_li[idx].max(Tso::new(batch.resolved_ts));
          event_li.extend(batch.event_li);
        }
        Err(err) => {
          if first_err.is_none() {
            first_err = Some(err);
          }
        }
      }
    }
    // Drop the coordination tables that share the source range with the
    // metadata prefix before they can reach ordering or invalidation logic.
    if !self.key_range_li.is_empty() {
      event_li.retain(|event| self.accepts(&event.key));
    }
    // Reject the whole frame before consuming it: a change below the emitted
    // watermark would break monotonicity.
    for event in &event_li {
      if event.commit_ts < self.emitted_ts.get() {
        return Err(Error::ResolvedTsRegressed {
          prev: self.emitted_ts.get(),
          next: event.commit_ts,
        });
      }
    }
    // Reorder each transaction by physical key in place. Metadata rows sort
    // before their versioned sub-rows, so no slice can expose a sub-row before
    // its container metadata arrives. Events above the minimum client
    // watermark stay in `event_heap` until every range has resolved past them.
    cpu::checkpoint()?;
    event_li.sort_by(|left, right| {
      (left.commit_ts, left.start_ts)
        .cmp(&(right.commit_ts, right.start_ts))
        .then_with(|| left.key.cmp(&right.key))
    });
    cpu::checkpoint()?;
    for event in event_li {
      self
        .event_heap
        .push(event.commit_ts, event.start_ts, event);
    }
    // A multi-range round can only advance to the slowest client's watermark.
    let resolved_ts = self
      .client_resolved_li
      .iter()
      .copied()
      .min()
      .unwrap_or(self.source_resolved_ts);
    self.source_resolved_ts = self.source_resolved_ts.max(resolved_ts);
    while let Some(entry) = self.event_heap.pop_ready(self.source_resolved_ts.get()) {
      let change = change_of(entry.item);
      if self.filter_loop && change.origin.is_replica() {
        continue;
      }
      self.spill_li.push_back(change);
    }
    if let Some(err) = first_err {
      return Err(err.into());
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
      self.source_resolved_ts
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
      slot: self.slot,
      resolved_ts: batch_ts,
      change_li,
    })
  }

  /// Polls one batch and forwards its `LogicalBatch` view to `sink`.
  ///
  /// An empty poll returns `None` without invoking the sink. The encoded frame
  /// is returned to the caller instead of being dropped, and it borrows only
  /// the sink, so the pipeline is free again as soon as the call returns.
  ///
  /// # Errors
  ///
  /// Forwards every [`Self::poll`] failure, a slot/engine mismatch, and the
  /// sink encoding failure.
  pub async fn emit<'s, Sink: ReplSinkSpi>(
    &mut self,
    sink: &'s mut Sink,
    timeout: TimeoutBudget,
  ) -> Result<Option<(Tso, Option<Sink::Frame<'s>>)>> {
    let abort = self.abort.token();
    self.emit_with(sink, timeout, &abort).await
  }

  /// Polls one batch and forwards it to `sink` under an external abort token.
  ///
  /// The spill buffer and emitted watermark are committed only after
  /// `encode_batch` succeeds, so a failed or cancelled sink call can be retried
  /// without losing a batch. An empty or fully filtered batch still advances
  /// the emitted watermark to the resolved one, so `arm_safe_point` never
  /// stalls behind an idle stream.
  ///
  /// # Errors
  ///
  /// Forwards every [`Self::poll`] failure, [`Error::SysSlotForSink`] for the
  /// control plane, [`Error::SlotEngineMismatch`] when the sink targets another
  /// engine, and the sink encoding failure.
  pub async fn emit_with<'s, Sink: ReplSinkSpi>(
    &mut self,
    sink: &'s mut Sink,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<(Tso, Option<Sink::Frame<'s>>)>> {
    let Some(engine) = self.engine() else {
      return Err(Error::SysSlotForSink);
    };
    if engine != Sink::ENGINE {
      return Err(Error::SlotEngineMismatch {
        pipeline: engine,
        sink: Sink::ENGINE,
      });
    }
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
      self.emitted_ts = batch_ts;
      return Ok(None);
    }
    // Borrow the ordered spill slice directly: no key or value is copied into
    // an intermediate batch, and only the emitted prefix is dropped afterwards.
    let frame = {
      let mutation_li: Vec<LogicalMutation<'_>> = self
        .spill_li
        .iter()
        .take(take)
        .map(|change| LogicalMutation {
          key: &change.key,
          change: change.mutation_change(),
          old_value: change.old_value.as_deref(),
          start_ts: change.start_ts,
          commit_ts: change.commit_ts,
          origin: change.origin,
        })
        .collect();
      let logical = LogicalBatch {
        engine,
        resolved_ts: batch_ts,
        mutation_li: &mutation_li,
      };
      sink.encode_batch(&logical, timeout, abort).await?
    };
    self.spill_li.drain(..take);
    self.emitted_ts = batch_ts;
    Ok(Some((batch_ts, frame)))
  }

  /// Confirms the last emitted watermark to the sink.
  ///
  /// # Errors
  ///
  /// Forwards the sink confirmation failure.
  pub async fn ack_watermark<Sink: ReplSinkSpi>(
    &self,
    sink: &mut Sink,
    timeout: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    sink.ack_watermark(self.emitted_ts, timeout, abort).await?;
    Ok(())
  }
}

impl<S> Drop for CdcPipeline<S> {
  fn drop(&mut self) {
    // A worker that is cancelled or dropped while a sink call is parked must
    // still release the pipeline, so the abort signal is raised on every drop.
    self.abort.abort();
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
    let client_li = if cfg.key_range_li.is_empty() {
      vec![CdcClient::subscribe(
        client.cdc_source(),
        keyspace.clone(),
        cfg.start_ts.get(),
        cfg.filter_loop,
        cfg.old_value,
      )]
    } else {
      cfg
        .key_range_li
        .iter()
        .map(|(start, end)| {
          CdcClient::subscribe_range(
            client.cdc_source(),
            keyspace.clone(),
            cfg.start_ts.get(),
            cfg.filter_loop,
            cfg.old_value,
            (start, end),
          )
        })
        .collect()
    };
    Self::from_clients(client_li, keyspace, cfg)
  }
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
    origin: CdcOrigin::from_txn_source(event.txn_source),
  }
}
