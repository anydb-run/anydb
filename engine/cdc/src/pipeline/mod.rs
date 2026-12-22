//! Keyspace-scoped ordered CDC pipeline over [`anydb_spi_kv::CdcSource`].

mod types;

use std::{collections::VecDeque, mem::size_of};

use anydb_base::{EngineKind, KeyspaceCodec, KeyspaceSlot, TimeoutBudget, Tso};
use anydb_engine_spi::{CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, ReplSinkSpi};
use anydb_spi_kv::{CdcOp, CdcSource, KvErr};
use hio_sync::{AbortSource, AbortToken};
use hlc_clock::HlcTs;
pub use types::{
  CdcChange, CdcChangeBatch, CdcKeyRange, DEFAULT_BATCH_MAX, DEFAULT_SPILL_CAP, PipelineCfg,
};

use crate::{Error, GcSafePoint, ResolvedHeap, Result, SafePointRegistration, hlc_to_tso, tso_to_hlc};

/// Ordered change pipeline for one API v2 keyspace.
pub struct CdcPipeline<S> {
  source: S,
  keyspace: KeyspaceCodec,
  slot: KeyspaceSlot,
  filter_loop: bool,
  batch_max: usize,
  spill_cap: usize,
  spill_max_bytes: usize,
  buffered_bytes: usize,
  spill_li: VecDeque<CdcChange>,
  key_range_li: Vec<CdcKeyRange>,
  event_heap: ResolvedHeap<CdcChange>,
  after_ts: HlcTs,
  source_resolved_ts: Tso,
  emitted_ts: Tso,
  abort: AbortSource,
}

impl<S: CdcSource> CdcPipeline<S> {
  /// Subscribes `source` to `keyspace`.
  pub fn new(source: S, keyspace: KeyspaceCodec, cfg: PipelineCfg) -> Self {
    Self {
      source,
      keyspace,
      slot: cfg.slot,
      filter_loop: cfg.filter_loop,
      batch_max: cfg.batch_max.max(1),
      spill_cap: cfg.spill_cap.max(1),
      spill_max_bytes: cfg.spill_max_bytes.max(1),
      buffered_bytes: 0,
      spill_li: VecDeque::new(),
      key_range_li: cfg.key_range_li,
      event_heap: ResolvedHeap::new(),
      after_ts: tso_to_hlc(cfg.start_ts),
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

  /// Latest source checkpoint timestamp observed by the pipeline.
  #[inline]
  pub const fn checkpoint_ts(&self) -> Tso {
    self.source_resolved_ts
  }

  /// Number of changes waiting in the ordered spill buffer.
  #[inline]
  pub fn spill_cnt(&self) -> usize {
    self.spill_li.len()
  }

  /// Number of events waiting in the reorder heap and spill buffer.
  #[inline]
  pub fn buffered_cnt(&self) -> usize {
    self.event_heap.len() + self.spill_li.len()
  }

  /// Payload bytes waiting in the reorder heap and spill buffer.
  #[inline]
  pub const fn buffered_bytes(&self) -> usize {
    self.buffered_bytes
  }

  #[inline]
  fn at_spill_cap(&self) -> bool {
    self.buffered_cnt() >= self.spill_cap || self.buffered_bytes >= self.spill_max_bytes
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
        .any(|(start, end)| key >= start.as_slice() && (end.is_empty() || key < end.as_slice()))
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
  pub fn arm_safe_point(
    &self,
    gc: &mut GcSafePoint,
    registration: &SafePointRegistration,
  ) -> Result<Tso> {
    if !registration.matches(&self.keyspace, self.slot) {
      return Err(Error::SafePointMismatch);
    }
    if self.emitted_ts == Tso::ZERO {
      return Err(Error::ZeroSafePoint);
    }
    registration.arm_default(gc, Tso::new(self.emitted_ts.get().saturating_sub(1)))
  }

  /// Fetches committed rows into the spill buffer.
  async fn fetch(&mut self, external: Option<&AbortToken>) -> Result<()> {
    if self.abort.is_aborted() || external.is_some_and(AbortToken::is_aborted) {
      return Err(Error::Aborted);
    }
    if self.at_spill_cap() {
      return Err(spill_backpressure());
    }
    let remain = self.spill_cap.saturating_sub(self.buffered_cnt());
    let fetch_limit = remain.saturating_add(1);
    let mut raw_li = self.source.poll_cdc(self.after_ts, fetch_limit, None).await?;
    if self.abort.is_aborted() || external.is_some_and(AbortToken::is_aborted) {
      self.abort.abort();
      return Err(Error::Aborted);
    }
    if raw_li.is_empty() {
      return Ok(());
    }

    // Never advance past a commit_ts that may be split across the fetch limit.
    let truncated = raw_li.len() >= fetch_limit;
    if truncated
      && let Some(tail_ts) = raw_li.last().map(|ev| ev.commit_ts)
      && raw_li.first().is_some_and(|ev| ev.commit_ts < tail_ts)
    {
      raw_li.retain(|ev| ev.commit_ts < tail_ts);
    }

    let mut max_raw_ts = self.after_ts;
    let mut filtered_li: Vec<(HlcTs, CdcChange)> = Vec::with_capacity(raw_li.len());
    for event in raw_li {
      if event.commit_ts > max_raw_ts {
        max_raw_ts = event.commit_ts;
      }
      let commit_tso = hlc_to_tso(event.commit_ts)?;
      if commit_tso < self.emitted_ts {
        self.abort.abort();
        return Err(Error::ResolvedTsRegressed {
          prev: self.emitted_ts.get(),
          next: commit_tso.get(),
        });
      }
      let Some(logical_key) = self.extract_logical_key(event.key) else {
        continue;
      };
      if !self.accepts(&logical_key) {
        continue;
      }
      let change = change_of(logical_key, event.op, event.val, commit_tso);
      filtered_li.push((event.commit_ts, change));
    }

    let incoming_bytes: usize = filtered_li
      .iter()
      .map(|(_, ch)| change_payload_bytes(ch))
      .sum();
    if self.buffered_cnt() + filtered_li.len() > self.spill_cap
      || self.buffered_bytes.saturating_add(incoming_bytes) > self.spill_max_bytes
    {
      self.abort.abort();
      return Err(spill_backpressure());
    }

    filtered_li.sort_by(|(_, left), (_, right)| {
      (left.commit_ts, left.start_ts)
        .cmp(&(right.commit_ts, right.start_ts))
        .then_with(|| left.key.cmp(&right.key))
    });
    for (_, change) in filtered_li {
      self.buffered_bytes = self
        .buffered_bytes
        .saturating_add(change_payload_bytes(&change));
      self
        .event_heap
        .push(change.commit_ts.get(), change.start_ts.get(), change);
    }

    if max_raw_ts > self.after_ts {
      self.after_ts = max_raw_ts;
      let resolved_tso = hlc_to_tso(max_raw_ts)?;
      self.source_resolved_ts = self.source_resolved_ts.max(resolved_tso);
    }
    while let Some(entry) = self.event_heap.pop_ready(self.source_resolved_ts.get()) {
      let change = entry.item;
      if self.filter_loop && change.origin.is_replica() {
        self.buffered_bytes = self
          .buffered_bytes
          .saturating_sub(change_payload_bytes(&change));
        continue;
      }
      self.spill_li.push_back(change);
    }
    Ok(())
  }

  fn extract_logical_key(&self, raw_key: Vec<u8>) -> Option<Vec<u8>> {
    if let Some(logical) = self.keyspace.try_strip_key(&raw_key) {
      return Some(logical.to_vec());
    }
    // Physical keys starting with `b'x'` belong to another keyspace.
    if raw_key.len() >= 4 && raw_key[0] == b'x' {
      return None;
    }
    Some(raw_key)
  }

  /// Plans the next slice without mutating the buffer.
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
      self.emitted_ts
    };
    (take, batch_ts)
  }

  /// Fetches committed rows and emits at most one transaction-aligned batch.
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
    let drained_bytes: usize = change_li.iter().map(change_payload_bytes).sum();
    self.buffered_bytes = self.buffered_bytes.saturating_sub(drained_bytes);
    self.emitted_ts = batch_ts;
    Ok(CdcChangeBatch {
      slot: self.slot,
      resolved_ts: batch_ts,
      change_li,
    })
  }

  /// Polls one batch and forwards its `LogicalBatch` view to `sink`.
  pub async fn emit<'s, Sink: ReplSinkSpi>(
    &mut self,
    sink: &'s mut Sink,
    timeout: TimeoutBudget,
  ) -> Result<Option<(Tso, Option<Sink::Frame<'s>>)>> {
    let abort = self.abort.token();
    self.emit_with(sink, timeout, &abort).await
  }

  /// Polls one batch and forwards it to `sink` under an external abort token.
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
    let drained_bytes: usize = self
      .spill_li
      .drain(..take)
      .map(|change| change_payload_bytes(&change))
      .sum();
    self.buffered_bytes = self.buffered_bytes.saturating_sub(drained_bytes);
    self.emitted_ts = batch_ts;
    Ok(Some((batch_ts, frame)))
  }

  /// Confirms the last emitted watermark to the sink.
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
    self.abort.abort();
  }
}

#[inline]
fn txn_key(change: &CdcChange) -> (u64, u64) {
  (change.commit_ts.get(), change.start_ts.get())
}

#[inline]
fn payload_bytes(key: &[u8], value_len: usize, old_value: Option<&[u8]>) -> usize {
  size_of::<CdcChange>()
    .saturating_add(key.len())
    .saturating_add(value_len)
    .saturating_add(old_value.map_or(0, <[u8]>::len))
}

#[inline]
fn change_payload_bytes(change: &CdcChange) -> usize {
  payload_bytes(
    &change.key,
    change.value.as_ref().map_or(0, Vec::len),
    change.old_value.as_deref(),
  )
}

fn spill_backpressure() -> Error {
  Error::Kv(KvErr::Internal(Box::from(
    "cdc pipeline spill buffer exceeded its bound",
  )))
}

fn change_of(key: Vec<u8>, op: CdcOp, val: Option<Vec<u8>>, commit_ts: Tso) -> CdcChange {
  let change_op = match op {
    CdcOp::Delete => ChangeOp::Delete,
    CdcOp::Put => ChangeOp::Put,
  };
  let value = match change_op {
    ChangeOp::Delete => None,
    ChangeOp::Put => Some(val.unwrap_or_default()),
  };
  CdcChange {
    op: change_op,
    key,
    value,
    old_value: None,
    start_ts: commit_ts,
    commit_ts,
    origin: CdcOrigin::Local,
  }
}
