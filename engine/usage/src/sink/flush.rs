//! Durable flush path of the usage collector.

use super::*;

/// One fixed batch already handed to a store, kept for an idempotent retry.
pub(super) struct InFlightBatch {
  token: FlushToken,
  row_li: Vec<UsageRow>,
}

/// Appends ledger rows to the matching target batch, preserving target uniqueness.
fn merge_batch_li(
  target_li: &mut Vec<(UsageTarget, Vec<UsageRow>)>,
  source_li: Vec<(UsageTarget, Vec<UsageRow>)>,
) {
  for (target, mut row_li) in source_li {
    if row_li.is_empty() {
      continue;
    }
    if let Some((_, existing)) = target_li.iter_mut().find(|(id, _)| *id == target) {
      existing.append(&mut row_li);
    } else {
      target_li.push((target, row_li));
    }
  }
}

/// Targets currently in flight, in canonical engine order then `Sys`.
///
/// Retrying in a deterministic order keeps a partially committed flush
/// reproducible instead of following a hash iteration order.
fn ordered_in_flight_target_li(map: &HashMap<UsageTarget, InFlightBatch>) -> Vec<UsageTarget> {
  let mut target_li = Vec::with_capacity(map.len());
  for engine in EngineKind::ALL {
    let target = UsageTarget::Engine(engine);
    if map.contains_key(&target) {
      target_li.push(target);
    }
  }
  if map.contains_key(&UsageTarget::Sys) {
    target_li.push(UsageTarget::Sys);
  }
  target_li
}

impl UsageCollector {
  /// Drains a bounded batch and persists every pending target.
  ///
  /// Each target is bound to one fixed [`FlushToken`] that is allocated before
  /// the batch crosses an `.await`: the batch moves from [`UsageRollup`] into
  /// `in_flight` synchronously, so dropping this future leaves the exact rows
  /// and token in flight for an idempotent retry. A batch is removed from
  /// `in_flight` only after its store write returns `Ok(())`, so a dropped or
  /// failed write never loses a delta nor double counts it.
  ///
  /// A failed target stays in flight and does not block healthy targets: the
  /// remaining targets still persist, and new deltas of the failed target stay
  /// in the rollup for a later token. Every flush handshake parked before this
  /// call is acknowledged only after the whole pass reports `Ok`.
  ///
  /// # Errors
  ///
  /// Returns the first store, timeout or cancellation failure while keeping
  /// every retryable batch in flight. A newer boot permanently fences this collector.
  pub async fn flush<S: UsageStore>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self.flush_with(store, budget, abort, |_| {}).await
  }

  /// Drains a bounded batch with a per-slice mirror callback and persists every
  /// pending target.
  ///
  /// The callback observes each freshly drained slice before the rollup folds
  /// it, so a caller can forward the same delta to the admin mirror without a
  /// second drain pass.
  ///
  /// # Errors
  ///
  /// Returns the first store, timeout or cancellation failure while keeping
  /// every retryable batch in flight. A newer boot permanently fences this collector.
  pub async fn flush_with<S: UsageStore, F: FnMut(UsageSlice)>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
    on_slice: F,
  ) -> Result<usize> {
    if self.fenced {
      return Err(Error::StaleWriter);
    }
    self.defer_retry();
    self.drain_limit_with(DEFAULT_FLUSH_DRAIN_LIMIT, on_slice);
    let mut cnt = 0_usize;
    let mut first_err: Option<Error> = None;
    // Phase 1: retry the batches already bound to a token. The entry stays in
    // `in_flight` across the store wait, so dropping this future preserves it.
    for target in ordered_in_flight_target_li(&self.in_flight) {
      if let Err(err) = ensure_live(budget, abort) {
        first_err.get_or_insert(err);
        break;
      }
      let Some(batch) = self.in_flight.get(&target) else {
        continue;
      };
      let token = batch.token;
      let row_cnt = batch.row_li.len();
      match store
        .merge_target(target, token, &batch.row_li, budget, abort)
        .await
      {
        Ok(()) => {
          self.in_flight.remove(&target);
          cnt = cnt.saturating_add(row_cnt);
        }
        Err(Error::StaleWriter) => return Err(self.fence()),
        Err(err) => {
          first_err.get_or_insert(err);
        }
      }
    }
    // Phase 2: promote fresh deltas of targets that are not currently in
    // flight. The rollup entry is committed only after the batch is already in
    // `in_flight`, with no `.await` in between, so a dropped future can neither
    // lose nor repeat the batch.
    if let Err(err) = ensure_live(budget, abort) {
      return Err(first_err.unwrap_or(err));
    }
    if self.closed || !self.pending_ack_li.is_empty() {
      self.storage.stage_pending();
    }
    let mut ledger_batch_li = Vec::new();
    self.storage.append(&mut ledger_batch_li);
    self.cpu.append(&mut ledger_batch_li);
    self.rollup.note_active_row_li(&ledger_batch_li)?;
    let mut fresh_batch_li = self.rollup.take_target_batch_li();
    merge_batch_li(&mut fresh_batch_li, ledger_batch_li);
    let mut fresh_target_li = Vec::new();
    for (target, row_li) in fresh_batch_li {
      // A target still in flight after a failure keeps its new deltas in the
      // rollup for the next flush; only healthy or just-recovered targets move.
      if row_li.is_empty() || self.in_flight.contains_key(&target) {
        continue;
      }
      let token = match self.next_token(store, target, budget, abort).await {
        Ok(token) => token,
        Err(err) => return Err(first_err.unwrap_or(err)),
      };
      self
        .in_flight
        .insert(target, InFlightBatch { token, row_li });
      self.rollup.commit_target(target);
      self.storage.commit_target(target);
      self.cpu.commit_target(target);
      fresh_target_li.push(target);
    }
    // Phase 3: persist the freshly promoted batches under the same
    // cancel-safe rule: remove from `in_flight` only after a successful write.
    for target in fresh_target_li {
      if let Err(err) = ensure_live(budget, abort) {
        first_err.get_or_insert(err);
        break;
      }
      let Some(batch) = self.in_flight.get(&target) else {
        continue;
      };
      let token = batch.token;
      let row_cnt = batch.row_li.len();
      match store
        .merge_target(target, token, &batch.row_li, budget, abort)
        .await
      {
        Ok(()) => {
          self.in_flight.remove(&target);
          cnt = cnt.saturating_add(row_cnt);
        }
        Err(Error::StaleWriter) => return Err(self.fence()),
        Err(err) => {
          first_err.get_or_insert(err);
        }
      }
    }
    // Phase 4: keep every parked handshake until a pass is completely clean.
    if let Some(err) = first_err {
      return Err(err);
    }
    self.retry = false;
    for ack_tx in self.pending_ack_li.drain(..) {
      let _ = ack_tx.send(Ok(()));
    }
    Ok(cnt)
  }

  /// Commit deltas before publishing progress. A dropped future may leave
  /// the previous watermark in place, but cannot confirm a partial batch.
  ///
  /// # Errors
  /// Returns the data or progress write failure. Retry with this collector.
  pub async fn flush_metered<B: KvClient + Clone + 'static>(
    &mut self,
    store: &TiKvUsageStore<B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
    mut on_slice: impl FnMut(UsageSlice),
  ) -> Result<usize> {
    let Some(writer) = &self.writer else {
      return self.flush_with(store, budget, abort, on_slice).await;
    };
    let physical_now = store.physical_now_ms(budget, abort).await?;
    self.clock_anchor = Some((Instant::now(), now_ms(), physical_now));
    let hour = (physical_now / HOUR_MS).max(self.floor_hour);
    let due = hour > writer.hour || self.closing.is_some();
    if due {
      // Bound the cut to messages already queued. Never let producers
      // extending a busy ring postpone the UTC boundary indefinitely.
      if self.backpressured() && self.closing.is_none() {
        return self.flush_with(store, budget, abort, on_slice).await;
      }
      self.drain_limit_with(self.rx.len(), &mut on_slice);
      self.floor_hour = hour;
      self.storage.seal_before(hour);
    }
    let cnt = self.flush_with(store, budget, abort, on_slice).await?;
    if !due {
      return Ok(cnt);
    }
    let action = if self.storage.has_gap() {
      Checkpoint::Lost
    } else {
      self.closing.unwrap_or(Checkpoint::Seal)
    };
    self.defer_retry();
    let writer = self.writer.as_mut().ok_or(Error::InvalidUsage)?;
    match cold_fut(|| {
      store.checkpoint(
        writer,
        self.seq[writer.engine as usize],
        (action, hour),
        budget,
        abort,
      )
    })
    .await
    {
      Ok(()) => {
        writer.hour = hour;
        self.retry = false;
        Ok(cnt)
      }
      Err(Error::StaleWriter) => Err(self.fence()),
      Err(err) => Err(err),
    }
  }

  /// A superseded writer must stop instead of retrying with a new identity.
  pub const fn is_fenced(&self) -> bool {
    self.fenced
  }

  fn fence(&mut self) -> Error {
    self.fenced = true;
    self.retry = false;
    self.in_flight.clear();
    for ack in self.pending_ack_li.drain(..) {
      let _ = ack.send(Err(Error::StaleWriter));
    }
    Error::StaleWriter
  }

  /// Allocate one ordered epoch per writer, never per batch or per org.
  async fn next_token<S: UsageStore>(
    &mut self,
    store: &S,
    target: UsageTarget,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<FlushToken> {
    let boot_epoch = match self.boot_epoch {
      Some(epoch) => epoch,
      None => {
        let epoch = race(budget, abort, store.writer_epoch()).await??;
        self.boot_epoch = Some(epoch);
        epoch
      }
    };
    let slot = match target {
      UsageTarget::Engine(engine) => engine as usize,
      UsageTarget::Sys => ENGINE_CNT,
    };
    let seq = self.seq[slot].checked_add(1).ok_or(Error::InvalidUsage)?;
    self.seq[slot] = seq;
    Ok(FlushToken {
      node_id: self.node_id,
      boot_epoch,
      seq,
    })
  }
}
