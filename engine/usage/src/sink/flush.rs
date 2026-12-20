//! Pure blind-overwrite cumulative flush path of the usage collector.

use super::*;

/// Appends rows to the matching target batch, preserving target uniqueness.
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

impl UsageCollector {
  /// Drains a bounded batch and blind-overwrites every dirty target.
  ///
  /// # Errors
  ///
  /// Returns the first store, timeout or cancellation failure while keeping
  /// every dirty entry intact for the next idempotent retry.
  pub async fn flush<S: UsageStore>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<usize> {
    self.flush_with(store, budget, abort, |_| {}).await
  }

  /// Drains a bounded batch with a per-slice mirror callback and persists every
  /// dirty target.
  ///
  /// # Errors
  ///
  /// Returns the first store, timeout or cancellation failure while keeping
  /// every dirty entry intact for the next idempotent retry.
  pub async fn flush_with<S: UsageStore, F: FnMut(UsageSlice)>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
    on_slice: F,
  ) -> Result<usize> {
    self.defer_retry();
    self.drain_limit_with(DEFAULT_FLUSH_DRAIN_LIMIT, on_slice);
    ensure_live(budget, abort)?;
    let boot_epoch = self.ensure_epoch(store, budget, abort).await?;
    let mut ledger_batch_li = Vec::new();
    self
      .storage
      .append_dirty(self.node_id, boot_epoch, &mut ledger_batch_li);
    self
      .cpu
      .append_dirty(self.node_id, boot_epoch, &mut ledger_batch_li);
    self.rollup.note_active_row_li(&ledger_batch_li)?;
    let mut batch_li = if self.billing_only {
      self.rollup.take_target_batch_li()
    } else {
      self.rollup.cumulative_target_batch_li(&self.diag_rollup)
    };
    merge_batch_li(&mut batch_li, ledger_batch_li);

    let mut cnt = 0_usize;
    let mut first_err: Option<Error> = None;
    for (target, row_li) in batch_li {
      if row_li.is_empty() {
        continue;
      }
      if let Err(err) = ensure_live(budget, abort) {
        first_err.get_or_insert(err);
        break;
      }
      let row_cnt = row_li.len();
      match store.write_target(target, &row_li, budget, abort).await {
        Ok(()) => {
          if self.billing_only {
            self.rollup.commit_target(target);
          } else {
            self
              .rollup
              .commit_cumulative_target(&mut self.diag_rollup, target);
          }
          self.storage.commit_target(target);
          self.cpu.commit_target(target);
          cnt = cnt.saturating_add(row_cnt);
        }
        Err(err) => {
          first_err.get_or_insert(err);
        }
      }
    }
    if let Some(err) = first_err {
      return Err(err);
    }
    // Rotate segment epoch only after every dirty entry succeeded so no
    // unflushed delta is ever dropped and memory stays bounded under high fanout.
    if self.cpu.needs_rotate() || self.storage.needs_rotate() {
      let cleared_cpu = self.cpu.clear_if_clean();
      let cleared_storage = self.storage.clear_if_clean();
      if cleared_cpu || cleared_storage {
        self.boot_epoch = Some(default_boot_epoch()?);
      }
    }
    self.retry = false;
    for ack_tx in self.pending_ack_li.drain(..) {
      let _ = ack_tx.send(Ok(()));
    }
    Ok(cnt)
  }

  /// Minute-level billing flush with lazy PD `tso()` calibration near UTC hour boundaries.
  ///
  /// On normal mid-hour flushes this makes zero `tso()` calls for clock checks.
  /// After crossing a UTC hour boundary it flushes pending deltas first, then
  /// prunes completed hours from memory.
  ///
  /// # Errors
  /// Returns the store, timeout or cancellation failure.
  pub async fn flush_metered<B: KvClient + Clone + 'static>(
    &mut self,
    store: &TiKvUsageStore<B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
    on_slice: impl FnMut(UsageSlice),
  ) -> Result<usize> {
    let now = Instant::now();
    let physical_now = if self.needs_clock_calibration(now) {
      let ts_ms = store.physical_now_ms(budget, abort).await?;
      self.clock_anchor = Some((now, now_ms(), ts_ms));
      ts_ms
    } else {
      self.estimated_physical_ms(now)
    };
    let hour = (physical_now / HOUR_MS).max(self.current_hour);
    let rolled = self.current_hour != 0 && hour > self.current_hour;
    let cnt = self.flush_with(store, budget, abort, on_slice).await?;
    if rolled || self.current_hour == 0 {
      if rolled {
        self.cpu.prune_before(hour);
        self.storage.prune_before(hour);
      }
      self.current_hour = hour;
    }
    Ok(cnt)
  }

  async fn ensure_epoch<S: UsageStore>(
    &mut self,
    store: &S,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<u64> {
    match self.boot_epoch {
      Some(epoch) => Ok(epoch),
      None => {
        let epoch = race(budget, abort, store.writer_epoch()).await??;
        self.boot_epoch = Some(epoch);
        Ok(epoch)
      }
    }
  }
}
