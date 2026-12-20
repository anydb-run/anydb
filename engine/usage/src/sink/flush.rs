//! Pure blind-overwrite cumulative flush path of the usage collector.

use core::{future::pending, mem::take};
use std::rc::Rc;

use anydb_tuple::KeyBuf;
use hio::{
  Either,
  chan::{AsyncTx, spsc},
  select, spawn_local,
  time::sleep_until,
};

use super::*;
use crate::{
  key::active_bucket_key,
  owner::{Window, append},
};

/// Background single-thread flush worker spawned on the Infra core.
pub struct UsageBgFlusher {
  req_tx: Option<AsyncTx<spsc::Ring<FlushJob>>>,
  done_rx: AsyncRx<spsc::Ring<FlushDone>>,
  inflight: bool,
}

impl UsageBgFlusher {
  /// Spawns a detached flush loop on the current thread.
  pub fn spawn<B: KvClient + Clone + 'static>(
    store: Rc<TiKvUsageStore<B>>,
    timeout: Duration,
    abort: AbortToken,
  ) -> Self {
    let (req_tx, mut req_rx) = spsc::bounded_async::<FlushJob>(1);
    let (mut done_tx, done_rx) = spsc::bounded_async::<FlushDone>(1);
    spawn_local(async move {
      while let Ok(job) = req_rx.recv().await {
        let budget = TimeoutBudget::new(Some(Instant::now() + timeout), None, None);
        let done = cold_fut(|| job.execute(&store, budget, &abort)).await;
        if done_tx.send(done).await.is_err() {
          break;
        }
      }
    });
    Self {
      req_tx: Some(req_tx),
      done_rx,
      inflight: false,
    }
  }

  /// Whether a flush job is currently executing in the background.
  #[inline]
  #[must_use]
  pub const fn inflight(&self) -> bool {
    self.inflight
  }

  /// Submits one job without blocking when idle.
  ///
  /// # Errors
  /// Returns ownership of `job` boxed when busy or closed so the caller restores it.
  pub fn try_submit(&mut self, job: FlushJob) -> CoreResult<(), Box<FlushJob>> {
    if self.inflight {
      return Err(Box::new(job));
    }
    let Some(req_tx) = self.req_tx.as_ref() else {
      return Err(Box::new(job));
    };
    match req_tx.try_send(job) {
      Ok(()) => {
        self.inflight = true;
        Ok(())
      }
      Err(TrySendErr::Full(job) | TrySendErr::Closed(job)) => Err(Box::new(job)),
    }
  }

  /// Polls for a completed flush without blocking.
  pub fn try_recv(&mut self) -> Option<FlushDone> {
    let done = self.done_rx.try_recv().ok()?;
    self.inflight = false;
    Some(done)
  }

  /// Awaits completion only when a flush is currently in flight.
  pub async fn recv_if_inflight(&mut self) -> Option<FlushDone> {
    if !self.inflight {
      return pending().await;
    }
    let done = self.done_rx.recv().await.ok();
    self.inflight = false;
    done
  }

  /// Closes the request channel and waits up to `wait` for any in-flight job.
  pub async fn finish(mut self, wait: Duration) -> Option<FlushDone> {
    self.req_tx.take();
    if !self.inflight {
      return None;
    }
    let deadline = Instant::now() + wait;
    match select(self.done_rx.recv(), sleep_until(deadline)).await {
      Either::Left(Ok(done)) => Some(done),
      Either::Left(Err(_)) | Either::Right(()) => None,
    }
  }
}

/// Background single-thread retention sweep worker spawned on the Infra core.
pub struct UsageBgSweeper {
  req_tx: AsyncTx<spsc::Ring<u64>>,
  inflight: Rc<Cell<bool>>,
  done_rx: AsyncRx<spsc::Ring<Result<usize>>>,
}

impl UsageBgSweeper {
  /// Spawns a detached hourly retention sweep loop on the current thread.
  pub fn spawn<B: KvClient + Clone + 'static>(
    store: Rc<TiKvUsageStore<B>>,
    target_li: [UsageTarget; 2],
    timeout: Duration,
    abort: AbortToken,
  ) -> Self {
    let (req_tx, mut req_rx) = spsc::bounded_async::<u64>(1);
    let (done_tx, done_rx) = spsc::bounded_async::<Result<usize>>(1);
    let inflight = Rc::new(Cell::new(false));
    let busy = Rc::clone(&inflight);
    spawn_local(async move {
      while let Ok(min_hour) = req_rx.recv().await {
        let budget = TimeoutBudget::new(Some(Instant::now() + timeout), None, None);
        let res = cold_fut(|| store.sweep_expired(target_li, 0, min_hour, budget, &abort)).await;
        busy.set(false);
        let _ = done_tx.try_send(res);
      }
    });
    Self {
      req_tx,
      inflight,
      done_rx,
    }
  }

  /// Polls the last completed sweep result, if any.
  pub fn try_recv(&self) -> Option<Result<usize>> {
    self.done_rx.try_recv().ok()
  }

  /// Starts a background sweep for `min_hour` when idle.
  pub fn try_submit(&self, min_hour: u64) -> bool {
    if self.inflight.get() || min_hour == 0 {
      return false;
    }
    self.inflight.set(true);
    if self.req_tx.try_send(min_hour).is_err() {
      self.inflight.set(false);
      return false;
    }
    true
  }
}

/// Self-contained billing flush job detached from [`UsageCollector`] so the
/// Infra core can persist it on a background `spawn_local` task without
/// blocking CDC invalidations, node leases or watermark summaries.
pub struct FlushJob {
  node_id: u64,
  boot_epoch: Option<u64>,
  calibrate_clock: bool,
  started_at: Instant,
  started_wall_ms: u64,
  est_physical_ms: u64,
  cpu_li: Vec<(Window, u128)>,
  storage_li: Vec<(Window, [u8; 32])>,
  gap_li: Vec<(Window, u8)>,
  active_li: Vec<(u64, u64)>,
  ack_li: Vec<OneshotTx<Result<()>>>,
}

/// Outcome returned by [`FlushJob::execute`] back to [`UsageCollector::apply_flush_done`].
pub struct FlushDone {
  boot_epoch: Option<u64>,
  clock_anchor: Option<(Instant, u64, u64)>,
  physical_now_ms: u64,
  written_cnt: usize,
  first_err: Option<Error>,
  failed_target_li: Vec<UsageTarget>,
  cpu_li: Vec<(Window, u128)>,
  storage_li: Vec<(Window, [u8; 32])>,
  gap_li: Vec<(Window, u8)>,
  active_li: Vec<(u64, u64)>,
  ack_li: Vec<OneshotTx<Result<()>>>,
}

impl FlushJob {
  /// Executes the detached billing flush against `store`.
  ///
  /// Never panics or drops uncommitted keys: on any error or partial failure,
  /// the returned [`FlushDone`] carries the payloads of every failed target so
  /// [`UsageCollector::apply_flush_done`] restores them for idempotent retry.
  pub async fn execute<B: KvClient + Clone + 'static>(
    self,
    store: &TiKvUsageStore<B>,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> FlushDone {
    let Self {
      node_id,
      mut boot_epoch,
      calibrate_clock,
      started_at,
      started_wall_ms,
      est_physical_ms,
      cpu_li,
      storage_li,
      gap_li,
      active_li,
      ack_li,
    } = self;
    let mut clock_anchor = None;
    let physical_now_ms = if calibrate_clock {
      match store.physical_now_ms(budget, abort).await {
        Ok(ts_ms) => {
          clock_anchor = Some((started_at, started_wall_ms, ts_ms));
          ts_ms
        }
        Err(err) => {
          return FlushDone {
            boot_epoch,
            clock_anchor: None,
            physical_now_ms: est_physical_ms,
            written_cnt: 0,
            first_err: Some(err),
            failed_target_li: all_target_li(&cpu_li, &storage_li, &gap_li, &active_li),
            cpu_li,
            storage_li,
            gap_li,
            active_li,
            ack_li,
          };
        }
      }
    } else {
      est_physical_ms
    };
    if let Err(err) = ensure_live(budget, abort) {
      return FlushDone {
        boot_epoch,
        clock_anchor,
        physical_now_ms,
        written_cnt: 0,
        first_err: Some(err),
        failed_target_li: all_target_li(&cpu_li, &storage_li, &gap_li, &active_li),
        cpu_li,
        storage_li,
        gap_li,
        active_li,
        ack_li,
      };
    }
    let epoch = match boot_epoch {
      Some(epoch) => epoch,
      None => match race(budget, abort, store.writer_epoch()).await {
        Ok(Ok(epoch)) => {
          boot_epoch = Some(epoch);
          epoch
        }
        Ok(Err(err)) => {
          return FlushDone {
            boot_epoch,
            clock_anchor,
            physical_now_ms,
            written_cnt: 0,
            first_err: Some(err),
            failed_target_li: all_target_li(&cpu_li, &storage_li, &gap_li, &active_li),
            cpu_li,
            storage_li,
            gap_li,
            active_li,
            ack_li,
          };
        }
        Err(err) => {
          return FlushDone {
            boot_epoch,
            clock_anchor,
            physical_now_ms,
            written_cnt: 0,
            first_err: Some(err),
            failed_target_li: all_target_li(&cpu_li, &storage_li, &gap_li, &active_li),
            cpu_li,
            storage_li,
            gap_li,
            active_li,
            ack_li,
          };
        }
      },
    };
    let batch_li = build_job_batch_li(node_id, epoch, &cpu_li, &storage_li, &gap_li, &active_li);
    let mut written_cnt = 0_usize;
    let mut first_err: Option<Error> = None;
    let mut failed_target_li = Vec::new();
    for (target, row_li) in batch_li {
      if row_li.is_empty() {
        continue;
      }
      if let Err(err) = ensure_live(budget, abort) {
        first_err.get_or_insert(err);
        failed_target_li.push(target);
        continue;
      }
      let row_cnt = row_li.len();
      match store.write_target(target, &row_li, budget, abort).await {
        Ok(()) => written_cnt = written_cnt.saturating_add(row_cnt),
        Err(err) => {
          first_err.get_or_insert(err);
          failed_target_li.push(target);
        }
      }
    }
    let failed = !failed_target_li.is_empty();
    FlushDone {
      boot_epoch,
      clock_anchor,
      physical_now_ms,
      written_cnt,
      first_err,
      failed_target_li,
      cpu_li: if failed { cpu_li } else { Vec::new() },
      storage_li: if failed { storage_li } else { Vec::new() },
      gap_li: if failed { gap_li } else { Vec::new() },
      active_li: if failed { active_li } else { Vec::new() },
      ack_li,
    }
  }
}

/// Collects every distinct target present in a detached flush job.
fn all_target_li(
  cpu_li: &[(Window, u128)],
  storage_li: &[(Window, [u8; 32])],
  gap_li: &[(Window, u8)],
  active_li: &[(u64, u64)],
) -> Vec<UsageTarget> {
  let mut target_li = Vec::new();
  let mut push = |target: UsageTarget| {
    if !target_li.contains(&target) {
      target_li.push(target);
    }
  };
  for &((owner, _), _) in cpu_li {
    push(UsageTarget::Engine(owner.engine));
  }
  for &((owner, _), _) in storage_li {
    push(UsageTarget::Engine(owner.engine));
  }
  for &((owner, _), _) in gap_li {
    push(UsageTarget::Engine(owner.engine));
  }
  if !active_li.is_empty() {
    push(UsageTarget::Sys);
  }
  target_li
}

/// Builds per-target write batches from a detached flush job.
fn build_job_batch_li(
  node_id: u64,
  boot_epoch: u64,
  cpu_li: &[(Window, u128)],
  storage_li: &[(Window, [u8; 32])],
  gap_li: &[(Window, u8)],
  active_li: &[(u64, u64)],
) -> Vec<(UsageTarget, Vec<UsageRow>)> {
  let mut batch_li = Vec::new();
  for &((owner, hour), ref bytes) in storage_li {
    append(
      &mut batch_li,
      owner,
      owner.storage_key(hour, node_id, boot_epoch),
      bytes,
    );
  }
  for &((owner, hour), bits) in gap_li {
    append(&mut batch_li, owner, owner.storage_gap_key(hour), &[bits]);
  }
  for &((owner, hour), ns) in cpu_li {
    append(
      &mut batch_li,
      owner,
      owner.cpu_key(hour, node_id, boot_epoch),
      &ns.to_be_bytes(),
    );
  }
  if !active_li.is_empty() {
    let mut sys_li = Vec::with_capacity(active_li.len());
    for &(org_id, bucket_hour) in active_li {
      sys_li.push(UsageRow {
        target: UsageTarget::Sys,
        key: active_bucket_key(org_id, bucket_hour),
        value: KeyBuf::new(),
      });
    }
    sys_li.sort_unstable_by(|left, right| left.key.cmp(&right.key));
    batch_li.push((UsageTarget::Sys, sys_li));
  }
  batch_li
}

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
  /// Detaches the current dirty billing state into an asynchronous [`FlushJob`].
  ///
  /// Returns `None` when nothing is dirty and no flush ack is waiting.
  pub fn prepare_flush(&mut self, now: Instant) -> Option<FlushJob> {
    let cpu_li = self.cpu.take_dirty_li();
    let (storage_li, gap_li) = self.storage.take_dirty_li();
    for &((owner, hour), _) in &cpu_li {
      self.rollup.note_active_owner_hour(owner.org_id.get(), hour);
    }
    for &((owner, hour), _) in &storage_li {
      self.rollup.note_active_owner_hour(owner.org_id.get(), hour);
    }
    for &((owner, hour), _) in &gap_li {
      self.rollup.note_active_owner_hour(owner.org_id.get(), hour);
    }
    let active_li = self.rollup.take_active_pending();
    let ack_li = take(&mut self.pending_ack_li);
    if cpu_li.is_empty()
      && storage_li.is_empty()
      && gap_li.is_empty()
      && active_li.is_empty()
      && ack_li.is_empty()
    {
      return None;
    }
    self.window_start = None;
    Some(FlushJob {
      node_id: self.node_id,
      boot_epoch: self.boot_epoch,
      calibrate_clock: self.needs_clock_calibration(now),
      started_at: now,
      started_wall_ms: now_ms(),
      est_physical_ms: self.estimated_physical_ms(now),
      cpu_li,
      storage_li,
      gap_li,
      active_li,
      ack_li,
    })
  }

  /// Restores an unstarted [`FlushJob`] when the background channel rejects it.
  pub fn restore_flush_job(&mut self, job: FlushJob) {
    for target in all_target_li(&job.cpu_li, &job.storage_li, &job.gap_li, &job.active_li) {
      self.cpu.restore_dirty_target(&job.cpu_li, target);
      self
        .storage
        .restore_dirty_target(&job.storage_li, &job.gap_li, target);
      if target == UsageTarget::Sys {
        self.rollup.restore_active_pending(&job.active_li);
      }
    }
    self.pending_ack_li.extend(job.ack_li);
    self.defer_retry();
  }

  /// Applies the outcome of a detached [`FlushJob`] back onto this collector.
  ///
  /// # Errors
  ///
  /// Returns the first store, timeout or cancellation error after restoring
  /// every failed target's dirty keys for retry.
  pub fn apply_flush_done(&mut self, done: FlushDone) -> Result<usize> {
    if let Some(epoch) = done.boot_epoch {
      self.boot_epoch = Some(epoch);
    }
    if let Some(anchor) = done.clock_anchor {
      self.clock_anchor = Some(anchor);
    }
    if let Some(err) = done.first_err {
      for target in done.failed_target_li {
        self.cpu.restore_dirty_target(&done.cpu_li, target);
        self
          .storage
          .restore_dirty_target(&done.storage_li, &done.gap_li, target);
        if target == UsageTarget::Sys {
          self.rollup.restore_active_pending(&done.active_li);
        }
      }
      self.pending_ack_li.extend(done.ack_li);
      self.defer_retry();
      return Err(err);
    }
    let hour = (done.physical_now_ms / HOUR_MS).max(self.current_hour);
    let rolled = self.current_hour != 0 && hour > self.current_hour;
    if rolled || self.current_hour == 0 {
      if rolled {
        self.cpu.prune_before(hour);
        self.storage.prune_before(hour);
      }
      self.current_hour = hour;
    }
    if self.cpu.needs_rotate() || self.storage.needs_rotate() {
      let cleared_cpu = self.cpu.clear_if_clean();
      let cleared_storage = self.storage.clear_if_clean();
      if cleared_cpu || cleared_storage {
        self.boot_epoch = Some(default_boot_epoch()?);
      }
    }
    self.retry = false;
    for ack_tx in done.ack_li {
      let _ = ack_tx.send(Ok(()));
    }
    Ok(done.written_cnt)
  }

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
