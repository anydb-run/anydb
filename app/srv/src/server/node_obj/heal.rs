//! Background erasure-coded shard healer and incremental cursor scrubber (`SY1_43`).

pub(crate) mod io_budget;
mod plan;
mod scrub;
mod state;

use core::{cmp::Reverse, time::Duration};
use std::{collections::VecDeque, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_heal::{
  HealBudget, HealBudgetCfg, HealCfg, HealDeduplicator, HioClock, SharedIoBudget, WindowHealCfg,
};
use anydb_obj_pool::PoolCluster;
use anydb_spi_obj::{ListCursor, ObjKey, ObjStore, ObjStreamStore};
use hio_exec::{Either, cold_pin, join_wave, select, sleep, try_spawn_local_in, yield_now};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use log::warn;
use state::{
  DEFAULT_DEFERRED_CAP, DeferredKey, ItemOutcome, PartitionId, PartitionState, RESOLVE_CONCURRENCY,
  RepairEntry, apply_persisted_part_snapshot, apply_persisted_snapshot, clear_inflight_obj,
  enqueue_deferred_key, load_persisted_snapshots, persist_scrub_snapshot, pick_inflight_partition,
  record_deferred_overflow, resolve_key_partition, retry_backoff,
};

use super::super::{bootstrap::ListenerHandle, sched::BACKGROUND_GROUP};
use crate::error::{Error, Result};

/// Upper bound for adaptive repair/scrub batch growth while a partition or scan is productive.
const MAX_ADAPTIVE_BATCH: usize = 4096;

/// Scheduling and budget knobs for [`spawn_ec_heal_loop_with_cfg`].
#[derive(Debug, Clone)]
pub struct ObjHealLoopCfg {
  /// Idle interval between completed cluster scrub rounds.
  pub scrub_interval: Duration,
  /// Initial delay after loop startup before any background scrub step runs.
  pub startup_cooldown: Duration,
  /// Quiet cooldown after each bounded scrub pass before starting the next pass.
  pub pass_cooldown: Duration,
  /// Maximum repair-queue keys drained in one burst before yielding to scrub/budget checks.
  pub drain_batch: usize,
  /// Maximum live objects inspected per incremental scrub page.
  pub scrub_batch: usize,
  /// Upper bound on adaptive scrub page batch growth.
  pub max_scrub_batch: usize,
  /// Maximum concurrent key-partition resolutions per scrub or drain page.
  pub resolve_concurrency: usize,
  /// Maximum recent `(shard_key, generation)` pairs deduplicated in memory.
  pub dedup_cap: usize,
  /// Single-object rate limits forwarded to `BitrotHealer`.
  pub heal: HealCfg,
  /// Windowed stripe concurrency and I/O limits forwarded to `BitrotHealer`.
  pub window: WindowHealCfg,
  /// Shared cross-object/cross-chunk pass budget and pacing configuration.
  pub budget: HealBudgetCfg,
  /// Optional shared foreground/background I/O pressure handle (`CoreIoCtx` hook).
  pub io_budget: Option<SharedIoBudget>,
}

impl Default for ObjHealLoopCfg {
  fn default() -> Self {
    Self {
      scrub_interval: Duration::from_secs(60),
      startup_cooldown: Duration::ZERO,
      pass_cooldown: Duration::ZERO,
      drain_batch: 128,
      scrub_batch: 256,
      max_scrub_batch: MAX_ADAPTIVE_BATCH,
      resolve_concurrency: RESOLVE_CONCURRENCY,
      dedup_cap: 4096,
      heal: HealCfg::default(),
      window: WindowHealCfg::default(),
      budget: HealBudgetCfg {
        rate_byte_per_sec: Some(256 * 1024 * 1024),
        burst_byte: Some(2 * 1024 * 1024),
        ..HealBudgetCfg::default()
      },
      io_budget: None,
    }
  }
}

impl ObjHealLoopCfg {
  /// Returns the production EC heal and scrub profile with bounded passes and cooldown pacing.
  #[must_use]
  pub fn production() -> Self {
    Self {
      scrub_interval: Duration::from_secs(1800),
      startup_cooldown: Duration::from_secs(60),
      pass_cooldown: Duration::from_millis(1500),
      drain_batch: 64,
      scrub_batch: 64,
      max_scrub_batch: 64,
      resolve_concurrency: 8,
      dedup_cap: 4096,
      heal: HealCfg::default(),
      window: WindowHealCfg {
        max_inflight: 4,
        ..WindowHealCfg::default()
      },
      budget: HealBudgetCfg {
        rate_byte_per_sec: Some(16 * 1024 * 1024),
        burst_byte: Some(512 * 1024),
        max_scan_byte_per_pass: Some(4 * 1024 * 1024),
        max_dur_per_pass: Some(Duration::from_millis(100)),
        max_obj_per_pass: Some(64),
        min_throttle_scale_bps: 100,
        ..HealBudgetCfg::default()
      },
      io_budget: None,
    }
  }

  /// Attaches a shared foreground/background I/O pressure handle.
  #[must_use]
  pub fn with_io_budget(mut self, io_budget: SharedIoBudget) -> Self {
    self.io_budget = Some(io_budget);
    self
  }

  /// Overrides the shared per-pass [`HealBudgetCfg`].
  #[must_use]
  pub fn with_budget(mut self, budget: HealBudgetCfg) -> Self {
    self.budget = budget;
    self
  }
}

struct LoopState<B, M> {
  pool: PoolCluster<B, M>,
  stop: Shutdown,
  cfg: ObjHealLoopCfg,
  budget: HealBudget<SharedIoBudget, HioClock>,
  signal_dedup: HealDeduplicator,
  scrub_dedup: HealDeduplicator,
  seq: u64,
  global_cursor: Option<ListCursor>,
  persisted_global_cursor: Option<String>,
  partitions: HashMap<PartitionId, PartitionState<B>>,
  probed_drives: HashSet<PartitionId>,
  deferred: VecDeque<DeferredKey>,
  deferred_keys: HashSet<Box<str>>,
  state_dirty: bool,
  global_dirty: bool,
  scrub_active: bool,
  scrub_prefer_next: bool,
  in_backoff: bool,
  need_pass_reset: bool,
  scrub_persist_stride: u32,
  next_scrub_at: Instant,
  startup_ready_at: Instant,
  scrub_page_limit: usize,
  drain_page_limit: usize,
  last_catchup_pid: Option<PartitionId>,
  last_inflight_pid: Option<PartitionId>,
}

impl<B, M> LoopState<B, M>
where
  B: ObjStore + ObjStreamStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  fn new(pool: PoolCluster<B, M>, stop: Shutdown, cfg: ObjHealLoopCfg) -> Self {
    let cap = cfg.dedup_cap.max(1);
    let pressure = cfg
      .io_budget
      .clone()
      .unwrap_or_else(|| SharedIoBudget::new(0));
    let budget = HealBudget::with_pressure(cfg.budget, pressure);
    let now = Instant::now();
    let startup_ready_at = now + cfg.startup_cooldown;
    let next_scrub_at = (now + cfg.scrub_interval).max(startup_ready_at);
    let (scrub_page_limit, drain_page_limit) = (cfg.scrub_batch.max(1), cfg.drain_batch.max(1));
    Self {
      pool,
      stop,
      cfg,
      budget,
      signal_dedup: HealDeduplicator::new(cap),
      scrub_dedup: HealDeduplicator::new(cap),
      seq: 0,
      global_cursor: None,
      persisted_global_cursor: None,
      partitions: HashMap::new(),
      probed_drives: HashSet::new(),
      deferred: VecDeque::new(),
      deferred_keys: HashSet::new(),
      state_dirty: false,
      global_dirty: false,
      scrub_active: false,
      scrub_prefer_next: false,
      in_backoff: false,
      need_pass_reset: false,
      scrub_persist_stride: 0,
      next_scrub_at,
      startup_ready_at,
      scrub_page_limit,
      drain_page_limit,
      last_catchup_pid: None,
      last_inflight_pid: None,
    }
  }

  fn reset_scrub_batch(&mut self) {
    self.scrub_page_limit = self.cfg.scrub_batch.max(1);
  }
  fn reset_drain_batch(&mut self) {
    self.drain_page_limit = self.cfg.drain_batch.max(1);
  }
  fn grow_batch(cur: usize, base: usize, max_batch: usize) -> usize {
    let min_batch = base.max(1);
    cur
      .saturating_mul(2)
      .clamp(min_batch, max_batch.max(min_batch))
  }
  fn grow_scrub_batch(&mut self) {
    self.scrub_page_limit = Self::grow_batch(
      self.scrub_page_limit,
      self.cfg.scrub_batch,
      self.cfg.max_scrub_batch,
    );
  }
  fn grow_drain_batch(&mut self) {
    self.drain_page_limit = Self::grow_batch(
      self.drain_page_limit,
      self.cfg.drain_batch,
      MAX_ADAPTIVE_BATCH,
    );
  }
  fn mark_scrub_if_active(&mut self) {
    if self.global_cursor.is_some()
      || self
        .partitions
        .values()
        .any(|p| p.inflight.is_some() || p.degraded)
    {
      self.request_scrub_now();
    }
  }
  fn request_scrub_now(&mut self) {
    self.scrub_active = true;
    if !self.in_backoff {
      self.next_scrub_at = Instant::now().max(self.startup_ready_at);
    }
  }
  fn scrub_due(&self) -> bool {
    let now = Instant::now();
    now >= self.next_scrub_at && now >= self.startup_ready_at
  }
  fn schedule_pass_cooldown(&mut self) {
    if self.scrub_active && !self.in_backoff && !self.cfg.pass_cooldown.is_zero() {
      self.next_scrub_at = self
        .next_scrub_at
        .max(Instant::now() + self.cfg.pass_cooldown)
        .max(self.startup_ready_at);
      self.need_pass_reset = true;
    }
  }
  fn reset_deferred_pass_on_wake(&mut self) {
    if self.need_pass_reset
      || self
        .budget
        .remaining_time()
        .is_some_and(|rem| rem.is_zero())
    {
      self.budget.reset_pass();
      self.need_pass_reset = false;
    }
  }
  async fn load_persisted_state(&mut self) {
    let (gs, ps) = load_persisted_snapshots(
      &self.pool,
      &self.stop,
      &mut self.probed_drives,
      &mut self.partitions,
    )
    .await;
    for st in gs {
      if st.0 >= self.seq {
        self.persisted_global_cursor = st.1.clone();
      }
      apply_persisted_snapshot(
        &mut self.seq,
        &mut self.global_cursor,
        &mut self.partitions,
        st,
      );
    }
    for st in ps {
      apply_persisted_part_snapshot(&mut self.seq, &mut self.partitions, st);
    }
    self.mark_scrub_if_active();
    self.budget.reset_pass();
  }
  async fn persist_state(&mut self) {
    self.scrub_persist_stride = 0;
    persist_scrub_snapshot(
      &mut self.seq,
      &self.global_cursor,
      &mut self.persisted_global_cursor,
      &mut self.partitions,
      &mut self.state_dirty,
      &mut self.global_dirty,
    )
    .await;
  }

  fn enqueue_deferred(
    &mut self,
    key: ObjKey,
    pid: Option<PartitionId>,
    att: u32,
    imm: bool,
  ) -> bool {
    if enqueue_deferred_key(
      &mut self.deferred,
      &mut self.deferred_keys,
      key.clone(),
      pid,
      att,
      imm,
    ) {
      return true;
    }
    let floor = self
      .deferred
      .iter()
      .filter(|(_, dpid, ..)| *dpid == pid || dpid.is_none())
      .map(|(k, ..)| k.as_str())
      .min()
      .map_or_else(|| key.as_str().to_owned(), str::to_owned);
    if let Some(p) = pid {
      // Backtrack cursor on overflow so restart cannot skip queued keys.
      record_deferred_overflow(&mut self.partitions, p, &floor, &mut self.state_dirty);
    } else {
      self
        .partitions
        .values_mut()
        .for_each(|part| (part.degraded, part.dirty) = (true, true));
      (self.global_cursor, self.global_dirty, self.state_dirty) = (None, true, true);
    }
    self.request_scrub_now();
    self.reset_scrub_batch();
    self.reset_drain_batch();
    false
  }

  fn mark_degraded_retry(&mut self, pid: PartitionId, key: &ObjKey, check_due: bool) {
    let part = self.partitions.entry(pid).or_default();
    (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
    if let Some(ref mut inf) = part.inflight
      && inf.key == *key
      && (!check_due || inf.retry_at <= Instant::now())
    {
      inf.attempts = inf.attempts.saturating_add(1);
      inf.retry_at = Instant::now() + retry_backoff(inf.attempts);
    }
  }
  fn finish_stale_obj(&mut self, key: &ObjKey, pid: PartitionId) -> ItemOutcome {
    clear_inflight_obj(&mut self.partitions, &mut self.state_dirty, key, pid);
    ItemOutcome::Done
  }
  fn is_inflight_key(&self, pid: Option<PartitionId>, key: &ObjKey) -> bool {
    pid.is_some_and(|p| {
      self
        .partitions
        .get(&p)
        .and_then(|s| s.inflight.as_ref())
        .is_some_and(|i| i.key == *key)
    })
  }
  fn handle_recovery_sweep(&mut self) {
    if !self.pool.take_recovery_sweep() {
      return;
    }
    let cap = self.cfg.dedup_cap.max(1);
    (self.signal_dedup, self.scrub_dedup) =
      (HealDeduplicator::new(cap), HealDeduplicator::new(cap));
    let now = Instant::now();
    self.deferred.iter_mut().for_each(|i| (i.2, i.3) = (0, now));
    self.partitions.values_mut().for_each(|p| {
      if let Some(ref mut inf) = p.inflight {
        (inf.attempts, inf.retry_at) = (0, now);
      }
      for orphan in &mut p.pending_orphans {
        (orphan.attempts, orphan.retry_at) = (0, now);
      }
    });
    // Only wake scrub/retry scheduling; durable cursor state did not change on recovery sweep.
    self.request_scrub_now();
    self.reset_scrub_batch();
    self.reset_drain_batch();
  }

  async fn ack_persisted_repair(
    &mut self,
    key: &ObjKey,
    pid: Option<PartitionId>,
    attempts: u32,
  ) -> bool {
    match select(self.stop.wait(), self.pool.ack_repair_key(key)).await {
      Either::Left(()) => false,
      Either::Right(Ok(_)) => true,
      Either::Right(Err(err)) => {
        warn!("ack repair key `{}` failed: {err}", key.as_str());
        if !self.enqueue_deferred(key.clone(), pid, attempts.saturating_add(1), false) {
          warn!(
            "deferred repair queue full (cap={DEFAULT_DEFERRED_CAP}); backtracked scrub cursor after ack failure for `{}` (pid={pid:?})",
            key.as_str()
          );
        }
        true
      }
    }
  }
  fn enqueue_rest(&mut self, iter: impl Iterator<Item = RepairEntry>) {
    let mut overflow_cnt = 0_usize;
    for (rpid, ratt, rkey) in iter {
      if !self.enqueue_deferred(rkey, rpid, ratt, true) {
        overflow_cnt += 1;
      }
    }
    if overflow_cnt > 0 {
      warn!(
        "deferred repair queue full (cap={DEFAULT_DEFERRED_CAP}); backtracked scrub cursor for {overflow_cnt} remaining repair item(s)"
      );
    }
  }
  async fn process_repair_items(&mut self, items: Vec<RepairEntry>) -> bool {
    let mut iter = items.into_iter();
    while let Some((pid, att, key)) = iter.next() {
      let out = if self.stop.hit() {
        ItemOutcome::Stopped
      } else {
        self.heal_key_with_pid(&key, pid, true).await
      };
      match out {
        ItemOutcome::Done if !self.ack_persisted_repair(&key, pid, att).await => {
          self.enqueue_rest(iter);
          return true;
        }
        ItemOutcome::Done => {}
        ItemOutcome::Defer(dpid) => {
          let eff = dpid.or(pid);
          if !self.is_inflight_key(eff, &key) && !self.enqueue_deferred(key, eff, att, false) {
            warn!(
              "deferred repair queue full (cap={DEFAULT_DEFERRED_CAP}); backtracked scrub cursor on deferred repair (pid={eff:?})"
            );
            self.enqueue_rest(iter);
            self.end_exhausted_pass().await;
            return true;
          }
        }
        _ => {
          if !self.is_inflight_key(pid, &key) && !self.enqueue_deferred(key, pid, att, true) {
            warn!(
              "deferred repair queue full (cap={DEFAULT_DEFERRED_CAP}); backtracked scrub cursor for paused/stopped repair (pid={pid:?})"
            );
          }
          self.enqueue_rest(iter);
          if !matches!(out, ItemOutcome::Stopped) {
            self.end_exhausted_pass().await;
          }
          return true;
        }
      }
    }
    false
  }

  async fn drain_deferred_and_repairs(&mut self) -> bool {
    let (now, limit) = (Instant::now(), self.drain_page_limit.max(1));
    let (mut ready, mut kept) = (Vec::new(), VecDeque::with_capacity(self.deferred.len()));
    while let Some((key, pid, att, retry_at)) = self.deferred.pop_front() {
      if retry_at <= now && ready.len() < limit {
        self.deferred_keys.remove(key.as_str());
        let deg = pid.is_some_and(|p| self.partitions.get(&p).is_some_and(|s| s.degraded));
        ready.push((Reverse(deg), pid, att, key));
      } else {
        kept.push_back((key, pid, att, retry_at));
      }
    }
    self.deferred = kept;
    let mut did_repair = false;
    let run_batch = async |this: &mut Self, items: Vec<RepairEntry>, len: usize| -> bool {
      let paused = this.process_repair_items(items).await;
      if paused || this.stop.hit() {
        this.reset_drain_batch();
      } else if len >= limit {
        this.grow_drain_batch();
      }
      paused || this.stop.hit()
    };
    if !ready.is_empty() {
      if self.need_pass_reset {
        self.budget.reset_pass();
        self.need_pass_reset = false;
      }
      did_repair = true;
      let ready_len = ready.len();
      ready.sort_by_key(|e| e.0);
      let items = ready.into_iter().map(|(_, p, a, k)| (p, a, k)).collect();
      if run_batch(self, items, ready_len).await {
        return true;
      }
    }
    let avail = DEFAULT_DEFERRED_CAP.saturating_sub(self.deferred.len());
    if avail == 0 {
      return did_repair;
    }
    let limit = self.drain_page_limit.max(1);
    let drain_fut = self.pool.drain_persisted_repair_keys(limit.min(avail));
    let keys = match select(self.stop.wait(), drain_fut).await {
      Either::Left(()) => return true,
      Either::Right(Ok(keys)) => keys,
      Either::Right(Err(err)) => {
        warn!("drain persisted repair keys failed: {err}");
        self.pool.drain_repair_keys(limit.min(avail))
      }
    };
    if keys.is_empty() {
      return did_repair;
    }
    if self.need_pass_reset {
      self.budget.reset_pass();
      self.need_pass_reset = false;
    }
    let keys_len = keys.len();
    let resolve_fut = join_wave(
      keys.iter().map(|k| resolve_key_partition(&self.pool, k)),
      self.cfg.resolve_concurrency.max(1),
    );
    let pids = match select(self.stop.wait(), resolve_fut).await {
      Either::Left(()) => {
        self.enqueue_rest(keys.into_iter().map(|k| (None, 0, k)));
        return true;
      }
      Either::Right(pids) => pids,
    };
    let mut planned: Vec<_> = keys
      .into_iter()
      .zip(pids)
      .enumerate()
      .map(|(i, (k, p))| {
        let deg = self.partitions.get(&p).is_some_and(|s| s.degraded);
        (Reverse(deg), i, p, k)
      })
      .collect();
    planned.sort_by_key(|e| (e.0, e.1));
    let items = planned
      .into_iter()
      .map(|(_, _, p, k)| (Some(p), 0, k))
      .collect();
    if run_batch(self, items, keys_len).await && !self.stop.hit() {
      log::debug!("ec heal repair batch paused under budget or backpressure ({keys_len} keys)");
    }
    true
  }

  async fn resume_inflight_partition(&mut self) -> Option<bool> {
    let now = Instant::now();
    let (pid, key) = pick_inflight_partition(&self.partitions, now, &mut self.last_inflight_pid)?;
    if self.need_pass_reset {
      self.budget.reset_pass();
      self.need_pass_reset = false;
    }
    match self.heal_key_with_pid(&key, Some(pid), false).await {
      ItemOutcome::Done => {
        clear_inflight_obj(&mut self.partitions, &mut self.state_dirty, &key, pid);
        if !self.ack_persisted_repair(&key, Some(pid), 0).await {
          return Some(false);
        }
      }
      ItemOutcome::Defer(dpid) => {
        if let Some(p) = dpid.or(Some(pid)) {
          self.mark_degraded_retry(p, &key, true);
        }
        self.persist_state().await;
        return Some(false);
      }
      ItemOutcome::PausedBudget | ItemOutcome::BudgetExhausted => {
        self.end_exhausted_pass().await;
        return Some(false);
      }
      ItemOutcome::Stopped => return Some(false),
    }
    self.persist_state().await;
    Some(true)
  }

  async fn run(mut self) -> Result<()> {
    self.load_persisted_state().await;
    while !self.stop.hit() {
      self.handle_recovery_sweep();
      if self.has_due_pending_orphans(Instant::now()) {
        self.drain_pending_orphans().await;
        if self.stop.hit() {
          break;
        }
      }
      let scrub_due = self.scrub_due();
      let did_repair = if scrub_due && self.scrub_prefer_next {
        false
      } else {
        let ran = self.drain_deferred_and_repairs().await;
        if self.stop.hit() {
          break;
        }
        ran
      };
      self.handle_recovery_sweep();
      if self.partitions.values().any(|p| {
        p.inflight
          .as_ref()
          .is_some_and(|i| i.retry_at <= Instant::now())
      }) {
        match self.resume_inflight_partition().await {
          Some(true) => {
            if self.stop.hit() {
              break;
            }
          }
          Some(false) => {
            if self.stop.hit() {
              break;
            }
            log::debug!("ec heal inflight partition resume deferred or paused");
          }
          None => {
            log::debug!("ec heal inflight partition became unready before resume");
          }
        }
      }
      if self.scrub_due() {
        (self.in_backoff, self.scrub_prefer_next, self.scrub_active) = (false, did_repair, true);
        if self.need_pass_reset {
          self.budget.reset_pass();
          self.need_pass_reset = false;
        }
        let reset = self.ensure_scrub_budget().await;
        if self.stop.hit() {
          break;
        }
        if reset && !self.scrub_due() {
          continue;
        }
        self.run_scrub_step().await;
        if self.stop.hit() {
          break;
        }
        if self.scrub_active && !self.in_backoff {
          self.schedule_pass_cooldown();
        }
        self.scrub_prefer_next &= self.scrub_active;
        yield_now().await;
        continue;
      }
      self.scrub_prefer_next = false;
      let now = Instant::now();
      let scrub_wait = self
        .next_scrub_at
        .max(self.startup_ready_at)
        .saturating_duration_since(now);
      let wake = self
        .deferred
        .iter()
        .map(|i| i.3)
        .chain(
          self
            .partitions
            .values()
            .filter_map(|p| p.inflight.as_ref().map(|i| i.retry_at)),
        )
        .chain(
          self
            .partitions
            .values()
            .flat_map(|p| p.pending_orphans.iter().map(|o| o.retry_at)),
        )
        .min()
        .map_or(scrub_wait, |t| {
          scrub_wait.min(t.saturating_duration_since(now))
        });
      if wake.is_zero() {
        yield_now().await;
      } else {
        match select(
          self.stop.wait(),
          select(self.pool.wait_repair_or_sweep(), sleep(wake)),
        )
        .await
        {
          Either::Left(()) => break,
          Either::Right(_) => self.reset_deferred_pass_on_wake(),
        }
      }
    }
    self.persist_state().await;
    Ok(())
  }
}

/// Spawns the background EC healer and incremental cursor scrubber with explicit [`ObjHealLoopCfg`].
pub fn spawn_ec_heal_loop_with_cfg<B, M>(
  pool: PoolCluster<B, M>,
  stop: &Shutdown,
  cfg: ObjHealLoopCfg,
) -> Result<ListenerHandle>
where
  B: ObjStore + ObjStreamStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  let task_stop = stop.clone();
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move { LoopState::new(pool, task_stop, cfg).run().await }),
  )
  .map_err(|err| Error::Server(format!("spawn ec heal loop failed: {err}")))
}
