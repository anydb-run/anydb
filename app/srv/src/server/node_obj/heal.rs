//! Background erasure-coded shard healer and incremental cursor scrubber (`SY1_43`).

pub(crate) mod io_budget;
mod scrub;
mod state;

use core::{cell::Cell, cmp::Reverse, time::Duration};
use std::{collections::VecDeque, rc::Rc, time::Instant};

use anydb_net::Shutdown;
use anydb_obj_heal::{
  BitrotHealer, ChunkHealSpec, HealBudget, HealBudgetCfg, HealCfg, HealDeduplicator, HealErr,
  HioClock, ObjHealCursor, ObjHealReq, SharedIoBudget, WindowHealCfg,
};
use anydb_obj_pool::{EcObjHealPlan, PoolCluster, PoolErr};
use anydb_spi_obj::{ListCursor, ObjKey, ObjStore, ObjStreamStore};
use hio_exec::{Either, join_wave, select, sleep, try_spawn_local_in, yield_now};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use log::warn;
use state::{
  DEFAULT_DEFERRED_CAP, DeferredKey, ItemOutcome, PartitionId, PartitionState, RESOLVE_CONCURRENCY,
  RepairEntry, SCRUB_STATE_PREFIX, apply_persisted_part_snapshot, apply_persisted_snapshot,
  clear_inflight_obj, enqueue_deferred_key, load_persisted_snapshots, persist_scrub_snapshot,
  pick_inflight_partition, read_part_state, read_scrub_state, record_deferred_overflow,
  record_partition_drives, resolve_key_partition, retry_backoff, upsert_inflight_obj,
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
  /// Maximum repair-queue keys drained in one burst before yielding to scrub/budget checks.
  pub drain_batch: usize,
  /// Maximum live objects inspected per incremental scrub page.
  pub scrub_batch: usize,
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
      drain_batch: 128,
      scrub_batch: 256,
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
  partitions: HashMap<PartitionId, PartitionState<B>>,
  probed_drives: HashSet<PartitionId>,
  deferred: VecDeque<DeferredKey>,
  deferred_keys: HashSet<Box<str>>,
  state_dirty: bool,
  global_dirty: bool,
  scrub_active: bool,
  scrub_prefer_next: bool,
  in_backoff: bool,
  next_scrub_at: Instant,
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
    let next_scrub_at = Instant::now() + cfg.scrub_interval;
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
      partitions: HashMap::new(),
      probed_drives: HashSet::new(),
      deferred: VecDeque::new(),
      deferred_keys: HashSet::new(),
      state_dirty: false,
      global_dirty: false,
      scrub_active: false,
      scrub_prefer_next: false,
      in_backoff: false,
      next_scrub_at,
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
  fn grow_batch(cur: usize, base: usize) -> usize {
    cur
      .saturating_mul(2)
      .clamp(base.max(1), MAX_ADAPTIVE_BATCH.max(base.max(1)))
  }
  fn grow_scrub_batch(&mut self) {
    self.scrub_page_limit = Self::grow_batch(self.scrub_page_limit, self.cfg.scrub_batch);
  }
  fn grow_drain_batch(&mut self) {
    self.drain_page_limit = Self::grow_batch(self.drain_page_limit, self.cfg.drain_batch);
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
      self.next_scrub_at = Instant::now();
    }
  }
  fn scrub_due(&self) -> bool {
    Instant::now() >= self.next_scrub_at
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
  }
  async fn persist_state(&mut self) {
    persist_scrub_snapshot(
      &mut self.seq,
      &self.global_cursor,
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
  fn build_healer(
    &self,
    key: &ObjKey,
    plan: &EcObjHealPlan<B>,
  ) -> Option<(BitrotHealer, Rc<Cell<bool>>)> {
    let flag = Rc::new(Cell::new(false));
    let (p, k, f) = (self.pool.clone(), key.clone(), Rc::clone(&flag));
    let (pid, sid, ver) = (plan.pool_id, plan.set_id, plan.version);
    let healer = BitrotHealer::from_profile(plan.profile, self.cfg.heal)
      .ok()?
      .with_live_check(move || {
        let (p, k, f) = (p.clone(), k.clone(), Rc::clone(&f));
        async move {
          let live = p
            .is_extent_live(&k, pid, sid, ver)
            .await
            .map_err(|e| HealErr::Obj(e.to_string().into()))?;
          f.set(f.get() || !live);
          Ok(live)
        }
      });
    Some((healer, flag))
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
        (inf.attempts, inf.retry_at, p.dirty) = (0, now, true);
      }
    });
    (self.state_dirty, self.global_dirty) = (true, true);
    self.request_scrub_now();
    self.reset_scrub_batch();
    self.reset_drain_batch();
  }
  async fn reconcile_extent_live(
    &self,
    key: &ObjKey,
    plan: &EcObjHealPlan<B>,
    enqueue: bool,
  ) -> Option<bool> {
    let live = self
      .pool
      .is_extent_live(key, plan.pool_id, plan.set_id, plan.version)
      .await
      .inspect_err(|e| warn!("extent live check `{}` failed: {e}", key.as_str()))
      .ok()?;
    if !live && enqueue {
      let cc = u32::try_from(plan.chunks.len()).unwrap_or(u32::MAX);
      self
        .pool
        .enqueue_orphan_shards(key, plan.pool_id, plan.set_id, plan.version, cc)
        .await
        .inspect_err(|e| warn!("enqueue orphan shards `{}` failed: {e}", key.as_str()))
        .ok()?;
    }
    Some(live)
  }

  async fn heal_with_plan(
    &mut self,
    key: &ObjKey,
    pid: PartitionId,
    plan: &EcObjHealPlan<B>,
    from_repair: bool,
  ) -> ItemOutcome {
    record_partition_drives(&mut self.partitions, pid, &plan.drive_li);
    if self.probed_drives.insert(pid) {
      let (prev_seq, mut applied) = (self.seq, false);
      if let Some(st) = read_scrub_state(&plan.drive_li).await
        && st.0 > self.seq
      {
        apply_persisted_snapshot(
          &mut self.seq,
          &mut self.global_cursor,
          &mut self.partitions,
          st,
        );
        applied = true;
      }
      if let Some(pst) = read_part_state(pid, &plan.drive_li).await
        && pst.0 > prev_seq
      {
        apply_persisted_part_snapshot(&mut self.seq, &mut self.partitions, pst);
        applied = true;
      }
      if applied {
        self.mark_scrub_if_active();
      }
    }
    let has_unavailable =
      !plan.all_online || !plan.all_healthy || plan.drive_healthy_li.iter().any(|&h| !h);
    let healthy_cnt = plan.drive_healthy_li.iter().filter(|&&h| h).count();
    if has_unavailable && healthy_cnt < usize::from(plan.profile.data_cnt) {
      self.mark_degraded_retry(pid, key, false);
      return ItemOutcome::Defer(Some(pid));
    }
    if self.budget.is_exhausted() {
      return ItemOutcome::BudgetExhausted;
    }
    match select(
      self.stop.wait(),
      self.reconcile_extent_live(key, plan, false),
    )
    .await
    {
      Either::Left(()) => return ItemOutcome::Stopped,
      Either::Right(Some(true)) => {}
      Either::Right(Some(false)) => return self.finish_stale_obj(key, pid),
      Either::Right(None) => return ItemOutcome::Defer(Some(pid)),
    }
    let Some((healer, stale_aborted)) = self.build_healer(key, plan) else {
      return ItemOutcome::Done;
    };
    let chunk_li: Vec<_> = plan
      .chunks
      .iter()
      .map(|c| ChunkHealSpec {
        drive_li: &plan.drive_li,
        shard_key_li: &c.shard_key_li,
        orig_len: c.stored_len as u64,
        stored_crc32c: c.stored_crc32c,
      })
      .collect();
    let cursor = self
      .partitions
      .get(&pid)
      .and_then(|p| p.inflight.as_ref())
      .filter(|i| i.key == *key && i.generation == plan.version)
      .map_or_else(ObjHealCursor::default, |i| i.cursor);
    let mut req = ObjHealReq {
      chunk_li: &chunk_li,
      generation: plan.version,
      cursor,
    };
    let dedup = if from_repair {
      &mut self.signal_dedup
    } else {
      &mut self.scrub_dedup
    };
    let fut = healer.heal_chunks_windowed_with_budget_online(
      &mut req,
      self.cfg.window,
      dedup,
      &mut self.budget,
      &plan.drive_healthy_li,
    );
    let Either::Right(res) = select(self.stop.wait(), fut).await else {
      let _ = self.reconcile_extent_live(key, plan, true).await;
      return ItemOutcome::Stopped;
    };
    let need_post = stale_aborted.get()
      || !matches!(&res, Ok(r) if r.stats.rebuilt_shard == 0 && r.stats.bytes_rebuilt == 0);
    if need_post {
      match self.reconcile_extent_live(key, plan, true).await {
        Some(false) => return self.finish_stale_obj(key, pid),
        Some(true) if !stale_aborted.get() => {}
        _ => return ItemOutcome::Defer(Some(pid)),
      }
    }
    match res {
      Ok(r) if !r.checkpoint.completed => {
        upsert_inflight_obj(
          &mut self.partitions,
          &mut self.state_dirty,
          key,
          pid,
          (plan.version, req.cursor, Duration::ZERO),
        );
        ItemOutcome::PausedBudget
      }
      Ok(r) => {
        if r.stats.silent_corrupt_detected > 0 {
          warn!(
            "ec heal `{}` detected {} silent corruption event(s)",
            key.as_str(),
            r.stats.silent_corrupt_detected
          );
        }
        clear_inflight_obj(&mut self.partitions, &mut self.state_dirty, key, pid);
        if !has_unavailable {
          return ItemOutcome::Done;
        }
        let part = self.partitions.entry(pid).or_default();
        (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
        ItemOutcome::Defer(Some(pid))
      }
      Err(HealErr::Unrecoverable) => {
        warn!("ec heal `{}` skipped (unhealable)", key.as_str());
        self.finish_stale_obj(key, pid)
      }
      Err(err) => {
        warn!("ec heal `{}` failed: {err}", key.as_str());
        let part = self.partitions.entry(pid).or_default();
        (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
        if req.cursor.chunk_idx > 0
          || req.cursor.resume_shard_off > 0
          || part.inflight.as_ref().is_some_and(|i| i.key == *key)
        {
          let delay = retry_backoff(part.inflight.as_ref().map_or(0, |i| i.attempts));
          upsert_inflight_obj(
            &mut self.partitions,
            &mut self.state_dirty,
            key,
            pid,
            (plan.version, req.cursor, delay),
          );
        }
        ItemOutcome::Defer(Some(pid))
      }
    }
  }

  pub(super) async fn heal_key_with_pid(
    &mut self,
    key: &ObjKey,
    known_pid: Option<PartitionId>,
    from_repair: bool,
  ) -> ItemOutcome {
    if key.as_str().starts_with(SCRUB_STATE_PREFIX) {
      return ItemOutcome::Done;
    }
    let (plan, _pin) =
      match select(self.stop.wait(), self.pool.inspect_ec_heal_plan_pinned(key)).await {
        Either::Left(()) => return ItemOutcome::Stopped,
        Either::Right(Ok(Some(pair))) => pair,
        Either::Right(Ok(None)) => return ItemOutcome::Done,
        Either::Right(Err(err)) => {
          warn!("inspect heal plan `{}` failed: {err}", key.as_str());
          return if from_repair && matches!(err, PoolErr::Obj(o) if o.is_transient_conflict()) {
            ItemOutcome::Defer(known_pid)
          } else {
            ItemOutcome::Done
          };
        }
      };
    let pid = match known_pid {
      Some(p) => p,
      None => resolve_key_partition(&self.pool, key).await,
    };
    self.heal_with_plan(key, pid, &plan, from_repair).await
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
        let _ = self.enqueue_deferred(key.clone(), pid, attempts.saturating_add(1), false);
        true
      }
    }
  }
  fn enqueue_rest(&mut self, iter: impl Iterator<Item = RepairEntry>) {
    for (rpid, ratt, rkey) in iter {
      let _ = self.enqueue_deferred(rkey, rpid, ratt, true);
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
            self.enqueue_rest(iter);
            self.end_exhausted_pass().await;
            return true;
          }
        }
        _ => {
          if !self.is_inflight_key(pid, &key) {
            let _ = self.enqueue_deferred(key, pid, att, true);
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
    let keys_len = keys.len();
    let resolve_fut = join_wave(
      keys.iter().map(|k| resolve_key_partition(&self.pool, k)),
      RESOLVE_CONCURRENCY,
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
    let _ = run_batch(self, items, keys_len).await;
    true
  }

  async fn resume_inflight_partition(&mut self) -> Option<bool> {
    let now = Instant::now();
    let (pid, key) = pick_inflight_partition(&self.partitions, now, &mut self.last_inflight_pid)?;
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
        let _ = self.resume_inflight_partition().await;
        if self.stop.hit() {
          break;
        }
      }
      if self.scrub_due() {
        (self.in_backoff, self.scrub_prefer_next, self.scrub_active) = (false, did_repair, true);
        self.ensure_scrub_budget().await;
        if self.stop.hit() {
          break;
        }
        self.run_scrub_step().await;
        self.scrub_prefer_next &= self.scrub_active;
        yield_now().await;
        continue;
      }
      self.scrub_prefer_next = false;
      let scrub_wait = self.next_scrub_at.saturating_duration_since(Instant::now());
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
        .min()
        .map_or(scrub_wait, |t| {
          scrub_wait.min(t.saturating_duration_since(Instant::now()))
        });
      if wake.is_zero() {
        yield_now().await;
      } else if matches!(
        select(
          self.stop.wait(),
          select(self.pool.wait_repair_or_sweep(), sleep(wake))
        )
        .await,
        Either::Left(())
      ) {
        break;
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
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    LoopState::new(pool, task_stop, cfg).run().await
  })
  .map_err(|err| Error::Server(format!("spawn ec heal loop failed: {err}")))
}
