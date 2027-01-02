//! Incremental cursor and global scrub step execution for `LoopState` (`GV1_47`).

use core::{cmp::Reverse, time::Duration};

use anydb_obj_heal::{HealDeduplicator, IoPressureHook, sweep_stale_stage};
use anydb_spi_obj::{ListCursor, ListPage, ListPageReq, ObjKey, ObjStore, ObjStreamStore};
use anydb_spi_type::{PoolId, SetId};
use hio_exec::{Either, join_wave, now_instant, select, yield_now};
use log::warn;

use super::state::{
  ItemOutcome, PartitionId, SCRUB_STATE_PREFIX, pick_catchup_partition, resolve_key_partition,
};

pub(super) const STAGE_SWEEP_BATCH_PER_DRIVE: usize = 128;
const SCRUB_PERSIST_STRIDE: u32 = 4;
const SCRUB_MAX_RAW_PAGES_PER_STEP: usize = 16;

pub(super) fn logical_key_from_shard_key(key0: &str) -> Option<&str> {
  let (_, rest) = key0.split_once('/')?;
  let (logical, shard_idx) = rest.rsplit_once('/')?;
  (!logical.is_empty() && !shard_idx.is_empty()).then_some(logical)
}

impl<B, M> super::LoopState<B, M>
where
  B: ObjStore + ObjStreamStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
  pub(super) fn is_degraded(&self, pid: PartitionId) -> bool {
    self.partitions.get(&pid).is_some_and(|s| s.degraded)
  }

  pub(super) fn finish_scrub_round(&mut self) {
    let cap = self.cfg.dedup_cap.max(1);
    let had_persisted_global = self.persisted_global_cursor.is_some();
    self.global_cursor = None;
    self.global_dirty = had_persisted_global;
    for (&pid, part) in &mut self.partitions {
      if part.last_key.is_some() {
        part.last_key = None;
        if part.persisted.as_ref().is_some_and(|p| p.0.is_some()) {
          part.dirty = true;
        } else if part.persisted.is_none()
          && !part.degraded
          && part.inflight.is_none()
          && part.pending_orphans.is_empty()
        {
          part.dirty = false;
        }
      }
      if part.inflight.is_none() && !self.deferred.iter().any(|d| d.1 == Some(pid)) && part.degraded
      {
        part.degraded = false;
        if part.persisted.as_ref().is_some_and(|p| p.1) {
          part.dirty = true;
        } else if part.persisted.is_none()
          && part.last_key.is_none()
          && part.pending_orphans.is_empty()
        {
          part.dirty = false;
        }
      }
    }
    (self.scrub_dedup, self.signal_dedup) =
      (HealDeduplicator::new(cap), HealDeduplicator::new(cap));
    self.scrub_active = false;
    self.scrub_prefer_next = false;
    self.in_backoff = false;
    self.scrub_persist_stride = 0;
    self.next_scrub_at = (now_instant() + self.cfg.scrub_interval).max(self.startup_ready_at);
    self.reset_scrub_batch();
    self.state_dirty = had_persisted_global || self.partitions.values().any(|p| p.dirty);
  }

  pub(super) fn advance_part_last_key(&mut self, pid: PartitionId, key: &str) {
    let part = self.partitions.entry(pid).or_default();
    if part.last_key.as_deref().is_none_or(|c| key > c) {
      part.last_key = Some(key.to_owned());
      part.dirty = true;
      self.state_dirty = true;
    }
  }

  pub(super) fn backoff_scrub(&mut self) {
    (self.scrub_active, self.in_backoff, self.next_scrub_at) = (
      false,
      true,
      (now_instant() + self.cfg.scrub_interval).max(self.startup_ready_at),
    );
    self.reset_scrub_batch();
  }

  /// Resets adaptive batches and persists progress after a pass exhausts its budget.
  pub(super) async fn end_exhausted_pass(&mut self) {
    self.reset_scrub_batch();
    self.reset_drain_batch();
    self.persist_state().await;
    if self.scrub_active && !self.in_backoff && !self.cfg.pass_cooldown.is_zero() {
      self.schedule_pass_cooldown();
    } else {
      self.budget.reset_pass();
      self.need_pass_reset = false;
    }
    yield_now().await;
  }

  fn io_pressure_bps(&self) -> u16 {
    self.cfg.io_budget.as_ref().map_or(0, |b| b.pressure_bps())
  }

  fn catalog_scan_bytes(page: &ListPage) -> u64 {
    page
      .item_li
      .iter()
      .map(|m| m.key.as_str().len() as u64 + 64)
      .sum()
  }

  fn catalog_step_scan_bytes(page: &ListPage, raw_rows_scanned: usize) -> u64 {
    Self::catalog_scan_bytes(page).max((raw_rows_scanned as u64).saturating_mul(64))
  }

  fn scrub_step_bounds(&self) -> (usize, usize) {
    let mut limit = self.scrub_page_limit.max(1);
    if let Some(rem_bytes) = self.budget.remaining_scan_byte() {
      let max_rows = usize::try_from((rem_bytes / 64).max(1)).unwrap_or(usize::MAX);
      limit = limit.min(max_rows);
    }
    (limit, SCRUB_MAX_RAW_PAGES_PER_STEP)
  }

  fn advance_global_cursor(&mut self, next: Option<&ListCursor>) -> bool {
    let Some(cand) = next else {
      return false;
    };
    if self
      .global_cursor
      .as_ref()
      .is_none_or(|cur| cand.as_str() > cur.as_str())
    {
      self.global_cursor = Some(cand.clone());
      self.global_dirty = true;
      self.state_dirty = true;
      return true;
    }
    false
  }

  async fn prepare_list_page_io(&mut self) -> bool {
    let _ = self.budget.pace_io(0).await;
    if self.stop.hit() {
      return false;
    }
    if self.budget.is_scan_exhausted() {
      self.end_exhausted_pass().await;
      return false;
    }
    true
  }

  async fn finish_list_page_io(
    &mut self,
    scan_bytes: u64,
    list_elapsed: Duration,
    fg_before: u16,
  ) -> (bool, bool) {
    if scan_bytes > 0 {
      self.budget.consume_scan(scan_bytes);
    }
    let _ = self.budget.pace_io(scan_bytes).await;
    if self.stop.hit() {
      return (true, false);
    }
    let fg_after = self.io_pressure_bps();
    let list_over_dur = self
      .budget
      .cfg()
      .max_dur_per_pass
      .is_some_and(|lim| list_elapsed >= lim);
    let exhausted = self.budget.is_scan_exhausted();
    let saw_fg = fg_before > 0 || fg_after > 0;
    if list_over_dur || exhausted || saw_fg {
      self.need_pass_reset = true;
    }
    (list_over_dur || exhausted, saw_fg)
  }

  /// Ends the current pass once any rebuild, scan, object, or time budget runs low.
  pub(super) async fn ensure_scrub_budget(&mut self) -> bool {
    let max_rebuild = self.budget.max_byte_per_pass();
    let low_rebuild =
      max_rebuild > 0 && self.budget.remaining_rebuild_byte() < (max_rebuild / 2).max(1);
    let low_scan = self.budget.cfg().max_scan_byte_per_pass.is_some_and(|max| {
      max > 0
        && self
          .budget
          .remaining_scan_byte()
          .is_some_and(|rem| rem < (max / 2).max(1))
    });
    let low_obj = self
      .budget
      .cfg()
      .max_obj_per_pass
      .is_some_and(|max| max > 0 && self.budget.remaining_obj() == Some(0));
    let low_time = self
      .budget
      .remaining_time()
      .is_some_and(|rem| rem.is_zero());
    if self.budget.is_exhausted()
      || self.budget.is_scan_exhausted()
      || low_rebuild
      || low_scan
      || low_obj
      || low_time
    {
      self.end_exhausted_pass().await;
      return true;
    }
    false
  }

  /// Persists scrub state only when the current step actually advanced state,
  /// throttling steady-state mid-round checkpoints while `pass_cooldown` is active.
  async fn persist_if_progress(&mut self, progressed: bool) {
    if !progressed || !self.state_dirty {
      return;
    }
    let degraded_flipped = self.partitions.values().any(|p| {
      p.dirty
        && p
          .persisted
          .as_ref()
          .map_or(p.degraded, |fp| fp.1 != p.degraded)
    });
    let must_persist =
      !self.scrub_active || self.stop.hit() || self.cfg.pass_cooldown.is_zero() || degraded_flipped;
    if !must_persist {
      self.scrub_persist_stride = self.scrub_persist_stride.saturating_add(1);
      if self.scrub_persist_stride < SCRUB_PERSIST_STRIDE {
        return;
      }
    }
    self.persist_state().await;
  }

  async fn scrub_global_page(&mut self) {
    if !self.prepare_list_page_io().await {
      return;
    }
    let (limit, max_raw_pages) = self.scrub_step_bounds();
    let req = ListPageReq {
      prefix: "".into(),
      start_after: self.global_cursor.clone(),
      limit,
    };
    let list_start = now_instant();
    let fg_before = self.io_pressure_bps();
    let max_dur = self.budget.remaining_time();
    let step = match select(
      self.stop.wait(),
      self.pool.list_page_ec_step(&req, max_raw_pages, max_dur),
    )
    .await
    {
      Either::Left(()) => return,
      Either::Right(Err(err)) => {
        warn!("ec scrub list_page failed: {err}");
        self.backoff_scrub();
        return;
      }
      Either::Right(Ok(s)) => s,
    };
    let list_elapsed = now_instant().saturating_duration_since(list_start);
    let page = step.page;
    if !page.valid_for(&req) {
      warn!("ec scrub list_page returned invalid page");
      self.backoff_scrub();
      return;
    }
    if page.item_li.is_empty() && !step.exhausted_budget {
      self.finish_scrub_round();
      let _ = self.finish_list_page_io(0, list_elapsed, fg_before).await;
      self.persist_if_progress(true).await;
      if !self.stop.hit() {
        self.sweep_stale_stages().await;
      }
      return;
    }
    let scan_bytes = Self::catalog_step_scan_bytes(&page, step.raw_rows_scanned);
    let (stop_page_now, saw_fg) = self
      .finish_list_page_io(scan_bytes, list_elapsed, fg_before)
      .await;
    if self.stop.hit() {
      return;
    }
    if page.item_li.is_empty() || stop_page_now {
      let advance = if page.item_li.is_empty() {
        step.cursor_progress.as_ref()
      } else {
        step.pre_live_cursor.as_ref()
      };
      let _ = self.advance_global_cursor(advance);
      self.end_exhausted_pass().await;
      return;
    }
    let len = page.item_li.len();
    let probe_indices: Vec<usize> = page
      .item_li
      .iter()
      .enumerate()
      .filter(|(_, meta)| !meta.key.as_str().starts_with(SCRUB_STATE_PREFIX))
      .map(|(idx, _)| idx)
      .collect();
    let mut pids = vec![None; len];
    if !probe_indices.is_empty() {
      let Either::Right(resolved) = select(
        self.stop.wait(),
        join_wave(
          probe_indices
            .iter()
            .map(|&idx| resolve_key_partition(&self.pool, &page.item_li[idx].key)),
          self.cfg.resolve_concurrency.max(1),
        ),
      )
      .await
      else {
        return;
      };
      for (idx, pid) in probe_indices.into_iter().zip(resolved) {
        pids[idx] = Some(pid);
      }
    }
    let mut ranked: Vec<_> = pids
      .iter()
      .enumerate()
      .map(|(idx, &pid)| (Reverse(pid.is_some_and(|p| self.is_degraded(p))), idx))
      .collect();
    ranked.sort_by_key(|e| (e.0, e.1));

    let (mut done, mut cidx, mut interrupted) = (vec![false; len], 0_usize, false);
    let mut progressed = false;
    let mut saw_defer = false;
    for (_, orig_idx) in ranked {
      if self.stop.hit() {
        interrupted = true;
        break;
      }
      let (key, pid) = (&page.item_li[orig_idx].key, pids[orig_idx]);
      let already_scanned = pid.is_some_and(|p| {
        self
          .partitions
          .get(&p)
          .and_then(|s| s.last_key.as_deref())
          .is_some_and(|last| last >= key.as_str())
      });
      if !already_scanned && !self.is_inflight_key(pid, key) {
        if self.budget.is_scan_exhausted() {
          self.persist_if_progress(progressed).await;
          self.end_exhausted_pass().await;
          return;
        }
        let mut advance_part = false;
        match self.heal_key_with_pid(key, pid, false).await {
          ItemOutcome::Done => advance_part = true,
          ItemOutcome::Defer(dpid) => {
            saw_defer = true;
            let eff = dpid.or(pid);
            if !self.is_inflight_key(eff, key) && !self.enqueue_deferred(key.clone(), eff, 0, false)
            {
              self.end_exhausted_pass().await;
              return;
            }
          }
          ItemOutcome::PausedBudget | ItemOutcome::BudgetExhausted => {
            self.end_exhausted_pass().await;
            return;
          }
          ItemOutcome::Stopped => {
            interrupted = true;
            break;
          }
        }
        if advance_part && let Some(p) = pid {
          self.advance_part_last_key(p, key.as_str());
          progressed = true;
        }
      }
      done[orig_idx] = true;
      while cidx < len && done[cidx] {
        self.global_cursor = Some(ListCursor::new(page.item_li[cidx].key.as_str()));
        cidx += 1;
        self.global_dirty = true;
        self.state_dirty = true;
        progressed = true;
      }
    }
    let fg_now = saw_fg || self.io_pressure_bps() > 0;
    let completed_step = !interrupted && !self.stop.hit() && cidx == len;
    if completed_step
      && !page.truncated
      && self.advance_global_cursor(step.cursor_progress.as_ref())
    {
      progressed = true;
    }
    let round_done = completed_step && !page.truncated && !step.exhausted_budget;
    if round_done {
      self.finish_scrub_round();
      progressed = true;
    } else if completed_step
      && page.truncated
      && !step.exhausted_budget
      && !saw_defer
      && !fg_now
      && !self.budget.is_exhausted()
      && !self.budget.is_scan_exhausted()
    {
      self.grow_scrub_batch();
    } else {
      self.reset_scrub_batch();
    }
    if round_done {
      self.persist_if_progress(progressed).await;
      if !self.stop.hit() {
        self.sweep_stale_stages().await;
      }
    } else if !interrupted
      && !self.stop.hit()
      && (step.exhausted_budget
        || fg_now
        || self.budget.is_exhausted()
        || self.budget.is_scan_exhausted())
    {
      self.end_exhausted_pass().await;
    } else {
      self.persist_if_progress(progressed).await;
    }
  }

  pub(super) async fn sweep_stale_stages(&mut self) {
    let mut pids: Vec<PartitionId> = self
      .partitions
      .iter()
      .filter(|(_, p)| !p.drive_li.is_empty())
      .map(|(&pid, _)| pid)
      .collect();
    pids.sort_unstable();
    for pid in pids {
      if self.stop.hit() {
        break;
      }
      let Some((drives, cursor)) = self
        .partitions
        .get(&pid)
        .map(|p| (p.drive_li.clone(), p.stage_sweep_cursor.clone()))
      else {
        continue;
      };
      let pool = self.pool.clone();
      let sweep_fut = sweep_stale_stage(
        &drives,
        "sys/heal/stage/",
        cursor,
        STAGE_SWEEP_BATCH_PER_DRIVE,
        |gen_id, key0| {
          let pool = pool.clone();
          let key0_owned = key0.to_owned();
          async move {
            let Some(logical) =
              logical_key_from_shard_key(&key0_owned).and_then(|s| ObjKey::parse(s).ok())
            else {
              return Ok(false);
            };
            match pool
              .is_extent_live(&logical, PoolId(pid.0), SetId(pid.1), gen_id)
              .await
            {
              Ok(live) => Ok(live),
              Err(err) => {
                warn!(
                  "stage sweep live check `{}` gen={gen_id} failed: {err}",
                  logical.as_str()
                );
                // Fail closed when the catalog is temporarily unreachable.
                Ok(true)
              }
            }
          }
        },
      );
      match select(self.stop.wait(), sweep_fut).await {
        Either::Left(()) => break,
        Either::Right(Ok((_, next_cursor))) => {
          if let Some(part) = self.partitions.get_mut(&pid) {
            part.stage_sweep_cursor = next_cursor;
          }
        }
        Either::Right(Err(err)) => {
          warn!("stage sweep for partition {pid:?} failed: {err}");
        }
      }
    }
  }

  pub(super) async fn scrub_catchup_page(
    &mut self,
    pid: PartitionId,
    start_after: Option<ListCursor>,
    lim: &str,
  ) -> bool {
    if !self.prepare_list_page_io().await {
      return false;
    }
    let (limit, max_raw_pages) = self.scrub_step_bounds();
    let req = ListPageReq {
      prefix: "".into(),
      start_after,
      limit,
    };
    let list_start = now_instant();
    let fg_before = self.io_pressure_bps();
    let max_dur = self.budget.remaining_time();
    let step = match select(
      self.stop.wait(),
      self.pool.list_page_ec_step(&req, max_raw_pages, max_dur),
    )
    .await
    {
      Either::Left(()) => return false,
      Either::Right(Err(err)) => {
        warn!("ec scrub catchup list_page failed: {err}");
        self.backoff_scrub();
        return false;
      }
      Either::Right(Ok(step)) => step,
    };
    let list_elapsed = now_instant().saturating_duration_since(list_start);
    let page = step.page;
    if !page.valid_for(&req) {
      warn!("ec scrub catchup list_page returned invalid page");
      self.backoff_scrub();
      return false;
    }
    let scan_bytes = Self::catalog_step_scan_bytes(&page, step.raw_rows_scanned);
    let (stop_page_now, saw_fg) = self
      .finish_list_page_io(scan_bytes, list_elapsed, fg_before)
      .await;
    if page.item_li.is_empty() || stop_page_now {
      let empty = page.item_li.is_empty();
      self.reset_scrub_batch();
      let reached_lim = if empty {
        !step.exhausted_budget
          || step
            .cursor_progress
            .as_ref()
            .is_some_and(|c| c.as_str() >= lim)
      } else {
        page.item_li.first().is_some_and(|m| m.key.as_str() > lim)
      };
      if reached_lim {
        let part = self.partitions.entry(pid).or_default();
        (part.last_key, part.degraded, part.dirty, self.state_dirty) =
          (Some(lim.to_owned()), false, true, true);
        if empty
          && !step.exhausted_budget
          && !stop_page_now
          && !self.stop.hit()
          && !saw_fg
          && self.io_pressure_bps() == 0
        {
          self.persist_state().await;
          return true;
        }
      } else {
        let advance = if empty {
          step.cursor_progress.as_ref()
        } else {
          step.pre_live_cursor.as_ref()
        };
        if let Some(cur) = advance {
          let capped = if cur.as_str() >= lim {
            lim
          } else {
            cur.as_str()
          };
          self.advance_part_last_key(pid, capped);
        }
        let part = self.partitions.entry(pid).or_default();
        (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
      }
      if self.stop.hit() {
        self.persist_state().await;
        return false;
      }
      self.end_exhausted_pass().await;
      return false;
    }
    let mut hit_limit = !page.truncated
      && (!step.exhausted_budget
        || step
          .cursor_progress
          .as_ref()
          .is_some_and(|c| c.as_str() > lim));
    let (mut last_in_bounds, mut probe_indices) = (None, Vec::new());
    for (idx, meta) in page.item_li.iter().enumerate() {
      let kstr = meta.key.as_str();
      if kstr > lim {
        hit_limit = true;
        break;
      }
      last_in_bounds = Some(kstr.to_owned());
      if !kstr.starts_with(SCRUB_STATE_PREFIX) {
        probe_indices.push(idx);
      }
    }
    let mut targets = Vec::new();
    if !probe_indices.is_empty() {
      let Either::Right(pids) = select(
        self.stop.wait(),
        join_wave(
          probe_indices
            .iter()
            .map(|&idx| resolve_key_partition(&self.pool, &page.item_li[idx].key)),
          self.cfg.resolve_concurrency.max(1),
        ),
      )
      .await
      else {
        self.persist_state().await;
        return false;
      };
      for (idx, kpid) in probe_indices.into_iter().zip(pids) {
        if kpid == pid {
          targets.push(idx);
        }
      }
    }
    let (mut last_done, mut saw_defer, mut interrupted) = (None, false, false);
    for idx in targets {
      if self.stop.hit() {
        interrupted = true;
        break;
      }
      let key = &page.item_li[idx].key;
      if self.is_inflight_key(Some(pid), key) {
        if !saw_defer {
          last_done = Some(key.as_str().to_owned());
        }
        saw_defer = true;
        continue;
      }
      if self.budget.is_scan_exhausted() {
        if let Some(ref k) = last_done {
          self.advance_part_last_key(pid, k);
        }
        let part = self.partitions.entry(pid).or_default();
        (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
        self.end_exhausted_pass().await;
        return false;
      }
      match self.heal_key_with_pid(key, Some(pid), false).await {
        ItemOutcome::Done => {
          if !saw_defer {
            last_done = Some(key.as_str().to_owned());
          }
        }
        ItemOutcome::Defer(dpid) => {
          saw_defer = true;
          let eff = dpid.or(Some(pid));
          if !self.is_inflight_key(eff, key) && !self.enqueue_deferred(key.clone(), eff, 0, false) {
            if let Some(ref k) = last_done {
              self.advance_part_last_key(pid, k);
            }
            let part = self.partitions.entry(pid).or_default();
            (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
            self.end_exhausted_pass().await;
            return false;
          }
        }
        ItemOutcome::PausedBudget | ItemOutcome::BudgetExhausted => {
          if let Some(ref k) = last_done {
            self.advance_part_last_key(pid, k);
          }
          let part = self.partitions.entry(pid).or_default();
          (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
          self.end_exhausted_pass().await;
          return false;
        }
        ItemOutcome::Stopped => {
          interrupted = true;
          break;
        }
      }
    }
    if interrupted || self.stop.hit() {
      if let Some(ref k) = last_done {
        self.advance_part_last_key(pid, k);
      }
      let part = self.partitions.entry(pid).or_default();
      (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
      self.reset_scrub_batch();
      self.persist_state().await;
      return false;
    }
    let fg_now = saw_fg || self.io_pressure_bps() > 0;
    if hit_limit {
      let part = self.partitions.entry(pid).or_default();
      (part.last_key, part.degraded, part.dirty, self.state_dirty) =
        (Some(lim.to_owned()), saw_defer, true, true);
      self.reset_scrub_batch();
    } else {
      let next_cur = page
        .next_cursor
        .as_ref()
        .map(|c| c.as_str().to_owned())
        .or_else(|| {
          (!page.truncated && !saw_defer)
            .then(|| step.cursor_progress.as_ref().map(|c| c.as_str().to_owned()))
            .flatten()
        })
        .or(last_in_bounds)
        .filter(|k| k.as_str() <= lim);
      if let Some(ref k) = next_cur {
        self.advance_part_last_key(pid, k);
      }
      let part = self.partitions.entry(pid).or_default();
      (part.degraded, part.dirty, self.state_dirty) = (true, true, true);
      if saw_defer
        || !page.truncated
        || step.exhausted_budget
        || fg_now
        || self.budget.is_exhausted()
        || self.budget.is_scan_exhausted()
      {
        self.reset_scrub_batch();
      } else {
        self.grow_scrub_batch();
      }
    }
    if step.exhausted_budget
      || fg_now
      || self.budget.is_exhausted()
      || self.budget.is_scan_exhausted()
    {
      self.end_exhausted_pass().await;
      return false;
    }
    self.persist_state().await;
    true
  }

  pub(super) async fn run_scrub_step(&mut self) {
    if let Some(gstr) = self.global_cursor.as_ref().map(ListCursor::as_str)
      && let Some((pid, start)) =
        pick_catchup_partition(&self.partitions, gstr, &mut self.last_catchup_pid)
    {
      let gstr = gstr.to_owned();
      let _ = self
        .scrub_catchup_page(pid, start.map(ListCursor::new), &gstr)
        .await;
      return;
    }
    self.scrub_global_page().await;
  }
}
