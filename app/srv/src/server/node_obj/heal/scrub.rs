//! Incremental cursor and global scrub step execution for `LoopState` (`GV1_47`).

use core::cmp::Reverse;
use std::time::Instant;

use anydb_obj_heal::HealDeduplicator;
use anydb_spi_obj::{ListCursor, ListPageReq, ObjStore, ObjStreamStore};
use hio_exec::{Either, join_wave, select, yield_now};
use log::warn;

use super::state::{
  ItemOutcome, PartitionId, RESOLVE_CONCURRENCY, SCRUB_STATE_PREFIX, pick_catchup_partition,
  resolve_key_partition,
};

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
    self.global_cursor = None;
    self.global_dirty = true;
    for (&pid, part) in &mut self.partitions {
      if part.last_key.is_some() {
        part.last_key = None;
        part.dirty = true;
      }
      if part.inflight.is_none() && !self.deferred.iter().any(|d| d.1 == Some(pid)) && part.degraded
      {
        part.degraded = false;
        part.dirty = true;
      }
    }
    (self.scrub_dedup, self.signal_dedup) =
      (HealDeduplicator::new(cap), HealDeduplicator::new(cap));
    self.scrub_active = false;
    self.scrub_prefer_next = false;
    self.in_backoff = false;
    self.next_scrub_at = Instant::now() + self.cfg.scrub_interval;
    self.reset_scrub_batch();
    self.state_dirty = true;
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
    (self.scrub_active, self.in_backoff, self.next_scrub_at) =
      (false, true, Instant::now() + self.cfg.scrub_interval);
    self.reset_scrub_batch();
  }

  /// Resets adaptive batches and persists progress after a pass exhausts its budget.
  pub(super) async fn end_exhausted_pass(&mut self) {
    self.reset_scrub_batch();
    self.reset_drain_batch();
    self.persist_state().await;
    self.budget.reset_pass();
    yield_now().await;
  }

  /// Ends the current pass once any rebuild, scan, object, or time budget runs low.
  pub(super) async fn ensure_scrub_budget(&mut self) {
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
    }
  }

  /// Persists scrub state only when the current step actually advanced state.
  async fn persist_if_progress(&mut self, progressed: bool) {
    if progressed && self.state_dirty {
      self.persist_state().await;
    }
  }

  async fn scrub_global_page(&mut self) {
    let limit = self.scrub_page_limit.max(1);
    let req = ListPageReq {
      prefix: "".into(),
      start_after: self.global_cursor.clone(),
      limit,
    };
    let page = match select(self.stop.wait(), self.pool.list_page_ec(&req)).await {
      Either::Left(()) => return,
      Either::Right(Err(err)) => {
        warn!("ec scrub list_page failed: {err}");
        self.backoff_scrub();
        return;
      }
      Either::Right(Ok(p)) => p,
    };
    if page.item_li.is_empty() {
      self.finish_scrub_round();
      self.persist_if_progress(true).await;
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
          RESOLVE_CONCURRENCY,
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
    if !interrupted && !self.stop.hit() && cidx == len && !page.truncated {
      self.finish_scrub_round();
      progressed = true;
    } else if !interrupted && !self.stop.hit() && page.truncated && !saw_defer {
      self.grow_scrub_batch();
    } else {
      self.reset_scrub_batch();
    }
    self.persist_if_progress(progressed).await;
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
