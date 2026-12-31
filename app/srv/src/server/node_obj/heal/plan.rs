//! Per-plan heal execution, immediate stale-stage cleanup, and durable pending orphan GC replay.

use core::{cell::Cell, time::Duration};
use std::{rc::Rc, time::Instant};

use anydb_obj_heal::{
  BitrotHealer, ChunkHealSpec, HealErr, ObjHealCursor, ObjHealReq, purge_obj_stage,
  sweep_stale_stage,
};
use anydb_obj_pool::{EcObjHealPlan, PoolErr};
use anydb_spi_obj::{ObjKey, ObjStore, ObjStreamStore};
use anydb_spi_type::{PoolId, SetId};
use hio_exec::{Either, select};
use log::warn;

use super::{
  scrub::{STAGE_SWEEP_BATCH_PER_DRIVE, logical_key_from_shard_key},
  state::{
    ItemOutcome, MAX_PENDING_ORPHANS_PER_PART, PartitionId, PendingOrphanGc, SCRUB_STATE_PREFIX,
    apply_persisted_part_snapshot, apply_persisted_snapshot, clear_inflight_obj, read_part_state,
    read_scrub_state, record_partition_drives, resolve_key_partition, retry_backoff,
    upsert_inflight_obj, upsert_pending_orphan,
  },
};

impl<B, M> super::LoopState<B, M>
where
  B: ObjStore + ObjStreamStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
{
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

  fn record_pending_orphan(&mut self, pid: PartitionId, key: &ObjKey, plan: &EcObjHealPlan<B>) {
    let chunk_cnt = u32::try_from(plan.chunks.len()).unwrap_or(u32::MAX);
    let retry_at = Instant::now() + retry_backoff(0);
    let part = self.partitions.entry(pid).or_default();
    if upsert_pending_orphan(
      part,
      key,
      (plan.pool_id.0, plan.set_id.0, plan.version, chunk_cnt),
      retry_at,
    ) {
      self.state_dirty = true;
    } else {
      warn!(
        "pending orphan GC table full for partition {pid:?}; dropping `{}` v{}",
        key.as_str(),
        plan.version
      );
    }
  }

  pub(super) fn has_due_pending_orphans(&self, now: Instant) -> bool {
    self
      .partitions
      .values()
      .any(|p| p.pending_orphans.iter().any(|o| o.retry_at <= now))
  }

  pub(super) async fn purge_plan_stage(&self, plan: &EcObjHealPlan<B>) {
    let offline_mask: Vec<bool> = plan.drive_healthy_li.iter().map(|&h| !h).collect();
    for chunk in &plan.chunks {
      let Some(key0) = chunk.shard_key_li.first() else {
        continue;
      };
      if let Err(err) = purge_obj_stage(&plan.drive_li, &offline_mask, plan.version, key0).await {
        warn!(
          "purge stage `{}` v{} failed: {err}",
          key0.as_str(),
          plan.version
        );
      }
    }
  }

  pub(super) async fn purge_stale_inflight_stage(
    &mut self,
    pid: PartitionId,
    key: &ObjKey,
    old_gen: u64,
  ) {
    let drives = self
      .partitions
      .get(&pid)
      .map(|p| p.drive_li.clone())
      .unwrap_or_default();
    if !drives.is_empty() {
      let prefix = format!("sys/heal/stage/{old_gen:016x}/obj/");
      let target = key.as_str();
      let mut cursor = None;
      loop {
        let res = sweep_stale_stage(
          &drives,
          &prefix,
          cursor,
          STAGE_SWEEP_BATCH_PER_DRIVE,
          |_gen, key0| {
            let matches_key = logical_key_from_shard_key(key0) == Some(target);
            async move { Ok(!matches_key) }
          },
        )
        .await;
        match res {
          Ok((_, Some(next))) => cursor = Some(next),
          Ok((_, None)) => break,
          Err(err) => {
            warn!("stale inflight stage purge `{target}` gen={old_gen} failed: {err}");
            break;
          }
        }
      }
    }
    if let Some(part) = self.partitions.get_mut(&pid)
      && part
        .inflight
        .as_ref()
        .is_some_and(|i| i.key == *key && i.generation == old_gen)
    {
      part.inflight = None;
      part.dirty = true;
      self.state_dirty = true;
    }
  }

  pub(super) async fn drain_pending_orphans(&mut self) {
    let (now, limit) = (Instant::now(), self.drain_page_limit.max(1));
    let mut pids: Vec<PartitionId> = self.partitions.keys().copied().collect();
    pids.sort_unstable();
    let mut due: Vec<(PartitionId, PendingOrphanGc)> = Vec::new();
    for pid in pids {
      if due.len() >= limit {
        break;
      }
      let Some(part) = self.partitions.get_mut(&pid) else {
        continue;
      };
      let mut kept = Vec::with_capacity(part.pending_orphans.len());
      for item in part.pending_orphans.drain(..) {
        if item.retry_at <= now && due.len() < limit {
          due.push((pid, item));
        } else {
          kept.push(item);
        }
      }
      part.pending_orphans = kept;
    }
    if due.is_empty() {
      return;
    }
    let mut iter = due.into_iter();
    while let Some((pid, mut item)) = iter.next() {
      if self.stop.hit() {
        self
          .partitions
          .entry(pid)
          .or_default()
          .pending_orphans
          .push(item);
        for (rpid, ritem) in iter {
          self
            .partitions
            .entry(rpid)
            .or_default()
            .pending_orphans
            .push(ritem);
        }
        break;
      }
      let live_fut = self.pool.is_extent_live(
        &item.key,
        PoolId(item.pool_id),
        SetId(item.set_id),
        item.version,
      );
      match select(self.stop.wait(), live_fut).await {
        Either::Left(()) => {
          self
            .partitions
            .entry(pid)
            .or_default()
            .pending_orphans
            .push(item);
          for (rpid, ritem) in iter {
            self
              .partitions
              .entry(rpid)
              .or_default()
              .pending_orphans
              .push(ritem);
          }
          break;
        }
        Either::Right(Ok(true)) => {
          let part = self.partitions.entry(pid).or_default();
          part.dirty = true;
          self.state_dirty = true;
        }
        Either::Right(Ok(false)) => {
          let enq_fut = self.pool.enqueue_orphan_shards(
            &item.key,
            PoolId(item.pool_id),
            SetId(item.set_id),
            item.version,
            item.chunk_cnt,
          );
          match select(self.stop.wait(), enq_fut).await {
            Either::Left(()) => {
              self
                .partitions
                .entry(pid)
                .or_default()
                .pending_orphans
                .push(item);
              for (rpid, ritem) in iter {
                self
                  .partitions
                  .entry(rpid)
                  .or_default()
                  .pending_orphans
                  .push(ritem);
              }
              break;
            }
            Either::Right(Ok(())) => {
              self
                .purge_stale_inflight_stage(pid, &item.key, item.version)
                .await;
              let part = self.partitions.entry(pid).or_default();
              part.dirty = true;
              self.state_dirty = true;
            }
            Either::Right(Err(err)) => {
              warn!(
                "drain orphan GC enqueue `{}` v{} failed: {err}",
                item.key.as_str(),
                item.version
              );
              item.attempts = item.attempts.saturating_add(1);
              item.retry_at = Instant::now() + retry_backoff(item.attempts);
              self
                .partitions
                .entry(pid)
                .or_default()
                .pending_orphans
                .push(item);
            }
          }
        }
        Either::Right(Err(err)) => {
          warn!(
            "drain orphan GC live check `{}` v{} failed: {err}",
            item.key.as_str(),
            item.version
          );
          item.attempts = item.attempts.saturating_add(1);
          item.retry_at = Instant::now() + retry_backoff(item.attempts);
          self
            .partitions
            .entry(pid)
            .or_default()
            .pending_orphans
            .push(item);
        }
      }
    }
    if self.state_dirty {
      self.persist_state().await;
    }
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
    if self
      .partitions
      .get(&pid)
      .is_some_and(|p| p.pending_orphans.len() >= MAX_PENDING_ORPHANS_PER_PART)
    {
      return ItemOutcome::Defer(Some(pid));
    }
    if let Some(old_gen) = self
      .partitions
      .get(&pid)
      .and_then(|p| p.inflight.as_ref())
      .filter(|i| i.key == *key && i.generation != plan.version)
      .map(|i| i.generation)
    {
      self.purge_stale_inflight_stage(pid, key, old_gen).await;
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
      Either::Right(Some(false)) => {
        self.purge_plan_stage(plan).await;
        return self.finish_stale_obj(key, pid);
      }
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
      match self.reconcile_extent_live(key, plan, true).await {
        Some(false) => {
          self.purge_plan_stage(plan).await;
          clear_inflight_obj(&mut self.partitions, &mut self.state_dirty, key, pid);
        }
        Some(true) => {}
        None => self.record_pending_orphan(pid, key, plan),
      }
      return ItemOutcome::Stopped;
    };
    let need_post = stale_aborted.get()
      || !matches!(&res, Ok(r) if r.stats.rebuilt_shard == 0 && r.stats.bytes_rebuilt == 0);
    if need_post {
      match self.reconcile_extent_live(key, plan, true).await {
        Some(false) => {
          self.purge_plan_stage(plan).await;
          return self.finish_stale_obj(key, pid);
        }
        Some(true) if !stale_aborted.get() => {}
        Some(true) => return ItemOutcome::Defer(Some(pid)),
        None => {
          self.record_pending_orphan(pid, key, plan);
          self.persist_state().await;
          return ItemOutcome::Defer(Some(pid));
        }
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
        self.purge_plan_stage(plan).await;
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
        Either::Right(Ok(None)) => {
          let stale_inflight = match known_pid {
            Some(pid) => self
              .partitions
              .get(&pid)
              .and_then(|p| p.inflight.as_ref())
              .filter(|i| i.key == *key)
              .map(|i| (pid, i.generation)),
            None => self.partitions.iter().find_map(|(&pid, p)| {
              p.inflight
                .as_ref()
                .filter(|i| i.key == *key)
                .map(|i| (pid, i.generation))
            }),
          };
          if let Some((pid, old_gen)) = stale_inflight {
            self.purge_stale_inflight_stage(pid, key, old_gen).await;
          }
          return ItemOutcome::Done;
        }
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
}
