//! Per-core shard lease state machine: coalesced acquire, drain, recovery, and wake signaling.

use core::{
  cell::{Cell, OnceCell, RefCell},
  time::Duration,
};
use std::{
  collections::{BTreeMap, BTreeSet},
  net::SocketAddr,
  rc::Rc,
};

use anydb_kv_shard::ShardErr;
use anydb_net::Shutdown;
use anydb_spi_cluster::{
  DriverErr::{self, Fenced, LeaseExpired, NotFound, StaleEpoch},
  LeaseGrant, LeaseSpi,
};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_ctrl::{DeadlineNs, KeyedCooldown};
use hio_exec::{Either, select, timeout, try_now_ns, try_spawn_local_in};
use hio_sync::{AbortSource, Notify, Semaphore};

use super::{
  AcqEpochRes, AcqWaiter, AcquireLeaseClient, CooldownReason, CtrlRx, DONE_BATCH_MAX, DoneRx,
  DoneTx, DrainInflight, LoopDoneMsg, RosterRefreshCtx, RosterRefreshState, acq_failure_cooldown,
  cooldown_acquire_err, recovery_retry_delay, retire_cooldown_delay, spawn_roster_refresh,
  topo_sync::{GrantOutbox, GrantReply, GrantSyncOp, validate_drain_redirect, wait_acq_topo_sync},
};
use crate::{
  error::Error,
  server::{
    bootstrap::ListenerHandle,
    engine_hub::{ShardRecoveryArgs, recover_shard_resources},
    kv_adapter::RemoteKvStore,
    node_kv::{AcquireErr, AcquireLeaseOpts, CoreLeaseCmd, KvNodeMesh, acquire_lease_bounded},
    node_kv_dispatch::{dispatch::NodeShardMgr, mailbox::OwnedSemPermit},
    sched::BACKGROUND_GROUP,
  },
};

const DEFAULT_ACQUIRE_BUDGET: Duration = Duration::from_millis(10_000);
const ON_DEMAND_ACQUIRE_BUDGET: Duration = Duration::from_millis(4_500);
const ACQ_STOPPED: &str = "shard acquire interrupted by shutdown";
const ACQ_FENCED: &str = "shard acquire fenced while completing";
const ACQ_SUPERSEDED: &str = "shard acquire superseded by drain or newer epoch";
const NOT_ROUTED: &str = "shard is drained, transferring or not routed locally";

pub(super) fn acq_unavailable(shard_id: u64, detail: &str) -> AcquireErr {
  let detail = String::from(detail);
  AcquireErr::Unavailable { shard_id, detail }
}

fn acq_fenced(shard_id: u64, detail: &str) -> AcquireErr {
  let detail = String::from(detail);
  AcquireErr::Fenced { shard_id, detail }
}

fn fail_fenced(reply: AcqWaiter, shard_id: u64, detail: &str) {
  let _ = reply.try_send(Err(acq_fenced(shard_id, detail)));
}

fn fail_invalid(reply: GrantReply, msg: String) {
  let _ = reply.try_send(Err(Error::Invalid(msg)));
}

pub(super) fn reply_acq_waiters(waiters: Vec<AcqWaiter>, res: &AcqEpochRes) {
  for tx in waiters {
    let _ = tx.try_send(res.clone());
  }
}

fn live_lease(mgr: &NodeShardMgr, grant: LeaseGrant) -> bool {
  let lease = mgr.lease(grant.shard);
  mgr.engine_live(grant.shard).is_ok() && lease.is_some_and(|l| l.epoch == grant.epoch)
}

/// Local lease at `grant.epoch` is held and marked draining for graceful handoff.
fn lease_draining(mgr: &NodeShardMgr, grant: LeaseGrant) -> bool {
  mgr
    .lease(grant.shard)
    .is_some_and(|lease| lease.epoch == grant.epoch)
    && matches!(mgr.engine_live(grant.shard), Err(ShardErr::Draining(_)))
}

pub(super) fn is_terminal_lease_err(err: &DriverErr) -> bool {
  matches!(err, Fenced | StaleEpoch { .. } | LeaseExpired | NotFound(_))
}

/// Active shard recovery task with abort control and same-epoch rerun signaling.
pub(super) struct RecoveryTask {
  pub(super) epoch: Epoch,
  pub(super) abort: AbortSource,
  pub(super) handle: ListenerHandle,
  pub(super) running: Rc<Cell<bool>>,
  pub(super) rerun: Rc<Cell<bool>>,
}

pub(super) struct LeaseLoopState<L> {
  pub(super) core_idx: usize,
  pub(super) spi_node: NodeId,
  pub(super) mesh: KvNodeMesh,
  pub(super) mgr: NodeShardMgr,
  pub(super) active_grant_li: BTreeMap<u64, LeaseGrant>,
  pub(super) lease_client: L,
  pub(super) renew_seed_li: Vec<SocketAddr>,
  pub(super) next_renew_at: Option<u64>,
  pub(super) lease_ttl_ms: u64,
  pub(super) renew_step: Duration,
  pub(super) ideal_remaining_ms: u64,
  pub(super) stop: Shutdown,
  pub(super) acq_sem: Rc<Semaphore>,
  pub(super) drain_sem: Rc<Semaphore>,
  pub(super) done_tx: DoneTx,
  pub(super) topo_sync_tx: Option<GrantOutbox>,
  pub(super) inflight_acq: BTreeMap<u64, Vec<AcqWaiter>>,
  pub(super) inflight_drain: BTreeMap<u64, DrainInflight>,
  pub(super) shard_gen: BTreeMap<u64, u64>,
  pub(super) kv_store_cell: Rc<OnceCell<RemoteKvStore>>,
  pub(super) kv_store_ready: Rc<Notify>,
  pub(super) recovery_tasks: BTreeMap<u64, RecoveryTask>,
  pub(super) recovery_retry_li: BTreeMap<u64, (u64, u32)>,
  pub(super) acq_cooldown: KeyedCooldown<u64, CooldownReason>,
  pub(super) roster_refresh: Rc<RefCell<RosterRefreshState>>,
  pub(super) pending_reopen: BTreeSet<u64>,
  pub(super) self_incarnation: Option<u64>,
}

impl<L: LeaseSpi + Clone + 'static> LeaseLoopState<L> {
  pub(super) fn bump_shard_gen(&mut self, shard: u64) -> u64 {
    let g = self.shard_gen.entry(shard).or_insert(0);
    *g = g.saturating_add(1);
    *g
  }

  /// Enforces a TTL-aware jittered cooldown after retiring a lease whose witness entry may remain live.
  pub(super) fn note_lease_retired(&mut self, shard: u64, grant: LeaseGrant, err: &DriverErr) {
    let lease_exp = self
      .mgr
      .lease(grant.shard)
      .filter(|l| l.epoch == grant.epoch)
      .map_or(grant.expire_ms.0, |l| l.expire_ms);
    let rem_ms = self
      .mgr
      .try_current_now_ms()
      .ok()
      .filter(|_| lease_exp > 0)
      .map_or(0, |now| lease_exp.saturating_sub(now));
    let delay = retire_cooldown_delay(self.lease_ttl_ms, rem_ms, shard, self.core_idx, err);
    if let Ok(now_ns) = try_now_ns() {
      let delay_ns = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
      self.acq_cooldown.insert(
        shard,
        DeadlineNs::at(now_ns.saturating_add(delay_ns)),
        1,
        CooldownReason::Retired,
      );
    }
  }

  fn record_acq_failure(&mut self, shard: u64, err: &AcquireErr) {
    let prev = self.acq_cooldown.attempts(&shard);
    let (delay, reason) = acq_failure_cooldown(self.lease_ttl_ms, shard, self.core_idx, prev, err);
    if let Ok(now_ns) = try_now_ns() {
      self.acq_cooldown.arm(shard, delay, reason, now_ns);
    }
  }

  pub(super) fn notify_commit_wake(&self) {
    self.mesh.notify_all_commit_wakes();
  }

  /// Anchor renewals to the earliest grant expiry so boot latency cannot consume the safe TTL.
  pub(super) fn compute_next_renew_at(&self, had_transient_err: bool) -> Option<u64> {
    // Drained grants are skipped so an in-flight revoke cannot pin the renew anchor.
    let earliest_exp = self
      .active_grant_li
      .iter()
      .filter(|&(shard, _)| !self.inflight_drain.contains_key(shard))
      .map(|(_, g)| {
        let lease = self.mgr.lease(g.shard).filter(|l| l.epoch == g.epoch);
        lease.map_or(g.expire_ms.0, |l| l.expire_ms)
      })
      .min()?;
    let delay = if let Ok(now_ms) = self.mgr.try_current_now_ms()
      && earliest_exp > 0
    {
      let rem_ms = earliest_exp.saturating_sub(now_ms);
      if had_transient_err {
        let cap_ms = (rem_ms / 2).max(10).min(rem_ms);
        self.renew_step.min(Duration::from_millis(250.min(cap_ms)))
      } else {
        Duration::from_millis(rem_ms.saturating_sub(self.ideal_remaining_ms)).min(self.renew_step)
      }
    } else if had_transient_err {
      self.renew_step.min(Duration::from_millis(250))
    } else {
      self.renew_step
    };
    let now_ns = try_now_ns().ok()?;
    let delay_ns = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
    Some(now_ns.saturating_add(delay_ns))
  }

  /// Schedules a single-flight background roster refresh without blocking lease renewals.
  pub(super) async fn refresh_rosters_if_topo_changed(&mut self) {
    if self.active_grant_li.is_empty() || self.stop.hit() {
      return;
    }
    let grant_li: Vec<(u64, LeaseGrant)> = self
      .active_grant_li
      .iter()
      .filter(|&(shard, _)| !self.inflight_drain.contains_key(shard))
      .map(|(&shard, &grant)| (shard, grant))
      .collect();
    if grant_li.is_empty() {
      return;
    }
    spawn_roster_refresh(RosterRefreshCtx {
      roster_refresh: &self.roster_refresh,
      grant_li,
      core_idx: self.core_idx,
      spi_node: self.spi_node,
      mesh: self.mesh.clone(),
      mgr: Rc::clone(&self.mgr),
      stop: self.stop.clone(),
    });
  }

  /// Retires a grant through seed sync, replying only once seeds observe the drain.
  pub(super) async fn retire_grant(&self, grant: LeaseGrant, reply: Option<GrantReply>) {
    if let Some(tx) = &self.topo_sync_tx {
      tx.queue(grant, GrantSyncOp::Remove, reply);
      return;
    }
    let topo = &self.mesh.topo;
    topo
      .remove_shard_grant_at_epoch(grant.shard, grant.owner, grant.epoch)
      .await;
    let _ = reply.map(|reply| reply.try_send(Ok(grant.epoch.0)));
  }

  /// Atomically redirects a drained shard grant onto a healthy successor owner.
  pub(super) async fn redirect_grant(
    &self,
    grant: LeaseGrant,
    target_owner: Option<u64>,
    reply: Option<GrantReply>,
  ) {
    if let Some(tx) = &self.topo_sync_tx {
      tx.queue(
        grant,
        GrantSyncOp::Redirect {
          target_owner: target_owner.unwrap_or(0),
        },
        reply,
      );
      return;
    }
    let target = target_owner.map(NodeId::new);
    let res = self
      .mesh
      .topo
      .redirect_shard_grant(grant.shard, grant.owner, grant.epoch, target)
      .await
      .map(|_| grant.epoch.0);
    let _ = reply.map(|tx| tx.try_send(res));
  }

  pub(super) fn spawn_shard_recovery(&mut self, shard_id: u64) {
    let Some(epoch) = self.active_grant_li.get(&shard_id).map(|g| g.epoch) else {
      self.abort_shard_recovery(shard_id);
      return;
    };
    if let Some(task) = self.recovery_tasks.get(&shard_id)
      && task.running.get()
      && task.epoch == epoch
    {
      // Same-epoch recovery is already in flight: request one more pass instead of aborting it.
      task.rerun.set(true);
      self.recovery_retry_li.remove(&shard_id);
      return;
    }
    self.abort_shard_recovery(shard_id);
    let (abort_src, core_idx) = (AbortSource::new(), self.core_idx);
    let running = Rc::new(Cell::new(true));
    let rerun = Rc::new(Cell::new(false));
    let task_running = Rc::clone(&running);
    let task_rerun = Rc::clone(&rerun);
    let task_abort = abort_src.token();
    let task_stop = self.stop.clone();
    let mgr = Rc::clone(&self.mgr);
    let kv_cell = Rc::clone(&self.kv_store_cell);
    let kv_ready = Rc::clone(&self.kv_store_ready);
    match try_spawn_local_in(BACKGROUND_GROUP, async move {
      // Clears the running flag even when the task is dropped mid-recovery.
      struct RecoveryRunningGuard(Rc<Cell<bool>>);
      impl Drop for RecoveryRunningGuard {
        fn drop(&mut self) {
          self.0.set(false);
        }
      }
      let _guard = RecoveryRunningGuard(task_running);
      loop {
        task_rerun.set(false);
        let args = ShardRecoveryArgs {
          shard_id,
          core_idx,
          mgr: Rc::clone(&mgr),
          kv_cell: Rc::clone(&kv_cell),
          kv_ready: Rc::clone(&kv_ready),
          stop: task_stop.clone(),
          abort: task_abort.clone(),
        };
        let _ = recover_shard_resources(args).await;
        if !task_rerun.get() || task_stop.hit() || task_abort.is_aborted() {
          break;
        }
      }
      Ok(())
    }) {
      Ok(handle) => {
        self.recovery_retry_li.remove(&shard_id);
        self.recovery_tasks.insert(
          shard_id,
          RecoveryTask {
            epoch,
            abort: abort_src,
            handle,
            running,
            rerun,
          },
        );
      }
      Err(err) => {
        // Keep the shard pending with exponential jitter so spawn failures do not thrash each tick.
        let prev = self
          .recovery_retry_li
          .get(&shard_id)
          .map_or(0, |&(_, attempts)| attempts);
        let attempts = prev.saturating_add(1);
        let delay = recovery_retry_delay(self.renew_step, shard_id, self.core_idx, attempts);
        let delay_ns = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
        let due_at = try_now_ns().unwrap_or_default().saturating_add(delay_ns);
        self.recovery_retry_li.insert(shard_id, (due_at, attempts));
        log::warn!("shard {shard_id} core {core_idx} failed to spawn recovery task: {err}");
      }
    }
  }

  /// Re-drives recovery tasks whose earlier spawn failed once their per-shard backoff elapses.
  pub(super) fn retry_shard_recovery(&mut self) {
    if self.recovery_retry_li.is_empty() {
      return;
    }
    let now_ns = try_now_ns().unwrap_or_default();
    let shard_li: Vec<u64> = self
      .recovery_retry_li
      .iter()
      .filter_map(|(&shard_id, &(due_at, _))| (now_ns >= due_at).then_some(shard_id))
      .collect();
    for shard_id in shard_li {
      if !self.active_grant_li.contains_key(&shard_id)
        || self.inflight_drain.contains_key(&shard_id)
      {
        self.recovery_retry_li.remove(&shard_id);
        continue;
      }
      self.spawn_shard_recovery(shard_id);
    }
  }

  pub(super) fn abort_shard_recovery(&mut self, shard: u64) {
    self.recovery_retry_li.remove(&shard);
    if let Some(task) = self.recovery_tasks.remove(&shard) {
      task.abort.abort();
    }
  }

  pub(super) async fn handle_done_msg(&mut self, msg: LoopDoneMsg) {
    match msg {
      LoopDoneMsg::Acq(shard, spawn, res) => {
        let Some(waiters) = self.inflight_acq.remove(&shard) else {
          return;
        };
        let cur = self.shard_gen.get(&shard).copied().unwrap_or(0);
        let (reply_res, acq_grant): (AcqEpochRes, Option<LeaseGrant>) = match res {
          Ok(grant) if cur == spawn && live_lease(&self.mgr, grant) => {
            let roster_err: Option<AcquireErr> = match self.mesh.topo.snapshot().await {
              Ok((_, snap)) => {
                self.seed_self_incarnation(&snap);
                let member_li = super::build_roster_members(self.spi_node, &snap);
                match super::install_shard_coverage_roster(
                  &self.mgr,
                  grant.shard,
                  grant.epoch,
                  member_li,
                )
                .await
                {
                  Ok(()) => None,
                  Err(err) => {
                    let detail = format!("shard {shard} coverage roster install failed: {err}");
                    log::warn!("core {} {detail}", self.core_idx);
                    Some(match err {
                      ShardErr::Fenced { .. }
                      | ShardErr::LeaseExpired(_)
                      | ShardErr::ShardNotHeld(_) => acq_fenced(shard, &detail),
                      _ => acq_unavailable(shard, &detail),
                    })
                  }
                }
              }
              Err(err) => {
                let detail = format!("shard {shard} acquire topology snapshot failed: {err}");
                log::warn!("core {} {detail}", self.core_idx);
                Some(acq_unavailable(shard, &detail))
              }
            };
            match roster_err {
              None => {
                self.acq_cooldown.remove(&shard);
                self.active_grant_li.insert(shard, grant);
                let (mesh, core, seed_li) = (&self.mesh, self.core_idx, &self.renew_seed_li);
                mesh.register_live_grant(core, grant, seed_li).await;
                if let Some(tx) = &self.topo_sync_tx {
                  tx.queue(grant, GrantSyncOp::Upsert, None);
                }
                self.next_renew_at = self.compute_next_renew_at(false);
                self.spawn_shard_recovery(shard);
                self.notify_commit_wake();
                (Ok(grant.epoch.0), Some(grant))
              }
              Some(err) => {
                // A grant without an installed coverage roster must never be published or renewed.
                self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
                self.mesh.remove_shard_owner(shard).await;
                self.record_acq_failure(shard, &err);
                (Err(err), None)
              }
            }
          }
          Ok(_) => {
            self.mesh.remove_shard_owner(shard).await;
            (Err(acq_fenced(shard, ACQ_SUPERSEDED)), None)
          }
          Err(err) => {
            if cur == spawn {
              self.record_acq_failure(shard, &err);
            }
            (Err(err), None)
          }
        };
        match reply_res {
          Ok(epoch) => {
            // Seed-synced acquires answer only once seeds observe the grant, without stalling the loop.
            if let Some(grant) = acq_grant.filter(|_| !self.renew_seed_li.is_empty()) {
              let (mesh, stop) = (self.mesh.clone(), self.stop.clone());
              let waiters_slot = Rc::new(RefCell::new(Some(waiters)));
              let waiters_task = Rc::clone(&waiters_slot);
              let spawned = try_spawn_local_in(BACKGROUND_GROUP, async move {
                wait_acq_topo_sync(&mesh, grant, &stop).await;
                if let Some(waiters) = waiters_task.borrow_mut().take() {
                  reply_acq_waiters(waiters, &Ok(epoch));
                }
                Ok::<(), Error>(())
              });
              if let Err(err) = spawned {
                log::warn!(
                  "shard {shard} core {} failed to spawn acquire topo sync reply: {err}",
                  self.core_idx
                );
                if let Some(waiters) = waiters_slot.borrow_mut().take() {
                  reply_acq_waiters(waiters, &Ok(epoch));
                }
              }
            } else {
              reply_acq_waiters(waiters, &Ok(epoch));
            }
          }
          Err(err) => reply_acq_waiters(waiters, &Err(err)),
        }
      }
      LoopDoneMsg::Drain(shard, spawn, res) => {
        let Some((epoch, redirect, reply)) = self.inflight_drain.remove(&shard) else {
          return;
        };
        let reopen = self.pending_reopen.remove(&shard);
        let cur = self.shard_gen.get(&shard).copied().unwrap_or(0);
        let held = self.active_grant_li.get(&shard).copied();
        let Some(grant) = held.filter(|g| cur == spawn && g.epoch == epoch) else {
          let msg = format!("shard {shard} drain epoch {} superseded", epoch.0);
          fail_invalid(reply, msg);
          self.next_renew_at = self.compute_next_renew_at(false);
          return;
        };
        if let Err(err) = res
          && !is_terminal_lease_err(&err)
        {
          if reopen {
            // A transient revoke failure keeps the grant so the next renewal or request retries.
            log::debug!(
              "shard {shard} core {} fenced reopen revoke failed: {err}",
              self.core_idx
            );
          } else {
            let lease = self.mgr.lease(grant.shard);
            let draining = lease_draining(&self.mgr, grant);
            if lease.is_none_or(|l| l.epoch != epoch) || draining {
              // The lease moved behind the failed revoke, so the stale grant is not renewed.
              self.bump_shard_gen(shard);
              self.note_lease_retired(shard, grant, &err);
              self.active_grant_li.remove(&shard);
              if draining {
                // Retire the local grant instead of draining again inside the renew loop.
                self.retire_grant(grant, None).await;
              }
              self.mesh.remove_shard_owner(shard).await;
              self.notify_commit_wake();
            }
          }
          let msg = format!("shard `{shard}` revoke failed: {err}");
          let _ = reply.try_send(Err(Error::Server(msg)));
        } else {
          self.bump_shard_gen(shard);
          self.acq_cooldown.remove(&shard);
          self.active_grant_li.remove(&shard);
          self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
          self.mesh.mark_shard_drained(shard, grant.epoch.0).await;
          match redirect {
            Some(target_owner) => {
              self.redirect_grant(grant, target_owner, Some(reply)).await;
            }
            None => {
              self.retire_grant(grant, Some(reply)).await;
            }
          }
          if reopen {
            // A revoked grant is the only fence that lets the engine replay at `epoch + 1`.
            self.start_reopen_acquire(shard).await;
          }
          self.notify_commit_wake();
        }
        self.next_renew_at = self.compute_next_renew_at(false);
      }
    }
  }

  /// Starts an asynchronous revoke so a slow witness cannot stall the lease loop.
  pub(super) async fn start_drain(
    &mut self,
    shard: u64,
    expected_owner: u64,
    expected_epoch: u64,
    redirect: Option<Option<u64>>,
    reply: GrantReply,
  ) {
    let (core, node_id) = (self.core_idx, self.spi_node.0);
    if expected_owner == 0 || expected_epoch == 0 {
      let msg =
        format!("shard {shard} drain needs non-zero owner {expected_owner} epoch {expected_epoch}");
      return fail_invalid(reply, msg);
    }
    if expected_owner != node_id {
      let msg =
        format!("shard {shard} drain owner mismatch: expected {expected_owner}, local {node_id}");
      return fail_invalid(reply, msg);
    }
    let Some(&grant) = self.active_grant_li.get(&shard) else {
      return fail_invalid(reply, format!("shard {shard} not held on core {core}"));
    };
    if expected_epoch != grant.epoch.0 {
      let msg = format!(
        "shard {shard} stale drain epoch: expected {expected_epoch}, current {}",
        grant.epoch.0
      );
      return fail_invalid(reply, msg);
    }
    if self.inflight_drain.contains_key(&shard) {
      let msg = format!("shard {shard} drain already in progress on core {core}");
      return fail_invalid(reply, msg);
    }
    if let Some(explicit_target) = redirect {
      if let Err(err) = validate_drain_redirect(
        &self.mesh,
        &self.stop,
        shard,
        expected_owner,
        explicit_target,
      )
      .await
      {
        let _ = reply.try_send(Err(err));
        return;
      }
      let Some(&rechecked) = self.active_grant_li.get(&shard) else {
        return fail_invalid(reply, format!("shard {shard} not held on core {core}"));
      };
      if expected_epoch != rechecked.epoch.0 {
        let msg = format!(
          "shard {shard} stale drain epoch: expected {expected_epoch}, current {}",
          rechecked.epoch.0
        );
        return fail_invalid(reply, msg);
      }
      if self.inflight_drain.contains_key(&shard) {
        let msg = format!("shard {shard} drain already in progress on core {core}");
        return fail_invalid(reply, msg);
      }
    }
    self.abort_shard_recovery(shard);
    // The validated grant is the frozen identity; a later epoch cannot be revoked through it.
    let spawn = self.bump_shard_gen(shard);
    self
      .inflight_drain
      .insert(shard, (grant.epoch, redirect, reply));
    let (mut t_client, t_stop) = (self.lease_client.clone(), self.stop.clone());
    let (t_sem, t_done_tx) = (Rc::clone(&self.drain_sem), self.done_tx.clone());
    if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
      let stopped = || DriverErr::Internal(Box::from("shard drain interrupted by shutdown"));
      let res = match select(t_stop.wait(), t_sem.acquire(1)).await {
        Either::Right(Ok(permit)) => {
          let _permit = OwnedSemPermit::from_permit(&t_sem, permit);
          match select(t_stop.wait(), t_client.revoke(grant)).await {
            Either::Left(()) => Err(stopped()),
            Either::Right(res) => res,
          }
        }
        _ => Err(stopped()),
      };
      let _ = t_done_tx.send(LoopDoneMsg::Drain(shard, spawn, res)).await;
    }) && let Some((_, _, reply)) = self.inflight_drain.remove(&shard)
    {
      let msg = format!("failed to spawn shard drain task: {err}");
      let _ = reply.try_send(Err(Error::Server(msg)));
    }
  }

  pub(super) async fn exec_ctrl_cmd(&mut self, cmd: CoreLeaseCmd) {
    match cmd {
      CoreLeaseCmd::Drain {
        shard_id,
        expected_owner,
        expected_epoch,
        redirect,
        reply,
      } => {
        self
          .start_drain(shard_id, expected_owner, expected_epoch, redirect, reply)
          .await;
        self.next_renew_at = self.compute_next_renew_at(false);
      }
      CoreLeaseCmd::Acquire { shard_id, reply } => {
        self.start_acquire(shard_id, reply, false).await;
      }
      CoreLeaseCmd::AcquireOnDemand { shard_id, reply } => {
        self.start_acquire(shard_id, reply, true).await;
      }
      CoreLeaseCmd::ReopenFenced { shard_id } => {
        self.request_fenced_reopen(shard_id).await;
      }
    }
  }

  /// Starts an asynchronous acquire unless routing or a drain fences the shard.
  pub(super) async fn start_acquire(&mut self, shard: u64, reply: AcqWaiter, on_demand: bool) {
    if self.inflight_drain.contains_key(&shard) {
      return fail_fenced(reply, shard, "shard drain in progress");
    }
    // A routing miss can queue behind a drain even if its earlier mesh lookup succeeded.
    if on_demand && !self.mesh.may_acquire_on_demand(shard, self.spi_node).await {
      return fail_fenced(reply, shard, NOT_ROUTED);
    }
    let sid = ShardId::new(shard);
    let cur = self.active_grant_li.get(&shard).copied();
    if let Some(cur) = cur.filter(|&c| live_lease(&self.mgr, c)) {
      // Explicit same-shard re-entry re-drives deferred recovery while remaining idempotent.
      if !on_demand {
        self.spawn_shard_recovery(shard);
      }
      let _ = reply.try_send(Ok(cur.epoch.0));
      return;
    }
    if let Some(waiters) = self.inflight_acq.get_mut(&shard) {
      return waiters.push(reply);
    }
    if let Ok(now_ns) = try_now_ns()
      && let Some(cd) = self.acq_cooldown.active(&shard, now_ns)
    {
      let rem_ms = u128::from(cd.remaining_ms(now_ns));
      let _ = reply.try_send(Err(cooldown_acquire_err(
        shard,
        *cd.meta(),
        rem_ms,
        on_demand,
      )));
      return;
    }
    if let Some(&stale) = self.active_grant_li.get(&shard) {
      // Retire the old announcement first; a later grant supersedes the queued removal.
      self.active_grant_li.remove(&shard);
      self.retire_grant(stale, None).await;
      self.mesh.remove_shard_owner(shard).await;
      self.notify_commit_wake();
    }
    let spawn = self.bump_shard_gen(shard);
    self.inflight_acq.insert(shard, vec![reply]);
    let (t_client, t_mesh) = (self.lease_client.clone(), self.mesh.clone());
    let (t_mgr, t_stop) = (Rc::clone(&self.mgr), self.stop.clone());
    let (t_sem, t_done_tx) = (Rc::clone(&self.acq_sem), self.done_tx.clone());
    let (core_idx, spi_node) = (self.core_idx, self.spi_node);
    if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
      let lease_active_seen = Rc::new(Cell::new(false));
      let mut wrapped_client = AcquireLeaseClient {
        inner: t_client,
        lease_active_seen: Rc::clone(&lease_active_seen),
      };
      let res = match select(t_stop.wait(), t_sem.acquire(1)).await {
        Either::Right(Ok(permit)) => {
          let _permit = OwnedSemPermit::from_permit(&t_sem, permit);
          let acq_t0_ns = try_now_ns().unwrap_or_default();
          let opts = AcquireLeaseOpts {
            shard: sid,
            self_node: spi_node,
            budget: if on_demand {
              ON_DEMAND_ACQUIRE_BUDGET
            } else {
              DEFAULT_ACQUIRE_BUDGET
            },
            retry_quorum: !on_demand,
          };
          let seen_flag = Rc::clone(&lease_active_seen);
          let owner = |s| {
            let suppress_spin = seen_flag.get();
            let mesh = t_mesh.clone();
            async move {
              if suppress_spin {
                return Ok(None);
              }
              mesh.topo.shard_owner(s).await
            }
          };
          let acq = acquire_lease_bounded(&mut wrapped_client, opts, &t_stop, owner).await;
          let acq_ms = try_now_ns().unwrap_or(acq_t0_ns).saturating_sub(acq_t0_ns) / 1_000_000;
          if acq_ms > 500 {
            let ok = acq.is_ok();
            log::info!(
              "shard acquire slow: shard={shard} core={core_idx} elapsed_ms={acq_ms} ok={ok}"
            );
          }
          match acq {
            Ok(grant) if t_stop.hit() => {
              t_mgr.remove_held_if_revoked(sid, grant.epoch);
              let _ = timeout(Duration::from_millis(500), wrapped_client.revoke(grant)).await;
              Err(acq_unavailable(shard, ACQ_STOPPED))
            }
            Ok(grant) if !live_lease(&t_mgr, grant) => {
              t_mesh.remove_shard_owner(shard).await;
              Err(acq_fenced(shard, ACQ_FENCED))
            }
            res => res,
          }
        }
        _ => Err(acq_unavailable(
          shard,
          "shard acquire interrupted before permit",
        )),
      };
      let _ = t_done_tx.send(LoopDoneMsg::Acq(shard, spawn, res)).await;
    }) && let Some(waiters) = self.inflight_acq.remove(&shard)
    {
      let msg = format!("failed to spawn shard acquire task: {err}");
      let err = acq_unavailable(shard, &msg);
      self.record_acq_failure(shard, &err);
      reply_acq_waiters(waiters, &Err(err));
    }
  }

  pub(super) async fn drain_msgs(&mut self, ctrl_rx: &CtrlRx, done_rx: &DoneRx, ctrl_max: usize) {
    for _ in 0..DONE_BATCH_MAX {
      let Ok(msg) = done_rx.try_recv() else { break };
      self.handle_done_msg(msg).await;
    }
    for _ in 0..ctrl_max {
      let Ok(cmd) = ctrl_rx.try_recv() else { break };
      self.exec_ctrl_cmd(cmd).await;
    }
  }
}
