//! Single-consumer consensus event pump, deadline-bounded wait loop, and ticket wakeup.

use core::{
  cell::RefCell,
  future::poll_fn,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_cluster_consensus::{
  hio_sync::MutexGuard,
  lease_sm::{LeaseCmd, decode_cmd, encode_cmd, not_found},
};
use anydb_spi_cache::BlockCache;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, DropReason, LeaseGrant,
  ValueKey as SpiValueKey,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_exec::{Deadline, Either, select, sleep, timeout_at, try_now_ns};

use super::{ShardLeaseClient, TicketMap, TicketOutcome, TicketSlot, map_shard_err};

const POLL_STEP: Duration = Duration::from_millis(4);

struct TicketGuard<'a> {
  tickets: &'a RefCell<TicketMap>,
  key: SpiValueKey,
}

impl Drop for TicketGuard<'_> {
  fn drop(&mut self) {
    self.tickets.borrow_mut().remove(&self.key);
  }
}

struct TicketWakerClearGuard<'a> {
  tickets: &'a RefCell<TicketMap>,
  key: SpiValueKey,
}

impl Drop for TicketWakerClearGuard<'_> {
  fn drop(&mut self) {
    if let Some(slot) = self.tickets.borrow_mut().get_mut(&self.key) {
      let _ = slot.waker.take();
    }
  }
}

struct PumpGuard<'a, O, D, C, W> {
  client: &'a ShardLeaseClient<O, D, C, W>,
}

impl<O, D, C, W> Drop for PumpGuard<'_, O, D, C, W> {
  fn drop(&mut self) {
    self.client.pump_active.set(false);
    self.client.wake_all_tickets();
  }
}

impl<O, D, C, W> ShardLeaseClient<O, D, C, W> {
  pub(super) fn wake_all_tickets(&self) {
    let waker_li: Vec<Waker> = self
      .tickets
      .borrow_mut()
      .values_mut()
      .filter_map(|slot| slot.waker.take())
      .collect();
    for w in waker_li {
      w.wake();
    }
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, W: ConsensusDriver>
  ShardLeaseClient<O, D, C, W>
{
  pub(super) fn deadline_ns(&self) -> DriverResult<u64> {
    let now_ns = try_now_ns()
      .map_err(|_| DriverErr::Internal("active hio executor clock required".into()))?;
    let dur_ns = u64::try_from(self.quorum_timeout.as_nanos()).unwrap_or(u64::MAX);
    Ok(now_ns.saturating_add(dur_ns))
  }

  pub(super) async fn lock_consensus_at(&self, dl_ns: u64) -> DriverResult<MutexGuard<'_, W>> {
    timeout_at(Deadline::Ns(dl_ns), self.consensus.lock())
      .await
      .map_err(|_| DriverErr::NoQuorum)
  }

  /// Single-consumer event drain that updates the local state machine, syncs [`ShardMgr`],
  /// and delivers per-ticket outcomes to waiting callers via async wakers.
  pub(super) fn drain_and_dispatch(&self, consensus: &mut W) -> DriverResult<()> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      self.wake_all_tickets();
      return Err(err);
    }
    let event_li = consensus.drain_events();
    if event_li.is_empty() {
      return Ok(());
    }
    let local_now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    let mut synced_shard_li: Vec<ShardId> = Vec::new();
    let mut sync_all_held = false;
    let mut to_wake_li: Vec<Waker> = Vec::new();

    {
      let mut sm = self.sm.borrow_mut();
      let mut tickets = self.tickets.borrow_mut();
      for ev in event_li {
        match ev {
          ConsensusEvent::Snapshot {
            through,
            state_byte,
          } => {
            if let Err(err) = sm.apply_snapshot(through, &state_byte, local_now_ms) {
              *self.corrupt_err.borrow_mut() = Some(err.clone());
              drop(tickets);
              drop(sm);
              self.wake_all_tickets();
              return Err(err);
            }
            sync_all_held = true;
          }
          ConsensusEvent::ConfigChanged { slot } => {
            if let Err(err) = sm.apply_config_slot(slot) {
              *self.corrupt_err.borrow_mut() = Some(err.clone());
              drop(tickets);
              drop(sm);
              self.wake_all_tickets();
              return Err(err);
            }
          }
          ConsensusEvent::Commit(entry) => {
            let cmd = match decode_cmd(&entry.payload) {
              Ok(c) => c,
              Err(err) => {
                *self.corrupt_err.borrow_mut() = Some(err.clone());
                drop(tickets);
                drop(sm);
                self.wake_all_tickets();
                return Err(err);
              }
            };
            let shard_id = match cmd {
              LeaseCmd::BeginHandoff { shard, .. }
              | LeaseCmd::Publish { shard, .. }
              | LeaseCmd::Renew { shard, .. }
              | LeaseCmd::Revoke { shard, .. } => Some(ShardId(shard)),
              LeaseCmd::Barrier => None,
            };
            let biz_res = match sm.apply_cmd(entry.slot, cmd, local_now_ms) {
              Ok(r) => r,
              Err(err) => {
                *self.corrupt_err.borrow_mut() = Some(err.clone());
                drop(tickets);
                drop(sm);
                self.wake_all_tickets();
                return Err(err);
              }
            };
            if let Some(sid) = shard_id
              && !synced_shard_li.contains(&sid)
            {
              synced_shard_li.push(sid);
            }
            if let Some(slot) = tickets.get_mut(&entry.key) {
              slot.outcome = Some(Ok(biz_res));
              if let Some(w) = slot.waker.take() {
                to_wake_li.push(w);
              }
            }
          }
          ConsensusEvent::ProposalDropped { key, reason, .. } => {
            if let Some(slot) = tickets.get_mut(&key) {
              slot.outcome = Some(Err(reason));
              if let Some(w) = slot.waker.take() {
                to_wake_li.push(w);
              }
            }
          }
        }
      }
    }

    if sync_all_held {
      let held_id_li: Vec<ShardId> = self.mgr.held_map.borrow().keys().copied().collect();
      for sid in held_id_li {
        self.sync_mgr_with_view(sid, self.view_for_client(sid));
      }
    } else if !synced_shard_li.is_empty() {
      for sid in synced_shard_li {
        self.sync_mgr_with_view(sid, self.view_for_client(sid));
      }
    }

    for w in to_wake_li {
      w.wake();
    }
    Ok(())
  }

  fn register_ticket(&self, key: SpiValueKey) -> TicketGuard<'_> {
    self.tickets.borrow_mut().insert(
      key,
      TicketSlot {
        outcome: None,
        waker: None,
      },
    );
    TicketGuard {
      tickets: &self.tickets,
      key,
    }
  }

  fn take_ticket_outcome(&self, key: SpiValueKey) -> DriverResult<Option<TicketOutcome>> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    Ok(
      self
        .tickets
        .borrow_mut()
        .get_mut(&key)
        .and_then(|slot| slot.outcome.take()),
    )
  }

  async fn run_pump_until(
    &self,
    key: SpiValueKey,
    dl_ns: u64,
  ) -> DriverResult<Option<TicketOutcome>> {
    self.pump_active.set(true);
    let _pump_guard = PumpGuard { client: self };
    loop {
      {
        let mut guard = match self.lock_consensus_at(dl_ns).await {
          Ok(g) => g,
          Err(DriverErr::NoQuorum) => return Ok(None),
          Err(err) => return Err(err),
        };
        self.drain_and_dispatch(&mut *guard)?;
      }
      if let Some(outcome) = self.take_ticket_outcome(key)? {
        return Ok(Some(outcome));
      }
      let now_ns = try_now_ns()
        .map_err(|_| DriverErr::Internal("active hio executor clock required".into()))?;
      if now_ns >= dl_ns {
        return Ok(None);
      }
      let step = POLL_STEP.min(Duration::from_nanos(dl_ns.saturating_sub(now_ns)));
      let _waker_guard = TicketWakerClearGuard {
        tickets: &self.tickets,
        key,
      };
      let wait_hit = poll_fn(|cx| {
        if let Some(err) = self.corrupt_err.borrow().clone() {
          return Poll::Ready(Err(err));
        }
        let mut tickets = self.tickets.borrow_mut();
        if let Some(slot) = tickets.get_mut(&key) {
          if slot.outcome.is_some() {
            return Poll::Ready(Ok(()));
          }
          slot.waker = Some(cx.waker().clone());
        }
        Poll::Pending
      });
      let res = select(wait_hit, sleep(step)).await;
      drop(_waker_guard);
      if let Either::Left(hit_res) = res {
        hit_res?;
        if let Some(outcome) = self.take_ticket_outcome(key)? {
          return Ok(Some(outcome));
        }
      }
    }
  }

  async fn wait_for_ticket(
    &self,
    key: SpiValueKey,
    dl_ns: u64,
  ) -> DriverResult<Option<TicketOutcome>> {
    loop {
      if let Some(outcome) = self.take_ticket_outcome(key)? {
        return Ok(Some(outcome));
      }
      let now_ns = try_now_ns()
        .map_err(|_| DriverErr::Internal("active hio executor clock required".into()))?;
      if now_ns >= dl_ns {
        return Ok(None);
      }
      let _waker_guard = TicketWakerClearGuard {
        tickets: &self.tickets,
        key,
      };
      let role_wait = poll_fn(|cx| {
        if let Some(err) = self.corrupt_err.borrow().clone() {
          return Poll::Ready(Err(err));
        }
        let mut tickets = self.tickets.borrow_mut();
        let Some(slot) = tickets.get_mut(&key) else {
          return Poll::Ready(Err(DriverErr::Internal("missing ticket slot".into())));
        };
        if let Some(outcome) = slot.outcome.take() {
          return Poll::Ready(Ok(Some(outcome)));
        }
        if !self.pump_active.get() {
          return Poll::Ready(Ok(None));
        }
        slot.waker = Some(cx.waker().clone());
        Poll::Pending
      });
      let waited = timeout_at(Deadline::Ns(dl_ns), role_wait).await;
      drop(_waker_guard);
      match waited {
        Ok(res) => match res? {
          Some(outcome) => return Ok(Some(outcome)),
          None => {
            if let Some(outcome) = self.run_pump_until(key, dl_ns).await? {
              return Ok(Some(outcome));
            }
            let cur_ns = try_now_ns()
              .map_err(|_| DriverErr::Internal("active hio executor clock required".into()))?;
            if cur_ns >= dl_ns {
              return Ok(None);
            }
          }
        },
        Err(_elapsed) => return Ok(None),
      }
    }
  }

  pub(super) async fn propose_and_wait(&self, cmd: LeaseCmd) -> DriverResult<Option<LeaseGrant>> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    let payload = encode_cmd(cmd);
    let dl_ns = self.deadline_ns()?;
    let deadline = Deadline::Ns(dl_ns);
    loop {
      let ticket = {
        let mut guard = self.lock_consensus_at(dl_ns).await?;
        if guard.is_fenced() {
          return Err(DriverErr::Fenced);
        }
        self.drain_and_dispatch(&mut *guard)?;
        match timeout_at(deadline, guard.propose(&payload)).await {
          Ok(res) => res?,
          Err(_elapsed) => {
            let _ = self.drain_and_dispatch(&mut *guard);
            return Err(DriverErr::NoQuorum);
          }
        }
      };
      let _ticket_guard = self.register_ticket(ticket.key);
      {
        let mut guard = self.lock_consensus_at(dl_ns).await?;
        self.drain_and_dispatch(&mut *guard)?;
      }
      let outcome = match self.wait_for_ticket(ticket.key, dl_ns).await? {
        Some(o) => Some(o),
        None => {
          // Non-blocking final drain at deadline before treating outcome as unknown NoQuorum.
          if let Ok(mut guard) = self.consensus.try_lock() {
            self.drain_and_dispatch(&mut *guard)?;
          }
          self.take_ticket_outcome(ticket.key)?
        }
      };
      if let Some(outcome) = outcome {
        match outcome {
          Ok(res) => return res,
          Err(DropReason::Preempted | DropReason::SnapshotCovered) => {
            if let LeaseCmd::Renew {
              shard,
              owner,
              epoch,
              ..
            } = cmd
              && let Some(v) = self.view_for_client(ShardId(shard))
            {
              if v.fenced_epoch != Epoch(epoch) {
                return Err(DriverErr::StaleEpoch {
                  expected: v.fenced_epoch,
                  actual: Epoch(epoch),
                });
              }
              match v.serviceable {
                Some(s) if s.owner != NodeId(owner) => {
                  return Err(DriverErr::NotLeader {
                    hint: Some(s.owner),
                  });
                }
                None => return Err(not_found(ShardId(shard))),
                Some(_) => {}
              }
            }
            let cur_ns = try_now_ns()
              .map_err(|_| DriverErr::Internal("active hio executor clock required".into()))?;
            if cur_ns >= dl_ns {
              return Err(DriverErr::NoQuorum);
            }
          }
          Err(DropReason::Fenced) => return Err(DriverErr::Fenced),
        }
      } else {
        return Err(DriverErr::NoQuorum);
      }
    }
  }
}
