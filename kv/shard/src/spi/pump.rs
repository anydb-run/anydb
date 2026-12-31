//! Single-core event-driven consensus authority, lock-free borrow guard, and ticket wakeup.

use core::{
  cell::{Cell, RefCell, RefMut},
  future::poll_fn,
  ops::{Deref, DerefMut},
  task::{Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use anydb_cluster_consensus::lease_sm::{
  LeaseCmd, LeaseStateMachine, ShardAuthView, ShardLeaseState, decode_cmd, encode_cmd, not_found,
};
use anydb_spi_cache::BlockCache;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, DropReason, LeaseGrant,
  ValueKey as SpiValueKey,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_exec::{Deadline, Either, select, timeout_at, try_now_ns, yield_now};
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};

use super::{
  DEFAULT_QUORUM_TIMEOUT, map_shard_err,
  remote::{LeaseAuthority, LeaseSyncState},
};
use crate::mgr::ShardMgr;

type TicketOutcome = Result<DriverResult<Option<LeaseGrant>>, DropReason>;
type TicketMap = HashMap<SpiValueKey, TicketSlot>;

struct TicketSlot {
  outcome: Option<TicketOutcome>,
  waker: Option<Waker>,
}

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

struct NotifyOnDrop<'a>(&'a Notify);

impl Drop for NotifyOnDrop<'_> {
  fn drop(&mut self) {
    self.0.notify_one();
  }
}

struct DriverGuard<'a, W> {
  guard: RefMut<'a, W>,
  _notify: NotifyOnDrop<'a>,
}

impl<W> Deref for DriverGuard<'_, W> {
  type Target = W;

  fn deref(&self) -> &Self::Target {
    &self.guard
  }
}

impl<W> DerefMut for DriverGuard<'_, W> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.guard
  }
}

struct PumpGuard<'a, O, D, C, W> {
  auth: &'a ConsensusAuthority<O, D, C, W>,
}

impl<O, D, C, W> Drop for PumpGuard<'_, O, D, C, W> {
  fn drop(&mut self) {
    self.auth.pump_active.set(false);
    self.auth.wake_all_tickets();
  }
}

/// Event-driven single-core [`LeaseAuthority`] adapter backed by any [`ConsensusDriver`].
pub(super) struct ConsensusAuthority<O, D, C, W> {
  pub(super) mgr: Rc<ShardMgr<O, D, C>>,
  consensus: RefCell<W>,
  driver_free: Notify,
  sm: RefCell<LeaseStateMachine>,
  tickets: RefCell<TicketMap>,
  pump_active: Cell<bool>,
  sync: Rc<LeaseSyncState>,
  event_notify: Option<Rc<Notify>>,
  corrupt_err: RefCell<Option<DriverErr>>,
  pub(super) quorum_timeout: Duration,
  pub(super) published_serviceable_cnt: Cell<u64>,
}

impl<O, D, C, W> ConsensusAuthority<O, D, C, W> {
  pub(super) fn new(
    mgr: Rc<ShardMgr<O, D, C>>,
    consensus: W,
    sync: Rc<LeaseSyncState>,
    event_notify: Option<Rc<Notify>>,
  ) -> Self {
    Self {
      mgr,
      consensus: RefCell::new(consensus),
      driver_free: Notify::new(),
      sm: RefCell::new(LeaseStateMachine::new()),
      tickets: RefCell::new(HashMap::new()),
      pump_active: Cell::new(false),
      sync,
      event_notify,
      corrupt_err: RefCell::new(None),
      quorum_timeout: DEFAULT_QUORUM_TIMEOUT,
      published_serviceable_cnt: Cell::new(0),
    }
  }

  pub(super) fn set_event_notify(&mut self, notify: Rc<Notify>) {
    self.event_notify = Some(notify);
  }

  fn wake_all_tickets(&self) {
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

  pub(super) fn view_with_seq(&self, shard: ShardId) -> Option<(ShardAuthView, u64)> {
    let sm = self.sm.borrow();
    let v = sm.view(shard)?;
    let seq = match sm.lease_state(shard) {
      ShardLeaseState::Serviceable { seq, .. } => seq,
      ShardLeaseState::Empty | ShardLeaseState::Pending { .. } => 0,
    };
    Some((v, seq))
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, W: ConsensusDriver>
  ConsensusAuthority<O, D, C, W>
{
  fn deadline_ns(&self) -> DriverResult<u64> {
    let now_ns =
      try_now_ns().map_err(|_| DriverErr::Internal("active hio executor clock required".into()))?;
    let dur_ns = u64::try_from(self.quorum_timeout.as_nanos()).unwrap_or(u64::MAX);
    Ok(now_ns.saturating_add(dur_ns))
  }

  async fn borrow_driver_at(&self, dl_ns: u64) -> DriverResult<DriverGuard<'_, W>> {
    loop {
      if let Ok(guard) = self.consensus.try_borrow_mut() {
        return Ok(DriverGuard {
          guard,
          _notify: NotifyOnDrop(&self.driver_free),
        });
      }
      timeout_at(Deadline::Ns(dl_ns), self.driver_free.notified())
        .await
        .map_err(|_| DriverErr::NoQuorum)?;
    }
  }

  pub(super) fn authoritative_view(&self, shard: ShardId) -> DriverResult<Option<ShardAuthView>> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    let mut guard = self
      .consensus
      .try_borrow_mut()
      .map_err(|_| DriverErr::Internal("consensus driver busy".into()))?;
    self.drain_and_dispatch(&mut *guard)?;
    Ok(
      self
        .sync
        .view_for_client(self.mgr.self_node, shard, self.view_with_seq(shard)),
    )
  }

  pub(super) async fn compact_log(&self) -> DriverResult<()> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    let dl_ns = self.deadline_ns()?;
    let mut guard = self.borrow_driver_at(dl_ns).await?;
    self.drain_and_dispatch(&mut *guard)?;
    let Some(through) = self.sm.borrow().last_slot else {
      return Ok(());
    };
    let snap = self.sm.borrow().try_export_snapshot()?;
    timeout_at(Deadline::Ns(dl_ns), guard.compact_through(through, &snap))
      .await
      .map_err(|_| DriverErr::NoQuorum)?
  }

  fn drain_and_dispatch(&self, consensus: &mut W) -> DriverResult<()> {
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
          ConsensusEvent::Skip { slot } => {
            if let Err(err) = sm.apply_skip_slot(slot) {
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
        self
          .sync
          .sync_mgr_with_view(&self.mgr, sid, self.view_with_seq(sid));
      }
    } else if !synced_shard_li.is_empty() {
      for sid in synced_shard_li {
        self
          .sync
          .sync_mgr_with_view(&self.mgr, sid, self.view_with_seq(sid));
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
    let _pump_guard = PumpGuard { auth: self };
    let mut yielded_once = false;
    loop {
      let is_fenced = {
        let mut guard = match self.borrow_driver_at(dl_ns).await {
          Ok(g) => g,
          Err(DriverErr::NoQuorum) => return Ok(None),
          Err(err) => return Err(err),
        };
        self.drain_and_dispatch(&mut *guard)?;
        guard.is_fenced()
      };
      if let Some(outcome) = self.take_ticket_outcome(key)? {
        return Ok(Some(outcome));
      }
      if is_fenced {
        return Err(DriverErr::Fenced);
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
      let hit_res = match &self.event_notify {
        Some(notify) => {
          match timeout_at(Deadline::Ns(dl_ns), select(wait_hit, notify.notified())).await {
            Ok(Either::Left(r)) => Some(r),
            Ok(Either::Right(())) => None,
            Err(_) => return Ok(None),
          }
        }
        None => {
          if !yielded_once {
            yielded_once = true;
            match timeout_at(Deadline::Ns(dl_ns), select(wait_hit, yield_now())).await {
              Ok(Either::Left(r)) => Some(r),
              Ok(Either::Right(())) => None,
              Err(_) => return Ok(None),
            }
          } else {
            match timeout_at(Deadline::Ns(dl_ns), wait_hit).await {
              Ok(r) => Some(r),
              Err(_) => return Ok(None),
            }
          }
        }
      };
      drop(_waker_guard);
      if let Some(r) = hit_res {
        r?;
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
        let mut guard = self.borrow_driver_at(dl_ns).await?;
        if guard.is_fenced() {
          return Err(DriverErr::Fenced);
        }
        self.drain_and_dispatch(&mut *guard)?;
        match timeout_at(deadline, guard.propose(&payload)).await {
          Ok(res) => res?,
          Err(_elapsed) => {
            self.drain_and_dispatch(&mut *guard)?;
            return Err(DriverErr::NoQuorum);
          }
        }
      };
      let _ticket_guard = self.register_ticket(ticket.key);
      {
        let mut guard = self.borrow_driver_at(dl_ns).await?;
        self.drain_and_dispatch(&mut *guard)?;
      }
      let outcome = match self.wait_for_ticket(ticket.key, dl_ns).await? {
        Some(o) => Some(o),
        None => {
          if let Ok(mut guard) = self.consensus.try_borrow_mut() {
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
              && let Some((v, _)) = self.view_with_seq(ShardId(shard))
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

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, W: ConsensusDriver> LeaseAuthority
  for ConsensusAuthority<O, D, C, W>
{
  async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    let dl_ns = self.deadline_ns()?;
    {
      let mut guard = self.borrow_driver_at(dl_ns).await?;
      self.drain_and_dispatch(&mut *guard)?;
    }
    let pre_now = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    let (expected_epoch, expected_gen, elapsed_ms) =
      self.sm.borrow().begin_handoff_args(shard, owner, pre_now);
    self
      .propose_and_wait(LeaseCmd::BeginHandoff {
        shard: shard.0,
        owner: owner.0,
        expected_epoch,
        expected_gen,
        elapsed_ms,
      })
      .await?
      .ok_or_else(|| DriverErr::Internal("missing begin handoff grant".into()))
  }

  async fn publish(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let published = self
      .propose_and_wait(LeaseCmd::Publish {
        shard: shard.0,
        owner: owner.0,
        epoch: epoch.0,
        ttl_ms,
      })
      .await?
      .ok_or_else(|| DriverErr::Internal("missing published grant".into()))?;
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    self
      .sm
      .borrow()
      .validate_serviceable_exact(shard, owner, epoch, 1)?;
    Ok(published)
  }

  async fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    prev_gen: u64,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let renewed = self
      .propose_and_wait(LeaseCmd::Renew {
        shard: shard.0,
        owner: owner.0,
        epoch: epoch.0,
        prev_gen,
        ttl_ms,
      })
      .await?
      .ok_or_else(|| DriverErr::Internal("missing renew grant".into()))?;
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    self
      .sm
      .borrow()
      .validate_serviceable_exact(shard, owner, epoch, prev_gen.saturating_add(1))?;
    Ok(renewed)
  }

  async fn revoke(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    seq: u64,
  ) -> DriverResult<()> {
    let _ = self
      .propose_and_wait(LeaseCmd::Revoke {
        shard: shard.0,
        owner: owner.0,
        epoch: epoch.0,
        seq,
      })
      .await?;
    Ok(())
  }

  async fn sync_view(&self, shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    let _ = self.propose_and_wait(LeaseCmd::Barrier).await?;
    let view = self.view_with_seq(shard);
    self.sync.sync_mgr_with_view(&self.mgr, shard, view);
    Ok(view)
  }
}
