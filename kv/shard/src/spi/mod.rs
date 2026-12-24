//! Consensus-quorum-backed `anydb_spi_cluster::LeaseSpi` client for [`ShardMgr`].

mod sm;

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  mem::take,
  task::{Poll, Waker},
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_cluster_consensus::{DurableLog, SpiConsensusDriver, WitnessNode};
use anydb_spi_cache::BlockCache;
use anydb_spi_cluster::{
  ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, DropReason, LeaseGrant, LeaseSpi,
  ValueKey as SpiValueKey,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_exec::{Either, select, sleep};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};

pub use self::sm::ShardAuthView;
use self::sm::{LeaseStateMachine, map_shard_err, not_found, validate_view_against_grant};
use crate::{
  lease_codec::{LeaseCmd, decode_cmd, encode_cmd},
  mgr::ShardMgr,
};

const DEFAULT_QUORUM_TIMEOUT: Duration = Duration::from_millis(1_500);
const POLL_STEP: Duration = Duration::from_millis(4);

type TicketOutcome = Result<DriverResult<Option<LeaseGrant>>, DropReason>;
type TicketMap = HashMap<SpiValueKey, TicketSlot>;
type UncertainRenewMap = HashMap<ShardId, (Epoch, u64)>;

struct TicketSlot {
  outcome: Option<TicketOutcome>,
  waker: Option<Waker>,
}

struct ConsensusSlot<W> {
  driver: Option<W>,
  waiters: Vec<Waker>,
}

struct ConsensusGuard<'a, W> {
  slot: &'a RefCell<ConsensusSlot<W>>,
  inner: Option<W>,
}

impl<W> Drop for ConsensusGuard<'_, W> {
  fn drop(&mut self) {
    let wakers = {
      let mut slot = self.slot.borrow_mut();
      if let Some(w) = self.inner.take() {
        slot.driver = Some(w);
      }
      take(&mut slot.waiters)
    };
    for w in wakers {
      w.wake();
    }
  }
}

struct TicketGuard<'a> {
  tickets: &'a RefCell<HashMap<SpiValueKey, TicketSlot>>,
  key: SpiValueKey,
}

impl Drop for TicketGuard<'_> {
  fn drop(&mut self) {
    self.tickets.borrow_mut().remove(&self.key);
  }
}

struct PumpGuard<'a, O, D, C, W> {
  client: &'a ShardLeaseClient<O, D, C, W>,
}

impl<O, D, C, W> Drop for PumpGuard<'_, O, D, C, W> {
  fn drop(&mut self) {
    self.client.pump_active.set(false);
    let wakers: Vec<Waker> = self
      .client
      .tickets
      .borrow_mut()
      .values_mut()
      .filter_map(|slot| slot.waker.take())
      .collect();
    for w in wakers {
      w.wake();
    }
  }
}

/// Consensus-quorum-backed `LeaseSpi` client coordinating shard fencing, recovery, and renewal.
pub struct ShardLeaseClient<O, D, C, W> {
  mgr: Rc<ShardMgr<O, D, C>>,
  consensus: RefCell<ConsensusSlot<W>>,
  sm: RefCell<LeaseStateMachine>,
  tickets: RefCell<TicketMap>,
  pump_active: Cell<bool>,
  uncertain_renews: RefCell<UncertainRenewMap>,
  corrupt_err: RefCell<Option<DriverErr>>,
  quorum_timeout: Duration,
  published_serviceable_cnt: Cell<u64>,
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, D2: UdpDriver + 'static, L: DurableLog + 'static>
  ShardLeaseClient<O, D, C, SpiConsensusDriver<D2, L>>
{
  /// Builds a quorum-backed `LeaseSpi` client directly from a running [`WitnessNode`],
  /// consuming its single recovery and commit event stream.
  pub fn from_witness(mgr: Rc<ShardMgr<O, D, C>>, witness: WitnessNode<D2, L>) -> Self {
    Self::new(mgr, SpiConsensusDriver::new(witness))
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, W: ConsensusDriver>
  ShardLeaseClient<O, D, C, W>
{
  /// Builds a quorum-backed `LeaseSpi` client over `mgr` and `consensus`.
  pub fn new(mgr: Rc<ShardMgr<O, D, C>>, consensus: W) -> Self {
    Self {
      mgr,
      consensus: RefCell::new(ConsensusSlot {
        driver: Some(consensus),
        waiters: Vec::new(),
      }),
      sm: RefCell::new(LeaseStateMachine::new()),
      tickets: RefCell::new(HashMap::new()),
      pump_active: Cell::new(false),
      uncertain_renews: RefCell::new(HashMap::new()),
      corrupt_err: RefCell::new(None),
      quorum_timeout: DEFAULT_QUORUM_TIMEOUT,
      published_serviceable_cnt: Cell::new(0),
    }
  }

  /// Overrides the timeout after which an uncommitted proposal returns [`DriverErr::NoQuorum`].
  #[must_use]
  pub const fn with_quorum_timeout(mut self, timeout: Duration) -> Self {
    self.quorum_timeout = timeout;
    self
  }

  /// Borrows the underlying [`ShardMgr`].
  pub fn shard_mgr(&self) -> &Rc<ShardMgr<O, D, C>> {
    &self.mgr
  }

  /// Returns how many serviceable lease grants this client has published after recovery.
  pub fn published_serviceable_cnt(&self) -> u64 {
    self.published_serviceable_cnt.get()
  }

  /// Returns the latest locally applied authoritative lease view for `shard`.
  pub fn authoritative_view(&self, shard: ShardId) -> DriverResult<Option<ShardAuthView>> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    if let Some(mut guard) = self.try_lock_consensus()
      && let Some(consensus) = guard.inner.as_mut()
    {
      self.drain_and_dispatch(consensus)?;
    }
    Ok(self.sm.borrow().view(shard))
  }

  /// Runs a quorum read barrier and returns the majority-committed authoritative lease view.
  pub async fn authoritative_sync_view(
    &self,
    shard: ShardId,
  ) -> DriverResult<Option<ShardAuthView>> {
    let _ = self.propose_and_wait(LeaseCmd::Barrier).await?;
    let view = self.sm.borrow().view(shard);
    self.sync_mgr_with_view(shard, view);
    Ok(view)
  }

  fn try_lock_consensus(&self) -> Option<ConsensusGuard<'_, W>> {
    let inner = self.consensus.borrow_mut().driver.take()?;
    Some(ConsensusGuard {
      slot: &self.consensus,
      inner: Some(inner),
    })
  }

  async fn lock_consensus(&self) -> DriverResult<ConsensusGuard<'_, W>> {
    poll_fn(|cx| {
      let mut slot = self.consensus.borrow_mut();
      if let Some(inner) = slot.driver.take() {
        return Poll::Ready(Ok(ConsensusGuard {
          slot: &self.consensus,
          inner: Some(inner),
        }));
      }
      slot.waiters.push(cx.waker().clone());
      Poll::Pending
    })
    .await
  }

  /// Compacts the underlying consensus log using the current deterministic lease state snapshot.
  pub async fn compact_log(&self) -> DriverResult<()> {
    let mut guard = self.lock_consensus().await?;
    let consensus = guard
      .inner
      .as_mut()
      .ok_or_else(|| DriverErr::Internal("missing consensus driver".into()))?;
    self.drain_and_dispatch(consensus)?;
    let Some(through) = self.sm.borrow().last_slot else {
      return Ok(());
    };
    let snap = self.sm.borrow().export_snapshot();
    consensus.compact_through(through, &snap).await
  }

  fn sync_mgr_with_view(&self, shard: ShardId, view: Option<ShardAuthView>) {
    let Some(v) = view else {
      return;
    };
    self.mgr.remove_held_if_stale(shard, v.fenced_epoch);
    match v.serviceable {
      Some(s) if s.owner == self.mgr.self_node => {
        let _ = self.mgr.update_held_expire(shard, s.epoch, s.expire_ms.0);
      }
      _ => {
        self.mgr.remove_held_if_revoked(shard, v.fenced_epoch);
      }
    }
  }

  fn wake_all_tickets(&self) {
    let wakers: Vec<Waker> = self
      .tickets
      .borrow_mut()
      .values_mut()
      .filter_map(|slot| slot.waker.take())
      .collect();
    for w in wakers {
      w.wake();
    }
  }

  /// Single-consumer event drain that updates the local state machine, syncs [`ShardMgr`],
  /// and delivers per-ticket outcomes to waiting callers via async wakers.
  fn drain_and_dispatch(&self, consensus: &mut W) -> DriverResult<()> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      self.wake_all_tickets();
      return Err(err);
    }
    let events = consensus.drain_events();
    if events.is_empty() {
      return Ok(());
    }
    let mut synced_shards: Vec<ShardId> = Vec::new();
    let mut sync_all_held = false;
    let mut to_wake: Vec<Waker> = Vec::new();

    {
      let mut sm = self.sm.borrow_mut();
      let mut tickets = self.tickets.borrow_mut();
      for ev in events {
        match ev {
          ConsensusEvent::Snapshot {
            through,
            state_byte,
          } => {
            if let Err(err) = sm.apply_snapshot(through, &state_byte) {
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
            let biz_res = match sm.apply_cmd(entry.slot, cmd) {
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
              && !synced_shards.contains(&sid)
            {
              synced_shards.push(sid);
            }
            if let Some(slot) = tickets.get_mut(&entry.key) {
              slot.outcome = Some(Ok(biz_res));
              if let Some(w) = slot.waker.take() {
                to_wake.push(w);
              }
            }
          }
          ConsensusEvent::ProposalDropped { key, reason, .. } => {
            if let Some(slot) = tickets.get_mut(&key) {
              slot.outcome = Some(Err(reason));
              if let Some(w) = slot.waker.take() {
                to_wake.push(w);
              }
            }
          }
        }
      }
    }

    if sync_all_held {
      let held_ids: Vec<ShardId> = self.mgr.held_map.borrow().keys().copied().collect();
      let sm = self.sm.borrow();
      for sid in held_ids {
        self.sync_mgr_with_view(sid, sm.view(sid));
      }
    } else if !synced_shards.is_empty() {
      let sm = self.sm.borrow();
      for sid in synced_shards {
        self.sync_mgr_with_view(sid, sm.view(sid));
      }
    }

    for w in to_wake {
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
    deadline: Instant,
  ) -> DriverResult<Option<TicketOutcome>> {
    self.pump_active.set(true);
    let _pump_guard = PumpGuard { client: self };
    loop {
      {
        let mut guard = self.lock_consensus().await?;
        let consensus = guard
          .inner
          .as_mut()
          .ok_or_else(|| DriverErr::Internal("missing consensus driver".into()))?;
        self.drain_and_dispatch(consensus)?;
      }
      if let Some(outcome) = self.take_ticket_outcome(key)? {
        return Ok(Some(outcome));
      }
      let now = Instant::now();
      if now >= deadline {
        return Ok(None);
      }
      let step = POLL_STEP.min(deadline.saturating_duration_since(now));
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
      if let Either::Left(res) = select(wait_hit, sleep(step)).await {
        res?;
        if let Some(outcome) = self.take_ticket_outcome(key)? {
          return Ok(Some(outcome));
        }
      }
    }
  }

  async fn wait_for_ticket(
    &self,
    key: SpiValueKey,
    deadline: Instant,
  ) -> DriverResult<Option<TicketOutcome>> {
    loop {
      if let Some(outcome) = self.take_ticket_outcome(key)? {
        return Ok(Some(outcome));
      }
      let now = Instant::now();
      if now >= deadline {
        return Ok(None);
      }
      let rem = deadline.saturating_duration_since(now);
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
      match select(role_wait, sleep(rem)).await {
        Either::Left(res) => match res? {
          Some(outcome) => return Ok(Some(outcome)),
          None => {
            if let Some(outcome) = self.run_pump_until(key, deadline).await? {
              return Ok(Some(outcome));
            }
            if Instant::now() >= deadline {
              return Ok(None);
            }
          }
        },
        Either::Right(()) => return Ok(None),
      }
    }
  }

  async fn propose_and_wait(&self, cmd: LeaseCmd) -> DriverResult<Option<LeaseGrant>> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    let payload = encode_cmd(cmd);
    let deadline = Instant::now() + self.quorum_timeout;
    loop {
      let ticket = {
        let mut guard = self.lock_consensus().await?;
        let consensus = guard
          .inner
          .as_mut()
          .ok_or_else(|| DriverErr::Internal("missing consensus driver".into()))?;
        if consensus.is_fenced() {
          return Err(DriverErr::Fenced);
        }
        self.drain_and_dispatch(consensus)?;
        consensus.propose(&payload).await?
      };
      let _ticket_guard = self.register_ticket(ticket.key);
      {
        let mut guard = self.lock_consensus().await?;
        let consensus = guard
          .inner
          .as_mut()
          .ok_or_else(|| DriverErr::Internal("missing consensus driver".into()))?;
        self.drain_and_dispatch(consensus)?;
      }
      let outcome = match self.wait_for_ticket(ticket.key, deadline).await? {
        Some(o) => Some(o),
        None => {
          // Final drain at deadline before treating outcome as unknown NoQuorum.
          let mut guard = self.lock_consensus().await?;
          let consensus = guard
            .inner
            .as_mut()
            .ok_or_else(|| DriverErr::Internal("missing consensus driver".into()))?;
          self.drain_and_dispatch(consensus)?;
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
              && let Some(v) = self.sm.borrow().view(ShardId(shard))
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
            if Instant::now() >= deadline {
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

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, W: ConsensusDriver> LeaseSpi
  for ShardLeaseClient<O, D, C, W>
{
  async fn acquire(&mut self, shard: ShardId) -> DriverResult<LeaseGrant> {
    let owner = self.mgr.self_node;
    let now_ms = self.mgr.now_ms();
    let fenced = self
      .propose_and_wait(LeaseCmd::BeginHandoff {
        shard: shard.0,
        owner: owner.0,
        now_ms,
      })
      .await?
      .ok_or_else(|| DriverErr::Internal("missing begin handoff grant".into()))?;

    self.uncertain_renews.borrow_mut().remove(&shard);
    self.mgr.remove_held_if_stale(shard, fenced.epoch);

    let engine = self
      .mgr
      .open_shard_engine(shard, fenced.epoch)
      .await
      .map_err(map_shard_err)?;
    let expire_ms = self.mgr.now_ms().saturating_add(self.mgr.lease_ttl_ms);
    let grant = self
      .propose_and_wait(LeaseCmd::Publish {
        shard: shard.0,
        owner: owner.0,
        epoch: fenced.epoch.0,
        expire_ms,
      })
      .await?
      .ok_or_else(|| DriverErr::Internal("missing published grant".into()))?;
    self
      .mgr
      .commit_held_shard(shard, grant.epoch, grant.expire_ms.0, engine);
    self
      .published_serviceable_cnt
      .set(self.published_serviceable_cnt.get().saturating_add(1));
    Ok(grant)
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    // Refuse renew BEFORE proposing to consensus if local drain has already started or failed.
    if grant.owner == self.mgr.self_node && self.mgr.is_draining(grant.shard, grant.epoch) {
      return Err(DriverErr::Fenced);
    }

    let now_ms = self.mgr.now_ms();
    let requested_next = now_ms
      .saturating_add(self.mgr.lease_ttl_ms)
      .max(grant.expire_ms.0.saturating_add(1));

    let mut effective_grant = grant;
    let needs_reconcile = self
      .uncertain_renews
      .borrow()
      .get(&grant.shard)
      .is_some_and(|&(ep, prev_exp)| ep == grant.epoch && prev_exp == grant.expire_ms.0);
    if needs_reconcile {
      let view = self.authoritative_sync_view(grant.shard).await?;
      let Some(v) = view else {
        self.uncertain_renews.borrow_mut().remove(&grant.shard);
        return Err(not_found(grant.shard));
      };
      if v.fenced_epoch != grant.epoch {
        self.uncertain_renews.borrow_mut().remove(&grant.shard);
        return Err(DriverErr::StaleEpoch {
          expected: v.fenced_epoch,
          actual: grant.epoch,
        });
      }
      let Some(s) = v.serviceable else {
        self.uncertain_renews.borrow_mut().remove(&grant.shard);
        return Err(not_found(grant.shard));
      };
      if s.owner != grant.owner {
        self.uncertain_renews.borrow_mut().remove(&grant.shard);
        return Err(DriverErr::NotLeader {
          hint: Some(s.owner),
        });
      }
      if grant.owner == self.mgr.self_node
        && !self
          .mgr
          .update_held_expire(grant.shard, grant.epoch, s.expire_ms.0)
      {
        return Err(DriverErr::Fenced);
      }
      self.uncertain_renews.borrow_mut().remove(&grant.shard);
      if s.expire_ms.0 > grant.expire_ms.0 {
        if s.expire_ms.0 >= requested_next {
          return Ok(s);
        }
        if now_ms >= s.expire_ms.0 {
          return Err(DriverErr::LeaseExpired);
        }
        effective_grant = s;
      }
    }

    let next_expire = now_ms
      .saturating_add(self.mgr.lease_ttl_ms)
      .max(effective_grant.expire_ms.0.saturating_add(1));

    let res = self
      .propose_and_wait(LeaseCmd::Renew {
        shard: effective_grant.shard.0,
        owner: effective_grant.owner.0,
        epoch: effective_grant.epoch.0,
        prev_expire_ms: effective_grant.expire_ms.0,
        now_ms,
        next_expire_ms: next_expire,
      })
      .await;
    let renewed = match res {
      Ok(opt) => {
        self.uncertain_renews.borrow_mut().remove(&grant.shard);
        opt.ok_or_else(|| DriverErr::Internal("missing renewed grant".into()))?
      }
      Err(DriverErr::NoQuorum) => {
        self.uncertain_renews.borrow_mut().insert(
          grant.shard,
          (effective_grant.epoch, effective_grant.expire_ms.0),
        );
        return Err(DriverErr::NoQuorum);
      }
      Err(err) => {
        self.uncertain_renews.borrow_mut().remove(&grant.shard);
        return Err(err);
      }
    };

    if grant.owner == self.mgr.self_node
      && !self
        .mgr
        .update_held_expire(grant.shard, grant.epoch, renewed.expire_ms.0)
    {
      return Err(DriverErr::Fenced);
    }
    Ok(renewed)
  }

  async fn revoke(&mut self, grant: LeaseGrant) -> DriverResult<()> {
    let view = self.authoritative_sync_view(grant.shard).await?;
    validate_view_against_grant(grant, view)?;
    let now_ms = self.mgr.now_ms();
    if now_ms >= grant.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }

    if grant.owner == self.mgr.self_node && self.mgr.held_map.borrow().contains_key(&grant.shard) {
      self
        .mgr
        .drain_shard(grant.shard)
        .await
        .map_err(map_shard_err)?;
    }

    let _ = self
      .propose_and_wait(LeaseCmd::Revoke {
        shard: grant.shard.0,
        owner: grant.owner.0,
        epoch: grant.epoch.0,
        expire_ms: grant.expire_ms.0,
      })
      .await?;
    Ok(())
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    if grant.owner == self.mgr.self_node && self.mgr.is_draining(grant.shard, grant.epoch) {
      return Err(DriverErr::Fenced);
    }
    let view = self.authoritative_sync_view(grant.shard).await?;
    validate_view_against_grant(grant, view)?;
    let now_ms = self.mgr.now_ms();
    if now_ms >= grant.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    Ok(grant)
  }
}
