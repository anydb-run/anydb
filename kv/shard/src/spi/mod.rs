//! Consensus-quorum-backed `anydb_spi_cluster::LeaseSpi` client for [`ShardMgr`].

mod pump;
mod remote;

use core::{
  cell::{Cell, RefCell},
  task::Waker,
  time::Duration,
};
use std::rc::Rc;

use anydb_cluster_consensus::{
  DurableLog, SpiConsensusDriver, WitnessNode,
  hio_sync::Mutex,
  lease_sm::{
    LeaseCmd, LeaseStateMachine, not_found, validate_view_against_grant,
  },
};
use anydb_kv_lsm::LsmErr;
use anydb_spi_cache::BlockCache;
use anydb_spi_cluster::{
  ConsensusDriver, DriverErr, DriverResult, DropReason, LeaseGrant, LeaseSpi,
  ValueKey as SpiValueKey,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::{Deadline, timeout_at};
use hio_trait::UdpDriver;
use ihash::{HashMap, HashMapExt};

pub use anydb_cluster_consensus::lease_sm::ShardAuthView;
pub use self::remote::{LeaseAuthority, RemoteLeaseClient};
use crate::{
  error::ShardErr,
  mgr::{ShardMgr, safe_local_ttl_ms},
};

pub(super) fn map_shard_err(err: ShardErr) -> DriverErr {
  match err {
    ShardErr::ShardNotHeld(id) => DriverErr::NotFound(format!("shard {id} lease not found").into()),
    ShardErr::Draining(_) => DriverErr::Fenced,
    ShardErr::LeaseExpired(_) => DriverErr::LeaseExpired,
    ShardErr::Fenced {
      expected, actual, ..
    }
    | ShardErr::Lsm(LsmErr::Fenced { expected, actual }) => DriverErr::StaleEpoch { expected, actual },
    ShardErr::Lsm(other) => DriverErr::Io(other.to_string().into()),
    ShardErr::InvalidCfg(msg) => DriverErr::Internal(msg),
  }
}

const DEFAULT_QUORUM_TIMEOUT: Duration = Duration::from_millis(1_500);

type TicketOutcome = Result<DriverResult<Option<LeaseGrant>>, DropReason>;
type TicketMap = HashMap<SpiValueKey, TicketSlot>;
/// Tracks an uncertain `Renew` after `NoQuorum`: `(epoch, prev_seq, grant_expire_ms, req_start_mono)`.
type UncertainRenewMap = HashMap<ShardId, (Epoch, u64, u64, u64)>;
/// Tracks the latest grant issued by this client: `(epoch, seq, grant_expire, local_deadline)`.
type IssuedGrantMap = HashMap<ShardId, (Epoch, u64, DeadlineMs, u64)>;

struct TicketSlot {
  outcome: Option<TicketOutcome>,
  waker: Option<Waker>,
}

/// Consensus-quorum-backed `LeaseSpi` client coordinating shard fencing, recovery, and renewal.
pub struct ShardLeaseClient<O, D, C, W> {
  mgr: Rc<ShardMgr<O, D, C>>,
  consensus: Mutex<W>,
  sm: RefCell<LeaseStateMachine>,
  tickets: RefCell<TicketMap>,
  pump_active: Cell<bool>,
  uncertain_renews: RefCell<UncertainRenewMap>,
  issued_grants: RefCell<IssuedGrantMap>,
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
      consensus: Mutex::new(consensus),
      sm: RefCell::new(LeaseStateMachine::new()),
      tickets: RefCell::new(HashMap::new()),
      pump_active: Cell::new(false),
      uncertain_renews: RefCell::new(HashMap::new()),
      issued_grants: RefCell::new(HashMap::new()),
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

  fn view_for_client(&self, shard: ShardId) -> Option<ShardAuthView> {
    let mut view = self.sm.borrow().view(shard)?;
    let cur_seq = self.sm.borrow().serviceable_entry(shard).map(|s| s.seq);
    if let (Some(s), Some(seq)) = (view.serviceable.as_mut(), cur_seq)
      && s.owner == self.mgr.self_node
      && let Some(&(ep, ig_seq, ig_expire, _)) = self.issued_grants.borrow().get(&shard)
      && ep == s.epoch
      && ig_seq == seq
    {
      s.expire_ms = ig_expire;
    }
    Some(view)
  }

  /// Returns the latest locally applied authoritative lease view for `shard`.
  pub fn authoritative_view(&self, shard: ShardId) -> DriverResult<Option<ShardAuthView>> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    if let Ok(mut guard) = self.consensus.try_lock() {
      self.drain_and_dispatch(&mut *guard)?;
    }
    Ok(self.view_for_client(shard))
  }

  /// Runs a quorum read barrier and returns the majority-committed authoritative lease view.
  pub async fn authoritative_sync_view(
    &self,
    shard: ShardId,
  ) -> DriverResult<Option<ShardAuthView>> {
    let _ = self.propose_and_wait(LeaseCmd::Barrier).await?;
    let view = self.view_for_client(shard);
    self.sync_mgr_with_view(shard, view);
    Ok(view)
  }

  /// Compacts the underlying consensus log using the current deterministic lease state snapshot.
  pub async fn compact_log(&self) -> DriverResult<()> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    let dl_ns = self.deadline_ns()?;
    let mut guard = self.lock_consensus_at(dl_ns).await?;
    self.drain_and_dispatch(&mut *guard)?;
    let Some(through) = self.sm.borrow().last_slot else {
      return Ok(());
    };
    let snap = self.sm.borrow().export_snapshot();
    timeout_at(Deadline::Ns(dl_ns), guard.compact_through(through, &snap))
      .await
      .map_err(|_| DriverErr::NoQuorum)?
  }

  fn sync_mgr_with_view(&self, shard: ShardId, view: Option<ShardAuthView>) {
    let Some(v) = view else {
      return;
    };
    self.mgr.remove_held_if_stale(shard, v.fenced_epoch);
    let svc_meta = self.sm.borrow().serviceable_entry(shard);
    match (v.serviceable, svc_meta) {
      (Some(s), Some(meta)) if s.owner == self.mgr.self_node => {
        let mut ur = self.uncertain_renews.borrow_mut();
        if let Some(&(ep, prev_seq, prev_exp, failed_start)) = ur.get(&shard)
          && ep == s.epoch
          && meta.seq > prev_seq
        {
          let safe_dl = failed_start.saturating_add(safe_local_ttl_ms(self.mgr.lease_ttl_ms));
          let reconciled_exp = DeadlineMs(safe_dl.max(prev_exp.saturating_add(1)));
          if self.mgr.update_held_expire(shard, s.epoch, safe_dl) {
            self
              .issued_grants
              .borrow_mut()
              .insert(shard, (s.epoch, meta.seq, reconciled_exp, safe_dl));
          }
          ur.remove(&shard);
        }
      }
      _ => {
        self.mgr.remove_held_if_revoked(shard, v.fenced_epoch);
        let mut ig = self.issued_grants.borrow_mut();
        if let Some(&(ep, _, _, _)) = ig.get(&shard)
          && (v.fenced_epoch > ep || v.serviceable.is_none())
        {
          ig.remove(&shard);
        }
      }
    }
  }



  fn check_issued_replay(&self, grant: LeaseGrant) -> DriverResult<()> {
    if grant.owner == self.mgr.self_node
      && let Some(&(ep, _, exp, _)) = self.issued_grants.borrow().get(&grant.shard)
      && ep == grant.epoch
      && exp != grant.expire_ms
    {
      return Err(DriverErr::InvalidInput("superseded lease grant".into()));
    }
    Ok(())
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, W: ConsensusDriver> LeaseSpi
  for ShardLeaseClient<O, D, C, W>
{
  async fn acquire(&mut self, shard: ShardId) -> DriverResult<LeaseGrant> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    let owner = self.mgr.self_node;
    let dl_ns = self.deadline_ns()?;
    {
      let mut guard = self.lock_consensus_at(dl_ns).await?;
      self.drain_and_dispatch(&mut *guard)?;
    }
    let pre_now = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    let (expected_epoch, expected_gen, elapsed_ms) =
      self.sm.borrow().begin_handoff_args(shard, owner, pre_now);
    let fenced = self
      .propose_and_wait(LeaseCmd::BeginHandoff {
        shard: shard.0,
        owner: owner.0,
        expected_epoch,
        expected_gen,
        elapsed_ms,
      })
      .await?
      .ok_or_else(|| DriverErr::Internal("missing begin handoff grant".into()))?;

    self.uncertain_renews.borrow_mut().remove(&shard);
    self.issued_grants.borrow_mut().remove(&shard);
    self.mgr.remove_held_if_stale(shard, fenced.epoch);

    let engine = self
      .mgr
      .open_shard_engine(shard, fenced.epoch)
      .await
      .map_err(map_shard_err)?;
    let req_start_mono = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    let ttl_ms = self.mgr.lease_ttl_ms;
    let safe_ttl = safe_local_ttl_ms(ttl_ms);
    let local_deadline = req_start_mono.saturating_add(safe_ttl);

    let _published = self
      .propose_and_wait(LeaseCmd::Publish {
        shard: shard.0,
        owner: owner.0,
        epoch: fenced.epoch.0,
        ttl_ms,
      })
      .await?
      .ok_or_else(|| DriverErr::Internal("missing published grant".into()))?;

    // Synchronous validation on latest applied view before installing engine (IF169).
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    self
      .sm
      .borrow()
      .validate_serviceable_exact(shard, owner, fenced.epoch, 1)?;
    let post_now = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if post_now >= local_deadline {
      return Err(DriverErr::LeaseExpired);
    }

    let grant = LeaseGrant {
      shard,
      owner,
      epoch: fenced.epoch,
      expire_ms: DeadlineMs(local_deadline),
    };
    self
      .mgr
      .commit_held_shard(shard, grant.epoch, local_deadline, engine)
      .map_err(map_shard_err)?;
    self
      .issued_grants
      .borrow_mut()
      .insert(shard, (grant.epoch, 1, grant.expire_ms, local_deadline));
    self
      .published_serviceable_cnt
      .set(self.published_serviceable_cnt.get().saturating_add(1));
    Ok(grant)
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    // Refuse renew BEFORE proposing to consensus if local drain has already started or failed.
    if grant.owner == self.mgr.self_node && self.mgr.is_draining(grant.shard, grant.epoch) {
      return Err(DriverErr::Fenced);
    }

    let ttl_ms = self.mgr.lease_ttl_ms;
    let safe_ttl = safe_local_ttl_ms(ttl_ms);

    let pending_uncertain = {
      let ur = self.uncertain_renews.borrow();
      ur.get(&grant.shard)
        .copied()
        .filter(|&(ep, _, exp, _)| ep == grant.epoch && exp == grant.expire_ms.0)
    };
    if let Some((_, prev_seq, _, failed_start)) = pending_uncertain {
      let view = self.authoritative_sync_view(grant.shard).await?;
      validate_view_against_grant(grant, view)?;
      let cur_seq = self
        .sm
        .borrow()
        .serviceable_entry(grant.shard)
        .map_or(0, |s| s.seq);
      self.uncertain_renews.borrow_mut().remove(&grant.shard);
      if cur_seq > prev_seq {
        let local_dl = failed_start.saturating_add(safe_ttl);
        let grant_exp = DeadlineMs(local_dl.max(grant.expire_ms.0.saturating_add(1)));
        if grant.owner == self.mgr.self_node
          && !self.mgr.update_held_expire(grant.shard, grant.epoch, local_dl)
        {
          return Err(DriverErr::Fenced);
        }
        self
          .issued_grants
          .borrow_mut()
          .insert(grant.shard, (grant.epoch, cur_seq, grant_exp, local_dl));
        let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
        if now_ms >= local_dl {
          self.issued_grants.borrow_mut().remove(&grant.shard);
          self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
          return Err(DriverErr::LeaseExpired);
        }
        return Ok(LeaseGrant {
          expire_ms: grant_exp,
          ..grant
        });
      }
    }

    self.check_issued_replay(grant)?;
    let req_start_mono = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if req_start_mono >= grant.expire_ms.0 {
      self.issued_grants.borrow_mut().remove(&grant.shard);
      self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
      return Err(DriverErr::LeaseExpired);
    }

    let issued = self.issued_grants.borrow().get(&grant.shard).copied();
    let prev_seq = match issued {
      Some((ep, seq, _, _)) if ep == grant.epoch => seq,
      _ => {
        let dl_ns = self.deadline_ns()?;
        {
          let mut guard = self.lock_consensus_at(dl_ns).await?;
          self.drain_and_dispatch(&mut *guard)?;
        }
        let view = self.view_for_client(grant.shard);
        validate_view_against_grant(grant, view)?;
        self
          .sm
          .borrow()
          .serviceable_entry(grant.shard)
          .ok_or_else(|| not_found(grant.shard))?
          .seq
      }
    };

    let local_deadline = req_start_mono.saturating_add(safe_ttl);
    let next_expire = local_deadline.max(grant.expire_ms.0.saturating_add(1));

    let res = self
      .propose_and_wait(LeaseCmd::Renew {
        shard: grant.shard.0,
        owner: grant.owner.0,
        epoch: grant.epoch.0,
        prev_gen: prev_seq,
        ttl_ms,
      })
      .await;
    match res {
      Ok(Some(_)) => {
        self.uncertain_renews.borrow_mut().remove(&grant.shard);
      }
      Ok(None) => return Err(DriverErr::Internal("missing renewed grant".into())),
      Err(DriverErr::NoQuorum) => {
        self.uncertain_renews.borrow_mut().insert(
          grant.shard,
          (grant.epoch, prev_seq, grant.expire_ms.0, req_start_mono),
        );
        return Err(DriverErr::NoQuorum);
      }
      Err(err) => {
        self.uncertain_renews.borrow_mut().remove(&grant.shard);
        return Err(err);
      }
    }

    // Synchronous validation on latest applied view before updating held lease (IF169).
    if let Some(err) = self.corrupt_err.borrow().clone() {
      return Err(err);
    }
    let next_seq = prev_seq.saturating_add(1);
    self
      .sm
      .borrow()
      .validate_serviceable_exact(grant.shard, grant.owner, grant.epoch, next_seq)?;
    let post_now = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if post_now >= local_deadline {
      self.issued_grants.borrow_mut().remove(&grant.shard);
      self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
      return Err(DriverErr::LeaseExpired);
    }
    if grant.owner == self.mgr.self_node
      && !self
        .mgr
        .update_held_expire(grant.shard, grant.epoch, local_deadline)
    {
      return Err(DriverErr::Fenced);
    }

    let renewed = LeaseGrant {
      expire_ms: DeadlineMs(next_expire),
      ..grant
    };
    self.issued_grants.borrow_mut().insert(
      grant.shard,
      (grant.epoch, next_seq, renewed.expire_ms, local_deadline),
    );
    Ok(renewed)
  }

  async fn revoke(&mut self, grant: LeaseGrant) -> DriverResult<()> {
    let view = self.authoritative_sync_view(grant.shard).await?;
    validate_view_against_grant(grant, view)?;
    self.check_issued_replay(grant)?;
    let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if now_ms >= grant.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    let seq = self
      .sm
      .borrow()
      .serviceable_entry(grant.shard)
      .ok_or_else(|| not_found(grant.shard))?
      .seq;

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
        seq,
      })
      .await?;
    self.issued_grants.borrow_mut().remove(&grant.shard);
    Ok(())
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    if grant.owner == self.mgr.self_node && self.mgr.is_draining(grant.shard, grant.epoch) {
      return Err(DriverErr::Fenced);
    }
    let view = self.authoritative_sync_view(grant.shard).await?;
    validate_view_against_grant(grant, view)?;
    self.check_issued_replay(grant)?;
    let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if now_ms >= grant.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    Ok(grant)
  }
}
