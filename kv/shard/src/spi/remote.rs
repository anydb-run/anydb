//! Thin remote-authority `LeaseSpi` implementation for [`ShardMgr`] without local consensus.

use core::cell::RefCell;
use std::{future::Future, rc::Rc};

use anydb_cluster_consensus::lease_sm::{ShardAuthView, not_found, validate_view_against_grant};
use anydb_kv_lsm::LsmEngine;
use anydb_spi_cache::BlockCache;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::HashMap;

use super::map_shard_err;
use crate::mgr::{ShardMgr, safe_local_ttl_ms};

/// Tracks an uncertain `Renew` after `NoQuorum`: `(epoch, prev_seq, grant_expire_ms, req_start_mono)`.
type UncertainRenewMap = HashMap<ShardId, (Epoch, u64, u64, u64)>;
/// Tracks the latest grant issued by this client: `(epoch, seq, grant_expire, local_deadline)`.
type IssuedGrantMap = HashMap<ShardId, (Epoch, u64, DeadlineMs, u64)>;

/// Shared per-client lease reconciliation state used by both [`RemoteLeaseClient`] and
/// [`super::ShardLeaseClient`].
#[derive(Default)]
pub(super) struct LeaseSyncState {
  uncertain_renew_li: RefCell<UncertainRenewMap>,
  issued_grant_li: RefCell<IssuedGrantMap>,
}

impl LeaseSyncState {
  pub(super) fn check_issued_replay(
    &self,
    self_node: NodeId,
    grant: LeaseGrant,
  ) -> DriverResult<()> {
    if grant.owner == self_node
      && let Some(&(ep, _, exp, _)) = self.issued_grant_li.borrow().get(&grant.shard)
      && ep == grant.epoch
      && exp != grant.expire_ms
    {
      return Err(DriverErr::InvalidInput("superseded lease grant".into()));
    }
    Ok(())
  }

  pub(super) fn view_for_client(
    &self,
    self_node: NodeId,
    shard: ShardId,
    view: Option<(ShardAuthView, u64)>,
  ) -> Option<ShardAuthView> {
    let (mut v, seq) = view?;
    if let Some(s) = v.serviceable.as_mut()
      && seq > 0
      && s.owner == self_node
      && let Some(&(ep, ig_seq, ig_expire, _)) = self.issued_grant_li.borrow().get(&shard)
      && ep == s.epoch
      && ig_seq == seq
    {
      s.expire_ms = ig_expire;
    }
    Some(v)
  }

  pub(super) fn sync_mgr_with_view<O: ObjStore + Clone, D, C: BlockCache + Clone>(
    &self,
    mgr: &ShardMgr<O, D, C>,
    shard: ShardId,
    view: Option<(ShardAuthView, u64)>,
  ) {
    let Some((v, svc_seq)) = view else {
      return;
    };
    mgr.remove_held_if_stale(shard, v.fenced_epoch);
    match v.serviceable {
      Some(s) if svc_seq > 0 && s.owner == mgr.self_node => {
        let mut ur = self.uncertain_renew_li.borrow_mut();
        if let Some(&(ep, prev_seq, prev_exp, failed_start)) = ur.get(&shard)
          && ep == s.epoch
          && svc_seq > prev_seq
        {
          let safe_dl = failed_start.saturating_add(safe_local_ttl_ms(mgr.lease_ttl_ms));
          let reconciled_exp = DeadlineMs(safe_dl.max(prev_exp.saturating_add(1)));
          if mgr.update_held_expire(shard, s.epoch, safe_dl) {
            self
              .issued_grant_li
              .borrow_mut()
              .insert(shard, (s.epoch, svc_seq, reconciled_exp, safe_dl));
          }
          ur.remove(&shard);
        }
      }
      _ => {
        mgr.remove_held_if_revoked(shard, v.fenced_epoch);
        let mut ig = self.issued_grant_li.borrow_mut();
        if let Some(&(ep, ..)) = ig.get(&shard)
          && (v.fenced_epoch > ep || v.serviceable.is_none())
        {
          ig.remove(&shard);
        }
      }
    }
  }
}

/// Transport-agnostic authoritative lease backend used by [`RemoteLeaseClient`].
pub trait LeaseAuthority {
  /// Executes `BeginHandoff` on the authoritative witness group.
  fn begin_handoff(
    &mut self,
    shard: ShardId,
    owner: NodeId,
  ) -> impl Future<Output = DriverResult<LeaseGrant>>;

  /// Executes `Publish` on the authoritative witness group.
  fn publish(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> impl Future<Output = DriverResult<LeaseGrant>>;

  /// Executes `Renew` on the authoritative witness group.
  fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    prev_gen: u64,
    ttl_ms: u64,
  ) -> impl Future<Output = DriverResult<LeaseGrant>>;

  /// Executes `Revoke` on the authoritative witness group.
  fn revoke(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    seq: u64,
  ) -> impl Future<Output = DriverResult<()>>;

  /// Runs a quorum read barrier and returns `(ShardAuthView, serviceable_seq)`.
  fn sync_view(
    &self,
    shard: ShardId,
  ) -> impl Future<Output = DriverResult<Option<(ShardAuthView, u64)>>>;
}

/// Thin `LeaseSpi` client coordinating [`ShardMgr`] against a remote or core-0 witness [`LeaseAuthority`].
pub struct RemoteLeaseClient<O, D, C, T> {
  mgr: Rc<ShardMgr<O, D, C>>,
  auth: T,
  sync: Rc<LeaseSyncState>,
}

impl<O, D, C, T: Clone> Clone for RemoteLeaseClient<O, D, C, T> {
  fn clone(&self) -> Self {
    Self {
      mgr: Rc::clone(&self.mgr),
      auth: self.auth.clone(),
      sync: Rc::clone(&self.sync),
    }
  }
}

impl<O, D, C, T> RemoteLeaseClient<O, D, C, T> {
  pub(super) fn with_sync(mgr: Rc<ShardMgr<O, D, C>>, auth: T, sync: Rc<LeaseSyncState>) -> Self {
    Self { mgr, auth, sync }
  }

  /// Borrows the underlying [`ShardMgr`].
  pub fn shard_mgr(&self) -> &Rc<ShardMgr<O, D, C>> {
    &self.mgr
  }

  pub(super) fn auth(&self) -> &T {
    &self.auth
  }

  pub(super) fn auth_mut(&mut self) -> &mut T {
    &mut self.auth
  }

  pub(super) fn sync_state(&self) -> &Rc<LeaseSyncState> {
    &self.sync
  }
}

impl<O: ObjStore + Clone + 'static, D, C: BlockCache + Clone + 'static, T: LeaseAuthority>
  RemoteLeaseClient<O, D, C, T>
{
  /// Creates a thin lease client backed by `mgr` and `auth`.
  pub fn new(mgr: Rc<ShardMgr<O, D, C>>, auth: T) -> Self {
    Self::with_sync(mgr, auth, Rc::new(LeaseSyncState::default()))
  }

  async fn reconcile_acquire_view(
    &self,
    shard: ShardId,
    err: DriverErr,
  ) -> Result<(ShardAuthView, u64, DriverErr), DriverErr> {
    if matches!(err, DriverErr::Fenced) {
      return Err(err);
    }
    match self.auth.sync_view(shard).await {
      Ok(Some((view, seq))) => Ok((view, seq, err)),
      Ok(None) => Err(err),
      Err(DriverErr::Fenced) => Err(DriverErr::Fenced),
      Err(sync_err @ (DriverErr::NotLeader { .. } | DriverErr::StaleEpoch { .. })) => Err(sync_err),
      Err(_) => Err(err),
    }
  }

  async fn finalize_acquire(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    local_deadline: u64,
    engine: LsmEngine<O, D, C>,
  ) -> DriverResult<LeaseGrant> {
    let post_now = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if post_now >= local_deadline {
      // Clear witness serviceable entry on immediate expiry and preserve authoritative or retry errors.
      return Err(match self.auth.revoke(shard, owner, epoch, 1).await {
        Ok(()) | Err(DriverErr::LeaseExpired) => DriverErr::LeaseExpired,
        Err(
          err @ (DriverErr::Fenced | DriverErr::NotLeader { .. } | DriverErr::StaleEpoch { .. }),
        ) => err,
        Err(
          err @ (DriverErr::NoQuorum
          | DriverErr::Partitioned(_)
          | DriverErr::NotRoutable(_)
          | DriverErr::Io(_)),
        ) => DriverErr::Io(format!("lease expired before commit; revoke failed: {err}").into()),
        Err(other) => {
          DriverErr::Internal(format!("lease expired before commit; revoke failed: {other}").into())
        }
      });
    }

    let grant = LeaseGrant {
      shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(local_deadline),
    };
    self
      .mgr
      .commit_held_shard(shard, grant.epoch, local_deadline, engine)
      .map_err(map_shard_err)?;
    self
      .sync
      .issued_grant_li
      .borrow_mut()
      .insert(shard, (grant.epoch, 1, grant.expire_ms, local_deadline));
    Ok(grant)
  }
}

fn classify_acquire_view(
  owner: NodeId,
  fenced_epoch: Epoch,
  view: ShardAuthView,
  fallback: DriverErr,
) -> DriverErr {
  if let Some(s) = view.serviceable
    && s.owner != owner
  {
    return DriverErr::NotLeader {
      hint: Some(s.owner),
    };
  }
  if view.fenced_epoch > fenced_epoch {
    return DriverErr::StaleEpoch {
      expected: view.fenced_epoch,
      actual: fenced_epoch,
    };
  }
  fallback
}

impl<
  O: ObjStore + ObjStreamStore + Clone + 'static,
  D,
  C: BlockCache + Clone + 'static,
  T: LeaseAuthority,
> LeaseSpi for RemoteLeaseClient<O, D, C, T>
{
  async fn acquire(&mut self, shard: ShardId) -> DriverResult<LeaseGrant> {
    let owner = self.mgr.self_node;
    let fenced = self.auth.begin_handoff(shard, owner).await?;

    self.sync.uncertain_renew_li.borrow_mut().remove(&shard);
    self.sync.issued_grant_li.borrow_mut().remove(&shard);
    self.mgr.remove_held_if_stale(shard, fenced.epoch);

    let engine = match self.mgr.open_shard_engine(shard, fenced.epoch).await {
      Ok(engine) => engine,
      Err(err) => {
        let (view, _, err) = self
          .reconcile_acquire_view(shard, map_shard_err(err))
          .await?;
        return Err(classify_acquire_view(owner, fenced.epoch, view, err));
      }
    };
    let req_start_mono = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    let ttl_ms = self.mgr.lease_ttl_ms;
    let safe_ttl = safe_local_ttl_ms(ttl_ms);
    let local_deadline = req_start_mono.saturating_add(safe_ttl);

    if let Err(err) = self.auth.publish(shard, owner, fenced.epoch, ttl_ms).await {
      let (view, svc_seq, err) = self.reconcile_acquire_view(shard, err).await?;
      if matches!(err, DriverErr::NoQuorum | DriverErr::Io(_))
        && view.fenced_epoch == fenced.epoch
        && svc_seq == 1
        && matches!(view.serviceable, Some(s) if s.owner == owner && s.epoch == fenced.epoch)
      {
        return self
          .finalize_acquire(shard, owner, fenced.epoch, local_deadline, engine)
          .await;
      }
      return Err(classify_acquire_view(owner, fenced.epoch, view, err));
    }

    self
      .finalize_acquire(shard, owner, fenced.epoch, local_deadline, engine)
      .await
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    if grant.owner == self.mgr.self_node && self.mgr.is_draining(grant.shard, grant.epoch) {
      return Err(DriverErr::Fenced);
    }

    let ttl_ms = self.mgr.lease_ttl_ms;
    let safe_ttl = safe_local_ttl_ms(ttl_ms);

    let pending_uncertain = {
      let ur = self.sync.uncertain_renew_li.borrow();
      ur.get(&grant.shard)
        .copied()
        .filter(|&(ep, _, exp, _)| ep == grant.epoch && exp == grant.expire_ms.0)
    };
    if let Some((_, prev_seq, _, failed_start)) = pending_uncertain {
      let view_opt = self.auth.sync_view(grant.shard).await?;
      let (view, cur_seq) = match view_opt {
        Some((v, seq)) => (Some(v), seq),
        None => (None, 0),
      };
      validate_view_against_grant(grant, view)?;
      self
        .sync
        .uncertain_renew_li
        .borrow_mut()
        .remove(&grant.shard);
      if cur_seq > prev_seq {
        let local_dl = failed_start.saturating_add(safe_ttl);
        let grant_exp = DeadlineMs(local_dl.max(grant.expire_ms.0.saturating_add(1)));
        if grant.owner == self.mgr.self_node
          && !self
            .mgr
            .update_held_expire(grant.shard, grant.epoch, local_dl)
        {
          return Err(DriverErr::Fenced);
        }
        self
          .sync
          .issued_grant_li
          .borrow_mut()
          .insert(grant.shard, (grant.epoch, cur_seq, grant_exp, local_dl));
        let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
        if now_ms >= local_dl {
          self.sync.issued_grant_li.borrow_mut().remove(&grant.shard);
          self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
          return Err(DriverErr::LeaseExpired);
        }
        return Ok(LeaseGrant {
          expire_ms: grant_exp,
          ..grant
        });
      }
    }

    self.sync.check_issued_replay(self.mgr.self_node, grant)?;
    let req_start_mono = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if req_start_mono >= grant.expire_ms.0 {
      self.sync.issued_grant_li.borrow_mut().remove(&grant.shard);
      self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
      return Err(DriverErr::LeaseExpired);
    }

    let issued = self
      .sync
      .issued_grant_li
      .borrow()
      .get(&grant.shard)
      .copied();
    let prev_seq = match issued {
      Some((ep, seq, ..)) if ep == grant.epoch => seq,
      _ => {
        let view_opt = self.auth.sync_view(grant.shard).await?;
        let (view, seq) = match view_opt {
          Some((v, s)) => (Some(v), s),
          None => (None, 0),
        };
        validate_view_against_grant(grant, view)?;
        if seq == 0 {
          return Err(not_found(grant.shard));
        }
        seq
      }
    };

    let local_deadline = req_start_mono.saturating_add(safe_ttl);
    let next_expire = local_deadline.max(grant.expire_ms.0.saturating_add(1));

    match self
      .auth
      .renew(grant.shard, grant.owner, grant.epoch, prev_seq, ttl_ms)
      .await
    {
      Ok(_) => {
        self
          .sync
          .uncertain_renew_li
          .borrow_mut()
          .remove(&grant.shard);
      }
      Err(DriverErr::NoQuorum) => {
        self.sync.uncertain_renew_li.borrow_mut().insert(
          grant.shard,
          (grant.epoch, prev_seq, grant.expire_ms.0, req_start_mono),
        );
        return Err(DriverErr::NoQuorum);
      }
      Err(err) => {
        self
          .sync
          .uncertain_renew_li
          .borrow_mut()
          .remove(&grant.shard);
        if matches!(
          err,
          DriverErr::StaleEpoch { .. } | DriverErr::LeaseExpired | DriverErr::NotFound(_)
        ) {
          self.sync.issued_grant_li.borrow_mut().remove(&grant.shard);
          self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
        }
        return Err(err);
      }
    }

    let post_now = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if post_now >= local_deadline {
      self.sync.issued_grant_li.borrow_mut().remove(&grant.shard);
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

    let next_seq = prev_seq.saturating_add(1);
    let renewed = LeaseGrant {
      expire_ms: DeadlineMs(next_expire),
      ..grant
    };
    self.sync.issued_grant_li.borrow_mut().insert(
      grant.shard,
      (grant.epoch, next_seq, renewed.expire_ms, local_deadline),
    );
    Ok(renewed)
  }

  async fn revoke(&mut self, grant: LeaseGrant) -> DriverResult<()> {
    let view_opt = self.auth.sync_view(grant.shard).await?;
    let (view, seq) = match view_opt {
      Some((v, s)) => (Some(v), s),
      None => (None, 0),
    };
    validate_view_against_grant(grant, view)?;
    self.sync.check_issued_replay(self.mgr.self_node, grant)?;
    let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if now_ms >= grant.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    if seq == 0 {
      return Err(not_found(grant.shard));
    }

    if grant.owner == self.mgr.self_node && self.mgr.held_map.borrow().contains_key(&grant.shard) {
      self
        .mgr
        .drain_shard(grant.shard)
        .await
        .map_err(map_shard_err)?;
    }

    self
      .auth
      .revoke(grant.shard, grant.owner, grant.epoch, seq)
      .await?;
    self.sync.issued_grant_li.borrow_mut().remove(&grant.shard);
    Ok(())
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    if grant.owner == self.mgr.self_node && self.mgr.is_draining(grant.shard, grant.epoch) {
      return Err(DriverErr::Fenced);
    }
    let view_opt = self.auth.sync_view(grant.shard).await?;
    validate_view_against_grant(grant, view_opt.map(|(v, _)| v))?;
    self.sync.check_issued_replay(self.mgr.self_node, grant)?;
    let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if now_ms >= grant.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    Ok(grant)
  }
}
