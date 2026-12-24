//! Thin remote-authority `LeaseSpi` implementation for [`ShardMgr`] without local consensus.

use core::cell::RefCell;
use std::{future::Future, rc::Rc};

use anydb_cluster_consensus::lease_sm::{
  ShardAuthView, not_found, validate_view_against_grant,
};
use anydb_spi_cache::BlockCache;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::{HashMap, HashMapExt};

use super::map_shard_err;
use crate::mgr::{ShardMgr, safe_local_ttl_ms};

/// Tracks an uncertain `Renew` after `NoQuorum`: `(epoch, prev_seq, grant_expire_ms, req_start_mono)`.
type UncertainRenewMap = HashMap<ShardId, (Epoch, u64, u64, u64)>;
/// Tracks the latest grant issued by this client: `(epoch, seq, grant_expire, local_deadline)`.
type IssuedGrantMap = HashMap<ShardId, (Epoch, u64, DeadlineMs, u64)>;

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
  uncertain_renew_li: RefCell<UncertainRenewMap>,
  issued_grant_li: RefCell<IssuedGrantMap>,
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, T: LeaseAuthority>
  RemoteLeaseClient<O, D, C, T>
{
  /// Creates a thin lease client backed by `mgr` and `auth`.
  pub fn new(mgr: Rc<ShardMgr<O, D, C>>, auth: T) -> Self {
    Self {
      mgr,
      auth,
      uncertain_renew_li: RefCell::new(HashMap::new()),
      issued_grant_li: RefCell::new(HashMap::new()),
    }
  }

  /// Borrows the underlying [`ShardMgr`].
  pub fn shard_mgr(&self) -> &Rc<ShardMgr<O, D, C>> {
    &self.mgr
  }

  fn check_issued_replay(&self, grant: LeaseGrant) -> DriverResult<()> {
    if grant.owner == self.mgr.self_node
      && let Some(&(ep, _, exp, _)) = self.issued_grant_li.borrow().get(&grant.shard)
      && ep == grant.epoch
      && exp != grant.expire_ms
    {
      return Err(DriverErr::InvalidInput("superseded lease grant".into()));
    }
    Ok(())
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, T: LeaseAuthority> LeaseSpi
  for RemoteLeaseClient<O, D, C, T>
{
  async fn acquire(&mut self, shard: ShardId) -> DriverResult<LeaseGrant> {
    let owner = self.mgr.self_node;
    let fenced = self.auth.begin_handoff(shard, owner).await?;

    self.uncertain_renew_li.borrow_mut().remove(&shard);
    self.issued_grant_li.borrow_mut().remove(&shard);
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
      .auth
      .publish(shard, owner, fenced.epoch, ttl_ms)
      .await?;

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
      .issued_grant_li
      .borrow_mut()
      .insert(shard, (grant.epoch, 1, grant.expire_ms, local_deadline));
    Ok(grant)
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    if grant.owner == self.mgr.self_node && self.mgr.is_draining(grant.shard, grant.epoch) {
      return Err(DriverErr::Fenced);
    }

    let ttl_ms = self.mgr.lease_ttl_ms;
    let safe_ttl = safe_local_ttl_ms(ttl_ms);

    let pending_uncertain = {
      let ur = self.uncertain_renew_li.borrow();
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
      self.uncertain_renew_li.borrow_mut().remove(&grant.shard);
      if cur_seq > prev_seq {
        let local_dl = failed_start.saturating_add(safe_ttl);
        let grant_exp = DeadlineMs(local_dl.max(grant.expire_ms.0.saturating_add(1)));
        if grant.owner == self.mgr.self_node
          && !self.mgr.update_held_expire(grant.shard, grant.epoch, local_dl)
        {
          return Err(DriverErr::Fenced);
        }
        self
          .issued_grant_li
          .borrow_mut()
          .insert(grant.shard, (grant.epoch, cur_seq, grant_exp, local_dl));
        let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
        if now_ms >= local_dl {
          self.issued_grant_li.borrow_mut().remove(&grant.shard);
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
      self.issued_grant_li.borrow_mut().remove(&grant.shard);
      self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
      return Err(DriverErr::LeaseExpired);
    }

    let issued = self.issued_grant_li.borrow().get(&grant.shard).copied();
    let prev_seq = match issued {
      Some((ep, seq, _, _)) if ep == grant.epoch => seq,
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
        self.uncertain_renew_li.borrow_mut().remove(&grant.shard);
      }
      Err(DriverErr::NoQuorum) => {
        self.uncertain_renew_li.borrow_mut().insert(
          grant.shard,
          (grant.epoch, prev_seq, grant.expire_ms.0, req_start_mono),
        );
        return Err(DriverErr::NoQuorum);
      }
      Err(err) => {
        self.uncertain_renew_li.borrow_mut().remove(&grant.shard);
        if matches!(
          err,
          DriverErr::StaleEpoch { .. } | DriverErr::LeaseExpired | DriverErr::NotFound(_)
        ) {
          self.issued_grant_li.borrow_mut().remove(&grant.shard);
          self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
        }
        return Err(err);
      }
    }

    let post_now = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if post_now >= local_deadline {
      self.issued_grant_li.borrow_mut().remove(&grant.shard);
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
    self.issued_grant_li.borrow_mut().insert(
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
    self.check_issued_replay(grant)?;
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
    self.issued_grant_li.borrow_mut().remove(&grant.shard);
    Ok(())
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    if grant.owner == self.mgr.self_node && self.mgr.is_draining(grant.shard, grant.epoch) {
      return Err(DriverErr::Fenced);
    }
    let view_opt = self.auth.sync_view(grant.shard).await?;
    validate_view_against_grant(grant, view_opt.map(|(v, _)| v))?;
    self.check_issued_replay(grant)?;
    let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if now_ms >= grant.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    Ok(grant)
  }
}
