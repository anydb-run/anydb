//! Thin remote-authority `LeaseSpi` implementation for [`ShardMgr`] without local consensus.

use core::{
  cell::{Cell, RefCell},
  fmt::Display,
  future::poll_fn,
  pin::pin,
  time::Duration,
};
use std::{future::Future, rc::Rc};

use anydb_cluster_consensus::lease_sm::{ShardAuthView, not_found, validate_view_against_grant};
use anydb_spi_cache::BlockCache;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio_exec::{Deadline, Either, now_ns, select, timeout_at};
use ihash::{Entry, HashMap};

use super::map_shard_err;
use crate::{
  mgr::{OpenShard, ShardMgr, safe_local_ttl_ms},
  read::ReadGuardState,
};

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
  // An earlier request can resume after a clone has acquired a newer epoch.
  // A matching epoch may still have advanced its sequence during reconciliation.
  fn check_epoch(&self, grant: LeaseGrant) -> DriverResult<()> {
    if let Some(&(ep, ..)) = self.issued_grant_li.borrow().get(&grant.shard)
      && ep > grant.epoch
    {
      return Err(DriverErr::StaleEpoch {
        expected: ep,
        actual: grant.epoch,
      });
    }
    Ok(())
  }

  fn forget_issued(&self, grant: LeaseGrant) {
    if let Entry::Occupied(entry) = self.issued_grant_li.borrow_mut().entry(grant.shard)
      && entry.get().0 == grant.epoch
    {
      entry.remove();
    }
  }

  pub(super) fn clear_epoch_state(&self, shard: ShardId, epoch: Epoch) {
    if let Entry::Occupied(entry) = self.uncertain_renew_li.borrow_mut().entry(shard)
      && entry.get().0 == epoch
    {
      entry.remove();
    }
    if let Entry::Occupied(entry) = self.issued_grant_li.borrow_mut().entry(shard)
      && entry.get().0 == epoch
    {
      entry.remove();
    }
  }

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
        // A pending guard write stays reconcilable; only a recorded receipt loss
        // fences same-epoch renewal state until a successor epoch inherits.
        let guard_lost = matches!(
          mgr.read_guard_state(shard, s.epoch),
          Some(ReadGuardState::Lost(_))
        );
        if mgr.is_draining(shard, s.epoch) || guard_lost {
          self.clear_epoch_state(shard, s.epoch);
        } else {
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
      }
      _ => {
        mgr.remove_held_if_revoked(shard, v.fenced_epoch);
        let mut ig = self.issued_grant_li.borrow_mut();
        if let Some(&(ep, ..)) = ig.get(&shard)
          && (v.fenced_epoch > ep || (v.fenced_epoch == ep && v.serviceable.is_none()))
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

const STAGE_NONE: u8 = 0;
const STAGE_BEGIN_HANDOFF: u8 = 1;
const STAGE_OPEN_SHARD_ENGINE: u8 = 2;
const STAGE_PUBLISH: u8 = 3;
const STAGE_FINALIZE: u8 = 4;

type StageSlot = Rc<Cell<(u8, u64)>>;

thread_local! {
  static ACTIVE_ACQUIRE_STAGE: RefCell<Option<(ShardId, StageSlot)>> = const { RefCell::new(None) };
}

struct StageGuard {
  prev: Option<(ShardId, StageSlot)>,
}

impl Drop for StageGuard {
  fn drop(&mut self) {
    ACTIVE_ACQUIRE_STAGE.with(|cell| {
      *cell.borrow_mut() = self.prev.take();
    });
  }
}

fn set_acquire_stage(shard: ShardId, stage: u8, epoch: u64) {
  ACTIVE_ACQUIRE_STAGE.with(|cell| {
    if let Some((active_shard, slot)) = &*cell.borrow()
      && *active_shard == shard
    {
      slot.set((stage, epoch));
    }
  });
}

fn format_acquire_stage(stage: u8, epoch: u64) -> Option<String> {
  match stage {
    STAGE_BEGIN_HANDOFF => Some(String::from("begin_handoff")),
    STAGE_OPEN_SHARD_ENGINE => Some(format!("open_shard_engine (epoch={epoch})")),
    STAGE_PUBLISH => Some(format!("publish (epoch={epoch})")),
    STAGE_FINALIZE => Some(format!("finalize (epoch={epoch})")),
    _ => None,
  }
}

fn is_post_handoff_stage(stage: u8) -> bool {
  matches!(
    stage,
    STAGE_OPEN_SHARD_ENGINE | STAGE_PUBLISH | STAGE_FINALIZE
  )
}

impl RemoteLeaseClient<(), (), (), ()> {
  /// Formats a stage-aware shutdown detail string for bounded lease acquisition.
  #[must_use]
  pub fn acquire_stop_detail(shard_id: u64, stage: Option<&str>) -> String {
    match stage {
      Some(st) => format!("shard `{shard_id}` acquire interrupted by shutdown during {st}"),
      None => String::from("shard lease acquisition interrupted by shutdown"),
    }
  }

  /// Formats a stage-aware timeout detail string for bounded lease acquisition.
  #[must_use]
  pub fn acquire_timeout_detail(
    shard_id: u64,
    stage: Option<&str>,
    prior: Option<&dyn Display>,
  ) -> String {
    match (stage, prior) {
      (Some(st), Some(prev)) => {
        format!(
          "shard `{shard_id}` witness lease acquire timed out during {st}; prior error: {prev}"
        )
      }
      (Some(st), None) => format!("shard `{shard_id}` witness lease acquire timed out during {st}"),
      (None, Some(prev)) => {
        format!("shard `{shard_id}` witness lease acquire timed out; prior error: {prev}")
      }
      (None, None) => format!("shard `{shard_id}` witness lease acquire timed out"),
    }
  }

  /// Drives an acquire future under `initial_deadline`, granting one bounded `grace`
  /// extension if `begin_handoff` already committed and shard open/publish is progressing.
  pub async fn acquire_with_stage_grace<F: Future, S: Future<Output = ()>, D: Into<Deadline>>(
    shard: ShardId,
    initial_deadline: D,
    grace: Duration,
    stop_wait: S,
    fut: F,
  ) -> Result<F::Output, (bool, Option<String>)> {
    let slot = Rc::new(Cell::new((STAGE_NONE, 0_u64)));
    let mut fut = pin!(fut);
    let mut stop_wait = pin!(stop_wait);
    let mut deadline = initial_deadline.into();
    let mut extended = false;
    loop {
      let step = select(
        stop_wait.as_mut(),
        timeout_at(
          deadline,
          poll_fn(|cx| {
            let prev = ACTIVE_ACQUIRE_STAGE
              .with(|cell| cell.borrow_mut().replace((shard, Rc::clone(&slot))));
            let _guard = StageGuard { prev };
            fut.as_mut().poll(cx)
          }),
        ),
      )
      .await;
      match step {
        Either::Left(()) => {
          let (stage, epoch) = slot.get();
          return Err((true, format_acquire_stage(stage, epoch)));
        }
        Either::Right(Ok(out)) => return Ok(out),
        Either::Right(Err(_elapsed)) => {
          let (stage, epoch) = slot.get();
          if !extended && is_post_handoff_stage(stage) && !grace.is_zero() {
            extended = true;
            let grace_ns = u64::try_from(grace.as_nanos()).unwrap_or(u64::MAX);
            deadline = Deadline::Ns(now_ns().saturating_add(grace_ns));
            continue;
          }
          return Err((false, format_acquire_stage(stage, epoch)));
        }
      }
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

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, T> RemoteLeaseClient<O, D, C, T> {
  /// Fences a locally draining or read-guard-lossless lease and drops its replay state.
  fn check_local_fenced(&self, grant: LeaseGrant) -> DriverResult<()> {
    if grant.owner != self.mgr.self_node {
      return Ok(());
    }
    let guard_lost = matches!(
      self.mgr.read_guard_state(grant.shard, grant.epoch),
      Some(ReadGuardState::Lost(_))
    );
    if self.mgr.is_draining(grant.shard, grant.epoch) || guard_lost {
      self.sync.clear_epoch_state(grant.shard, grant.epoch);
      return Err(DriverErr::Fenced);
    }
    Ok(())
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
    open: OpenShard<O, D, C>,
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
      .commit_held_shard(shard, grant.epoch, local_deadline, open)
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
    set_acquire_stage(shard, STAGE_BEGIN_HANDOFF, 0);
    let fenced = self.auth.begin_handoff(shard, owner).await?;

    if let Entry::Occupied(entry) = self.sync.issued_grant_li.borrow_mut().entry(shard) {
      let current = entry.get().0;
      if current >= fenced.epoch {
        return Err(DriverErr::StaleEpoch {
          expected: current,
          actual: fenced.epoch,
        });
      }
      entry.remove();
    }
    if let Entry::Occupied(entry) = self.sync.uncertain_renew_li.borrow_mut().entry(shard)
      && entry.get().0 < fenced.epoch
    {
      entry.remove();
    }
    self.mgr.remove_held_if_stale(shard, fenced.epoch);

    set_acquire_stage(shard, STAGE_OPEN_SHARD_ENGINE, fenced.epoch.0);
    let open = match self.mgr.open_shard_engine(shard, fenced.epoch).await {
      Ok(open) => open,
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

    set_acquire_stage(shard, STAGE_PUBLISH, fenced.epoch.0);
    if let Err(err) = self.auth.publish(shard, owner, fenced.epoch, ttl_ms).await {
      let (view, svc_seq, err) = self.reconcile_acquire_view(shard, err).await?;
      if matches!(err, DriverErr::NoQuorum | DriverErr::Io(_))
        && view.fenced_epoch == fenced.epoch
        && svc_seq == 1
        && matches!(view.serviceable, Some(s) if s.owner == owner && s.epoch == fenced.epoch)
      {
        set_acquire_stage(shard, STAGE_FINALIZE, fenced.epoch.0);
        return self
          .finalize_acquire(shard, owner, fenced.epoch, local_deadline, open)
          .await;
      }
      return Err(classify_acquire_view(owner, fenced.epoch, view, err));
    }

    set_acquire_stage(shard, STAGE_FINALIZE, fenced.epoch.0);
    self
      .finalize_acquire(shard, owner, fenced.epoch, local_deadline, open)
      .await
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    self.check_local_fenced(grant)?;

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
      self.sync.check_epoch(grant)?;
      self.check_local_fenced(grant)?;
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
          self.sync.clear_epoch_state(grant.shard, grant.epoch);
          return Err(DriverErr::Fenced);
        }
        self
          .sync
          .issued_grant_li
          .borrow_mut()
          .insert(grant.shard, (grant.epoch, cur_seq, grant_exp, local_dl));
        let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
        if now_ms >= local_dl {
          self.sync.forget_issued(grant);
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
      self.sync.forget_issued(grant);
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
        self.sync.check_epoch(grant)?;
        self.check_local_fenced(grant)?;
        if seq == 0 {
          return Err(not_found(grant.shard));
        }
        seq
      }
    };

    let local_deadline = req_start_mono.saturating_add(safe_ttl);
    let next_expire = local_deadline.max(grant.expire_ms.0.saturating_add(1));

    let reply = self
      .auth
      .renew(grant.shard, grant.owner, grant.epoch, prev_seq, ttl_ms)
      .await;
    // Preserve an authority error without changing the new owner's replay
    // or uncertain-renewal state. A stale success cannot extend this lease.
    if let Err(err) = self.sync.check_epoch(grant) {
      return reply.and(Err(err));
    }
    // A locally fenced epoch drops the reply instead of recording uncertain renewal state.
    self.check_local_fenced(grant)?;
    match reply {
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
          self.sync.forget_issued(grant);
          self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
        }
        return Err(err);
      }
    }

    let post_now = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if post_now >= local_deadline {
      self.sync.forget_issued(grant);
      self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
      return Err(DriverErr::LeaseExpired);
    }
    if grant.owner == self.mgr.self_node
      && !self
        .mgr
        .update_held_expire(grant.shard, grant.epoch, local_deadline)
    {
      self.sync.clear_epoch_state(grant.shard, grant.epoch);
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

    if grant.owner == self.mgr.self_node
      && let Some(held) = self.mgr.lease(grant.shard)
    {
      // A delayed sync reply may describe the previous local owner.
      if held.epoch != grant.epoch {
        return Err(DriverErr::StaleEpoch {
          expected: held.epoch,
          actual: grant.epoch,
        });
      }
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
    // A new grant may have been issued before the old revoke reply arrived.
    self.sync.forget_issued(grant);
    Ok(())
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    self.check_local_fenced(grant)?;
    let view_opt = self.auth.sync_view(grant.shard).await?;
    self.check_local_fenced(grant)?;
    validate_view_against_grant(grant, view_opt.map(|(v, _)| v))?;
    self.sync.check_issued_replay(self.mgr.self_node, grant)?;
    let now_ms = self.mgr.try_current_now_ms().map_err(map_shard_err)?;
    if now_ms >= grant.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    Ok(grant)
  }
}
