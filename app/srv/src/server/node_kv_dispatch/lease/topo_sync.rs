//! Asynchronous witness topology grant synchronization outbox for per-core leases.

use core::{cell::RefCell, mem, time::Duration};
use std::{collections::BTreeMap, net::SocketAddr, rc::Rc};

use anydb_kv_shard::ShardErr;
use anydb_net::Shutdown;
use anydb_spi_cluster::{LeaseGrant, MemberState};
use anydb_spi_type::{NodeId, ShardId};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_exec::{Either, select, sleep, try_now_ns};
use memento_hash::NodeRing;

use super::{AcqEpochRes, AcqWaiter};
use crate::{
  error::{Error, Result},
  server::{
    node_kv::{AcquireErr, KvNodeMesh},
    node_kv_dispatch::dispatch::NodeShardMgr,
    node_topo::{
      SeedConnCache, select_drain_successor_from_members, sync_shard_grant_to_seeds_cached,
      sync_shard_redirect_to_seeds_cached,
    },
  },
};

const ACQ_TOPO_SYNC_WAIT: Duration = Duration::from_millis(500);

pub(super) type GrantReply = MAsyncTx<mpmc::One<Result<u64>>>;

#[derive(Clone, Copy)]
pub(super) enum GrantSyncOp {
  Upsert,
  Remove,
  Redirect { target_owner: u64 },
}

/// One pending seed grant update: the grant, sync operation, and its reply channel.
pub(super) type GrantUpdate = (LeaseGrant, GrantSyncOp, Option<GrantReply>);

/// Per-shard pending seed updates preserving an unflushed `Upsert` ahead of a `Redirect`.
#[derive(Default)]
pub(super) struct PendingShard {
  upsert: Option<GrantUpdate>,
  tail: Option<GrantUpdate>,
}

impl PendingShard {
  fn is_empty(&self) -> bool {
    self.upsert.is_none() && self.tail.is_none()
  }
}

pub(super) type PendingGrant = Rc<RefCell<BTreeMap<u64, PendingShard>>>;

pub(super) struct GrantOutbox(pub(super) PendingGrant, pub(super) MAsyncTx<mpmc::Ring<()>>);

fn supersede_grant_reply(reply: Option<GrantReply>) {
  let Some(reply) = reply else { return };
  let _ = reply.try_send(Err(Error::Server(String::from("grant removal superseded"))));
}

impl GrantOutbox {
  // Only the lease actor queues changes, and a coalesced wake still covers every dirty shard.
  pub(super) fn queue(&self, grant: LeaseGrant, op: GrantSyncOp, reply: Option<GrantReply>) {
    let update = (grant, op, reply);
    let mut map = self.0.borrow_mut();
    let entry = map.entry(grant.shard.0).or_default();
    match op {
      GrantSyncOp::Upsert => {
        supersede_grant_reply(entry.upsert.take().and_then(|u| u.2));
        supersede_grant_reply(entry.tail.take().and_then(|t| t.2));
        entry.upsert = Some(update);
      }
      GrantSyncOp::Redirect { .. } => {
        let same_upsert = entry
          .upsert
          .as_ref()
          .is_some_and(|(up, ..)| up.owner == grant.owner && up.epoch == grant.epoch);
        if !same_upsert {
          supersede_grant_reply(entry.upsert.take().and_then(|u| u.2));
        }
        supersede_grant_reply(entry.tail.take().and_then(|t| t.2));
        entry.tail = Some(update);
      }
      GrantSyncOp::Remove => {
        supersede_grant_reply(entry.upsert.take().and_then(|u| u.2));
        supersede_grant_reply(entry.tail.take().and_then(|t| t.2));
        entry.tail = Some(update);
      }
    }
    drop(map);
    let _ = self.1.try_send(());
  }
}

pub(super) fn fail_grant_reply(reply: Option<GrantReply>) {
  let Some(reply) = reply else { return };
  let _ = reply.try_send(Err(Error::Stopped));
}

fn fail_pending_grants(pending: &PendingGrant) {
  for (_, entry) in mem::take(&mut *pending.borrow_mut()) {
    if let Some(upsert) = entry.upsert {
      fail_grant_reply(upsert.2);
    }
    if let Some(tail) = entry.tail {
      fail_grant_reply(tail.2);
    }
  }
}

fn pop_next_update(pending: &PendingGrant, sid: u64) -> Option<GrantUpdate> {
  let mut map = pending.borrow_mut();
  let entry = map.get_mut(&sid)?;
  let next = if let Some(upsert) = entry.upsert.take() {
    upsert
  } else {
    entry.tail.take()?
  };
  if entry.is_empty() {
    map.remove(&sid);
  }
  Some(next)
}

fn requeue_failed_update(pending: &PendingGrant, sid: u64, update: GrantUpdate) {
  let mut map = pending.borrow_mut();
  let entry = map.entry(sid).or_default();
  match update.1 {
    GrantSyncOp::Upsert => {
      if entry.upsert.is_some() {
        return;
      }
      let keep_ahead_of_redirect = matches!(
        &entry.tail,
        Some((tail_grant, GrantSyncOp::Redirect { .. }, _))
          if tail_grant.owner == update.0.owner && tail_grant.epoch == update.0.epoch
      );
      if entry.tail.is_none() || keep_ahead_of_redirect {
        entry.upsert = Some(update);
      }
    }
    GrantSyncOp::Redirect { .. } | GrantSyncOp::Remove => {
      if entry.is_empty() {
        entry.tail = Some(update);
      }
    }
  }
}

pub(super) async fn run_grant_sync(
  pending: PendingGrant,
  wake: MAsyncRx<mpmc::Ring<()>>,
  seed_li: &[SocketAddr],
  core_idx: usize,
  mesh: &KvNodeMesh,
  stop: &Shutdown,
) {
  let (peer_mtls, endpoints) = mesh.cloned_peer_mtls();
  let mut cache = SeedConnCache::new().with_peer_mtls(peer_mtls, endpoints);
  let mut retry_ms = 50;
  loop {
    let ready = async {
      if pending.borrow().is_empty() {
        retry_ms = 50;
        wake.recv().await.is_ok()
      } else {
        match select(wake.recv(), sleep(Duration::from_millis(retry_ms))).await {
          Either::Left(res) => res.is_ok(),
          Either::Right(()) => {
            retry_ms = (retry_ms * 2).min(1_000);
            true
          }
        }
      }
    };
    if !matches!(select(stop.wait(), ready).await, Either::Right(true)) {
      fail_pending_grants(&pending);
      break;
    }
    while wake.try_recv().is_ok() {}
    let shard_li = pending.borrow().keys().copied().collect::<Vec<_>>();
    for sid in shard_li {
      while let Some(mut update) = pop_next_update(&pending, sid) {
        let grant = update.0;
        let op = update.1;
        let Either::Right(result) = select(stop.wait(), async {
          match op {
            GrantSyncOp::Upsert => {
              sync_shard_grant_to_seeds_cached(
                &mut cache,
                seed_li,
                core_idx,
                (sid, grant.owner.0, grant.epoch.0),
                false,
              )
              .await
            }
            GrantSyncOp::Remove => {
              sync_shard_grant_to_seeds_cached(
                &mut cache,
                seed_li,
                core_idx,
                (sid, grant.owner.0, grant.epoch.0),
                true,
              )
              .await
            }
            GrantSyncOp::Redirect { target_owner } => {
              sync_shard_redirect_to_seeds_cached(
                &mut cache,
                seed_li,
                core_idx,
                (sid, grant.owner.0, grant.epoch.0),
                target_owner,
              )
              .await
            }
          }
        })
        .await
        else {
          // A shutting down sync loop must answer the reply it already accepted.
          fail_grant_reply(update.2.take());
          fail_pending_grants(&pending);
          return;
        };
        let reply = update.2.take();
        let mut retry_later = false;
        let outcome = match result {
          Ok((sc, snap)) => {
            retry_ms = 50;
            mesh.topo.merge_snapshot(sc, snap).await;
            mesh.notify_all_commit_wakes();
            Ok(grant.epoch.0)
          }
          Err(Error::Invalid(msg)) => {
            cache.clear();
            log::warn!("shard {sid} core {core_idx} topology sync rejected: {msg}");
            Err(Error::Invalid(msg))
          }
          Err(err) => {
            // A newer local transition, such as a revoke or reacquisition, supersedes this retry.
            requeue_failed_update(&pending, sid, update);
            cache.clear();
            log::debug!("shard {sid} core {core_idx} topology sync pending: {err}");
            retry_later = true;
            Err(err)
          }
        };
        if let Some(tx) = reply {
          let _ = tx.try_send(outcome);
        }
        if retry_later {
          break;
        }
      }
    }
  }
  cache.clear();
}

/// Validates that `shard` drained off `expected_owner` has an eligible successor before revoke.
pub(super) async fn validate_drain_redirect(
  mesh: &KvNodeMesh,
  stop: &Shutdown,
  shard: u64,
  expected_owner: u64,
  explicit_target: Option<u64>,
) -> Result<()> {
  let snap = match select(stop.wait(), mesh.topo.snapshot()).await {
    Either::Left(()) => {
      return Err(Error::Invalid(String::from(
        "shard drain interrupted before topology check",
      )));
    }
    Either::Right(Ok((_, snap))) => snap,
    Either::Right(Err(err)) => {
      return Err(Error::Invalid(format!(
        "shard {shard} drain topology lookup failed: {err}"
      )));
    }
  };
  let ring_owner = snap.ring.as_ref().and_then(|ring_snap| {
    NodeRing::from_snapshot(ring_snap)
      .ok()
      .map(|r| NodeId(r.route_shard(memento_hash::ShardId(shard)).0))
  });
  select_drain_successor_from_members(
    ShardId::new(shard),
    NodeId::new(expected_owner),
    explicit_target.map(NodeId::new),
    ring_owner,
    &snap.member_li,
  )?;
  Ok(())
}

pub(super) fn acq_unavailable(shard_id: u64, detail: &str) -> AcquireErr {
  AcquireErr::Unavailable {
    shard_id,
    detail: String::from(detail),
  }
}

pub(super) fn acq_fenced(shard_id: u64, detail: &str) -> AcquireErr {
  AcquireErr::Fenced {
    shard_id,
    detail: String::from(detail),
  }
}

pub(super) fn fail_fenced(reply: AcqWaiter, shard_id: u64, detail: &str) {
  let _ = reply.try_send(Err(acq_fenced(shard_id, detail)));
}

pub(super) fn fail_invalid(reply: GrantReply, msg: String) {
  let _ = reply.try_send(Err(Error::Invalid(msg)));
}

pub(super) fn reply_acq_waiters(waiters: Vec<AcqWaiter>, res: &AcqEpochRes) {
  for tx in waiters {
    let _ = tx.try_send(res.clone());
  }
}

pub(super) fn live_lease(mgr: &NodeShardMgr, grant: LeaseGrant) -> bool {
  let lease = mgr.lease(grant.shard);
  mgr.engine_live(grant.shard).is_ok() && lease.is_some_and(|l| l.epoch == grant.epoch)
}

/// Local lease at `grant.epoch` is held and marked draining for graceful handoff.
pub(super) fn lease_draining(mgr: &NodeShardMgr, grant: LeaseGrant) -> bool {
  mgr
    .lease(grant.shard)
    .is_some_and(|lease| lease.epoch == grant.epoch)
    && matches!(mgr.engine_live(grant.shard), Err(ShardErr::Draining(_)))
}

/// Returns `true` when `err` is `HeldByPeer` for a member already marked `Draining`.
pub(super) async fn peer_is_draining(mesh: &KvNodeMesh, err: &AcquireErr) -> bool {
  let AcquireErr::HeldByPeer { owner, .. } = err else {
    return false;
  };
  mesh.topo.snapshot().await.is_ok_and(|(_, snap)| {
    snap
      .member_li
      .iter()
      .any(|m| m.id == NodeId(*owner) && m.state == MemberState::Draining)
  })
}

/// Waits for the shared topology to publish `grant`, bounded by `ACQ_TOPO_SYNC_WAIT`.
pub(super) async fn wait_acq_topo_sync(mesh: &KvNodeMesh, grant: LeaseGrant, stop: &Shutdown) {
  let Ok(start_ns) = try_now_ns() else {
    return;
  };
  let deadline_ns =
    start_ns.saturating_add(u64::try_from(ACQ_TOPO_SYNC_WAIT.as_nanos()).unwrap_or(u64::MAX));
  let Ok((_, snap)) = mesh.topo.snapshot().await else {
    return;
  };
  let mut seen_ver = snap.ver.0;
  loop {
    if matches!(
      mesh.topo.shard_owner(grant.shard).await,
      Ok(Some((owner, Some(epoch)))) if owner == grant.owner && epoch == grant.epoch
    ) {
      return;
    }
    let rem = Duration::from_nanos(deadline_ns.saturating_sub(try_now_ns().unwrap_or(deadline_ns)));
    if rem.is_zero() || stop.hit() {
      return;
    }
    if matches!(
      select(stop.wait(), mesh.topo.wait_for_update(seen_ver, rem)).await,
      Either::Left(())
    ) {
      return;
    }
    let Ok((_, snap)) = mesh.topo.snapshot().await else {
      return;
    };
    seen_ver = snap.ver.0;
  }
}
