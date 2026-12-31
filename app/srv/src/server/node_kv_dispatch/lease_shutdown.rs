//! Graceful shutdown lease detachment and bounded witness revocation.

use core::{cell::RefCell, time::Duration};
use std::{
  collections::{BTreeMap, VecDeque},
  net::SocketAddr,
  rc::Rc,
  time::Instant,
};

use anydb_cluster_topo::TopoSnapshot;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi, MemberState};
use anydb_spi_type::{NodeId, ShardId};
use hio_ctrl::ExpBackoff;
use hio_exec::{Deadline, sleep, timeout, timeout_at, try_spawn_local_in};

use super::{
  super::{
    node_kv::KvNodeMesh,
    node_topo::{MemberUpdate, TopoAnnounceReq},
    node_topo_sync::{SeedConnCache, announce_drain_to_seeds},
    sched::BACKGROUND_GROUP,
  },
  dispatch::NodeShardMgr,
};
use crate::error::Error;

const SHUTDOWN_REVOKE_BUDGET: Duration = Duration::from_millis(3_500);
const SHUTDOWN_DRAIN_BUDGET: Duration = Duration::from_millis(2_500);
const REVOKE_CONCURRENCY: usize = 8;
const REVOKE_RETRY_INIT: Duration = Duration::from_millis(25);
const REVOKE_RETRY_MAX: Duration = Duration::from_millis(150);

async fn revoke_one_grant<L: LeaseSpi>(client: &mut L, dl: Deadline, sid: u64, grant: LeaseGrant) {
  let mut backoff = ExpBackoff::from_duration(REVOKE_RETRY_INIT, REVOKE_RETRY_MAX).state();
  loop {
    match timeout_at(dl, client.revoke(grant)).await {
      Ok(Ok(()))
      | Ok(Err(
        DriverErr::Fenced
        | DriverErr::LeaseExpired
        | DriverErr::StaleEpoch { .. }
        | DriverErr::NotFound(_),
      )) => break,
      Ok(Err(err)) => {
        let rem = match dl {
          Deadline::Instant(end) => end.saturating_duration_since(Instant::now()),
          Deadline::Ns(_) => Duration::ZERO,
        };
        if rem.is_zero() {
          log::warn!("shard {sid} shutdown lease revoke failed at deadline: {err}");
          break;
        }
        log::debug!("shard {sid} shutdown lease revoke retrying: {err}");
        sleep(backoff.next_equal_jitter().min(rem)).await;
      }
      Err(_) => {
        log::warn!("shard {sid} shutdown lease revoke timed out");
        break;
      }
    }
  }
}

/// Inputs for [`shutdown_leases_and_drain`].
pub(super) struct ShutdownLeaseCtx<'a, L> {
  pub(super) core_idx: usize,
  pub(super) spi_node: NodeId,
  pub(super) mgr: &'a NodeShardMgr,
  pub(super) mesh: &'a KvNodeMesh,
  pub(super) lease_client: &'a L,
  pub(super) grants: BTreeMap<u64, LeaseGrant>,
  pub(super) seed_li: &'a [SocketAddr],
  pub(super) store_snap: Option<TopoSnapshot>,
}

/// Revokes all active leases on shutdown and marks this node `Draining` in topology.
pub(super) async fn shutdown_leases_and_drain<L: LeaseSpi + Clone + 'static>(
  ctx: ShutdownLeaseCtx<'_, L>,
) {
  announce_drain_on_shutdown(
    ctx.core_idx,
    ctx.spi_node,
    ctx.mesh,
    ctx.seed_li,
    ctx.store_snap,
  )
  .await;
  revoke_grants_on_shutdown(ctx.mgr, ctx.mesh, ctx.lease_client, ctx.grants).await;
}

pub async fn revoke_grants_on_shutdown<L: LeaseSpi + Clone + 'static>(
  mgr: &NodeShardMgr,
  mesh: &KvNodeMesh,
  lease_client: &L,
  grants: BTreeMap<u64, LeaseGrant>,
) {
  if grants.is_empty() {
    return;
  }
  let mut pending = VecDeque::with_capacity(grants.len());
  let dl = Deadline::Instant(Instant::now() + SHUTDOWN_REVOKE_BUDGET);
  for (sid, grant) in grants {
    mgr.remove_held_if_revoked(ShardId::new(sid), grant.epoch);
    let _ = timeout_at(dl, mesh.mark_shard_drained(sid, grant.epoch.0)).await;
    pending.push_back((sid, grant));
  }
  let queue = Rc::new(RefCell::new(pending));
  let worker_cnt = queue.borrow().len().min(REVOKE_CONCURRENCY);
  let mut handles = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let q = Rc::clone(&queue);
    let mut client = lease_client.clone();
    if let Ok(h) = try_spawn_local_in(BACKGROUND_GROUP, async move {
      loop {
        let next = q.borrow_mut().pop_front();
        let Some((sid, grant)) = next else {
          break;
        };
        revoke_one_grant(&mut client, dl, sid, grant).await;
      }
      Ok::<(), Error>(())
    }) {
      handles.push(h);
    }
  }
  if handles.is_empty() {
    let mut client = lease_client.clone();
    loop {
      let next = queue.borrow_mut().pop_front();
      let Some((sid, grant)) = next else {
        break;
      };
      revoke_one_grant(&mut client, dl, sid, grant).await;
    }
    return;
  }
  for h in handles {
    let _ = h.await;
  }
}

/// Marks this node `Draining` in cluster topology so peers stop routing to it.
pub(super) async fn announce_drain_on_shutdown(
  core_idx: usize,
  spi_node: NodeId,
  mesh: &KvNodeMesh,
  seed_li: &[SocketAddr],
  store_snap: Option<TopoSnapshot>,
) {
  if core_idx != 0 {
    return;
  }
  let (sc, snap) = match store_snap {
    Some(snap) => (0, snap),
    None => match mesh.topo.build_snapshot().await {
      Ok((_, sc, snap)) => (sc, snap),
      Err(err) => {
        log::warn!(
          "node {} shutdown drain announce snapshot failed: {err}",
          spi_node.0
        );
        return;
      }
    },
  };
  let Some(member) = snap
    .member_li
    .into_iter()
    .find(|m| m.id == spi_node && m.state == MemberState::Active)
  else {
    return;
  };
  if !seed_li.is_empty() {
    let req = TopoAnnounceReq {
      node_id: spi_node.0,
      incarnation: member.incarnation,
      locality: member.locality,
      endpoint_li: member.endpoint_li,
      role_bits: member.roles.raw(),
      ready_role_bits: member.ready_roles.raw(),
      active: false,
      shard_li: Vec::new(),
    };
    let (peer_mtls, endpoints) = mesh.cloned_peer_mtls();
    let mut seed_cache = SeedConnCache::new().with_peer_mtls(peer_mtls, endpoints);
    match timeout(
      SHUTDOWN_DRAIN_BUDGET,
      announce_drain_to_seeds(&mut seed_cache, seed_li, core_idx, &req),
    )
    .await
    {
      Ok(Ok(_)) => {}
      Ok(Err(err)) => log::warn!(
        "node {} shutdown drain announce to seeds failed: {err}",
        spi_node.0
      ),
      Err(_) => log::warn!(
        "node {} shutdown drain announce to seeds timed out",
        spi_node.0
      ),
    }
  } else {
    let update = MemberUpdate {
      id: spi_node,
      incarnation: member.incarnation,
      locality: member.locality,
      endpoint_li: member.endpoint_li,
      roles: member.roles,
      ready_roles: member.ready_roles,
      active: false,
    };
    match timeout(
      SHUTDOWN_DRAIN_BUDGET,
      mesh.topo.authoritative_announce(update, Vec::new(), sc),
    )
    .await
    {
      Ok(Ok(_)) => {}
      Ok(Err(err)) => log::warn!("node {} shutdown drain announce failed: {err}", spi_node.0),
      Err(_) => log::warn!("node {} shutdown drain announce timed out", spi_node.0),
    }
  }
}
