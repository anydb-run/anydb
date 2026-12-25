//! Graceful shutdown lease detachment and bounded witness revocation.

use core::time::Duration;
use std::{collections::BTreeMap, net::SocketAddr, time::Instant};

use anydb_cluster_topo::TopoSnapshot;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi, MemberState};
use anydb_spi_type::{NodeId, ShardId};
use hio::time::timeout;

use super::{
  super::{
    node_kv::KvNodeMesh,
    node_topo::{MemberUpdate, TopoAnnounceReq},
    node_topo_sync::{SeedConnCache, announce_drain_to_seeds},
  },
  dispatch::NodeShardMgr,
};

const SHUTDOWN_REVOKE_BUDGET: Duration = Duration::from_millis(800);
const SHUTDOWN_DRAIN_BUDGET: Duration = Duration::from_millis(1_000);

pub(super) async fn revoke_grants_on_shutdown<L: LeaseSpi + Clone>(
  mgr: &NodeShardMgr,
  mesh: &KvNodeMesh,
  lease_client: &L,
  grants: BTreeMap<u64, LeaseGrant>,
) {
  if grants.is_empty() {
    return;
  }
  let dl = Instant::now() + SHUTDOWN_REVOKE_BUDGET;
  for (sid, grant) in grants {
    mgr.remove_held_if_revoked(ShardId::new(sid), grant.epoch);
    mesh.mark_shard_drained(sid).await;
    let rem = dl.saturating_duration_since(Instant::now());
    if rem.is_zero() {
      continue;
    }
    let mut client = lease_client.clone();
    match timeout(rem, client.revoke(grant)).await {
      Ok(Ok(()))
      | Ok(Err(DriverErr::LeaseExpired | DriverErr::StaleEpoch { .. } | DriverErr::NotFound(_))) => {
      }
      Ok(Err(err)) => {
        log::debug!("shard {sid} shutdown lease revoke failed: {err}");
      }
      Err(_) => {
        log::warn!("shard {sid} shutdown lease revoke timed out");
      }
    }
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
      Err(_) => return,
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
    let mut seed_cache = SeedConnCache::new();
    let _ = timeout(
      SHUTDOWN_DRAIN_BUDGET,
      announce_drain_to_seeds(&mut seed_cache, seed_li, core_idx, &req),
    )
    .await;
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
    let _ = timeout(
      SHUTDOWN_DRAIN_BUDGET,
      mesh.topo.authoritative_announce(update, Vec::new(), sc),
    )
    .await;
  }
}
