//! Startup announcement grant sanitization and post-activation grant publishing.

use core::time::Duration;
use std::net::SocketAddr;

use anydb_cluster_topo::TopoSnapshot;
use anydb_net::Shutdown;
use anydb_spi_cluster::MemberState;
use anydb_spi_type::{NodeId, ShardId};

use super::{SeedConnCache, seeds::SeedRetry, sync_shard_grant_to_seeds_cached};
use crate::{
  error::{Error, Result},
  server::{node_kv::KvNodeMesh, node_topo::WireShardGrant},
};

/// Shared budget for publishing all deferred startup grants after activation.
const STARTUP_GRANT_RETRY_BUDGET: Duration = Duration::from_secs(10);

/// Startup grants split by when they may reach the witness topology.
pub struct StartupGrants {
  /// Grants safe to carry in the activation announcement itself.
  pub carry: Vec<WireShardGrant>,
  /// Grants published only after the member is active at its new incarnation.
  pub deferred: Vec<WireShardGrant>,
}

fn is_current_grant(snap: &TopoSnapshot, grant: WireShardGrant) -> bool {
  let shard = ShardId::new(grant.shard_id);
  let overridden = snap
    .shard_override_li
    .iter()
    .any(|&(s, ov, _)| s == shard && ov.epoch.0 >= grant.epoch);
  let watermark = snap
    .shard_max_epoch_li
    .iter()
    .any(|&(s, epoch)| s == shard && epoch.0 >= grant.epoch);
  !overridden && !watermark
}

fn grant_published(snap: &TopoSnapshot, shard: ShardId, owner: NodeId, epoch: u64) -> bool {
  snap
    .shard_override_li
    .iter()
    .any(|&(s, ov, _)| s == shard && ov.owner == owner && ov.epoch.0 == epoch)
}

fn grant_superseded(snap: &TopoSnapshot, shard: ShardId, owner: NodeId, epoch: u64) -> bool {
  let overridden = snap.shard_override_li.iter().any(|&(s, ov, _)| {
    s == shard && (ov.epoch.0 > epoch || (ov.epoch.0 == epoch && ov.owner != owner))
  });
  let watermark = snap
    .shard_max_epoch_li
    .iter()
    .any(|&(s, max_epoch)| s == shard && max_epoch.0 >= epoch);
  overridden || watermark
}

/// Splits startup grants into announcement-carried and post-activation grants.
///
/// Grants whose epoch is not ahead of the published topology state belong to a previous
/// incarnation and are dropped. A witness rejects announcements that carry grants while
/// the member incarnation advances, so surviving grants are carried only when the snapshot
/// already marks this member active at `incarnation`; otherwise they are deferred until
/// after the activation announcement is committed.
pub fn split_startup_grants(
  snap: &TopoSnapshot,
  node_id: NodeId,
  incarnation: u64,
  grant_li: &[WireShardGrant],
) -> StartupGrants {
  let fresh = grant_li
    .iter()
    .copied()
    .filter(|grant| grant.owner == node_id.0 && grant.epoch != 0)
    .filter(|grant| is_current_grant(snap, *grant))
    .collect::<Vec<_>>();
  let active = snap.member_li.iter().any(|member| {
    member.id == node_id && member.incarnation == incarnation && member.state == MemberState::Active
  });
  if active {
    StartupGrants {
      carry: fresh,
      deferred: Vec::new(),
    }
  } else {
    StartupGrants {
      carry: Vec::new(),
      deferred: fresh,
    }
  }
}

/// Publishes deferred startup grants after the member is active at its new incarnation.
///
/// All grants share one bounded retry budget. A grant that the witness topology already holds
/// at a higher epoch or under another owner is treated as superseded and skipped, so an active
/// node restarting at a new incarnation never fails on stale grant state.
pub async fn publish_startup_grants(
  seed_addr_li: &[SocketAddr],
  core_idx: usize,
  grants: &[WireShardGrant],
  mesh: &KvNodeMesh,
  stop: &Shutdown,
) -> Result<()> {
  if grants.is_empty() {
    return Ok(());
  }
  let (peer_mtls, endpoints) = mesh.cloned_peer_mtls();
  let mut cache = SeedConnCache::new().with_peer_mtls(peer_mtls, endpoints);
  let mut retry = SeedRetry::new(STARTUP_GRANT_RETRY_BUDGET);
  for grant in grants {
    let (shard_id, owner, epoch) = (grant.shard_id, grant.owner, grant.epoch);
    let shard = ShardId::new(shard_id);
    let owner_id = NodeId::new(owner);
    loop {
      cache.fail_until.clear();
      let fut = sync_shard_grant_to_seeds_cached(
        &mut cache,
        seed_addr_li,
        core_idx,
        (shard_id, owner, epoch),
        false,
      );
      let Some((sc, snap)) = retry.step("startup grant", stop, fut).await? else {
        continue;
      };
      let published = grant_published(&snap, shard, owner_id, epoch);
      let superseded = !published && grant_superseded(&snap, shard, owner_id, epoch);
      mesh.topo.merge_snapshot(sc, snap).await;
      if published || superseded {
        break;
      }
      return Err(Error::Invalid(format!(
        "startup grant for shard {shard_id} epoch {epoch} was not published"
      )));
    }
  }
  Ok(())
}
