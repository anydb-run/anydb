//! `anydb_spi_cluster` adapters (`RouteSpi`, `RouteOverrideSpi`, `TopoSpi`, `TopoMutationSpi`) for [`ClusterRouter`].

use std::rc::Rc;

use anydb_cluster_topo::map_topo_err;
use anydb_spi_cluster::{
  ClusterTopo, DriverErr, DriverResult, MemberCmd, MemberInfo, OverrideLease, OverrideTarget,
  RouteDecision, RouteOverrideSpi, RoutePriority, RouteSpi, TopoMutationSpi, TopoSpi,
};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId, TopoVer};

use crate::{
  error::RouteErr,
  router::{ClusterRouter, RouteSource, RouteTarget},
};

fn map_route_err(err: RouteErr) -> DriverErr {
  match err {
    RouteErr::NoActiveNode => DriverErr::NotFound("no active node available for routing".into()),
    RouteErr::NotRoutable(id) => DriverErr::NotRoutable(id),
    RouteErr::InvalidShardCount | RouteErr::InvalidColocationKey => {
      DriverErr::InvalidInput(err.to_string().into())
    }
    RouteErr::StaleEpoch { hint_owner, .. } => DriverErr::NotLeader { hint: hint_owner },
    RouteErr::RetryExhausted { .. } => DriverErr::NoQuorum,
    RouteErr::Transport { detail, .. } => DriverErr::Io(detail),
    RouteErr::Topo(topo_err) => map_topo_err(topo_err),
    RouteErr::Hash(hash_err) => DriverErr::InvalidInput(hash_err.to_string().into()),
  }
}

fn map_target(target: RouteTarget) -> (RouteDecision, RoutePriority) {
  let decision = RouteDecision {
    shard: target.shard,
    owner: target.owner,
    route_ver: target.route_ver,
    shard_epoch: target.shard_epoch,
    is_local: target.is_local,
  };
  let prio = match target.source {
    RouteSource::PrefixOverride => RoutePriority::PrefixOverride,
    RouteSource::ShardOverride | RouteSource::ShardHint => RoutePriority::ShardOverride,
    RouteSource::DefaultHash => RoutePriority::DefaultHash,
  };
  (decision, prio)
}

impl TopoSpi for ClusterRouter {
  #[inline]
  fn snapshot(&self) -> Rc<ClusterTopo> {
    TopoSpi::snapshot(&self.topo)
  }

  #[inline]
  fn member(&self, id: NodeId) -> Option<&MemberInfo> {
    TopoSpi::member(&self.topo, id)
  }

  #[inline]
  fn topo_ver(&self) -> TopoVer {
    TopoSpi::topo_ver(&self.topo)
  }
}

impl TopoMutationSpi for ClusterRouter {
  #[inline]
  fn apply_member_cmd(&mut self, cmd: MemberCmd) -> DriverResult<TopoVer> {
    let ver = self.topo.apply_member_cmd(cmd)?;
    self.invalidate_bucket_table();
    Ok(ver)
  }

  #[inline]
  fn heartbeat(
    &mut self,
    node_id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> DriverResult<()> {
    self.topo.heartbeat(node_id, incarnation, now_ms)
  }
}

impl RouteSpi for ClusterRouter {
  fn route_key(
    &self,
    key: &[u8],
    now_ms: DeadlineMs,
  ) -> DriverResult<(RouteDecision, RoutePriority)> {
    let target = self.route(key, now_ms).map_err(map_route_err)?;
    Ok(map_target(target))
  }
}

impl RouteOverrideSpi for ClusterRouter {
  #[inline]
  fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    target_shard: ShardId,
    lease: OverrideLease,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    let ver = RouteOverrideSpi::set_prefix_override(
      &mut self.topo,
      prefix,
      target_shard,
      lease,
      expected_ver,
    )?;
    self.invalidate_bucket_table();
    Ok(ver)
  }

  #[inline]
  fn set_shard_override(
    &mut self,
    shard: ShardId,
    lease: OverrideLease,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    let ver = RouteOverrideSpi::set_shard_override(&mut self.topo, shard, lease, expected_ver)?;
    self.invalidate_bucket_table();
    Ok(ver)
  }

  #[inline]
  fn clear_override(
    &mut self,
    target: OverrideTarget<'_>,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    let ver = RouteOverrideSpi::clear_override(&mut self.topo, target, expected_ver)?;
    self.invalidate_bucket_table();
    Ok(ver)
  }
}
