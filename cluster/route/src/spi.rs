//! `anydb_spi_cluster::RouteSpi` adapter for [`ClusterRouter`].

use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoErr};
use anydb_spi_cluster::{DriverErr, DriverResult, RouteDecision, RoutePriority, RouteSpi};
use anydb_spi_obj::Epoch;
use anydb_spi_type::{Epoch as SpiEpoch, NodeId as SpiNodeId, ShardId as SpiShardId};
use memento_hash::{NodeId, ShardId};

use crate::{
  error::RouteErr,
  router::{ClusterRouter, RouteSource, RouteTarget},
};

fn map_topo_err(err: TopoErr) -> DriverErr {
  match err {
    TopoErr::StaleEpoch { current, incoming } => DriverErr::StaleEpoch {
      expected: SpiEpoch(current.0),
      actual: SpiEpoch(incoming.0),
    },
    TopoErr::MemberNotFound(id) => DriverErr::NotFound(format!("member {id} not found").into()),
    other => DriverErr::Internal(other.to_string().into()),
  }
}

fn map_route_err(err: RouteErr, current_epoch: Epoch) -> DriverErr {
  match err {
    RouteErr::NoActiveNode => DriverErr::NotFound("no active node available for routing".into()),
    RouteErr::StaleEpoch { expected, .. } => DriverErr::StaleEpoch {
      expected: SpiEpoch(expected.0),
      actual: SpiEpoch(current_epoch.0),
    },
    RouteErr::Topo(topo_err) => map_topo_err(topo_err),
    other => DriverErr::Internal(other.to_string().into()),
  }
}

fn map_target(target: RouteTarget) -> (RouteDecision, RoutePriority) {
  let shard = SpiShardId(target.shard.0);
  let decision = if target.is_local {
    RouteDecision::Local(shard)
  } else {
    RouteDecision::Remote {
      shard,
      leader: SpiNodeId(target.owner.0),
      epoch: SpiEpoch(target.epoch.0),
    }
  };
  let prio = match target.source {
    RouteSource::PrefixOverride => RoutePriority::PrefixOverride,
    RouteSource::ShardOverride => RoutePriority::ShardOverride,
    RouteSource::DefaultHash => RoutePriority::DefaultHash,
  };
  (decision, prio)
}

impl RouteSpi for ClusterRouter {
  async fn route_key(&self, key: &[u8]) -> DriverResult<(RouteDecision, RoutePriority)> {
    let target = self
      .route(key, 0)
      .map_err(|err| map_route_err(err, self.topo.epoch()))?;
    Ok(map_target(target))
  }

  async fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    leader: SpiNodeId,
    epoch: SpiEpoch,
  ) -> DriverResult<()> {
    let entry = OwnerOverride {
      owner: NodeId(leader.0),
      epoch: Epoch(epoch.0),
      expire_ms: None,
      reason: OverrideReason::HotSplit,
    };
    self
      .topo
      .set_prefix_override_at_epoch(prefix.to_vec(), entry)
      .map_err(map_topo_err)?;
    Ok(())
  }

  async fn set_shard_override(
    &mut self,
    shard: SpiShardId,
    leader: SpiNodeId,
    epoch: SpiEpoch,
  ) -> DriverResult<()> {
    let entry = OwnerOverride {
      owner: NodeId(leader.0),
      epoch: Epoch(epoch.0),
      expire_ms: None,
      reason: OverrideReason::Failover,
    };
    self
      .topo
      .set_shard_override_at_epoch(ShardId(shard.0), entry)
      .map_err(map_topo_err)?;
    Ok(())
  }

  async fn clear_override(
    &mut self,
    prefix: Option<&[u8]>,
    shard: Option<SpiShardId>,
  ) -> DriverResult<()> {
    if let Some(raw_prefix) = prefix {
      self
        .topo
        .clear_prefix_override(raw_prefix.to_vec())
        .map_err(map_topo_err)?;
    }
    if let Some(target_shard) = shard {
      self
        .topo
        .clear_shard_override(ShardId(target_shard.0))
        .map_err(map_topo_err)?;
    }
    Ok(())
  }
}
