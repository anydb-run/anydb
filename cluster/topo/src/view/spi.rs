//! `anydb_spi_cluster` adapters (`TopoSpi`, `TopoMutationSpi`, `RouteOverrideSpi`) for [`TopoView`].

use std::rc::Rc;

use anydb_spi_cluster::{
  ClusterTopo, DriverErr, DriverResult, MemberCmd, MemberInfo, OverrideLease, OverrideTarget,
  RouteOverrideSpi, TopoMutationSpi, TopoSpi,
};
use anydb_spi_type::{DeadlineMs, NodeId, ShardId, TopoVer};

use crate::{
  error::TopoErr,
  types::{OverrideReason, OwnerOverride},
  view::TopoView,
};

/// Maps [`TopoErr`] into structured [`DriverErr`].
pub fn map_topo_err(err: TopoErr) -> DriverErr {
  match err {
    TopoErr::StaleEpoch { current, incoming } => DriverErr::StaleEpoch {
      expected: current,
      actual: incoming,
    },
    TopoErr::StaleVer { current, incoming } => DriverErr::StaleVer {
      expected: current,
      actual: incoming,
    },
    TopoErr::MemberNotFound(id) => DriverErr::NotFound(format!("member {id} not found").into()),
    TopoErr::OverrideNotFound => DriverErr::NotFound("override target not found".into()),
    TopoErr::EmptyPrefix
    | TopoErr::InvalidEndpoint(_)
    | TopoErr::MemberDown(_)
    | TopoErr::InvalidOverride(_)
    | TopoErr::StaleIncarnation { .. }
    | TopoErr::InvalidTransition { .. }
    | TopoErr::InvalidRole(_) => DriverErr::InvalidInput(err.to_string().into()),
    other => DriverErr::Internal(other.to_string().into()),
  }
}

impl TopoSpi for TopoView {
  #[inline]
  fn snapshot(&self) -> Rc<ClusterTopo> {
    self.cluster_topo()
  }

  #[inline]
  fn member(&self, id: NodeId) -> Option<&MemberInfo> {
    self.member_map.get(&id)
  }

  #[inline]
  fn topo_ver(&self) -> TopoVer {
    self.ver
  }
}

impl TopoMutationSpi for TopoView {
  fn apply_member_cmd(&mut self, cmd: MemberCmd) -> DriverResult<TopoVer> {
    let ver = match cmd {
      MemberCmd::Join {
        node_id,
        incarnation,
        locality,
        endpoint_li,
        roles,
        now_ms,
      } => self
        .join_member_in_locality(node_id, incarnation, (locality, endpoint_li), roles, now_ms)
        .map(|d| d.ver),
      MemberCmd::UpdateEndpoints {
        node_id,
        incarnation,
        endpoint_li,
        expected_ver,
        now_ms,
      } => self
        .update_endpoints(node_id, incarnation, endpoint_li, expected_ver, now_ms)
        .map(|opt| opt.map_or_else(|| self.ver(), |d| d.ver)),
      MemberCmd::Activate {
        node_id,
        incarnation,
        ready_roles,
        now_ms,
      } => self
        .activate_member(node_id, incarnation, ready_roles, now_ms)
        .map(|d| d.ver),
      MemberCmd::BeginDrain {
        node_id,
        incarnation,
        now_ms,
      } => self
        .begin_drain(node_id, incarnation, now_ms)
        .map(|d| d.ver),
      MemberCmd::MarkDown {
        node_id,
        incarnation,
        now_ms,
      } => self.mark_down(node_id, incarnation, now_ms).map(|d| d.ver),
    }
    .map_err(map_topo_err)?;
    Ok(ver)
  }

  fn heartbeat(
    &mut self,
    node_id: NodeId,
    incarnation: u64,
    now_ms: DeadlineMs,
  ) -> DriverResult<()> {
    self
      .heartbeat_member(node_id, incarnation, now_ms)
      .map_err(map_topo_err)
  }
}

impl RouteOverrideSpi for TopoView {
  fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    target_shard: ShardId,
    lease: OverrideLease,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    let entry = OwnerOverride {
      owner: lease.owner,
      epoch: lease.epoch,
      expire_ms: lease.expire_ms,
      reason: OverrideReason::HotSplit,
    };
    let delta = self
      .set_prefix_override_at_ver(prefix.to_vec(), target_shard, entry, expected_ver)
      .map_err(map_topo_err)?;
    Ok(delta.ver)
  }

  fn set_shard_override(
    &mut self,
    shard: ShardId,
    lease: OverrideLease,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    let entry = OwnerOverride {
      owner: lease.owner,
      epoch: lease.epoch,
      expire_ms: lease.expire_ms,
      reason: OverrideReason::Failover,
    };
    let delta = self
      .set_shard_override_at_ver(shard, entry, expected_ver)
      .map_err(map_topo_err)?;
    Ok(delta.ver)
  }

  fn clear_override(
    &mut self,
    target: OverrideTarget<'_>,
    expected_ver: TopoVer,
  ) -> DriverResult<TopoVer> {
    let delta = match target {
      OverrideTarget::Prefix(prefix) => self.clear_prefix_override(prefix.to_vec(), expected_ver),
      OverrideTarget::Shard(shard) => self.clear_shard_override(shard, expected_ver),
    }
    .map_err(map_topo_err)?;
    Ok(delta.ver)
  }
}
