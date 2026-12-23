//! `anydb_spi_cluster` adapters (`TopoSpi`, `TopoMutationSpi`, `RouteOverrideSpi`) for [`TopoView`].

use std::rc::Rc;

use anydb_spi_cluster::{
  ClusterTopo, DriverErr, DriverResult, MemberCmd, MemberInfo, OverrideTarget, RouteOverrideSpi,
  TopoMutationSpi, TopoSpi, TopoWatch,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};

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
    TopoErr::MemberNotFound(id) => DriverErr::NotFound(format!("member {id} not found").into()),
    TopoErr::OverrideNotFound => DriverErr::NotFound("override target not found".into()),
    TopoErr::EmptyPrefix
    | TopoErr::EmptyAddr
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
  fn member(&self, id: NodeId) -> Option<MemberInfo> {
    self.member_map.get(&id).cloned()
  }

  #[inline]
  fn topo_ver(&self) -> TopoVer {
    self.ver
  }

  fn watch(&self, after: TopoVer) -> DriverResult<TopoWatch> {
    if after == self.ver {
      return Ok(TopoWatch::UpToDate(self.ver));
    }
    if let Some(deltas) = self.deltas_since(after) {
      let latest = deltas.last().map_or(self.ver, |d| d.ver);
      let delta_li = deltas.iter().map(|d| d.encode()).collect();
      return Ok(TopoWatch::Delta { latest, delta_li });
    }
    let snap = self.snapshot();
    Ok(TopoWatch::SnapshotRequired {
      ver: snap.ver,
      snapshot: snap.encode(),
    })
  }
}

impl TopoMutationSpi for TopoView {
  async fn apply_member_cmd(&mut self, cmd: MemberCmd) -> DriverResult<TopoVer> {
    let delta = match cmd {
      MemberCmd::Join {
        node_id,
        incarnation,
        addr,
        roles,
        now_ms,
      } => self.join_member(node_id, incarnation, &addr, roles, now_ms),
      MemberCmd::Activate {
        node_id,
        incarnation,
        ready_roles,
        now_ms,
      } => self.activate_member(node_id, incarnation, ready_roles, now_ms),
      MemberCmd::BeginDrain {
        node_id,
        incarnation,
        now_ms,
      } => self.begin_drain(node_id, incarnation, now_ms),
      MemberCmd::MarkDown {
        node_id,
        incarnation,
        now_ms,
      } => self.mark_down(node_id, incarnation, now_ms),
    }
    .map_err(map_topo_err)?;
    Ok(delta.ver)
  }

  async fn heartbeat(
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
  async fn set_prefix_override(
    &mut self,
    prefix: &[u8],
    target_shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expire_ms: Option<DeadlineMs>,
  ) -> DriverResult<TopoVer> {
    let entry = OwnerOverride {
      owner,
      epoch,
      expire_ms,
      reason: OverrideReason::HotSplit,
    };
    let delta = self
      .set_prefix_override_at_epoch(prefix.to_vec(), target_shard, entry)
      .map_err(map_topo_err)?;
    Ok(delta.ver)
  }

  async fn set_shard_override(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expire_ms: Option<DeadlineMs>,
  ) -> DriverResult<TopoVer> {
    let entry = OwnerOverride {
      owner,
      epoch,
      expire_ms,
      reason: OverrideReason::Failover,
    };
    let delta = self
      .set_shard_override_at_epoch(shard, entry)
      .map_err(map_topo_err)?;
    Ok(delta.ver)
  }

  async fn clear_override(
    &mut self,
    target: OverrideTarget<'_>,
    expected_epoch: Epoch,
  ) -> DriverResult<TopoVer> {
    let delta = match target {
      OverrideTarget::Prefix(prefix) => self.clear_prefix_override(prefix.to_vec(), expected_epoch),
      OverrideTarget::Shard(shard) => self.clear_shard_override(shard, expected_epoch),
    }
    .map_err(map_topo_err)?;
    Ok(delta.ver)
  }
}
