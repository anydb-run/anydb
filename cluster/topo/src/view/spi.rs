//! `anydb_spi_cluster::TopoSpi` adapter for [`TopoView`].

use anydb_spi_cluster::{
  ClusterTopo, DriverResult, MemberInfo as SpiMemberInfo, MemberState as SpiMemberState, TopoSpi,
};
use anydb_spi_type::{DeadlineMs, Epoch as SpiEpoch, NodeId as SpiNodeId};
use memento_hash::NodeId;

use crate::{
  types::{MemberInfo, MemberState},
  view::TopoView,
};

fn map_member_state(state: MemberState) -> SpiMemberState {
  match state {
    MemberState::Joining => SpiMemberState::Joining,
    MemberState::Active => SpiMemberState::Active,
    MemberState::Draining => SpiMemberState::Draining,
    MemberState::Down => SpiMemberState::Down,
  }
}

fn map_member_info(info: &MemberInfo) -> SpiMemberInfo {
  SpiMemberInfo {
    id: SpiNodeId(info.id.0),
    addr: info.addr.clone(),
    state: map_member_state(info.state),
    epoch: SpiEpoch(info.epoch.0),
    last_seen_ms: DeadlineMs(info.last_seen_ms),
  }
}

impl TopoSpi for TopoView {
  async fn get_topo(&self) -> DriverResult<ClusterTopo> {
    let mut member_li: Vec<SpiMemberInfo> =
      self.member_map.values().map(map_member_info).collect();
    member_li.sort_unstable_by_key(|member| member.id);
    let epoch = self.epoch.0;
    Ok(ClusterTopo {
      ver: epoch,
      epoch: SpiEpoch(epoch),
      member_li,
    })
  }

  async fn member(&self, id: SpiNodeId) -> DriverResult<Option<SpiMemberInfo>> {
    Ok(self.member_map.get(&NodeId(id.0)).map(map_member_info))
  }

  #[inline]
  fn topo_ver(&self) -> u64 {
    self.epoch.0
  }
}
