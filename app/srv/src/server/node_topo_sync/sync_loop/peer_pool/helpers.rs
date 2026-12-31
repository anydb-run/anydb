//! Endpoint and dial helpers shared by peer pool synchronization.

use core::{cmp::Reverse, fmt::Display, pin::pin, time::Duration};
use std::{cell::RefCell, net::SocketAddr, rc::Rc};

use anydb_cluster_topo::TopoSnapshot;
use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet, NodeId, PlaneMask};
use hio_exec::timeout;
use hio_rpc::{MAX_PATHS, NetClass as RpcNetClass, PathMeta, PlaneMask as RpcPlaneMask};

use super::TrackedPeers;

/// Upper bound for waiting on in-flight background reconnects during fast refresh.
pub(super) const FAST_REFRESH_WAIT: Duration = Duration::from_millis(300);

pub(super) fn clear_cooldowns_collect_inflight(
  self_node: NodeId,
  tracked: &Rc<RefCell<TrackedPeers>>,
  snap: &TopoSnapshot,
) -> Vec<NodeId> {
  let mut tr = tracked.borrow_mut();
  let mut inflight_li = Vec::new();
  for m in snap.member_li.iter().filter(|m| {
    m.id != self_node && m.state == MemberState::Active && m.is_role_routable(NodeRoleMask::DATA)
  }) {
    if tr.connect_inflight.contains(&m.id) {
      inflight_li.push(m.id);
    } else {
      tr.connect_fail_until.remove(&m.id);
    }
  }
  inflight_li
}

pub(super) async fn await_inflight_peers(
  tracked: &Rc<RefCell<TrackedPeers>>,
  inflight_li: &[NodeId],
  budget: Duration,
) {
  if inflight_li.is_empty() || budget.is_zero() {
    return;
  }
  let wait_fut = async {
    loop {
      let wake = Rc::clone(&tracked.borrow().connect_wake);
      let mut wait = pin!(wake.notified());
      wait.as_mut().enable();
      if !inflight_li
        .iter()
        .any(|id| tracked.borrow().connect_inflight.contains(id))
      {
        return;
      }
      wait.await;
    }
  };
  let _ = timeout(budget, wait_fut).await;
}

/// Logs a failed peer dial and yields `None` to preserve the dial contract.
pub(super) fn warn_dial_failure<T>(
  label: &str,
  addr: SocketAddr,
  reason: impl Display,
) -> Option<T> {
  log::warn!("{label} dial to `{addr}` {reason}");
  None
}

#[inline]
pub(super) fn member_data_addr(m: &MemberInfo) -> Option<SocketAddr> {
  m.endpoint_li
    .primary_for_plane(PlaneMask::DATA)
    .or_else(|| m.endpoint_li.iter().next())
    .map(|ep| ep.addr)
}

/// Returns every `DATA`-plane candidate path of `set` in preference order.
pub(super) fn data_path_metas(set: &NodeEndpointSet) -> Vec<PathMeta> {
  let mut ep_li: Vec<_> = set.for_plane(PlaneMask::DATA).collect();
  ep_li.sort_by_key(|ep| (ep.net_class, Reverse(ep.weight), ep.addr));
  let mut out = Vec::with_capacity(ep_li.len().min(MAX_PATHS));
  for ep in ep_li {
    if out.iter().any(|seen: &PathMeta| seen.addr == ep.addr) {
      continue;
    }
    let net = match ep.net_class {
      SpiNetClass::Private => RpcNetClass::Private,
      SpiNetClass::Public => RpcNetClass::Public,
    };
    let mut planes = RpcPlaneMask::DATA;
    if ep.plane.contains(PlaneMask::CONTROL) {
      planes = planes.union(RpcPlaneMask::CONTROL);
    }
    if ep.plane.contains(PlaneMask::BULK) {
      planes = planes.union(RpcPlaneMask::BULK);
    }
    out.push(
      PathMeta::new(ep.addr)
        .with_net_class(net)
        .with_planes(planes)
        .with_nic_group(ep.nic_group)
        .with_weight(ep.weight),
    );
    if out.len() >= MAX_PATHS {
      break;
    }
  }
  out
}
