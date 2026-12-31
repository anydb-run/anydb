//! Endpoint and dial helpers shared by peer pool synchronization.

use core::{cmp::Reverse, fmt::Display};
use std::net::SocketAddr;

use anydb_spi_cluster::MemberInfo;
use anydb_spi_type::{NetClass as SpiNetClass, NodeEndpointSet, PlaneMask};
use hio_rpc::{MAX_PATHS, NetClass as RpcNetClass, PathMeta, PlaneMask as RpcPlaneMask};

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
