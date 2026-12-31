//! Regression tests for explicit endpoint net classes mapped into `BULK` path metadata.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_obj_server::ObjPeerConn;
use anydb_spi_type::{
  NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
};
use hio::{PlatDriver, current_net_core};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{NetClass, PlaneMask};

#[hio::test]
async fn endpoint_set_metas_preserve_declared_net_classes() {
  let parse = |text: &str| -> SocketAddr { text.parse().expect("valid socket address") };
  let addr_li = [
    parse("127.0.0.1:19001"),
    parse("[::ffff:127.0.0.1]:19001"),
    parse("[::ffff:10.0.0.1]:19001"),
    parse("[::ffff:169.254.1.1]:19001"),
    parse("[::ffff:100.64.0.1]:19001"),
    parse("[::ffff:198.51.100.1]:19001"),
    parse("8.8.8.8:19001"),
    parse("[::ffff:8.8.8.8]:19001"),
  ];
  let class_li = [
    SpiNetClass::Private,
    SpiNetClass::Private,
    SpiNetClass::Private,
    SpiNetClass::Private,
    SpiNetClass::Private,
    SpiNetClass::Public,
    SpiNetClass::Public,
    SpiNetClass::Public,
  ];
  let set = NodeEndpointSet::new(addr_li.iter().copied().zip(class_li).map(|(addr, class)| {
    NodeEndpoint::new(addr, class, SpiPlaneMask::BULK, 0, 100).expect("valid endpoint")
  }))
  .expect("valid endpoint set");

  let mut want: Vec<(SocketAddr, NetClass)> = addr_li
    .iter()
    .copied()
    .zip(class_li)
    .map(|(addr, class)| {
      let class = match class {
        SpiNetClass::Private => NetClass::Private,
        SpiNetClass::Public => NetClass::Public,
      };
      (addr, class)
    })
    .collect();
  want.sort_by_key(|&(addr, class)| (class == NetClass::Public, addr));

  let metas =
    ObjPeerConn::<PlatDriver>::path_metas_from_endpoint_set(&set).expect("endpoint set path metas");
  assert_eq!(metas.len(), want.len());
  for (meta, &(addr, class)) in metas.iter().zip(want.iter()) {
    assert_eq!(meta.addr, addr);
    assert_eq!(meta.net_class, class, "{addr}");
    assert_eq!(meta.planes, PlaneMask::BULK);
  }

  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, 9)).with_mode(PlainMode::Crc32c),
  )
  .expect("bind client endpoint");
  let peer_conn = ObjPeerConn::<PlatDriver>::with_endpoints_dual(Rc::new(ep), None, &set)
    .expect("explicit endpoint bulk handle");
  assert_eq!(peer_conn.addr(), want[0].0);
}
