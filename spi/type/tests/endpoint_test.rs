use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use anydb_spi_type::{
  DcId, Jurisdiction, LinkScope, Locality, MAX_NODE_ENDPOINTS, NetClass, NodeEndpoint,
  NodeEndpointSet, PlaneMask, RackId, RegionId, TypeErr, offset_peer_addr,
};

fn ep(
  ip: IpAddr,
  port: u16,
  net_class: NetClass,
  plane: PlaneMask,
  nic: u8,
  weight: u16,
) -> NodeEndpoint {
  NodeEndpoint::new(SocketAddr::new(ip, port), net_class, plane, nic, weight).expect("valid ep")
}

#[test]
fn node_endpoint_set_canonical_order_and_dedup() {
  let v4 = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
  let v6 = IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1));

  let e1 = ep(
    v6,
    9000,
    NetClass::Public,
    PlaneMask::BULK | PlaneMask::DATA,
    1,
    200,
  );
  let e2 = ep(v4, 9000, NetClass::Private, PlaneMask::ALL, 0, 100);
  let e3 = ep(v4, 9001, NetClass::Private, PlaneMask::CONTROL, 2, 50);

  let set_a = NodeEndpointSet::new([e1, e2, e3, e1]).expect("set_a");
  let set_b = NodeEndpointSet::new([e3, e1, e2, e2]).expect("set_b");
  assert_eq!(set_a, set_b);
  assert_eq!(set_a.len(), 3);
  assert_eq!(set_a.as_slice(), set_b.as_slice());

  let data_primary = set_a
    .primary_for_plane(PlaneMask::DATA)
    .expect("data primary");
  assert_eq!(data_primary.addr, SocketAddr::new(v4, 9000));
  assert_eq!(data_primary.net_class, NetClass::Private);
}

#[test]
fn offset_peer_addr_preserves_zero_port_and_saturates() {
  let v4_zero = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
  assert_eq!(offset_peer_addr(v4_zero, 2), v4_zero);
  let v6_zero = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0);
  assert_eq!(offset_peer_addr(v6_zero, 2), v6_zero);
  let base = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000);
  assert_eq!(offset_peer_addr(base, 2).port(), 9002);
  let top = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), u16::MAX);
  assert_eq!(offset_peer_addr(top, 2).port(), u16::MAX);
}

#[test]
fn node_endpoint_set_rejects_invalid_inputs() {
  // Empty set rejected.
  assert!(matches!(
    NodeEndpointSet::new(Vec::<NodeEndpoint>::new()),
    Err(TypeErr::InvalidValue(_))
  ));

  // Empty plane rejected.
  let addr0 = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000);
  assert!(matches!(
    NodeEndpoint::new(addr0, NetClass::Private, PlaneMask::EMPTY, 0, 100),
    Err(TypeErr::InvalidValue(_))
  ));
  assert!(matches!(
    NodeEndpointSet::new([NodeEndpoint {
      addr: addr0,
      net_class: NetClass::Private,
      plane: PlaneMask::EMPTY,
      nic_group: 0,
      weight: 100,
    }]),
    Err(TypeErr::InvalidValue(_))
  ));

  // Unknown plane bits rejected.
  assert!(matches!(
    NodeEndpoint::new(addr0, NetClass::Private, PlaneMask::from_raw(0x80), 0, 100),
    Err(TypeErr::InvalidValue(_))
  ));

  // Zero weight rejected.
  assert!(matches!(
    NodeEndpoint::new(addr0, NetClass::Private, PlaneMask::DATA, 0, 0),
    Err(TypeErr::InvalidValue(_))
  ));
  assert!(matches!(
    NodeEndpointSet::new([NodeEndpoint {
      addr: addr0,
      net_class: NetClass::Private,
      plane: PlaneMask::DATA,
      nic_group: 0,
      weight: 0,
    }]),
    Err(TypeErr::InvalidValue(_))
  ));

  // Same SocketAddr with conflicting metadata rejected.
  let c1 = ep(
    IpAddr::V4(Ipv4Addr::LOCALHOST),
    9000,
    NetClass::Private,
    PlaneMask::DATA,
    0,
    100,
  );
  let c2 = ep(
    IpAddr::V4(Ipv4Addr::LOCALHOST),
    9000,
    NetClass::Public,
    PlaneMask::BULK,
    1,
    200,
  );
  assert!(matches!(
    NodeEndpointSet::new([c1, c2]),
    Err(TypeErr::InvalidValue(_))
  ));

  // Over-limit (9 distinct endpoints) rejected.
  let nine: Vec<NodeEndpoint> = (1..=9_u16)
    .map(|i| {
      ep(
        IpAddr::V4(Ipv4Addr::new(10, 0, 0, u8::try_from(i).unwrap())),
        9000 + i,
        NetClass::Private,
        PlaneMask::ALL,
        0,
        100,
      )
    })
    .collect();
  assert_eq!(nine.len(), MAX_NODE_ENDPOINTS + 1);
  assert!(matches!(
    NodeEndpointSet::new(nine),
    Err(TypeErr::InvalidLen(9))
  ));
}

#[test]
fn locality_scope_to_and_raw_roundtrip() {
  let loc_a = Locality::new(RegionId(1), DcId(1), RackId(1), Jurisdiction::Us);
  let loc_same_rack = Locality::new(RegionId(1), DcId(1), RackId(1), Jurisdiction::Us);
  let loc_same_dc = Locality::new(RegionId(1), DcId(1), RackId(2), Jurisdiction::Us);
  let loc_same_reg = Locality::new(RegionId(1), DcId(2), RackId(1), Jurisdiction::Us);
  let loc_cross = Locality::new(RegionId(2), DcId(1), RackId(1), Jurisdiction::Eu);

  assert_eq!(loc_a.scope_to(&loc_same_rack), LinkScope::SameRack);
  assert_eq!(loc_a.scope_to(&loc_same_dc), LinkScope::SameDc);
  assert_eq!(loc_a.scope_to(&loc_same_reg), LinkScope::SameRegion);
  assert_eq!(loc_a.scope_to(&loc_cross), LinkScope::CrossRegion);

  for j in [
    Jurisdiction::Global,
    Jurisdiction::Eu,
    Jurisdiction::Us,
    Jurisdiction::Apac,
    Jurisdiction::Custom(42),
  ] {
    let loc = Locality::new(RegionId(7), DcId(8), RackId(9), j);
    let (r, d, rk, jt, jc) = loc.to_raw_parts();
    assert_eq!(Locality::from_raw_parts(r, d, rk, jt, jc).unwrap(), loc);
  }
}

#[test]
fn node_endpoint_set_max_eight_boundary_and_plane_selection() {
  use std::net::SocketAddrV6;

  // Exactly MAX_NODE_ENDPOINTS (8) distinct endpoints must succeed.
  let eight: Vec<NodeEndpoint> = (1..=8_u16)
    .map(|i| {
      ep(
        IpAddr::V4(Ipv4Addr::new(10, 1, 0, u8::try_from(i).unwrap())),
        9000 + i,
        if i % 2 == 0 {
          NetClass::Public
        } else {
          NetClass::Private
        },
        if i <= 4 {
          PlaneMask::CONTROL | PlaneMask::DATA
        } else {
          PlaneMask::BULK
        },
        u8::try_from(i).unwrap(),
        i * 10,
      )
    })
    .collect();
  let set8 = NodeEndpointSet::new(eight.clone()).expect("8 distinct endpoints allowed");
  assert_eq!(set8.len(), MAX_NODE_ENDPOINTS);
  assert_eq!(set8.validate(), Ok(()));

  // 9 inputs where 1 is an exact duplicate deduplicates to 8 and succeeds.
  let mut nine_with_dup = eight;
  nine_with_dup.push(nine_with_dup[0]);
  let deduped = NodeEndpointSet::new(nine_with_dup).expect("dedup to 8 succeeds");
  assert_eq!(deduped, set8);

  // Dual-stack + multi-plane primary_for_plane tie-breaking: Private > Public, higher weight, canonical addr.
  let v6_priv = NodeEndpoint::new(
    SocketAddr::V6(SocketAddrV6::new(
      Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
      9000,
      7,
      3,
    )),
    NetClass::Private,
    PlaneMask::CONTROL | PlaneMask::DATA,
    1,
    300,
  )
  .unwrap();
  let v4_pub = ep(
    IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)),
    9000,
    NetClass::Public,
    PlaneMask::ALL,
    2,
    999,
  );
  let v4_priv_low = ep(
    IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
    9000,
    NetClass::Private,
    PlaneMask::DATA,
    0,
    100,
  );
  let dual = NodeEndpointSet::new([v4_pub, v4_priv_low, v6_priv]).unwrap();
  assert_eq!(dual.for_plane(PlaneMask::CONTROL).count(), 2);
  assert_eq!(dual.for_plane(PlaneMask::BULK).count(), 1);
  assert_eq!(
    dual.for_plane(PlaneMask::CONTROL | PlaneMask::DATA).count(),
    2
  );
  // Private(weight 300) beats Private(weight 100) and Public(weight 999).
  assert_eq!(dual.primary_for_plane(PlaneMask::DATA), Some(&v6_priv));
  assert_eq!(dual.primary_for_plane(PlaneMask::BULK), Some(&v4_pub));
  // Invalid PlaneMask raw values rejected.
  assert!(matches!(
    PlaneMask::try_from_raw(0),
    Err(TypeErr::InvalidValue(_))
  ));
  assert!(matches!(
    PlaneMask::try_from_raw(8),
    Err(TypeErr::InvalidValue(_))
  ));
  assert_eq!(PlaneMask::try_from_raw(7), Ok(PlaneMask::ALL));
}
