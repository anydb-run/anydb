//! Boundary coverage for transport mode selection across locality scopes and network classes.

use anydb_spi_net::{TransportMode, transport_mode_for};
use anydb_spi_type::{DcId, Jurisdiction, LinkScope, Locality, NetClass, RackId, RegionId};

const PLAIN: TransportMode = TransportMode::PlainCrc32c;
const MTLS: TransportMode = TransportMode::MtlsAead { compress: true };

fn loc(region: u16, dc: u16, rack: u16) -> Locality {
  Locality::new(
    RegionId::new(region),
    DcId::new(dc),
    RackId::new(rack),
    Jurisdiction::Global,
  )
}

fn loc_in(region: u16, dc: u16, rack: u16, jurisdiction: Jurisdiction) -> Locality {
  Locality::new(
    RegionId::new(region),
    DcId::new(dc),
    RackId::new(rack),
    jurisdiction,
  )
}

#[test]
fn same_host_and_same_rack_private_uses_plain_crc32c() {
  let a = loc(1, 1, 1);
  let b = loc(1, 1, 1);
  // Coincident coordinates collapse to the same rack scope.
  assert_eq!(a.scope_to(&b), LinkScope::SameRack);
  assert_eq!(transport_mode_for(&a, &b, NetClass::Private), PLAIN);
}

#[test]
fn same_dc_private_uses_plain_crc32c() {
  let a = loc(1, 1, 1);
  let b = loc(1, 1, 2);
  assert_eq!(a.scope_to(&b), LinkScope::SameDc);
  assert_eq!(transport_mode_for(&a, &b, NetClass::Private), PLAIN);
  assert_eq!(transport_mode_for(&b, &a, NetClass::Private), PLAIN);
}

#[test]
fn same_region_private_enforces_mtls_aead() {
  let a = loc(1, 1, 1);
  let b = loc(1, 2, 1);
  assert_eq!(a.scope_to(&b), LinkScope::SameRegion);
  assert_eq!(transport_mode_for(&a, &b, NetClass::Private), MTLS);
  assert_eq!(transport_mode_for(&b, &a, NetClass::Private), MTLS);
}

#[test]
fn cross_region_private_enforces_mtls_aead() {
  let a = loc(1, 1, 1);
  // Different region even though datacenter and rack identifiers coincide.
  let b = loc(2, 1, 1);
  assert_eq!(a.scope_to(&b), LinkScope::CrossRegion);
  assert_eq!(transport_mode_for(&a, &b, NetClass::Private), MTLS);
  assert_eq!(transport_mode_for(&b, &a, NetClass::Private), MTLS);
}

#[test]
fn public_network_always_enforces_mtls_aead() {
  let base = loc(1, 1, 1);
  let peers = [loc(1, 1, 1), loc(1, 1, 2), loc(1, 2, 1), loc(2, 1, 1)];
  for peer in peers {
    assert_eq!(transport_mode_for(&base, &peer, NetClass::Public), MTLS);
    assert_eq!(transport_mode_for(&peer, &base, NetClass::Public), MTLS);
  }
}

#[test]
fn mode_selection_is_symmetric_across_all_pairs() {
  let localities = [
    loc(1, 1, 1),
    loc(1, 1, 2),
    loc(1, 2, 1),
    loc(2, 1, 1),
    loc_in(1, 1, 1, Jurisdiction::Eu),
    loc_in(2, 3, 4, Jurisdiction::Custom(7)),
  ];
  for a in &localities {
    for b in &localities {
      for net_class in [NetClass::Private, NetClass::Public] {
        assert_eq!(
          transport_mode_for(a, b, net_class),
          transport_mode_for(b, a, net_class),
          "asymmetric mode for {a:?} <-> {b:?} on {net_class:?}"
        );
      }
    }
  }
}

#[test]
fn jurisdiction_variation_inside_same_dc_keeps_scope_behavior() {
  let a = loc_in(1, 1, 1, Jurisdiction::Global);
  let b = loc_in(1, 1, 2, Jurisdiction::Eu);
  let c = loc_in(1, 1, 1, Jurisdiction::Us);
  assert_eq!(a.scope_to(&b), LinkScope::SameDc);
  assert_eq!(transport_mode_for(&a, &b, NetClass::Private), PLAIN);
  assert_eq!(transport_mode_for(&b, &a, NetClass::Private), PLAIN);
  // Public hops still require mTLS regardless of jurisdiction tags.
  assert_eq!(transport_mode_for(&a, &b, NetClass::Public), MTLS);
  assert_eq!(transport_mode_for(&c, &a, NetClass::Public), MTLS);
  assert_eq!(transport_mode_for(&a, &c, NetClass::Public), MTLS);
}

#[test]
fn selection_is_usable_in_const_context() {
  const LOCAL: Locality = Locality::new(
    RegionId::new(3),
    DcId::new(4),
    RackId::new(5),
    Jurisdiction::Apac,
  );
  const REMOTE: Locality = Locality::new(
    RegionId::new(3),
    DcId::new(4),
    RackId::new(6),
    Jurisdiction::Apac,
  );
  const PRIVATE_MODE: TransportMode = transport_mode_for(&LOCAL, &REMOTE, NetClass::Private);
  const PUBLIC_MODE: TransportMode = transport_mode_for(&LOCAL, &REMOTE, NetClass::Public);
  assert_eq!(PRIVATE_MODE, PLAIN);
  assert_eq!(PUBLIC_MODE, MTLS);
}
