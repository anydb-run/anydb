//! Unit tests for `infer_net_class` backed by `mapped_cidr`, including `::ffff:0:0/96`.

use std::net::IpAddr;

use anydb_runtime_meta::{EndpointDirCfg, infer_net_class};
use anydb_spi_type::NetClass;

#[test]
fn infer_net_class_matches_private_cgnat_ula_and_ipv4_mapped_ipv6() {
  let parse = |s: &str| -> IpAddr { s.parse().expect("valid ip") };

  for private_ip in [
    "127.0.0.1",
    "10.0.0.1",
    "172.16.0.1",
    "172.31.255.254",
    "192.168.1.1",
    "169.254.1.1",
    "100.64.0.1",
    "100.127.255.254",
    "::1",
    "fc00::1",
    "fd12:3456::1",
    "fe80::1",
    "::ffff:127.0.0.1",
    "::ffff:10.0.0.1",
    "::ffff:172.16.0.1",
    "::ffff:192.168.1.1",
    "::ffff:169.254.1.1",
    "::ffff:100.64.0.1",
  ] {
    assert_eq!(
      infer_net_class(parse(private_ip)),
      NetClass::Private,
      "{private_ip}"
    );
  }

  for public_ip in [
    "0.0.0.0",
    "::",
    "8.8.8.8",
    "100.63.255.255",
    "100.128.0.0",
    "198.51.100.1",
    "224.0.0.1",
    "2001:db8::1",
    "ff02::1",
    "::ffff:8.8.8.8",
    "::ffff:198.51.100.1",
  ] {
    assert_eq!(
      infer_net_class(parse(public_ip)),
      NetClass::Public,
      "{public_ip}"
    );
  }

  let mapped_priv = EndpointDirCfg {
    addr: String::from("[::ffff:10.0.0.1]:9000"),
    ..Default::default()
  }
  .resolve()
  .expect("resolve mapped private endpoint");
  assert_eq!(mapped_priv.net_class, NetClass::Private);

  let mapped_pub = EndpointDirCfg {
    addr: String::from("[::ffff:198.51.100.2]:9443"),
    ..Default::default()
  }
  .resolve()
  .expect("resolve mapped public endpoint");
  assert_eq!(mapped_pub.net_class, NetClass::Public);
}
