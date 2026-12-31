//! Regression tests for IPv4-mapped IPv6 peer fallback net-class inference.

use std::net::SocketAddr;

use anydb_compact::merge_bulk_endpoints;
use anydb_spi_type::NetClass;

#[test]
fn merge_bulk_endpoints_folds_ipv4_mapped_ipv6_fallbacks() {
  let parse = |text: &str| -> SocketAddr { text.parse().expect("valid socket address") };
  let addr_li = [
    parse("[::ffff:127.0.0.1]:19101"),
    parse("[::ffff:10.0.0.1]:19101"),
    parse("[::ffff:169.254.1.1]:19101"),
    parse("[::ffff:100.64.0.1]:19101"),
    parse("[::ffff:198.51.100.1]:19101"),
    parse("[::ffff:8.8.8.8]:19101"),
  ];
  let expected = [
    NetClass::Private,
    NetClass::Private,
    NetClass::Private,
    NetClass::Private,
    NetClass::Public,
    NetClass::Public,
  ];

  let set = merge_bulk_endpoints(&addr_li, None, &[]).expect("merged endpoints");
  for (addr, want) in addr_li.into_iter().zip(expected) {
    let ep = set
      .iter()
      .find(|ep| ep.addr == addr)
      .unwrap_or_else(|| panic!("missing endpoint {addr}"));
    assert_eq!(ep.net_class, want, "{addr}");
  }
}
