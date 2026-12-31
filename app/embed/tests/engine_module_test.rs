//! Static engine module registration and multi-engine port selection.

#![cfg(feature = "pg")]

use std::net::SocketAddr;

use anydb::{module_addr, module_desc};
use anydb_pg_engine::PgModule;

#[test]
fn module_descriptor_uses_protocol_default_port() {
  let base: SocketAddr = "127.0.0.1:1".parse().expect("base address");
  let case_li = [(module_desc::<PgModule>(), 5432_u16, "pg")];
  for (desc, port, keyspace) in case_li {
    assert_eq!(desc.default_port, port);
    assert_eq!(desc.keyspace_suffix, keyspace);
    let addr = module_addr(base, desc);
    assert_eq!(addr.ip(), base.ip());
    assert_eq!(addr.port(), port);
  }
}
