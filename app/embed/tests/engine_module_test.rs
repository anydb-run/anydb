//! Static engine module registration and multi-engine port selection.

use std::net::SocketAddr;

use anydb::{module_addr, module_desc, module_li};
use anydb_base::{EngineKind, KeyspaceLayout};
use anydb_engine_spi::EngineModuleSpi;
use anydb_pg_engine::PgModule;

fn enabled(kind: EngineKind) -> bool {
  match kind {
    EngineKind::Pg => true,
    EngineKind::MariaDb | EngineKind::Oracle | EngineKind::Valkey => false,
  }
}

#[test]
fn module_registration_follows_canonical_order() {
  let desc_li = module_li();
  let kind_li: Vec<EngineKind> = desc_li.iter().map(|desc| desc.kind).collect();
  let expected_li: Vec<EngineKind> = EngineKind::ALL
    .into_iter()
    .filter(|kind| enabled(*kind))
    .collect();
  assert_eq!(kind_li, expected_li);
}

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

#[test]
fn engine_module_spi_dispatches_statically() {
  let layout = KeyspaceLayout::default();
  assert_eq!(layout.engine_name(EngineKind::Pg).as_str(), "anydb_pg");
  assert_eq!(PgModule::DEFAULT_PORT, EngineKind::Pg.default_port());
}
