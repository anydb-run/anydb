//! Static engine module registration and multi-engine port selection.

use std::net::SocketAddr;

#[cfg(feature = "mariadb")]
use anydb::MariaDbModule;
#[cfg(feature = "oracle")]
use anydb::OracleModule;
#[cfg(feature = "pg")]
use anydb::PgModule;
#[cfg(feature = "valkey")]
use anydb::ValkeyModule;
use anydb::{module_addr, module_desc, module_li};
use anydb_base::{EngineKind, KeyspaceLayout};
use anydb_engine_spi::EngineModuleSpi;

fn enabled(kind: EngineKind) -> bool {
  match kind {
    EngineKind::Pg => cfg!(feature = "pg"),
    EngineKind::MariaDb => cfg!(feature = "mariadb"),
    EngineKind::Oracle => cfg!(feature = "oracle"),
    EngineKind::Valkey => cfg!(feature = "valkey"),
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
  let mut case_li = Vec::new();
  #[cfg(feature = "pg")]
  case_li.push((module_desc::<PgModule>(), 5432_u16, "pg"));
  #[cfg(feature = "mariadb")]
  case_li.push((module_desc::<MariaDbModule>(), 3306, "mariadb"));
  #[cfg(feature = "oracle")]
  case_li.push((module_desc::<OracleModule>(), 1521, "oracle"));
  #[cfg(feature = "valkey")]
  case_li.push((module_desc::<ValkeyModule>(), 6379, "valkey"));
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
  #[cfg(feature = "pg")]
  {
    assert_eq!(layout.engine_name(EngineKind::Pg).as_str(), "anydb_pg");
    assert_eq!(PgModule::DEFAULT_PORT, EngineKind::Pg.default_port());
  }
  #[cfg(feature = "mariadb")]
  assert_eq!(
    layout.engine_name(EngineKind::MariaDb).as_str(),
    "anydb_mariadb"
  );
  #[cfg(feature = "oracle")]
  assert_eq!(
    layout.engine_name(EngineKind::Oracle).as_str(),
    "anydb_oracle"
  );
  #[cfg(feature = "valkey")]
  {
    assert_eq!(
      layout.engine_name(EngineKind::Valkey).as_str(),
      "anydb_valkey"
    );
    assert_eq!(
      ValkeyModule::DEFAULT_PORT,
      EngineKind::Valkey.default_port()
    );
  }
}
