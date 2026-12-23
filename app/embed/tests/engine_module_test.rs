//! Static engine module registration and multi-engine port selection.

use std::net::SocketAddr;

use anydb::{module_addr, module_desc, module_li};
use anydb_pg_engine::PgModule;
use anydb_spi_proto::ServerModule;
use anydb_spi_type::{EngineId, KeyspaceLayout};

fn enabled(engine: EngineId) -> bool {
  engine == EngineId::PG
}

#[test]
fn module_registration_follows_canonical_order() {
  let desc_li = module_li();
  let engine_li: Vec<EngineId> = desc_li.iter().map(|desc| desc.engine).collect();
  let expected_li: Vec<EngineId> = EngineId::CORE
    .into_iter()
    .filter(|engine| enabled(*engine))
    .collect();
  assert_eq!(engine_li, expected_li);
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
fn server_module_dispatches_statically() {
  let layout = KeyspaceLayout::default();
  assert_eq!(layout.engine_name(EngineId::PG).as_ref(), "anydb_pg");
  assert_eq!(
    Some(PgModule::DEFAULT_PORT),
    EngineId::PG.default_port()
  );
}
