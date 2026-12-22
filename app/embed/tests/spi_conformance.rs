//! Contract conformance suite for `app/embed`'s `anydb_spi_proto` bridge.

use anydb::{PgServerModule, module_desc, server_module_set};
use anydb_mock_proto::conformance::check_server_module_set;
use anydb_pg_engine::PgModule;
use anydb_spi_proto::{EngineModuleSpi, ServerModule, ServerModuleSet};
use anydb_spi_type::EngineId;

#[test]
fn pg_server_module_set_passes_proto_conformance() {
  let set = server_module_set();
  check_server_module_set(&set, EngineId::PG, EngineId::VALKEY, 1, 0)
    .expect("pg server module set conformance");
  check_server_module_set(&set, EngineId::PG, EngineId::S3, 1, 0)
    .expect("pg server module set excludes s3");

  let desc_li = set.desc_li();
  let expected = module_desc::<PgModule>();
  assert_eq!(desc_li.len(), 1);
  assert_eq!(desc_li[0].engine, EngineId::PG);
  assert_eq!(desc_li[0].name, expected.keyspace_suffix);
  assert_eq!(desc_li[0].default_port, expected.default_port);
  assert_eq!(<PgServerModule as EngineModuleSpi>::desc(), desc_li[0]);
  assert_eq!(PgServerModule.desc(), desc_li[0]);
}
