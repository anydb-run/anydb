//! Static composition tests for `ServerApp::with_module(impl ServerModule)`.

use std::path::PathBuf;

use anydb_spi_proto::ServerModule;
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;
use anydb_srv::{
  app::{PgServerModule, ServerApp},
  config::{self, FileCfg, configure_cmd},
};
use clap_args::clap::Command;

struct MockValkeyModule;

impl ServerModule for MockValkeyModule {
  const ENGINE: EngineId = EngineId::VALKEY;
  const NAME: &'static str = "valkey";
  const CONF_KEY: &'static str = "valkey";
  const DEFAULT_PORT: u16 = 6379;
  type ProtocolServer = ();

  fn static_schema_li(&self) -> &'static [TableSchema] {
    &[]
  }
}

struct MockMariaModule;

impl ServerModule for MockMariaModule {
  const ENGINE: EngineId = EngineId::MARIADB;
  const NAME: &'static str = "mariadb";
  const CONF_KEY: &'static str = "mariadb";
  const DEFAULT_PORT: u16 = 13306;
  type ProtocolServer = ();

  fn static_schema_li(&self) -> &'static [TableSchema] {
    &[]
  }
}

#[test]
fn server_app_with_module_composes_multiple_engines_statically() {
  let app = ServerApp::empty()
    .with_module(PgServerModule)
    .with_module(MockValkeyModule)
    .with_module(MockMariaModule);

  assert!(app.contains_engine(EngineId::PG));
  assert!(app.contains_engine(EngineId::VALKEY));
  assert!(app.contains_engine(EngineId::MARIADB));
  assert!(!app.contains_engine(EngineId::ORACLE));

  let desc_li = app.module_desc_li();
  assert_eq!(desc_li.len(), 3);
  assert_eq!(desc_li[0].engine, EngineId::PG);
  assert_eq!(desc_li[0].name, "pg");
  assert_eq!(desc_li[0].default_port, 5432);
  assert_eq!(desc_li[1].engine, EngineId::VALKEY);
  assert_eq!(desc_li[1].name, "valkey");
  assert_eq!(desc_li[1].default_port, 6379);
  assert_eq!(desc_li[2].engine, EngineId::MARIADB);
  assert_eq!(desc_li[2].name, "mariadb");
  assert_eq!(desc_li[2].default_port, 13306);

  let arg = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd", "--config-dir", "/tmp/anydb-conf"])
    .expect("valid args");
  let cfg = config::build_cfg(&arg, FileCfg::default()).expect("default config");
  assert_eq!(cfg.conf_dir, PathBuf::from("/tmp/anydb-conf"));
  let configured = app.with_config(cfg);
  assert!(configured.contains_engine(EngineId::PG));
  assert!(configured.contains_engine(EngineId::VALKEY));
  assert_eq!(configured.module_desc_li().len(), 3);
}

#[test]
fn server_app_new_registers_feature_enabled_service_modules() {
  let app = ServerApp::new().with_module(PgServerModule);
  assert!(app.contains_engine(EngineId::PG));
  assert_eq!(app.contains_engine(EngineId::DNS), cfg!(feature = "dns"));
  assert_eq!(
    app.contains_engine(EngineId::MAIL),
    cfg!(feature = "mail_send")
  );
}
