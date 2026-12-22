//! Static composition tests for `ServerApp::with_module(impl ServerModule)`.

use anydb_base::EngineKind;
use anydb_engine_spi::ServerModule;
use anydb_srv::{
  app::{PgServerModule, ServerApp},
  config::{self, FileCfg, configure_cmd},
};
use clap_args::clap::Command;

struct MockValkeyModule;

impl ServerModule for MockValkeyModule {
  const KIND: EngineKind = EngineKind::Valkey;
}

struct MockMariaModule;

impl ServerModule for MockMariaModule {
  const KIND: EngineKind = EngineKind::MariaDb;
  const DEFAULT_PORT: u16 = 13306;
}

#[test]
fn server_app_with_module_composes_multiple_engines_statically() {
  let app = ServerApp::empty()
    .with_module(PgServerModule)
    .with_module(MockValkeyModule)
    .with_module(MockMariaModule);

  assert!(app.contains_engine(EngineKind::Pg));
  assert!(app.contains_engine(EngineKind::Valkey));
  assert!(app.contains_engine(EngineKind::MariaDb));
  assert!(!app.contains_engine(EngineKind::Oracle));

  let desc_li = app.module_desc_li();
  assert_eq!(desc_li.len(), 3);
  assert_eq!(desc_li[0].kind, EngineKind::Pg);
  assert_eq!(desc_li[0].name, "pg");
  assert_eq!(desc_li[0].default_port, 5432);
  assert_eq!(desc_li[1].kind, EngineKind::Valkey);
  assert_eq!(desc_li[1].name, "valkey");
  assert_eq!(desc_li[1].default_port, 6379);
  assert_eq!(desc_li[2].kind, EngineKind::MariaDb);
  assert_eq!(desc_li[2].name, "mariadb");
  assert_eq!(desc_li[2].default_port, 13306);

  let arg = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("valid args");
  let cfg = config::build_cfg(&arg, FileCfg::default()).expect("default config");
  let configured = app.with_config(cfg);
  assert!(configured.contains_engine(EngineKind::Pg));
  assert!(configured.contains_engine(EngineKind::Valkey));
  assert_eq!(configured.module_desc_li().len(), 3);
}
