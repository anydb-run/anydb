//! Module registration and front-end selector tests.

use anydb_base::EngineKind;
use anydb_engine_spi::EngineModuleSpi;
use anydb_mariadb_parser::MariaDbParser;
use anydb_mariadb_psm::MariaDbPsm;
use anydb_mariadb_server::{LISTEN_PORT, MariaDbModule, core_cfg, parser, psm, sysview};
use anydb_mariadb_sysview::MariaDbSysView;

#[test]
fn module_registration_binds_the_mariadb_engine() {
  assert_eq!(MariaDbModule::KIND, EngineKind::MariaDb);
  assert_eq!(MariaDbModule::DEFAULT_PORT, 3306);
  assert_eq!(LISTEN_PORT, 3306);
  assert_eq!(core_cfg().idle_batch, 16);
}

#[test]
fn front_end_selectors_pick_the_mariadb_implementations() {
  let _: MariaDbParser = parser();
  let _: MariaDbPsm = psm();
  let _: MariaDbSysView = sysview();
}
