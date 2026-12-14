use anydb_base::EngineKind;
use anydb_engine_spi::EngineModuleSpi;
use anydb_mariadb_parser::MariaDbParser;
use anydb_mariadb_proto::DEFAULT_PORT;
use anydb_mariadb_psm::MariaDbPsm;
use anydb_mariadb_repl::{MariaDbReplSink, MariaDbReplSource};
use anydb_mariadb_sysview::MariaDbSysView;
use anydb_tenant::TenantPlane;
use anydb_usage::UsageRollupCfg;

use crate::{MariaDbAuth, MariaDbServer};

#[path = "repl.rs"]
pub(crate) mod repl;

/// Default listener port of the MariaDB module.
pub const LISTEN_PORT: u16 = DEFAULT_PORT;

/// Statically registered MariaDB module.
#[derive(Debug, Clone, Copy, Default)]
pub struct MariaDbModule;

impl EngineModuleSpi for MariaDbModule {
  const KIND: EngineKind = EngineKind::MariaDb;
  type Auth = MariaDbAuth;
  type ReplSource = MariaDbReplSource;
  type ReplSink = MariaDbReplSink;
  type Server = MariaDbServer;
}

/// Selects the MariaDB SQL parser front end.
#[must_use]
pub const fn parser() -> MariaDbParser {
  MariaDbParser
}

/// Selects the MariaDB virtual system catalog.
#[must_use]
pub const fn sysview() -> MariaDbSysView {
  MariaDbSysView
}

/// Selects the MariaDB stored-program front end.
#[must_use]
pub const fn psm() -> MariaDbPsm {
  MariaDbPsm
}

/// Per-core services shared by every MariaDB session.
pub struct MariaDbCore<L, S> {
  /// Tenant control plane for the owning worker core.
  pub tenant: TenantPlane<L, S>,
  /// Billing rollup configuration.
  pub usage: UsageRollupCfg,
}
