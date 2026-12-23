//! Rust-as-config builder API (`ServerApp`) for launching `anydbd` with pluggable engines.
//!
//! The builder is typestate-gated: a [`ServerApp<Unconfigured, M>`] only exposes
//! configuration entry points, and [`ServerApp::run`] exists solely on a
//! [`ServerApp<Configured, M>`], which always owns a resolved [`DaemonCfg`].

use std::{path::PathBuf, process::ExitCode};

use anydb::PgProtocolServer;
#[cfg(feature = "dns")]
use anydb_dns_server::DnsServerModule;
#[cfg(feature = "mail_send")]
use anydb_mail_server::MailServerModule;
use anydb_pg_engine::PgModule;
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_core::{PgPlugin, PluginSet};
use anydb_spi_proto::{EmptyModule, ModuleChain, ServerModule, ServerModuleDesc, ServerModuleSet};
use anydb_spi_rel::TableSchema;
use anydb_spi_type::EngineId;

#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service;
use crate::{
  config::{self, DaemonCfg},
  error::Result,
  server::{run_generic_topology_with_modules, run_topology_with_modules},
};

/// Marker state of a builder that has no configuration yet.
pub struct Unconfigured;
/// Marker state of a builder that owns one validated configuration.
pub struct Configured(DaemonCfg);

/// Built-in PostgreSQL protocol module for [`ServerApp::with_module`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PgServerModule;

impl ServerModule for PgServerModule {
  const ENGINE: EngineId = PgModule::ENGINE;
  const NAME: &'static str = PgModule::NAME;
  const CONF_KEY: &'static str = PgModule::CONF_KEY;
  const DEFAULT_PORT: u16 = PgModule::DEFAULT_PORT;
  type ProtocolServer = PgProtocolServer;

  #[inline]
  fn static_schema_li(&self) -> &'static [TableSchema] {
    PgModule.static_schema_li()
  }
}

/// Default compile-time [`ServerModuleSet`] pre-populated with enabled non-PG protocol services.
#[cfg(all(feature = "dns", feature = "mail_send"))]
pub type DefaultModuleSet = ModuleChain<ModuleChain<EmptyModule, DnsServerModule>, MailServerModule>;
/// Default compile-time [`ServerModuleSet`] pre-populated with DNS when only `dns` is enabled.
#[cfg(all(feature = "dns", not(feature = "mail_send")))]
pub type DefaultModuleSet = ModuleChain<EmptyModule, DnsServerModule>;
/// Default compile-time [`ServerModuleSet`] pre-populated with mail when only `mail_send` is enabled.
#[cfg(all(feature = "mail_send", not(feature = "dns")))]
pub type DefaultModuleSet = ModuleChain<EmptyModule, MailServerModule>;
/// Default compile-time [`ServerModuleSet`] when neither `dns` nor `mail_send` is enabled.
#[cfg(not(any(feature = "dns", feature = "mail_send")))]
pub type DefaultModuleSet = EmptyModule;

fn default_module_set() -> DefaultModuleSet {
  #[cfg(all(feature = "dns", feature = "mail_send"))]
  {
    EmptyModule.chain(DnsServerModule).chain(MailServerModule)
  }
  #[cfg(all(feature = "dns", not(feature = "mail_send")))]
  {
    EmptyModule.chain(DnsServerModule)
  }
  #[cfg(all(feature = "mail_send", not(feature = "dns")))]
  {
    EmptyModule.chain(MailServerModule)
  }
  #[cfg(not(any(feature = "dns", feature = "mail_send")))]
  {
    EmptyModule
  }
}

/// Declarative daemon builder allowing zero-`dyn` engine and [`PgPlugin`] registration.
pub struct ServerApp<S = Unconfigured, M = EmptyModule> {
  /// Configuration state carried by the typestate.
  state: S,
  /// Compile-time chain of registered engine modules.
  module_set: M,
  /// Registered PostgreSQL plugins.
  plugin_set: PluginSet,
}

impl Default for ServerApp<Unconfigured, DefaultModuleSet> {
  fn default() -> Self {
    Self::new()
  }
}

impl ServerApp<Unconfigured, DefaultModuleSet> {
  /// Starts a `ServerApp` preloaded with compiled service modules and feature-enabled built-in plugins.
  #[must_use]
  pub fn new() -> Self {
    Self {
      state: Unconfigured,
      module_set: default_module_set(),
      plugin_set: builtin_plugin_set(),
    }
  }
}

impl ServerApp<Unconfigured, EmptyModule> {
  /// Starts a minimal `ServerApp` with zero preloaded built-in plugins or engine modules.
  #[must_use]
  pub fn empty() -> Self {
    Self {
      state: Unconfigured,
      module_set: EmptyModule,
      plugin_set: PluginSet::new(),
    }
  }
}

impl<M: ServerModuleSet> ServerApp<Unconfigured, M> {
  /// Supplies an explicit daemon configuration instead of parsing CLI / `.nt` files.
  #[must_use]
  pub fn with_config(self, cfg: DaemonCfg) -> ServerApp<Configured, M> {
    ServerApp {
      state: Configured(cfg),
      module_set: self.module_set,
      plugin_set: self.plugin_set,
    }
  }

  /// Parses CLI flags / `.nt` config and boots the daemon.
  pub fn run_cli(self) -> ExitCode {
    log_init::init();
    let Some(matches) = config::parse_arg() else {
      return ExitCode::SUCCESS;
    };
    let path = matches.get_one::<String>("config").map(PathBuf::from);
    let cfg = match config::load_file_cfg(path.as_deref())
      .and_then(|file| config::build_cfg(&matches, file))
    {
      Ok(cfg) => cfg,
      Err(error) => {
        log::error!("error: {error}");
        return ExitCode::FAILURE;
      }
    };
    let app = ServerApp {
      state: Configured(cfg),
      module_set: self.module_set,
      plugin_set: self.plugin_set,
    };
    match app.run() {
      Ok(()) => ExitCode::SUCCESS,
      Err(error) => {
        log::error!("error: {error}");
        ExitCode::FAILURE
      }
    }
  }
}

impl<S, M> ServerApp<S, M> {
  /// Registers an additional engine module into the static-dispatch chain.
  #[must_use]
  pub fn with_module<E: ServerModule>(self, engine: E) -> ServerApp<S, ModuleChain<M, E>>
  where
    M: ServerModuleSet,
  {
    ServerApp {
      state: self.state,
      module_set: ModuleChain {
        head: self.module_set,
        tail: engine,
      },
      plugin_set: self.plugin_set,
    }
  }

  /// Returns descriptors of all registered engine modules in registration order.
  #[must_use]
  pub fn module_desc_li(&self) -> Vec<ServerModuleDesc>
  where
    M: ServerModuleSet,
  {
    self.module_set.desc_li()
  }

  /// Returns `true` if `engine` was added via [`ServerApp::with_module`].
  #[must_use]
  pub fn contains_engine(&self, engine: EngineId) -> bool
  where
    M: ServerModuleSet,
  {
    self.module_set.contains_engine(engine)
  }

  /// Registers a custom Rust [`PgPlugin`] as available for `CREATE EXTENSION`.
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin(plugin);
    self
  }

  /// Registers a custom Rust [`PgPlugin`] and automatically installs it on core boot.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin(plugin);
    self
  }

  /// Registers a per-core factory for `!Send` / `Rc` plugins.
  #[must_use]
  pub fn with_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin_factory(factory);
    self
  }

  /// Registers a per-core factory whose plugin is automatically installed on core boot.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin_factory(factory);
    self
  }

  /// Replaces the configured [`PluginSet`].
  #[must_use]
  pub fn with_plugin_set(mut self, plugin_set: PluginSet) -> Self {
    self.plugin_set = plugin_set;
    self
  }

  /// Enables or disables loading native PG 19 `.control`/`.so` extensions.
  #[must_use]
  pub fn with_native_abi(mut self, enabled: bool) -> Self {
    self.plugin_set = self.plugin_set.with_native_abi(enabled);
    self
  }

  /// Appends a search directory containing `.control`, `--ver.sql`, and `.so` artifacts.
  #[must_use]
  pub fn with_native_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.plugin_set = self.plugin_set.with_native_dir(dir);
    self
  }
}

impl<M: ServerModuleSet> ServerApp<Configured, M> {
  /// Runs the configured daemon.
  ///
  /// # Errors
  ///
  /// Returns a validation, runtime, listener or topology boot failure.
  pub fn run(self) -> Result<()> {
    let mut cfg = self.state.0;
    cfg.engine = cfg.engine.validate()?.into_inner();
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    if self.module_set.contains_engine(EngineId::DNS)
      || self.module_set.contains_engine(EngineId::MAIL)
    {
      service::validate_startup(&cfg.conf_dir)?;
    }
    if self.module_set.contains_engine(EngineId::PG) {
      run_topology_with_modules(cfg, &self.plugin_set, &self.module_set)
    } else {
      run_generic_topology_with_modules(cfg, &self.module_set)
    }
  }
}
