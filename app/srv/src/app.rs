//! Rust-as-config builder API (`ServerApp`) for launching `anydbd` with pluggable engines.
//!
//! The builder is typestate-gated: a [`ServerApp<Unconfigured, M>`] only exposes
//! configuration entry points, and [`ServerApp::run`] exists solely on a
//! [`ServerApp<Configured, M>`], which always owns a resolved [`DaemonCfg`].

use std::{path::PathBuf, process::ExitCode};

#[cfg(feature = "dns")]
use anydb_dns_server::DnsServerModule;
#[cfg(feature = "mail_send")]
use anydb_mail_server::MailServerModule;
#[cfg(feature = "role-sql")]
pub use anydb_pg_engine::PgModule;
#[cfg(feature = "role-sql")]
use anydb_plugin::builtin_plugin_set;
#[cfg(feature = "role-sql")]
use anydb_plugin_core::PluginSet;
#[cfg(feature = "role-sql")]
use anydb_spi_plugin::PgPlugin;
use anydb_spi_proto::{EmptyModule, ModuleChain, ServerModule, ServerModuleDesc, ServerModuleSet};
use anydb_spi_type::EngineId;

#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service;
use crate::{
  config::{self, DaemonCfg},
  error::{Error, Result},
  role::{CompiledRoleMask, validate_node_roles},
  server,
};

/// Marker state of a builder that has no configuration yet.
pub struct Unconfigured;
/// Marker state of a builder that owns one validated configuration.
pub struct Configured(DaemonCfg);

/// Default compile-time [`ServerModuleSet`] pre-populated with enabled non-PG protocol services.
#[cfg(all(feature = "dns", feature = "mail_send"))]
pub type DefaultModuleSet =
  ModuleChain<ModuleChain<EmptyModule, DnsServerModule>, MailServerModule>;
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
  #[cfg(feature = "role-sql")]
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
      #[cfg(feature = "role-sql")]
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
      #[cfg(feature = "role-sql")]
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
      #[cfg(feature = "role-sql")]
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
      #[cfg(feature = "role-sql")]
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
      #[cfg(feature = "role-sql")]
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
  #[cfg(feature = "role-sql")]
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin(plugin);
    self
  }

  /// Registers a custom Rust [`PgPlugin`] and automatically installs it on core boot.
  #[cfg(feature = "role-sql")]
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin(plugin);
    self
  }

  /// Registers a per-core factory for `!Send` / `Rc` plugins.
  #[cfg(feature = "role-sql")]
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
  #[cfg(feature = "role-sql")]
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
  #[cfg(feature = "role-sql")]
  #[must_use]
  pub fn with_plugin_set(mut self, plugin_set: PluginSet) -> Self {
    self.plugin_set = plugin_set;
    self
  }

  /// Enables or disables loading native PG 19 `.control`/`.so` extensions.
  #[cfg(feature = "role-sql")]
  #[must_use]
  pub fn with_native_abi(mut self, enabled: bool) -> Self {
    self.plugin_set = self.plugin_set.with_native_abi(enabled);
    self
  }

  /// Appends a search directory containing `.control`, `--ver.sql`, and `.so` artifacts.
  #[cfg(feature = "role-sql")]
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
    let module_engine_li: Vec<EngineId> = self
      .module_set
      .desc_li()
      .into_iter()
      .map(|desc| desc.engine)
      .collect();
    let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &module_engine_li)?;
    if roles.worker && !cfg!(feature = "worker_workerd") {
      return Err(Error::Invalid(String::from(
        "worker role requested without a compiled worker runtime",
      )));
    }
    if roles.cron && !cfg!(feature = "role-cron") {
      return Err(Error::Invalid(String::from(
        "cron role requested without role-cron compiled",
      )));
    }
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    if roles.dns || roles.mail {
      service::validate_startup_for(&cfg.conf_dir, roles.dns, roles.mail)?;
    }
    if roles.sql {
      #[cfg(feature = "role-sql")]
      {
        return server::run_topology_with_modules_and_roles(
          cfg,
          &self.plugin_set,
          &self.module_set,
          roles,
        );
      }
      #[cfg(not(feature = "role-sql"))]
      {
        return Err(Error::Invalid(String::from(
          "sql role requested without role-sql compiled",
        )));
      }
    }
    server::run_generic_topology_with_modules_and_roles(cfg, &self.module_set, roles)
  }
}
