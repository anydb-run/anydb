//! Rust-as-config builder API (`ServerApp`) for launching `anydbd` with custom plugins.

use std::{path::PathBuf, process::ExitCode};

#[cfg(feature = "pg")]
use anydb_plugin::builtin_plugin_set;
#[cfg(feature = "pg")]
use anydb_plugin_spi::{PgPlugin, PluginSet};
#[cfg(feature = "mock")]
use hio::Runtime;

#[cfg(all(not(feature = "pg"), feature = "mock"))]
use crate::server::run;
#[cfg(not(feature = "pg"))]
use crate::server::run_topology;
#[cfg(feature = "pg")]
use crate::server::run_topology_with_plugin_set;
#[cfg(all(feature = "pg", feature = "mock"))]
use crate::server::run_with_plugin_set;
use crate::{
  config::{self, DaemonCfg},
  error::{Error, Result},
};

/// Declarative daemon builder allowing custom [`PgPlugin`] registration in `main.rs`.
pub struct ServerApp {
  cfg: Option<DaemonCfg>,
  #[cfg(feature = "pg")]
  plugin_set: PluginSet,
}

impl Default for ServerApp {
  fn default() -> Self {
    Self::new()
  }
}

impl ServerApp {
  /// Starts a `ServerApp` preloaded with every Cargo-feature-enabled built-in plugin.
  #[must_use]
  pub fn new() -> Self {
    Self {
      cfg: None,
      #[cfg(feature = "pg")]
      plugin_set: builtin_plugin_set(),
    }
  }

  /// Starts a minimal `ServerApp` with zero preloaded built-in plugins.
  #[must_use]
  pub fn empty() -> Self {
    Self {
      cfg: None,
      #[cfg(feature = "pg")]
      plugin_set: PluginSet::new(),
    }
  }

  /// Supplies an explicit daemon configuration instead of parsing CLI / `.nt` files.
  #[must_use]
  pub fn with_config(mut self, cfg: DaemonCfg) -> Self {
    self.cfg = Some(cfg);
    self
  }

  /// Registers a custom Rust [`PgPlugin`] as available for `CREATE EXTENSION`.
  #[cfg(feature = "pg")]
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin(plugin);
    self
  }

  /// Registers a custom Rust [`PgPlugin`] and automatically installs it on core boot.
  #[cfg(feature = "pg")]
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin(plugin);
    self
  }

  /// Registers a per-core factory for `!Send` / `Rc` plugins.
  #[cfg(feature = "pg")]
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
  #[cfg(feature = "pg")]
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
  #[cfg(feature = "pg")]
  #[must_use]
  pub fn with_plugin_set(mut self, plugin_set: PluginSet) -> Self {
    self.plugin_set = plugin_set;
    self
  }

  /// Enables or disables loading native PG 19 `.control`/`.so` extensions.
  #[cfg(feature = "pg")]
  #[must_use]
  pub fn with_native_abi(mut self, enabled: bool) -> Self {
    self.plugin_set = self.plugin_set.with_native_abi(enabled);
    self
  }

  /// Appends a search directory containing `.control`, `--ver.sql`, and `.so` artifacts.
  #[cfg(feature = "pg")]
  #[must_use]
  pub fn with_native_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.plugin_set = self.plugin_set.with_native_dir(dir);
    self
  }

  /// Parses CLI flags / `.nt` config (unless [`Self::with_config`] was called) and boots the daemon.
  pub fn run_cli(self) -> ExitCode {
    log_init::init();
    let cfg = match self.cfg {
      Some(cfg) => cfg,
      None => {
        let Some(matches) = config::parse_arg() else {
          return ExitCode::SUCCESS;
        };
        let path = matches.get_one::<String>("config").map(PathBuf::from);
        let result =
          config::load_file_cfg(path.as_deref()).and_then(|file| config::build_cfg(&matches, file));
        match result {
          Ok(cfg) => cfg,
          Err(error) => {
            log::error!("error: {error}");
            return ExitCode::FAILURE;
          }
        }
      }
    };
    let app = Self {
      cfg: Some(cfg),
      #[cfg(feature = "pg")]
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

  /// Runs the configured daemon directly using [`Self::with_config`].
  ///
  /// # Errors
  ///
  /// Returns an error if no config was provided or on runtime/listener/topology boot failure.
  pub fn run(self) -> Result<()> {
    let cfg = self.cfg.ok_or_else(|| {
      Error::Server(String::from(
        "ServerApp::run requires with_config(...); use run_cli() for CLI arguments",
      ))
    })?;
    #[cfg(all(feature = "pg", feature = "mock"))]
    {
      if !cfg.engine.is_mock() {
        return run_topology_with_plugin_set(cfg, &self.plugin_set);
      }
      let runtime = Runtime::new()?;
      runtime.block_on(run_with_plugin_set(cfg, self.plugin_set))
    }
    #[cfg(all(feature = "pg", not(feature = "mock")))]
    {
      if cfg.engine.is_mock() {
        return Err(Error::Invalid(String::from(
          "pd_endpoint_li must not be empty in a release build",
        )));
      }
      run_topology_with_plugin_set(cfg, &self.plugin_set)
    }
    #[cfg(all(not(feature = "pg"), feature = "mock"))]
    {
      if !cfg.engine.is_mock() {
        return run_topology(cfg);
      }
      let runtime = Runtime::new()?;
      runtime.block_on(run(cfg))
    }
    #[cfg(all(not(feature = "pg"), not(feature = "mock")))]
    {
      if cfg.engine.is_mock() {
        return Err(Error::Invalid(String::from(
          "pd_endpoint_li must not be empty in a release build",
        )));
      }
      run_topology(cfg)
    }
  }
}
