//! Rust-as-config builder API (`ServerApp`) for launching `anydbd` with custom plugins.
//!
//! The builder is typestate-gated: a [`ServerApp<Unconfigured>`] only exposes
//! configuration entry points, and [`ServerApp::run`] exists solely on a
//! [`ServerApp<Configured>`], which always owns a resolved [`DaemonCfg`].

use std::{path::PathBuf, process::ExitCode};

#[cfg(feature = "pg")]
use anydb_plugin::builtin_plugin_set;
#[cfg(feature = "pg")]
use anydb_plugin_spi::{PgPlugin, PluginSet};

#[cfg(not(feature = "pg"))]
use crate::server::run_topology;
#[cfg(feature = "pg")]
use crate::server::run_topology_with_plugin_set;
use crate::{
  config::{self, DaemonCfg},
  error::Result,
};

/// Marker state of a builder that has no configuration yet.
pub struct Unconfigured;
/// Marker state of a builder that owns one validated configuration.
pub struct Configured(DaemonCfg);

/// Declarative daemon builder allowing custom [`PgPlugin`] registration.
pub struct ServerApp<S = Unconfigured> {
  /// Configuration state carried by the typestate.
  state: S,
  /// Registered plugins.
  #[cfg(feature = "pg")]
  plugin_set: PluginSet,
}

impl Default for ServerApp<Unconfigured> {
  fn default() -> Self {
    Self::new()
  }
}

impl ServerApp<Unconfigured> {
  /// Starts a `ServerApp` preloaded with every Cargo-feature-enabled built-in plugin.
  #[must_use]
  pub fn new() -> Self {
    Self {
      state: Unconfigured,
      #[cfg(feature = "pg")]
      plugin_set: builtin_plugin_set(),
    }
  }

  /// Starts a minimal `ServerApp` with zero preloaded built-in plugins.
  #[must_use]
  pub fn empty() -> Self {
    Self {
      state: Unconfigured,
      #[cfg(feature = "pg")]
      plugin_set: PluginSet::new(),
    }
  }

  /// Supplies an explicit daemon configuration instead of parsing CLI / `.nt` files.
  #[must_use]
  pub fn with_config(self, cfg: DaemonCfg) -> ServerApp<Configured> {
    ServerApp {
      state: Configured(cfg),
      #[cfg(feature = "pg")]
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
}

impl<S> ServerApp<S> {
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
}

impl ServerApp<Configured> {
  /// Runs the configured daemon.
  ///
  /// # Errors
  ///
  /// Returns a validation, runtime, listener or topology boot failure.
  pub fn run(self) -> Result<()> {
    let mut cfg = self.state.0;
    // A programmatic caller can bypass `build_cfg`, so the embedded engine
    // configuration is validated here as well: an empty `pd_endpoint_li` must
    // fail on every engine path, not only on the PostgreSQL one.
    cfg.engine = cfg.engine.validate()?.into_inner();
    #[cfg(feature = "pg")]
    {
      run_topology_with_plugin_set(cfg, &self.plugin_set)
    }
    #[cfg(not(feature = "pg"))]
    {
      run_topology(cfg)
    }
  }
}
