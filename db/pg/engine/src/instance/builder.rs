//! Fluent instance builder and core topology selection.

use super::*;

/// Fluent builder assembling a [`AnyDbInstance`] with Rust-as-config plugins.
pub struct AnyDbBuilder {
  cfg: AnyDbConfig,
  plugin_set: PluginSet,
}

impl AnyDbBuilder {
  /// Starts a builder configured with all feature-enabled built-in plugins and default native ABI.
  #[must_use]
  pub fn new(cfg: AnyDbConfig) -> Self {
    Self {
      cfg,
      plugin_set: anydb_plugin::builtin_plugin_set(),
    }
  }

  /// Controls whether feature-enabled built-in extensions (`pg_trgm`, `pgvector`, etc.) are included.
  #[must_use]
  pub fn with_default_builtin_li(mut self, enabled: bool) -> Self {
    if enabled {
      self.plugin_set = anydb_plugin::builtin_plugin_set();
    } else {
      let native = self.plugin_set.native_abi_enabled();
      let dir_li = self.plugin_set.native_dir_li().to_vec();
      let mut fresh = PluginSet::new().with_native_abi(native);
      for dir in dir_li {
        fresh = fresh.with_native_dir(dir);
      }
      self.plugin_set = fresh;
    }
    self
  }

  /// Registers a custom Rust [`anydb_plugin_spi::PgPlugin`] as available for `CREATE EXTENSION`.
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: anydb_plugin_spi::PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin(plugin);
    self
  }

  /// Registers a custom Rust plugin and automatically installs it on core boot.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: anydb_plugin_spi::PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin(plugin);
    self
  }

  /// Registers a per-core factory for plugins holding `!Send` / `Rc` state.
  #[must_use]
  pub fn with_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: anydb_plugin_spi::PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin_factory(factory);
    self
  }

  /// Registers a per-core factory whose plugin is automatically installed on core boot.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: anydb_plugin_spi::PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin_factory(factory);
    self
  }

  /// Replaces the full [`PluginSet`] configuration.
  #[must_use]
  pub fn with_plugin_set(mut self, plugin_set: PluginSet) -> Self {
    self.plugin_set = plugin_set;
    self
  }

  /// Enables or disables native PG 19 `.control`/`.so` discovery when `pg_abi` is compiled in.
  #[must_use]
  pub fn with_native_abi(mut self, enabled: bool) -> Self {
    self.plugin_set = self.plugin_set.with_native_abi(enabled);
    self
  }

  /// Adds a search directory containing native `.control`, `--ver.sql`, and `.so` artifacts.
  #[must_use]
  pub fn with_native_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.plugin_set = self.plugin_set.with_native_dir(dir);
    self
  }

  /// Configured instance options.
  #[inline]
  #[must_use]
  pub fn cfg(&self) -> &AnyDbConfig {
    &self.cfg
  }

  /// Boots the [`AnyDbInstance`] with the configured plugins and native ABI directories.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog, plugin or watcher failure.
  pub async fn build(self) -> Result<AnyDbInstance> {
    AnyDbInstance::build_with_plugin_set(self.cfg, &self.plugin_set).await
  }

  /// Boots the instance over an already built engine.
  ///
  /// The configured plugin set is applied to the injected engine, so an
  /// embedded or test caller keeps the same extension surface as [`Self::build`]
  /// without connecting to PD.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog, plugin or watcher failure.
  pub async fn build_with_engine<B: KvClient, S: CdcFeedSpi, G: GcPd>(
    self,
    engine: EngineCtx<B>,
    cdc_start_ts: Tso,
    cdc_factory: Option<CdcFactory<B, S>>,
    gc: Option<Rc<G>>,
  ) -> Result<AnyDbInstance<B, S, G>> {
    AnyDbInstance::from_engine(
      self.cfg,
      engine,
      &self.plugin_set,
      cdc_start_ts,
      cdc_factory,
      gc,
    )
    .await
  }
}

pub(crate) fn session_auth(
  tenant: &TenantMeta,
  database: &DatabaseMeta,
  role: &TenantRole,
) -> SessionIdentity {
  session_identity(tenant, database, role)
}

/// Selects `worker_core_cnt + 1` CPUs for the instance.
pub(crate) fn select_core_li(cfg: &AnyDbConfig) -> Result<Vec<CoreSpec>> {
  let topo = probe().map_err(|err| Error::Runtime(format!("topology probe failed: {err}")))?;
  let place = if cfg.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.pin_cpu_li.clone())
  };
  let cpu_li = topo.select_core_li(cfg.core_cnt(), place);
  if cpu_li.is_empty() {
    return Err(Error::Runtime(String::from(
      "no eligible CPU for the requested core placement",
    )));
  }
  // A restricted container may deny the affinity syscall. The launcher keeps
  // the selected ids and reports the fallback instead of failing boot.
  if cpu_li.iter().any(|cpu| !pin_verify(cpu.id)) {
    log::warn!(
      "anydb: CPU pinning is restricted; selected cores {:?} run unpinned",
      cpu_li.iter().map(|cpu| cpu.id).collect::<Vec<_>>()
    );
  }
  Ok(
    cpu_li
      .into_iter()
      .enumerate()
      .map(|(idx, cpu)| CoreSpec {
        idx,
        cpu_id: cpu.id,
      })
      .collect(),
  )
}
