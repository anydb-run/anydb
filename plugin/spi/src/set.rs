//! Thread-safe Rust-as-config plugin recipes populated per worker core.

use core::fmt;
use std::{path::PathBuf, rc::Rc};

use crate::{
  def::{
    PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginTypeDef, normalize_ext_name,
  },
  func::PluginFuncDef,
  host::{PluginHost, Result},
  registry::PluginRegistry,
};

/// Trait implemented by every built-in `plugin/*` provider and custom Rust plugin.
pub trait PgPlugin {
  /// Extension metadata and Cargo feature mapping.
  fn manifest(&self) -> PluginManifest;

  /// SQL scalar / SRF functions registered when installed.
  ///
  /// Returning an owned list lets plugins that capture per-core state build
  /// descriptors on demand without leaking `'static` slices; static providers
  /// clone their read-only descriptor tables instead.
  fn func_li(&self) -> Vec<PluginFuncDef> {
    Vec::new()
  }

  /// SQL operators registered when installed.
  fn op_li(&self) -> Vec<PluginOpDef> {
    Vec::new()
  }

  /// Custom SQL types registered when installed.
  fn type_li(&self) -> Vec<PluginTypeDef> {
    Vec::new()
  }

  /// Extension GUC settings registered when installed.
  fn guc_li(&self) -> Vec<PluginGucDef> {
    Vec::new()
  }

  /// Custom index access methods registered when installed.
  fn index_am_li(&self) -> Vec<PluginIndexAmDef> {
    Vec::new()
  }

  /// Whether core boot should automatically install this plugin without `CREATE EXTENSION`.
  fn auto_install(&self) -> bool {
    false
  }

  /// Lifecycle callback executed during `CREATE EXTENSION`.
  fn on_install(&self, _host: &mut dyn PluginHost) -> Result<()> {
    Ok(())
  }

  /// Lifecycle callback executed during `DROP EXTENSION`.
  fn on_drop(&self, _host: &mut dyn PluginHost) -> Result<()> {
    Ok(())
  }
}

/// Thread-safe factory producing a single-core `!Send` plugin instance on each worker thread.
pub type PluginFactory = Box<dyn Fn() -> Rc<dyn PgPlugin> + Send + Sync>;

struct PluginEntry {
  factory: PluginFactory,
  auto_install: bool,
}

/// Thread-safe Rust-as-config plugin recipe passed cleanly across `hio::run_each` cores.
///
/// Users compose built-in and custom [`PgPlugin`] implementations in `main.rs` via
/// [`PluginSet`]; each SQL worker core invokes the factories once on its own thread to
/// populate its thread-local [`PluginRegistry`] without `Arc` or `Mutex`.
pub struct PluginSet {
  entry_li: Vec<PluginEntry>,
  native_dir_li: Vec<PathBuf>,
  enable_native_abi: bool,
}

impl fmt::Debug for PluginSet {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PluginSet")
      .field("entry_cnt", &self.entry_li.len())
      .field("native_dir_li", &self.native_dir_li)
      .field("enable_native_abi", &self.enable_native_abi)
      .finish_non_exhaustive()
  }
}

impl Default for PluginSet {
  fn default() -> Self {
    Self::new()
  }
}

impl PluginSet {
  /// Creates an empty plugin configuration with native PG C-ABI loading enabled.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry_li: Vec::new(),
      native_dir_li: Vec::new(),
      enable_native_abi: true,
    }
  }

  /// Registers a clonable plugin as available for `CREATE EXTENSION` (or auto-installed if `plugin.auto_install()`).
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    let auto_install = plugin.auto_install();
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Rc::new(plugin.clone())),
      auto_install,
    });
    self
  }

  /// Registers a clonable plugin and automatically installs it on core boot.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Rc::new(plugin.clone())),
      auto_install: true,
    });
    self
  }

  /// Registers a per-core factory for plugins holding `!Send` / `Rc` state.
  #[must_use]
  pub fn with_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Rc::new(factory())),
      auto_install: false,
    });
    self
  }

  /// Registers a per-core factory whose plugin is automatically installed on core boot.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Rc::new(factory())),
      auto_install: true,
    });
    self
  }

  /// Enables or disables loading native PostgreSQL `.so`/`.control` extensions.
  #[must_use]
  pub const fn with_native_abi(mut self, enabled: bool) -> Self {
    self.enable_native_abi = enabled;
    self
  }

  /// Appends a search directory containing `.control` / `--ver.sql` / `.so` files.
  #[must_use]
  pub fn with_native_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    let path = dir.into();
    if !self.native_dir_li.contains(&path) {
      self.native_dir_li.push(path);
    }
    self
  }

  /// Whether native PostgreSQL C-ABI extension loading is enabled.
  #[must_use]
  pub const fn native_abi_enabled(&self) -> bool {
    self.enable_native_abi
  }

  /// Custom search directories configured for `.control`/`.so` discovery.
  #[must_use]
  pub fn native_dir_li(&self) -> &[PathBuf] {
    &self.native_dir_li
  }

  /// Number of configured Rust plugin entries.
  #[must_use]
  pub const fn len(&self) -> usize {
    self.entry_li.len()
  }

  /// Whether no Rust plugin entries have been added.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }

  /// Instantiates every configured plugin on the calling SQL worker core into `registry`.
  ///
  /// Runs in two passes so that an auto-installed plugin may depend on another
  /// plugin registered later in the same [`PluginSet`], regardless of order.
  pub fn populate(&self, registry: &mut PluginRegistry) -> Result<()> {
    let mut manifest_once_li = Vec::with_capacity(self.entry_li.len());
    let mut auto_name_li = Vec::new();
    for entry in &self.entry_li {
      let plugin = (entry.factory)();
      let manifest = plugin.manifest();
      let name = normalize_ext_name(&manifest.name);
      if entry.auto_install || plugin.auto_install() {
        auto_name_li.push(name.clone());
      }
      manifest_once_li.push((name, manifest, plugin));
    }
    for (name, manifest, plugin) in manifest_once_li {
      registry.register_builtin_with_manifest(name, plugin, manifest);
    }
    for name in auto_name_li {
      registry.install_builtin(&name, None, None, true, true)?;
    }
    Ok(())
  }
}
