//! Thread-safe Rust-as-config plugin recipes populated per worker core.

use core::fmt;
use std::path::PathBuf;

use crate::{
  def::{
    PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginTypeDef, normalize_ext_name,
  },
  func::PluginFuncDef,
  host::{PluginHost, Result},
  registry::PluginRegistry,
};

/// Lifecycle callback executed during `CREATE EXTENSION` or `DROP EXTENSION`.
pub type PluginHook = fn(&mut dyn PluginHost) -> Result<()>;

/// Complete declarative descriptor captured once when a provider joins a core.
///
/// The descriptor is the single contract of [`PgPlugin`]: installation copies
/// every listed object into the target view, and the optional lifecycle hooks
/// run only while the corresponding SQL command executes.
#[derive(Debug, Clone)]
pub struct PluginSpec {
  /// Extension metadata and Cargo feature mapping.
  pub manifest: PluginManifest,
  /// SQL scalar / SRF functions registered on install.
  pub func_li: Vec<PluginFuncDef>,
  /// SQL operators registered on install.
  pub op_li: Vec<PluginOpDef>,
  /// Custom SQL types registered on install.
  pub type_li: Vec<PluginTypeDef>,
  /// Extension GUCs registered on install.
  pub guc_li: Vec<PluginGucDef>,
  /// Custom index access methods registered on install.
  pub index_am_li: Vec<PluginIndexAmDef>,
  /// Callback run during `CREATE EXTENSION`.
  pub install_hook: Option<PluginHook>,
  /// Callback run during `DROP EXTENSION`.
  pub drop_hook: Option<PluginHook>,
}

impl PluginSpec {
  /// Builds a descriptor with no contributed objects and no lifecycle hooks.
  #[must_use]
  pub fn new(manifest: PluginManifest) -> Self {
    Self {
      manifest,
      func_li: Vec::new(),
      op_li: Vec::new(),
      type_li: Vec::new(),
      guc_li: Vec::new(),
      index_am_li: Vec::new(),
      install_hook: None,
      drop_hook: None,
    }
  }

  /// Replaces the contributed function list.
  #[must_use]
  pub fn with_func_li(mut self, func_li: Vec<PluginFuncDef>) -> Self {
    self.func_li = func_li;
    self
  }

  /// Replaces the contributed operator list.
  #[must_use]
  pub fn with_op_li(mut self, op_li: Vec<PluginOpDef>) -> Self {
    self.op_li = op_li;
    self
  }

  /// Replaces the contributed type list.
  #[must_use]
  pub fn with_type_li(mut self, type_li: Vec<PluginTypeDef>) -> Self {
    self.type_li = type_li;
    self
  }

  /// Replaces the contributed GUC list.
  #[must_use]
  pub fn with_guc_li(mut self, guc_li: Vec<PluginGucDef>) -> Self {
    self.guc_li = guc_li;
    self
  }

  /// Replaces the contributed index access method list.
  #[must_use]
  pub fn with_index_am_li(mut self, index_am_li: Vec<PluginIndexAmDef>) -> Self {
    self.index_am_li = index_am_li;
    self
  }

  /// Attaches the `CREATE EXTENSION` lifecycle callback.
  #[must_use]
  pub fn with_install_hook(mut self, hook: PluginHook) -> Self {
    self.install_hook = Some(hook);
    self
  }

  /// Attaches the `DROP EXTENSION` lifecycle callback.
  #[must_use]
  pub fn with_drop_hook(mut self, hook: PluginHook) -> Self {
    self.drop_hook = Some(hook);
    self
  }
}

/// Trait implemented by every built-in `plugin/*` provider and custom Rust plugin.
pub trait PgPlugin {
  /// Complete descriptor captured once on the owning worker core.
  fn spec(&self) -> PluginSpec;
}

/// Thread-safe factory producing one plugin descriptor per worker core.
///
/// Capturing the descriptor directly removes the intermediate `Rc<dyn PgPlugin>`
/// allocation; the plugin value only lives inside the factory closure.
pub type PluginFactory = Box<dyn Fn() -> PluginSpec + Send + Sync>;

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

  /// Registers a clonable plugin as available for `CREATE EXTENSION`.
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || plugin.spec()),
      auto_install: false,
    });
    self
  }

  /// Registers a clonable plugin and preinstalls it on core boot.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || plugin.spec()),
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
      factory: Box::new(move || factory().spec()),
      auto_install: false,
    });
    self
  }

  /// Registers a per-core factory whose plugin is preinstalled on core boot.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || factory().spec()),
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
  /// Runs in two passes so that a preinstalled plugin may depend on another
  /// plugin registered later in the same [`PluginSet`], regardless of order.
  pub fn populate(&self, registry: &mut PluginRegistry) -> Result<()> {
    let mut auto_name_li = Vec::new();
    for entry in &self.entry_li {
      let spec = (entry.factory)();
      let name = normalize_ext_name(&spec.manifest.name);
      if entry.auto_install {
        auto_name_li.push(name);
      }
      registry.register_spec(spec);
    }
    for name in auto_name_li {
      registry.install_preinstalled(&name)?;
    }
    Ok(())
  }
}
