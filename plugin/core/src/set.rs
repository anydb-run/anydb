//! Extension specification, plugin trait, and core-wide plugin set builder.

use core::fmt;
use std::path::PathBuf;

use anydb_spi_plugin::{
  PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginResult, PluginTypeDef,
};

use crate::{def::PluginFuncDef, host::PluginHost, registry::PluginRegistry};

/// Lifecycle callback executed during `CREATE EXTENSION` or `DROP EXTENSION`.
pub type PluginHook = fn(&mut dyn PluginHost) -> PluginResult<()>;

/// Complete extension registration specification returned by [`PgPlugin::spec`].
#[derive(Clone)]
pub struct PluginSpec {
  /// Extension control metadata.
  pub manifest: PluginManifest,
  /// Functions contributed by the extension.
  pub func_li: Vec<PluginFuncDef>,
  /// Operators contributed by the extension.
  pub op_li: Vec<PluginOpDef>,
  /// Custom types contributed by the extension.
  pub type_li: Vec<PluginTypeDef>,
  /// Custom GUC definitions contributed by the extension.
  pub guc_li: Vec<PluginGucDef>,
  /// Custom index access methods / operator classes contributed by the extension.
  pub index_am_li: Vec<PluginIndexAmDef>,
  /// Optional hook invoked during `CREATE EXTENSION`.
  pub install_hook: Option<PluginHook>,
  /// Optional hook invoked during `DROP EXTENSION`.
  pub drop_hook: Option<PluginHook>,
}

impl PluginSpec {
  /// Creates an empty specification for `manifest`.
  #[must_use]
  pub const fn new(manifest: PluginManifest) -> Self {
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

  /// Sets the contributed function list.
  #[must_use]
  pub fn with_func_li(mut self, func_li: Vec<PluginFuncDef>) -> Self {
    self.func_li = func_li;
    self
  }

  /// Sets the contributed operator list.
  #[must_use]
  pub fn with_op_li(mut self, op_li: Vec<PluginOpDef>) -> Self {
    self.op_li = op_li;
    self
  }

  /// Sets the contributed type list.
  #[must_use]
  pub fn with_type_li(mut self, type_li: Vec<PluginTypeDef>) -> Self {
    self.type_li = type_li;
    self
  }

  /// Sets the contributed GUC list.
  #[must_use]
  pub fn with_guc_li(mut self, guc_li: Vec<PluginGucDef>) -> Self {
    self.guc_li = guc_li;
    self
  }

  /// Sets the contributed index access method list.
  #[must_use]
  pub fn with_index_am_li(mut self, index_am_li: Vec<PluginIndexAmDef>) -> Self {
    self.index_am_li = index_am_li;
    self
  }

  /// Attaches an install-time hook.
  #[must_use]
  pub const fn with_install_hook(mut self, hook: PluginHook) -> Self {
    self.install_hook = Some(hook);
    self
  }

  /// Attaches a drop-time hook.
  #[must_use]
  pub const fn with_drop_hook(mut self, hook: PluginHook) -> Self {
    self.drop_hook = Some(hook);
    self
  }
}

/// Trait implemented by compiled-in PostgreSQL extensions (`plugin/builtin` or user crates).
pub trait PgPlugin {
  /// Builds the full extension manifest and object definitions.
  fn spec(&self) -> PluginSpec;
}

/// Thread-safe factory producing one [`PluginSpec`] per worker core.
pub type PluginFactory = Box<dyn Fn() -> PluginSpec + Send + Sync>;

struct PluginEntry {
  factory: PluginFactory,
  preinstalled: bool,
}

/// Send+Sync set of built-in extensions configured on an engine instance.
#[derive(Default)]
pub struct PluginSet {
  entry_li: Vec<PluginEntry>,
  native_abi: bool,
  native_dir_li: Vec<PathBuf>,
}

impl fmt::Debug for PluginSet {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PluginSet")
      .field("plugin_cnt", &self.entry_li.len())
      .field("native_abi", &self.native_abi)
      .field("native_dir_li", &self.native_dir_li)
      .finish()
  }
}

impl PluginSet {
  /// Empty plugin set with native ABI disabled.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers an extension as available for `CREATE EXTENSION`.
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || plugin.spec()),
      preinstalled: false,
    });
    self
  }

  /// Registers an extension and marks it for automatic core-wide preinstallation.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || plugin.spec()),
      preinstalled: true,
    });
    self
  }

  /// Registers an extension using a custom factory closure.
  #[must_use]
  pub fn with_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || factory().spec()),
      preinstalled: false,
    });
    self
  }

  /// Registers an auto-preinstalled extension using a custom factory closure.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || factory().spec()),
      preinstalled: true,
    });
    self
  }

  /// Enables or disables native `.control`/`.so` discovery.
  #[must_use]
  pub const fn with_native_abi(mut self, enabled: bool) -> Self {
    self.native_abi = enabled;
    self
  }

  /// Appends a search directory for native extensions.
  #[must_use]
  pub fn with_native_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.native_dir_li.push(dir.into());
    self
  }

  /// Whether native `.so` loading is enabled.
  #[inline]
  #[must_use]
  pub const fn native_abi_enabled(&self) -> bool {
    self.native_abi
  }

  /// Configured native extension search directories.
  #[inline]
  #[must_use]
  pub fn native_dir_li(&self) -> &[PathBuf] {
    &self.native_dir_li
  }

  /// Number of configured plugin factories.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.entry_li.len()
  }

  /// Whether zero plugins are configured.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }

  /// Populates `registry` with all configured plugins and preinstalls auto entries.
  pub fn populate(&self, registry: &mut PluginRegistry) -> PluginResult<()> {
    let mut preinstall_li = Vec::new();
    for entry in &self.entry_li {
      let spec = (entry.factory)();
      let name = spec.manifest.name.clone();
      registry.register_spec(spec);
      if entry.preinstalled {
        preinstall_li.push(name);
      }
    }
    for name in preinstall_li {
      let _ = registry.install_preinstalled(&name)?;
    }
    Ok(())
  }
}
