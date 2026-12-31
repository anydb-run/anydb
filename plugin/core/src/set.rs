//! Core-wide plugin set builder feeding [`PluginRegistry`] via canonical [`PgPlugin`].

use core::fmt;
use std::{cell::RefCell, path::PathBuf, rc::Rc};

use anydb_spi_plugin::{PgPlugin, PluginResult};

use crate::{registry::PluginRegistry, scope::ErasedPlugin};

type BoxFactory = Box<dyn Fn() -> PluginResult<Rc<RefCell<dyn ErasedPlugin>>> + Send + Sync>;

struct PluginEntry {
  factory: BoxFactory,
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

  /// Registers a cloneable [`PgPlugin`] as available for `CREATE EXTENSION`.
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Ok(Rc::new(RefCell::new(plugin.clone())))),
      preinstalled: false,
    });
    self
  }

  /// Registers a cloneable [`PgPlugin`] and marks it for automatic core-wide preinstallation.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.entry_li.push(PluginEntry {
      factory: Box::new(move || Ok(Rc::new(RefCell::new(plugin.clone())))),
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
      factory: Box::new(move || Ok(Rc::new(RefCell::new(factory())))),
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
      factory: Box::new(move || Ok(Rc::new(RefCell::new(factory())))),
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

  /// Populates `registry` with fresh per-core plugin instances and preinstalls auto entries.
  pub fn populate(&self, registry: &mut PluginRegistry) -> PluginResult<()> {
    let mut preinstall_li = Vec::new();
    for entry in &self.entry_li {
      let plugin = (entry.factory)()?;
      let name = plugin.borrow().manifest().name.as_ref().to_owned();
      registry.register_builtin_rc(plugin);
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
