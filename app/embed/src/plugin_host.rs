//! Per-core embedded plugin and native PG 19 C-ABI extension coordinator.

use core::cell::{Cell, RefCell};
use std::path::PathBuf;

use anydb_base::SqlType;
#[cfg(feature = "pg_abi")]
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_err::{PgDiag, SQLSTATE_FEATURE_NOT_SUPPORTED};
use anydb_pg_spi::PgResult;
#[cfg(feature = "pg_abi")]
use anydb_plugin::pg_abi::{CFuncSpec, ControlInstallReq, PgAbiHost, PreparedControlInstall};
#[cfg(feature = "pg_abi")]
use anydb_plugin_spi::PluginVolatility;
use anydb_plugin_spi::{
  AvailableExtension, InstalledExtension, PluginRegistry, PluginSet, normalize_ext_name,
};

/// Persistent record of an installed extension stored inside `EmbedMetaImage`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedExtension {
  /// Extension name.
  pub name: String,
  /// Target schema name.
  pub schema: String,
  /// Extension version string.
  pub version: String,
  /// Whether schema relocation is permitted.
  pub relocatable: bool,
  /// Description string.
  pub comment: String,
  /// Whether installed via native C `.control`/`.so` ABI.
  pub from_native_abi: bool,
}

/// Persistent record of a loaded C-language function stored inside `EmbedMetaImage`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersistedCFunc {
  /// SQL function name.
  pub name: String,
  /// Shared object path or `$libdir/...` spec.
  pub module_path: String,
  /// Exported C symbol name.
  pub symbol: String,
  /// Positional SQL parameter types.
  pub arg_ty_li: Vec<SqlType>,
  /// Return SQL type.
  pub ret_ty: SqlType,
  /// Whether `RETURNS SETOF` is enabled.
  pub returns_set: bool,
  /// `STRICT` (`RETURNS NULL ON NULL INPUT`).
  pub strict: bool,
  /// Execution volatility (`0` immutable, `1` stable, `2` volatile).
  pub volatility: u8,
}

/// Owned C-language function loading specification passed to [`EmbedPluginHost::load_c_func`].
#[derive(Debug, Clone)]
pub(crate) struct CFuncLoadReq {
  pub sql_name: String,
  pub module_path: String,
  pub link_symbol: String,
  pub arg_ty_li: Vec<SqlType>,
  pub ret_ty: SqlType,
  pub strict: bool,
  pub returns_set: bool,
  pub volatility: u8,
}

/// Thread-local coordinator bridging [`PluginRegistry`] and optional `pg_abi` C-ABI loading.
pub struct EmbedPluginHost {
  #[cfg(feature = "pg_abi")]
  abi: RefCell<PgAbiHost>,
  native_abi_enabled: Cell<bool>,
  c_func_li: RefCell<Vec<PersistedCFunc>>,
}

impl Default for EmbedPluginHost {
  fn default() -> Self {
    Self::new()
  }
}

impl EmbedPluginHost {
  /// Initializes the per-core plugin host, pinning exported C-ABI shims when `pg_abi` is enabled.
  #[must_use]
  pub fn new() -> Self {
    #[cfg(feature = "pg_abi")]
    let abi = RefCell::new(PgAbiHost::new());
    Self {
      #[cfg(feature = "pg_abi")]
      abi,
      native_abi_enabled: Cell::new(cfg!(feature = "pg_abi")),
      c_func_li: RefCell::new(Vec::new()),
    }
  }

  /// Applies native directory search paths and ABI toggle from `set`.
  pub fn configure_from_set(&self, set: &PluginSet) {
    self.native_abi_enabled.set(set.native_abi_enabled());
    for dir in set.native_dir_li() {
      self.add_native_dir(dir.clone());
    }
  }

  /// Appends a search directory containing `.control`, `--ver.sql`, and `.so` files.
  pub fn add_native_dir(&self, dir: PathBuf) {
    #[cfg(feature = "pg_abi")]
    self.abi.borrow_mut().add_search_dir(dir);
    #[cfg(not(feature = "pg_abi"))]
    let _ = dir;
  }

  /// Whether native PG 19 C `.so` loading is active for this engine core.
  #[inline]
  pub fn native_abi_enabled(&self) -> bool {
    cfg!(feature = "pg_abi") && self.native_abi_enabled.get()
  }

  /// Resolves, loads, and registers a `LANGUAGE C` V1 function into `registry`.
  pub(crate) fn load_c_func(
    &self,
    req: CFuncLoadReq,
    registry: &mut PluginRegistry,
    record: bool,
  ) -> PgResult<()> {
    if !self.native_abi_enabled() {
      return Err(PgDiag::new(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "native PostgreSQL C extensions require the `pg_abi` feature",
      ));
    }
    #[cfg(feature = "pg_abi")]
    {
      let volatility = match req.volatility {
        1 => PluginVolatility::Stable,
        2 => PluginVolatility::Volatile,
        _ => PluginVolatility::Immutable,
      };
      let func_def = self
        .abi
        .borrow_mut()
        .load_c_func(
          CFuncSpec {
            sql_name: &req.sql_name,
            mod_spec: &req.module_path,
            link_symbol: &req.link_symbol,
            arg_ty_li: req.arg_ty_li.clone(),
            ret_ty: req.ret_ty,
            strict: req.strict,
            returns_set: req.returns_set,
            volatility,
          },
          registry,
        )
        .map_err(|err| PgDiag::new(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      registry.register_func(func_def);

      if record {
        let mut list = self.c_func_li.borrow_mut();
        let persisted = PersistedCFunc {
          name: req.sql_name.to_ascii_lowercase(),
          module_path: req.module_path,
          symbol: req.link_symbol,
          arg_ty_li: req.arg_ty_li,
          ret_ty: req.ret_ty,
          returns_set: req.returns_set,
          strict: req.strict,
          volatility: req.volatility,
        };
        list.retain(|item| item.name != persisted.name);
        list.push(persisted);
      }
      Ok(())
    }
    #[cfg(not(feature = "pg_abi"))]
    {
      let _ = (
        req.sql_name,
        req.module_path,
        req.link_symbol,
        req.arg_ty_li,
        req.ret_ty,
        req.strict,
        req.returns_set,
        req.volatility,
        registry,
        record,
      );
      Err(PgDiag::new(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "native PostgreSQL C extensions require the `pg_abi` feature",
      ))
    }
  }

  /// Synchronizes a GUC mutation into registered C extension variables when loaded.
  pub fn sync_guc_to_abi(&self, name: &str, value: &str, registry: &mut PluginRegistry) {
    #[cfg(feature = "pg_abi")]
    if self.native_abi_enabled() {
      let _ = self.abi.borrow().update_guc(name, value, registry);
    }
    #[cfg(not(feature = "pg_abi"))]
    let _ = (name, value, registry);
  }

  /// Prepares installation metadata and SQL statements from a `.control` + `--ver.sql` bundle.
  #[cfg(feature = "pg_abi")]
  pub fn prepare_control_install(
    &self,
    name: &str,
    schema: Option<&str>,
    version: Option<&str>,
    cascade: bool,
  ) -> PgResult<PreparedControlInstall> {
    if !self.native_abi_enabled() {
      return Err(PgDiag::new(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("extension \"{name}\" is not available"),
      ));
    }
    self
      .abi
      .borrow()
      .prepare_control_install(ControlInstallReq {
        name,
        schema,
        version,
        cascade,
      })
      .map_err(|err| PgDiag::new(SQLSTATE_FEATURE_NOT_SUPPORTED, err.to_string()))
  }

  /// Prepares upgrade script statements from a `.control` upgrade chain.
  #[cfg(feature = "pg_abi")]
  pub fn prepare_control_update(
    &self,
    name: &str,
    from_ver: &str,
    to_ver: Option<&str>,
    target_schema: &str,
  ) -> PgResult<(String, Vec<String>)> {
    if !self.native_abi_enabled() {
      return Err(PgDiag::new(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("extension \"{name}\" upgrade is not available"),
      ));
    }
    self
      .abi
      .borrow()
      .prepare_control_update(name, from_ver, to_ver, target_schema)
      .map_err(|err| PgDiag::new(SQLSTATE_INTERNAL_ERROR, err.to_string()))
  }

  /// Installed extensions merged from the per-core registry.
  pub fn installed_extension_li(&self, registry: &PluginRegistry) -> Vec<InstalledExtension> {
    registry.installed_li()
  }

  /// Available extensions merged across built-in Rust plugins and discovered `.control` manifests.
  pub fn available_extension_li(&self, registry: &PluginRegistry) -> Vec<AvailableExtension> {
    #[cfg(feature = "pg_abi")]
    let mut out = registry.available_li();
    #[cfg(not(feature = "pg_abi"))]
    let out = registry.available_li();
    #[cfg(feature = "pg_abi")]
    if self.native_abi_enabled() {
      for ctrl in self.abi.borrow().available_control_li() {
        let cname = normalize_ext_name(&ctrl.name);
        if !out.iter().any(|existing| existing.name == cname) {
          let installed_version = registry.installed(&cname).map(|ext| ext.version.clone());
          out.push(AvailableExtension {
            name: cname,
            default_version: ctrl.default_version,
            installed_version,
            comment: ctrl.comment,
          });
        }
      }
      out.sort_by(|a, b| a.name.cmp(&b.name));
    }
    out
  }

  /// Captures installed extensions and loaded C functions for `EmbedMetaImage`.
  pub fn snapshot_extensions(
    &self,
    registry: &PluginRegistry,
  ) -> (Vec<PersistedExtension>, Vec<PersistedCFunc>) {
    let ext_li = registry
      .installed_li()
      .into_iter()
      .map(|ext| PersistedExtension {
        name: ext.name,
        schema: ext.schema,
        version: ext.version,
        relocatable: ext.relocatable,
        comment: ext.comment,
        from_native_abi: ext.from_native_abi,
      })
      .collect();
    let c_li = self.c_func_li.borrow().clone();
    (ext_li, c_li)
  }

  /// Restores persisted built-in extensions and C functions into `registry`.
  pub fn restore_extensions(
    &self,
    ext_li: &[PersistedExtension],
    c_li: &[PersistedCFunc],
    registry: &mut PluginRegistry,
  ) {
    for ext in ext_li {
      if ext.from_native_abi {
        let key = normalize_ext_name(&ext.name);
        if !registry.is_installed(&key) {
          let _ = registry.record_installed(InstalledExtension {
            oid: 0,
            name: key,
            schema: ext.schema.clone(),
            version: ext.version.clone(),
            relocatable: ext.relocatable,
            comment: ext.comment.clone(),
            from_native_abi: true,
            func_name_li: Vec::new(),
            func_sig_li: Vec::new(),
            type_name_li: Vec::new(),
            op_def_li: Vec::new(),
            guc_name_li: Vec::new(),
            index_am_li: Vec::new(),
            require_li: Vec::new(),
          });
        }
      } else if registry.has_builtin(&ext.name) {
        let _ =
          registry.install_builtin(&ext.name, Some(&ext.schema), Some(&ext.version), true, true);
      }
    }
    self.c_func_li.borrow_mut().clear();
    for cf in c_li {
      let _ = self.load_c_func(
        CFuncLoadReq {
          sql_name: cf.name.clone(),
          module_path: cf.module_path.clone(),
          link_symbol: cf.symbol.clone(),
          arg_ty_li: cf.arg_ty_li.clone(),
          ret_ty: cf.ret_ty,
          strict: cf.strict,
          returns_set: cf.returns_set,
          volatility: cf.volatility,
        },
        registry,
        true,
      );
    }
  }
}
