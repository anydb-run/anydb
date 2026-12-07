//! Per-core embedded plugin and native PG 19 C-ABI extension coordinator.

use core::cell::{Cell, RefCell};
use std::path::PathBuf;

use anydb_base::{DatabaseId, SchemaId, SqlType, TenantId};
use anydb_pg_err::SQLSTATE_FEATURE_NOT_SUPPORTED;
#[cfg(feature = "pg_abi")]
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
#[cfg(feature = "pg_abi")]
use anydb_plugin::pg_abi::{CFuncSpec, ControlInstallReq, PgAbiHost, PreparedControlInstall};
#[cfg(feature = "pg_abi")]
use anydb_plugin_spi::PluginVolatility;
use anydb_plugin_spi::{
  AvailableExtension, InstalledExtension, PluginRegistry, PluginSet, normalize_ext_name,
};
use ihash::HashMap;

/// `(tenant, database, lower-case object name)` key of one extension record.
type ExtKey = (TenantId, DatabaseId, String);
/// Persisted `(schema, object)` locator of one extension object.
type MetaLoc = (SchemaId, u64);
/// Extension records keyed by [`ExtKey`].
type ExtMap = HashMap<ExtKey, PersistedExtension>;
/// Extension locators keyed by [`ExtKey`].
type MetaLocMap = HashMap<ExtKey, MetaLoc>;
/// Persisted extension row `(tenant, database, schema, object id, record)`.
pub(crate) type ExtRow = (TenantId, DatabaseId, SchemaId, u64, PersistedExtension);
/// Persisted C-language function row `(tenant, database, schema, object id, record)`.
pub(crate) type CFuncRow = (TenantId, DatabaseId, SchemaId, u64, PersistedCFunc);

/// Persistent record of an installed extension stored inside `SYS_META_EXT`.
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

/// Persistent record of a loaded C-language function stored inside `SYS_META_EXT`.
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
  /// Full local installation records per `(tenant, database, name)`.
  ext_map: RefCell<ExtMap>,
  ext_meta_map: RefCell<MetaLocMap>,
  c_func_meta_map: RefCell<MetaLocMap>,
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
      ext_map: RefCell::new(HashMap::default()),
      ext_meta_map: RefCell::new(HashMap::default()),
      c_func_meta_map: RefCell::new(HashMap::default()),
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
      return Err(pg_error(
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
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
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
      Err(pg_error(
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
      return Err(pg_error(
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
      .map_err(|err| pg_error(SQLSTATE_FEATURE_NOT_SUPPORTED, err.to_string()))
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
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("extension \"{name}\" upgrade is not available"),
      ));
    }
    self
      .abi
      .borrow()
      .prepare_control_update(name, from_ver, to_ver, target_schema)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))
  }

  /// Installed extensions visible inside one `(tenant, database)` pair.
  ///
  /// The shared registry holds one runtime entry per extension name, while
  /// `SYS_META_EXT` records which databases installed it. Filtering here keeps
  /// `pg_extension` from leaking another database's installation.
  pub fn installed_extension_li(
    &self,
    registry: &PluginRegistry,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Vec<InstalledExtension> {
    let local = self.ext_meta_map.borrow();
    let records = self.ext_map.borrow();
    registry
      .installed_li()
      .into_iter()
      .filter(|ext| {
        let key = normalize_ext_name(&ext.name);
        if local.contains_key(&(tenant_id, db_id, key.clone())) {
          return true;
        }
        // Auto-installed plugins never write a catalog row, so they have no
        // owning database and stay visible everywhere.
        !local.keys().any(|(_, _, name)| *name == key)
      })
      .map(|mut ext| {
        if let Some(record) = records.get(&(tenant_id, db_id, normalize_ext_name(&ext.name))) {
          ext.schema.clone_from(&record.schema);
          ext.version.clone_from(&record.version);
          ext.relocatable = record.relocatable;
          ext.comment.clone_from(&record.comment);
        }
        ext
      })
      .collect()
  }

  /// Records the full local installation record of one extension.
  pub(crate) fn record_ext_record(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    ext: &PersistedExtension,
  ) {
    self.ext_map.borrow_mut().insert(
      (tenant_id, db_id, normalize_ext_name(&ext.name)),
      ext.clone(),
    );
  }

  /// Removes one local installation record.
  pub(crate) fn take_ext_record(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PersistedExtension> {
    self
      .ext_map
      .borrow_mut()
      .remove(&(tenant_id, db_id, normalize_ext_name(name)))
  }

  /// Returns the local installation record of one extension.
  pub(crate) fn ext_record_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PersistedExtension> {
    self
      .ext_map
      .borrow()
      .get(&(tenant_id, db_id, normalize_ext_name(name)))
      .cloned()
  }

  /// Drops every extension and C-function state owned by one database.
  ///
  /// The shared registry keeps one runtime entry per extension name, so an
  /// extension is unloaded only when no other database still references it.
  pub(crate) fn drop_db_state(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    registry: &mut PluginRegistry,
  ) {
    let ext_name_li: Vec<String> = self
      .ext_meta_map
      .borrow()
      .keys()
      .filter(|(tid, db, _)| *tid == tenant_id && *db == db_id)
      .map(|(_, _, name)| name.clone())
      .collect();
    let c_func_name_li: Vec<String> = self
      .c_func_meta_map
      .borrow()
      .keys()
      .filter(|(tid, db, _)| *tid == tenant_id && *db == db_id)
      .map(|(_, _, name)| name.clone())
      .collect();
    self
      .ext_meta_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == tenant_id && *db == db_id));
    self
      .ext_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == tenant_id && *db == db_id));
    self
      .c_func_meta_map
      .borrow_mut()
      .retain(|(tid, db, _), _| !(*tid == tenant_id && *db == db_id));
    for name in ext_name_li {
      if !self.other_db_ext_reference(tenant_id, db_id, &name) {
        let _ = registry.drop_extension(&name, true);
      }
    }
    for name in c_func_name_li {
      if !self.other_db_c_func_reference(tenant_id, db_id, &name) {
        self.remove_c_func(&name);
      }
    }
  }

  /// Whether one database installed `name`.
  pub(crate) fn is_ext_installed(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> bool {
    self
      .ext_meta_map
      .borrow()
      .contains_key(&(tenant_id, db_id, normalize_ext_name(name)))
  }

  /// Whether any other database still references the extension `name`.
  pub(crate) fn other_db_ext_reference(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> bool {
    let key = normalize_ext_name(name);
    self
      .ext_meta_map
      .borrow()
      .keys()
      .any(|(tid, db, ext)| *ext == key && !(*tid == tenant_id && *db == db_id))
  }

  /// Whether any other database still references the C function `name`.
  pub(crate) fn other_db_c_func_reference(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> bool {
    let key = name.to_ascii_lowercase();
    self
      .c_func_meta_map
      .borrow()
      .keys()
      .any(|(tid, db, func)| *func == key && !(*tid == tenant_id && *db == db_id))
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

  /// Records `(schema_id, object_id)` of a persisted extension.
  pub(crate) fn record_ext_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    self.ext_meta_map.borrow_mut().insert(
      (tenant_id, db_id, normalize_ext_name(name)),
      (schema_id, object_id),
    );
  }

  /// Returns `(schema_id, object_id)` of a persisted extension.
  pub(crate) fn ext_meta_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .ext_meta_map
      .borrow()
      .get(&(tenant_id, db_id, normalize_ext_name(name)))
      .copied()
  }

  /// Removes and returns `(schema_id, object_id)` of a persisted extension.
  pub(crate) fn take_ext_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .ext_meta_map
      .borrow_mut()
      .remove(&(tenant_id, db_id, normalize_ext_name(name)))
  }

  /// Lists `(name, object_id)` of every extension installed in one schema.
  pub(crate) fn ext_li_in_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, u64)> {
    self
      .ext_meta_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), (sid, _))| *tid == tenant_id && *db == db_id && *sid == schema_id)
      .map(|((_, _, name), (_, oid))| (name.clone(), *oid))
      .collect()
  }

  /// Records `(schema_id, object_id)` of a persisted C function.
  pub(crate) fn record_c_func_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    self.c_func_meta_map.borrow_mut().insert(
      (tenant_id, db_id, name.to_ascii_lowercase()),
      (schema_id, object_id),
    );
  }

  /// Returns `(schema_id, object_id)` of a persisted C function.
  pub(crate) fn c_func_meta_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .c_func_meta_map
      .borrow()
      .get(&(tenant_id, db_id, name.to_ascii_lowercase()))
      .copied()
  }

  /// Removes and returns `(schema_id, object_id)` of a persisted C function.
  pub(crate) fn take_c_func_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .c_func_meta_map
      .borrow_mut()
      .remove(&(tenant_id, db_id, name.to_ascii_lowercase()))
  }

  /// Lists `(name, object_id)` of every C function registered in one schema.
  pub(crate) fn c_func_li_in_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, u64)> {
    self
      .c_func_meta_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), (sid, _))| *tid == tenant_id && *db == db_id && *sid == schema_id)
      .map(|((_, _, name), (_, oid))| (name.clone(), *oid))
      .collect()
  }

  /// Removes one loaded C function from the host records.
  pub(crate) fn remove_c_func(&self, name: &str) {
    let lower = name.to_ascii_lowercase();
    self.c_func_li.borrow_mut().retain(|cf| cf.name != lower);
  }

  /// Reconciles persisted extensions and loaded C functions into `registry`.
  pub(crate) fn restore_catalog_ext_li(
    &self,
    ext_li: &[ExtRow],
    c_li: &[CFuncRow],
    registry: &mut PluginRegistry,
  ) {
    let mut prev_ext = self.ext_meta_map.borrow_mut();
    for ((_, _, name), _) in prev_ext.drain() {
      let still_present = ext_li
        .iter()
        .any(|(_, _, _, _, ext)| normalize_ext_name(&ext.name) == name);
      if !still_present {
        let _ = registry.drop_extension(&name, true);
      }
    }
    let mut ext_records = self.ext_map.borrow_mut();
    ext_records.clear();
    for (tenant_id, db_id, schema_id, object_id, ext) in ext_li {
      let key = normalize_ext_name(&ext.name);
      prev_ext.insert((*tenant_id, *db_id, key.clone()), (*schema_id, *object_id));
      ext_records.insert((*tenant_id, *db_id, key.clone()), ext.clone());
      if ext.from_native_abi {
        if let Some(existing) = registry.installed(&key)
          && (existing.schema != ext.schema || existing.version != ext.version)
        {
          let _ = registry.drop_extension(&key, true);
        }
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
        if let Some(existing) = registry.installed(&key)
          && (existing.schema != ext.schema || existing.version != ext.version)
        {
          let _ = registry.drop_extension(&key, true);
        }
        if !registry.is_installed(&key) {
          let _ =
            registry.install_builtin(&ext.name, Some(&ext.schema), Some(&ext.version), true, true);
        }
      }
    }
    drop(prev_ext);

    self.c_func_li.borrow_mut().clear();
    let mut cf_map = self.c_func_meta_map.borrow_mut();
    cf_map.clear();
    for (tenant_id, db_id, schema_id, object_id, cf) in c_li {
      cf_map.insert(
        (*tenant_id, *db_id, cf.name.to_ascii_lowercase()),
        (*schema_id, *object_id),
      );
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
