//! Per-core embedded plugin and native PG 19 C-ABI extension coordinator.

use core::cell::{Cell, RefCell};
use std::path::PathBuf;

use anydb_base::{DatabaseId, SchemaId, SqlType, TenantId};
#[cfg(feature = "pg_abi")]
use anydb_pg_abi::{AbiScope, CFuncSpec, ControlInstallReq, PgAbiHost, PreparedControlInstall};
use anydb_pg_err::SQLSTATE_FEATURE_NOT_SUPPORTED;
#[cfg(feature = "pg_abi")]
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
#[cfg(feature = "pg_abi")]
use anydb_plugin_spi::PluginVolatility;
use anydb_plugin_spi::{
  AvailableExtension, InstallExtOpt, InstalledExtension, PluginRegistry, PluginScope, PluginSet,
  normalize_ext_name,
};
use ihash::HashMap;

use crate::plugin_txn::CFuncLoadReq;

/// Persisted `(schema, object)` locator of one extension object.
type MetaLoc = (SchemaId, u64);
/// Extension records of one database keyed by lower-case extension name.
type ExtMap = HashMap<String, PersistedExtension>;
/// Extension locators of one database keyed by lower-case object name.
type MetaLocMap = HashMap<String, MetaLoc>;
/// Snapshot key of one persisted C function: scope, name and argument types.
type CFuncSigKey = (PluginScope, String, Vec<SqlType>);

/// Runtime extension state owned by exactly one [`PluginScope`].
///
/// The compiled-in [`anydb_plugin_spi::BuiltinCatalog`] is shared by every
/// database on a worker core; everything that can differ per database lives
/// here so no record, locator or loaded C function leaks across scopes.
#[derive(Default, Clone)]
pub(crate) struct EmbedDbState {
  /// Full local installation records.
  ext_map: ExtMap,
  /// Persisted extension locators.
  ext_meta_map: MetaLocMap,
  /// Persisted C-function locators.
  c_func_meta_map: MetaLocMap,
  /// C-language functions loaded by this database.
  c_func_li: Vec<PersistedCFunc>,
}

impl EmbedDbState {
  /// Inserts or replaces one loaded C-function record.
  pub(crate) fn record_c_func(&mut self, cf: PersistedCFunc) {
    self.c_func_li.retain(|item| item.name != cf.name);
    self.c_func_li.push(cf);
  }

  /// Removes one loaded C-function record by lower-case name.
  pub(crate) fn remove_c_func(&mut self, name: &str) {
    let lower = name.to_ascii_lowercase();
    self.c_func_li.retain(|item| item.name != lower);
  }

  /// Returns one loaded C-function record by name.
  pub(crate) fn c_func_record(&self, name: &str) -> Option<PersistedCFunc> {
    let lower = name.to_ascii_lowercase();
    self
      .c_func_li
      .iter()
      .find(|item| item.name == lower)
      .cloned()
  }
}

pub(crate) type ExtRow = (TenantId, DatabaseId, SchemaId, u64, PersistedExtension);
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

/// Thread-local coordinator bridging [`PluginRegistry`] and optional `pg_abi` C-ABI loading.
pub struct EmbedPluginHost {
  #[cfg(feature = "pg_abi")]
  abi: RefCell<PgAbiHost>,
  native_abi_enabled: Cell<bool>,
  /// Per-`(tenant, database)` runtime extension state.
  state_map: RefCell<HashMap<PluginScope, EmbedDbState>>,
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
      state_map: RefCell::new(HashMap::default()),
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
      let prev_scope = registry.active_scope();
      registry.set_scope(req.db_scope);
      let loaded = self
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
            scope: req.scope,
          },
          registry,
        )
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()));
      registry.set_scope(prev_scope);
      let func_def = loaded?;
      registry.register_func_in(req.db_scope, func_def);

      if record {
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
        self
          .state_map
          .borrow_mut()
          .entry(req.db_scope)
          .or_default()
          .record_c_func(persisted);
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
        req.db_scope,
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
  ///
  /// Scoped registry state is owned by the caller; this only updates the
  /// extension's own C storage.
  pub fn sync_guc_to_abi(&self, name: &str, value: &str) {
    #[cfg(feature = "pg_abi")]
    if self.native_abi_enabled() {
      let _ = self.abi.borrow().update_guc(name, value);
    }
    #[cfg(not(feature = "pg_abi"))]
    let _ = (name, value);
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
    let scope = PluginScope::new(tenant_id, db_id);
    let state_map = self.state_map.borrow();
    registry
      .installed_li_in(scope)
      .into_iter()
      .filter(|ext| {
        let key = normalize_ext_name(&ext.name);
        if state_map
          .get(&scope)
          .is_some_and(|state| state.ext_meta_map.contains_key(&key))
        {
          return true;
        }
        // Auto-installed plugins never write a catalog row, so they have no
        // owning database and stay visible everywhere.
        !state_map
          .values()
          .any(|state| state.ext_meta_map.contains_key(&key))
      })
      .map(|mut ext| {
        let key = normalize_ext_name(&ext.name);
        if let Some(record) = state_map
          .get(&scope)
          .and_then(|state| state.ext_map.get(&key))
        {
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
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow_mut()
      .entry(scope)
      .or_default()
      .ext_map
      .insert(normalize_ext_name(&ext.name), ext.clone());
  }

  /// Removes one local installation record.
  pub(crate) fn take_ext_record(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PersistedExtension> {
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow_mut()
      .get_mut(&scope)
      .and_then(|state| state.ext_map.remove(&normalize_ext_name(name)))
  }

  /// Returns the local installation record of one extension.
  pub(crate) fn ext_record_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PersistedExtension> {
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow()
      .get(&scope)
      .and_then(|state| state.ext_map.get(&normalize_ext_name(name)))
      .cloned()
  }

  /// Drops every extension and C-function state owned by one database.
  ///
  /// Every database view is an independent installation owner, so dropping one
  /// database always releases its own runtime entries even when another
  /// database still has the same extension installed.
  pub(crate) fn drop_db_state(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    registry: &mut PluginRegistry,
  ) {
    let scope = PluginScope::new(tenant_id, db_id);
    let removed = self
      .state_map
      .borrow_mut()
      .remove(&scope)
      .unwrap_or_default();
    for name in removed.ext_meta_map.into_keys() {
      let _ = registry.drop_extension_in(scope, &name, true);
    }
  }

  /// Whether one database installed `name`.
  pub(crate) fn is_ext_installed(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> bool {
    let scope = PluginScope::new(tenant_id, db_id);
    let key = normalize_ext_name(name);
    self
      .state_map
      .borrow()
      .get(&scope)
      .is_some_and(|state| state.ext_meta_map.contains_key(&key))
  }

  /// Whether any other database still references the C function `name`.
  pub(crate) fn other_db_c_func_reference(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> bool {
    let scope = PluginScope::new(tenant_id, db_id);
    let key = name.to_ascii_lowercase();
    self.state_map.borrow().iter().any(|(other, state)| {
      *other != scope
        && (state.c_func_meta_map.contains_key(&key)
          || state.c_func_li.iter().any(|cf| cf.name == key))
    })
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
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow_mut()
      .entry(scope)
      .or_default()
      .ext_meta_map
      .insert(normalize_ext_name(name), (schema_id, object_id));
  }

  /// Returns `(schema_id, object_id)` of a persisted extension.
  pub(crate) fn ext_meta_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow()
      .get(&scope)
      .and_then(|state| state.ext_meta_map.get(&normalize_ext_name(name)))
      .copied()
  }

  /// Removes and returns `(schema_id, object_id)` of a persisted extension.
  pub(crate) fn take_ext_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow_mut()
      .get_mut(&scope)
      .and_then(|state| state.ext_meta_map.remove(&normalize_ext_name(name)))
  }

  /// Lists `(name, object_id)` of every extension installed in one schema.
  pub(crate) fn ext_li_in_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, u64)> {
    let scope = PluginScope::new(tenant_id, db_id);
    let state_map = self.state_map.borrow();
    state_map
      .get(&scope)
      .map(|state| {
        state
          .ext_meta_map
          .iter()
          .filter(|(_, (sid, _))| *sid == schema_id)
          .map(|(name, (_, oid))| (name.clone(), *oid))
          .collect()
      })
      .unwrap_or_default()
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
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow_mut()
      .entry(scope)
      .or_default()
      .c_func_meta_map
      .insert(name.to_ascii_lowercase(), (schema_id, object_id));
  }

  /// Returns `(schema_id, object_id)` of a persisted C function.
  pub(crate) fn c_func_meta_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow()
      .get(&scope)
      .and_then(|state| state.c_func_meta_map.get(&name.to_ascii_lowercase()))
      .copied()
  }

  /// Removes and returns `(schema_id, object_id)` of a persisted C function.
  pub(crate) fn take_c_func_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<(SchemaId, u64)> {
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow_mut()
      .get_mut(&scope)
      .and_then(|state| state.c_func_meta_map.remove(&name.to_ascii_lowercase()))
  }

  /// Lists `(name, object_id)` of every C function registered in one schema.
  pub(crate) fn c_func_li_in_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, u64)> {
    let scope = PluginScope::new(tenant_id, db_id);
    let state_map = self.state_map.borrow();
    state_map
      .get(&scope)
      .map(|state| {
        state
          .c_func_meta_map
          .iter()
          .filter(|(_, (sid, _))| *sid == schema_id)
          .map(|(name, (_, oid))| (name.clone(), *oid))
          .collect()
      })
      .unwrap_or_default()
  }

  /// Removes one loaded C function from the host records of `scope`.
  pub(crate) fn remove_c_func(&self, scope: PluginScope, name: &str) {
    if let Some(state) = self.state_map.borrow_mut().get_mut(&scope) {
      state.remove_c_func(name);
    }
  }

  /// Returns one loaded C-function record of `scope`.
  pub(crate) fn c_func_record_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<PersistedCFunc> {
    let scope = PluginScope::new(tenant_id, db_id);
    self
      .state_map
      .borrow()
      .get(&scope)
      .and_then(|state| state.c_func_record(name))
  }

  /// Restores one loaded C-function record (or removes it when `prev` is `None`).
  pub(crate) fn restore_c_func_record(
    &self,
    scope: PluginScope,
    name: &str,
    prev: Option<PersistedCFunc>,
  ) {
    let mut state_map = self.state_map.borrow_mut();
    let state = state_map.entry(scope).or_default();
    match prev {
      Some(record) => state.record_c_func(record),
      None => state.remove_c_func(name),
    }
  }

  /// Reconciles persisted extensions and loaded C functions into `registry`.
  pub(crate) fn restore_catalog_ext_li(
    &self,
    ext_li: &[ExtRow],
    c_li: &[CFuncRow],
    registry: &mut PluginRegistry,
  ) {
    let mut fresh: HashMap<PluginScope, EmbedDbState> = HashMap::default();
    for (tenant_id, db_id, schema_id, object_id, ext) in ext_li {
      let state = fresh
        .entry(PluginScope::new(*tenant_id, *db_id))
        .or_default();
      let key = normalize_ext_name(&ext.name);
      state
        .ext_meta_map
        .insert(key.clone(), (*schema_id, *object_id));
      state.ext_map.insert(key, ext.clone());
    }
    let live_sig_li: Vec<CFuncSigKey> = c_li
      .iter()
      .map(|(tenant_id, db_id, _, _, cf)| {
        (
          PluginScope::new(*tenant_id, *db_id),
          cf.name.to_ascii_lowercase(),
          cf.arg_ty_li.clone(),
        )
      })
      .collect();
    for (removed_scope, state) in self.state_map.replace(fresh) {
      // Reload is the only path that observes a remote `DROP FUNCTION`; a
      // still-live row keeps its handler until the snapshot re-applies it.
      for cf in &state.c_func_li {
        let live = live_sig_li.iter().any(|(scope, name, arg_ty_li)| {
          *scope == removed_scope && name.as_str() == cf.name.as_str() && arg_ty_li == &cf.arg_ty_li
        });
        if !live {
          registry.remove_func_in(removed_scope, &cf.name, &cf.arg_ty_li, false);
        }
      }
      for name in state.ext_meta_map.into_keys() {
        let still_live = self
          .state_map
          .borrow()
          .get(&removed_scope)
          .is_some_and(|restored| restored.ext_meta_map.contains_key(&name));
        if !still_live {
          let _ = registry.drop_extension_in(removed_scope, &name, true);
        }
      }
    }
    for (tenant_id, db_id, _, _, ext) in ext_li {
      let scope = PluginScope::new(*tenant_id, *db_id);
      let key = normalize_ext_name(&ext.name);
      if ext.from_native_abi {
        if let Some(existing) = registry.installed_in(scope, &key)
          && (existing.schema != ext.schema || existing.version != ext.version)
        {
          let _ = registry.drop_extension_in(scope, &key, true);
        }
        if !registry.is_installed_in(scope, &key) {
          let _ = registry.record_installed_in(
            scope,
            InstalledExtension {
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
            },
          );
        }
      } else if registry.has_builtin(&ext.name) {
        if let Some(existing) = registry.installed_in(scope, &key)
          && (existing.schema != ext.schema || existing.version != ext.version)
        {
          let _ = registry.drop_extension_in(scope, &key, true);
        }
        if !registry.is_installed_in(scope, &key) {
          let _ = registry.install_builtin_in(
            scope,
            &ext.name,
            InstallExtOpt {
              schema: Some(&ext.schema),
              version: Some(&ext.version),
              if_not_exists: true,
              cascade: true,
            },
            None,
          );
        }
      }
    }
    {
      let mut state_map = self.state_map.borrow_mut();
      for (tenant_id, db_id, schema_id, object_id, cf) in c_li {
        let state = state_map
          .entry(PluginScope::new(*tenant_id, *db_id))
          .or_default();
        state
          .c_func_meta_map
          .insert(cf.name.to_ascii_lowercase(), (*schema_id, *object_id));
        state.c_func_li.clear();
      }
    }
    for (tenant_id, db_id, _, _, cf) in c_li {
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
          db_scope: PluginScope::new(*tenant_id, *db_id),
          #[cfg(feature = "pg_abi")]
          scope: AbiScope::new(*tenant_id, *db_id),
        },
        registry,
        true,
      );
    }
  }
}
