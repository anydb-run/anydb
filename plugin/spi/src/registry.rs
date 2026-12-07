//! Per-core extension registry.
//!
//! The registry splits cleanly into three layers:
//! 1. an immutable built-in catalog (manifests captured once at boot);
//! 2. per-database installed extension views recorded from catalog snapshots;
//! 3. the registries (functions/operators/types/GUCs/index AMs) derived from the
//!    installed views and rebuilt atomically on multi-node reloads.
//!
//! Runtime session GUC overrides do not live here; callers pass them through
//! [`crate::PluginHost`] so concurrent sessions never share mutable GUC state.

use core::fmt;
use std::rc::Rc;

use anydb_base::{
  SQLSTATE_DATA_EXCEPTION, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_UNDEFINED_OBJECT, SqlDiag, SqlType,
};
use ihash::{HashMap, HashMapExt};

use crate::{
  def::{
    PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginTypeDef, ascii_lower,
    normalize_ext_name,
  },
  func::{PluginFuncDef, func_key},
  host::{PluginHost, Result, plugin_err},
  scope::{BuiltinCatalog, PluginDelta, PluginScope, PluginUndoOp},
  set::PgPlugin,
};

/// SQLSTATE `dependent_objects_still_exist` (`DROP EXTENSION` without `CASCADE`).
const SQLSTATE_DEPENDENT_OBJECTS_EXIST: &str = "2BP01";

/// Exact function signature owned by an installed extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FuncSig {
  /// Lower-case SQL function name.
  pub name: String,
  /// Positional input parameter types.
  pub arg_ty_li: Vec<SqlType>,
  /// Whether the function accepts trailing extra arguments.
  pub variadic: bool,
}

/// Contributions registered into the runtime maps by one extension install.
#[derive(Default)]
struct Contribution {
  func_sig_li: Vec<FuncSig>,
  func_name_li: Vec<String>,
  op_def_li: Vec<PluginOpDef>,
  type_name_li: Vec<String>,
  guc_name_li: Vec<String>,
  index_am_li: Vec<PluginIndexAmDef>,
}

/// Persistent + runtime record of an installed extension (`pg_extension`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledExtension {
  /// Catalog OID matching PostgreSQL `pg_extension.oid`.
  pub oid: u32,
  /// Canonical extension name.
  pub name: String,
  /// Installed target schema name.
  pub schema: String,
  /// Installed version string.
  pub version: String,
  /// Whether schema relocation is permitted.
  pub relocatable: bool,
  /// Extension description.
  pub comment: String,
  /// `true` when loaded via `.control`/`.so` native ABI; `false` for built-in Rust plugins.
  pub from_native_abi: bool,
  /// Lower-case function names registered by this extension.
  pub func_name_li: Vec<String>,
  /// Exact function signatures owned by this extension (for precise drop).
  pub func_sig_li: Vec<FuncSig>,
  /// Lower-case type names registered by this extension.
  pub type_name_li: Vec<String>,
  /// Operators owned by this extension.
  pub op_def_li: Vec<PluginOpDef>,
  /// GUC names registered by this extension.
  pub guc_name_li: Vec<String>,
  /// Index access methods and the opclasses contributed by this extension.
  pub index_am_li: Vec<PluginIndexAmDef>,
  /// Required prerequisite extension names recorded at install time.
  pub require_li: Vec<String>,
}

/// Summary row for `pg_available_extensions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AvailableExtension {
  /// Extension name.
  pub name: String,
  /// Default version from built-in manifest or `.control` file.
  pub default_version: String,
  /// Currently installed version in the database, if installed.
  pub installed_version: Option<String>,
  /// Description string.
  pub comment: String,
}

/// Options passed to [`PluginRegistry::install_builtin_with_host`].
#[derive(Debug, Clone, Copy, Default)]
pub struct InstallExtOpt<'a> {
  /// Optional target schema override.
  pub schema: Option<&'a str>,
  /// Optional version override.
  pub version: Option<&'a str>,
  /// Ignore when already installed.
  pub if_not_exists: bool,
  /// Recursively install missing prerequisites.
  pub cascade: bool,
}

/// Single-core extension & custom C-function registry shared across SQL bind and execution.
pub struct PluginRegistry {
  next_oid: u32,
  builtin: BuiltinCatalog,
  installed_map: HashMap<String, InstalledExtension>,
  /// Lower-case function name -> candidate overloads.
  func_map: HashMap<String, Vec<PluginFuncDef>>,
  /// Operator symbol -> candidate operand-type overloads.
  op_map: HashMap<String, Vec<PluginOpDef>>,
  type_map: HashMap<String, PluginTypeDef>,
  guc_map: HashMap<String, String>,
  guc_def_map: HashMap<String, PluginGucDef>,
  index_am_map: HashMap<String, PluginIndexAmDef>,
}

impl Default for PluginRegistry {
  fn default() -> Self {
    Self::new()
  }
}

impl fmt::Debug for PluginRegistry {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("PluginRegistry")
      .field("builtin_cnt", &self.builtin.len())
      .field("installed_cnt", &self.installed_map.len())
      .field("func_cnt", &self.func_map.len())
      .finish_non_exhaustive()
  }
}

impl PluginRegistry {
  /// First synthetic `pg_extension.oid` assigned to installed extensions.
  const FIRST_EXT_OID: u32 = 16_384;

  /// Creates an empty registry.
  pub fn new() -> Self {
    Self {
      next_oid: Self::FIRST_EXT_OID,
      builtin: BuiltinCatalog::new(),
      installed_map: HashMap::new(),
      func_map: HashMap::new(),
      op_map: HashMap::new(),
      type_map: HashMap::new(),
      guc_map: HashMap::new(),
      guc_def_map: HashMap::new(),
      index_am_map: HashMap::new(),
    }
  }

  /// Current next candidate extension OID (catalog-assigned OIDs should be seeded here).
  #[must_use]
  pub const fn next_oid(&self) -> u32 {
    self.next_oid
  }

  /// Seeds the next extension OID from a TiKV catalog snapshot.
  pub fn set_next_oid(&mut self, next_oid: u32) {
    self.next_oid = next_oid.max(Self::FIRST_EXT_OID);
  }

  /// Allocates a fresh monotonic extension OID, erroring instead of saturating on overflow.
  fn alloc_oid(&mut self) -> Result<u32> {
    let oid = self.next_oid.max(Self::FIRST_EXT_OID);
    let next = oid.checked_add(1).ok_or_else(|| {
      plugin_err(
        SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
        "extension OID space exhausted",
      )
    })?;
    self.next_oid = next;
    Ok(oid)
  }

  /// Registers an available built-in Rust [`PgPlugin`] provider, capturing its manifest once.
  pub fn register_builtin(&mut self, plugin: Rc<dyn PgPlugin>) {
    let manifest = plugin.manifest();
    let name = normalize_ext_name(&manifest.name);
    self.register_builtin_with_manifest(name, plugin, manifest);
  }

  /// Registers an available built-in provider with an already captured manifest.
  pub fn register_builtin_with_manifest(
    &mut self,
    name: impl Into<String>,
    plugin: Rc<dyn PgPlugin>,
    manifest: PluginManifest,
  ) {
    let key = normalize_ext_name(&name.into());
    self.builtin.register(key, plugin, manifest);
  }

  /// Borrows the immutable compiled-in catalog shared by every database.
  #[inline]
  pub const fn builtin_catalog(&self) -> &BuiltinCatalog {
    &self.builtin
  }

  /// Returns whether a built-in Rust plugin with `name` is compiled in and available.
  pub fn has_builtin(&self, name: &str) -> bool {
    let key = normalize_ext_name(name);
    self.builtin.contains(&key)
  }

  /// Looks up a built-in manifest without installing it.
  pub fn builtin_manifest(&self, name: &str) -> Option<PluginManifest> {
    let key = normalize_ext_name(name);
    self.builtin.get(&key).map(|entry| entry.manifest.clone())
  }

  /// Returns whether an extension is already installed in this database/instance.
  pub fn is_installed(&self, name: &str) -> bool {
    let key = normalize_ext_name(name);
    self.installed_map.contains_key(&key)
  }

  /// Installs a compiled-in Rust plugin, returning `Ok(true)` if newly installed or `Ok(false)` when `if_not_exists` skipped it.
  pub fn install_builtin(
    &mut self,
    name: &str,
    schema: Option<&str>,
    version: Option<&str>,
    if_not_exists: bool,
    cascade: bool,
  ) -> Result<bool> {
    let mut no_host: Option<&mut dyn PluginHost> = None;
    self.install_builtin_inner(
      name,
      InstallExtOpt {
        schema,
        version,
        if_not_exists,
        cascade,
      },
      &mut no_host,
      &mut Vec::new(),
    )
  }

  /// Installs a compiled-in Rust plugin, executing its [`PgPlugin::on_install`] hook when `host` is active.
  pub fn install_builtin_with_host(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    mut host: Option<&mut dyn PluginHost>,
  ) -> Result<bool> {
    self.install_builtin_inner(name, opt, &mut host, &mut Vec::new())
  }

  fn install_builtin_inner(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    host: &mut Option<&mut dyn PluginHost>,
    in_progress: &mut Vec<String>,
  ) -> Result<bool> {
    let key = normalize_ext_name(name);
    if self.installed_map.contains_key(&key) {
      if opt.if_not_exists {
        return Ok(false);
      }
      return Err(plugin_err(
        SQLSTATE_DUPLICATE_OBJECT,
        format!("extension \"{key}\" already exists"),
      ));
    }
    if in_progress.iter().any(|item| item == &key) {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        format!("extension dependency cycle detected at \"{key}\""),
      ));
    }
    in_progress.push(key.clone());
    let outcome = self.install_builtin_checked(&key, opt, host, in_progress);
    in_progress.pop();
    outcome
  }

  fn install_builtin_checked(
    &mut self,
    key: &str,
    opt: InstallExtOpt<'_>,
    host: &mut Option<&mut dyn PluginHost>,
    in_progress: &mut Vec<String>,
  ) -> Result<bool> {
    let entry = self.builtin.get(key).cloned().ok_or_else(|| {
      plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" is not available"),
      )
    })?;
    let manifest = entry.manifest;
    if let Some(requested_ver) = opt.version
      && requested_ver != manifest.default_version
    {
      return Err(plugin_err(
        SQLSTATE_DATA_EXCEPTION,
        format!("extension \"{key}\" has no installation script for version \"{requested_ver}\""),
      ));
    }
    for req in &manifest.require_li {
      let req_key = normalize_ext_name(req);
      if !self.installed_map.contains_key(&req_key) {
        if opt.cascade {
          self.install_builtin_inner(
            &req_key,
            InstallExtOpt {
              schema: opt.schema,
              version: None,
              if_not_exists: true,
              cascade: true,
            },
            host,
            in_progress,
          )?;
        } else {
          return Err(Box::new(
            SqlDiag::new(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("required extension \"{req_key}\" is not installed"),
            )
            .with_hint("Use CASCADE to install required extensions."),
          ));
        }
      }
    }

    let target_schema = opt
      .schema
      .map(str::to_owned)
      .or(manifest.schema.clone())
      .unwrap_or_else(|| String::from("public"));
    let oid = self.alloc_oid()?;
    let contribution = self.register_contribution(&entry.plugin);
    if let Some(sql_host) = host.as_mut().map(|inner| &mut **inner)
      && let Err(err) = entry.plugin.on_install(sql_host)
    {
      self.undo_contribution(&contribution);
      return Err(err);
    }
    let Contribution {
      func_sig_li,
      func_name_li,
      op_def_li,
      type_name_li,
      guc_name_li,
      index_am_li,
    } = contribution;
    self.installed_map.insert(
      key.to_owned(),
      InstalledExtension {
        oid,
        name: key.to_owned(),
        schema: target_schema,
        version: opt
          .version
          .map(str::to_owned)
          .unwrap_or(manifest.default_version),
        relocatable: manifest.relocatable,
        comment: manifest.comment,
        from_native_abi: false,
        func_name_li,
        func_sig_li,
        type_name_li,
        op_def_li,
        guc_name_li,
        index_am_li,
        require_li: manifest.require_li,
      },
    );
    Ok(true)
  }

  /// Registers every object contributed by `plugin`, recording exact ownership.
  fn register_contribution(&mut self, plugin: &Rc<dyn PgPlugin>) -> Contribution {
    let mut contribution = Contribution::default();
    for func in plugin.func_li() {
      let sig = FuncSig {
        name: func.name.clone(),
        arg_ty_li: func.arg_ty_li.clone(),
        variadic: func.variadic,
      };
      if !contribution.func_name_li.contains(&func.name) {
        contribution.func_name_li.push(func.name.clone());
      }
      self.register_func(func);
      contribution.func_sig_li.push(sig);
    }
    for op in plugin.op_li() {
      self.register_op(op.clone());
      contribution.op_def_li.push(op);
    }
    for ty in plugin.type_li() {
      contribution.type_name_li.push(ty.name.clone());
      self.register_type(ty);
    }
    for guc in plugin.guc_li() {
      contribution.guc_name_li.push(guc.name.clone());
      self.register_guc(guc);
    }
    for am in plugin.index_am_li() {
      self.merge_index_am(&am);
      contribution.index_am_li.push(am);
    }
    contribution
  }

  fn undo_contribution(&mut self, contribution: &Contribution) {
    for sig in &contribution.func_sig_li {
      self.remove_func_sig(sig);
    }
    for op in &contribution.op_def_li {
      self.remove_op(op);
    }
    for name in &contribution.type_name_li {
      self.type_map.remove(&normalize_type_key(name));
    }
    for name in &contribution.guc_name_li {
      let key = normalize_type_key(name);
      self.guc_map.remove(&key);
      self.guc_def_map.remove(&key);
    }
    for am in &contribution.index_am_li {
      self.remove_index_am(am);
    }
  }

  /// Registers a scalar or set-returning function (used by both built-in plugins and `LANGUAGE C`).
  pub fn register_func(&mut self, mut func: PluginFuncDef) {
    func.name = func.name.to_ascii_lowercase();
    let entry = self.func_map.entry(func.name.clone()).or_default();
    if let Some(existing) = entry
      .iter_mut()
      .find(|prev| prev.arg_ty_li == func.arg_ty_li && prev.variadic == func.variadic)
    {
      *existing = func;
    } else {
      entry.push(func);
    }
  }

  fn remove_func_sig(&mut self, sig: &FuncSig) {
    let key = sig.name.to_ascii_lowercase();
    let empty = if let Some(entry) = self.func_map.get_mut(&key) {
      entry.retain(|func| !(func.arg_ty_li == sig.arg_ty_li && func.variadic == sig.variadic));
      entry.is_empty()
    } else {
      false
    };
    if empty {
      self.func_map.remove(&key);
    }
  }

  /// Registers an operator backed by a plugin function; duplicate keys overwrite.
  pub fn register_op(&mut self, op: PluginOpDef) {
    let entry = self.op_map.entry(op.symbol.clone()).or_default();
    if let Some(existing) = entry
      .iter_mut()
      .find(|prev| prev.left_ty == op.left_ty && prev.right_ty == op.right_ty)
    {
      *existing = op;
    } else {
      entry.push(op);
    }
  }

  fn remove_op(&mut self, op: &PluginOpDef) {
    let empty = if let Some(entry) = self.op_map.get_mut(&op.symbol) {
      entry.retain(|item| !(item.left_ty == op.left_ty && item.right_ty == op.right_ty));
      entry.is_empty()
    } else {
      false
    };
    if empty {
      self.op_map.remove(&op.symbol);
    }
  }

  /// Registers a custom plugin SQL type.
  pub fn register_type(&mut self, mut ty: PluginTypeDef) {
    ty.name = ty.name.to_ascii_lowercase();
    self.type_map.insert(ty.name.clone(), ty);
  }

  /// Registers a custom plugin GUC variable, seeding its default when unset.
  pub fn register_guc(&mut self, mut guc: PluginGucDef) {
    guc.name = guc.name.to_ascii_lowercase();
    self
      .guc_map
      .entry(guc.name.clone())
      .or_insert_with(|| guc.default_val.clone());
    self.guc_def_map.insert(guc.name.clone(), guc);
  }

  /// Merges the opclasses contributed by `am` into the access method registry.
  fn merge_index_am(&mut self, am: &PluginIndexAmDef) {
    let key = am.name.to_ascii_lowercase();
    let entry = self
      .index_am_map
      .entry(key.clone())
      .or_insert_with(|| PluginIndexAmDef {
        name: key,
        opclass_li: Vec::new(),
      });
    for opclass in &am.opclass_li {
      if !entry.opclass_li.contains(opclass) {
        entry.opclass_li.push(opclass.clone());
      }
    }
  }

  fn remove_index_am(&mut self, owned: &PluginIndexAmDef) {
    let key = owned.name.to_ascii_lowercase();
    let empty = if let Some(entry) = self.index_am_map.get_mut(&key) {
      entry
        .opclass_li
        .retain(|opclass| !owned.opclass_li.contains(opclass));
      entry.opclass_li.is_empty()
    } else {
      false
    };
    if empty {
      self.index_am_map.remove(&key);
    }
  }

  /// Records an installed extension (including extensions loaded via `plugin/pg_abi`).
  ///
  /// Returns the assigned OID, or a `program_limit_exceeded` error when the OID
  /// space is exhausted rather than silently wrapping.
  pub fn record_installed(&mut self, mut ext: InstalledExtension) -> Result<u32> {
    if ext.oid == 0 {
      ext.oid = self.alloc_oid()?;
    } else if ext.oid >= self.next_oid {
      self.next_oid = ext.oid.saturating_add(1);
    }
    let key = normalize_ext_name(&ext.name);
    ext.name = key.clone();
    let oid = ext.oid;
    self.installed_map.insert(key, ext);
    Ok(oid)
  }

  /// Atomically replaces the installed view from a TiKV catalog snapshot.
  ///
  /// Built-in contributions are re-registered from the captured manifests; native
  /// C-function handlers must be re-registered by `plugin/pg_abi` before calling
  /// this method. The rebuild is done into fresh maps so readers never observe a
  /// partially loaded catalog.
  pub fn reconcile(&mut self, installed_li: Vec<InstalledExtension>) -> Result<()> {
    let mut installed_map: HashMap<String, InstalledExtension> =
      HashMap::with_capacity(installed_li.len());
    let mut rebuilt = RegistryMap::default();
    for ext in installed_li {
      let key = normalize_ext_name(&ext.name);
      if !ext.from_native_abi
        && let Some(entry) = self.builtin.get(&key).cloned()
      {
        register_into(&mut rebuilt, &entry.plugin);
      }
      installed_map.insert(key, ext);
    }
    self.installed_map = installed_map;
    self.func_map = rebuilt.func_map;
    self.op_map = rebuilt.op_map;
    self.type_map = rebuilt.type_map;
    self.guc_map = rebuilt.guc_map;
    self.guc_def_map = rebuilt.guc_def_map;
    self.index_am_map = rebuilt.index_am_map;
    Ok(())
  }

  /// Removes an installed extension and any functions/operators/types/GUCs/opclasses it owns.
  pub fn drop_extension(&mut self, name: &str, if_exists: bool) -> Result<bool> {
    self.drop_extension_cascade(name, if_exists, None, false)
  }

  /// Removes an installed extension, running [`PgPlugin::on_drop`] when `host` is supplied.
  pub fn drop_extension_with_host(
    &mut self,
    name: &str,
    if_exists: bool,
    host: Option<&mut dyn PluginHost>,
  ) -> Result<bool> {
    self.drop_extension_cascade(name, if_exists, host, false)
  }

  /// Removes an installed extension, optionally cascading through dependent extensions.
  pub fn drop_extension_cascade(
    &mut self,
    name: &str,
    if_exists: bool,
    mut host: Option<&mut dyn PluginHost>,
    cascade: bool,
  ) -> Result<bool> {
    let key = normalize_ext_name(name);
    if !self.installed_map.contains_key(&key) {
      if if_exists {
        return Ok(false);
      }
      return Err(plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" does not exist"),
      ));
    }
    if !cascade
      && let Some(dependent) = self.installed_map.values().find(|ext| {
        ext.name != key
          && ext
            .require_li
            .iter()
            .any(|req| normalize_ext_name(req) == key)
      })
    {
      let dependent = dependent.name.clone();
      return Err(Box::new(
        SqlDiag::new(
          SQLSTATE_DEPENDENT_OBJECTS_EXIST,
          format!(
            "cannot drop extension \"{key}\" because extension \"{dependent}\" depends on it"
          ),
        )
        .with_hint("Use CASCADE to drop the dependent extension as well."),
      ));
    }
    if cascade {
      let dependent_li: Vec<String> = self
        .installed_map
        .values()
        .filter(|ext| {
          ext.name != key
            && ext
              .require_li
              .iter()
              .any(|req| normalize_ext_name(req) == key)
        })
        .map(|ext| ext.name.clone())
        .collect();
      // Cascaded dependents are removed without lifecycle hooks; their own
      // plugins observe the drop through the catalog reload that follows.
      for dependent in dependent_li {
        self.drop_extension_cascade(&dependent, true, None, true)?;
      }
    }
    if let Some(plugin) = self.builtin.get(&key).map(|entry| entry.plugin.clone())
      && let Some(sql_host) = host.as_mut()
    {
      plugin.on_drop(&mut **sql_host)?;
    }
    let ext = self
      .installed_map
      .remove(&key)
      .ok_or_else(|| plugin_err(SQLSTATE_UNDEFINED_OBJECT, "extension disappeared"))?;
    self.remove_owned(&ext);
    Ok(true)
  }

  fn remove_owned(&mut self, ext: &InstalledExtension) {
    if ext.func_sig_li.is_empty() {
      for name in &ext.func_name_li {
        self.func_map.remove(&name.to_ascii_lowercase());
      }
    } else {
      for sig in &ext.func_sig_li {
        self.remove_func_sig(sig);
      }
    }
    for op in &ext.op_def_li {
      self.remove_op(op);
    }
    for name in &ext.type_name_li {
      self.type_map.remove(&normalize_type_key(name));
    }
    for name in &ext.guc_name_li {
      let key = normalize_type_key(name);
      self.guc_map.remove(&key);
      self.guc_def_map.remove(&key);
    }
    for am in &ext.index_am_li {
      self.remove_index_am(am);
    }
  }

  /// Moves a relocatable installed extension to `new_schema`.
  pub fn rename_extension_schema(&mut self, name: &str, new_schema: &str) -> Result<()> {
    let key = normalize_ext_name(name);
    let Some(ext) = self.installed_map.get_mut(&key) else {
      return Err(plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" does not exist"),
      ));
    };
    if !ext.relocatable {
      return Err(plugin_err(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!("extension \"{key}\" does not support SET SCHEMA"),
      ));
    }
    ext.schema = new_schema.to_owned();
    Ok(())
  }

  /// Updates an installed extension's recorded version string.
  pub fn update_extension_version(&mut self, name: &str, new_version: &str) -> Result<()> {
    let key = normalize_ext_name(name);
    let Some(ext) = self.installed_map.get_mut(&key) else {
      return Err(plugin_err(
        SQLSTATE_UNDEFINED_OBJECT,
        format!("extension \"{key}\" does not exist"),
      ));
    };
    ext.version = new_version.to_owned();
    Ok(())
  }

  /// Looks up a registered custom index access method by name.
  pub fn index_am(&self, name: &str) -> Option<&PluginIndexAmDef> {
    self.index_am_map.get(ascii_lower(name).as_ref())
  }

  /// Returns whether a custom index access method is currently registered.
  pub fn has_index_am(&self, name: &str) -> bool {
    self.index_am(name).is_some()
  }

  /// Looks up the registered definition of a custom GUC.
  pub fn guc_def(&self, name: &str) -> Option<&PluginGucDef> {
    self.guc_def_map.get(ascii_lower(name).as_ref())
  }

  /// Iterates every registered custom GUC definition.
  pub fn guc_def_iter(&self) -> impl Iterator<Item = &PluginGucDef> {
    self.guc_def_map.values()
  }

  /// Looks up a single installed extension record by name.
  pub fn installed(&self, name: &str) -> Option<&InstalledExtension> {
    let key = normalize_ext_name(name);
    self.installed_map.get(&key)
  }

  /// Resolves a plugin function matching `name` and `arg_cnt`, without silently
  /// falling back to an arbitrary overload on arity mismatch.
  pub fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef> {
    let key = func_key(name);
    let cand_li = self.func_map.get(key.as_ref())?;
    cand_li
      .iter()
      .find(|func| func.arg_ty_li.len() == arg_cnt)
      .or_else(|| {
        cand_li
          .iter()
          .find(|func| func.variadic && arg_cnt >= func.arg_ty_li.len())
      })
  }

  /// Resolves a plugin function by exact argument types, handling polymorphic
  /// (`anyelement`/`anynonarray`) and implicit `unknown`/`varchar` coercions.
  pub fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<&PluginFuncDef> {
    let key = func_key(name);
    let cand_li = self.func_map.get(key.as_ref())?;
    let mut best: Option<(u32, &PluginFuncDef)> = None;
    for func in cand_li {
      let Some(score) = func_match_score(arg_ty_li, func) else {
        continue;
      };
      if best.is_none_or(|(best_score, _)| score < best_score) {
        best = Some((score, func));
      }
    }
    best.map(|(_, func)| func)
  }

  /// Resolves a plugin operator by token and operand types, including polymorphic fallbacks.
  pub fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef> {
    let cand_li = self.op_map.get(symbol)?;
    cand_li
      .iter()
      .find(|op| op.left_ty == left_ty && op.right_ty == right_ty)
      .or_else(|| {
        if left_ty == Some(SqlType::Unknown) || right_ty == SqlType::Unknown {
          let norm_left = left_ty.map(|ty| {
            if ty == SqlType::Unknown {
              SqlType::Text
            } else {
              ty
            }
          });
          let norm_right = if right_ty == SqlType::Unknown {
            SqlType::Text
          } else {
            right_ty
          };
          cand_li
            .iter()
            .find(|op| op.left_ty == norm_left && op.right_ty == norm_right)
        } else {
          None
        }
      })
      .or_else(|| {
        cand_li
          .iter()
          .find(|op| op.left_ty == left_ty && op.right_ty == SqlType::AnyElement)
      })
      .or_else(|| {
        cand_li
          .iter()
          .find(|op| op.left_ty == Some(SqlType::AnyElement) && op.right_ty == right_ty)
      })
      .or_else(|| {
        cand_li
          .iter()
          .find(|op| op.left_ty == Some(SqlType::AnyElement) && op.right_ty == SqlType::AnyElement)
      })
  }

  /// Resolves a custom type registered by an installed extension.
  pub fn resolve_type(&self, name: &str) -> Option<&PluginTypeDef> {
    self.type_map.get(ascii_lower(name).as_ref())
  }

  /// Reads a registered extension GUC value.
  pub fn get_guc(&self, name: &str) -> Option<&str> {
    self
      .guc_map
      .get(ascii_lower(name).as_ref())
      .map(String::as_str)
  }

  /// Updates an extension GUC value.
  ///
  /// Session-scoped callers should prefer routing writes through
  /// [`PluginHost::set_guc`] so overrides stay isolated per session.
  pub fn set_guc(&mut self, name: &str, value: impl Into<String>) {
    self
      .guc_map
      .insert(ascii_lower(name).into_owned(), value.into());
  }

  /// Direct mutable access to the internal GUC map for building [`crate::LocalPluginCallCtx`].
  pub fn guc_map_mut(&mut self) -> &mut HashMap<String, String> {
    &mut self.guc_map
  }

  /// Borrows every installed extension record.
  pub fn installed_iter(&self) -> impl Iterator<Item = &InstalledExtension> {
    self.installed_map.values()
  }

  /// Borrows every registered function overload.
  pub fn func_iter(&self) -> impl Iterator<Item = &PluginFuncDef> {
    self.func_map.values().flatten()
  }

  /// Lists every installed extension sorted by OID (`pg_extension`).
  pub fn installed_li(&self) -> Vec<InstalledExtension> {
    let mut out: Vec<InstalledExtension> = self.installed_map.values().cloned().collect();
    out.sort_by_key(|ext| ext.oid);
    out
  }

  /// Lists every built-in and installed extension sorted by name (`pg_available_extensions`).
  pub fn available_li(&self) -> Vec<AvailableExtension> {
    let mut out = Vec::with_capacity(self.builtin.len() + self.installed_map.len());
    for (name, entry) in self.builtin.iter() {
      let installed = self.installed_map.get(name);
      out.push(AvailableExtension {
        name: name.clone(),
        default_version: entry.manifest.default_version.clone(),
        installed_version: installed.map(|ext| ext.version.clone()),
        comment: entry.manifest.comment.clone(),
      });
    }
    for (name, installed) in &self.installed_map {
      if !self.builtin.contains(name) {
        out.push(AvailableExtension {
          name: name.clone(),
          default_version: installed.version.clone(),
          installed_version: Some(installed.version.clone()),
          comment: installed.comment.clone(),
        });
      }
    }
    out.sort_by(|left, right| left.name.cmp(&right.name));
    out
  }

  /// Lists every registered plugin function across all installed extensions.
  pub fn all_func_li(&self) -> Vec<PluginFuncDef> {
    let mut out = Vec::with_capacity(self.func_map.values().map(Vec::len).sum());
    for list in self.func_map.values() {
      out.extend(list.iter().cloned());
    }
    out.sort_by(|left, right| left.name.cmp(&right.name));
    out
  }

  /// Opens a transactional undo log bound to one database scope.
  #[must_use]
  pub fn begin_delta(&self, scope: PluginScope) -> PluginDelta {
    PluginDelta::new(scope)
  }

  /// Applies the recorded reverse operations and empties `delta`.
  pub fn rollback_delta(&mut self, delta: &mut PluginDelta) {
    let op_li = delta.take_all();
    self.apply_undo_li(op_li);
  }

  /// Installs a built-in plugin while recording the transaction undo operation.
  pub fn install_builtin_recorded(
    &mut self,
    name: &str,
    opt: InstallExtOpt<'_>,
    host: Option<&mut dyn PluginHost>,
    delta: &mut PluginDelta,
  ) -> Result<bool> {
    let before_li: Vec<String> = self.installed_map.keys().cloned().collect();
    let installed = self.install_builtin_with_host(name, opt, host)?;
    if installed {
      // Record cascaded prerequisites too, in installation order; the delta
      // replays reverse operations, so dependents unload before their deps.
      for ext in self.installed_li() {
        if !before_li.contains(&ext.name) {
          delta.push(PluginUndoOp::RemoveInstalled(ext.name));
        }
      }
    }
    Ok(installed)
  }

  /// Drops an extension while recording the transaction undo operation.
  pub fn drop_extension_recorded(
    &mut self,
    name: &str,
    if_exists: bool,
    host: Option<&mut dyn PluginHost>,
    delta: &mut PluginDelta,
  ) -> Result<bool> {
    let prev = self.installed(name).cloned();
    let dropped = self.drop_extension_with_host(name, if_exists, host)?;
    if dropped && let Some(ext) = prev {
      delta.push(PluginUndoOp::RestoreInstalled(ext));
    }
    Ok(dropped)
  }

  /// Applies reverse operations in the order supplied by [`PluginDelta`].
  pub fn apply_undo_li(&mut self, op_li: Vec<PluginUndoOp>) {
    for op in op_li {
      match op {
        PluginUndoOp::RemoveFunc(func) => {
          self.remove_func_sig(&FuncSig {
            name: func.name,
            arg_ty_li: func.arg_ty_li,
            variadic: func.variadic,
          });
        }
        PluginUndoOp::RestoreFunc(func) => self.register_func(func),
        PluginUndoOp::RemoveOp(op) => self.remove_op(&op),
        PluginUndoOp::RestoreOp(op) => self.register_op(op),
        PluginUndoOp::RemoveType(name) => {
          self.type_map.remove(&normalize_type_key(&name));
        }
        PluginUndoOp::RestoreType(ty) => self.register_type(ty),
        PluginUndoOp::RemoveGuc(name) => {
          let key = normalize_type_key(&name);
          self.guc_map.remove(&key);
          self.guc_def_map.remove(&key);
        }
        PluginUndoOp::RestoreGuc(guc) => self.register_guc(guc),
        PluginUndoOp::RemoveIndexAm(am) => self.remove_index_am(&am),
        PluginUndoOp::RestoreIndexAm(am) => self.merge_index_am(&am),
        PluginUndoOp::RemoveInstalled(name) => {
          let key = normalize_ext_name(&name);
          if let Some(ext) = self.installed_map.remove(&key) {
            self.remove_owned(&ext);
          }
        }
        PluginUndoOp::RestoreInstalled(ext) => {
          let key = normalize_ext_name(&ext.name);
          if let Some(entry) = self.builtin.get(&key).cloned() {
            self.register_contribution(&entry.plugin);
          }
          self.installed_map.insert(key, ext);
        }
      }
    }
  }
}

fn normalize_type_key(name: &str) -> String {
  name.to_ascii_lowercase()
}

/// Scores how well `actual_li` matches one function signature; `None` means no match.
fn func_match_score(actual_li: &[SqlType], func: &PluginFuncDef) -> Option<u32> {
  let fixed = func.arg_ty_li.len();
  if actual_li.len() < fixed || (!func.variadic && actual_li.len() != fixed) {
    return None;
  }
  let mut score = 0_u32;
  for (actual, target) in actual_li.iter().zip(&func.arg_ty_li) {
    score = score.saturating_add(type_match_score(*actual, *target)?);
  }
  if func.variadic && actual_li.len() > fixed {
    let last = *func.arg_ty_li.last()?;
    for actual in &actual_li[fixed..] {
      score = score.saturating_add(type_match_score(*actual, last)?);
    }
  }
  Some(score)
}

fn type_match_score(actual: SqlType, target: SqlType) -> Option<u32> {
  if actual == target {
    return Some(0);
  }
  match target {
    SqlType::AnyElement
    | SqlType::AnyNonArray
    | SqlType::AnyArray
    | SqlType::AnyCompatible
    | SqlType::AnyCompatibleArray
    | SqlType::AnyCompatibleNonArray => Some(1),
    SqlType::Text if matches!(actual, SqlType::Unknown | SqlType::Varchar) => Some(2),
    _ => None,
  }
}

/// Fresh registries staged by [`PluginRegistry::reconcile`] before atomic swap.
#[derive(Default)]
struct RegistryMap {
  func_map: HashMap<String, Vec<PluginFuncDef>>,
  op_map: HashMap<String, Vec<PluginOpDef>>,
  type_map: HashMap<String, PluginTypeDef>,
  guc_map: HashMap<String, String>,
  guc_def_map: HashMap<String, PluginGucDef>,
  index_am_map: HashMap<String, PluginIndexAmDef>,
}

fn register_into(map: &mut RegistryMap, plugin: &Rc<dyn PgPlugin>) {
  for mut func in plugin.func_li() {
    func.name = func.name.to_ascii_lowercase();
    let entry = map.func_map.entry(func.name.clone()).or_default();
    if let Some(existing) = entry
      .iter_mut()
      .find(|prev| prev.arg_ty_li == func.arg_ty_li && prev.variadic == func.variadic)
    {
      *existing = func;
    } else {
      entry.push(func);
    }
  }
  for op in plugin.op_li() {
    let entry = map.op_map.entry(op.symbol.clone()).or_default();
    if let Some(existing) = entry
      .iter_mut()
      .find(|prev| prev.left_ty == op.left_ty && prev.right_ty == op.right_ty)
    {
      *existing = op;
    } else {
      entry.push(op);
    }
  }
  for mut ty in plugin.type_li() {
    ty.name = ty.name.to_ascii_lowercase();
    map.type_map.insert(ty.name.clone(), ty);
  }
  for mut guc in plugin.guc_li() {
    guc.name = guc.name.to_ascii_lowercase();
    map
      .guc_map
      .entry(guc.name.clone())
      .or_insert_with(|| guc.default_val.clone());
    map.guc_def_map.insert(guc.name.clone(), guc);
  }
  for am in plugin.index_am_li() {
    let key = am.name.to_ascii_lowercase();
    let entry = map
      .index_am_map
      .entry(key.clone())
      .or_insert_with(|| PluginIndexAmDef {
        name: key,
        opclass_li: Vec::new(),
      });
    for opclass in &am.opclass_li {
      if !entry.opclass_li.contains(opclass) {
        entry.opclass_li.push(opclass.clone());
      }
    }
  }
}
