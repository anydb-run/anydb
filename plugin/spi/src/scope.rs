//! `(TenantId, DatabaseId)` plugin scope, transactional deltas and the
//! immutable built-in catalog.
//!
//! The shared [`BuiltinCatalog`] captures compiled-in manifests once per
//! worker core, while every database owns an isolated runtime view keyed by
//! [`PluginScope`]. [`PluginDelta`] records the reverse operations of one
//! transaction so `ROLLBACK` and savepoint undo restore extension state without
//! touching another database's view.

use core::fmt;
use std::rc::Rc;

use anydb_base::{DatabaseId, TenantId};
use ihash::{HashMap, HashMapExt};

use crate::{
  def::{
    PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginTypeDef, normalize_ext_name,
  },
  func::PluginFuncDef,
  registry::{InstalledExtension, normalize_type_key},
  set::PgPlugin,
};

/// Strict `(tenant, database)` isolation key for every plugin runtime view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PluginScope {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database inside the tenant.
  pub db_id: DatabaseId,
}

impl PluginScope {
  /// Builds one scope key.
  #[inline]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId) -> Self {
    Self { tenant_id, db_id }
  }
}

impl fmt::Display for PluginScope {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "{}/{}", self.tenant_id, self.db_id)
  }
}

/// Exact object snapshot of one installed extension captured before a drop.
///
/// `InstalledExtension` only carries ownership names and signatures, which is
/// not enough to rebuild native ABI objects. The snapshot keeps the concrete
/// definitions so a rolled-back `DROP EXTENSION` restores both built-in and
/// native C extensions byte-for-byte.
#[derive(Debug, Clone)]
pub struct InstalledSnapshot {
  /// Extension catalog record captured before the drop.
  pub ext: InstalledExtension,
  /// Function overloads owned by the extension.
  pub func_li: Vec<PluginFuncDef>,
  /// Operators owned by the extension.
  pub op_li: Vec<PluginOpDef>,
  /// Custom types owned by the extension.
  pub type_li: Vec<PluginTypeDef>,
  /// GUC definitions owned by the extension.
  pub guc_li: Vec<PluginGucDef>,
  /// Index access methods and opclasses owned by the extension.
  pub index_am_li: Vec<PluginIndexAmDef>,
}

/// One reverse operation queued by a plugin mutation inside a transaction.
#[derive(Debug, Clone)]
pub enum PluginUndoOp {
  /// Removes a function overload registered after the savepoint.
  RemoveFunc(PluginFuncDef),
  /// Restores a function overload dropped after the savepoint.
  RestoreFunc(PluginFuncDef),
  /// Removes an operator registered after the savepoint.
  RemoveOp(PluginOpDef),
  /// Restores an operator dropped after the savepoint.
  RestoreOp(PluginOpDef),
  /// Removes a custom type name registered after the savepoint.
  RemoveType(String),
  /// Restores a custom type dropped after the savepoint.
  RestoreType(PluginTypeDef),
  /// Removes a GUC registered after the savepoint.
  RemoveGuc(String),
  /// Restores a GUC dropped after the savepoint.
  RestoreGuc(PluginGucDef),
  /// Removes an index access method registered after the savepoint.
  RemoveIndexAm(PluginIndexAmDef),
  /// Restores an index access method dropped after the savepoint.
  RestoreIndexAm(PluginIndexAmDef),
  /// Unloads an extension installed after the savepoint.
  RemoveInstalled(String),
  /// Reloads an extension dropped after the savepoint with its exact objects.
  RestoreInstalled(Box<InstalledSnapshot>),
}

/// Savepoint-aware undo log for one database scope.
///
/// The log is generic over its reverse-operation type so the plugin SPI and
/// the embedded engine share one container implementation: the SPI queues
/// [`PluginUndoOp`] while `app/embed` queues its `DbUndoOp` superset.
#[derive(Debug, Clone)]
pub struct PluginDelta<T = PluginUndoOp> {
  scope: PluginScope,
  undo_li: Vec<T>,
}

impl<T> PluginDelta<T> {
  /// Starts an empty log for `scope`.
  #[must_use]
  pub fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      undo_li: Vec::new(),
    }
  }

  /// Scope this log belongs to.
  #[inline]
  pub const fn scope(&self) -> PluginScope {
    self.scope
  }

  /// Number of queued reverse operations.
  #[inline]
  pub fn len(&self) -> usize {
    self.undo_li.len()
  }

  /// Whether no reverse operation is queued.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.undo_li.is_empty()
  }

  /// Queues one reverse operation.
  #[inline]
  pub fn push(&mut self, op: T) {
    self.undo_li.push(op);
  }

  /// Captures the current undo position for a savepoint.
  #[inline]
  pub fn savepoint(&self) -> usize {
    self.undo_li.len()
  }

  /// Drops every reverse operation after `savepoint` and returns them in
  /// reverse execution order.
  pub fn rollback_to(&mut self, savepoint: usize) -> Vec<T> {
    let mut op_li = self.undo_li.split_off(savepoint.min(self.undo_li.len()));
    op_li.reverse();
    op_li
  }

  /// Takes every queued reverse operation in reverse execution order.
  pub fn take_all(&mut self) -> Vec<T> {
    self.rollback_to(0)
  }

  /// Consumes the log and returns its operations in insertion order.
  pub fn into_op_li(self) -> Vec<T> {
    self.undo_li
  }
}

/// Every runtime plugin view owned by exactly one database scope.
///
/// It is intentionally separate from [`BuiltinCatalog`]: the catalog is shared
/// by every database and never mutates after boot, while this state is created,
/// mutated and discarded per `(tenant, database)`.
#[derive(Debug, Clone, Default)]
pub struct DbPluginState {
  scope: PluginScope,
  /// Installed extension records keyed by normalized name.
  pub(crate) installed_map: HashMap<String, InstalledExtension>,
  /// Lower-case function name -> candidate overloads.
  pub(crate) func_map: HashMap<String, Vec<PluginFuncDef>>,
  /// Operator symbol -> candidate operand-type overloads.
  pub(crate) op_map: HashMap<String, Vec<PluginOpDef>>,
  /// Custom types keyed by lower-case SQL type name.
  pub(crate) type_map: HashMap<String, PluginTypeDef>,
  /// GUC values keyed by lower-case qualified name.
  pub(crate) guc_map: HashMap<String, String>,
  /// GUC definitions keyed by lower-case qualified name.
  pub(crate) guc_def_map: HashMap<String, PluginGucDef>,
  /// Index access methods keyed by lower-case access-method name.
  pub(crate) index_am_map: HashMap<String, PluginIndexAmDef>,
}

impl DbPluginState {
  /// Creates the empty runtime view of `scope`.
  #[must_use]
  pub fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      ..Self::default()
    }
  }

  /// Scope owning this view.
  #[inline]
  pub const fn scope(&self) -> PluginScope {
    self.scope
  }

  /// Looks up one installed extension by normalized name.
  #[inline]
  pub fn get(&self, name: &str) -> Option<&InstalledExtension> {
    self.installed_map.get(&normalize_ext_name(name))
  }

  /// Inserts or replaces one installed extension under its normalized name.
  pub fn insert(&mut self, mut ext: InstalledExtension) -> Option<InstalledExtension> {
    ext.name = normalize_ext_name(&ext.name);
    self.installed_map.insert(ext.name.clone(), ext)
  }

  /// Removes and returns one installed extension.
  pub fn remove(&mut self, name: &str) -> Option<InstalledExtension> {
    self.installed_map.remove(&normalize_ext_name(name))
  }

  /// Whether `name` names an installed extension.
  #[inline]
  pub fn contains(&self, name: &str) -> bool {
    self.installed_map.contains_key(&normalize_ext_name(name))
  }

  /// Every installed extension in installation order.
  #[must_use]
  pub fn installed_li(&self) -> Vec<InstalledExtension> {
    let mut out: Vec<InstalledExtension> = self.installed_map.values().cloned().collect();
    out.sort_by_key(|ext| ext.oid);
    out
  }

  /// Number of installed extensions.
  #[inline]
  pub fn len(&self) -> usize {
    self.installed_map.len()
  }

  /// Whether no extension is installed in this scope.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.installed_map.is_empty()
  }

  /// Overwrites this view with every entry of `other`.
  pub(crate) fn merge_from(&mut self, other: &DbPluginState) {
    self.installed_map = other.installed_map.clone();
    self.func_map = other.func_map.clone();
    self.op_map = other.op_map.clone();
    self.type_map = other.type_map.clone();
    self.guc_map = other.guc_map.clone();
    self.guc_def_map = other.guc_def_map.clone();
    self.index_am_map = other.index_am_map.clone();
  }

  /// Fills entries missing from this view with the values of `other`.
  pub(crate) fn merge_absent(&mut self, other: &DbPluginState) {
    for (key, value) in &other.installed_map {
      self
        .installed_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
    }
    for (key, value) in &other.func_map {
      self
        .func_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
    }
    for (key, value) in &other.op_map {
      self
        .op_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
    }
    for (key, value) in &other.type_map {
      self
        .type_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
    }
    for (key, value) in &other.guc_map {
      self
        .guc_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
    }
    for (key, value) in &other.guc_def_map {
      self
        .guc_def_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
    }
    for (key, value) in &other.index_am_map {
      self
        .index_am_map
        .entry(key.clone())
        .or_insert_with(|| value.clone());
    }
  }

  /// Removes every object contributed by one extension record.
  pub(crate) fn remove_owned(&mut self, ext: &InstalledExtension) {
    if ext.func_sig_li.is_empty() {
      for name in &ext.func_name_li {
        self.func_map.remove(&name.to_ascii_lowercase());
      }
    } else {
      for sig in &ext.func_sig_li {
        self.remove_func_sig(&sig.name, &sig.arg_ty_li, sig.variadic);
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

  /// Captures the exact objects owned by `ext` from this view.
  pub(crate) fn snapshot_of(&self, ext: &InstalledExtension) -> InstalledSnapshot {
    let mut func_li = Vec::new();
    if ext.func_sig_li.is_empty() {
      for name in &ext.func_name_li {
        if let Some(cand_li) = self.func_map.get(&name.to_ascii_lowercase()) {
          func_li.extend(cand_li.iter().cloned());
        }
      }
    } else {
      for sig in &ext.func_sig_li {
        if let Some(cand_li) = self.func_map.get(&sig.name.to_ascii_lowercase())
          && let Some(func) = cand_li
            .iter()
            .find(|func| func.arg_ty_li == sig.arg_ty_li && func.variadic == sig.variadic)
        {
          func_li.push(func.clone());
        }
      }
    }
    let type_li = ext
      .type_name_li
      .iter()
      .filter_map(|name| self.type_map.get(&normalize_type_key(name)).cloned())
      .collect();
    let guc_li = ext
      .guc_name_li
      .iter()
      .filter_map(|name| self.guc_def_map.get(&normalize_type_key(name)).cloned())
      .collect();
    InstalledSnapshot {
      ext: ext.clone(),
      func_li,
      op_li: ext.op_def_li.clone(),
      type_li,
      guc_li,
      index_am_li: ext.index_am_li.clone(),
    }
  }

  /// Removes one exact function overload.
  pub(crate) fn remove_func_sig(
    &mut self,
    name: &str,
    arg_ty_li: &[anydb_base::SqlType],
    variadic: bool,
  ) {
    let key = name.to_ascii_lowercase();
    let empty = if let Some(entry) = self.func_map.get_mut(&key) {
      entry.retain(|func| !(func.arg_ty_li == arg_ty_li && func.variadic == variadic));
      entry.is_empty()
    } else {
      false
    };
    if empty {
      self.func_map.remove(&key);
    }
  }

  /// Removes one operator overload.
  pub(crate) fn remove_op(&mut self, op: &PluginOpDef) {
    let empty = if let Some(entry) = self.op_map.get_mut(op.symbol.as_ref()) {
      entry.retain(|item| !(item.left_ty == op.left_ty && item.right_ty == op.right_ty));
      entry.is_empty()
    } else {
      false
    };
    if empty {
      self.op_map.remove(op.symbol.as_ref());
    }
  }

  /// Removes the opclasses contributed by one access method definition.
  pub(crate) fn remove_index_am(&mut self, owned: &PluginIndexAmDef) {
    let key = owned.name.to_ascii_lowercase();
    let empty = if let Some(entry) = self.index_am_map.get_mut(&key) {
      entry
        .opclass_li
        .to_mut()
        .retain(|opclass| !owned.opclass_li.contains(opclass));
      entry.opclass_li.is_empty()
    } else {
      false
    };
    if empty {
      self.index_am_map.remove(&key);
    }
  }
}

/// Immutable compiled-in extension catalog shared by every database on a core.
#[derive(Clone)]
pub struct BuiltinCatalog {
  pub(crate) map: HashMap<String, BuiltinEntry>,
}

/// Captured provider plus its immutable descriptor lists.
#[derive(Clone)]
pub(crate) struct BuiltinEntry {
  /// Lifecycle provider used by `CREATE`/`DROP EXTENSION`.
  pub(crate) plugin: Rc<dyn PgPlugin>,
  /// Extension metadata.
  pub(crate) manifest: PluginManifest,
  /// Functions contributed on install.
  pub(crate) func_li: Vec<PluginFuncDef>,
  /// Operators contributed on install.
  pub(crate) op_li: Vec<PluginOpDef>,
  /// Types contributed on install.
  pub(crate) type_li: Vec<PluginTypeDef>,
  /// GUCs contributed on install.
  pub(crate) guc_li: Vec<PluginGucDef>,
  /// Index access methods contributed on install.
  pub(crate) index_am_li: Vec<PluginIndexAmDef>,
}

impl fmt::Debug for BuiltinEntry {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("BuiltinEntry")
      .field("name", &self.manifest.name)
      .finish_non_exhaustive()
  }
}

impl Default for BuiltinCatalog {
  fn default() -> Self {
    Self::new()
  }
}

impl BuiltinCatalog {
  /// Creates an empty catalog.
  #[must_use]
  pub fn new() -> Self {
    Self {
      map: HashMap::new(),
    }
  }

  /// Captures one built-in provider under its normalized manifest name.
  pub fn register(&mut self, key: String, plugin: Rc<dyn PgPlugin>, manifest: PluginManifest) {
    let func_li = plugin.func_li();
    let op_li = plugin.op_li();
    let type_li = plugin.type_li();
    let guc_li = plugin.guc_li();
    let index_am_li = plugin.index_am_li();
    self.map.insert(
      key,
      BuiltinEntry {
        plugin,
        manifest,
        func_li,
        op_li,
        type_li,
        guc_li,
        index_am_li,
      },
    );
  }

  /// Looks up one built-in entry.
  #[inline]
  pub(crate) fn get(&self, key: &str) -> Option<&BuiltinEntry> {
    self.map.get(key)
  }

  /// Whether `key` names a compiled-in provider.
  #[inline]
  pub fn contains(&self, key: &str) -> bool {
    self.map.contains_key(key)
  }

  /// Number of compiled-in providers.
  #[inline]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  /// Whether no compiled-in provider is registered.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.map.is_empty()
  }

  /// Iterates `(normalized name, entry)` pairs.
  #[inline]
  pub(crate) fn iter(&self) -> impl Iterator<Item = (&String, &BuiltinEntry)> {
    self.map.iter()
  }
}
