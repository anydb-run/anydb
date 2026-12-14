//! `(TenantId, DatabaseId)` plugin scope, transactional deltas and the
//! immutable built-in catalog.
//!
//! The shared [`BuiltinCatalog`] captures compiled-in manifests once per
//! worker core, while every database owns an isolated runtime view keyed by
//! [`PluginScope`]. [`PluginDelta`] records the reverse operations of one
//! transaction so `ROLLBACK` and savepoint undo restore extension state without
//! touching another database's view.

use core::fmt;

use anydb_base::{DatabaseId, TenantId};
use ihash::{HashMap, HashMapExt};

use crate::{
  def::{PluginGucDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginTypeDef},
  func::PluginFuncDef,
  name::{ExtName, NameFold},
  registry::InstalledExtension,
  set::{PluginHook, PluginSpec},
};

/// Strict `(tenant, database, generation)` isolation key for every plugin runtime view.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct PluginScope {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database inside the tenant.
  pub db_id: DatabaseId,
  /// Database lifecycle generation distinguishing a recreated database from a stale handle.
  pub db_gen: u64,
}

impl PluginScope {
  /// Builds one scope key with default generation `0`.
  #[inline]
  pub const fn new(tenant_id: TenantId, db_id: DatabaseId) -> Self {
    Self {
      tenant_id,
      db_id,
      db_gen: 0,
    }
  }

  /// Builds one scope key carrying an explicit database generation.
  #[inline]
  pub const fn with_gen(tenant_id: TenantId, db_id: DatabaseId, db_gen: u64) -> Self {
    Self {
      tenant_id,
      db_id,
      db_gen,
    }
  }

  /// Returns a copy of this scope bound to `db_gen`.
  #[must_use]
  #[inline]
  pub const fn with_db_gen(mut self, db_gen: u64) -> Self {
    self.db_gen = db_gen;
    self
  }

  /// Database lifecycle generation recorded on this scope.
  #[inline]
  pub const fn db_gen(self) -> u64 {
    self.db_gen
  }

  /// Whether `self` and `other` address the same `(tenant, database)` regardless of generation.
  #[inline]
  pub const fn same_db(self, other: Self) -> bool {
    self.tenant_id.get() == other.tenant_id.get() && self.db_id.get() == other.db_id.get()
  }
}

impl fmt::Display for PluginScope {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if self.db_gen == 0 {
      write!(f, "{}/{}", self.tenant_id, self.db_id)
    } else {
      write!(f, "{}/{}#{}", self.tenant_id, self.db_id, self.db_gen)
    }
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
  /// Monotonic touch sequence used for LRU eviction of inactive scopes.
  pub(crate) access_seq: u64,
  /// Installed extension records keyed by normalized name.
  pub(crate) installed_map: HashMap<ExtName, InstalledExtension>,
  /// Lower-case function name -> candidate overloads.
  pub(crate) func_map: HashMap<ExtName, Vec<PluginFuncDef>>,
  /// Operator symbol -> candidate operand-type overloads.
  pub(crate) op_map: HashMap<ExtName, Vec<PluginOpDef>>,
  /// Custom types keyed by lower-case SQL type name.
  pub(crate) type_map: HashMap<ExtName, PluginTypeDef>,
  /// GUC values keyed by lower-case qualified name.
  pub(crate) guc_map: HashMap<ExtName, String>,
  /// GUC definitions keyed by lower-case qualified name.
  pub(crate) guc_def_map: HashMap<ExtName, PluginGucDef>,
  /// Index access methods keyed by lower-case access-method name.
  pub(crate) index_am_map: HashMap<ExtName, PluginIndexAmDef>,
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
    self.installed_map.get(NameFold::canonical(name).as_str())
  }

  /// Inserts or replaces one installed extension under its normalized name.
  pub fn insert(&mut self, mut ext: InstalledExtension) -> Option<InstalledExtension> {
    let key = ExtName::new(&ext.name);
    ext.name = key.as_str().to_owned();
    self.installed_map.insert(key, ext)
  }

  /// Removes and returns one installed extension.
  pub fn remove(&mut self, name: &str) -> Option<InstalledExtension> {
    self
      .installed_map
      .remove(NameFold::canonical(name).as_str())
  }

  /// Whether `name` names an installed extension.
  #[inline]
  pub fn contains(&self, name: &str) -> bool {
    self
      .installed_map
      .contains_key(NameFold::canonical(name).as_str())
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

  /// Whether this scope holds no installed extensions, functions, operators, types, GUCs or index AMs.
  #[inline]
  pub fn is_empty_view(&self) -> bool {
    self.installed_map.is_empty()
      && self.func_map.is_empty()
      && self.op_map.is_empty()
      && self.type_map.is_empty()
      && self.guc_map.is_empty()
      && self.guc_def_map.is_empty()
      && self.index_am_map.is_empty()
  }

  /// Removes every object contributed by one extension record.
  pub(crate) fn remove_owned(&mut self, ext: &InstalledExtension) {
    if ext.func_sig_li.is_empty() {
      for name in &ext.func_name_li {
        self.func_map.remove(NameFold::plain(name).as_str());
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
      self.type_map.remove(NameFold::plain(name).as_str());
    }
    for name in &ext.guc_name_li {
      let key = NameFold::plain(name);
      self.guc_map.remove(key.as_str());
      self.guc_def_map.remove(key.as_str());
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
        if let Some(cand_li) = self.func_map.get(NameFold::plain(name).as_str()) {
          func_li.extend(cand_li.iter().cloned());
        }
      }
    } else {
      for sig in &ext.func_sig_li {
        if let Some(cand_li) = self.func_map.get(NameFold::plain(&sig.name).as_str())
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
      .filter_map(|name| self.type_map.get(NameFold::plain(name).as_str()).cloned())
      .collect();
    let guc_li = ext
      .guc_name_li
      .iter()
      .filter_map(|name| {
        self
          .guc_def_map
          .get(NameFold::plain(name).as_str())
          .cloned()
      })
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
    let key = NameFold::plain(name);
    let empty = if let Some(entry) = self.func_map.get_mut(key.as_str()) {
      entry.retain(|func| !(func.arg_ty_li == arg_ty_li && func.variadic == variadic));
      entry.is_empty()
    } else {
      false
    };
    if empty {
      self.func_map.remove(key.as_str());
    }
  }

  /// Removes one operator overload.
  pub(crate) fn remove_op(&mut self, op: &PluginOpDef) {
    let symbol = NameFold::plain(op.symbol.as_ref());
    let empty = if let Some(entry) = self.op_map.get_mut(symbol.as_str()) {
      entry.retain(|item| !(item.left_ty == op.left_ty && item.right_ty == op.right_ty));
      entry.is_empty()
    } else {
      false
    };
    if empty {
      self.op_map.remove(symbol.as_str());
    }
  }

  /// Removes the opclasses contributed by one access method definition.
  pub(crate) fn remove_index_am(&mut self, owned: &PluginIndexAmDef) {
    let key = NameFold::plain(owned.name.as_ref());
    let empty = if let Some(entry) = self.index_am_map.get_mut(key.as_str()) {
      entry
        .opclass_li
        .to_mut()
        .retain(|opclass| !owned.opclass_li.contains(opclass));
      entry.opclass_li.is_empty()
    } else {
      false
    };
    if empty {
      self.index_am_map.remove(key.as_str());
    }
  }
}

/// Immutable compiled-in extension catalog shared by every database on a core.
#[derive(Clone)]
pub struct BuiltinCatalog {
  pub(crate) map: HashMap<ExtName, BuiltinEntry>,
}

/// Captured descriptor of one compiled-in provider.
#[derive(Clone)]
pub(crate) struct BuiltinEntry {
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
  /// Lifecycle callback run during `CREATE EXTENSION`.
  pub(crate) install_hook: Option<PluginHook>,
  /// Lifecycle callback run during `DROP EXTENSION`.
  pub(crate) drop_hook: Option<PluginHook>,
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

  /// Captures one built-in descriptor under its normalized manifest name.
  pub fn register(&mut self, spec: PluginSpec) {
    let key = ExtName::new(&spec.manifest.name);
    let PluginSpec {
      manifest,
      func_li,
      op_li,
      type_li,
      guc_li,
      index_am_li,
      install_hook,
      drop_hook,
    } = spec;
    self.map.insert(
      key,
      BuiltinEntry {
        manifest,
        func_li,
        op_li,
        type_li,
        guc_li,
        index_am_li,
        install_hook,
        drop_hook,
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
  pub(crate) fn iter(&self) -> impl Iterator<Item = (&ExtName, &BuiltinEntry)> {
    self.map.iter()
  }
}
