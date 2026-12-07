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
  registry::InstalledExtension,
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
  /// Reloads an extension dropped after the savepoint.
  RestoreInstalled(InstalledExtension),
}

/// Savepoint-aware undo log for one database scope.
#[derive(Debug, Clone)]
pub struct PluginDelta {
  scope: PluginScope,
  undo_li: Vec<PluginUndoOp>,
}

impl PluginDelta {
  /// Starts an empty delta for `scope`.
  #[must_use]
  pub fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      undo_li: Vec::new(),
    }
  }

  /// Scope this delta belongs to.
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
  pub fn push(&mut self, op: PluginUndoOp) {
    self.undo_li.push(op);
  }

  /// Captures the current undo position for a savepoint.
  #[inline]
  pub fn savepoint(&self) -> usize {
    self.undo_li.len()
  }

  /// Drops every reverse operation after `savepoint` and returns them in
  /// reverse execution order.
  pub fn rollback_to(&mut self, savepoint: usize) -> Vec<PluginUndoOp> {
    let mut op_li = self.undo_li.split_off(savepoint.min(self.undo_li.len()));
    op_li.reverse();
    op_li
  }

  /// Takes every queued reverse operation in reverse execution order.
  pub fn take_all(&mut self) -> Vec<PluginUndoOp> {
    self.rollback_to(0)
  }
}

/// Installed extension view owned by exactly one database scope.
///
/// It is intentionally separate from [`BuiltinCatalog`]: the catalog is shared
/// by every database and never mutates after boot, while this state is created,
/// mutated and discarded per `(tenant, database)`.
#[derive(Debug, Clone, Default)]
pub struct DbPluginState {
  scope: PluginScope,
  installed_map: HashMap<String, InstalledExtension>,
}

impl DbPluginState {
  /// Creates the empty installed view of `scope`.
  #[must_use]
  pub fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      installed_map: HashMap::new(),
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
}

/// Immutable compiled-in extension catalog shared by every database on a core.
pub struct BuiltinCatalog {
  pub(crate) map: HashMap<String, BuiltinEntry>,
}

/// Captured provider plus its immutable manifest.
#[derive(Clone)]
pub(crate) struct BuiltinEntry {
  pub(crate) plugin: Rc<dyn PgPlugin>,
  pub(crate) manifest: PluginManifest,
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
    self.map.insert(key, BuiltinEntry { plugin, manifest });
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
