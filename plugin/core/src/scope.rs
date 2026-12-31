//! Per-database plugin state, shared built-in catalog, and savepoint undo deltas.

use core::mem::take;
use std::{borrow::Cow, cell::RefCell, rc::Rc};

use anydb_spi_plugin::{
  PgPlugin, PluginFuncDef as SpiPluginFuncDef, PluginGucDef, PluginHost, PluginIndexAmDef,
  PluginManifest, PluginOpDef, PluginResult, PluginScalarDispatch, PluginScope, PluginSetBuf,
  PluginTypeDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use ihash::{HashMap, HashMapExt};

use crate::{
  def::{PluginFuncDef, normalize_ext_name},
  name::{ExtName, NameFold},
  registry::{FuncSig, InstalledExtension},
};

/// Object-safe erasure adapter over generic [`PgPlugin`] providers stored in [`BuiltinCatalog`].
pub trait ErasedPlugin {
  /// Extension manifest metadata.
  fn manifest(&self) -> &PluginManifest;
  /// SQL functions exported on install.
  fn func_li(&self) -> &[SpiPluginFuncDef];
  /// SQL operators exported on install.
  fn op_li(&self) -> &[PluginOpDef];
  /// Custom SQL types exported on install.
  fn type_li(&self) -> &[PluginTypeDef];
  /// Custom GUCs exported on install.
  fn guc_li(&self) -> &[PluginGucDef];
  /// Custom index access methods exported on install.
  fn index_am_li(&self) -> &[PluginIndexAmDef];
  /// Lifecycle hook executed during `CREATE EXTENSION`.
  fn on_install(&mut self, host: &mut dyn PluginHost) -> PluginResult<()>;
  /// Lifecycle hook executed during `DROP EXTENSION`.
  fn on_drop(&mut self, host: &mut dyn PluginHost) -> PluginResult<()>;
  /// Optional static scalar dispatch target for `func_li()[func_idx]`.
  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch>;
  /// Invokes one exported scalar function by canonical name.
  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum>;
  /// Invokes one exported set-returning function into `out`.
  fn invoke_set(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()>;
}

impl<P: PgPlugin + ?Sized> ErasedPlugin for P {
  fn manifest(&self) -> &PluginManifest {
    PgPlugin::manifest(self)
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    PgPlugin::func_li(self)
  }

  fn op_li(&self) -> &[PluginOpDef] {
    PgPlugin::op_li(self)
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    PgPlugin::type_li(self)
  }

  fn guc_li(&self) -> &[PluginGucDef] {
    PgPlugin::guc_li(self)
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    PgPlugin::index_am_li(self)
  }

  fn on_install(&mut self, host: &mut dyn PluginHost) -> PluginResult<()> {
    PgPlugin::on_install(self, host)
  }

  fn on_drop(&mut self, host: &mut dyn PluginHost) -> PluginResult<()> {
    PgPlugin::on_drop(self, host)
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    PgPlugin::scalar_dispatch(self, func_idx)
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    PgPlugin::invoke_scalar(self, name, arg_li, host)
  }

  fn invoke_set(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    PgPlugin::invoke_set(self, name, arg_li, host, out)
  }
}

/// Single compiled-in extension entry backed by a shared [`PgPlugin`] instance.
#[derive(Clone)]
pub struct BuiltinEntry {
  /// Extension manifest metadata.
  pub manifest: PluginManifest,
  /// Shared functions contributed by the extension.
  pub func_li: Vec<Rc<PluginFuncDef>>,
  /// Shared operators contributed by the extension.
  pub op_li: Vec<Rc<PluginOpDef>>,
  /// Custom types contributed by the extension.
  pub type_li: Vec<PluginTypeDef>,
  /// Custom GUC parameters contributed by the extension.
  pub guc_li: Vec<PluginGucDef>,
  /// Index access methods and operator classes contributed by the extension.
  pub index_am_li: Vec<PluginIndexAmDef>,
  /// Canonical SPI plugin instance supplying lifecycle hooks and handlers.
  pub plugin: Rc<RefCell<dyn ErasedPlugin>>,
  /// Shared read-only descriptor sets recorded by installed extensions.
  pub contribution: Rc<BuiltinContribution>,
}

/// Shared read-only descriptor sets contributed by one compiled-in extension.
#[derive(Debug, PartialEq, Eq)]
pub struct BuiltinContribution {
  /// Lower-case function names registered by the extension.
  pub func_name_li: Rc<[String]>,
  /// Exact function signatures owned by the extension.
  pub func_sig_li: Rc<[FuncSig]>,
  /// Lower-case type names registered by the extension.
  pub type_name_li: Rc<[String]>,
  /// Shared operator descriptors owned by the extension.
  pub op_def_li: Rc<[Rc<PluginOpDef>]>,
  /// Lower-case GUC names registered by the extension.
  pub guc_name_li: Rc<[String]>,
  /// Index access methods and opclasses contributed by the extension.
  pub index_am_li: Rc<[PluginIndexAmDef]>,
}

/// Complete snapshot of one installed extension and all objects it contributed.
#[derive(Clone, Debug)]
pub struct InstalledSnapshot {
  /// Installed extension catalog record.
  pub ext: InstalledExtension,
  /// Exact functions owned by `ext`.
  pub func_li: Vec<PluginFuncDef>,
  /// Operators owned by `ext`.
  pub op_li: Vec<PluginOpDef>,
  /// Custom types owned by `ext`.
  pub type_li: Vec<PluginTypeDef>,
  /// Custom GUC definitions owned by `ext`.
  pub guc_li: Vec<PluginGucDef>,
  /// Index access methods / opclasses owned by `ext`.
  pub index_am_li: Vec<PluginIndexAmDef>,
}

/// Reverse operation restoring plugin runtime state on DDL rollback or savepoint undo.
#[derive(Clone, Debug)]
pub enum PluginUndoOp {
  /// Remove a newly added function signature.
  RemoveFunc(PluginFuncDef),
  /// Restore a previously overwritten or removed function signature.
  RestoreFunc(PluginFuncDef),
  /// Remove a newly added operator.
  RemoveOp(PluginOpDef),
  /// Restore a previously overwritten or removed operator.
  RestoreOp(PluginOpDef),
  /// Remove a newly added type name.
  RemoveType(String),
  /// Restore a previously overwritten or removed type.
  RestoreType(PluginTypeDef),
  /// Remove a newly added GUC name.
  RemoveGuc(String),
  /// Restore a previously overwritten or removed GUC.
  RestoreGuc(PluginGucDef),
  /// Remove index AM opclasses contributed by an extension.
  RemoveIndexAm(PluginIndexAmDef),
  /// Restore index AM opclasses.
  RestoreIndexAm(PluginIndexAmDef),
  /// Remove a newly installed extension record and all its owned objects.
  RemoveInstalled(String),
  /// Restore an entire dropped extension snapshot.
  RestoreInstalled(Box<InstalledSnapshot>),
}

/// Transaction-local undo journal scoped to one database (`PluginScope`).
#[derive(Clone, Debug)]
pub struct PluginDelta<T = PluginUndoOp> {
  scope: PluginScope,
  op_li: Vec<T>,
}

impl<T> PluginDelta<T> {
  /// Creates an empty delta journal bound to `scope`.
  #[must_use]
  pub const fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      op_li: Vec::new(),
    }
  }

  /// Target scope recorded by this delta.
  #[inline]
  #[must_use]
  pub const fn scope(&self) -> PluginScope {
    self.scope
  }

  /// Number of recorded reverse operations.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.op_li.len()
  }

  /// Whether no reverse operations are queued.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.op_li.is_empty()
  }

  /// Appends one reverse operation.
  #[inline]
  pub fn push(&mut self, op: T) {
    self.op_li.push(op);
  }

  /// Captures a savepoint index for partial rollback.
  #[inline]
  #[must_use]
  pub const fn savepoint(&self) -> usize {
    self.op_li.len()
  }

  /// Drains operations recorded after `savepoint` in reverse (LIFO) order.
  pub fn rollback_to(&mut self, savepoint: usize) -> Vec<T> {
    let keep = savepoint.min(self.op_li.len());
    let mut tail = self.op_li.split_off(keep);
    tail.reverse();
    tail
  }

  /// Drains all recorded operations in reverse (LIFO) order.
  pub fn take_all(&mut self) -> Vec<T> {
    let mut all = take(&mut self.op_li);
    all.reverse();
    all
  }

  /// Consumes this delta, returning all recorded operations in reverse (LIFO) order.
  pub fn into_op_li(mut self) -> Vec<T> {
    self.op_li.reverse();
    self.op_li
  }
}

/// Per-database installed extensions and runtime lookup tables.
#[derive(Clone, Debug)]
pub struct DbPluginState {
  pub(crate) scope: PluginScope,
  pub(crate) installed_map: HashMap<ExtName, InstalledExtension>,
  pub(crate) func_map: HashMap<ExtName, Vec<Rc<PluginFuncDef>>>,
  pub(crate) op_map: HashMap<ExtName, Vec<Rc<PluginOpDef>>>,
  pub(crate) type_map: HashMap<ExtName, PluginTypeDef>,
  pub(crate) guc_map: HashMap<ExtName, String>,
  pub(crate) guc_def_map: HashMap<ExtName, PluginGucDef>,
  pub(crate) index_am_map: HashMap<ExtName, PluginIndexAmDef>,
}

impl DbPluginState {
  /// Creates an empty state view bound to `scope`.
  #[must_use]
  pub fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      installed_map: HashMap::new(),
      func_map: HashMap::new(),
      op_map: HashMap::new(),
      type_map: HashMap::new(),
      guc_map: HashMap::new(),
      guc_def_map: HashMap::new(),
      index_am_map: HashMap::new(),
    }
  }

  /// Scope bound to this state view.
  #[inline]
  #[must_use]
  pub const fn scope(&self) -> PluginScope {
    self.scope
  }

  /// Looks up an installed extension record by normalized name.
  #[must_use]
  pub fn get(&self, name: &str) -> Option<&InstalledExtension> {
    let key = NameFold::canonical(name);
    self.installed_map.get(key.as_str())
  }

  /// Inserts or replaces an installed extension record, normalizing its name.
  pub fn insert(&mut self, mut ext: InstalledExtension) -> Option<InstalledExtension> {
    let key = normalize_ext_name(&ext.name);
    ext.name.clone_from(&key);
    self.installed_map.insert(ExtName::new(&key), ext)
  }

  /// Removes an installed extension record by name.
  pub fn remove(&mut self, name: &str) -> Option<InstalledExtension> {
    let key = NameFold::canonical(name);
    self.installed_map.remove(key.as_str())
  }

  /// Whether `name` is installed in this scope.
  #[must_use]
  pub fn contains(&self, name: &str) -> bool {
    self.get(name).is_some()
  }

  /// Returns all installed extensions in this view, sorted by OID.
  #[must_use]
  pub fn installed_li(&self) -> Vec<InstalledExtension> {
    let mut out: Vec<InstalledExtension> = self.installed_map.values().cloned().collect();
    out.sort_by_key(|ext| ext.oid);
    out
  }

  /// Count of installed extension records in this view.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.installed_map.len()
  }

  /// Whether no extensions are installed in this view.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.installed_map.is_empty()
  }

  /// Whether every map in this scope is completely empty (safe to prune).
  #[inline]
  #[must_use]
  pub fn is_empty_view(&self) -> bool {
    self.installed_map.is_empty()
      && self.func_map.is_empty()
      && self.op_map.is_empty()
      && self.type_map.is_empty()
      && self.guc_map.is_empty()
      && self.guc_def_map.is_empty()
      && self.index_am_map.is_empty()
  }

  /// Removes one function overload matching exact signature.
  pub(crate) fn remove_func_sig(&mut self, name: &str, arg_ty_li: &[SqlType], variadic: bool) {
    let key = NameFold::plain(name);
    let mut empty = false;
    if let Some(cand_li) = self.func_map.get_mut(key.as_str()) {
      cand_li.retain(|func| !(func.arg_ty_li.as_ref() == arg_ty_li && func.variadic == variadic));
      empty = cand_li.is_empty();
    }
    if empty {
      self.func_map.remove(key.as_str());
    }
  }

  /// Removes one operator overload matching exact symbol and operand types.
  pub(crate) fn remove_op(&mut self, op: &PluginOpDef) {
    let key = NameFold::plain(op.symbol.as_ref());
    let mut empty = false;
    if let Some(cand_li) = self.op_map.get_mut(key.as_str()) {
      cand_li.retain(|item| !(item.left_ty == op.left_ty && item.right_ty == op.right_ty));
      empty = cand_li.is_empty();
    }
    if empty {
      self.op_map.remove(key.as_str());
    }
  }

  /// Removes opclasses contributed to an index access method.
  pub(crate) fn remove_index_am(&mut self, am: &PluginIndexAmDef) {
    let key = NameFold::plain(am.name.as_ref());
    let mut empty = false;
    if let Some(entry) = self.index_am_map.get_mut(key.as_str()) {
      entry
        .opclass_li
        .to_mut()
        .retain(|item| !am.opclass_li.contains(item));
      empty = entry.opclass_li.is_empty();
    }
    if empty {
      self.index_am_map.remove(key.as_str());
    }
  }

  /// Removes all runtime objects owned by `ext`.
  pub(crate) fn remove_owned(&mut self, ext: &InstalledExtension) {
    if ext.func_sig_li.is_empty() {
      for name in ext.func_name_li.iter() {
        self.func_map.remove(NameFold::plain(name).as_str());
      }
    } else {
      for sig in ext.func_sig_li.iter() {
        self.remove_func_sig(&sig.name, &sig.arg_ty_li, sig.variadic);
      }
    }
    for op in ext.op_def_li.iter() {
      self.remove_op(op.as_ref());
    }
    for ty in ext.type_name_li.iter() {
      self.type_map.remove(NameFold::plain(ty).as_str());
    }
    for guc in ext.guc_name_li.iter() {
      let key = NameFold::plain(guc);
      self.guc_map.remove(key.as_str());
      self.guc_def_map.remove(key.as_str());
    }
    for am in ext.index_am_li.iter() {
      self.remove_index_am(am);
    }
  }

  /// Captures a reversible snapshot of `ext` and every object it owns in this state.
  #[must_use]
  pub(crate) fn snapshot_of(&self, ext: &InstalledExtension) -> InstalledSnapshot {
    let mut func_li = Vec::new();
    if ext.func_sig_li.is_empty() {
      for name in ext.func_name_li.iter() {
        if let Some(cand_li) = self.func_map.get(NameFold::plain(name).as_str()) {
          func_li.extend(cand_li.iter().map(|func| func.as_ref().clone()));
        }
      }
    } else {
      for sig in ext.func_sig_li.iter() {
        if let Some(cand_li) = self.func_map.get(NameFold::plain(&sig.name).as_str())
          && let Some(func) = cand_li.iter().find(|func| {
            func.arg_ty_li.as_ref() == sig.arg_ty_li.as_slice() && func.variadic == sig.variadic
          })
        {
          func_li.push(func.as_ref().clone());
        }
      }
    }
    let mut op_li = Vec::new();
    for op in ext.op_def_li.iter() {
      if let Some(cand_li) = self
        .op_map
        .get(NameFold::plain(op.symbol.as_ref()).as_str())
        && let Some(found) = cand_li
          .iter()
          .find(|item| item.left_ty == op.left_ty && item.right_ty == op.right_ty)
      {
        op_li.push(found.as_ref().clone());
      } else {
        op_li.push(op.as_ref().clone());
      }
    }
    let mut type_li = Vec::new();
    for name in ext.type_name_li.iter() {
      if let Some(ty) = self.type_map.get(NameFold::plain(name).as_str()) {
        type_li.push(ty.clone());
      }
    }
    let mut guc_li = Vec::new();
    for name in ext.guc_name_li.iter() {
      if let Some(guc) = self.guc_def_map.get(NameFold::plain(name).as_str()) {
        guc_li.push(guc.clone());
      }
    }
    InstalledSnapshot {
      ext: ext.clone(),
      func_li,
      op_li,
      type_li,
      guc_li,
      index_am_li: ext.index_am_li.to_vec(),
    }
  }
}

/// Shared catalog of compiled-in extensions, cloned cheaply across query views.
#[derive(Clone, Default)]
pub struct BuiltinCatalog {
  entry_map: Rc<HashMap<ExtName, BuiltinEntry>>,
}

impl BuiltinCatalog {
  /// Empty catalog.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry_map: Rc::new(HashMap::new()),
    }
  }

  /// Registers or replaces a compiled-in [`PgPlugin`] instance in the catalog.
  pub fn register(&mut self, plugin: Rc<RefCell<dyn ErasedPlugin>>) {
    let borrowed = plugin.borrow();
    let mut manifest = borrowed.manifest().clone();
    let key = normalize_ext_name(manifest.name.as_ref());
    manifest.name = Cow::Owned(key.clone());
    let func_li = borrowed
      .func_li()
      .iter()
      .enumerate()
      .map(|(idx, spi_fn)| {
        let dispatch = if spi_fn.returns_set {
          None
        } else {
          borrowed.scalar_dispatch(idx)
        };
        Rc::new(PluginFuncDef::from_spi_plugin(spi_fn, dispatch, &plugin))
      })
      .collect::<Vec<_>>();
    let op_li = borrowed
      .op_li()
      .iter()
      .cloned()
      .map(Rc::new)
      .collect::<Vec<_>>();
    let type_li = borrowed
      .type_li()
      .iter()
      .map(|ty| {
        let mut owned = ty.clone();
        owned.name = Cow::Owned(ty.name.to_ascii_lowercase());
        owned
      })
      .collect::<Vec<_>>();
    let guc_li = borrowed
      .guc_li()
      .iter()
      .map(|guc| {
        let mut owned = guc.clone();
        owned.name = Cow::Owned(guc.name.to_ascii_lowercase());
        owned
      })
      .collect::<Vec<_>>();
    let index_am_li = borrowed.index_am_li().to_vec();
    drop(borrowed);
    let mut func_name_li = Vec::new();
    let mut func_sig_li = Vec::with_capacity(func_li.len());
    for func in &func_li {
      if !func_name_li
        .iter()
        .any(|name: &String| name == func.name.as_ref())
      {
        func_name_li.push(func.name.to_string());
      }
      func_sig_li.push(FuncSig {
        name: func.name.to_string(),
        arg_ty_li: func.arg_ty_li.to_vec(),
        variadic: func.variadic,
      });
    }
    let contribution = Rc::new(BuiltinContribution {
      func_name_li: Rc::from(func_name_li),
      func_sig_li: Rc::from(func_sig_li),
      type_name_li: Rc::from(
        type_li
          .iter()
          .map(|ty| ty.name.to_string())
          .collect::<Vec<_>>(),
      ),
      op_def_li: Rc::from(op_li.as_slice()),
      guc_name_li: Rc::from(
        guc_li
          .iter()
          .map(|guc| guc.name.to_string())
          .collect::<Vec<_>>(),
      ),
      index_am_li: Rc::from(index_am_li.as_slice()),
    });
    let entry = BuiltinEntry {
      manifest,
      func_li,
      op_li,
      type_li,
      guc_li,
      index_am_li,
      plugin,
      contribution,
    };
    Rc::make_mut(&mut self.entry_map).insert(ExtName::new(&key), entry);
  }

  /// Looks up a built-in extension entry by normalized name.
  #[must_use]
  pub fn get(&self, key: &str) -> Option<&BuiltinEntry> {
    let folded = NameFold::canonical(key);
    self.entry_map.get(folded.as_str())
  }

  /// Whether `key` exists in the catalog.
  #[must_use]
  pub fn contains(&self, key: &str) -> bool {
    self.get(key).is_some()
  }

  /// Number of compiled-in extension entries.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.entry_map.len()
  }

  /// Whether no built-in extensions are registered.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entry_map.is_empty()
  }

  /// Iterates every `(ExtName, &BuiltinEntry)` pair.
  pub fn iter(&self) -> impl Iterator<Item = (&ExtName, &BuiltinEntry)> {
    self.entry_map.iter()
  }
}
