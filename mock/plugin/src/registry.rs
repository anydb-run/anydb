//! In-memory `ihash`-backed `PluginCatalogView` and `PluginRegistryView` double.

use anydb_spi_plugin::{
  PgPlugin, PluginCatalogView, PluginFuncDef, PluginManifest, PluginOpDef, PluginRegistryView,
  PluginScope, PluginTypeDef,
};
use anydb_spi_type::SqlType;
use ihash::{HashMap, HashMapExt};

/// Per-core `!Send` mock extension catalog and GUC registry.
pub struct MockPluginRegistry {
  scope: PluginScope,
  manifest_map: HashMap<Box<str>, PluginManifest>,
  func_map: HashMap<Box<str>, Vec<PluginFuncDef>>,
  op_li: Vec<PluginOpDef>,
  type_map: HashMap<Box<str>, PluginTypeDef>,
  guc_map: HashMap<Box<str>, Box<str>>,
}

impl MockPluginRegistry {
  /// Creates an empty registry bound to `scope`.
  #[must_use]
  pub fn new(scope: PluginScope) -> Self {
    Self {
      scope,
      manifest_map: HashMap::new(),
      func_map: HashMap::new(),
      op_li: Vec::new(),
      type_map: HashMap::new(),
      guc_map: HashMap::new(),
    }
  }

  /// Registers a plugin's manifest, functions, operators, types, and default GUCs.
  pub fn register_plugin<P: PgPlugin>(&mut self, plugin: &P) {
    let manifest = plugin.manifest().clone();
    self
      .manifest_map
      .insert(norm_key(manifest.name.as_ref()), manifest);
    for func in plugin.func_li() {
      self.register_func(func.clone());
    }
    for op in plugin.op_li() {
      self.register_op(op.clone());
    }
    for ty in plugin.type_li() {
      self.type_map.insert(norm_key(ty.name.as_ref()), ty.clone());
    }
    for guc in plugin.guc_li() {
      self
        .guc_map
        .entry(norm_key(guc.name.as_ref()))
        .or_insert_with(|| guc.default_val.as_ref().into());
    }
  }

  /// Registers or replaces one extension manifest.
  pub fn register_manifest(&mut self, manifest: PluginManifest) {
    self
      .manifest_map
      .insert(norm_key(manifest.name.as_ref()), manifest);
  }

  /// Registers or replaces one function overload under its canonical lower-case name.
  pub fn register_func(&mut self, func: PluginFuncDef) {
    let entry = self
      .func_map
      .entry(norm_key(func.name.as_ref()))
      .or_default();
    if let Some(existing) = entry
      .iter_mut()
      .find(|prev| prev.arg_ty_li == func.arg_ty_li && prev.variadic == func.variadic)
    {
      *existing = func;
    } else {
      entry.push(func);
    }
  }

  /// Registers or replaces one operator overload by `(symbol, left_ty, right_ty)`.
  pub fn register_op(&mut self, op: PluginOpDef) {
    if let Some(existing) = self.op_li.iter_mut().find(|prev| {
      prev.symbol.as_ref() == op.symbol.as_ref()
        && prev.left_ty == op.left_ty
        && prev.right_ty == op.right_ty
    }) {
      *existing = op;
    } else {
      self.op_li.push(op);
    }
  }

  /// Returns total number of registered function overloads across all names.
  #[inline]
  #[must_use]
  pub fn func_cnt(&self) -> usize {
    self.func_map.values().map(Vec::len).sum()
  }

  /// Returns total number of registered operator overloads.
  #[inline]
  #[must_use]
  pub const fn op_cnt(&self) -> usize {
    self.op_li.len()
  }

  fn resolve_func_ref(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef> {
    let cand_li = lookup_ci(&self.func_map, name)?;
    let mut variadic: Option<&PluginFuncDef> = None;
    for def in cand_li {
      if !def.variadic && def.arg_ty_li.len() == arg_cnt {
        return Some(def);
      }
      if variadic.is_none() && def.variadic && arg_cnt >= def.arg_ty_li.len() {
        variadic = Some(def);
      }
    }
    variadic
  }

  fn resolve_func_typed_ref(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<&PluginFuncDef> {
    let cand_li = lookup_ci(&self.func_map, name)?;
    let mut variadic: Option<&PluginFuncDef> = None;
    for def in cand_li {
      if !def.variadic && def.arg_ty_li.as_ref() == arg_ty_li {
        return Some(def);
      }
      if variadic.is_none() && Self::match_typed_variadic(def, arg_ty_li) {
        variadic = Some(def);
      }
    }
    variadic
  }

  fn resolve_op_ref(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef> {
    self
      .op_li
      .iter()
      .find(|op| op.symbol.as_ref() == symbol && op.left_ty == left_ty && op.right_ty == right_ty)
  }

  fn match_typed_variadic(def: &PluginFuncDef, arg_ty_li: &[SqlType]) -> bool {
    if !def.variadic {
      return false;
    }
    let Some((prefix, tail)) = arg_ty_li.split_at_checked(def.arg_ty_li.len()) else {
      return false;
    };
    if *prefix != *def.arg_ty_li {
      return false;
    }
    if tail.is_empty() {
      return true;
    }
    let Some(&tail_ty) = def.arg_ty_li.last() else {
      return false;
    };
    tail.iter().all(|&ty| ty == tail_ty)
  }
}

impl PluginCatalogView for MockPluginRegistry {
  fn manifest(&self, name: &str) -> Option<PluginManifest> {
    lookup_ci(&self.manifest_map, name).cloned()
  }

  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef> {
    self.resolve_func_ref(name, arg_cnt).cloned()
  }

  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    self
      .resolve_func_ref(name, arg_cnt)
      .is_some_and(|def| def.returns_set)
  }

  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<PluginFuncDef> {
    self.resolve_func_typed_ref(name, arg_ty_li).cloned()
  }

  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    self.resolve_op_ref(symbol, left_ty, right_ty).cloned()
  }

  fn resolve_type(&self, name: &str) -> Option<PluginTypeDef> {
    lookup_ci(&self.type_map, name).cloned()
  }

  fn get_guc(&self, name: &str) -> Option<Box<str>> {
    lookup_ci(&self.guc_map, name).cloned()
  }

  fn with_manifest<R>(&self, name: &str, f: impl FnOnce(&PluginManifest) -> R) -> Option<R> {
    lookup_ci(&self.manifest_map, name).map(f)
  }

  fn with_func<R>(
    &self,
    name: &str,
    arg_cnt: usize,
    f: impl FnOnce(&PluginFuncDef) -> R,
  ) -> Option<R> {
    self.resolve_func_ref(name, arg_cnt).map(f)
  }

  fn with_func_typed<R>(
    &self,
    name: &str,
    arg_ty_li: &[SqlType],
    f: impl FnOnce(&PluginFuncDef) -> R,
  ) -> Option<R> {
    self.resolve_func_typed_ref(name, arg_ty_li).map(f)
  }

  fn with_op<R>(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
    f: impl FnOnce(&PluginOpDef) -> R,
  ) -> Option<R> {
    self.resolve_op_ref(symbol, left_ty, right_ty).map(f)
  }

  fn with_type<R>(&self, name: &str, f: impl FnOnce(&PluginTypeDef) -> R) -> Option<R> {
    lookup_ci(&self.type_map, name).map(f)
  }

  fn with_guc<R>(&self, name: &str, f: impl FnOnce(&str) -> R) -> Option<R> {
    lookup_ci(&self.guc_map, name).map(|val| f(val.as_ref()))
  }
}

impl PluginRegistryView for MockPluginRegistry {
  fn set_guc(&mut self, name: &str, value: &str) {
    self.guc_map.insert(norm_key(name), value.into());
  }

  fn active_scope(&self) -> PluginScope {
    self.scope
  }
}

#[inline]
fn lookup_ci<'a, V>(map: &'a ihash::HashMap<Box<str>, V>, name: &str) -> Option<&'a V> {
  if name.bytes().any(|b| b.is_ascii_uppercase()) {
    let key = name.to_ascii_lowercase();
    map.get(key.as_str())
  } else {
    map.get(name)
  }
}

#[inline]
fn norm_key(name: &str) -> Box<str> {
  name.to_ascii_lowercase().into_boxed_str()
}
