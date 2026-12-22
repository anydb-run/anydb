//! In-memory `ihash`-backed `PluginCatalogView` and `PluginRegistryView` double.

use anydb_spi_plugin::{
  PgPlugin, PluginCatalogView, PluginErr, PluginFuncDef, PluginManifest, PluginOpDef,
  PluginRegistryView, PluginResult, PluginScope, PluginTypeDef,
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
  fail_guc: Option<PluginErr>,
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
      fail_guc: None,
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
      self.op_li.push(op.clone());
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

  /// Registers one function overload under its canonical lower-case name.
  pub fn register_func(&mut self, func: PluginFuncDef) {
    self
      .func_map
      .entry(norm_key(func.name.as_ref()))
      .or_default()
      .push(func);
  }

  /// Injects an error returned by subsequent `set_guc` calls.
  pub fn set_fail_guc(&mut self, err: Option<PluginErr>) {
    self.fail_guc = err;
  }

  fn match_arity(def: &PluginFuncDef, arg_cnt: usize) -> bool {
    let expected = def.arg_ty_li.len();
    arg_cnt == expected || (def.variadic && arg_cnt >= expected)
  }
}

impl PluginCatalogView for MockPluginRegistry {
  fn manifest(&self, name: &str) -> Option<PluginManifest> {
    let key = norm_key(name);
    self.manifest_map.get(key.as_ref()).cloned()
  }

  fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<PluginFuncDef> {
    let key = norm_key(name);
    self
      .func_map
      .get(key.as_ref())?
      .iter()
      .find(|def| Self::match_arity(def, arg_cnt))
      .cloned()
  }

  fn func_returns_set(&self, name: &str, arg_cnt: usize) -> bool {
    let key = norm_key(name);
    self
      .func_map
      .get(key.as_ref())
      .and_then(|li| li.iter().find(|def| Self::match_arity(def, arg_cnt)))
      .is_some_and(|def| def.returns_set)
  }

  fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<PluginFuncDef> {
    let key = norm_key(name);
    self
      .func_map
      .get(key.as_ref())?
      .iter()
      .find(|def| def.arg_ty_li.as_ref() == arg_ty_li)
      .cloned()
  }

  fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<PluginOpDef> {
    self
      .op_li
      .iter()
      .find(|op| op.symbol.as_ref() == symbol && op.left_ty == left_ty && op.right_ty == right_ty)
      .cloned()
  }

  fn resolve_type(&self, name: &str) -> Option<PluginTypeDef> {
    let key = norm_key(name);
    self.type_map.get(key.as_ref()).cloned()
  }

  fn get_guc(&self, name: &str) -> Option<Box<str>> {
    let key = norm_key(name);
    self.guc_map.get(key.as_ref()).cloned()
  }
}

impl PluginRegistryView for MockPluginRegistry {
  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()> {
    if let Some(err) = self.fail_guc.clone() {
      return Err(err);
    }
    self.guc_map.insert(norm_key(name), value.into());
    Ok(())
  }

  fn active_scope(&self) -> PluginScope {
    self.scope
  }
}

#[inline]
fn norm_key(name: &str) -> Box<str> {
  name.to_ascii_lowercase().into_boxed_str()
}
