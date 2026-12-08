//! Function, operator, type and GUC resolution plus catalog listings.

use anydb_base::SqlType;
use ihash::{HashSet, HashSetExt};

use super::{PluginRegistry, global_scope};
use crate::{
  def::{PluginGucDef, PluginIndexAmDef, PluginOpDef, PluginTypeDef, ascii_lower},
  func::{PluginFuncDef, func_key},
  scope::{DbPluginState, PluginScope},
};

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

impl PluginRegistry {
  /// Looks up a registered custom index access method in the active database.
  pub fn index_am(&self, name: &str) -> Option<&PluginIndexAmDef> {
    self.index_am_in(self.active_scope(), name)
  }

  /// Looks up a registered custom index access method in `scope`.
  pub fn index_am_in(&self, scope: PluginScope, name: &str) -> Option<&PluginIndexAmDef> {
    self
      .state_in(scope)
      .and_then(|state| state.index_am_map.get(ascii_lower(name).as_ref()))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.index_am_map.get(ascii_lower(name).as_ref()))
      })
  }

  /// Returns whether a custom index access method is currently registered.
  pub fn has_index_am(&self, name: &str) -> bool {
    self.index_am(name).is_some()
  }

  /// Looks up the registered definition of a custom GUC.
  pub fn guc_def(&self, name: &str) -> Option<&PluginGucDef> {
    self.guc_def_in(self.active_scope(), name)
  }

  /// Looks up a custom GUC definition inside `scope`.
  pub fn guc_def_in(&self, scope: PluginScope, name: &str) -> Option<&PluginGucDef> {
    let key = ascii_lower(name);
    self
      .state_in(scope)
      .and_then(|state| state.guc_def_map.get(key.as_ref()))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.guc_def_map.get(key.as_ref()))
      })
  }

  /// Iterates every registered custom GUC definition visible in the active database.
  pub fn guc_def_iter(&self) -> impl Iterator<Item = &PluginGucDef> {
    let mut out: Vec<&PluginGucDef> = Vec::new();
    for scope in [self.active_scope(), global_scope()] {
      if let Some(state) = self.state_in(scope) {
        for guc in state.guc_def_map.values() {
          if !out.iter().any(|existing| existing.name == guc.name) {
            out.push(guc);
          }
        }
      }
    }
    out.into_iter()
  }

  /// Looks up a single installed extension record by name.
  pub fn installed(&self, name: &str) -> Option<&InstalledExtension> {
    self.installed_in(self.active_scope(), name)
  }

  /// Looks up a single installed extension record inside `scope`.
  pub fn installed_in(&self, scope: PluginScope, name: &str) -> Option<&InstalledExtension> {
    self
      .state_in(scope)
      .and_then(|state| state.get(name))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.get(name))
      })
  }

  /// Resolves a plugin function matching `name` and `arg_cnt` in the active database.
  pub fn resolve_func(&self, name: &str, arg_cnt: usize) -> Option<&PluginFuncDef> {
    self.resolve_func_in(self.active_scope(), name, arg_cnt)
  }

  /// Resolves a plugin function matching `name` and `arg_cnt` inside `scope`.
  pub fn resolve_func_in(
    &self,
    scope: PluginScope,
    name: &str,
    arg_cnt: usize,
  ) -> Option<&PluginFuncDef> {
    let key = func_key(name);
    let cand_li = self.func_cand_li(scope, key.as_ref())?;
    cand_li
      .iter()
      .find(|func| func.arg_ty_li.len() == arg_cnt)
      .or_else(|| {
        cand_li
          .iter()
          .find(|func| func.variadic && arg_cnt >= func.arg_ty_li.len())
      })
  }

  /// Resolves a plugin function by exact argument types in the active database.
  pub fn resolve_func_typed(&self, name: &str, arg_ty_li: &[SqlType]) -> Option<&PluginFuncDef> {
    self.resolve_func_typed_in(self.active_scope(), name, arg_ty_li)
  }

  /// Resolves a plugin function by exact argument types inside `scope`.
  pub fn resolve_func_typed_in(
    &self,
    scope: PluginScope,
    name: &str,
    arg_ty_li: &[SqlType],
  ) -> Option<&PluginFuncDef> {
    let key = func_key(name);
    let cand_li = self.func_cand_li(scope, key.as_ref())?;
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

  /// Resolves a plugin operator by token and operand types in the active database.
  pub fn resolve_op(
    &self,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef> {
    self.resolve_op_in(self.active_scope(), symbol, left_ty, right_ty)
  }

  /// Resolves a plugin operator by token and operand types inside `scope`.
  pub fn resolve_op_in(
    &self,
    scope: PluginScope,
    symbol: &str,
    left_ty: Option<SqlType>,
    right_ty: SqlType,
  ) -> Option<&PluginOpDef> {
    let cand_li = self
      .state_in(scope)
      .and_then(|state| state.op_map.get(symbol))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.op_map.get(symbol))
      })?;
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

  /// Resolves a custom type registered by an installed extension in the active database.
  pub fn resolve_type(&self, name: &str) -> Option<&PluginTypeDef> {
    self.resolve_type_in(self.active_scope(), name)
  }

  /// Resolves a custom type registered inside `scope`.
  pub fn resolve_type_in(&self, scope: PluginScope, name: &str) -> Option<&PluginTypeDef> {
    self
      .state_in(scope)
      .and_then(|state| state.type_map.get(ascii_lower(name).as_ref()))
      .or_else(|| {
        self
          .state_in(global_scope())
          .and_then(|state| state.type_map.get(ascii_lower(name).as_ref()))
      })
  }

  /// Borrows every installed extension record visible in the active database.
  pub fn installed_iter(&self) -> impl Iterator<Item = &InstalledExtension> {
    let mut out: Vec<&InstalledExtension> = Vec::new();
    for scope in [self.active_scope(), global_scope()] {
      if let Some(state) = self.state_in(scope) {
        for ext in state.installed_map.values() {
          if !out.iter().any(|existing| existing.name == ext.name) {
            out.push(ext);
          }
        }
      }
    }
    out.into_iter()
  }

  /// Borrows every registered function overload visible in the active database.
  pub fn func_iter(&self) -> impl Iterator<Item = &PluginFuncDef> {
    let mut out: Vec<&PluginFuncDef> = Vec::new();
    for scope in [self.active_scope(), global_scope()] {
      if let Some(state) = self.state_in(scope) {
        for cand_li in state.func_map.values() {
          for func in cand_li {
            if !out.iter().any(|existing| same_overload(existing, func)) {
              out.push(func);
            }
          }
        }
      }
    }
    out.into_iter()
  }

  /// Lists every installed extension sorted by OID (`pg_extension`).
  pub fn installed_li(&self) -> Vec<InstalledExtension> {
    self.installed_li_in(self.active_scope())
  }

  /// Lists every installed extension visible inside `scope`, sorted by OID.
  pub fn installed_li_in(&self, scope: PluginScope) -> Vec<InstalledExtension> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::new();
    for view in [scope, global_scope()] {
      if let Some(state) = self.state_in(view) {
        for ext in state.installed_map.values() {
          if seen.insert(ext.name.clone()) {
            out.push(ext.clone());
          }
        }
      }
    }
    out.sort_by_key(|ext| ext.oid);
    out
  }

  /// Lists every built-in and installed extension sorted by name (`pg_available_extensions`).
  pub fn available_li(&self) -> Vec<AvailableExtension> {
    self.available_li_in(self.active_scope())
  }

  /// Lists every built-in and installed extension visible inside `scope`.
  pub fn available_li_in(&self, scope: PluginScope) -> Vec<AvailableExtension> {
    let mut out = Vec::with_capacity(self.builtin.len());
    for (name, entry) in self.builtin.iter() {
      let installed = self.installed_in(scope, name);
      out.push(AvailableExtension {
        name: name.clone(),
        default_version: entry.manifest.default_version.clone(),
        installed_version: installed.map(|ext| ext.version.clone()),
        comment: entry.manifest.comment.clone(),
      });
    }
    let mut seen: HashSet<String> = HashSet::new();
    for view in [scope, global_scope()] {
      if let Some(state) = self.state_in(view) {
        for (name, installed) in &state.installed_map {
          if self.builtin.contains(name) || !seen.insert(name.clone()) {
            continue;
          }
          out.push(AvailableExtension {
            name: name.clone(),
            default_version: installed.version.clone(),
            installed_version: Some(installed.version.clone()),
            comment: installed.comment.clone(),
          });
        }
      }
    }
    out.sort_by(|left, right| left.name.cmp(&right.name));
    out
  }

  /// Lists every registered plugin function across all installed extensions.
  pub fn all_func_li(&self) -> Vec<PluginFuncDef> {
    self.all_func_li_in(self.active_scope())
  }

  /// Lists every registered plugin function visible inside `scope`.
  pub fn all_func_li_in(&self, scope: PluginScope) -> Vec<PluginFuncDef> {
    let mut out: Vec<PluginFuncDef> = Vec::new();
    for view in [scope, global_scope()] {
      if let Some(state) = self.state_in(view) {
        for cand_li in state.func_map.values() {
          for func in cand_li {
            if !out.iter().any(|existing| same_overload(existing, func)) {
              out.push(func.clone());
            }
          }
        }
      }
    }
    out.sort_by(|left, right| left.name.cmp(&right.name));
    out
  }

  /// Builds an isolated read view of `scope` for one query.
  ///
  /// The returned registry shares the immutable built-in catalog but owns a
  /// private copy of the scope's installed extensions, functions, operators,
  /// types and GUCs, so query-time mutation cannot leak across databases.
  #[must_use]
  pub fn scoped_view(&self, scope: PluginScope) -> PluginRegistry {
    let mut out = Self::new();
    out.builtin = self.builtin.clone();
    out.next_oid = self.next_oid;
    let mut state = DbPluginState::new(scope);
    if let Some(source) = self.state_in(scope) {
      state.merge_from(source);
    }
    if scope != global_scope()
      && let Some(global) = self.state_in(global_scope())
    {
      state.merge_absent(global);
    }
    out.db_map.insert(scope, state);
    out.active_scope = scope;
    out
  }
}

/// Whether two function definitions name the same overload.
fn same_overload(left: &PluginFuncDef, right: &PluginFuncDef) -> bool {
  left.name == right.name && left.arg_ty_li == right.arg_ty_li && left.variadic == right.variadic
}

/// Scores how well `actual_li` matches one function signature; `None` means no match.
fn func_match_score(actual_li: &[SqlType], func: &PluginFuncDef) -> Option<u32> {
  let fixed = func.arg_ty_li.len();
  if actual_li.len() < fixed || (!func.variadic && actual_li.len() != fixed) {
    return None;
  }
  let mut score = 0_u32;
  for (actual, target) in actual_li.iter().zip(func.arg_ty_li.iter()) {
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
