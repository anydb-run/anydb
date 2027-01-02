//! Function, operator, type and GUC resolution plus catalog listings.

use std::{iter, rc::Rc};

use anydb_spi_plugin::{PluginGucDef, PluginIndexAmDef, PluginOpDef, PluginScope, PluginTypeDef};
use anydb_spi_type::SqlType;
use ihash::{HashSet, HashSetExt};

use super::PluginRegistry;
use crate::{def::PluginFuncDef, name::NameFold, scope::DbPluginState};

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
  pub func_name_li: Rc<[String]>,
  /// Exact function signatures owned by this extension (for precise drop).
  pub func_sig_li: Rc<[FuncSig]>,
  /// Lower-case type names registered by this extension.
  pub type_name_li: Rc<[String]>,
  /// Shared operator descriptors owned by this extension.
  pub op_def_li: Rc<[Rc<PluginOpDef>]>,
  /// GUC names registered by this extension.
  pub guc_name_li: Rc<[String]>,
  /// Index access methods and the opclasses contributed by this extension.
  pub index_am_li: Rc<[PluginIndexAmDef]>,
  /// Required prerequisite extension names recorded at install time.
  pub require_li: Rc<[String]>,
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
  fn scope_view_li(&self, scope: PluginScope) -> [Option<&DbPluginState>; 2] {
    [self.state_in(scope), Some(&self.preinstalled)]
  }

  fn func_cand_iter<'a, 'k>(
    &'a self,
    scope: PluginScope,
    key: &'k str,
  ) -> impl Iterator<Item = &'a PluginFuncDef> + use<'a, 'k> {
    let explicit = self.state_in(scope);
    let explicit_map = explicit.and_then(|state| state.func_map.get(key));
    let has_explicit_func = move |func: &PluginFuncDef| {
      explicit_map.is_some_and(|existing_li| {
        existing_li
          .iter()
          .any(|existing| same_overload(existing, func))
      }) || explicit.is_some_and(|state| {
        state.builtin_li.iter().any(|(_, b)| {
          b.func_map.get(key).is_some_and(|existing_li| {
            existing_li
              .iter()
              .any(|existing| same_overload(existing, func))
          })
        })
      })
    };
    let scope_builtins = explicit.into_iter().flat_map(move |state| {
      state
        .builtin_li
        .iter()
        .filter_map(move |(_, b)| b.func_map.get(key))
        .flat_map(|cand_li| cand_li.iter().map(|func| func.as_ref()))
    });
    let preinstalled_map = self.preinstalled.func_map.get(key);
    let preinstalled_builtins = self
      .preinstalled
      .builtin_li
      .iter()
      .filter_map(move |(_, b)| b.func_map.get(key))
      .flat_map(|cand_li| cand_li.iter().map(|func| func.as_ref()));
    explicit_map
      .into_iter()
      .flat_map(|cand_li| cand_li.iter().map(|func| func.as_ref()))
      .chain(scope_builtins)
      .chain(
        preinstalled_map
          .into_iter()
          .flat_map(|cand_li| cand_li.iter().map(|func| func.as_ref()))
          .filter(move |func| !has_explicit_func(func)),
      )
      .chain(preinstalled_builtins.filter(move |func| !has_explicit_func(func)))
  }

  fn op_cand_iter<'a, 'k>(
    &'a self,
    scope: PluginScope,
    symbol: &'k str,
  ) -> impl Iterator<Item = &'a PluginOpDef> + use<'a, 'k> {
    let explicit = self.state_in(scope);
    let explicit_map = explicit.and_then(|state| state.op_map.get(symbol));
    let has_explicit_op = move |op: &PluginOpDef| {
      explicit_map.is_some_and(|existing_li| {
        existing_li
          .iter()
          .any(|existing| existing.left_ty == op.left_ty && existing.right_ty == op.right_ty)
      }) || explicit.is_some_and(|state| {
        state.builtin_li.iter().any(|(_, b)| {
          b.op_map.get(symbol).is_some_and(|existing_li| {
            existing_li
              .iter()
              .any(|existing| existing.left_ty == op.left_ty && existing.right_ty == op.right_ty)
          })
        })
      })
    };
    let scope_builtins = explicit.into_iter().flat_map(move |state| {
      state
        .builtin_li
        .iter()
        .filter_map(move |(_, b)| b.op_map.get(symbol))
        .flat_map(|cand_li| cand_li.iter().map(|op| op.as_ref()))
    });
    let preinstalled_map = self.preinstalled.op_map.get(symbol);
    let preinstalled_builtins = self
      .preinstalled
      .builtin_li
      .iter()
      .filter_map(move |(_, b)| b.op_map.get(symbol))
      .flat_map(|cand_li| cand_li.iter().map(|op| op.as_ref()));
    explicit_map
      .into_iter()
      .flat_map(|cand_li| cand_li.iter().map(|op| op.as_ref()))
      .chain(scope_builtins)
      .chain(
        preinstalled_map
          .into_iter()
          .flat_map(|cand_li| cand_li.iter().map(|op| op.as_ref()))
          .filter(move |op| !has_explicit_op(op)),
      )
      .chain(preinstalled_builtins.filter(move |op| !has_explicit_op(op)))
  }

  /// Looks up a registered custom index access method in the active database.
  pub fn index_am(&self, name: &str) -> Option<PluginIndexAmDef> {
    self.index_am_in(self.active_scope(), name)
  }

  /// Looks up a registered custom index access method in `scope` or preinstalled view.
  pub fn index_am_in(&self, scope: PluginScope, name: &str) -> Option<PluginIndexAmDef> {
    let key = NameFold::plain(name);
    let mut merged: Option<PluginIndexAmDef> = None;
    let mut merge_am = |am: &PluginIndexAmDef| match &mut merged {
      None => merged = Some(am.clone()),
      Some(dst) => {
        for opclass in am.opclass_li.iter() {
          if !dst.opclass_li.contains(opclass) {
            dst.opclass_li.to_mut().push(opclass.clone());
          }
        }
      }
    };
    for state in self.scope_view_li(scope).into_iter().flatten() {
      if let Some(am) = state.index_am_map.get(key.as_str()) {
        merge_am(am);
      }
      for (_, builtin) in &state.builtin_li {
        if let Some(am) = builtin.index_am_map.get(key.as_str()) {
          merge_am(am);
        }
      }
    }
    merged
  }

  /// Returns whether a custom index access method is currently registered.
  pub fn has_index_am(&self, name: &str) -> bool {
    let key = NameFold::plain(name);
    self
      .scope_view_li(self.active_scope())
      .into_iter()
      .flatten()
      .any(|state| {
        state.index_am_map.contains_key(key.as_str())
          || state
            .builtin_li
            .iter()
            .any(|(_, b)| b.index_am_map.contains_key(key.as_str()))
      })
  }

  /// Looks up a custom GUC definition inside `scope` or the preinstalled view.
  pub fn guc_def_in(&self, scope: PluginScope, name: &str) -> Option<&PluginGucDef> {
    let key = NameFold::plain(name);
    self
      .scope_view_li(scope)
      .into_iter()
      .flatten()
      .find_map(|state| {
        state.guc_def_map.get(key.as_str()).or_else(|| {
          state
            .builtin_li
            .iter()
            .rev()
            .find_map(|(_, b)| b.guc_def_map.get(key.as_str()))
        })
      })
  }

  /// Looks up a single installed extension record visible in the active database.
  pub fn installed(&self, name: &str) -> Option<&InstalledExtension> {
    self.installed_in(self.active_scope(), name)
  }

  /// Looks up a single installed extension record inside `scope` or the preinstalled view.
  pub fn installed_in(&self, scope: PluginScope, name: &str) -> Option<&InstalledExtension> {
    self
      .state_in(scope)
      .and_then(|state| state.get(name))
      .or_else(|| self.preinstalled.get(name))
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
    let key = NameFold::plain(name);
    let mut variadic = None;
    for func in self.func_cand_iter(scope, key.as_str()) {
      if !func.variadic && func.arg_ty_li.len() == arg_cnt {
        return Some(func);
      }
      if variadic.is_none() && func.variadic && arg_cnt >= func.arg_ty_li.len() {
        variadic = Some(func);
      }
    }
    variadic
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
    let key = NameFold::plain(name);
    let mut best: Option<((u32, u8), &PluginFuncDef)> = None;
    for func in self.func_cand_iter(scope, key.as_str()) {
      let Some(score) = func_match_score(arg_ty_li, func) else {
        continue;
      };
      let rank = (score, u8::from(func.variadic));
      if best.is_none_or(|(best_rank, _)| rank < best_rank) {
        best = Some((rank, func));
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
    let symbol = NameFold::plain(symbol);
    let mut best: Option<(u8, &PluginOpDef)> = None;
    for op in self.op_cand_iter(scope, symbol.as_str()) {
      let Some(rank) = op_match_rank(op, left_ty, right_ty) else {
        continue;
      };
      if best.is_none_or(|(best_rank, _)| rank < best_rank) {
        best = Some((rank, op));
      }
    }
    best.map(|(_, op)| op)
  }

  /// Resolves a custom type registered by an installed extension in the active database.
  pub fn resolve_type(&self, name: &str) -> Option<&PluginTypeDef> {
    self.resolve_type_in(self.active_scope(), name)
  }

  /// Resolves a custom type registered inside `scope` or the preinstalled view.
  pub fn resolve_type_in(&self, scope: PluginScope, name: &str) -> Option<&PluginTypeDef> {
    let key = NameFold::plain(name);
    self
      .scope_view_li(scope)
      .into_iter()
      .flatten()
      .find_map(|state| {
        state.type_map.get(key.as_str()).or_else(|| {
          state
            .builtin_li
            .iter()
            .rev()
            .find_map(|(_, b)| b.type_map.get(key.as_str()))
        })
      })
  }

  /// Borrows every installed extension record visible in the active database.
  pub fn installed_iter(&self) -> impl Iterator<Item = &InstalledExtension> {
    let explicit = self.state();
    let preinstalled = &self.preinstalled;
    explicit
      .into_iter()
      .flat_map(|state| state.installed_map.values())
      .chain(
        preinstalled
          .installed_map
          .iter()
          .filter_map(move |(key, ext)| {
            explicit
              .is_none_or(|state| !state.installed_map.contains_key(key))
              .then_some(ext)
          }),
      )
  }

  /// Lists every installed extension sorted by OID (`pg_extension`).
  pub fn installed_li(&self) -> Vec<InstalledExtension> {
    self.installed_li_in(self.active_scope())
  }

  /// Lists every installed extension visible inside `scope`, sorted by OID.
  pub fn installed_li_in(&self, scope: PluginScope) -> Vec<InstalledExtension> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut out = Vec::new();
    for state in self.scope_view_li(scope).into_iter().flatten() {
      for ext in state.installed_map.values() {
        if seen.insert(ext.name.clone()) {
          out.push(ext.clone());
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
      let installed = self.installed_in(scope, name.as_str());
      out.push(AvailableExtension {
        name: name.as_str().to_owned(),
        default_version: entry.manifest.default_version.to_string(),
        installed_version: installed.map(|ext| ext.version.clone()),
        comment: entry.manifest.comment.to_string(),
      });
    }
    let mut seen: HashSet<String> = HashSet::new();
    for state in self.scope_view_li(scope).into_iter().flatten() {
      for (name, installed) in &state.installed_map {
        if self.builtin.contains(name.as_str()) || !seen.insert(name.as_str().to_owned()) {
          continue;
        }
        out.push(AvailableExtension {
          name: name.as_str().to_owned(),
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
    self.all_func_li_in(self.active_scope())
  }

  /// Lists every registered plugin function visible inside `scope`.
  pub fn all_func_li_in(&self, scope: PluginScope) -> Vec<PluginFuncDef> {
    let explicit = self.state_in(scope);
    let mut out: Vec<PluginFuncDef> = Vec::new();
    if let Some(state) = explicit {
      for cand_li in state.func_map.values() {
        out.extend(cand_li.iter().map(|func| func.as_ref().clone()));
      }
      for (_, builtin) in &state.builtin_li {
        for cand_li in builtin.func_map.values() {
          out.extend(cand_li.iter().map(|func| func.as_ref().clone()));
        }
      }
    }
    let preinstalled_iter = self.preinstalled.func_map.iter().chain(
      self
        .preinstalled
        .builtin_li
        .iter()
        .flat_map(|(_, b)| b.func_map.iter()),
    );
    for (key, cand_li) in preinstalled_iter {
      let existing_li = explicit.and_then(|state| state.func_map.get(key));
      for func in cand_li {
        let seen_explicit = existing_li
          .is_some_and(|list| list.iter().any(|existing| same_overload(existing, func)))
          || explicit.is_some_and(|state| {
            state.builtin_li.iter().any(|(_, b)| {
              b.func_map
                .get(key)
                .is_some_and(|list| list.iter().any(|existing| same_overload(existing, func)))
            })
          });
        if !seen_explicit {
          out.push(func.as_ref().clone());
        }
      }
    }
    out.sort_by(|left, right| left.name.cmp(&right.name));
    out
  }

  /// Functions explicitly registered in `scope`, excluding the preinstalled view.
  #[must_use]
  pub fn explicit_func_li_in(&self, scope: PluginScope) -> Vec<PluginFuncDef> {
    self.state_in(scope).map_or_else(Vec::new, |state| {
      state
        .func_map
        .values()
        .chain(
          state
            .builtin_li
            .iter()
            .flat_map(|(_, b)| b.func_map.values()),
        )
        .flat_map(|cand_li| cand_li.iter().map(|func| func.as_ref().clone()))
        .collect()
    })
  }

  /// Operator overloads explicitly registered in `scope`.
  #[must_use]
  pub fn explicit_op_li_in(&self, scope: PluginScope) -> Vec<PluginOpDef> {
    self.state_in(scope).map_or_else(Vec::new, |state| {
      state
        .op_map
        .values()
        .chain(state.builtin_li.iter().flat_map(|(_, b)| b.op_map.values()))
        .flat_map(|cand_li| cand_li.iter().map(|op| op.as_ref().clone()))
        .collect()
    })
  }

  /// GUC definitions explicitly registered in `scope`.
  #[must_use]
  pub fn explicit_guc_def_li_in(&self, scope: PluginScope) -> Vec<PluginGucDef> {
    self.state_in(scope).map_or_else(Vec::new, |state| {
      state
        .guc_def_map
        .values()
        .chain(
          state
            .builtin_li
            .iter()
            .flat_map(|(_, b)| b.guc_def_map.values()),
        )
        .cloned()
        .collect()
    })
  }

  /// Lists every extension GUC name visible in `scope`, shared ones included.
  #[must_use]
  pub fn guc_name_li(&self, scope: PluginScope) -> Vec<Box<str>> {
    let mut out: Vec<Box<str>> = Vec::new();
    for state in self
      .state_in(scope)
      .into_iter()
      .chain(iter::once(self.preinstalled.as_ref()))
    {
      for key in state.guc_def_map.keys().chain(
        state
          .builtin_li
          .iter()
          .flat_map(|(_, b)| b.guc_def_map.keys()),
      ) {
        if !out.iter().any(|name| name.as_ref() == key.as_str()) {
          out.push(Box::from(key.as_str()));
        }
      }
    }
    out
  }

  /// Index access methods explicitly registered in `scope`.
  #[must_use]
  pub fn explicit_index_am_li_in(&self, scope: PluginScope) -> Vec<PluginIndexAmDef> {
    self.state_in(scope).map_or_else(Vec::new, |state| {
      state
        .index_am_map
        .values()
        .chain(
          state
            .builtin_li
            .iter()
            .flat_map(|(_, b)| b.index_am_map.values()),
        )
        .cloned()
        .collect()
    })
  }

  /// Builds an isolated read view of `scope` for one query sharing copy-on-write state.
  #[must_use]
  pub fn scoped_view(&self, scope: PluginScope) -> Self {
    let mut out = Self::new();
    out.builtin = self.builtin.clone();
    out.next_oid = self.next_oid;
    out.max_scope_cnt = self.max_scope_cnt;
    out.rebuild_scope_cache();
    out.preinstalled = Rc::clone(&self.preinstalled);
    if let Some(source) = self.db_map.get(&scope) {
      out.db_map.insert(scope, Rc::clone(source));
      out.touch_scope(scope);
    }
    out.active_scope = scope;
    out
  }
}

fn same_overload(left: &PluginFuncDef, right: &PluginFuncDef) -> bool {
  left.name == right.name && left.arg_ty_li == right.arg_ty_li && left.variadic == right.variadic
}

fn op_match_rank(op: &PluginOpDef, left_ty: Option<SqlType>, right_ty: SqlType) -> Option<u8> {
  if op.left_ty == left_ty && op.right_ty == right_ty {
    return Some(0);
  }
  let left_exact = op.left_ty == left_ty;
  let right_exact = op.right_ty == right_ty;
  let left_rank = match (op.left_ty, left_ty) {
    // A prefix operator has no left operand to check.
    (None, None) => Some(0),
    (Some(declared), Some(actual)) => operand_rank(declared, actual, right_exact),
    _ => None,
  };
  let right_rank = operand_rank(op.right_ty, right_ty, left_exact);
  if let (Some(left_rank), Some(right_rank)) = (left_rank, right_rank) {
    return Some(left_rank.max(right_rank));
  }
  let poly_left = op.left_ty == Some(SqlType::AnyElement);
  let poly_right = matches!(op.right_ty, SqlType::AnyElement | SqlType::AnyArray);
  if poly_left && poly_right {
    return Some(4);
  }
  if op.left_ty == left_ty && poly_right {
    return Some(2);
  }
  if poly_left && op.right_ty == right_ty {
    return Some(3);
  }
  None
}

/// Rank of one operand that does not match its declared type exactly.
///
/// An untyped string literal resolves as `text` before the binder casts it, and
/// a text operand adopts a text-backed extension type when the other operand
/// already has that type, so `'Alice'::citext LIKE 'al%'` and
/// `citext_col = text_col` reach the extension overload the way PostgreSQL
/// resolves the catalog operator.
fn operand_rank(declared: SqlType, actual: SqlType, other_exact: bool) -> Option<u8> {
  if declared == actual {
    return Some(0);
  }
  match actual {
    SqlType::Unknown if declared == SqlType::Text => Some(1),
    SqlType::Unknown | SqlType::Text | SqlType::Varchar
      if other_exact && is_logical_text(declared) =>
    {
      Some(2)
    }
    _ => None,
  }
}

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
    target if is_logical_text(target) && actual == SqlType::Unknown => Some(2),
    target if is_logical_text(target) && matches!(actual, SqlType::Text | SqlType::Varchar) => {
      Some(3)
    }
    _ => None,
  }
}

/// Whether `ty` is an extension type whose payload stays `text`.
fn is_logical_text(ty: SqlType) -> bool {
  matches!(ty, SqlType::Citext | SqlType::Hstore)
}
