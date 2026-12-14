//! PL/pgSQL and SQL routine registry.

use anydb_kv::KvClient;
use anydb_plpgsql::Volatility;

use super::*;

/// Records one routine signature in the per-database index.
///
/// Registration overwrites an equal live signature (`CREATE OR REPLACE`
/// re-registers in place), so the index keeps exactly one entry per signature.
fn func_sig_push<B: KvClient>(state: &Tier2State<B>, key: &(TenantId, DatabaseId, FuncSigKey)) {
  let mut index = state.func_sig_index.borrow_mut();
  let sig_li = index.entry((key.0, key.1)).or_default();
  if !sig_li.contains(&key.2) {
    sig_li.push(key.2.clone());
  }
}

/// Drops one routine signature from the per-database index.
fn func_sig_drop<B: KvClient>(state: &Tier2State<B>, key: &(TenantId, DatabaseId, FuncSigKey)) {
  let mut index = state.func_sig_index.borrow_mut();
  let Some(sig_li) = index.get_mut(&(key.0, key.1)) else {
    return;
  };
  sig_li.retain(|sig| *sig != key.2);
  if sig_li.is_empty() {
    index.remove(&(key.0, key.1));
  }
}

impl<B: KvClient> Tier2State<B> {
  /// Signature keys registered for one `(tenant, database)` and routine name.
  pub(crate) fn func_sig_candidate_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Vec<FuncSigKey> {
    let index = self.func_sig_index.borrow();
    index
      .get(&(tenant_id, db_id))
      .map(|sig_li| {
        sig_li
          .iter()
          .filter(|sig| sig.name == name)
          .cloned()
          .collect()
      })
      .unwrap_or_default()
  }

  /// Every signature key registered for one `(tenant, database)`.
  pub(crate) fn func_sig_all_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<FuncSigKey> {
    self
      .func_sig_index
      .borrow()
      .get(&(tenant_id, db_id))
      .cloned()
      .unwrap_or_default()
  }

  /// Compiles and registers one `CREATE FUNCTION` / `CREATE PROCEDURE`.
  ///
  /// `replace` mirrors `CREATE OR REPLACE`: an existing routine is overwritten
  /// instead of rejected.
  ///
  /// # Errors
  ///
  /// Returns the parse, compile or duplicate-name failure.
  pub fn register_function(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_function_inner(tenant_id, db_id, src, "public", replace)
      .map(|(name, _)| name)
  }

  pub(crate) fn register_function_sig_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    default_schema: &str,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_function_inner(tenant_id, db_id, src, default_schema, replace)
      .map(|(_, sig_text)| sig_text)
  }

  fn register_function_inner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    default_schema: &str,
    replace: bool,
  ) -> Result<(String, String), String> {
    let compiled = anydb_plpgsql::compile_create(src).map_err(|err| err.to_string())?;
    let sig = pl_sig_key_in(&compiled, default_schema);
    let sig_text = sig.sig_text();
    let name = sig.name.clone();
    let key = (tenant_id, db_id, sig);
    let mut map = self.func_map.borrow_mut();
    let mut sql_map = self.sql_func_map.borrow_mut();
    let sql_collides = sql_map.contains_key(&key);
    if !replace && (map.contains_key(&key) || sql_collides) {
      return Err(format!("function \"{sig_text}\" already exists"));
    }
    if sql_collides {
      sql_map.remove(&key);
      func_sig_drop(self, &key);
    }
    map.insert(key.clone(), compiled);
    drop(map);
    drop(sql_map);
    func_sig_push(self, &key);
    self
      .func_src_map
      .borrow_mut()
      .insert((tenant_id, db_id, sig_text.clone()), src.to_owned());
    Ok((name, sig_text))
  }

  /// Registers one `LANGUAGE sql` routine.
  ///
  /// # Errors
  ///
  /// Returns the duplicate-signature failure when `replace` is false.
  pub fn register_sql_function(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_sql_function_inner(tenant_id, db_id, routine, replace)
      .map(|(name, _)| name)
  }

  /// Registers one `LANGUAGE sql` routine and returns its canonical `sig_text`.
  pub(crate) fn register_sql_function_sig(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_sql_function_inner(tenant_id, db_id, routine, replace)
      .map(|(_, sig_text)| sig_text)
  }

  fn register_sql_function_inner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    routine: SqlRoutine,
    replace: bool,
  ) -> Result<(String, String), String> {
    let sig = routine.sig_key();
    let sig_text = sig.sig_text();
    let key = (tenant_id, db_id, sig);
    let mut map = self.sql_func_map.borrow_mut();
    let mut pl_map = self.func_map.borrow_mut();
    let pl_collides = pl_map.contains_key(&key);
    if !replace && (map.contains_key(&key) || pl_collides) {
      return Err(format!(
        "function \"{}\" already exists with same argument types",
        routine.name
      ));
    }
    if pl_collides {
      pl_map.remove(&key);
      self
        .func_src_map
        .borrow_mut()
        .remove(&(tenant_id, db_id, sig_text.clone()));
      func_sig_drop(self, &key);
    }
    let name = routine.name.clone();
    self
      .func_src_map
      .borrow_mut()
      .insert((tenant_id, db_id, sig_text.clone()), routine.src.clone());
    map.insert(key.clone(), routine);
    drop(map);
    drop(pl_map);
    func_sig_push(self, &key);
    Ok((name, sig_text))
  }

  /// Returns a registered `LANGUAGE sql` routine matching `name` (preferring `public`).
  pub fn sql_function(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<SqlRoutine> {
    let lower = name.to_ascii_lowercase();
    let map = self.sql_func_map.borrow();
    let mut fallback: Option<&SqlRoutine> = None;
    for sig in self.func_sig_candidate_li(tenant_id, db_id, &lower) {
      let Some(routine) = map.get(&(tenant_id, db_id, sig)) else {
        continue;
      };
      if routine.schema == "public" {
        return Some(routine.clone());
      }
      if fallback.is_none() {
        fallback = Some(routine);
      }
    }
    fallback.cloned()
  }

  /// Whether a `LANGUAGE sql` routine with `name` is registered in one database.
  pub fn has_sql_function(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    let map = self.sql_func_map.borrow();
    self
      .func_sig_candidate_li(tenant_id, db_id, &lower)
      .iter()
      .any(|sig| map.contains_key(&(tenant_id, db_id, sig.clone())))
  }

  /// Every `LANGUAGE sql` routine registered in one database.
  pub fn sql_function_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<SqlRoutine> {
    let map = self.sql_func_map.borrow();
    self
      .func_sig_all_li(tenant_id, db_id)
      .iter()
      .filter_map(|sig| map.get(&(tenant_id, db_id, sig.clone())))
      .cloned()
      .collect()
  }

  /// Every PL/pgSQL routine registered in one database.
  pub fn pl_function_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<CompiledFunction> {
    let map = self.func_map.borrow();
    self
      .func_sig_all_li(tenant_id, db_id)
      .iter()
      .filter_map(|sig| map.get(&(tenant_id, db_id, sig.clone())))
      .cloned()
      .collect()
  }

  /// Every PL/pgSQL routine registered in one database alongside its signature key.
  pub(crate) fn pl_function_entry_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Vec<(FuncSigKey, CompiledFunction)> {
    let map = self.func_map.borrow();
    self
      .func_sig_all_li(tenant_id, db_id)
      .iter()
      .filter_map(|sig| {
        map
          .get(&(tenant_id, db_id, sig.clone()))
          .map(|func| (sig.clone(), func.clone()))
      })
      .collect()
  }

  /// Every PL/pgSQL routine signature and source text registered in one database.
  ///
  /// The source map holds both language kinds, so candidates are narrowed to
  /// the compiled PL map before projection.
  pub fn pl_function_src_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Vec<(String, String)> {
    let src_map = self.func_src_map.borrow();
    let pl_map = self.func_map.borrow();
    self
      .func_sig_all_li(tenant_id, db_id)
      .iter()
      .filter(|key| pl_map.contains_key(&(tenant_id, db_id, (*key).clone())))
      .filter_map(|key| {
        let sig = key.sig_text();
        src_map
          .get(&(tenant_id, db_id, sig.clone()))
          .map(|src| (sig, src.clone()))
      })
      .collect()
  }

  /// Removes matching routines and returns their canonical `sig_text` values.
  pub fn drop_function_sig(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<bool, String> {
    Ok(
      !self
        .drop_function_sig_li(tenant_id, db_id, schema, name, arg_ty_li)?
        .is_empty(),
    )
  }

  /// Lists every `sig_text` matching optional `schema`, `name`, and `arg_ty_li`
  /// without mutating the registry.
  pub(crate) fn matching_function_sig_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<Vec<String>, String> {
    let lower_name = name.to_ascii_lowercase();
    let lower_schema = schema.map(str::to_ascii_lowercase);
    let in_scope = |key: &FuncSigKey| {
      key.name == lower_name
        && lower_schema.as_deref().is_none_or(|s| key.schema == s)
        && arg_ty_li.is_none_or(|arg_li| sig_args_match(&key.arg_ty_li, arg_li))
    };
    let mut out_li: Vec<String> = Vec::new();
    let sql_map = self.sql_func_map.borrow();
    let pl_map = self.func_map.borrow();
    for key in self.func_sig_candidate_li(tenant_id, db_id, &lower_name) {
      if !in_scope(&key) {
        continue;
      }
      if sql_map.contains_key(&(tenant_id, db_id, key.clone()))
        || pl_map.contains_key(&(tenant_id, db_id, key.clone()))
      {
        out_li.push(key.sig_text());
      }
    }
    if arg_ty_li.is_none() && out_li.len() > 1 {
      return Err(format!("function name \"{name}\" is not unique"));
    }
    Ok(out_li)
  }

  /// Removes routines matching optional `schema`, `name`, and `arg_ty_li`,
  /// returning every removed `sig_text`.
  pub(crate) fn drop_function_sig_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema: Option<&str>,
    name: &str,
    arg_ty_li: Option<&[SigArgTy]>,
  ) -> Result<Vec<String>, String> {
    let lower_name = name.to_ascii_lowercase();
    let lower_schema = schema.map(str::to_ascii_lowercase);
    let mut sql_map = self.sql_func_map.borrow_mut();
    let mut pl_map = self.func_map.borrow_mut();
    let in_scope = |key: &FuncSigKey| {
      key.name == lower_name
        && lower_schema.as_deref().is_none_or(|s| key.schema == s)
        && arg_ty_li.is_none_or(|arg_li| sig_args_match(&key.arg_ty_li, arg_li))
    };
    let mut sql_match_li: Vec<(TenantId, DatabaseId, FuncSigKey)> = Vec::new();
    let mut pl_match_li: Vec<(TenantId, DatabaseId, FuncSigKey)> = Vec::new();
    for key in self.func_sig_candidate_li(tenant_id, db_id, &lower_name) {
      if !in_scope(&key) {
        continue;
      }
      if sql_map.contains_key(&(tenant_id, db_id, key.clone())) {
        sql_match_li.push((tenant_id, db_id, key));
      } else if pl_map.contains_key(&(tenant_id, db_id, key.clone())) {
        pl_match_li.push((tenant_id, db_id, key));
      }
    }

    let total = sql_match_li.len() + pl_match_li.len();
    if total == 0 {
      return Ok(Vec::new());
    }
    if arg_ty_li.is_none() && total > 1 {
      return Err(format!("function name \"{name}\" is not unique"));
    }
    let mut removed = Vec::with_capacity(total);
    let mut src_map = self.func_src_map.borrow_mut();
    let mut owner_map = self.routine_owner_map.borrow_mut();
    for (tid, db, key) in sql_match_li {
      let sig_text = key.sig_text();
      src_map.remove(&(tid, db, sig_text.clone()));
      owner_map.remove(&(tid, db, sig_text.clone()));
      sql_map.remove(&(tid, db, key.clone()));
      func_sig_drop(self, &(tid, db, key));
      removed.push(sig_text);
    }
    for (tid, db, key) in pl_match_li {
      let sig_text = key.sig_text();
      src_map.remove(&(tid, db, sig_text.clone()));
      owner_map.remove(&(tid, db, sig_text.clone()));
      pl_map.remove(&(tid, db, key.clone()));
      func_sig_drop(self, &(tid, db, key));
      removed.push(sig_text);
    }
    Ok(removed)
  }

  /// Records `(schema_id, object_id)` of one persisted routine signature.
  pub(crate) fn record_routine_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
    schema_id: SchemaId,
    object_id: u64,
  ) {
    self.routine_meta_map.borrow_mut().insert(
      (tenant_id, db_id, sig_text.to_owned()),
      (schema_id, object_id),
    );
  }

  /// Returns `(schema_id, object_id)` of one persisted routine signature.
  pub(crate) fn routine_meta_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .routine_meta_map
      .borrow()
      .get(&(tenant_id, db_id, sig_text.to_owned()))
      .copied()
  }

  /// Removes and returns `(schema_id, object_id)` of one routine signature.
  pub(crate) fn take_routine_meta(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<(SchemaId, u64)> {
    self
      .routine_meta_map
      .borrow_mut()
      .remove(&(tenant_id, db_id, sig_text.to_owned()))
  }

  /// Lists `(sig_text, schema_id, object_id)` of every routine in one schema
  /// without mutating the registry.
  pub(crate) fn routine_meta_li_for_schema(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) -> Vec<(String, SchemaId, u64)> {
    self
      .routine_meta_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), (sid, _))| *tid == tenant_id && *db == db_id && *sid == schema_id)
      .map(|((_, _, sig), (sid, oid))| (sig.clone(), *sid, *oid))
      .collect()
  }

  /// Removes all routine entries belonging to `schema_id` after `DROP SCHEMA`.
  pub(crate) fn drop_schema_routine_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
  ) {
    let sig_li: Vec<String> = self
      .routine_meta_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), (sid, _))| *tid == tenant_id && *db == db_id && *sid == schema_id)
      .map(|((_, _, sig), _)| sig.clone())
      .collect();
    let mut meta_map = self.routine_meta_map.borrow_mut();
    let mut owner_map = self.routine_owner_map.borrow_mut();
    let mut src_map = self.func_src_map.borrow_mut();
    let mut sql_map = self.sql_func_map.borrow_mut();
    let mut pl_map = self.func_map.borrow_mut();
    for sig in sig_li {
      meta_map.remove(&(tenant_id, db_id, sig.clone()));
      owner_map.remove(&(tenant_id, db_id, sig.clone()));
      src_map.remove(&(tenant_id, db_id, sig.clone()));
      sql_map.retain(|(tid, db, k), _| *tid != tenant_id || *db != db_id || k.sig_text() != sig);
      pl_map.retain(|(tid, db, k), _| *tid != tenant_id || *db != db_id || k.sig_text() != sig);
    }
  }

  /// Records creator `owner_role_id` of one persisted routine signature.
  pub(crate) fn record_routine_owner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
    owner_role_id: RoleId,
  ) {
    self
      .routine_owner_map
      .borrow_mut()
      .insert((tenant_id, db_id, sig_text.to_owned()), owner_role_id);
  }

  /// Returns the registered source text of one routine signature.
  pub(crate) fn routine_src_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<String> {
    self
      .func_src_map
      .borrow()
      .get(&(tenant_id, db_id, sig_text.to_owned()))
      .cloned()
  }

  /// Returns creator `owner_role_id` of one persisted routine signature.
  pub(crate) fn routine_owner_of(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig_text: &str,
  ) -> Option<RoleId> {
    self
      .routine_owner_map
      .borrow()
      .get(&(tenant_id, db_id, sig_text.to_owned()))
      .copied()
  }

  /// Removes one registered routine by name.
  pub fn drop_function(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    self
      .drop_function_sig(tenant_id, db_id, None, name, None)
      .unwrap_or(false)
  }

  /// Whether any PL/pgSQL routine matches optional `schema.name` along `search_path`.
  pub(crate) fn has_function_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    search_path: &[String],
  ) -> bool {
    let lower = name.to_ascii_lowercase();
    let (qual, routine) = match lower.rsplit_once('.') {
      Some((s, r)) => (Some(s), r),
      None => (None, lower.as_str()),
    };
    let map = self.func_map.borrow();
    if let Some(schema) = qual {
      return map.keys().any(|(tid, db, key)| {
        *tid == tenant_id && *db == db_id && key.schema == schema && key.name == routine
      });
    }
    if !search_path.is_empty() {
      for schema in search_path {
        let s = schema.to_ascii_lowercase();
        if map.keys().any(|(tid, db, key)| {
          *tid == tenant_id && *db == db_id && key.schema == s && key.name == routine
        }) {
          return true;
        }
      }
      return false;
    }
    map
      .keys()
      .any(|(tid, db, key)| *tid == tenant_id && *db == db_id && key.name == routine)
  }

  /// Resolves the best-matching PL/pgSQL overload for `name`, `search_path`, and `arg_li`.
  pub(crate) fn resolve_pl_call(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    search_path: &[String],
    arg_li: &[OwnedDatum],
  ) -> Option<(FuncSigKey, CompiledFunction)> {
    let lower = name.to_ascii_lowercase();
    let (qual, routine) = match lower.rsplit_once('.') {
      Some((s, r)) => (Some(s), r),
      None => (None, lower.as_str()),
    };
    let map = self.func_map.borrow();
    if let Some(schema) = qual {
      let cand_li: Vec<(&FuncSigKey, &CompiledFunction)> = map
        .iter()
        .filter(|((tid, db, key), _)| {
          *tid == tenant_id && *db == db_id && key.schema == schema && key.name == routine
        })
        .map(|((_, _, key), func)| (key, func))
        .collect();
      return pick_best_pl_overload(&cand_li, arg_li);
    }
    let path_li: Vec<String> = if search_path.is_empty() {
      vec![String::from("public")]
    } else {
      search_path.iter().map(|s| s.to_ascii_lowercase()).collect()
    };
    for schema in &path_li {
      let cand_li: Vec<(&FuncSigKey, &CompiledFunction)> = map
        .iter()
        .filter(|((tid, db, key), _)| {
          *tid == tenant_id && *db == db_id && key.schema == *schema && key.name == routine
        })
        .map(|((_, _, key), func)| (key, func))
        .collect();
      if let Some(best) = pick_best_pl_overload(&cand_li, arg_li) {
        return Some(best);
      }
    }
    if search_path.is_empty() {
      let cand_li: Vec<(&FuncSigKey, &CompiledFunction)> = map
        .iter()
        .filter(|((tid, db, key), _)| *tid == tenant_id && *db == db_id && key.name == routine)
        .map(|((_, _, key), func)| (key, func))
        .collect();
      return pick_best_pl_overload(&cand_li, arg_li);
    }
    None
  }

  /// Resolves the best-matching scalar `LANGUAGE sql` overload for `name`, `search_path`, and args.
  pub(crate) fn resolve_sql_call(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    search_path: &[String],
    arg_li: &[OwnedDatum],
  ) -> Option<SqlRoutine> {
    let arity = arg_li.len();
    let arg_li = Some(arg_li);
    let lower = name.to_ascii_lowercase();
    let (qual, routine) = match lower.rsplit_once('.') {
      Some((s, r)) => (Some(s), r),
      None => (None, lower.as_str()),
    };
    let map = self.sql_func_map.borrow();
    if let Some(schema) = qual {
      let cand_li: Vec<&SqlRoutine> = map
        .iter()
        .filter(|((tid, db, key), _)| {
          *tid == tenant_id && *db == db_id && key.schema == schema && key.name == routine
        })
        .map(|(_, r)| r)
        .collect();
      return pick_best_sql_overload(&cand_li, arity, arg_li).cloned();
    }
    let path_li: Vec<String> = if search_path.is_empty() {
      vec![String::from("public")]
    } else {
      search_path.iter().map(|s| s.to_ascii_lowercase()).collect()
    };
    for schema in &path_li {
      let cand_li: Vec<&SqlRoutine> = map
        .iter()
        .filter(|((tid, db, key), _)| {
          *tid == tenant_id && *db == db_id && key.schema == *schema && key.name == routine
        })
        .map(|(_, r)| r)
        .collect();
      if let Some(best) = pick_best_sql_overload(&cand_li, arity, arg_li) {
        return Some(best.clone());
      }
    }
    None
  }

  /// Compiles one PL/pgSQL routine and returns its canonical signature, defaulting
  /// unqualified routine names to `default_schema`.
  pub(crate) fn function_sig_key_in(
    &self,
    src: &str,
    default_schema: &str,
  ) -> Result<(String, FuncSigKey), String> {
    let compiled = anydb_plpgsql::compile_create(src).map_err(|err| err.to_string())?;
    let sig = pl_sig_key_in(&compiled, default_schema);
    Ok((sig.sig_text(), sig))
  }

  /// Whether any SQL or PL/pgSQL routine already uses `sig` in one database.
  pub(crate) fn routine_sig_exists(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig: &FuncSigKey,
  ) -> bool {
    let key = (tenant_id, db_id, sig.clone());
    self.sql_func_map.borrow().contains_key(&key) || self.func_map.borrow().contains_key(&key)
  }

  /// Registers one stored routine, defaulting an unqualified name to
  /// `default_schema`, returning its canonical `sig_text`.
  pub(crate) fn register_source_sig_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    default_schema: &str,
    replace: bool,
  ) -> Result<String, String> {
    if let Some(routine) = sql_routine_from_source_in(src, default_schema) {
      return self.register_sql_function_sig(tenant_id, db_id, routine, replace);
    }
    self.register_function_sig_in(tenant_id, db_id, src, default_schema, replace)
  }

  /// Invokes an already-resolved compiled PL/pgSQL routine using an explicit live host.
  pub(crate) async fn invoke_compiled_with_host(
    &self,
    func: &CompiledFunction,
    arg_li: &[OwnedDatum],
    host: &mut EmbedRoutineHost<B>,
    cfg: CallCfg,
  ) -> Result<CallResult, Tier2Error> {
    invoke_async(func, host, arg_li, cfg)
      .await
      .map_err(Tier2Error::from_pl)
  }

  /// Compiles and runs one `DO` block with a session SQL host, returning its notices.
  pub(crate) async fn run_do_with_host(
    &self,
    src: &str,
    host: &mut EmbedRoutineHost<B>,
    cfg: CallCfg,
  ) -> Result<NoticeList, Tier2Error> {
    let func = compile_do_block(src).map_err(|err| Tier2Error::message(err.to_string()))?;
    invoke_async(&func, host, &[], cfg)
      .await
      .map_err(Tier2Error::from_pl)?;
    Ok(take(&mut host.notice_li))
  }

  /// Whether any registered SQL or PL/pgSQL routine referenced by `expr_lower`
  /// is declared `VOLATILE`.
  pub(crate) fn has_volatile_routine_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    ident_matches: impl Fn(&str) -> bool,
  ) -> bool {
    let sql_volatile = self
      .sql_func_map
      .borrow()
      .iter()
      .any(|((tid, db, key), routine)| {
        *tid == tenant_id && *db == db_id && routine.volatile == 'v' && ident_matches(&key.name)
      });
    if sql_volatile {
      return true;
    }
    self.func_map.borrow().iter().any(|((tid, db, key), func)| {
      *tid == tenant_id
        && *db == db_id
        && func.volatility == Volatility::Volatile
        && ident_matches(&key.name)
    })
  }
}
