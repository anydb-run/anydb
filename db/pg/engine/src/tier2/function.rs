//! PL/pgSQL and SQL routine registry.

use anydb_kv::KvClient;
use anydb_plpgsql::Volatility;

use super::*;

impl<B: KvClient> Tier2State<B> {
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
    }
    map.insert(key, compiled);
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
    }
    let name = routine.name.clone();
    self
      .func_src_map
      .borrow_mut()
      .insert((tenant_id, db_id, sig_text.clone()), routine.src.clone());
    map.insert(key, routine);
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
    map
      .iter()
      .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
      .map(|(_, routine)| routine)
      .find(|r| r.name == lower && r.schema == "public")
      .or_else(|| {
        map
          .iter()
          .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
          .map(|(_, routine)| routine)
          .find(|r| r.name == lower)
      })
      .cloned()
  }

  /// Whether a `LANGUAGE sql` routine with `name` is registered in one database.
  pub fn has_sql_function(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    let lower = name.to_ascii_lowercase();
    self
      .sql_func_map
      .borrow()
      .iter()
      .any(|((tid, db, _), routine)| *tid == tenant_id && *db == db_id && routine.name == lower)
  }

  /// Every `LANGUAGE sql` routine registered in one database.
  pub fn sql_function_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<SqlRoutine> {
    self
      .sql_func_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
      .map(|(_, routine)| routine.clone())
      .collect()
  }

  /// Every PL/pgSQL routine registered in one database.
  pub fn pl_function_li(&self, tenant_id: TenantId, db_id: DatabaseId) -> Vec<CompiledFunction> {
    self
      .func_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
      .map(|(_, func)| func.clone())
      .collect()
  }

  /// Every PL/pgSQL routine registered in one database alongside its signature key.
  pub(crate) fn pl_function_entry_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Vec<(FuncSigKey, CompiledFunction)> {
    self
      .func_map
      .borrow()
      .iter()
      .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
      .map(|((_, _, sig), func)| (sig.clone(), func.clone()))
      .collect()
  }

  /// Every PL/pgSQL routine signature and source text registered in one database.
  pub fn pl_function_src_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
  ) -> Vec<(String, String)> {
    let src_map = self.func_src_map.borrow();
    self
      .func_map
      .borrow()
      .keys()
      .filter(|(tid, db, _)| *tid == tenant_id && *db == db_id)
      .filter_map(|(_, _, key)| {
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
    let mut out_li: Vec<String> = self
      .sql_func_map
      .borrow()
      .iter()
      .filter(|((tid, db, key), _)| {
        *tid == tenant_id
          && *db == db_id
          && key.name == lower_name
          && lower_schema.as_deref().is_none_or(|s| key.schema == s)
          && arg_ty_li.is_none_or(|args| sig_args_match(&key.arg_ty_li, args))
      })
      .map(|((_, _, key), _)| key.sig_text())
      .collect();
    for (tid, db, sig) in self.func_map.borrow().keys() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      if sig.name == lower_name
        && lower_schema.as_deref().is_none_or(|s| sig.schema == s)
        && arg_ty_li.is_none_or(|args| sig_args_match(&sig.arg_ty_li, args))
      {
        out_li.push(sig.sig_text());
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

    let sql_match_li: Vec<(TenantId, DatabaseId, FuncSigKey)> = sql_map
      .keys()
      .filter(|(tid, db, key)| {
        *tid == tenant_id
          && *db == db_id
          && key.name == lower_name
          && lower_schema.as_deref().is_none_or(|s| key.schema == s)
          && arg_ty_li.is_none_or(|args| sig_args_match(&key.arg_ty_li, args))
      })
      .cloned()
      .collect();
    let pl_match_li: Vec<(TenantId, DatabaseId, FuncSigKey)> = pl_map
      .keys()
      .filter(|(tid, db, sig)| {
        *tid == tenant_id
          && *db == db_id
          && sig.name == lower_name
          && lower_schema.as_deref().is_none_or(|s| sig.schema == s)
          && arg_ty_li.is_none_or(|args| sig_args_match(&sig.arg_ty_li, args))
      })
      .cloned()
      .collect();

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
      sql_map.remove(&(tid, db, key));
      removed.push(sig_text);
    }
    for (tid, db, key) in pl_match_li {
      let sig_text = key.sig_text();
      src_map.remove(&(tid, db, sig_text.clone()));
      owner_map.remove(&(tid, db, sig_text.clone()));
      pl_map.remove(&(tid, db, key));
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
    args: SqlCallArgs<'_>,
  ) -> Option<SqlRoutine> {
    let (arity, arg_li) = match args {
      SqlCallArgs::Arity(n) => (n, None),
      SqlCallArgs::ValueLi(li) => (li.len(), Some(li)),
    };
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

  /// Schema recorded for one registered routine matching the optional
  /// `qualifier`, resolved from its signature.
  ///
  /// Scans every registered signature instead of stopping at the first name
  /// match, so `s1.fn` and `s2.fn` stay distinguishable.
  pub(crate) fn function_schema_name_in(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    qualifier: Option<&str>,
  ) -> Option<String> {
    self
      .func_src_map
      .borrow()
      .keys()
      .find_map(|(tid, db, sig)| {
        if *tid != tenant_id || *db != db_id {
          return None;
        }
        let (path, _) = sig.split_once('(')?;
        let (schema, routine) = path.rsplit_once('.')?;
        if !routine.eq_ignore_ascii_case(name)
          || qualifier.is_some_and(|q| !schema.eq_ignore_ascii_case(q))
        {
          return None;
        }
        Some(schema.to_owned())
      })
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

/// Overload selection input for [`Tier2State::resolve_sql_call`].
#[derive(Clone, Copy)]
pub(crate) enum SqlCallArgs<'a> {
  /// Argument count known before expression evaluation.
  Arity(usize),
  /// Evaluated argument values used for type-ranked overload resolution.
  ValueLi(&'a [OwnedDatum]),
}
