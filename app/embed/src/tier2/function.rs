//! PL/pgSQL and SQL routine registry.

use super::*;

impl Tier2State {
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
      .register_function_inner(tenant_id, db_id, src, replace)
      .map(|(name, _)| name)
  }

  /// Compiles and registers one PL/pgSQL routine, returning its canonical `sig_text`.
  pub(crate) fn register_function_sig(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    replace: bool,
  ) -> Result<String, String> {
    self
      .register_function_inner(tenant_id, db_id, src, replace)
      .map(|(_, sig_text)| sig_text)
  }

  fn register_function_inner(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    src: &str,
    replace: bool,
  ) -> Result<(String, String), String> {
    let compiled = anydb_plpgsql::compile_create(src).map_err(|err| err.to_string())?;
    let name = compiled.name.to_ascii_lowercase();
    let sig = pl_sig_key(&compiled);
    let sig_text = sig.sig_text();
    let mut map = self.func_map.borrow_mut();
    let mut sql_map = self.sql_func_map.borrow_mut();
    let sql_key = (tenant_id, db_id, sig.clone());
    let sql_collides = sql_map.contains_key(&sql_key);
    if !replace && (map.contains_key(&(tenant_id, db_id, name.clone())) || sql_collides) {
      return Err(format!("function \"{name}\" already exists"));
    }
    if sql_collides {
      sql_map.remove(&sql_key);
    }
    map.insert((tenant_id, db_id, name.clone()), compiled);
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
    let mut map = self.sql_func_map.borrow_mut();
    let mut pl_map = self.func_map.borrow_mut();
    let pl_key = pl_map
      .iter()
      .find(|((tid, db, _), func)| *tid == tenant_id && *db == db_id && pl_sig_key(func) == sig)
      .map(|(key, _)| key.clone());
    if !replace && (map.contains_key(&(tenant_id, db_id, sig.clone())) || pl_key.is_some()) {
      return Err(format!(
        "function \"{}\" already exists with same argument types",
        routine.name
      ));
    }
    if let Some(key) = pl_key {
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
    map.insert((tenant_id, db_id, sig), routine);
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
      .iter()
      .filter(|((tid, db, _), _)| *tid == tenant_id && *db == db_id)
      .filter_map(|(_, func)| {
        let sig = pl_sig_key(func).sig_text();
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
    for ((tid, db, _), func) in self.func_map.borrow().iter() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      let sig = pl_sig_key(func);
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
    let pl_match_li: Vec<(ScopeKey, FuncSigKey)> = pl_map
      .iter()
      .filter_map(|(k, func)| {
        if k.0 != tenant_id || k.1 != db_id {
          return None;
        }
        let sig = pl_sig_key(func);
        let match_ok = sig.name == lower_name
          && lower_schema.as_deref().is_none_or(|s| sig.schema == s)
          && arg_ty_li.is_none_or(|args| sig_args_match(&sig.arg_ty_li, args));
        match_ok.then(|| (k.clone(), sig))
      })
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
    for (tid, db, key) in sql_match_li {
      let sig_text = key.sig_text();
      src_map.remove(&(tid, db, sig_text.clone()));
      sql_map.remove(&(tid, db, key));
      removed.push(sig_text);
    }
    for ((tid, db, pl_key), sig) in pl_match_li {
      let sig_text = sig.sig_text();
      src_map.remove(&(tid, db, sig_text.clone()));
      pl_map.remove(&(tid, db, pl_key));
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
    let mut src_map = self.func_src_map.borrow_mut();
    let mut sql_map = self.sql_func_map.borrow_mut();
    let mut pl_map = self.func_map.borrow_mut();
    for sig in sig_li {
      meta_map.remove(&(tenant_id, db_id, sig.clone()));
      src_map.remove(&(tenant_id, db_id, sig.clone()));
      sql_map.retain(|(tid, db, k), _| *tid != tenant_id || *db != db_id || k.sig_text() != sig);
      pl_map.retain(|(tid, db, _), f| {
        *tid != tenant_id || *db != db_id || pl_sig_key(f).sig_text() != sig
      });
    }
  }

  /// Removes one registered routine by name.
  pub fn drop_function(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    self
      .drop_function_sig(tenant_id, db_id, None, name, None)
      .unwrap_or(false)
  }

  /// Whether a PL/pgSQL routine with `name` is registered in one database.
  pub(crate) fn has_function(&self, tenant_id: TenantId, db_id: DatabaseId, name: &str) -> bool {
    self
      .func_map
      .borrow()
      .contains_key(&(tenant_id, db_id, name.to_ascii_lowercase()))
  }

  /// Whether one registered routine was declared `SECURITY DEFINER`.
  pub(crate) fn function_is_security_definer(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> bool {
    self
      .func_map
      .borrow()
      .get(&(tenant_id, db_id, name.to_ascii_lowercase()))
      .is_some_and(|func| func.security_definer)
  }

  /// Schema recorded for one registered routine, resolved from its signature.
  pub(crate) fn function_schema_name(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
  ) -> Option<String> {
    self.function_schema_name_in(tenant_id, db_id, name, None)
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

  /// Compiles one PL/pgSQL routine and returns its canonical signature without
  /// registering it, so callers can persist before mutating the registry.
  pub(crate) fn function_sig_key(&self, src: &str) -> Result<(String, FuncSigKey), String> {
    let compiled = anydb_plpgsql::compile_create(src).map_err(|err| err.to_string())?;
    let sig = pl_sig_key(&compiled);
    Ok((sig.sig_text(), sig))
  }

  /// Whether any SQL or PL/pgSQL routine already uses `sig` in one database.
  pub(crate) fn routine_sig_exists(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    sig: &FuncSigKey,
  ) -> bool {
    if self
      .sql_func_map
      .borrow()
      .contains_key(&(tenant_id, db_id, sig.clone()))
    {
      return true;
    }
    self
      .func_map
      .borrow()
      .iter()
      .any(|((tid, db, _), func)| *tid == tenant_id && *db == db_id && pl_sig_key(func) == *sig)
  }

  /// Registers one stored routine, defaulting an unqualified name to
  /// `default_schema`, returning its canonical `sig_text`.
  ///
  /// SQL routines are parsed with `default_schema` directly. PL/pgSQL dispatch
  /// is keyed by the compiled name, so the source is registered unchanged and
  /// the caller records the schema it was created in through the routine
  /// metadata map.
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
    self.register_function_sig(tenant_id, db_id, src, replace)
  }

  /// Invokes one registered routine using an explicit session SQL host.
  pub(crate) async fn invoke_function_with_host(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    arg_li: &[OwnedDatum],
    host: &mut PlSessionHost,
  ) -> Option<Result<CallResult, Tier2Error>> {
    let func = self
      .func_map
      .borrow()
      .get(&(tenant_id, db_id, name.to_ascii_lowercase()))
      .cloned()?;
    Some(
      invoke_async(&func, host, arg_li, CallCfg::nested())
        .await
        .map_err(Tier2Error::from_pl),
    )
  }

  /// Invokes one registered routine; `None` when the name is unknown.
  pub async fn invoke_function(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    arg_li: &[OwnedDatum],
  ) -> Option<Result<CallResult, String>> {
    let mut host = PlSessionHost::empty();
    self
      .invoke_function_with_host(tenant_id, db_id, name, arg_li, &mut host)
      .await
      .map(|res| res.map_err(|err| err.to_string()))
  }

  /// Compiles and runs one `DO` block with a session SQL host, returning its notices.
  pub(crate) async fn run_do_with_host(
    &self,
    src: &str,
    host: &mut PlSessionHost,
  ) -> Result<NoticeList, Tier2Error> {
    let func = compile_do_block(src).map_err(|err| Tier2Error::message(err.to_string()))?;
    invoke_async(&func, host, &[], CallCfg::default())
      .await
      .map_err(Tier2Error::from_pl)?;
    Ok(take(&mut host.notice_li))
  }

  /// Compiles and runs one `DO` block, returning its notices.
  ///
  /// # Errors
  ///
  /// Returns the parse, compile or execution failure.
  pub async fn run_do(&self, src: &str) -> Result<NoticeList, String> {
    let mut host = PlSessionHost::empty();
    self
      .run_do_with_host(src, &mut host)
      .await
      .map_err(|err| err.to_string())
  }
}
