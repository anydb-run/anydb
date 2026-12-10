//! Extension install, update and ALTER EXTENSION execution.

use anydb_kv::KvClient;

#[cfg(feature = "pg_abi")]
use super::{
  context::PluginDdl,
  dispatch::try_exec_ddl,
  extension::{install_builtin_scope, record_installed_scope, validate_builtin_install},
  routine::rollback_statement_plugin_txn,
};
use super::{
  extension::{persist_extension_record, record_extension_snapshot},
  parse_util::node_list_name,
  prelude::*,
  routine::{expr_unquoted_text, schema_id_for_name},
};

/// Registers every `CREATE TYPE` declared by a native extension script and returns its names.
///
/// The registrations are queued on the transaction delta when one is active.
/// Without a transaction the returned local delta lets the caller undo a
/// failed native install before it leaks a script-declared type.
#[cfg(feature = "pg_abi")]
pub(super) fn register_script_type_li<B: KvClient>(
  engine: &EngineCtx<B>,
  scope: PluginScope,
  plugin_txn: Option<&Rc<RefCell<PluginTxnState>>>,
  stmt_li: &[String],
) -> (Vec<String>, PluginDelta) {
  let mut type_li: Vec<PluginTypeDef> = Vec::new();
  for stmt in stmt_li {
    let Some(def) = parse_created_type_def(stmt) else {
      continue;
    };
    match type_li.iter_mut().find(|prev| prev.name == def.name) {
      // A shell `CREATE TYPE name;` precedes the full definition; keep the richer record.
      Some(existing) if def.input_func.is_some() => *existing = def,
      Some(_) => {}
      None => type_li.push(def),
    }
  }
  let mut local_delta = PluginDelta::new(scope);
  {
    let mut registry = engine.plugin_reg.borrow_mut();
    for ty in &type_li {
      registry.register_type_in(scope, ty.clone());
      let undo = PluginUndoOp::RemoveType(ty.name.to_string());
      match plugin_txn {
        Some(state_rc) => state_rc.borrow_mut().push(DbUndoOp::Registry(undo)),
        None => local_delta.push(undo),
      }
    }
  }
  (
    type_li.into_iter().map(|ty| ty.name.to_string()).collect(),
    local_delta,
  )
}

#[cfg(feature = "pg_abi")]
pub(super) struct ExtNameReq<'a, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B>>,
  pub(super) name: &'a str,
  pub(super) schema: Option<&'a str>,
  pub(super) cascade: bool,
  pub(super) plugin_txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  pub(super) budget: TimeoutBudget,
}

#[cfg(feature = "pg_abi")]
pub(super) async fn install_named_extension<B: KvClient>(req: ExtNameReq<'_, B>) -> PgResult<()> {
  let ExtNameReq {
    engine,
    auth,
    txn,
    catalog,
    bridge,
    name,
    schema,
    cascade,
    plugin_txn,
    budget,
  } = req;
  if engine
    .plugin_host
    .is_ext_installed(auth.tenant_id, auth.db_id, name)
  {
    return Ok(());
  }
  let has_builtin = engine.plugin_reg.borrow().has_builtin(name);
  if has_builtin {
    let (schema_name, version_name, relocatable, comment) = {
      let reg = engine.plugin_reg.borrow();
      let manifest = reg.builtin_manifest(name);
      (
        schema
          .map(str::to_owned)
          .or_else(|| manifest.as_ref().and_then(|m| m.schema.clone()))
          .unwrap_or_else(|| String::from("public")),
        manifest
          .as_ref()
          .map(|m| m.default_version.clone())
          .unwrap_or_default(),
        manifest.as_ref().is_none_or(|m| m.relocatable),
        manifest.map(|m| m.comment).unwrap_or_default(),
      )
    };
    validate_builtin_install(engine, auth, name, None, cascade, budget).await?;
    let pext = PersistedExtension {
      name: name.to_owned(),
      schema: schema_name,
      version: version_name,
      relocatable,
      comment,
      from_native_abi: false,
    };
    install_builtin_scope(
      PluginDdl {
        engine,
        auth,
        txn: plugin_txn,
        budget,
      },
      name,
      InstallExtOpt {
        schema: Some(pext.schema.as_str()),
        version: Some(pext.version.as_str()),
        if_not_exists: true,
        cascade,
      },
      &pext,
    )
    .await?;
    return Ok(());
  }
  // Autocommit has no session plugin log, so the whole native install runs
  // against a statement-scoped log that is rolled back as one unit.
  let statement_txn = plugin_txn.is_none().then(|| {
    Rc::new(RefCell::new(PluginTxnState::new(PluginScope::new(
      auth.tenant_id,
      auth.db_id,
    ))))
  });
  let plugin_txn = plugin_txn.or(statement_txn.as_ref());
  let result: PgResult<()> = async {
    let prepared = engine
      .plugin_host
      .prepare_control_install(name, schema, None, cascade)?;
    let pext = PersistedExtension {
      name: prepared.name.clone(),
      schema: prepared.schema.clone(),
      version: prepared.version.clone(),
      relocatable: prepared.relocatable,
      comment: prepared.comment.clone(),
      from_native_abi: true,
    };
    // Run the install script before writing the catalog row so a failing native
    // extension never shows up as installed in `SYS_META_EXT`.
    let scope = PluginScope::new(auth.tenant_id, auth.db_id);
    let needs_script = !engine.plugin_reg.borrow().is_installed_in(scope, name);
    if needs_script {
      run_extension_script_li(
        PluginDdl {
          engine,
          auth,
          txn: plugin_txn,
          budget,
        },
        txn,
        catalog,
        bridge,
        &prepared.stmt_li,
      )
      .await?;
    }
    // Register script types before persisting so every later failure can undo
    // them through the transaction delta or the local fallback delta.
    let (type_name_li, mut local_delta) = if needs_script {
      register_script_type_li(engine, scope, plugin_txn, &prepared.stmt_li)
    } else {
      (Vec::new(), PluginDelta::new(scope))
    };
    if let Err(err) = persist_extension_record(engine, auth, &pext, plugin_txn, budget).await {
      if plugin_txn.is_none() {
        let undo_li = local_delta.take_all();
        engine
          .plugin_reg
          .borrow_mut()
          .apply_undo_li_in(scope, undo_li);
      }
      return Err(err);
    }
    if needs_script {
      let ext = InstalledExtension {
        oid: 0,
        name: prepared.name,
        schema: prepared.schema,
        version: prepared.version,
        relocatable: prepared.relocatable,
        comment: prepared.comment,
        from_native_abi: true,
        func_name_li: Vec::new(),
        func_sig_li: Vec::new(),
        type_name_li,
        op_def_li: Vec::new(),
        guc_name_li: Vec::new(),
        index_am_li: Vec::new(),
        require_li: Vec::new(),
      };
      if let Err(err) = record_installed_scope(engine, auth, ext, plugin_txn) {
        if plugin_txn.is_none() {
          let undo_li = local_delta.take_all();
          engine
            .plugin_reg
            .borrow_mut()
            .apply_undo_li_in(scope, undo_li);
          if let Some((schema_id, object_id)) =
            engine
              .plugin_host
              .ext_meta_of(auth.tenant_id, auth.db_id, name)
          {
            let _ = catalog_store::delete_ext_row(
              &engine.catalog,
              auth.tenant_id,
              auth.db_id,
              schema_id,
              object_id,
              budget,
            )
            .await;
            let _ = engine
              .plugin_host
              .take_ext_meta(auth.tenant_id, auth.db_id, name);
            let _ = engine
              .plugin_host
              .take_ext_record(auth.tenant_id, auth.db_id, name);
          }
        }
        return Err(err);
      }
    }
    Ok(())
  }
  .await;
  if result.is_err()
    && let Some(state_rc) = &statement_txn
  {
    rollback_statement_plugin_txn(engine, state_rc, budget).await;
  }
  result
}

#[cfg(feature = "pg_abi")]
pub(super) async fn run_extension_script_li<B: KvClient>(
  plugin: PluginDdl<'_, B>,
  txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  catalog: &EmbedCatalog,
  bridge: Option<&BridgeCtx<'_, B>>,
  stmt_li: &[String],
) -> PgResult<()> {
  for stmt in stmt_li {
    let trimmed = stmt.trim();
    if trimmed.is_empty() {
      continue;
    }
    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("COMMENT ") || upper.starts_with("SET ") || upper.starts_with("GRANT ") {
      continue;
    }
    // Extension scripts run inside the creating statement's transaction, so
    // they keep the in-transaction index build path.
    let _ = Box::pin(try_exec_ddl(
      plugin,
      txn.clone(),
      catalog,
      bridge,
      trimmed,
      true,
    ))
    .await?;
  }
  Ok(())
}

pub(super) struct ExtAlterReq<'a, B: KvClient> {
  pub(super) engine: &'a EngineCtx<B>,
  pub(super) auth: &'a SessionIdentity,
  pub(super) txn: Option<Rc<Mutex<SqlTxn<B>>>>,
  pub(super) catalog: &'a EmbedCatalog,
  pub(super) bridge: Option<&'a BridgeCtx<'a, B>>,
  pub(super) arena: &'a AstArena<'a>,
  pub(super) def: &'a AlterExtensionDef,
  pub(super) sql: &'a str,
  pub(super) plugin_txn: Option<&'a Rc<RefCell<PluginTxnState>>>,
  pub(super) budget: TimeoutBudget,
}

/// Resolves the installation record owned by this database.
///
/// `SYS_META_EXT` is shared by every node, so a database that never created the
/// extension locally still observes it through a live catalog scan. The found
/// row is cached in `plugin_host` so the later persist step moves the existing
/// object instead of allocating a second one.
pub(super) async fn db_extension_record<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  name: &str,
  budget: TimeoutBudget,
) -> PgResult<Option<PersistedExtension>> {
  if let Some(record) = engine
    .plugin_host
    .ext_record_of(auth.tenant_id, auth.db_id, name)
  {
    return Ok(Some(record));
  }
  let live_li =
    catalog_store::live_extension_record_db_li(&engine.catalog, auth.tenant_id, auth.db_id, budget)
      .await
      .map_err(store_diag)?;
  for (schema_id, object_id, record) in live_li {
    if record.name.eq_ignore_ascii_case(name) {
      engine.plugin_host.record_ext_meta(
        auth.tenant_id,
        auth.db_id,
        &record.name,
        schema_id,
        object_id,
      );
      engine
        .plugin_host
        .record_ext_record(auth.tenant_id, auth.db_id, &record);
      return Ok(Some(record));
    }
  }
  Ok(None)
}

pub(super) fn extension_missing(name: &str) -> PgDiag {
  PgDiag::new(
    SQLSTATE_UNDEFINED_OBJECT,
    format!("extension \"{name}\" does not exist"),
  )
}

pub(super) async fn exec_alter_extension<B: KvClient>(args: ExtAlterReq<'_, B>) -> PgResult<()> {
  let ExtAlterReq {
    engine,
    auth,
    txn,
    catalog,
    bridge,
    arena,
    def,
    sql,
    plugin_txn,
    budget,
  } = args;
  let name = node_list_name(arena, def.name)?;
  match &def.action {
    AlterExtensionAction::SetSchema(schema_list) => {
      let new_schema = node_list_name(arena, *schema_list)?;
      // Validate the target schema before mutating either storage or memory.
      let _ = schema_id_for_name(engine, auth, &new_schema)?;
      let existing = db_extension_record(engine, auth, &name, budget)
        .await?
        .ok_or_else(|| extension_missing(&name))?;
      let pext = PersistedExtension {
        name: existing.name,
        schema: new_schema.clone(),
        version: existing.version,
        relocatable: existing.relocatable,
        comment: existing.comment,
        from_native_abi: existing.from_native_abi,
      };
      persist_extension_record(engine, auth, &pext, plugin_txn, budget).await?;
      if engine
        .plugin_reg
        .borrow()
        .is_installed_in(PluginScope::new(auth.tenant_id, auth.db_id), &name)
      {
        record_extension_snapshot(
          engine,
          PluginScope::new(auth.tenant_id, auth.db_id),
          plugin_txn,
          &name,
        );
        engine
          .plugin_reg
          .borrow_mut()
          .rename_extension_schema_in(
            PluginScope::new(auth.tenant_id, auth.db_id),
            &name,
            &new_schema,
          )
          .map_err(|err| *err)?;
      }
    }
    AlterExtensionAction::Update(ver_expr) => {
      let target_ver = expr_unquoted_text(arena, *ver_expr, sql);
      let existing = db_extension_record(engine, auth, &name, budget)
        .await?
        .ok_or_else(|| extension_missing(&name))?;
      #[cfg(feature = "pg_abi")]
      if existing.from_native_abi {
        let (dest, stmt_li) = engine.plugin_host.prepare_control_update(
          &name,
          &existing.version,
          target_ver.as_deref(),
          &existing.schema,
        )?;
        run_extension_script_li(
          PluginDdl {
            engine,
            auth,
            txn: plugin_txn,
            budget,
          },
          txn,
          catalog,
          bridge,
          &stmt_li,
        )
        .await?;
        let pext = PersistedExtension {
          name: existing.name.clone(),
          schema: existing.schema.clone(),
          version: dest.clone(),
          relocatable: existing.relocatable,
          comment: existing.comment.clone(),
          from_native_abi: existing.from_native_abi,
        };
        persist_extension_record(engine, auth, &pext, plugin_txn, budget).await?;
        if engine
          .plugin_reg
          .borrow()
          .is_installed_in(PluginScope::new(auth.tenant_id, auth.db_id), &name)
        {
          record_extension_snapshot(
            engine,
            PluginScope::new(auth.tenant_id, auth.db_id),
            plugin_txn,
            &name,
          );
          engine
            .plugin_reg
            .borrow_mut()
            .update_extension_version_in(PluginScope::new(auth.tenant_id, auth.db_id), &name, &dest)
            .map_err(|err| *err)?;
        }
        return Ok(());
      }
      #[cfg(not(feature = "pg_abi"))]
      let _ = (txn, catalog, bridge);
      if let Some(dest) = target_ver {
        let pext = PersistedExtension {
          name: existing.name.clone(),
          schema: existing.schema.clone(),
          version: dest.clone(),
          relocatable: existing.relocatable,
          comment: existing.comment.clone(),
          from_native_abi: existing.from_native_abi,
        };
        persist_extension_record(engine, auth, &pext, plugin_txn, budget).await?;
        if engine
          .plugin_reg
          .borrow()
          .is_installed_in(PluginScope::new(auth.tenant_id, auth.db_id), &name)
        {
          record_extension_snapshot(
            engine,
            PluginScope::new(auth.tenant_id, auth.db_id),
            plugin_txn,
            &name,
          );
          engine
            .plugin_reg
            .borrow_mut()
            .update_extension_version_in(PluginScope::new(auth.tenant_id, auth.db_id), &name, &dest)
            .map_err(|err| *err)?;
        }
      }
    }
    AlterExtensionAction::Generic => {}
  }
  Ok(())
}
