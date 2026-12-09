//! System-view and plugin hosts built from session state.

use anydb_plpgsql::Error;
use anydb_sysview::GucWrite;

use super::{prelude::*, *};

pub(crate) fn plan_uses_ext(plan: &PlanRef<'_>) -> bool {
  plan
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::TableFunc(tf) if tf.func == TableFunc::ExtSrf))
    || plan
      .expr
      .node_li()
      .iter()
      .any(|node| matches!(node, ExprNode::FuncCall { id, .. } if *id == FuncId::ExtFunc))
}

pub(crate) fn plan_needs_sys_host(plan: &PlanRef<'_>) -> bool {
  plan.node_li.iter().any(|node| {
    matches!(
      node,
      PlanNode::SysViewScan(_)
        | PlanNode::TableFunc(TableFuncNode {
          func: TableFunc::ExtSrf,
          ..
        })
    )
  }) || plan.expr.node_li().iter().any(|node| {
    matches!(node, ExprNode::FuncCall { id, .. } if id.is_sys_func())
      || matches!(
        node,
        ExprNode::Cast {
          to: SqlType::Regclass,
          ..
        }
      )
  })
}

pub(super) fn schema_oid_by_name(catalog: &EmbedCatalog, name: &str) -> u32 {
  if name.eq_ignore_ascii_case("pg_catalog") {
    return 11;
  }
  if name.eq_ignore_ascii_case("information_schema") {
    return 13_207;
  }
  catalog
    .schema_li
    .iter()
    .find(|s| s.name.as_str().eq_ignore_ascii_case(name))
    .map_or(2_200, |s| schema_pg_oid(s.schema_id))
}

pub(super) fn pl_return_oid(src: &str, ret: RetKind) -> u32 {
  match ret {
    RetKind::Void => OidMap::oid(SqlType::Void).0,
    RetKind::Trigger => 2_279,
    RetKind::Record | RetKind::Table => 2_249,
    RetKind::Scalar | RetKind::SetOfScalar => {
      if let Ok(parsed) = parse_pg(src)
        && let Some(&stmt_id) = parsed.stmt_li.first()
        && let Stmt::Create(create) = parsed.stmt(stmt_id)
        && let CreateObject::Function(def) = &create.object
        && let Some(ret_id) = def.return_type
        && let Node::Type(tn) = parsed.arena.node(ret_id)
      {
        let base = tn
          .builtin
          .unwrap_or_else(|| resolve_type_and_elem(tn.span.slice(src)).0);
        let elem = (tn.array_dim > 0).then_some(base);
        let ty = if tn.array_dim > 0 {
          SqlType::AnyArray
        } else {
          base
        };
        return type_pg_oid(ty, elem);
      }
      OidMap::oid(SqlType::Text).0
    }
  }
}

pub(super) fn build_snapshot_source(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
) -> SnapshotSource {
  let dir = engine.dir.borrow();
  let source = SnapshotSource::new(
    auth.tenant_id,
    catalog.db_li.clone(),
    catalog.schema_li.clone(),
    catalog.table_li.clone(),
    catalog.view_li.clone(),
    catalog.sequence_li.clone(),
  );
  let role_member_li: Vec<(String, String)> = catalog
    .role_member_li
    .iter()
    .map(|(grant, member)| (grant.to_string(), member.to_string()))
    .collect();
  let mut source = source.with_role_member_li(role_member_li);
  for view in dir.view_li(auth.tenant_id, auth.db_id) {
    source = source.with_view_definition(view.meta.view_id, view.query_sql.clone());
  }
  let (ext_meta_li, avail_meta_li, ext_func_li, ext_installed_li) = {
    let reg = engine.plugin_reg.borrow();
    let installed_li = engine
      .plugin_host
      .installed_extension_li(&reg, auth.tenant_id, auth.db_id);
    let owner_oid = u32::try_from(auth.role_id.get()).unwrap_or(10);
    let ext_meta_li: Vec<ExtensionMeta> = installed_li
      .iter()
      .map(|ext| {
        let schema_oid = schema_oid_by_name(catalog, &ext.schema);
        ExtensionMeta {
          oid: ext.oid,
          name: ext.name.clone(),
          owner: owner_oid,
          schema_oid,
          relocatable: ext.relocatable,
          version: ext.version.clone(),
        }
      })
      .collect();
    let avail_meta_li: Vec<AvailableExtensionMeta> = engine
      .plugin_host
      .available_extension_li(&reg)
      .into_iter()
      .map(|ext| AvailableExtensionMeta {
        name: ext.name,
        default_version: ext.default_version,
        installed_version: ext.installed_version,
        comment: ext.comment,
      })
      .collect();
    let ext_func_li = reg.all_func_li();
    (ext_meta_li, avail_meta_li, ext_func_li, installed_li)
  };
  let mut routine_li: Vec<RoutineMeta> = Vec::new();
  for routine in engine.tier2.sql_function_li(auth.tenant_id, auth.db_id) {
    let sig_text = routine.sig_text();
    let namespace_oid = schema_oid_by_name(catalog, &routine.schema);
    let arg_ty_li = routine.pg_arg_oid_li();
    let rettype = routine.pg_ret_oid();
    routine_li.push(RoutineMeta {
      oid: seed_oid(&format!("routine.sql.{sig_text}")),
      name: routine.name,
      namespace_oid,
      arg_ty_li,
      arg_name_li: routine.arg_name_li,
      rettype,
      kind: 'f',
      retset: routine.returns_set,
      volatile: routine.volatile,
      strict: routine.strict,
      lang: 14,
      src: routine.body,
    });
  }
  for (sig, func) in engine
    .tier2
    .pl_function_entry_li(auth.tenant_id, auth.db_id)
  {
    let namespace_oid = schema_oid_by_name(catalog, &sig.schema);
    let arg_ty_li = sig
      .arg_ty_li
      .iter()
      .map(|(ty, elem)| type_pg_oid(*ty, *elem))
      .collect();
    let arg_name_li = func
      .param_li
      .iter()
      .filter(|p| p.mode.is_input())
      .map(|p| p.name.clone().unwrap_or_default())
      .collect();
    let volatile = match func.volatility {
      Volatility::Immutable => 'i',
      Volatility::Stable => 's',
      Volatility::Volatile => 'v',
    };
    let kind = if matches!(func.kind, FunctionKind::Procedure) {
      'p'
    } else {
      'f'
    };
    let retset = matches!(func.ret, RetKind::SetOfScalar | RetKind::Table);
    let rettype = pl_return_oid(&func.source, func.ret);
    routine_li.push(RoutineMeta {
      oid: seed_oid(&format!("routine.pl.{}", sig.sig_text())),
      name: sig.name,
      namespace_oid,
      arg_ty_li,
      arg_name_li,
      rettype,
      kind,
      retset,
      volatile,
      strict: func.strict,
      lang: 9_020,
      src: func.body_src,
    });
  }
  for func in ext_func_li {
    let schema_name = ext_installed_li
      .iter()
      .find(|ext| ext.func_name_li.iter().any(|f| f == &func.name))
      .map_or("public", |ext| ext.schema.as_str());
    let namespace_oid = schema_oid_by_name(catalog, schema_name);
    let arg_ty_li: Vec<u32> = func.arg_ty_li.iter().map(|t| OidMap::oid(*t).0).collect();
    let volatile = match func.volatility {
      PluginVolatility::Immutable => 'i',
      PluginVolatility::Stable => 's',
      PluginVolatility::Volatile => 'v',
    };
    let mut sig_tag = format!("routine.ext.{}.{}(", schema_name, func.name);
    for (idx, oid) in arg_ty_li.iter().enumerate() {
      if idx != 0 {
        sig_tag.push(',');
      }
      sig_tag.push_str(&oid.to_string());
    }
    sig_tag.push(')');
    routine_li.push(RoutineMeta {
      oid: seed_oid(&sig_tag),
      name: func.name.to_string(),
      namespace_oid,
      arg_ty_li,
      arg_name_li: Vec::new(),
      rettype: OidMap::oid(func.ret_ty).0,
      kind: 'f',
      retset: func.returns_set(),
      volatile,
      strict: func.strict,
      lang: 13,
      src: func.name.to_string(),
    });
  }
  // `pg_inherits` rows are the partition-tree edges the directory knows about.
  let mut inherit_li: Vec<(u32, u32, i32, bool)> = Vec::new();
  for table in &catalog.table_li {
    for (slot, route) in engine
      .tier2
      .partition_child_li(auth.tenant_id, auth.db_id, table.meta.name.as_str())
      .iter()
      .enumerate()
    {
      let child = catalog
        .table_li
        .iter()
        .find(|candidate| candidate.meta.table_id.get() == route.table_id);
      if let Some(child) = child {
        inherit_li.push((
          child.meta.pg_oid,
          table.meta.pg_oid,
          i32::try_from(slot + 1).unwrap_or(i32::MAX),
          false,
        ));
      }
    }
  }
  source
    .with_enum_li(catalog.enum_li.clone())
    .with_inherit_li_for(auth.db_id, inherit_li)
    .with_role_li(catalog.role_li.clone())
    .with_trigger_li(catalog.trigger_li.clone())
    .with_publication_li(catalog.publication_li.clone())
    .with_subscription_li(catalog.subscription_li.clone())
    .with_replication_slot_li(catalog.replication_slot_li.clone())
    .with_extension_li(ext_meta_li)
    .with_available_extension_li(avail_meta_li)
    .with_routine_li(routine_li)
    .with_activity_li(engine.cluster_activity_li(auth.tenant_id, auth.db_id))
    .with_replication_li(engine.cluster_replication_li())
    .with_signal_li(Rc::clone(&engine.signal_li))
}

/// Advisory session identity matching the synchronous builtin facade.
pub(super) fn advisory_session_of(backend_pid: i32) -> u64 {
  u64::try_from(backend_pid.max(1)).unwrap_or(0)
}

pub(super) fn build_plugin_reg_for_query(
  engine: &EngineCtx,
  tenant_id: TenantId,
  db_id: DatabaseId,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
  guc: &HashMap<String, String>,
) -> Rc<RefCell<PluginRegistry>> {
  let scope = PluginScope::new(tenant_id, db_id);
  let sql_li = engine.tier2.sql_function_li(tenant_id, db_id);
  // Always hand the query an isolated view: `set_limit` and `SetConfigOption`
  // mutate the registry of the call context, and a clone of the shared core
  // registry would let one session's GUC escape into sibling sessions.
  let mut merged = engine.plugin_reg.borrow().scoped_view(scope);
  for routine in sql_li {
    merged.register_func(build_sql_udf_plugin_def(&routine, pl_host_cell.clone()));
  }
  // Overlay this session's GUC values on the per-query copy. Plugins resolve
  // GUCs through the registry, so a per-query copy keeps one tenant's values
  // from escaping into the core-shared registry.
  for (key, value) in guc {
    merged.set_guc(key, value.clone());
  }
  Rc::new(RefCell::new(merged))
}

pub(super) fn build_sql_udf_plugin_def(
  routine: &SqlRoutine,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
) -> PluginFuncDef {
  let vol = match routine.volatile {
    'i' => PluginVolatility::Immutable,
    's' => PluginVolatility::Stable,
    _ => PluginVolatility::Volatile,
  };
  let body = routine.exec_body.clone();
  let runtime_key = routine.runtime_key();
  if routine.returns_set {
    let cell = pl_host_cell;
    PluginFuncDef::set_returning(
      runtime_key,
      routine.arg_ty_li.clone(),
      routine.ret_ty,
      Rc::new(move |arg_li, ctx| {
        let row_li = run_sql_udf_body(&body, arg_li, cell.as_ref(), ctx)?;
        Ok(row_li)
      }),
    )
    .with_out_col_li(routine.out_col_li.clone())
    .with_strict(routine.strict)
    .with_volatility(vol)
  } else {
    let cell = pl_host_cell;
    PluginFuncDef::scalar(
      runtime_key,
      routine.arg_ty_li.clone(),
      routine.ret_ty,
      Rc::new(move |arg_li, ctx| {
        let mut row_li = run_sql_udf_body(&body, arg_li, cell.as_ref(), ctx)?;
        Ok(
          row_li
            .drain(..)
            .next()
            .and_then(|mut col_li| col_li.drain(..).next())
            .unwrap_or(OwnedDatum::Null),
        )
      }),
    )
    .with_strict(routine.strict)
    .with_volatility(vol)
  }
}

/// Runs one `LANGUAGE sql` body against a plugin host.
///
/// The host is generic so the function body stays monomorphic; the plugin SPI
/// handler type fixes the caller side as a trait object, which is the only
/// dynamic dispatch on this path.
pub(super) fn run_sql_udf_body<H: PluginHost + ?Sized>(
  body: &str,
  arg_li: &[OwnedDatum],
  pl_host_cell: Option<&Rc<RefCell<PlSessionHost>>>,
  ctx: &mut H,
) -> PluginResult<Vec<Vec<OwnedDatum>>> {
  if let Some(cell) = pl_host_cell {
    let mut host = cell.borrow_mut();
    host.push_sp().map_err(|err| pl_err_to_plugin(&err))?;
    let mut last_row_li = Vec::new();
    for stmt in util::split_sql_stmt_li(body) {
      let trimmed = stmt.trim();
      if trimmed.is_empty() {
        continue;
      }
      match host.execute_sql(trimmed, arg_li) {
        Ok(outcome) => last_row_li = outcome.row_li,
        Err(err) => {
          let _ = host.rollback_sp();
          return Err(pl_err_to_plugin(&err));
        }
      }
    }
    host.release_sp().map_err(|err| pl_err_to_plugin(&err))?;
    return Ok(last_row_li);
  }
  let mut last_row_li = Vec::new();
  for stmt in util::split_sql_stmt_li(body) {
    let trimmed = stmt.trim();
    if trimmed.is_empty() {
      continue;
    }
    let res = ctx.exec_sql(trimmed, false, 0)?;
    last_row_li = res.row_li.into_iter().map(|r| r.value_li).collect();
  }
  Ok(last_row_li)
}

fn pl_err_to_plugin(err: &anydb_plpgsql::Error) -> PluginErr {
  if matches!(err, Error::SequenceRefill) {
    return plugin_err("XXS01", "sequence refill required");
  }
  plugin_err(static_sqlstate(&err.sqlstate()), err.to_string())
}

pub(super) fn static_sqlstate(code: &str) -> &'static str {
  match code {
    "42501" => "42501",
    "428C9" => "428C9",
    "XXA01" => "XXA01",
    "54001" => "54001",
    "42883" => "42883",
    "42601" => "42601",
    "42P01" => "42P01",
    "22012" => "22012",
    "22000" => "22000",
    "22023" => "22023",
    "23502" => "23502",
    "23503" => "23503",
    "23505" => "23505",
    "23514" => "23514",
    "42804" => "42804",
    "55P03" => "55P03",
    "0A000" => "0A000",
    "21000" => "21000",
    "P0001" => "P0001",
    _ => "XX000",
  }
}

/// Builds a system function host from explicit session inputs, without a `BridgeCtx`.
///
/// PL/pgSQL, trigger and check evaluation call this so `current_database()`,
/// `pg_backend_pid()` and other session functions work without a live
/// transaction bridge.
pub(crate) fn build_sys_host_for_part(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
  guc: &HashMap<String, String>,
  backend_pid: i32,
  budget: TimeoutBudget,
) -> Rc<PgHost> {
  let source = build_snapshot_source(engine, auth, catalog);
  let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
    auth.tenant_id,
    auth.db_id,
    auth.role_id,
    auth.db_name.as_str(),
    auth.tenant_name.as_str(),
    auth.role_name.as_str(),
  )
  .with_scope(auth.scope)
  .with_superuser(auth.is_superuser);
  let mut sys_ctx = SysContext::new(sys_auth, now_sec(), backend_pid);
  for (key, value) in guc {
    if let Some(entry) = sys_ctx
      .setting_li
      .iter_mut()
      .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
    {
      entry.1 = value.clone();
    } else {
      sys_ctx.setting_li.push((key.clone(), value.clone()));
    }
  }
  let sys_ctx = sys_ctx
    .with_usage(UsageSnapshot::default())
    .with_advisory_remote(engine.advisory_remote(
      auth.tenant_id,
      auth.db_id,
      advisory_session_of(backend_pid),
      budget,
    ))
    .with_sequence(Rc::clone(&engine.sequence))
    .with_sequence_refill(engine.sequence_refill_hook(budget));
  let host_guc = Rc::clone(&engine.plugin_host);
  let guc_cb: PluginGucSyncFn = Rc::new(move |name, value| {
    host_guc.sync_guc_to_abi(name, value);
  });
  let plugin_reg = build_plugin_reg_for_query(engine, auth.tenant_id, auth.db_id, None, guc);
  let host = SysEvalHost::new(PgSysViewProvider::new(sys_ctx, source))
    .with_plugin_reg(plugin_reg)
    .with_guc_cb(guc_cb);
  Rc::new(host)
}

pub(super) fn build_sys_host_with_pl(
  ctx: &BridgeCtx<'_>,
  spi_cb: Option<SpiExecFn>,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
) -> Option<Rc<PgHost>> {
  let catalog = ctx.catalog?;
  let source = build_snapshot_source(ctx.engine, ctx.auth, catalog);
  let host_guc = Rc::clone(&ctx.engine.plugin_host);
  let staged_guc = Rc::clone(&ctx.guc_update_li);
  let guc_cb: PluginGucSyncFn = Rc::new(move |name, value| {
    // Never write the core-shared registry: stage the assignment so the
    // owning session can apply it to its private GUC map after the statement.
    staged_guc.borrow_mut().push(GucWrite {
      key: name.to_ascii_lowercase(),
      value: Some(value.to_owned()),
      is_local: false,
    });
    host_guc.sync_guc_to_abi(name, value);
  });
  let plugin_reg = build_plugin_reg_for_query(
    ctx.engine,
    ctx.auth.tenant_id,
    ctx.auth.db_id,
    pl_host_cell,
    ctx.guc,
  );
  let sys_ctx = ctx
    .sys_context(now_sec())
    .with_listening_channel_li(ctx.listening_channel_li.clone());
  let mut host = SysEvalHost::new(PgSysViewProvider::new(sys_ctx, source))
    .with_plugin_reg(plugin_reg)
    .with_guc_cb(guc_cb)
    .with_effect(Rc::clone(&ctx.effect));
  if let Some(cb) = spi_cb {
    host = host.with_spi_cb(cb);
  }
  Some(Rc::new(host))
}

pub(super) fn build_sys_host_if_needed_with_pl(
  ctx: &BridgeCtx<'_>,
  plan: &PlanRef<'_>,
  spi_cb: Option<SpiExecFn>,
  pl_host_cell: Option<Rc<RefCell<PlSessionHost>>>,
) -> Option<Rc<PgHost>> {
  plan_needs_sys_host(plan)
    .then(|| build_sys_host_with_pl(ctx, spi_cb, pl_host_cell))
    .flatten()
}
