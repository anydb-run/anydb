//! Trigger creation DDL.

use anydb_base::DatabaseId;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{DEFAULT_MAX_DEPTH, HARD_MAX_DEPTH};
use anydb_spi_type::{TenantId, validate_fn_module_path};

use super::{
  super::{
    acl_check::caller_effective_role_id_li,
    context::{DdlCtx, node_list_part_li},
    database_role::require_table_owner,
    parse_util::{node_list_name, node_name},
    prelude::*,
  },
  TriggerTargetRel, resolve_trigger_relation,
};
use crate::{
  engine::{ObjAclKind, PRIV_TRIGGER, PUBLIC_ROLE_ID},
  sql::exec_bridge::check_schema_usage_priv,
  tier2::check_execute,
};

const _: () = assert!(DEFAULT_MAX_DEPTH == 4 && HARD_MAX_DEPTH == 8);

const RESERVED_INVOKE_ROOT_PREFIX_LI: &[&str] = &[
  "sys", "system", "root", "admin", "platform", "anydb", "worker", "workers", "tenant", "tenants",
  "org", "orgs",
];

fn parse_tenant_prefixed_id(seg: &str) -> Option<u64> {
  let lower = seg.to_ascii_lowercase();
  for prefix in [
    "t_", "t-", "tenant_", "tenant-", "org_", "org-", "worker_", "worker-",
  ] {
    if let Some(rest) = lower.strip_prefix(prefix)
      && !rest.is_empty()
      && rest.bytes().all(|b| b.is_ascii_digit())
    {
      return rest.parse::<u64>().ok();
    }
  }
  None
}

fn is_cross_tenant_or_reserved_prefix(tenant_id: TenantId, rel: &str) -> bool {
  let mut segs = rel.split('/');
  let worker = segs.next().unwrap_or("");
  let second = segs.next();
  if RESERVED_INVOKE_ROOT_PREFIX_LI
    .iter()
    .any(|reserved| worker.eq_ignore_ascii_case(reserved))
  {
    return true;
  }
  if worker.bytes().all(|b| b.is_ascii_digit()) {
    return true;
  }
  if worker.eq_ignore_ascii_case("t")
    && second.is_some_and(|seg| !seg.is_empty() && seg.bytes().all(|b| b.is_ascii_digit()))
  {
    return true;
  }
  if let Some(target_tid) = parse_tenant_prefixed_id(worker)
    && target_tid != tenant_id.get()
  {
    return true;
  }
  false
}

/// Validates that `anydb.invoke('/<worker>/<sub_path>')` uses a canonical path
/// and locks non-root tenants inside their own worker namespace.
fn validate_invoke_target_namespace(auth: &SessionIdentity, invoke_path: &str) -> PgResult<()> {
  let Some(rel) = invoke_path.strip_prefix('/') else {
    return Err(pg_error(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "anydb.invoke() path must start with '/'",
    ));
  };
  if rel.is_empty() || rel.split('/').any(str::is_empty) {
    return Err(pg_error(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "anydb.invoke() path must not contain empty segments",
    ));
  }
  if validate_fn_module_path(rel).is_err()
    || rel
      .bytes()
      .any(|b| matches!(b, b':' | b'?' | b'#' | b'@' | b'%') || b.is_ascii_whitespace())
  {
    return Err(pg_error(
      SQLSTATE_INVALID_OBJECT_DEFINITION,
      "anydb.invoke() path contains illegal characters",
    ));
  }
  let is_root_scope = auth.tenant_id.is_root() || auth.is_system;
  if !is_root_scope && is_cross_tenant_or_reserved_prefix(auth.tenant_id, rel) {
    return Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!(
        "cross-tenant or reserved anydb.invoke() target_path '{invoke_path}' is forbidden for non-root tenant"
      ),
    ));
  }
  Ok(())
}

fn require_trigger_acl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  role_li: &[RoleId],
  target: &TriggerTargetRel,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    temp_owner,
    ..
  } = *ctx;
  if auth.is_superuser || auth.is_system {
    return Ok(());
  }
  check_schema_usage_priv(engine, auth, None, target.schema_id, role_li, temp_owner)?;
  if target.owner != PUBLIC_ROLE_ID && role_li.contains(&target.owner) {
    return Ok(());
  }
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let acl = engine.catalog.acl.borrow();
  for &role in role_li {
    let bits = match target.view_id {
      Some(view_id) => acl.obj_priv_bits(org_id, db_id, ObjAclKind::View, u64::from(view_id), role),
      None => acl.table_priv_bits(org_id, db_id, TableId::new(target.rel_id), role),
    };
    if bits & PRIV_TRIGGER != 0 {
      return Ok(());
    }
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for table {}", target.name),
  ))
}

pub(crate) async fn exec_create_trigger<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &DdlCtx<'_, '_, B, P>,
  def: &TriggerDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner,
  } = *ctx;
  let name = node_list_name(arena, def.name)?;
  let table_parts = node_list_part_li(arena, def.table);
  let mut role_li = caller_effective_role_id_li(engine, auth, budget).await?;
  role_li.push(PUBLIC_ROLE_ID);
  let schema_usage = |name: &str| {
    let dir = engine.catalog.dir.borrow();
    let schema = dir
      .schema(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        name,
      )
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_SCHEMA,
          format!("schema \"{name}\" does not exist"),
        )
      })?;
    if auth.is_superuser || auth.is_system {
      return Ok(());
    }
    check_schema_usage_priv(engine, auth, None, schema.schema_id, &role_li, temp_owner)
  };
  // Unqualified lookup skips schemas the caller cannot use.
  let search_li: Vec<String> = search_li
    .iter()
    .map(|entry| {
      if entry == "$user" {
        auth.principal_name.as_ref()
      } else {
        entry.as_str()
      }
    })
    .filter(|name| schema_usage(name).is_ok())
    .map(str::to_owned)
    .collect();
  let target = resolve_trigger_relation(engine, auth, &table_parts, &search_li)?;
  if target.is_materialized {
    return Err(pg_error(
      SQLSTATE_WRONG_OBJECT_TYPE,
      format!("\"{}\" is a materialized view", target.name),
    ));
  }
  require_trigger_acl(ctx, &role_li, &target)?;

  let timing = match def.timing {
    Some(ParserTriggerTiming::Before) => TriggerTiming::Before,
    Some(ParserTriggerTiming::After) => TriggerTiming::After,
    Some(ParserTriggerTiming::InsteadOf) => TriggerTiming::InsteadOf,
    None => {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "trigger timing (BEFORE, AFTER, or INSTEAD OF) is required",
      ));
    }
  };
  let level = if def.for_each_row {
    TriggerLevel::Row
  } else {
    TriggerLevel::Statement
  };

  let mut raw_event_li = Vec::new();
  for id in arena.list_slice(def.event_li) {
    let event = match node_name(arena, *id)
      .as_deref()
      .map(str::to_ascii_uppercase)
      .as_deref()
    {
      Some("INSERT") => TriggerEvent::Insert,
      Some("UPDATE") => TriggerEvent::Update,
      Some("DELETE") => TriggerEvent::Delete,
      Some("TRUNCATE") => TriggerEvent::Truncate,
      _ => continue,
    };
    if raw_event_li.contains(&event) {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        format!("duplicate {} trigger event", event.keyword()),
      ));
    }
    raw_event_li.push(event);
  }
  let event_set = trigger_event_set(&raw_event_li);
  if event_set.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "trigger must specify at least one event",
    ));
  }

  // Validate target relation kind against timing, level, and events.
  if target.view_id.is_some() {
    if timing != TriggerTiming::InsteadOf && level == TriggerLevel::Row {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!(
          "\"{}\"{}",
          target.name, " is a view; views cannot have row-level BEFORE or AFTER triggers"
        ),
      ));
    }
    if event_set.has(TriggerEvent::Truncate) {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!(
          "\"{}\" is a view; views cannot have TRUNCATE triggers",
          target.name
        ),
      ));
    }
    if def.is_constraint {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!(
          "\"{}\" is a view; views cannot have constraint triggers",
          target.name
        ),
      ));
    }
  } else if timing == TriggerTiming::InsteadOf {
    return Err(pg_error(
      SQLSTATE_WRONG_OBJECT_TYPE,
      format!(
        "\"{}\"{}",
        target.name, " is a table; tables cannot have INSTEAD OF triggers"
      ),
    ));
  }

  // Validate CONSTRAINT TRIGGER attributes.
  if def.is_constraint {
    if def.or_replace {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "CREATE OR REPLACE CONSTRAINT TRIGGER is not supported",
      ));
    }
    if timing != TriggerTiming::After || level != TriggerLevel::Row {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "CONSTRAINT triggers can only be AFTER triggers FOR EACH ROW",
      ));
    }
    if def.initially_deferred == Some(true) && def.deferrable != Some(true) {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "constraint declared INITIALLY DEFERRED must be DEFERRABLE",
      ));
    }
  } else if def.from_table.is_some() || def.deferrable.is_some() || def.initially_deferred.is_some()
  {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "FROM, DEFERRABLE, and INITIALLY clauses require CONSTRAINT TRIGGER",
    ));
  }

  let deferrable = def.deferrable.unwrap_or(false);
  let initially_deferred = def.initially_deferred.unwrap_or(false);
  let constr_rel_id = if let Some(from_list) = def.from_table {
    let from_parts = node_list_part_li(arena, from_list);
    let from = resolve_trigger_relation(engine, auth, &from_parts, &search_li)?;
    if from.view_id.is_some() {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!("\"{}\" is not a table", from.name),
      ));
    }
    require_trigger_acl(ctx, &role_li, &from)?;
    Some(TableId::new(from.rel_id))
  } else {
    None
  };

  // Validate UPDATE OF column list and resolve to ColId.
  let mut update_col_li = Vec::new();
  if !def.update_col_li.is_empty() {
    if !event_set.has(TriggerEvent::Update) {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "UPDATE OF column list requires UPDATE trigger event",
      ));
    }
    if timing == TriggerTiming::InsteadOf {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "INSTEAD OF triggers cannot have column lists",
      ));
    }
    for &col_id_node in arena.list_slice(def.update_col_li) {
      let Some(col_name) = node_name(arena, col_id_node) else {
        continue;
      };
      let Some(col_id) = target
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.as_str() == col_name.as_str())
        .map(|col| col.col_id)
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_COLUMN,
          format!(
            "column \"{col_name}\" of relation \"{}\" does not exist",
            target.name
          ),
        ));
      };
      if update_col_li.contains(&col_id) {
        return Err(pg_error(
          SQLSTATE_DUPLICATE_COLUMN,
          format!("column \"{col_name}\" specified more than once"),
        ));
      }
      update_col_li.push(col_id);
    }
  }

  // Validate REFERENCING transition tables.
  if def.referencing_has_row {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "ROW variable naming in the REFERENCING clause is not supported",
    ));
  }
  let old_table = def
    .referencing_old
    .and_then(|id| node_name(arena, id))
    .map(|s| LocalHipStr::from(s.as_str()));
  let new_table = def
    .referencing_new
    .and_then(|id| node_name(arena, id))
    .map(|s| LocalHipStr::from(s.as_str()));
  let transition = trigger_transition_name(old_table, new_table);
  if transition.has_any() {
    if target.view_id.is_some() {
      return Err(pg_error(
        SQLSTATE_WRONG_OBJECT_TYPE,
        format!(
          "\"{}\" is a view; triggers on views cannot have transition tables",
          target.name
        ),
      ));
    }
    if def.is_constraint {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "constraint triggers cannot have transition tables",
      ));
    }
    let target_id = TableId::new(target.rel_id);
    let is_partitioned = engine.tier2.is_partitioned(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      target_id,
    );
    let is_partition_child = engine
      .tier2
      .parent_of_child(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        target_id,
      )
      .is_some();
    if is_partitioned || is_partition_child {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!(
          "transition tables are not supported on partitioned or inherited table \"{}\"",
          target.name
        ),
      ));
    }
  }

  // Parse trigger function arguments before resolving so `anydb.invoke('/path')`
  // can bypass catalog routine lookup and validate its target path early.
  let arg_li: Vec<LocalHipStr<'static>> = arena
    .list_slice(def.arg_li)
    .iter()
    .map(|id| LocalHipStr::from(arena.node(*id).span().slice(sql).trim()))
    .collect();

  // Resolve and validate the trigger function.
  let func_parts = node_list_part_li(arena, def.function);
  let is_async_invoke = match func_parts.as_slice() {
    [.., schema, fn_name] => is_anydb_invoke_parts(Some(schema.as_str()), fn_name.as_str()),
    _ => false,
  };
  let function = if is_async_invoke {
    // The built-in dispatch hook has no routine ACL and remains owner-only.
    require_table_owner(auth, target.owner, &target.name, "create trigger")?;
    if timing != TriggerTiming::After {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "anydb.invoke() triggers must be AFTER triggers",
      ));
    }
    if def.is_constraint {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        "anydb.invoke() cannot be declared as a CONSTRAINT TRIGGER",
      ));
    }
    let invoke_path = parse_invoke_path(&arg_li)
      .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;
    validate_invoke_target_namespace(auth, &invoke_path)?;
    String::from(ANYDB_INVOKE_FN)
  } else {
    let (func_schema_opt, func_name) = match func_parts.as_slice() {
      [fn_name] => (None, fn_name.as_str()),
      [.., schema, fn_name] => {
        schema_usage(schema)?;
        (Some(schema.as_str()), fn_name.as_str())
      }
      [] => {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "missing trigger function name",
        ));
      }
    };
    match engine.tier2.resolve_trigger_function(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      func_schema_opt,
      func_name,
      &search_li,
    ) {
      Ok(resolved) => {
        check_execute(engine, auth, &format!("{resolved}()"))?;
        resolved
      }
      Err((sqlstate, message)) => {
        // Also check plugin-registered functions so a non-trigger plugin function reports
        // `42P17` rather than `42883`.
        let plugin_scope =
          engine.plugin_scope_for_tenant(auth.tenant_id, DatabaseId::new(auth.db_id.get()));
        if let Some(plugin_fn) =
          engine
            .plugin
            .reg
            .borrow()
            .resolve_func_in(plugin_scope, func_name, 0)
        {
          if plugin_fn.ret_ty != SqlType::Trigger {
            return Err(pg_error(
              SQLSTATE_INVALID_OBJECT_DEFINITION,
              format!("function {func_name}() must return type trigger"),
            ));
          }
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            format!("C/extension trigger function \"{func_name}\" is not supported"),
          ));
        }
        return Err(pg_error(sqlstate, message));
      }
    }
  };

  let when_expr = def
    .when
    .map(|expr| LocalHipStr::from(arena.expr(expr).span().slice(sql)));

  let mut meta = TriggerMeta {
    oid: 0,
    name: LocalHipStr::from(name.as_str()),
    timing,
    level,
    event_set,
    update_col_li,
    when_expr,
    function: LocalHipStr::from(function.as_str()),
    arg_li,
    enable: TriggerEnable::Origin,
    transition,
    is_constraint: def.is_constraint,
    deferrable,
    initially_deferred,
    constr_rel_id,
  };
  meta
    .validate()
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;

  let local_trig = engine.tier2.trigger_set(target.rel_id).and_then(|set| {
    set
      .trigger_li()
      .iter()
      .find(|item| item.name.as_str() == name.as_str())
      .map(|item| (item.oid, item.is_constraint))
  });
  let local_exists = local_trig.is_some();
  let local_id = local_trig.map(|(oid, _)| oid).filter(|&oid| oid != 0);
  if def.or_replace && local_trig.is_some_and(|(_, is_constraint)| is_constraint) {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_OBJECT,
      format!(
        "trigger \"{name}\" for relation \"{}\" is a constraint trigger",
        target.name
      ),
    ));
  }
  let live_id = if local_id.is_none() {
    catalog_store::live_trigger_id(
      &engine.catalog.kv,
      (
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        target.schema_id,
      ),
      target.rel_id,
      &name,
      budget,
    )
    .await
    .map_err(store_diag)?
  } else {
    None
  };
  if !def.or_replace && (local_exists || live_id.is_some()) {
    return Err(pg_error(
      SQLSTATE_DUPLICATE_OBJECT,
      format!(
        "trigger \"{name}\" for relation \"{}\" already exists",
        target.name
      ),
    ));
  }
  let trig_id = match local_id.or(live_id) {
    Some(id) => id,
    None => u64::from(
      engine
        .alloc_oid(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          budget,
        )
        .await
        .map_err(store_diag)?,
    ),
  };
  meta.oid = trig_id;
  catalog_store::persist_trigger_row(
    &engine.catalog.kv,
    catalog_store::MetaKey {
      org_id: OrgId::new(auth.tenant_id.get()),
      db_id: DatabaseId::new(auth.db_id.get()),
      schema_id: target.schema_id,
      object_id: trig_id,
    },
    target.rel_id,
    &meta,
    budget,
  )
  .await
  .map_err(store_diag)?;
  let mut trig_li = engine
    .tier2
    .trigger_set(target.rel_id)
    .map(|set| set.trigger_li().to_vec())
    .unwrap_or_default();
  trig_li.retain(|item| item.name.as_str() != meta.name.as_str());
  trig_li.push(meta);
  engine
    .tier2
    .replace_trigger_set(target.rel_id, trig_li)
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  Ok(())
}
