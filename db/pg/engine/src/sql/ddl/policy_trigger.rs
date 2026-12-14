//! Row-level security policy and trigger DDL.

use anydb_kv::KvClient;

use super::{
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  parse_util::{collect_ident_list, node_list_name, node_name},
  prelude::*,
};

pub(super) async fn exec_create_policy<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &PolicyDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let table_parts = node_list_part_li(arena, def.table);
  let (schema_id, table_name) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let policy_name = node_list_name(arena, def.name)?;
  let using_expr = def
    .using
    .map(|id| LocalHipStr::from(arena.expr(id).span().slice(sql)));
  let check_expr = def
    .check
    .map(|id| LocalHipStr::from(arena.expr(id).span().slice(sql)));
  let role_li: Vec<LocalHipStr<'static>> = collect_ident_list(arena, def.role_li)
    .into_iter()
    .map(LocalHipStr::from)
    .collect();
  let cmd = def.command.unwrap_or(PolicyCommand::All);

  let (table_id, table_owner) = engine
    .catalog
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
    .map(|embed| (embed.meta.table_id, embed.meta.owner))
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  require_table_owner(auth, table_owner, &table_name, "create policy")?;
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let local_pid = engine.tier2.policy_id_of(table_id.get(), &policy_name);
  let live_pid = if local_pid.is_none() {
    catalog_store::live_policy_li(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      schema_id,
      budget,
    )
    .await
    .map_err(store_diag)?
    .into_iter()
    .find(|(tid, name, _)| *tid == table_id.get() && name.eq_ignore_ascii_case(&policy_name))
    .map(|(_, _, oid)| oid)
  } else {
    None
  };
  if !replace && (local_pid.is_some() || live_pid.is_some()) {
    return Err(pg_error(
      "42710",
      format!("policy \"{policy_name}\" for table \"{table_name}\" already exists"),
    ));
  }
  let pid = match local_pid.or(live_pid) {
    Some(id) => id,
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  let policy_meta = PolicyMeta {
    table_id,
    name: LocalHipStr::from(policy_name.as_str()),
    using_expr,
    check_expr,
    enabled: true,
    permissive: def.permissive.unwrap_or(true),
    command: cmd,
    role_li,
  };
  let policy_cmd = match cmd {
    PolicyCommand::All => PolicyCmd::All,
    PolicyCommand::Select => PolicyCmd::Select,
    PolicyCommand::Insert => PolicyCmd::Insert,
    PolicyCommand::Update => PolicyCmd::Update,
    PolicyCommand::Delete => PolicyCmd::Delete,
  };
  let pol = if def.permissive.unwrap_or(true) {
    RlsPolicy::permissive(pid, table_id.get(), policy_cmd)
  } else {
    RlsPolicy::restrictive(pid, table_id.get(), policy_cmd)
  };
  catalog_store::persist_policy_row(
    &engine.catalog.kv,
    catalog_store::MetaKey {
      tenant_id: auth.tenant_id,
      db_id: auth.db_id,
      schema_id,
      object_id: pid,
    },
    &policy_meta,
    &pol,
    budget,
  )
  .await
  .map_err(store_diag)?;

  {
    let mut dir = engine.catalog.dir.borrow_mut();
    let embed = dir
      .table_mut_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{table_name}\" does not exist"),
        )
      })?;
    embed
      .policy_li
      .retain(|p| !p.name.as_str().eq_ignore_ascii_case(&policy_name));
    embed.policy_li.push(policy_meta);
  }
  engine
    .tier2
    .record_policy_id(table_id.get(), &policy_name, pid);
  engine.tier2.store_policy(table_id.get(), pol);
  Ok(())
}

pub(super) async fn exec_create_trigger<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  def: &TriggerDef,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let name = node_list_name(arena, def.name)?;
  let table_parts = node_list_part_li(arena, def.table);
  let (table_schema, table) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
        .catalog
        .dir
        .borrow()
        .table_in(auth.tenant_id, auth.db_id, schema_id, name)
        .is_some()
    })
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!(
          "relation \"{}\" does not exist",
          table_parts.last().cloned().unwrap_or_default()
        ),
      )
    })?;
  let function = node_list_name(arena, def.function)?;
  let timing = match def.timing {
    Some(ParserTriggerTiming::Before) => TriggerTiming::Before,
    Some(ParserTriggerTiming::After) | None => TriggerTiming::After,
    Some(ParserTriggerTiming::InsteadOf) => TriggerTiming::InsteadOf,
  };
  let level = if def.for_each_row {
    TriggerLevel::Row
  } else {
    TriggerLevel::Statement
  };
  let mut event_li = Vec::new();
  for id in arena.list_slice(def.event_li) {
    match node_name(arena, *id)
      .as_deref()
      .map(str::to_ascii_uppercase)
      .as_deref()
    {
      Some("INSERT") => event_li.push(TriggerEvent::Insert),
      Some("UPDATE") => event_li.push(TriggerEvent::Update),
      Some("DELETE") => event_li.push(TriggerEvent::Delete),
      Some("TRUNCATE") => event_li.push(TriggerEvent::Truncate),
      _ => {}
    }
  }
  let when_expr = def
    .when
    .map(|expr| String::from(arena.expr(expr).span().slice(sql)));
  let (old_table, new_table) = parse_trigger_transition(sql);
  let meta = build_trigger_spec(TriggerSpec {
    name: &name,
    timing,
    level,
    event_li: &event_li,
    function: &function,
    when_expr,
    old_table,
    new_table,
  })
  .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  meta
    .validate()
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;
  let table_id = engine
    .catalog
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, table_schema, &table)
    .map(|embed| embed.meta.table_id.get())
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table}\" does not exist"),
      )
    })?;
  let replace = has_kw_prefix(sql, &["CREATE", "OR", "REPLACE"]);
  let local_id = engine.tier2.trigger_id_of(table_id, &name);
  let live_id = if local_id.is_none() {
    catalog_store::live_trigger_li(
      &engine.catalog.kv,
      auth.tenant_id,
      auth.db_id,
      table_schema,
      budget,
    )
    .await
    .map_err(store_diag)?
    .into_iter()
    .find(|(tid, trig_name, _)| *tid == table_id && trig_name.eq_ignore_ascii_case(&name))
    .map(|(_, _, oid)| oid)
  } else {
    None
  };
  if !replace && (local_id.is_some() || live_id.is_some()) {
    return Err(pg_error(
      "42710",
      format!("trigger \"{name}\" for relation \"{table}\" already exists"),
    ));
  }
  let trig_id = match local_id.or(live_id) {
    Some(id) => id,
    None => u64::from(
      engine
        .alloc_oid(auth.tenant_id, auth.db_id, budget)
        .await
        .map_err(store_diag)?,
    ),
  };
  catalog_store::persist_trigger_row(
    &engine.catalog.kv,
    catalog_store::MetaKey {
      tenant_id: auth.tenant_id,
      db_id: auth.db_id,
      schema_id: table_schema,
      object_id: trig_id,
    },
    table_id,
    &meta,
    budget,
  )
  .await
  .map_err(store_diag)?;
  engine
    .tier2
    .register_trigger(table_id, meta)
    .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err))?;
  engine.tier2.record_trigger_id(table_id, &name, trig_id);
  Ok(())
}

pub(super) fn parse_trigger_transition(sql: &str) -> (Option<String>, Option<String>) {
  let words: Vec<&str> = sql
    .split(|ch: char| !ch.is_ascii_alphanumeric() && ch != '_')
    .filter(|w| !w.is_empty())
    .collect();
  let Some(pos) = words
    .iter()
    .position(|w| w.eq_ignore_ascii_case("referencing"))
  else {
    return (None, None);
  };
  let mut old_alias = None;
  let mut new_alias = None;
  let mut idx = pos + 1;
  while idx < words.len() {
    let w = words[idx];
    if w.eq_ignore_ascii_case("for")
      || w.eq_ignore_ascii_case("when")
      || w.eq_ignore_ascii_case("execute")
    {
      break;
    }
    let is_old = w.eq_ignore_ascii_case("old");
    let is_new = w.eq_ignore_ascii_case("new");
    if (is_old || is_new)
      && let Some(kind) = words.get(idx + 1)
      && (kind.eq_ignore_ascii_case("table") || kind.eq_ignore_ascii_case("row"))
    {
      idx += 2;
      if words
        .get(idx)
        .is_some_and(|kw| kw.eq_ignore_ascii_case("as"))
      {
        idx += 1;
      }
      if let Some(alias) = words.get(idx) {
        if is_old {
          old_alias = Some((*alias).to_owned());
        } else {
          new_alias = Some((*alias).to_owned());
        }
        idx += 1;
        continue;
      }
    }
    idx += 1;
  }
  (old_alias, new_alias)
}
