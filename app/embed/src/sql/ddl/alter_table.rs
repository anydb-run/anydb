//! ALTER TABLE column, constraint and partition actions.

use super::{
  acl_owner_to::exec_alter_table_owner,
  alter_object::{
    alter_table_rename, alter_table_set_schema, parse_attach_partition, remap_constraint_for_child,
    remap_index_for_child, rename_column_target, rename_to_target,
  },
  context::{
    DETACH_POLL_BACKOFF, DETACH_POLL_ROUND_MAX, DdlCtx, node_list_part_li, resolve_object_schema,
  },
  database_role::require_table_owner,
  parse_table::{bit_typmod, bit_typmod_from_str, ident_in_text},
  parse_util::{column_type, extract_add_col_type, node_list_name},
  partition_spec::{parse_added_col_name, parse_part_bound_for, strip_partition_by},
  prelude::*,
  storage::index_gc_range,
};

pub(super) async fn exec_alter_table(ctx: &DdlCtx<'_, '_>, tbl: &AlterTable) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql,
    search_li,
    budget,
  } = *ctx;
  let table_parts = node_list_part_li(arena, tbl.name);
  let (schema_id, table_name) =
    resolve_object_schema(engine, auth, &table_parts, search_li, |schema_id, name| {
      engine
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
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    if action.kind == AlterActionKind::Set {
      let text = action.span.slice(sql).trim();
      if text
        .get(..10)
        .is_some_and(|head| head.eq_ignore_ascii_case("set schema"))
      {
        let dest = text.get(10..).unwrap_or_default().trim().trim_matches('"');
        return alter_table_set_schema(engine, auth, schema_id, &table_name, dest, budget).await;
      }
    }
    if action.kind == AlterActionKind::Rename {
      let text = action.span.slice(sql);
      if !text.to_ascii_lowercase().contains("rename column")
        && arena.list_slice(tbl.action_li).len() == 1
        && let Some(new_name) = rename_to_target(text)
      {
        return alter_table_rename(engine, auth, schema_id, &table_name, &new_name, budget).await;
      }
    }
  }
  // A single-action `ALTER TABLE` can delegate the column lifecycle to the
  // online executor without losing earlier same-statement in-memory edits.
  let single_action = arena.list_slice(tbl.action_li).len() == 1;
  let (schema_lookup, enum_lookup) = {
    let dir = engine.dir.borrow();
    let schema_lookup: Vec<(String, SchemaId)> = dir
      .schema_li(auth.tenant_id, auth.db_id)
      .map(|schema| (schema.name.as_str().to_owned(), schema.schema_id))
      .collect();
    let enum_lookup: Vec<(SchemaId, String, u32)> = dir
      .enum_li(auth.tenant_id, auth.db_id)
      .map(|item| (item.schema_id, item.name.as_str().to_owned(), item.pg_oid))
      .collect();
    (schema_lookup, enum_lookup)
  };
  let resolve_enum = |part_li: &[&str]| -> Option<u32> {
    let name = *part_li.last()?;
    let schema_id = if part_li.len() >= 2 {
      let schema_name = part_li.get(part_li.len() - 2)?;
      schema_lookup
        .iter()
        .find(|(schema, _)| schema == schema_name)
        .map(|(_, id)| *id)?
    } else {
      let mut found = None;
      for entry in search_li {
        let candidate = if entry == "$user" {
          auth.role_name.as_str()
        } else {
          entry.as_str()
        };
        if let Some((_, id)) = schema_lookup.iter().find(|(schema, _)| schema == candidate)
          && enum_lookup
            .iter()
            .any(|(sid, type_name, _)| sid == id && type_name == name)
        {
          found = Some(*id);
          break;
        }
      }
      found?
    };
    enum_lookup
      .iter()
      .find(|(sid, type_name, _)| *sid == schema_id && type_name == name)
      .map(|(_, _, oid)| *oid)
  };

  // Mutate a clone so storage can commit before the directory is updated.
  let mut embed = engine
    .dir
    .borrow()
    .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
    .cloned()
    .ok_or_else(|| {
      PgDiag::new(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{table_name}\" does not exist"),
      )
    })?;
  require_table_owner(auth, embed.meta.owner, &table_name, "alter table")?;
  // Ranges orphaned by a multi-action `ALTER TABLE` join the descriptor commit.
  let mut gc_task_li: Vec<GcTask> = Vec::new();
  // GIN and HNSW definitions live in the Tier-2 extension as well, so a
  // dependent column drop must evict them after the descriptor commits.
  let mut ext_index_drop_li: Vec<(String, bool)> = Vec::new();
  for &action_id in arena.list_slice(tbl.action_li) {
    let Node::AlterAction(action) = arena.node(action_id) else {
      continue;
    };
    let text = action.span.slice(sql);
    let lower = text.to_ascii_lowercase();
    match action.kind {
      AlterActionKind::RowLevelSecurity => {
        require_table_owner(
          auth,
          embed.meta.owner,
          &table_name,
          "change row level security",
        )?;
        if lower.contains("disable") {
          embed.meta.rls = false;
        } else if lower.contains("no force") {
          embed.meta.force_rls = false;
        } else if lower.contains("force") {
          embed.meta.force_rls = true;
        } else if lower.contains("enable") {
          embed.meta.rls = true;
        }
      }
      AlterActionKind::AlterColumn => {
        let col_name = node_list_name(arena, action.name).unwrap_or_default();
        if col_name.is_empty() {
          continue;
        }
        let Some(col) = embed
          .meta
          .column_li
          .iter_mut()
          .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
        else {
          continue;
        };
        if let Some(pos) = lower.find("set default") {
          let default_sql = text
            .get(pos + "set default".len()..)
            .unwrap_or_default()
            .trim();
          col.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
        } else if lower.contains("drop default") {
          col.default_val = None;
        }
        if lower.contains("set not null") {
          col.not_null = true;
        } else if lower.contains("drop not null") {
          col.not_null = false;
        }
        // `SET DATA TYPE` / `TYPE` changes the declared type of the column.
        // Both keywords and their `USING` suffix are matched on ASCII
        // boundaries, so newlines, tabs and a directly adjacent `(` all work.
        let type_start = find_kw_ci(&lower, "set data type", false)
          .map(|pos| pos + "set data type".len())
          .or_else(|| find_kw_ci(&lower, "type", false).map(|pos| pos + "type".len()));
        if let Some(start) = type_start {
          let rest = text.get(start..).unwrap_or_default().trim();
          let type_src = find_kw_ci(rest, "using", true)
            .and_then(|pos| rest.get(..pos))
            .unwrap_or(rest)
            .trim();
          let (ty, elem) = resolve_type_and_elem(type_src);
          col.pg_type = ty;
          col.elem_type = elem;
          // A `bit(n)` width lives in the type modifier, so it must move with
          // the type or later coercions fall back to a single bit.
          col.typmod = bit_typmod_from_str(ty, type_src)?;
        }
      }
      AlterActionKind::AddColumn => {
        let next_col_id = ColId::new(
          embed
            .meta
            .column_li
            .iter()
            .map(|c| c.col_id.get())
            .max()
            .unwrap_or(0)
            .saturating_add(1),
        );
        let col_name = node_list_name(arena, action.name)
          .ok()
          .unwrap_or_else(|| parse_added_col_name(&lower));
        // `ADD COLUMN IF NOT EXISTS` is a no-op when a live column already exists.
        if lower.contains("if not exists")
          && embed
            .meta
            .column_li
            .iter()
            .any(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
        {
          continue;
        }
        if !col_name.is_empty() {
          let (ty, elem_type, enum_type_oid, typmod) =
            if let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) {
              match arena.node(col_def.type_name) {
                Node::Type(tn) => {
                  let (base, elem, _) = {
                    let plugin_reg = engine.plugin_reg.borrow();
                    column_type(arena, tn, Some(&plugin_reg))
                  };
                  let enum_type_oid = if tn.builtin.is_none() {
                    let part_li = node_list_part_li(arena, tn.name);
                    let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
                    resolve_enum(&ref_li)
                  } else {
                    None
                  };
                  (base, elem, enum_type_oid, bit_typmod(arena, tn)?)
                }
                _ => (SqlType::Text, None, None, -1),
              }
            } else {
              let type_src = extract_add_col_type(&lower, &col_name);
              let (base, elem) = resolve_type_and_elem(type_src);
              let typmod = bit_typmod_from_str(base, type_src)?;
              (base, elem, None, typmod)
            };
          let mut meta = ColumnMeta::new(next_col_id, &col_name, ty);
          // Preserve the declared `bit(n)` / `varbit(n)` width so inserts and
          // index predicate evaluation keep the full bit string.
          meta.typmod = typmod;
          if let Some(elem) = elem_type {
            meta = meta.with_elem_type(elem);
          }
          meta.enum_type_oid = enum_type_oid;
          meta.not_null = lower.contains("not null");
          // Column constraints of the new definition carry the default and
          // nullability that later inserts depend on.
          if let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) {
            apply_column_constraint_li(arena, col_def.constraint_li, sql, &mut meta);
          }
          if single_action {
            let executor = engine
              .ddl_executor()
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            let abort_source = AbortSource::new();
            let abort = abort_source.token();
            let call = DdlCall {
              budget,
              abort: &abort,
            };
            let report = executor
              .add_column(&embed.meta, meta, false, handle_col(&embed.meta), call)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            embed.meta = report.meta;
          } else {
            embed.meta.column_li.push(meta);
          }
        }
      }
      AlterActionKind::DropColumn => {
        let col_name = node_list_name(arena, action.name).unwrap_or_default();
        // A generated column that reads the dropped column is a dependent
        // object, matching PostgreSQL's RESTRICT behaviour.
        let dropped_name = col_name.to_ascii_lowercase();
        for col in &embed.meta.column_li {
          if col.dropped
            || col.attgenerated == GeneratedKind::None
            || col.name.as_str().eq_ignore_ascii_case(&col_name)
          {
            continue;
          }
          if let Some(OwnedDatum::Text(expr)) = &col.default_val
            && ident_in_text(expr.as_str(), &dropped_name)
          {
            return Err(pg_error(
              "2BP01",
              format!("cannot drop column \"{col_name}\" because other objects depend on it"),
            ));
          }
        }
        let mut dropped_col = None;
        for col in &mut embed.meta.column_li {
          if col.name.as_str().eq_ignore_ascii_case(&col_name) {
            if !single_action {
              col.dropped = true;
            }
            dropped_col = Some(col.col_id);
          }
        }
        if let Some(col_id) = dropped_col {
          // PostgreSQL drops every index and constraint that depends on the
          // dropped column; leaving them behind makes later inserts require a
          // value for a column that no longer exists.
          let dropped_name = col_name.to_ascii_lowercase();
          embed.meta.constraint_li.retain(|item| {
            if item.col_li.contains(&col_id) {
              return false;
            }
            // Table-level CHECK constraints carry no column list, so detect
            // references to the dropped column inside the stored expression.
            if item.kind == ConstraintKind::Check
              && let Some(raw) = item.expr_raw.as_deref()
              && let Ok(expr) = from_utf8(raw)
            {
              return !ident_in_text(expr, &dropped_name);
            }
            true
          });
          let mut dropped_index_id_li = Vec::new();
          embed.meta.index_li.retain(|index| {
            let dependent =
              index.key_col_li.contains(&col_id) || index.include_col_li.contains(&col_id);
            if dependent {
              dropped_index_id_li.push(index.index_id);
              if !index.is_btree() {
                ext_index_drop_li.push((
                  index.name.to_string(),
                  matches!(index.kind, IndexKind::Gin { .. }),
                ));
              }
            }
            !dependent
          });
          if single_action {
            // Drop every dependent index through the reverse online state
            // machine before the column, so its descriptor row and orphaned
            // range commit together instead of leaking through a bare retain.
            // The executor only rewrites the stored descriptor, so keep the
            // constraint list pruned above and restore it afterwards.
            let retained_constraint_li = embed.meta.constraint_li.clone();
            let executor = engine
              .ddl_executor()
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            let abort_source = AbortSource::new();
            let abort = abort_source.token();
            let call = DdlCall {
              budget,
              abort: &abort,
            };
            for index_id in dropped_index_id_li {
              let report = executor
                .drop_index(&embed.meta, index_id, call)
                .await
                .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
              embed.meta = report.meta;
            }
            let report = executor
              .drop_column(&embed.meta, col_id, call)
              .await
              .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
            embed.meta = report.meta;
            embed.meta.constraint_li = retained_constraint_li;
          } else if !dropped_index_id_li.is_empty() {
            // A multi-action statement cannot run the online executor, so its
            // orphaned ranges commit atomically with the descriptor below.
            let mut range_li = Vec::new();
            for index_id in dropped_index_id_li {
              let Ok(raw_id) = i64::try_from(index_id.get()) else {
                continue;
              };
              if let Some(pair) =
                index_gc_range(embed.meta.phys_table_id, embed.meta.scope_id, raw_id)
              {
                range_li.push(pair);
              }
            }
            if !range_li.is_empty() {
              let task_id = engine.tso.tso().await.map_err(store_diag)?;
              gc_task_li.push(GcTask::new(
                task_id,
                auth.tenant_id.get(),
                0,
                embed.meta.phys_table_id,
                embed.meta.scope_id.map(|scope| scope.get()),
                range_li,
              ));
            }
          }
        }
      }
      AlterActionKind::DropConstraint => {
        let cname = node_list_name(arena, action.name).unwrap_or_default();
        embed
          .meta
          .constraint_li
          .retain(|c| !c.name.as_str().eq_ignore_ascii_case(&cname));
      }
      AlterActionKind::Owner => {
        // `OWNER TO` may appear alongside other actions; transfer ownership
        // immediately and mirror it into the descriptor persisted below.
        if exec_alter_table_owner(engine, auth, schema_id, &table_name, text, budget).await?
          && let Some(owner) = engine
            .dir
            .borrow()
            .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
            .map(|entry| entry.meta.owner)
        {
          embed.meta.owner = owner;
        }
      }
      AlterActionKind::Rename => {
        if let Some((old_n, new_n)) = rename_column_target(text) {
          for col in &mut embed.meta.column_li {
            if col.name.as_str().eq_ignore_ascii_case(&old_n) {
              col.name = LocalHipStr::from(new_n.as_str());
            }
          }
        }
      }
      AlterActionKind::Generic if lower.starts_with("attach partition") => {
        if let Some((child_name, bound_raw)) = parse_attach_partition(text) {
          let parent_meta = embed.meta.clone();
          let child_meta = {
            let dir = engine.dir.borrow();
            let child_embed = dir
              .table(auth.tenant_id, auth.db_id, &child_name)
              .ok_or_else(|| {
                PgDiag::new(
                  SQLSTATE_UNDEFINED_TABLE,
                  format!("relation \"{child_name}\" does not exist"),
                )
              })?;
            let mut meta = child_embed.meta.clone();
            for parent_idx in &parent_meta.index_li {
              if !meta.index_li.iter().any(|c| {
                c.name
                  .as_str()
                  .eq_ignore_ascii_case(parent_idx.name.as_str())
              }) {
                meta
                  .index_li
                  .push(remap_index_for_child(&parent_meta, &meta, parent_idx));
              }
            }
            for parent_con in &parent_meta.constraint_li {
              if parent_con.conenforced
                && matches!(
                  parent_con.kind,
                  ConstraintKind::Check | ConstraintKind::PrimaryKey | ConstraintKind::Unique
                )
                && !meta.constraint_li.iter().any(|c| {
                  c.name
                    .as_str()
                    .eq_ignore_ascii_case(parent_con.name.as_str())
                })
              {
                meta.constraint_li.push(remap_constraint_for_child(
                  &parent_meta,
                  &meta,
                  parent_con,
                ));
              }
            }
            meta.table_version = meta.table_version.saturating_add(1);
            meta
          };
          let key_kind_li = engine
            .tier2
            .part_snapshot_for_table(auth.tenant_id, auth.db_id, parent_meta.table_id.get())
            .map(|snap| snap.key_kind_li)
            .unwrap_or_default();
          let bound = parse_part_bound_for(strip_partition_by(&bound_raw), &key_kind_li)?;
          // Persist the child descriptor before registering the attachment.
          let child_part = engine.tier2.part_snapshot_for_table(
            auth.tenant_id,
            auth.db_id,
            child_meta.table_id.get(),
          );
          engine
            .persist_table_meta_with_part(
              auth.tenant_id,
              auth.db_id,
              &child_meta,
              child_part.as_ref(),
              budget,
            )
            .await
            .map_err(store_diag)?;
          let mut part_dir = engine
            .tier2
            .partition_directory(auth.tenant_id, auth.db_id, &table_name)
            .ok_or_else(|| {
              pg_error(
                SQLSTATE_INVALID_OBJECT_DEFINITION,
                format!("table \"{table_name}\" is not partitioned"),
              )
            })?;
          let candidate = Partition::new(
            PartitionMeta::new(
              child_name.clone(),
              child_meta.table_id.get(),
              child_meta.phys_table_id,
            )
            .with_tier_policy(TierPolicy::HOT_ONLY),
            bound,
          );
          let mut host = EmbedPartitionHost::new(
            engine,
            auth.tenant_id.get(),
            auth.db_id.get(),
            embed.meta.table_id.get(),
          );
          part_dir
            .attach(&mut host, &[], candidate, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;
          engine
            .tier2
            .store_partition_directory(auth.tenant_id, auth.db_id, &table_name, part_dir);
          if let Some(persisted) = engine
            .dir
            .borrow()
            .table_by_id(auth.tenant_id, auth.db_id, embed.meta.table_id)
            .map(|entry| entry.meta.table_version)
          {
            embed.meta.table_version = persisted;
          }
          if let Some(child_embed) = engine.dir.borrow_mut().table_mut_in(
            auth.tenant_id,
            auth.db_id,
            child_meta.schema_id,
            child_meta.name.as_str(),
          ) {
            child_embed.meta = child_meta.clone();
          }
          let _ = child_meta;
          break;
        }
      }
      AlterActionKind::Generic if lower.starts_with("detach partition") => {
        // `action.name` may name the parent relation, so take the partition
        // identifier from the action text itself.
        let child_name = lower
          .split_whitespace()
          .nth(2)
          .unwrap_or_default()
          .trim_matches('"')
          .to_owned();
        let Some(mut part_dir) =
          engine
            .tier2
            .partition_directory(auth.tenant_id, auth.db_id, &table_name)
        else {
          return Err(pg_error(
            SQLSTATE_INVALID_OBJECT_DEFINITION,
            format!("table \"{table_name}\" is not partitioned"),
          ));
        };
        let Some(idx) = part_dir
          .root()
          .part_li()
          .iter()
          .position(|part| part.meta.name.as_str().eq_ignore_ascii_case(&child_name))
        else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_TABLE,
            format!("partition \"{child_name}\" does not exist"),
          ));
        };
        let path = vec![idx];
        let mut host = EmbedPartitionHost::new(
          engine,
          auth.tenant_id.get(),
          auth.db_id.get(),
          embed.meta.table_id.get(),
        );
        // The fence is compared against `SYS_NODE_LEASE.applied_schema_ver`, so
        // it must be the published `SYS_SCHEMA_VER`, not the local cache epoch.
        let fence_ts = engine
          .catalog
          .get_schema_ver(auth.tenant_id, auth.db_id, budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
          .map_or(0, |ver| ver.version);
        let mut fsm = begin_detach(&mut host, &mut part_dir, &path, fence_ts, budget)
          .await
          .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?;
        let mut poll_cnt = 0_u32;
        loop {
          match poll_detach(&mut host, &mut part_dir, &mut fsm, budget)
            .await
            .map_err(|err| pg_error(SQLSTATE_INVALID_OBJECT_DEFINITION, err.to_string()))?
          {
            DetachPoll::Detached => break,
            DetachPoll::Draining { .. } => {
              poll_cnt = poll_cnt.saturating_add(1);
              let wait = match budget.remaining_dur(Instant::now()) {
                Some(remaining) if remaining.is_zero() => {
                  return Err(pg_error(
                    SQLSTATE_QUERY_CANCELED,
                    "partition detach exceeded the statement deadline",
                  ));
                }
                Some(remaining) => remaining.min(DETACH_POLL_BACKOFF),
                None if poll_cnt >= DETACH_POLL_ROUND_MAX => {
                  return Err(pg_error(
                    SQLSTATE_LOCK_NOT_AVAILABLE,
                    "partition detach did not converge",
                  ));
                }
                None => DETACH_POLL_BACKOFF,
              };
              sleep(wait).await;
            }
          }
        }
        if fsm.phase() != DetachPhase::Detached {
          return Err(pg_error(
            SQLSTATE_OBJECT_IN_USE,
            "partition detach did not reach the detached phase",
          ));
        }
        engine
          .tier2
          .store_partition_directory(auth.tenant_id, auth.db_id, &table_name, part_dir);
        if let Some(persisted) = engine
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, auth.db_id, embed.meta.table_id)
          .map(|entry| entry.meta.table_version)
        {
          embed.meta.table_version = persisted;
        }
        break;
      }
      _ => {}
    }
    embed.meta.table_version = embed.meta.table_version.saturating_add(1);
  }
  // Commit the parent descriptor before mutating the directory.
  let part_entry =
    engine
      .tier2
      .part_snapshot_for_table(auth.tenant_id, auth.db_id, embed.meta.table_id.get());
  if gc_task_li.is_empty() {
    engine
      .persist_table_meta_with_part(
        auth.tenant_id,
        auth.db_id,
        &embed.meta,
        part_entry.as_ref(),
        budget,
      )
      .await
      .map_err(store_diag)?;
  } else {
    // The helper commits the descriptor and every open task in one catalog
    // transaction, then finalises each task after that commit.
    engine
      .persist_table_meta_with_part_and_gc(&embed.meta, part_entry.as_ref(), gc_task_li, budget)
      .await
      .map_err(store_diag)?;
  }
  let table_id = embed.meta.table_id.get();
  for (name, is_gin) in &ext_index_drop_li {
    if *is_gin {
      let _ = engine.tier2.drop_gin_by_name(name, |tid| tid == table_id);
    } else {
      let _ = engine.tier2.drop_hnsw_by_name(name, |tid| tid == table_id);
    }
  }
  let meta = embed.meta;
  let target_schema = meta.schema_id;
  let target_name = meta.name.to_string();
  if let Some(slot) =
    engine
      .dir
      .borrow_mut()
      .table_mut_in(auth.tenant_id, auth.db_id, target_schema, &target_name)
  {
    slot.meta = meta;
  }
  Ok(())
}

/// Applies `DEFAULT` and nullability constraints of one column definition.
pub(super) fn apply_column_constraint_li(
  arena: &AstArena<'_>,
  constraint_li: NodeList,
  sql: &str,
  meta: &mut ColumnMeta,
) {
  for constraint_id in arena.list_slice(constraint_li) {
    let Node::Constraint { node, .. } = arena.node(*constraint_id) else {
      continue;
    };
    match node {
      Constraint::NotNull => meta.not_null = true,
      Constraint::Null => meta.not_null = false,
      Constraint::Default(expr) => {
        let default_sql = arena.expr(*expr).span().slice(sql);
        meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
      }
      Constraint::Generated { expr, stored } => {
        meta.attgenerated = match stored {
          Some(false) => GeneratedKind::Virtual,
          _ => GeneratedKind::Stored,
        };
        let gen_sql = arena.expr(*expr).span().slice(sql);
        meta.default_val = Some(OwnedDatum::Text(LocalHipStr::from(gen_sql)));
      }
      _ => {}
    }
  }
}

/// Finds `keyword` case-insensitively at an ASCII token boundary.
///
/// The keyword must be preceded by ASCII whitespace (or the start of the text)
/// and followed by ASCII whitespace, the end of the text, or an opening
/// parenthesis when `open_paren` is set. Matching is confined to ASCII, so the
/// returned byte offset stays valid in the original text.
fn find_kw_ci(text: &str, keyword: &str, open_paren: bool) -> Option<usize> {
  let bytes = text.as_bytes();
  let key = keyword.as_bytes();
  if key.is_empty() || bytes.len() < key.len() {
    return None;
  }
  for start in 0..=bytes.len() - key.len() {
    if !bytes[start..start + key.len()].eq_ignore_ascii_case(key) {
      continue;
    }
    let before_ok = start == 0 || bytes[start - 1].is_ascii_whitespace();
    let after_ok = match bytes.get(start + key.len()) {
      None => true,
      Some(byte) => byte.is_ascii_whitespace() || (open_paren && *byte == b'('),
    };
    if before_ok && after_ok {
      return Some(start);
    }
  }
  None
}
