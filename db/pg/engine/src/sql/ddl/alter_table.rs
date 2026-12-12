//! ALTER TABLE column, constraint and partition actions.

use anydb_kv::KvClient;

use super::{
  acl_owner_to::exec_alter_table_owner,
  alter_col::{exec_add_column_online, flush_alter_table_ext},
  alter_object::{
    alter_table_rename, alter_table_set_schema, parse_attach_partition, remap_constraint_for_child,
    remap_index_for_child, rename_column_target, rename_to_target,
  },
  context::{
    DETACH_POLL_BACKOFF, DETACH_POLL_ROUND_MAX, DdlCtx, node_list_part_li, resolve_object_schema,
  },
  database_role::require_table_owner,
  parse_table::{column_typmod, column_typmod_from_str, ident_in_text},
  parse_util::{column_type, extract_add_col_type, node_list_name, resolve_declared_type},
  partition_spec::{parse_added_col_name, parse_part_bound_for, strip_partition_by},
  prelude::*,
  storage::drop_owned_sequence_li,
};

pub(super) async fn exec_alter_table<B: KvClient>(
  ctx: &DdlCtx<'_, '_, B>,
  bridge: Option<&BridgeCtx<'_, B>>,
  tbl: &AlterTable,
) -> PgResult<()> {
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
  let mut dirty = false;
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
        dirty = true;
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
          let (ty, elem, enum_type_oid, typmod) = match action.definition.map(|id| arena.node(id)) {
            Some(Node::Type(tn)) => {
              let enum_type_oid = if tn.builtin.is_none() {
                let part_li = node_list_part_li(arena, tn.name);
                let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
                resolve_enum(&ref_li)
              } else {
                None
              };
              let (base, elem) = if enum_type_oid.is_some() {
                if tn.array_dim > 0 {
                  (SqlType::AnyArray, Some(SqlType::Text))
                } else {
                  (SqlType::Text, None)
                }
              } else {
                let plugin_reg = engine.plugin_reg.borrow();
                let (base, elem, _) = column_type(arena, tn, Some(&plugin_reg))?;
                (base, elem)
              };
              (base, elem, enum_type_oid, column_typmod(arena, tn, base)?)
            }
            _ => {
              let (base, elem, enum_type_oid) =
                resolve_declared_type(engine, &resolve_enum, type_src)?;
              let typmod = column_typmod_from_str(elem.unwrap_or(base), type_src)?;
              (base, elem, enum_type_oid, typmod)
            }
          };
          col.pg_type = ty;
          col.elem_type = elem;
          col.enum_type_oid = enum_type_oid;
          // A `bit(n)` width lives in the type modifier, so it must move with
          // the type or later coercions fall back to a single bit.
          col.typmod = typmod;
        }
        dirty = true;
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
          if dirty {
            flush_alter_table_ext(engine, auth, &mut embed, budget).await?;
            dirty = false;
          }
          let (ty, elem_type, enum_type_oid, typmod) =
            if let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) {
              match arena.node(col_def.type_name) {
                Node::Type(tn) => {
                  let enum_type_oid = if tn.builtin.is_none() {
                    let part_li = node_list_part_li(arena, tn.name);
                    let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
                    resolve_enum(&ref_li)
                  } else {
                    None
                  };
                  // Catalog enums store their labels as text.
                  let (base, elem, _) = if enum_type_oid.is_some() {
                    if tn.array_dim > 0 {
                      (SqlType::AnyArray, Some(SqlType::Text), false)
                    } else {
                      (SqlType::Text, None, false)
                    }
                  } else {
                    let plugin_reg = engine.plugin_reg.borrow();
                    column_type(arena, tn, Some(&plugin_reg))?
                  };
                  (base, elem, enum_type_oid, column_typmod(arena, tn, base)?)
                }
                _ => (SqlType::Text, None, None, -1),
              }
            } else {
              let type_src = extract_add_col_type(&lower, &col_name);
              let (base, elem, enum_type_oid) =
                resolve_declared_type(engine, &resolve_enum, type_src)?;
              let typmod = column_typmod_from_str(elem.unwrap_or(base), type_src)?;
              (base, elem, enum_type_oid, typmod)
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
          exec_add_column_online(engine, auth, bridge, &mut embed, meta, budget).await?;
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
        let dropped_col = embed
          .meta
          .column_li
          .iter()
          .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
          .map(|col| col.col_id);
        if let Some(col_id) = dropped_col {
          if dirty {
            flush_alter_table_ext(engine, auth, &mut embed, budget).await?;
            dirty = false;
          }
          // PostgreSQL drops every index and constraint that depends on the
          // dropped column; leaving them behind makes later inserts require a
          // value for a column that no longer exists.
          let prev_constraint_len = embed.meta.constraint_li.len();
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
          let constraints_changed = embed.meta.constraint_li.len() != prev_constraint_len;
          let retained_constraint_li = embed.meta.constraint_li.clone();

          let mut dropped_index_id_li = Vec::new();
          for index in &embed.meta.index_li {
            if index.key_col_li.contains(&col_id) || index.include_col_li.contains(&col_id) {
              dropped_index_id_li.push(index.index_id);
              if !index.is_btree() {
                ext_index_drop_li.push((
                  index.name.to_string(),
                  matches!(index.kind, IndexKind::Gin { .. }),
                ));
              }
            }
          }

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
          engine.catalog.cache().remove(TableKey::new(
            auth.tenant_id,
            auth.db_id,
            embed.meta.schema_id,
            embed.meta.table_id,
          ));
          engine.table_store.borrow_mut().remove(&embed.meta.table_id);
          if constraints_changed {
            embed.meta.constraint_li = retained_constraint_li;
            dirty = true;
          }
          if embed.identity_col == Some(col_id) {
            embed.identity_col = None;
            embed.meta.identity_col = None;
            dirty = true;
          }
          // A `SERIAL`/identity sequence owned by the dropped column is a
          // dependent object, so it must disappear with the column.
          drop_owned_sequence_li(engine, auth, embed.meta.table_id, col_id, budget).await?;
        }
      }
      AlterActionKind::DropConstraint => {
        let cname = node_list_name(arena, action.name).unwrap_or_default();
        embed
          .meta
          .constraint_li
          .retain(|c| !c.name.as_str().eq_ignore_ascii_case(&cname));
        dirty = true;
      }
      AlterActionKind::Owner => {
        if dirty {
          flush_alter_table_ext(engine, auth, &mut embed, budget).await?;
          dirty = false;
        }
        // `OWNER TO` commits directly to storage; refresh local owner & version
        // so later actions in the same statement CAS against the new version.
        if exec_alter_table_owner(engine, auth, schema_id, &table_name, text, budget).await?
          && let Some((owner, table_version)) = engine
            .dir
            .borrow()
            .table_in(auth.tenant_id, auth.db_id, schema_id, &table_name)
            .map(|entry| (entry.meta.owner, entry.meta.table_version))
        {
          embed.meta.owner = owner;
          embed.meta.table_version = table_version;
        }
      }
      AlterActionKind::Rename => {
        if let Some((old_n, new_n)) = rename_column_target(text) {
          for col in &mut embed.meta.column_li {
            if col.name.as_str().eq_ignore_ascii_case(&old_n) {
              col.name = LocalHipStr::from(new_n.as_str());
            }
          }
          dirty = true;
        }
      }
      AlterActionKind::Generic if lower.starts_with("attach partition") => {
        if let Some((child_name, bound_raw)) = parse_attach_partition(text) {
          if dirty {
            flush_alter_table_ext(engine, auth, &mut embed, budget).await?;
            dirty = false;
          }
          let parent_meta = embed.meta.clone();
          let mut child_embed = engine
            .dir
            .borrow()
            .table(auth.tenant_id, auth.db_id, &child_name)
            .cloned()
            .ok_or_else(|| {
              PgDiag::new(
                SQLSTATE_UNDEFINED_TABLE,
                format!("relation \"{child_name}\" does not exist"),
              )
            })?;
          for parent_idx in &parent_meta.index_li {
            if !child_embed.meta.index_li.iter().any(|c| {
              c.name
                .as_str()
                .eq_ignore_ascii_case(parent_idx.name.as_str())
            }) {
              child_embed.meta.index_li.push(remap_index_for_child(
                &parent_meta,
                &child_embed.meta,
                parent_idx,
              ));
            }
          }
          for parent_con in &parent_meta.constraint_li {
            if parent_con.conenforced
              && matches!(
                parent_con.kind,
                ConstraintKind::Check | ConstraintKind::PrimaryKey | ConstraintKind::Unique
              )
              && !child_embed.meta.constraint_li.iter().any(|c| {
                c.name
                  .as_str()
                  .eq_ignore_ascii_case(parent_con.name.as_str())
              })
            {
              let pg_oid = engine
                .alloc_nonzero_oid(auth.tenant_id, auth.db_id, budget)
                .await
                .map_err(store_diag)?;
              child_embed
                .meta
                .constraint_li
                .push(remap_constraint_for_child(
                  &parent_meta,
                  &child_embed.meta,
                  parent_con,
                  pg_oid,
                ));
            }
          }
          let key_kind_li = engine
            .tier2
            .part_snapshot_for_table(auth.tenant_id, auth.db_id, parent_meta.table_id.get())
            .map(|snap| snap.key_kind_li)
            .unwrap_or_default();
          let bound = parse_part_bound_for(strip_partition_by(&bound_raw), &key_kind_li)?;
          // Persist the child descriptor via `DdlExecutor` CAS before registering
          // the attachment, and keep `dir` synchronized even if attach fails.
          flush_alter_table_ext(engine, auth, &mut child_embed, budget).await?;
          let child_meta = child_embed.meta.clone();
          if let Some(slot) = engine.dir.borrow_mut().table_mut_in(
            auth.tenant_id,
            auth.db_id,
            child_meta.schema_id,
            child_meta.name.as_str(),
          ) {
            slot.meta = child_meta.clone();
          }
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
            .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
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
      }
      AlterActionKind::Generic if lower.starts_with("detach partition") => {
        if dirty {
          flush_alter_table_ext(engine, auth, &mut embed, budget).await?;
          dirty = false;
        }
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
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        let mut poll_cnt = 0_u32;
        loop {
          match poll_detach(&mut host, &mut part_dir, &mut fsm, budget)
            .await
            .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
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
  }
  if dirty {
    flush_alter_table_ext(engine, auth, &mut embed, budget).await?;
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
  let identity_col = embed.identity_col;
  let target_schema = meta.schema_id;
  let target_name = meta.name.to_string();
  if let Some(slot) =
    engine
      .dir
      .borrow_mut()
      .table_mut_in(auth.tenant_id, auth.db_id, target_schema, &target_name)
  {
    slot.meta = meta;
    // `DROP COLUMN` may have cleared the identity column; the resident
    // descriptor must drop it together with the persisted extension.
    slot.identity_col = identity_col;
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
