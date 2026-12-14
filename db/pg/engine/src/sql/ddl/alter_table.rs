//! ALTER TABLE column, constraint and partition actions.

use anydb_kv::KvClient;
use anydb_parser::{AlterAction, AlterActionDetail, RlsToggle, parse};

use super::{
  acl_owner_to::exec_alter_table_owner,
  alter_col::{
    ColumnRewriteReq, exec_add_column_online, exec_validate_column_rewrite, flush_alter_table_ext,
  },
  alter_object::{
    alter_table_rename, alter_table_set_schema, parse_attach_partition, remap_constraint_for_child,
    remap_index_for_child, rename_column_target, rename_to_target,
  },
  alter_table_util::apply_column_constraint_li,
  context::{DdlCtx, node_list_part_li, resolve_object_schema},
  database_role::require_table_owner,
  parse_table::{column_typmod, ident_in_text},
  parse_util::{column_type, node_list_name},
  partition_spec::{parse_part_bound_for, strip_partition_by},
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
    temp_owner: _,
  } = *ctx;
  let table_parts = node_list_part_li(arena, tbl.name);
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
      if arena.list_slice(tbl.action_li).len() == 1
        && let Some(new_name) = rename_to_target(text)
      {
        return alter_table_rename(engine, auth, schema_id, &table_name, &new_name, budget).await;
      }
    }
  }
  let (schema_lookup, enum_lookup) = {
    let dir = engine.catalog.dir.borrow();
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
    .catalog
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
        match action.detail {
          AlterActionDetail::RowLevelSecurity(RlsToggle::Disable) => embed.meta.rls = false,
          AlterActionDetail::RowLevelSecurity(RlsToggle::NoForce) => {
            embed.meta.force_rls = false;
          }
          AlterActionDetail::RowLevelSecurity(RlsToggle::Force) => embed.meta.force_rls = true,
          AlterActionDetail::RowLevelSecurity(RlsToggle::Enable) => embed.meta.rls = true,
          _ => {}
        }
        dirty = true;
      }
      AlterActionKind::AlterColumn => {
        let col_name = node_list_name(arena, action.name).unwrap_or_default();
        if col_name.is_empty() {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "ALTER COLUMN requires a column name",
          ));
        }
        let Some(col) = embed
          .meta
          .column_li
          .iter_mut()
          .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(&col_name))
        else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{col_name}\" of relation \"{table_name}\" does not exist"),
          ));
        };
        let old_col = col.clone();
        let mut set_not_null = false;
        let mut type_changed = false;
        match &action.detail {
          AlterActionDetail::SetDefault(expr) => {
            let default_sql = arena.expr(*expr).span().slice(sql);
            col.default_val = Some(OwnedDatum::Text(LocalHipStr::from(default_sql)));
          }
          AlterActionDetail::DropDefault => col.default_val = None,
          AlterActionDetail::SetNotNull => {
            if !old_col.not_null {
              col.not_null = true;
              set_not_null = true;
            }
          }
          AlterActionDetail::DropNotNull => col.not_null = false,
          AlterActionDetail::None => {
            if let Some(Node::Type(tn)) = action.definition.map(|id| arena.node(id)) {
              let (ty, elem, enum_type_oid, typmod) =
                resolve_column_type_node(engine, tn, arena, &resolve_enum)?;
              col.pg_type = ty;
              col.elem_type = elem;
              col.enum_type_oid = enum_type_oid;
              col.typmod = typmod;
              type_changed = col.pg_type != old_col.pg_type
                || col.elem_type != old_col.elem_type
                || col.enum_type_oid != old_col.enum_type_oid;
            } else if let Some(rest) = strip_kw_prefix(&action.tail, &["set", "data", "type"]) {
              let synth = format!("ALTER TABLE _t ALTER COLUMN _c TYPE {rest}");
              if let Ok(parsed_ty) = parse(&synth)
                && let Some(&stmt_id) = parsed_ty.stmt_li.first()
                && let Stmt::Alter(sub_alter) = parsed_ty.stmt(stmt_id)
                && let AlterObject::Table(sub_tbl) = &sub_alter.object
                && let Some(&sub_act_id) = parsed_ty.arena.list_slice(sub_tbl.action_li).first()
                && let Node::AlterAction(sub_act) = parsed_ty.arena.node(sub_act_id)
                && let Some(Node::Type(tn)) = sub_act.definition.map(|id| parsed_ty.arena.node(id))
              {
                let (ty, elem, enum_type_oid, typmod) =
                  resolve_column_type_node(engine, tn, &parsed_ty.arena, &resolve_enum)?;
                col.pg_type = ty;
                col.elem_type = elem;
                col.enum_type_oid = enum_type_oid;
                col.typmod = typmod;
                type_changed = col.pg_type != old_col.pg_type
                  || col.elem_type != old_col.elem_type
                  || col.enum_type_oid != old_col.enum_type_oid;
              }
            }
          }
          _ => {}
        }
        let new_col = col.clone();
        if set_not_null || type_changed {
          let mut scan_meta = embed.meta.clone();
          if let Some(slot) = scan_meta
            .column_li
            .iter_mut()
            .find(|column| column.col_id == old_col.col_id)
          {
            *slot = old_col;
          }
          exec_validate_column_rewrite(ColumnRewriteReq {
            engine,
            bridge,
            scan_meta: &scan_meta,
            target: &new_col,
            check_not_null: set_not_null,
            check_type: type_changed,
            budget,
          })
          .await?;
        }
        dirty = true;
      }
      AlterActionKind::AddColumn => {
        let Some(Node::Column(col_def)) = action.definition.map(|id| arena.node(id)) else {
          continue;
        };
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
        let col_name = col_def.name.as_str();
        let header = sql
          .get(action.span.start() as usize..col_def.span.start() as usize)
          .unwrap_or_default();
        // `ADD COLUMN IF NOT EXISTS` is a no-op when a live column already exists.
        if has_word_seq(header, &["if", "not", "exists"])
          && embed
            .meta
            .column_li
            .iter()
            .any(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(col_name))
        {
          continue;
        }
        if !col_name.is_empty() {
          if dirty {
            flush_alter_table_ext(engine, auth, &mut embed, budget).await?;
            dirty = false;
          }
          let (ty, elem_type, enum_type_oid, typmod) = match arena.node(col_def.type_name) {
            Node::Type(tn) => resolve_column_type_node(engine, tn, arena, &resolve_enum)?,
            _ => (SqlType::Text, None, None, -1),
          };
          let mut meta = ColumnMeta::new(next_col_id, col_name, ty);
          // Preserve the declared `bit(n)` / `varbit(n)` width so inserts and
          // index predicate evaluation keep the full bit string.
          meta.typmod = typmod;
          if let Some(elem) = elem_type {
            meta = meta.with_elem_type(elem);
          }
          meta.enum_type_oid = enum_type_oid;
          // Column constraints of the new definition carry the default and
          // nullability that later inserts depend on.
          apply_column_constraint_li(arena, col_def.constraint_li, sql, &mut meta);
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
          engine.catalog.kv.cache().remove(TableKey::new(
            auth.tenant_id,
            auth.db_id,
            embed.meta.schema_id,
            embed.meta.table_id,
          ));
          engine
            .catalog
            .table_store
            .borrow_mut()
            .remove(&embed.meta.table_id);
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
        } else if !has_word_seq(action_name_prefix(arena, sql, action), &["if", "exists"]) {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_COLUMN,
            format!("column \"{col_name}\" of relation \"{table_name}\" does not exist"),
          ));
        }
      }
      AlterActionKind::DropConstraint => {
        let cname = node_list_name(arena, action.name).unwrap_or_default();
        let before = embed.meta.constraint_li.len();
        embed
          .meta
          .constraint_li
          .retain(|c| !c.name.as_str().eq_ignore_ascii_case(&cname));
        if embed.meta.constraint_li.len() == before
          && !has_word_seq(action_name_prefix(arena, sql, action), &["if", "exists"])
        {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_OBJECT,
            format!("constraint \"{cname}\" of relation \"{table_name}\" does not exist"),
          ));
        }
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
            .catalog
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
        } else {
          return Err(pg_error(
            SQLSTATE_FEATURE_NOT_SUPPORTED,
            "unsupported RENAME clause",
          ));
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
            .catalog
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
          if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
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
            .catalog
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
          .kv
          .get_schema_ver(auth.tenant_id, auth.db_id, budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
          .map_or(0, |ver| ver.version);
        let mut fsm = begin_detach(&mut host, &mut part_dir, &path, fence_ts, budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
        match poll_detach(&mut host, &mut part_dir, &mut fsm, budget)
          .await
          .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
        {
          DetachPoll::Detached => {}
          DetachPoll::Draining { .. } => {
            // `schema_barrier` already blocks on the node-lease wake channel, so
            // a reported drain means convergence was not reached rather than a
            // timer that needs another probe.
            return Err(pg_error(
              SQLSTATE_LOCK_NOT_AVAILABLE,
              "partition detach did not converge",
            ));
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
          .catalog
          .dir
          .borrow()
          .table_by_id(auth.tenant_id, auth.db_id, embed.meta.table_id)
          .map(|entry| entry.meta.table_version)
        {
          embed.meta.table_version = persisted;
        }
        break;
      }
      _ => {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          format!("unsupported ALTER TABLE action: {}", text.trim()),
        ));
      }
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
  if let Some(slot) = engine.catalog.dir.borrow_mut().table_mut_in(
    auth.tenant_id,
    auth.db_id,
    target_schema,
    &target_name,
  ) {
    slot.meta = meta;
    // `DROP COLUMN` may have cleared the identity column; the resident
    // descriptor must drop it together with the persisted extension.
    slot.identity_col = identity_col;
  }
  Ok(())
}

type ResolvedColumnType = (SqlType, Option<SqlType>, Option<u32>, i32);

fn resolve_column_type_node<B: KvClient>(
  engine: &EngineCtx<B>,
  tn: &TypeName,
  arena: &AstArena<'_>,
  resolve_enum: &impl Fn(&[&str]) -> Option<u32>,
) -> PgResult<ResolvedColumnType> {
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
    let plugin_reg = engine.plugin.reg.borrow();
    let (base, elem, _) = column_type(arena, tn, Some(&plugin_reg))?;
    (base, elem)
  };
  Ok((base, elem, enum_type_oid, column_typmod(arena, tn, base)?))
}

fn action_name_prefix<'a>(arena: &AstArena<'_>, sql: &'a str, action: &AlterAction) -> &'a str {
  let Some(&name_id) = arena.list_slice(action.name).first() else {
    return "";
  };
  let start = action.span.start() as usize;
  let end = arena.node(name_id).span().start() as usize;
  sql.get(start..end).unwrap_or_default()
}

fn has_word_seq(text: &str, expected: &[&str]) -> bool {
  let words: Vec<&str> = text.split_whitespace().collect();
  words.windows(expected.len()).any(|window| {
    window
      .iter()
      .zip(expected)
      .all(|(word, want)| word.eq_ignore_ascii_case(want))
  })
}

fn strip_kw_prefix<'a>(text: &'a str, kw_li: &[&str]) -> Option<&'a str> {
  let mut rest = text.trim_start();
  for kw in kw_li {
    if rest.len() < kw.len() || !rest[..kw.len()].eq_ignore_ascii_case(kw) {
      return None;
    }
    let after = &rest[kw.len()..];
    if !after.is_empty() && !after.as_bytes()[0].is_ascii_whitespace() {
      return None;
    }
    rest = after.trim_start();
  }
  (!rest.is_empty()).then_some(rest)
}
