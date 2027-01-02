//! ATTACH PARTITION action handler.

#[path = "attach_shadow.rs"]
mod attach_shadow;

use anydb_base::DatabaseId;
use anydb_spi_tenant::TenantPlaneSpi;
use attach_shadow::{
  ShadowPopulateReq, check_attach_common, enqueue_shadow_gc, populate_shadow_partition,
};

use super::{
  attach_check::{
    AttachBoundReq, AttachIndexReq, AttachValidateReq, backfill_attached_child_index_li,
    index_signature_matches, validate_attach_bound_row_li, validate_attach_child_row_li,
  },
  attach_fk::{check_attach_fk, stage_attach_fk},
  *,
};
use crate::{
  engine::OrgId,
  sql::ddl::alter_constraint::{rekey_shadow_ext_after_attach, with_fk_read},
};

pub(super) async fn attach_partition<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  bridge: Option<&BridgeCtx<'_, B, P>>,
  action: &AlterAction,
  table_name: &str,
  embed: &mut EmbedTable,
  dirty: &mut bool,
) -> PgResult<ActionFlow> {
  let DdlCtx {
    engine,
    auth,
    arena,
    sql: _,
    search_li,
    budget,
    temp_owner: _,
  } = *ctx;
  let AlterActionDetail::AttachPartition { child, bound } = &action.detail else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "ATTACH PARTITION requires a child relation and bound",
    ));
  };
  let Some(bound) = bound else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "ALTER TABLE ... ATTACH PARTITION requires a bound",
    ));
  };
  if bridge.is_some_and(|b| b.explicit_txn) {
    return Err(pg_error(
      SQLSTATE_ACTIVE_SQL_TRANSACTION,
      "ALTER TABLE ... ATTACH PARTITION cannot run inside a transaction block",
    ));
  }
  let child_parts = node_list_part_li(arena, *child);
  let raw_child_name = child_parts.join(".");
  {
    if *dirty {
      flush_alter_table_ext(engine, auth, embed, budget).await?;
      *dirty = false;
    }
    let parent_meta = embed.meta.clone();
    let (child_schema_id, child_name) =
      resolve_object_schema(engine, auth, &child_parts, search_li, |sid, name| {
        engine
          .catalog
          .dir
          .borrow()
          .table_in(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            sid,
            name,
          )
          .is_some()
      })
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{raw_child_name}\" does not exist"),
        )
      })?;
    let mut child_embed = engine
      .catalog
      .dir
      .borrow()
      .table_in(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_schema_id,
        &child_name,
      )
      .cloned()
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{raw_child_name}\" does not exist"),
        )
      })?;
    if child_embed.meta.table_id == parent_meta.table_id {
      return Err(pg_error(
        SQLSTATE_INVALID_OBJECT_DEFINITION,
        format!("cannot attach table \"{table_name}\" as a partition of itself"),
      ));
    }
    check_attach_common(ctx, &parent_meta, &child_embed.meta).await?;
    let has_fk = !parent_meta.foreign_key_li.is_empty();
    if has_fk {
      check_attach_fk(ctx, &parent_meta, &child_embed.meta)?;
    }
    let mut part_dir = engine
      .tier2
      .partition_directory(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        parent_meta.table_id,
      )
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_INVALID_OBJECT_DEFINITION,
          format!("table \"{table_name}\" is not partitioned"),
        )
      })?;
    if part_dir.root().part_li().iter().any(|part| {
      part.meta.table_id == child_embed.meta.table_id.get() || part.meta.name.as_str() == child_name
    }) {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_OBJECT,
        format!("partition \"{child_name}\" is already attached to \"{table_name}\""),
      ));
    }
    let key_kind_li = engine
      .tier2
      .part_snapshot_for_table(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        parent_meta.table_id.get(),
      )
      .map(|snap| snap.key_kind_li)
      .unwrap_or_default();
    let bound = part_bound_from_ast(arena, bound, &key_kind_li)?;
    let candidate = Partition::new(
      PartitionMeta::new(
        child_name.clone(),
        child_embed.meta.table_id.get(),
        child_embed.meta.phys_table_id,
      )
      .with_tier_policy(TierPolicy::HOT_ONLY),
      bound.clone(),
    );
    // Pre-validate partition bounds, overlaps, default-partition collisions,
    // and existing child rows before performing any catalog or storage mutation.
    part_dir
      .validate_attach(&[], &candidate)
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    if !candidate.bound.is_default()
      && let Some(default_part) = part_dir.root().default_part()
    {
      let pre_host = EmbedPartitionHost::new(
        engine,
        auth.tenant_id.get(),
        auth.db_id.get(),
        embed.meta.table_id.get(),
      );
      if pre_host
        .scan_matching_any(
          default_part.meta.phys_table_id,
          slice::from_ref(&candidate.bound),
          budget,
        )
        .await
        .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?
        != 0
      {
        let err = PartError::PartitionOverlap {
          existing: default_part.meta.name.clone(),
          incoming: candidate.meta.name.clone(),
        };
        return Err(pg_error(err.sqlstate(), err.to_string()));
      }
    }
    let old_child_meta = child_embed.meta.clone();
    for parent_idx in &parent_meta.index_li {
      if let Some(existing) = child_embed
        .meta
        .index_li
        .iter()
        .find(|child_idx| child_idx.name.as_str() == parent_idx.name.as_str())
        && !index_signature_matches(&parent_meta, &child_embed.meta, parent_idx, existing)
      {
        return Err(pg_error(
          SQLSTATE_INVALID_OBJECT_DEFINITION,
          format!(
            "index \"{}\" on child table \"{}\" does not match the parent index definition",
            parent_idx.name.as_str(),
            child_embed.meta.name.as_str()
          ),
        ));
      }
    }
    let old_child_store =
      TableStore::new(old_child_meta.clone(), handle_col(&old_child_meta)).map_err(store_diag)?;
    let full_proj = old_child_store.full_projection();
    let child_row_li = if has_fk {
      with_fk_read(engine, auth, bridge, budget, async |txn| {
        scan_table_all(txn, &old_child_store, &full_proj).await
      })
      .await?
    } else {
      let mut aux = engine.begin_aux_txn(budget).await.map_err(engine_diag)?;
      scan_table_all(&mut aux, &old_child_store, &full_proj).await?
    };
    let part_key_col_li = engine
      .tier2
      .partition_key_col_li(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        parent_meta.table_id,
      )
      .unwrap_or_default();
    validate_attach_bound_row_li(AttachBoundReq {
      part_dir: &part_dir,
      parent_meta: &parent_meta,
      child_meta: &child_embed.meta,
      part_key_col_li: &part_key_col_li,
      bound: &bound,
      child_row_li: &child_row_li,
    })?;
    validate_attach_child_row_li(AttachValidateReq {
      bridge,
      parent_meta: &parent_meta,
      child_meta: &mut child_embed.meta,
      child_row_li: &child_row_li,
    })?;
    let old_pk_col_li: Option<Vec<ColId>> = old_child_meta
      .constraint_li
      .iter()
      .find(|c| c.kind == ConstraintKind::PrimaryKey)
      .map(|c| c.col_li.clone());
    let staged = if has_fk {
      Some(stage_attach_fk(ctx, bridge, embed, &child_embed, &child_row_li).await?)
    } else {
      None
    };
    let mut shadow_embed = staged.unwrap_or_else(|| Box::new(child_embed.clone()));
    let mut added_pk_col_li: Option<Vec<ColId>> = None;
    for parent_con in &parent_meta.constraint_li {
      if parent_con.conenforced
        && matches!(
          parent_con.kind,
          ConstraintKind::Check | ConstraintKind::PrimaryKey | ConstraintKind::Unique
        )
        && !shadow_embed
          .meta
          .constraint_li
          .iter()
          .any(|c| c.name.as_str() == parent_con.name.as_str())
      {
        let pg_oid = engine
          .alloc_nonzero_oid(
            OrgId::new(auth.tenant_id.get()),
            DatabaseId::new(auth.db_id.get()),
            budget,
          )
          .await
          .map_err(store_diag)?;
        let remapped =
          remap_constraint_for_child(&parent_meta, &shadow_embed.meta, parent_con, pg_oid);
        if remapped.kind == ConstraintKind::PrimaryKey {
          added_pk_col_li = Some(remapped.col_li.clone());
        }
        shadow_embed.meta.constraint_li.push(remapped);
      }
    }

    let mut min_next_id = 0;
    let mut missing_btree_li: Vec<IndexMeta> = Vec::new();
    let mut missing_ext_li: Vec<IndexMeta> = Vec::new();
    for parent_idx in &parent_meta.index_li {
      if shadow_embed
        .meta
        .index_li
        .iter()
        .any(|c| index_signature_matches(&parent_meta, &shadow_embed.meta, parent_idx, c))
        || missing_btree_li
          .iter()
          .chain(missing_ext_li.iter())
          .any(|r| r.name.as_str() == parent_idx.name.as_str())
      {
        continue;
      }
      let (idx_id, pg_oid) =
        alloc_child_index_id(engine, auth, &shadow_embed.meta, min_next_id, budget).await?;
      min_next_id = idx_id.get();
      let mut remapped = remap_index_for_child(
        &parent_meta,
        &shadow_embed.meta,
        parent_idx,
        Some((idx_id, pg_oid)),
      )?;
      if remapped.is_btree() {
        remapped.state = IndexState::Public;
        missing_btree_li.push(remapped);
      } else {
        remapped.state = IndexState::Absent;
        missing_ext_li.push(remapped);
      }
    }

    let needs_rekey = added_pk_col_li.is_some()
      && old_pk_col_li.as_deref() != added_pk_col_li.as_deref()
      && !child_row_li.is_empty();
    let needs_shadow = needs_rekey || (!missing_btree_li.is_empty() && !child_row_li.is_empty());
    shadow_embed.meta.index_li.extend(missing_btree_li);

    let mut shadow_phys_id: Option<i64> = None;
    let mut handle_pair_li: Vec<(Handle, Handle)> = Vec::new();
    if needs_shadow {
      let pk_arg = needs_rekey.then_some(added_pk_col_li.as_deref()).flatten();
      let (phys_id, pairs) = populate_shadow_partition(
        engine,
        auth,
        ShadowPopulateReq {
          old_store: &old_child_store,
          shadow_meta: &mut shadow_embed.meta,
          new_pk_col_li: pk_arg,
          row_li: &child_row_li,
        },
        budget,
      )
      .await?;
      shadow_phys_id = Some(phys_id);
      handle_pair_li = pairs;
    }

    let mut candidate = candidate;
    candidate.meta.phys_table_id = shadow_embed.meta.phys_table_id;

    let mut host = EmbedPartitionHost::new(
      engine,
      auth.tenant_id.get(),
      auth.db_id.get(),
      embed.meta.table_id.get(),
    );
    if has_fk || shadow_embed.meta != old_child_meta {
      host = host.with_attached_fk(embed, shadow_embed.clone());
    }
    if shadow_phys_id.is_some() {
      host = host.with_retired_phys(old_child_meta.phys_table_id);
    }
    if let Err(err) = part_dir.attach(&mut host, &[], candidate, budget).await {
      if let Some(phys_id) = shadow_phys_id {
        enqueue_shadow_gc(engine, auth, phys_id, budget).await;
      }
      return Err(pg_error(err.sqlstate(), err.to_string()));
    }

    if needs_rekey {
      rekey_shadow_ext_after_attach(
        engine,
        auth,
        &shadow_embed.meta,
        &child_row_li,
        &handle_pair_li,
        budget,
      )
      .await?;
    }
    if !missing_ext_li.is_empty() {
      let mut attached_child = match engine.catalog.dir.borrow().table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        shadow_embed.meta.table_id,
      ) {
        Some(entry) => entry.clone(),
        None => *shadow_embed,
      };
      missing_ext_li.sort_by_key(|idx| idx.index_id);
      backfill_attached_child_index_li(AttachIndexReq {
        engine,
        auth,
        parent_meta: &parent_meta,
        child_embed: &mut attached_child,
        missing_idx_li: missing_ext_li,
        budget,
      })
      .await?;
    }
    engine.tier2.store_partition_directory(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      embed.meta.table_id,
      part_dir,
    );
    if let Some(persisted) = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        embed.meta.table_id,
      )
      .map(|entry| entry.meta.table_version)
    {
      embed.meta.table_version = persisted;
    }
    Ok(ActionFlow::Stop)
  }
}
