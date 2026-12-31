//! CHECK, UNIQUE backfill and leaf propagation validation.

use anydb_base::DatabaseId;
use anydb_spi_tenant::TenantPlaneSpi;

use super::{
  foreign_key::validate_fk_existing_rows_for_ddl,
  resolve::{collect_target_meta_li, resolve_constraint_name, scan_rows_with_ctx},
  *,
};
use crate::{engine::OrgId, sql::dml_host::constraint::resolve_fk_target};

pub(super) async fn validate_check_expr_and_rows<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: CheckValidateReq<'_, '_, B, P>,
) -> PgResult<()> {
  let CheckValidateReq {
    engine,
    auth,
    bridge,
    parent_meta,
    con_name,
    expr_sql,
    validate_rows,
    is_partitioned,
    budget,
  } = req;
  let pl_host = bridge
    .and_then(|b| b.routine_host())
    .ok_or_else(|| internal("CHECK constraint validation requires a live execution context"))?;
  // Always compile-check the expression even on an empty or NOT VALID table so
  // bad column references and type errors fail cleanly at ALTER TABLE time.
  let probe_img = RowImage::new(vec![OwnedDatum::Null; parent_meta.column_li.len()]);
  pl_host
    .eval_row_expr(parent_meta, expr_sql, None, Some(&probe_img))
    .map_err(pl_diag_err)?;
  if !validate_rows {
    return Ok(());
  }

  let target_meta_li = collect_target_meta_li(engine, auth, parent_meta, is_partitioned);
  for target_meta in &target_meta_li {
    let store =
      TableStore::new(target_meta.clone(), handle_col(target_meta)).map_err(store_diag)?;
    let full_proj = store.full_projection();
    let row_li = scan_rows_with_ctx(engine, bridge, &store, &full_proj, budget).await?;
    for (_, val_li) in &row_li {
      let mut img_val_li = Vec::with_capacity(target_meta.column_li.len());
      for col in &target_meta.column_li {
        if col.dropped {
          img_val_li.push(OwnedDatum::Null);
        } else {
          let val = val_li
            .iter()
            .find(|(cid, _)| *cid == col.col_id)
            .map_or(OwnedDatum::Null, |(_, datum)| datum.clone());
          img_val_li.push(val);
        }
      }
      let img = RowImage::new(img_val_li);
      let ok = pl_host
        .eval_row_expr(target_meta, expr_sql, None, Some(&img))
        .map_err(pl_diag_err)?;
      if matches!(ok, OwnedDatum::Bool(false)) {
        return Err(Box::new(
          PgDiag::new(
            SQLSTATE_CHECK_VIOLATION,
            format!(
              "check constraint \"{con_name}\" of relation \"{}\" is violated by some row",
              target_meta.name.as_str()
            ),
          )
          .with_table(target_meta.name.as_str())
          .with_constraint(con_name),
        ));
      }
    }
  }
  Ok(())
}

pub(super) async fn backfill_unique_index_in_txn<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: UniqueBackfillReq<'_, '_, B, P>,
) -> PgResult<()> {
  let UniqueBackfillReq {
    engine,
    auth,
    bridge,
    parent_meta,
    target_meta_li,
    parent_index,
    is_partitioned,
    rollback,
    budget,
  } = req;
  let Some(bridge) = bridge else {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "explicit transaction backfill missing active bridge",
    ));
  };
  let mut scanned_li = Vec::with_capacity(target_meta_li.len());
  for target_meta in target_meta_li {
    let store =
      TableStore::new(target_meta.clone(), handle_col(target_meta)).map_err(store_diag)?;
    let full_proj = store.full_projection();
    let row_li = scan_rows_with_ctx(engine, Some(bridge), &store, &full_proj, budget).await?;
    let target_idx = if target_meta.table_id == parent_meta.table_id {
      parent_index.clone()
    } else {
      remap_index_for_child(parent_meta, target_meta, parent_index, None)?
    };
    validate_unique_index_row_li(
      target_meta,
      &store,
      &target_idx,
      parent_index.name.as_str(),
      &row_li,
    )?;
    scanned_li.push((target_meta.clone(), store, row_li, target_idx));
  }

  for (target_meta, store, row_li, mut target_idx) in scanned_li {
    if !row_li.is_empty() {
      let spec = compile_index_spec(&target_meta, &target_idx)?;
      let mut seen: HashSet<Vec<u8>> = HashSet::default();
      let mut txn = bridge.txn.lease().map_err(store_diag)?;
      for (raw_key, val_li) in &row_li {
        let handle = store.decode_row_handle(raw_key).map_err(store_diag)?;
        let idx_row = index_row_from_val_li(val_li);
        let Some(entry) = spec
          .entry(&idx_row, &handle)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?
        else {
          continue;
        };
        if !seen.insert(entry.key.clone()) {
          return Err(pg_error(
            SQLSTATE_UNIQUE_VIOLATION,
            format!(
              "could not create unique index \"{}\"",
              parent_index.name.as_str()
            ),
          ));
        }
        txn.put(&entry.key, &entry.value).map_err(store_diag)?;
      }
    }
    if is_partitioned && target_meta.table_id != parent_meta.table_id {
      let Some(mut child_embed) = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          target_meta.table_id,
        )
        .cloned()
      else {
        continue;
      };
      let (child_idx_id, child_pg_oid) =
        alloc_child_index_id(engine, auth, &child_embed.meta, 0, budget).await?;
      target_idx.index_id = child_idx_id;
      target_idx.pg_oid = child_pg_oid;
      target_idx.state = IndexState::Public;
      child_embed.meta.index_li.push(target_idx);
      rollback
        .publish_child(engine, auth, child_embed, budget)
        .await?;
    }
  }
  Ok(())
}

pub(super) async fn propagate_constraint_to_leaves<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: LeafPropagateReq<'_, B, P>,
) -> PgResult<()> {
  let LeafPropagateReq {
    engine,
    auth,
    parent_meta,
    con,
    rollback,
    budget,
  } = req;
  let target_meta_li = collect_target_meta_li(engine, auth, parent_meta, true);
  for child_meta in target_meta_li {
    if child_meta.table_id == parent_meta.table_id {
      continue;
    }
    let Some(mut child_embed) = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_meta.table_id,
      )
      .cloned()
    else {
      continue;
    };
    if !child_embed
      .meta
      .constraint_li
      .iter()
      .any(|c| c.name.as_str() == con.name.as_str())
    {
      let pg_oid = engine
        .alloc_nonzero_oid(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          budget,
        )
        .await
        .map_err(store_diag)?;
      let remapped = remap_constraint_for_child(parent_meta, &child_embed.meta, con, pg_oid);
      child_embed.meta.constraint_li.push(remapped);
    }
    if con.kind == ConstraintKind::NotNull
      && let Some(&parent_cid) = con.col_li.first()
    {
      let child_cid = map_parent_col_id(parent_meta, &child_embed.meta, parent_cid);
      if let Some(col) = child_embed
        .meta
        .column_li
        .iter_mut()
        .find(|col| col.col_id == child_cid)
      {
        col.not_null = true;
      }
    }
    rollback
      .publish_child(engine, auth, child_embed, budget)
      .await?;
  }
  Ok(())
}

pub(super) async fn apply_pk_to_child<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  req: ChildPkApplyReq<'_, B, P>,
) -> PgResult<()> {
  let ChildPkApplyReq {
    engine,
    auth,
    parent_meta,
    child_embed,
    pk_con,
    child_pk_col_li,
    budget,
  } = req;
  for cid in child_pk_col_li {
    if let Some(col) = child_embed
      .meta
      .column_li
      .iter_mut()
      .find(|col| col.col_id == *cid)
    {
      col.not_null = true;
    }
    let has_nn = child_embed
      .meta
      .constraint_li
      .iter()
      .any(|c| c.kind == ConstraintKind::NotNull && c.col_li == slice::from_ref(cid));
    if !has_nn {
      let col_name = child_embed
        .meta
        .column(*cid)
        .map_or("col", |c| c.name.as_str())
        .to_owned();
      let nn_name = resolve_constraint_name(
        engine,
        auth,
        &child_embed.meta,
        None,
        &format!("{}_{}_not_null", child_embed.meta.name.as_str(), col_name),
        false,
      )?;
      let nn_oid = engine
        .alloc_nonzero_oid(
          OrgId::new(auth.tenant_id.get()),
          DatabaseId::new(auth.db_id.get()),
          budget,
        )
        .await
        .map_err(store_diag)?;
      child_embed.meta.constraint_li.push(ConstraintMeta {
        name: LocalHipStr::from(nn_name.as_str()),
        pg_oid: nn_oid,
        kind: ConstraintKind::NotNull,
        conenforced: true,
        conperiod: false,
        convalidated: true,
        col_li: vec![*cid],
        expr_raw: None,
      });
    }
  }
  let pg_oid = engine
    .alloc_nonzero_oid(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      budget,
    )
    .await
    .map_err(store_diag)?;
  let remapped = remap_constraint_for_child(parent_meta, &child_embed.meta, pk_con, pg_oid);
  child_embed.meta.constraint_li.push(remapped);
  Ok(())
}

/// Validates existing rows of one `NOT VALID` CHECK or FOREIGN KEY constraint.
pub(in super::super) async fn exec_validate_constraint<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  req: ValidateConstraintReq<'_, '_, B, P>,
) -> PgResult<()> {
  let ValidateConstraintReq {
    ctx,
    bridge,
    action,
    embed,
    dirty,
    rollback,
  } = req;
  let DdlCtx {
    engine,
    auth,
    arena,
    budget,
    ..
  } = *ctx;
  let cname = node_list_name(arena, action.name)?;
  if cname.is_empty() {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "VALIDATE CONSTRAINT requires a constraint name",
    ));
  }
  let Some(index) = embed
    .meta
    .constraint_li
    .iter()
    .position(|con| con.name.as_str() == cname)
  else {
    return Err(pg_error(
      SQLSTATE_UNDEFINED_OBJECT,
      format!(
        "constraint \"{cname}\" of relation \"{}\" does not exist",
        embed.meta.name.as_str()
      ),
    ));
  };
  let con = embed.meta.constraint_li[index].clone();
  if !con.conenforced {
    return Err(pg_error("55000", "cannot validate NOT ENFORCED constraint"));
  }
  // Another connection may have written unchecked rows since the last validation.
  if con.convalidated && con.kind != ConstraintKind::ForeignKey {
    return Ok(());
  }
  let is_partitioned = engine.tier2.is_partitioned(
    OrgId::new(auth.tenant_id.get()),
    DatabaseId::new(auth.db_id.get()),
    embed.meta.table_id,
  );
  match con.kind {
    ConstraintKind::Check => {
      let expr_sql = con
        .expr_raw
        .as_deref()
        .and_then(|raw| from_utf8(raw).ok())
        .ok_or_else(|| {
          pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!("constraint \"{cname}\" has no stored CHECK expression"),
          )
        })?;
      validate_check_expr_and_rows(CheckValidateReq {
        engine,
        auth,
        bridge,
        parent_meta: &embed.meta,
        con_name: con.name.as_str(),
        expr_sql,
        validate_rows: true,
        is_partitioned,
        budget,
      })
      .await?;
    }
    ConstraintKind::ForeignKey => {
      // Both CREATE and ALTER persist this declaration. The statement must
      // resolve the same parent and key as a regular child-row write.
      let fk = embed
        .fk_li
        .iter()
        .find(|fk| fk.name == con.name)
        .ok_or_else(|| {
          pg_error(
            SQLSTATE_INTERNAL_ERROR,
            format!("foreign key \"{cname}\" has no declaration"),
          )
        })?;
      let (ref_meta, ref_col_li) = resolve_fk_target(engine, &embed.meta, fk)?;
      validate_fk_existing_rows_for_ddl(FkExistingReq {
        engine,
        auth,
        bridge,
        parent_meta: &embed.meta,
        fk,
        ref_meta: &ref_meta,
        ref_col_li: &ref_col_li,
        is_partitioned,
        budget,
      })
      .await?;
    }
    _ => {
      return Err(pg_error(
        "42809",
        format!(
          "cannot validate constraint \"{cname}\" of relation \"{}\"",
          embed.meta.name.as_str()
        ),
      ));
    }
  }
  if con.convalidated {
    return Ok(());
  }
  embed.meta.constraint_li[index].convalidated = true;
  *dirty = true;
  if is_partitioned && con.kind == ConstraintKind::ForeignKey {
    change_partition_fk(ctx, &embed.meta, &con, FkChange::Validate, rollback).await?;
  } else if is_partitioned {
    mark_check_validated_on_leaves(
      engine,
      auth,
      &embed.meta,
      con.name.as_str(),
      rollback,
      budget,
    )
    .await?;
  }
  Ok(())
}

async fn mark_check_validated_on_leaves<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  parent_meta: &TableMeta,
  con_name: &str,
  rollback: &mut AlterRollbackState,
  budget: TimeoutBudget,
) -> PgResult<()> {
  for child_meta in collect_target_meta_li(engine, auth, parent_meta, true) {
    if child_meta.table_id == parent_meta.table_id {
      continue;
    }
    let Some(mut child_embed) = engine
      .catalog
      .dir
      .borrow()
      .table_by_id(
        OrgId::new(auth.tenant_id.get()),
        DatabaseId::new(auth.db_id.get()),
        child_meta.table_id,
      )
      .cloned()
    else {
      continue;
    };
    let Some(child_con) = child_embed
      .meta
      .constraint_li
      .iter_mut()
      .find(|con| con.kind == ConstraintKind::Check && con.name.as_str() == con_name)
    else {
      continue;
    };
    if child_con.convalidated {
      continue;
    }
    child_con.convalidated = true;
    rollback
      .publish_child(engine, auth, child_embed, budget)
      .await?;
  }
  Ok(())
}
