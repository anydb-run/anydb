//! Foreign keys on an existing table joining a partition tree.

use anydb_catalog::ForeignKeyMeta;
use ihash::{HashMap, HashMapExt};

use super::*;
use crate::sql::{
  ddl::alter_constraint::{inherit_fk, with_fk_read},
  dml_host::{
    constraint::{FkHistory, resolve_fk_target},
    scan::SCAN_PAGE,
  },
};

/// Reject cases where a single parent/child catalog commit cannot install every edge.
pub(super) fn check_attach_fk<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  parent: &TableMeta,
  child: &TableMeta,
) -> PgResult<()> {
  require_table_owner(ctx.auth, child.owner, &child.name, "attach partition")?;
  let (org, db) = (parent.org_id, parent.db_id);
  let tier = &ctx.engine.tier2;
  if tier.parent_of_child(org, db, child.table_id).is_some() {
    return Err(pg_error(
      SQLSTATE_WRONG_OBJECT_TYPE,
      format!("relation \"{}\" is already a partition", child.name),
    ));
  }
  if tier.is_partitioned(org, db, child.table_id) {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "attaching a partition tree with inherited foreign keys is not supported",
    ));
  }
  if parent.temporary != child.temporary || (child.temporary && child.schema_id != parent.schema_id)
  {
    return Err(pg_error(
      SQLSTATE_WRONG_OBJECT_TYPE,
      "partition persistence must match its parent",
    ));
  }
  if child.identity_col.is_some() {
    return Err(pg_error(
      "55000",
      "the new partition may not contain an identity column",
    ));
  }
  let mut child_col = HashMap::with_capacity(child.column_li.len());
  for col in child.column_li.iter().filter(|col| !col.dropped) {
    child_col.insert(col.name.as_str(), col);
  }
  for col in parent.column_li.iter().filter(|col| !col.dropped) {
    let Some(other) = child_col.remove(col.name.as_str()) else {
      return Err(pg_error(
        "42804",
        format!(
          "child table \"{}\" is missing column \"{}\"",
          child.name, col.name
        ),
      ));
    };
    if col.pg_type != other.pg_type
      || col.typmod != other.typmod
      || col.elem_type != other.elem_type
      || col.enum_type_oid != other.enum_type_oid
    {
      return Err(pg_error(
        "42804",
        format!(
          "child table \"{}\" has different type for column \"{}\"",
          child.name, col.name
        ),
      ));
    }
    if col.attgenerated != other.attgenerated {
      return Err(pg_error(
        "42804",
        format!(
          r#"column "{}" of partition "{}" has a different generation kind"#,
          col.name, child.name
        ),
      ));
    }
  }
  if let Some(name) = child_col.keys().next() {
    return Err(pg_error(
      "42804",
      format!(r#"column "{name}" is not present in the partitioned table"#),
    ));
  }
  Ok(())
}

fn equivalent(local: &ForeignKeyMeta, source: &ForeignKeyMeta, mapped: &[ColId]) -> bool {
  local.parent_oid.is_none()
    && local.ref_table_id == source.ref_table_id
    && local.col_li == mapped
    && local.ref_col_li == source.ref_col_li
    && local.match_type == source.match_type
    && local.on_update == source.on_update
    && local.on_delete == source.on_delete
    && local.deferrable == source.deferrable
    && local.initially_deferred == source.initially_deferred
}

/// Stage a private descriptor. Index backfill and routing validation can still fail.
pub(super) async fn stage_attach_fk<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  bridge: Option<&BridgeCtx<'_, B, P>>,
  parent: &mut EmbedTable,
  child: &EmbedTable,
  rows: &[ChildRowPair],
) -> PgResult<Box<EmbedTable>> {
  let mut staged = Box::new(child.clone());
  let check = bridge.is_none_or(BridgeCtx::foreign_key_checks);
  let unchecked = !check && !rows.is_empty();
  if unchecked {
    for con in parent
      .meta
      .constraint_li
      .iter_mut()
      .filter(|c| c.kind == ConstraintKind::ForeignKey && c.convalidated)
    {
      if parent
        .meta
        .foreign_key_li
        .iter()
        .any(|key| key.pg_oid == con.pg_oid.get() && key.parent_oid.is_some())
      {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "unchecked attachment cannot invalidate an ancestor foreign key",
        ));
      }
      con.convalidated = false;
    }
  }
  let root = &parent.meta;
  for source in &root.foreign_key_li {
    let con = root
      .constraint_li
      .iter()
      .find(|c| c.pg_oid.get() == source.pg_oid)
      .ok_or_else(|| internal("missing partition parent foreign key"))?;
    let fk = parent
      .fk_li
      .iter()
      .find(|fk| fk.name == source.name)
      .ok_or_else(|| internal("missing partition parent foreign key declaration"))?;
    let mapped: Vec<_> = source
      .col_li
      .iter()
      .map(|&id| map_parent_col_id(root, &child.meta, id))
      .collect();
    if check && con.convalidated && !rows.is_empty() {
      let (target, keys) = resolve_fk_target(ctx.engine, root, fk)?;
      if ctx
        .engine
        .tier2
        .partition_lineage(root.org_id, root.db_id, root.table_id)
        .any(|id| id == target.table_id)
      {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "cannot check a self-referencing partition before it is attached",
        ));
      }
      // Other connections can write unchecked rows, even under a previously valid local key.
      let mut history = FkHistory::new(ctx.engine, ctx.auth, &target, &keys)?;
      with_fk_read(ctx.engine, ctx.auth, bridge, ctx.budget, async |txn| {
        for page in rows.chunks(SCAN_PAGE as usize) {
          let values = page.iter().map(|(_, row)| {
            mapped
              .iter()
              .map(|id| {
                row
                  .iter()
                  .find(|(cid, _)| cid == id)
                  .map_or(OwnedDatum::Null, |(_, val)| val.clone())
              })
              .collect::<Vec<_>>()
          });
          history.validate_page(txn, &child.meta, fk, values).await?;
        }
        Ok(())
      })
      .await?;
    }
    // An equivalent local key retains its OID and name, and can be adopted only once.
    let binding = parent
      .fk_conindid_li
      .iter()
      .find(|&&(cid, ..)| cid == con.pg_oid.get())
      .map_or((0, false), |&(_, idx, is_pk)| (idx, is_pk));
    if let Some(local) = staged
      .meta
      .foreign_key_li
      .iter_mut()
      .find(|key| equivalent(key, source, &mapped))
    {
      let local_con = staged
        .meta
        .constraint_li
        .iter_mut()
        .find(|c| c.pg_oid.get() == local.pg_oid)
        .ok_or_else(|| internal("missing local foreign key constraint"))?;
      if local_con.conenforced != con.conenforced {
        return Err(pg_error(
          SQLSTATE_INVALID_OBJECT_DEFINITION,
          "foreign key enforceability conflicts with parent",
        ));
      }
      local.parent_oid = Some(con.pg_oid);
      local_con.convalidated = !unchecked && (con.convalidated || local_con.convalidated);
      if !staged
        .fk_conindid_li
        .iter()
        .any(|&(cid, ..)| cid == local.pg_oid)
      {
        staged
          .fk_conindid_li
          .push((local.pg_oid, binding.0, binding.1));
      }
    } else {
      inherit_fk(
        ctx,
        root,
        &mut staged,
        con,
        con.pg_oid,
        (fk, source, binding),
      )
      .await?;
    }
  }
  Ok(staged)
}
