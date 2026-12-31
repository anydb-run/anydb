//! A partition constraint follows the direct parent OID even after a rename.

use core::num::NonZeroU32;

use super::*;

pub(super) enum FkChange<'a> {
  Add(&'a ForeignKey, &'a ForeignKeyMeta, (u32, bool)),
  Validate,
  Drop,
}

pub(in super::super) async fn drop_fk_copies<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &DdlCtx<'_, '_, B, P>,
  table: &TableMeta,
  con: &ConstraintMeta,
  rollback: &mut AlterRollbackState,
) -> PgResult<()> {
  let fk = table
    .foreign_key_li
    .iter()
    .find(|fk| fk.pg_oid == con.pg_oid.get())
    .ok_or_else(|| internal("foreign key missing constraint metadata"))?;
  if fk.parent_oid.is_some() {
    return Err(pg_error(
      "42P16",
      format!(
        "cannot drop inherited constraint \"{}\" of relation \"{}\"",
        con.name, table.name
      ),
    ));
  }
  change_partition_fk(ctx, table, con, FkChange::Drop, rollback).await
}

pub(in super::super) fn remove_fk(table: &mut EmbedTable, oid: NonZeroU32, name: &str) {
  table.meta.constraint_li.retain(|con| con.pg_oid != oid);
  table
    .meta
    .foreign_key_li
    .retain(|fk| fk.pg_oid != oid.get());
  table.fk_li.retain(|fk| fk.name.as_str() != name);
  table
    .fk_conindid_li
    .retain(|&(con_oid, ..)| con_oid != oid.get());
}

pub(super) async fn change_partition_fk<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &DdlCtx<'_, '_, B, P>,
  root: &TableMeta,
  con: &ConstraintMeta,
  change: FkChange<'_>,
  rollback: &mut AlterRollbackState,
) -> PgResult<()> {
  let DdlCtx {
    engine,
    auth,
    budget,
    ..
  } = *ctx;
  let (org, db) = (root.org_id, root.db_id);
  let mut stack = vec![(root.table_id, con.pg_oid)];
  while let Some((parent_id, parent_oid)) = stack.pop() {
    for route in engine.tier2.partition_child_li(org, db, parent_id) {
      let id = TableId::new(route.table_id);
      let mut child = engine
        .catalog
        .dir
        .borrow()
        .table_by_id(org, db, id)
        .cloned()
        .ok_or_else(|| internal("missing partition descriptor"))?;
      let child_oid = if let FkChange::Add(fk, meta, binding) = change {
        inherit_fk(ctx, root, &mut child, con, parent_oid, (fk, meta, binding)).await?
      } else {
        let Some(key) = child
          .meta
          .foreign_key_li
          .iter()
          .find(|fk| fk.parent_oid == Some(parent_oid))
        else {
          continue;
        };
        let copy = child
          .meta
          .constraint_li
          .iter_mut()
          .find(|c| c.pg_oid.get() == key.pg_oid)
          .ok_or_else(|| internal("missing partition foreign key constraint"))?;
        let oid = copy.pg_oid;
        if matches!(change, FkChange::Drop) {
          let name = copy.name.clone();
          remove_fk(&mut child, oid, &name);
        } else {
          copy.convalidated = true;
        }
        oid
      };
      if engine.tier2.is_partitioned(org, db, id) {
        stack.push((id, child_oid));
      }
      rollback.publish_child(engine, auth, child, budget).await?;
    }
  }
  Ok(())
}

/// Give a new copy its own name and OID. A same-named local constraint stays intact.
pub(in super::super) async fn inherit_fk<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &DdlCtx<'_, '_, B, P>,
  root: &TableMeta,
  child: &mut EmbedTable,
  con: &ConstraintMeta,
  parent_oid: NonZeroU32,
  source: (&ForeignKey, &ForeignKeyMeta, (u32, bool)),
) -> PgResult<NonZeroU32> {
  let DdlCtx {
    engine,
    auth,
    budget,
    ..
  } = *ctx;
  let (org, db) = (root.org_id, root.db_id);
  let (fk, meta, binding) = source;
  let name = resolve_constraint_name(engine, auth, &child.meta, None, &con.name, false)?;
  let oid = engine
    .alloc_nonzero_oid(org, db, budget)
    .await
    .map_err(store_diag)?;
  let mut copy = remap_constraint_for_child(root, &child.meta, con, oid);
  copy.name = LocalHipStr::from(name);
  let mut key = meta.clone();
  key.pg_oid = oid.get();
  key.parent_oid = Some(parent_oid);
  key.name = copy.name.clone();
  key.col_li.clone_from(&copy.col_li);
  let mut decl = fk.clone();
  decl.name = copy.name.clone();
  decl.col_li.clone_from(&copy.col_li);
  child.meta.constraint_li.push(copy);
  child.meta.foreign_key_li.push(key);
  child.fk_li.push(decl);
  child.fk_conindid_li.push((oid.get(), binding.0, binding.1));
  Ok(oid)
}
