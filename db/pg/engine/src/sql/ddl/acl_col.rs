//! Column-level `GRANT` / `REVOKE` resolution and table-revoke cascade helpers.

use anydb_base::DatabaseId;
use anydb_pg_parser::{GrantObject, GrantStmt};
use anydb_spi_kv::KvStore;

use super::{
  acl_owner::build_acl_delta_li,
  context::{DdlCtx, node_id_part_li, resolve_object_schema},
  prelude::*,
};
use crate::{
  catalog_store::{AclWriteSpec, AclWriteTarget},
  engine::{
    OrgId, PRIV_COLUMN_ALL, PRIV_INSERT, PRIV_REFERENCES, PRIV_SELECT, PRIV_UPDATE, RoleId,
    TableAclUpdate,
  },
};

/// Maps one column-scoped privilege keyword to its ACL bitmap.
pub(super) fn parse_col_priv_bits(name: &str) -> PgResult<u16> {
  match name.to_ascii_lowercase().as_str() {
    "all" | "all privileges" => Ok(PRIV_COLUMN_ALL),
    "select" => Ok(PRIV_SELECT),
    "insert" => Ok(PRIV_INSERT),
    "update" => Ok(PRIV_UPDATE),
    "references" => Ok(PRIV_REFERENCES),
    _ => Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      format!("invalid privilege type \"{name}\" for column"),
    )),
  }
}

/// Appends column-level `AclWriteSpec` entries for explicit `priv (col, ...)`
/// clauses and for PG table-level `REVOKE` cascading onto column ACLs.
pub(super) fn append_col_grant_specs<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  grant: &GrantStmt,
  grantee_id_li: &[RoleId],
  caller_role_li: &[RoleId],
  table_revoke_li: &[(TableId, u16, bool)],
  spec_li: &mut Vec<AclWriteSpec>,
) -> PgResult<()> {
  let org_id = OrgId::new(ctx.auth.tenant_id.get());
  let db_id = DatabaseId::new(ctx.auth.db_id.get());

  if grant.revoke && !grantee_id_li.is_empty() {
    let acl = ctx.engine.catalog.acl.borrow();
    for &(table_id, priv_bits, match_any) in table_revoke_li {
      let col_bits = priv_bits & PRIV_COLUMN_ALL;
      if col_bits == 0 {
        continue;
      }
      for col_id in acl.table_col_acl_ids(org_id, db_id, table_id) {
        let delta_li = build_acl_delta_li(
          grantee_id_li,
          RoleId::new(ctx.auth.principal_id.get()),
          caller_role_li,
          col_bits,
          grant,
          match_any,
        );
        spec_li.push(AclWriteSpec {
          target: AclWriteTarget::Column {
            org_id,
            db_id,
            table_id,
            col_id,
          },
          update: TableAclUpdate::DeltaList(delta_li),
        });
      }
    }
  }

  if grant.col_privilege_li.is_empty() {
    return Ok(());
  }
  if grant.all_in_schema.is_some()
    || !matches!(
      grant.object,
      Some(GrantObject::Table | GrantObject::Generic)
    )
  {
    return Err(pg_error(
      SQLSTATE_FEATURE_NOT_SUPPORTED,
      "column privileges are only supported on tables",
    ));
  }

  let mut parsed_li: Vec<(u16, &[String])> = Vec::with_capacity(grant.col_privilege_li.len());
  for col_priv in &grant.col_privilege_li {
    let bits = parse_col_priv_bits(&col_priv.privilege)?;
    parsed_li.push((bits, &col_priv.col_li));
  }

  for &id in ctx.arena.list_slice(grant.object_li) {
    let part_li = node_id_part_li(ctx.arena, id);
    let name = part_li.last().map_or("", String::as_str);
    let Some((sid, tname)) =
      resolve_object_schema(ctx.engine, ctx.auth, &part_li, ctx.search_li, |sid, rel| {
        ctx
          .engine
          .catalog
          .dir
          .borrow()
          .table_in(org_id, db_id, sid, rel)
          .is_some()
      })
    else {
      return Err(pg_error(
        SQLSTATE_UNDEFINED_TABLE,
        format!("relation \"{name}\" does not exist"),
      ));
    };
    let meta = {
      let dir = ctx.engine.catalog.dir.borrow();
      let Some(embed) = dir.table_in(org_id, db_id, sid, &tname) else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{name}\" does not exist"),
        ));
      };
      embed.meta.clone()
    };

    let mut per_col: Vec<(ColId, u16)> = Vec::new();
    for &(bits, col_names) in &parsed_li {
      for col_name in col_names {
        let Some(col) = meta
          .column_li
          .iter()
          .find(|col| !col.dropped && col.name.as_str() == col_name.as_str())
        else {
          return Err(pg_error(
            SQLSTATE_UNDEFINED_COLUMN,
            format!(
              "column \"{col_name}\" of relation \"{}\" does not exist",
              meta.name.as_str()
            ),
          ));
        };
        if let Some((_, cur)) = per_col.iter_mut().find(|(cid, _)| *cid == col.col_id) {
          *cur |= bits;
        } else {
          per_col.push((col.col_id, bits));
        }
      }
    }

    for (col_id, bits) in per_col {
      let match_any = authorize_col_grant(ctx, caller_role_li, &meta, col_id, bits, grant.revoke)?;
      if grantee_id_li.is_empty() || bits == 0 {
        continue;
      }
      let delta_li = build_acl_delta_li(
        grantee_id_li,
        RoleId::new(ctx.auth.principal_id.get()),
        caller_role_li,
        bits,
        grant,
        match_any,
      );
      spec_li.push(AclWriteSpec {
        target: AclWriteTarget::Column {
          org_id,
          db_id,
          table_id: meta.table_id,
          col_id,
        },
        update: TableAclUpdate::DeltaList(delta_li),
      });
    }
  }
  Ok(())
}

fn authorize_col_grant<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DdlCtx<'_, '_, B, P>,
  caller_role_li: &[RoleId],
  meta: &TableMeta,
  col_id: ColId,
  priv_bits: u16,
  is_revoke: bool,
) -> PgResult<bool> {
  if ctx.auth.is_superuser || caller_role_li.contains(&meta.owner) {
    return Ok(true);
  }
  let org_id = OrgId::new(ctx.auth.tenant_id.get());
  let db_id = DatabaseId::new(ctx.auth.db_id.get());
  let acl = ctx.engine.catalog.acl.borrow();
  let grant_opt = caller_role_li.iter().fold(0_u16, |acc, &rid| {
    acc
      | acl.table_grant_option_bits(org_id, db_id, meta.table_id, rid)
      | acl.col_grant_option_bits(org_id, db_id, meta.table_id, col_id, rid)
  });
  let granted_bits = if is_revoke {
    let col_granted = acl
      .col_acl_grant_li(org_id, db_id, meta.table_id, col_id)
      .into_iter()
      .filter(|item| caller_role_li.contains(&item.grantor))
      .fold(0_u16, |acc, item| acc | item.bits);
    let tbl_granted = acl
      .table_acl_grant_li(org_id, db_id, meta.table_id)
      .into_iter()
      .filter(|item| caller_role_li.contains(&item.grantor))
      .fold(0_u16, |acc, item| acc | item.bits);
    col_granted | tbl_granted
  } else {
    0
  };
  let ok = if is_revoke {
    ((grant_opt | granted_bits) & priv_bits) == priv_bits
  } else {
    (grant_opt & priv_bits) == priv_bits
  };
  if ok {
    Ok(false)
  } else {
    Err(pg_error(
      SQLSTATE_INSUFFICIENT_PRIVILEGE,
      format!("permission denied for table {}", meta.name.as_str()),
    ))
  }
}
