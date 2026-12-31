//! Dependent-view detection for `ALTER COLUMN TYPE`.
//!
//! A view stores its defining query text, so the dependency is resolved by
//! binding that query against the live catalog snapshot, pruning unused scan
//! columns, and checking whether the altered column survives in a scan of the
//! target table.

use anydb_base::DatabaseId;
use anydb_catalog::DatabaseMeta;
use anydb_pg_binder::bind_sql;
use anydb_plan::{BindContext, CatalogView, PlanIr, PlanNode, RoleContext, opt::prune_columns};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::CapMask;
use anydb_sql_dialect::PgDialect;

use crate::sql::ddl::prelude::*;

/// One view binding input, captured while the directory borrow is held.
struct ViewQuery {
  schema_id: SchemaId,
  name: String,
  query_sql: String,
}

/// Session facts reused while binding each dependent view query.
struct BindEnv<'a> {
  org_id: OrgId,
  db_id: DatabaseId,
  db_name: &'a str,
  user_name: &'a str,
  search_li: Vec<String>,
  time_zone: &'a str,
  role: RoleContext,
}

/// Returns the first view or materialized view whose query reads `target`.
///
/// The query is bound as a superuser with row security bypassed, so a policy
/// predicate can never hide a real column reference, and `prune_columns`
/// removes scan columns the view does not consume. Each view is rebound under
/// several candidate search paths, because a cross-schema view may store an
/// unqualified relation name that only resolves under its creation path.
pub(super) fn dependent_view_name<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  bridge: Option<&BridgeCtx<'_, B, P>>,
  table: &TableMeta,
  target: &ColumnMeta,
) -> Option<String> {
  let view_li: Vec<ViewQuery> = engine
    .catalog
    .dir
    .borrow()
    .view_li(table.org_id, table.db_id)
    .filter(|entry| !entry.query_sql.is_empty())
    .map(|entry| ViewQuery {
      schema_id: entry.meta.schema_id,
      name: entry.meta.name.to_string(),
      query_sql: entry.query_sql.clone(),
    })
    .collect();
  if view_li.is_empty() {
    return None;
  }
  let fallback;
  let catalog: &EmbedCatalog = match bridge.and_then(|ctx| ctx.catalog.as_deref()) {
    Some(cat) if cat.table_by_id(table.table_id).is_some() => cat,
    _ => {
      let db_meta = engine
        .catalog
        .dir
        .borrow()
        .database_meta(table.org_id, table.db_id)
        .cloned()
        .unwrap_or(DatabaseMeta {
          db_id: table.db_id,
          ..DatabaseMeta::default()
        });
      fallback = engine.build_catalog_snapshot(
        table.org_id,
        table.db_id,
        db_meta,
        RoleId::new(1),
        bridge.and_then(|ctx| u32::try_from(ctx.backend_pid).ok()),
      );
      &fallback
    }
  };
  let env = bind_env(bridge, table.org_id, table.db_id);
  let table_schema = catalog
    .schema_by_id(table.schema_id)
    .map(|meta| meta.name.as_str());
  for view in &view_li {
    let view_schema = catalog
      .schema_by_id(view.schema_id)
      .map(|meta| meta.name.as_str());
    for path in candidate_paths(&env.search_li, view_schema, table_schema) {
      let Some(mut plan) = bind_with_path(catalog, &env, &path, &view.query_sql) else {
        continue;
      };
      let _ = prune_columns(&mut plan);
      if scans_column(&plan, table.table_id, target.col_id) {
        return Some(view.name.clone());
      }
    }
  }
  None
}

/// Builds the `0A000` diagnostic message for a column referenced by a view.
pub(super) fn dependent_view_message(target: &ColumnMeta, view_name: &str) -> String {
  format!(
    "cannot alter type of a column used by a view or rule: view \"{view_name}\" depends on column \"{}\"",
    target.name.as_str()
  )
}

/// Copies the statement-local resolution facts used to bind one view query.
fn bind_env<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  bridge: Option<&'a BridgeCtx<'_, B, P>>,
  org_id: OrgId,
  db_id: DatabaseId,
) -> BindEnv<'a> {
  match bridge {
    Some(ctx) => BindEnv {
      org_id,
      db_id,
      db_name: ctx.auth.db_name.as_ref(),
      user_name: ctx.auth.principal_name.as_ref(),
      search_li: effective_search_path(Some(ctx.guc)),
      time_zone: ctx.guc.get("timezone").map_or("UTC", String::as_str),
      role: RoleContext {
        role_id: RoleId::new(ctx.auth.principal_id.get()),
        is_superuser: true,
        bypass_rls: true,
        cap_mask: CapMask::ALL,
      },
    },
    None => BindEnv {
      org_id,
      db_id,
      db_name: "",
      user_name: "",
      search_li: effective_search_path(None),
      time_zone: "UTC",
      role: RoleContext {
        role_id: RoleId::new(1),
        is_superuser: true,
        bypass_rls: true,
        cap_mask: CapMask::ALL,
      },
    },
  }
}

/// Builds the distinct search paths under which one view query may run.
///
/// A view created in `s2` from a statement whose search path pointed at `s1`
/// stores an unqualified reference that only resolves back to `s1` when the
/// table schema is placed ahead of the session path. Both orderings of the
/// view and table schemas are tried and duplicates are dropped so no path is
/// bound twice.
fn candidate_paths(
  env_search: &[String],
  view_schema: Option<&str>,
  table_schema: Option<&str>,
) -> Vec<Vec<String>> {
  let head_li: [[Option<&str>; 2]; 3] = [
    [None, None],
    [view_schema, table_schema],
    [table_schema, view_schema],
  ];
  let mut path_li: Vec<Vec<String>> = Vec::with_capacity(head_li.len());
  for head in head_li {
    let mut path: Vec<String> = Vec::new();
    let name_li = head
      .into_iter()
      .flatten()
      .chain(env_search.iter().map(String::as_str));
    for name in name_li {
      if !path.iter().any(|existing| existing.as_str() == name) {
        path.push(name.to_owned());
      }
    }
    if !path_li.contains(&path) {
      path_li.push(path);
    }
  }
  path_li
}

/// Binds `query_sql` under an explicit search path.
fn bind_with_path(
  catalog: &EmbedCatalog,
  env: &BindEnv<'_>,
  search_li: &[String],
  query_sql: &str,
) -> Option<PlanIr> {
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let bind_ctx = BindContext::<PgDialect>::new(env.org_id, env.db_id, env.db_name, env.user_name)
    .with_search_path(&path_ref_li)
    .with_time_zone(env.time_zone);
  bind_sql(catalog, bind_ctx, env.role, query_sql).ok()
}

/// Whether any scan of `table_id` in `plan` still reads `col_id`.
fn scans_column(plan: &PlanIr, table_id: TableId, col_id: ColId) -> bool {
  plan.node_li.iter().any(|node| {
    let (scan_table_id, col_li) = match node {
      PlanNode::Scan(scan) => (scan.table_id, scan.col_li.clone()),
      PlanNode::IndexScan(scan) => (scan.table_id, scan.col_li.clone()),
      _ => return false,
    };
    if scan_table_id != table_id {
      return false;
    }
    plan
      .col_ref_li
      .get(col_li.start as usize..col_li.end as usize)
      .is_some_and(|ref_li| ref_li.contains(&col_id))
  })
}
