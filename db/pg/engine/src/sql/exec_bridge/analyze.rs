//! `ANALYZE` execution over table stores.

use anydb_kv::KvClient;

use super::{prelude::*, *};

/// Rows sampled per range by one embedded `ANALYZE`.
pub(super) const ANALYZE_SAMPLE_ROW_CNT: u64 = 10_000;

/// One relation selected by `ANALYZE`, with its resolved column list.
pub(crate) struct AnalyzeTarget {
  /// Relation descriptor.
  pub meta: TableMeta,
  /// Analyzed columns in table order.
  pub column_id_li: Vec<ColId>,
}

/// Collects statistics for every `ANALYZE` target and publishes them to
/// `SYS_STATS`.
///
/// A real cluster answers through the native `REQ_TYPE_ANALYZE` coprocessor
/// path; the mock backend and any cluster without an encoded plan fall back to
/// the same local sampling over the open transaction.
pub(crate) async fn execute_analyze<B: KvClient>(
  engine: &EngineCtx<B>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  target_li: &[AnalyzeTarget],
  budget: TimeoutBudget,
  abort: &hio_sync::AbortToken,
) -> PgResult<()> {
  let backend = engine.kv_backend();
  for target in target_li {
    let handle = handle_col(&target.meta);
    let store = TableStore::new(target.meta.clone(), handle).map_err(store_diag)?;
    let out_field_li = target
      .column_id_li
      .iter()
      .map(|col_id| {
        target
          .meta
          .column(*col_id)
          .map_or(SqlType::Unknown, |col| col.pg_type)
      })
      .collect();
    let plan = AnalyzePlan::column(
      target.meta.phys_table_id,
      target.column_id_li.clone(),
      handle,
      ANALYZE_SAMPLE_ROW_CNT,
      out_field_li,
    );
    let mut exec = PhysExec::Analyze(Box::new(
      AnalyzeExec::new(store, Rc::clone(&txn), plan).with_backend(backend.clone()),
    ));
    let mut exec_ctx =
      ExecContext::<PgDialect, PgSysViewProvider, B>::new_in(budget).with_abort(abort.clone());
    while exec
      .next_chunk(&mut exec_ctx)
      .await
      .map_err(exec_diag)?
      .is_some()
    {}
  }
  Ok(())
}

use anydb_plan::ConflictAction;

use crate::engine::{PRIV_DELETE, PRIV_INSERT, PRIV_SELECT, PRIV_UPDATE, PUBLIC_ROLE_ID};

/// Enforces AST/plan-based executor privilege guard for billing views.
pub(super) fn check_billing_privilege(plan: &PlanIr, auth: &SessionIdentity) -> PgResult<()> {
  if auth.is_superuser || !matches!(auth.scope, RoleScope::DatabaseScoped) {
    return Ok(());
  }
  for node in PlanIr::as_ref(plan).node_li {
    if let PlanNode::SysViewScan(scan) = node
      && is_billing_view(scan.view_id)
    {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "billing views require the billing reader privilege",
      ));
    }
  }
  Ok(())
}

/// Checks table-level privileges for every relation touched by `plan` inside ACL-strict DBs.
pub(crate) fn check_plan_table_priv<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  plan: &PlanIr,
) -> PgResult<()> {
  if auth.is_superuser
    || !engine
      .acl
      .borrow()
      .is_db_acl_strict(auth.tenant_id, auth.db_id)
  {
    return Ok(());
  }
  for node in PlanIr::as_ref(plan).node_li {
    match node {
      PlanNode::Scan(scan) => {
        check_table_id_priv(engine, auth, catalog, scan.table_id, PRIV_SELECT)?;
      }
      PlanNode::Insert(insert) => {
        let mut req = PRIV_INSERT;
        if let Some(oc) = insert.on_conflict.as_ref() {
          match oc.action {
            ConflictAction::Update { .. } => req |= PRIV_SELECT | PRIV_UPDATE,
            ConflictAction::Select { lock_mode, .. } => {
              req |= PRIV_SELECT;
              if lock_mode.is_some() {
                req |= PRIV_UPDATE;
              }
            }
            ConflictAction::Nothing => {}
          }
        }
        if !insert.returning_li.is_empty() {
          req |= PRIV_SELECT;
        }
        check_table_id_priv(engine, auth, catalog, insert.table_id, req)?;
      }
      PlanNode::Update(update) => {
        let mut req = PRIV_UPDATE;
        if update.filter.is_some() || !update.returning_li.is_empty() {
          req |= PRIV_SELECT;
        }
        check_table_id_priv(engine, auth, catalog, update.table_id, req)?;
      }
      PlanNode::Delete(delete) => {
        let mut req = PRIV_DELETE;
        if delete.filter.is_some() || !delete.returning_li.is_empty() {
          req |= PRIV_SELECT;
        }
        check_table_id_priv(engine, auth, catalog, delete.table_id, req)?;
      }
      PlanNode::Copy(copy) => {
        if let Some(table_id) = copy.table_id {
          let req = if copy.from_stdin {
            PRIV_INSERT
          } else {
            PRIV_SELECT
          };
          check_table_id_priv(engine, auth, catalog, table_id, req)?;
        }
      }
      PlanNode::Merge(merge) => {
        check_table_id_priv(
          engine,
          auth,
          catalog,
          merge.table_id,
          PRIV_SELECT | PRIV_INSERT | PRIV_UPDATE | PRIV_DELETE,
        )?;
      }
      _ => {}
    }
  }
  Ok(())
}

fn check_table_id_priv<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table_id: TableId,
  required: u16,
) -> PgResult<()> {
  let meta = {
    let dir = engine.dir.borrow();
    dir
      .table_by_id(auth.tenant_id, auth.db_id, table_id)
      .map(|entry| entry.meta.clone())
  };
  let Some(meta) = meta else {
    return Ok(());
  };
  check_one_table_priv(engine, auth, catalog, &meta, required)
}

/// Checks whether `auth` (including inherited roles and `PUBLIC`) holds `required` on `table`.
pub(crate) fn check_one_table_priv<B: KvClient>(
  engine: &EngineCtx<B>,
  auth: &SessionIdentity,
  catalog: Option<&EmbedCatalog>,
  table: &TableMeta,
  required: u16,
) -> PgResult<()> {
  if auth.is_superuser
    || required == 0
    || table.owner == auth.role_id
    || !engine
      .acl
      .borrow()
      .is_db_acl_strict(auth.tenant_id, auth.db_id)
  {
    return Ok(());
  }
  let mut role_id_li = Vec::with_capacity(4);
  role_id_li.push(auth.role_id);
  if let Some(cat) = catalog {
    for role in &cat.role_li {
      if role.role_id != auth.role_id
        && anydb_plan::resolve_role_member(
          &cat.role_member_li,
          auth.role_name.as_str(),
          role.name.as_str(),
        )
      {
        if role.role_id == table.owner {
          return Ok(());
        }
        role_id_li.push(role.role_id);
      }
    }
  }
  role_id_li.push(PUBLIC_ROLE_ID);
  let acl = engine.acl.borrow();
  let mut granted = 0_u16;
  for role_id in role_id_li {
    granted |= acl.table_priv_bits(auth.tenant_id, auth.db_id, table.table_id, role_id);
  }
  if (granted & required) == required {
    return Ok(());
  }
  Err(pg_error(
    SQLSTATE_INSUFFICIENT_PRIVILEGE,
    format!("permission denied for table {}", table.name.as_str()),
  ))
}
