//! Unified DML executor: `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`,
//! constraints, pessimistic row locking, triggers, partition routing & GIN sync.

use core::{
  cell::RefCell,
  cmp::Ordering,
  fmt::Write as _,
  ops::Range,
  slice::from_ref,
  str::{FromStr, from_utf8},
};
use std::rc::Rc;

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::{
  ColId, LockStrength as ParserLockStrength, LockStrength as StoreLockStrength, LockWait,
  OwnedDatum, SqlArray, SqlArrayBuilder, SqlDecimal, SqlType, TableId, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, ConstraintKind, GeneratedKind, SchemaFence, TableMeta};
use anydb_engine_spi::SessionIdentity;
use anydb_exec::{
  DataRow, Error as AnyDbExecError, EvalEnv, EvalScratch, SlotValue, copy_to_text_row_li,
  dialect_policy, eval_expr, eval_expr_env, eval_expr_with_env, predicate_holds,
  predicate_holds_env,
};
use anydb_expr::{Error as AnyDbExprError, ExprId};
use anydb_index::{Handle, IndexEntry, IndexSpec, Row as IndexRow};
use anydb_parser::{CopyOption, CopyValue, Node, Stmt, parse};
use anydb_partition::PartValue;
use anydb_pg_err::{
  PgDiag, PgErr, SQLSTATE_CARDINALITY_VIOLATION, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INSUFFICIENT_PRIVILEGE, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_UNDEFINED_TABLE,
};
use anydb_pg_proto::{
  DecodeBuf, FormatCode, PgResult, datum_matches, decode_pg_array_text, encode_datum_binary,
  pg_error,
};
use anydb_plan::{
  BindContext, ConflictAction, CopyNode, DeleteNode, ForeignKey, InsertNode, MergeActionPlan,
  MergeNode, MergeWhenPlan, PlanId, PlanIr, PlanNode, PlanRef, ReturningOldNew, RoleContext,
  UpdateNode,
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::MergeMatch;
use anydb_store::{SqlTxn, TableStore};
use anydb_trigger::{Action, Event, RowImage, Timing, TransitionCapture};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet, HashSetExt};
use itoa::Buffer;

use super::{
  exec_bridge::{
    BridgeCtx, PgHost, assignment_li, build_sys_host_for_parts, col_ref_li, encode_pk_handle,
    exec_diag, execute_query_plan, expr_ref_li, extract_dml_pk_range_li,
    extract_pk_point_handle_li, flush_exec_host, from_row_image, handle_col, internal, pk_col_li,
    prepare_exec_host, row_handle_for_insert, select_dml_secondary_index, store_diag, to_row_image,
  },
  pinned, util,
};
use crate::{
  engine::{DEFAULT_SCHEMA_ID, EngineCtx, auto_id_key_for_column},
  pl_host::{PlMemTable, PlSessionHost},
  tier2::{
    AfterRowReq, BeforeRowReq, GinPending, HioSpill, StmtTriggerReq, Tier2State,
    datum_to_part_value, recompute_generated_with_host,
  },
};

struct AfterRowPending {
  event: Event,
  old: Option<RowImage>,
  new: Option<RowImage>,
  target_col_li: Vec<ColId>,
}

struct UpdateRow {
  part_name: String,
  old_store: TableStore,
  old_key: Handle,
  val_li: Vec<(ColId, OwnedDatum)>,
}

struct DeleteRow {
  src_store: TableStore,
  key: Handle,
  val_li: Vec<(ColId, OwnedDatum)>,
}

type TargetStoreSpec = (String, TableMeta, TableStore);

struct InsertArgs<'a> {
  bridge: &'a BridgeCtx<'a>,
  plan: &'a PlanIr,
  plan_ref: &'a PlanRef<'a>,
  slot: &'a SlotValue,
  sys_host: Option<&'a PgHost>,
  param_li: &'a [OwnedDatum],
  insert: &'a InsertNode,
  defer_autoid: bool,
}

struct ValidateRowArgs<'a> {
  bridge: &'a BridgeCtx<'a>,
  table: &'a TableMeta,
  fk_li: &'a [ForeignKey],
  row: &'a [(ColId, OwnedDatum)],
  row_img: Option<&'a RowImage>,
  pl_host: Option<&'a mut PlSessionHost>,
  txn: &'a mut SqlTxn,
}

const SCAN_LIMIT: u32 = u32::MAX;
const SQLSTATE_NOT_NULL_VIOLATION: &str = "23502";
const SQLSTATE_FOREIGN_KEY_VIOLATION: &str = "23503";
const SQLSTATE_UNIQUE_VIOLATION: &str = "23505";
const SQLSTATE_CHECK_VIOLATION: &str = "23514";

/// Framed `COPY TO STDOUT` byte stream carried out of DML execution.
#[derive(Debug, Clone)]
pub(crate) struct CopyOutPayload {
  pub binary: bool,
  pub col_format_li: Vec<FormatCode>,
  pub chunk_li: Vec<Vec<u8>>,
}

/// Pending `COPY FROM STDIN` input stream.
#[derive(Debug, Clone)]
pub(crate) struct CopyInPayload {
  /// Parameterized `INSERT` that consumes one decoded source row.
  pub insert_sql: String,
  /// Whether the client sends a binary `PGCOPY` stream.
  pub binary: bool,
  /// Text field separator; unused for binary streams.
  pub delimiter: u8,
  /// Number of input columns.
  pub col_cnt: usize,
}

struct DmlExecCtx<'a> {
  bridge: &'a BridgeCtx<'a>,
  plan: &'a PlanIr,
  plan_ref: &'a PlanRef<'a>,
  slot: &'a SlotValue,
  sys_host: Option<&'a PgHost>,
  param_li: &'a [OwnedDatum],
}

/// Output of one DML or `COPY` execution.
#[derive(Default)]
pub(crate) struct DmlOut {
  pub row_li: Vec<DataRow>,
  pub affected_cnt: usize,
  pub tag: String,
  pub auto_id_fetch_cnt: u64,
  pub copy_out: Option<CopyOutPayload>,
  pub copy_in: Option<CopyInPayload>,
}

/// Executes `INSERT`, `UPDATE`, `DELETE`, `MERGE`, or `COPY` plans.
pub(crate) async fn run_dml(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  root: PlanId,
  param_li: &[OwnedDatum],
  defer_autoid: bool,
  raw_sql: &str,
) -> PgResult<DmlOut> {
  let Some(node) = plan.node(root).cloned() else {
    return Err(internal("plan node is missing"));
  };
  let plan_ref = PlanIr::as_ref(plan);
  let slot = SlotValue {
    param_li: param_li.to_vec(),
    ..SlotValue::default()
  };
  let (ext_pl_host, sys_host) = pinned(|| prepare_exec_host(bridge, &plan_ref)).await?;
  let out = match node {
    PlanNode::Insert(insert) => {
      Box::pin(run_insert(InsertArgs {
        bridge,
        plan,
        plan_ref: &plan_ref,
        slot: &slot,
        sys_host: sys_host.as_deref(),
        param_li,
        insert: &insert,
        defer_autoid,
      }))
      .await
    }
    PlanNode::Update(update) => {
      Box::pin(run_update(
        DmlExecCtx {
          bridge,
          plan,
          plan_ref: &plan_ref,
          slot: &slot,
          sys_host: sys_host.as_deref(),
          param_li,
        },
        &update,
      ))
      .await
    }
    PlanNode::Delete(delete) => {
      Box::pin(run_delete(
        DmlExecCtx {
          bridge,
          plan,
          plan_ref: &plan_ref,
          slot: &slot,
          sys_host: sys_host.as_deref(),
          param_li,
        },
        &delete,
      ))
      .await
    }
    PlanNode::Merge(merge) => {
      Box::pin(run_merge(bridge, plan, &plan_ref, &slot, param_li, &merge)).await
    }
    PlanNode::Copy(copy) => {
      Box::pin(run_copy(bridge, plan, &plan_ref, param_li, &copy, raw_sql)).await
    }
    _ => Err(internal("unexpected DML node")),
  }?;
  // Release the system host (which keeps a clone of the PL host cell) before
  // flushing, otherwise the staged SPI write set is dropped silently.
  drop(sys_host);
  pinned(|| flush_exec_host(bridge, ext_pl_host)).await?;
  Ok(out)
}

/// Options for building one synchronous PL/pgSQL host.
#[derive(Clone, Copy)]
pub(crate) struct PlHostOpts {
  /// Whether to load every row of the database tables.
  pub full_snapshot: bool,
  /// Statement budget forwarded to catalog reads and sequence refills.
  pub budget: TimeoutBudget,
}

/// Builds a synchronous [`PlSessionHost`] populated from current transaction state.
pub(crate) async fn build_pl_host(
  engine: &EngineCtx,
  auth: &SessionIdentity,
  bypass_rls: bool,
  txn: &mut SqlTxn,
  opts: PlHostOpts,
  guc: &HashMap<String, String>,
) -> PgResult<PlSessionHost> {
  let full_snapshot = opts.full_snapshot;
  let catalog_db = pinned(|| {
    engine
      .catalog
      .get_database(auth.tenant_id, auth.db_id, opts.budget)
  })
  .await
  .map_err(store_diag)?
  .unwrap_or_else(|| anydb_catalog::DatabaseMeta {
    pg_oid: auth.db_id.get() as u32,
    db_id: auth.db_id,
    owner_role_id: auth.role_id,
    name: LocalHipStr::from(auth.db_name.as_str()),
    datlocale: LocalHipStr::from("C"),
    datlocprovider: 'c',
    encoding: 6,
    collate: LocalHipStr::from("C"),
    ctype: LocalHipStr::from("C"),
    timeout_ceiling: auth.db_ceiling,
    max_conn: 0,
  });
  let catalog = engine.build_catalog_snapshot(auth.tenant_id, auth.db_id, catalog_db, auth.role_id);
  let search_li = util::effective_search_path(Some(guc));
  let path_ref_li: Vec<&str> = search_li.iter().map(String::as_str).collect();
  let tz = guc.get("timezone").map_or("UTC", String::as_str);
  let bind_ctx = BindContext::new(
    auth.tenant_id,
    auth.db_id,
    auth.db_name.as_str(),
    auth.role_name.as_str(),
  )
  .with_search_path(&path_ref_li)
  .with_time_zone(tz);
  let role_ctx = RoleContext {
    role_id: auth.role_id,
    is_superuser: auth.is_superuser,
    bypass_rls,
    scope: auth.scope,
  };
  let mut table_map: HashMap<String, PlMemTable> = HashMap::default();
  if full_snapshot {
    let entry_li: Vec<(String, TableMeta)> = engine
      .dir
      .borrow()
      .table_li(auth.tenant_id, auth.db_id)
      .map(|(name, tbl)| (name.to_owned(), tbl.meta.clone()))
      .collect();
    for (name, meta) in entry_li {
      if engine
        .tier2
        .is_partitioned(meta.tenant_id, meta.db_id, &name)
      {
        continue;
      }
      let store = TableStore::new(meta.clone(), handle_col(&meta)).map_err(store_diag)?;
      let projection = store.full_projection();
      let pair_li = pinned(|| store.scan(txn, None, None, SCAN_LIMIT, &projection))
        .await
        .map_err(store_diag)?;
      let mut row_li = Vec::with_capacity(pair_li.len());
      for (_, value_li) in pair_li {
        let mut ord_row = Vec::with_capacity(meta.column_li.len());
        for col in &meta.column_li {
          let val = value_li
            .iter()
            .find(|(id, _)| *id == col.col_id)
            .map_or(OwnedDatum::Null, |(_, v)| v.clone());
          ord_row.push(val);
        }
        row_li.push(ord_row);
      }
      table_map.insert(name.to_ascii_lowercase(), PlMemTable { meta, row_li });
    }
  }
  let sys_host = build_sys_host_for_parts(engine, auth, &catalog, guc, 0, opts.budget);
  Ok(PlSessionHost::new(catalog, bind_ctx, role_ctx, table_map).with_sys_host(Some(sys_host)))
}

/// Flushes dirty tables mutated inside PL/pgSQL functions/triggers back to `SqlTxn`.
pub(crate) async fn flush_pl_host(
  engine: &EngineCtx,
  host: &mut PlSessionHost,
  txn: &mut SqlTxn,
  gin_pending: &Rc<RefCell<GinPending>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let dirty_li = host.take_dirty();
  for mem_table in dirty_li {
    let meta = &mem_table.meta;
    let handle = handle_col(meta);
    let store = TableStore::new(meta.clone(), handle).map_err(store_diag)?;
    let full_proj = store.full_projection();
    // Delete existing tuples before rewriting surviving PL state.
    let existing = pinned(|| store.scan(txn, None, None, SCAN_LIMIT, &full_proj))
      .await
      .map_err(store_diag)?;
    for (raw_key, _) in existing {
      let old_h = store.decode_row_handle(&raw_key).map_err(store_diag)?;
      pinned(|| store.delete(txn, &old_h))
        .await
        .map_err(store_diag)?;
      gin_pending
        .borrow_mut()
        .stage_delete(&engine.tier2, meta.table_id.get(), &old_h);
    }
    let col_pos_li = col_pos_map(meta);
    for ord_row in &mem_table.row_li {
      let mut value_li = Vec::with_capacity(full_proj.len());
      for cid in &full_proj {
        let ord = meta
          .column_li
          .iter()
          .position(|col| col.col_id == *cid)
          .unwrap_or(0);
        let val = ord_row.get(ord).cloned().unwrap_or(OwnedDatum::Null);
        value_li.push((*cid, val));
      }
      let new_h = row_handle_for_insert(engine, meta, &value_li, budget).await?;
      store.insert(txn, &new_h, &value_li).map_err(store_diag)?;
      gin_pending.borrow_mut().stage_upsert(
        &engine.tier2,
        meta.table_id.get(),
        &new_h,
        ord_row,
        &col_pos_li,
      );
    }
  }
  Ok(())
}

async fn run_insert(args: InsertArgs<'_>) -> PgResult<DmlOut> {
  let InsertArgs {
    bridge,
    plan,
    plan_ref,
    slot,
    sys_host,
    param_li,
    insert,
    defer_autoid,
  } = args;
  let table = bridge.table_meta(insert.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_diag)?;
  let target_col_li = col_ref_li(plan_ref, insert.col_li.clone())?;
  let source_row_li = if let Some(source) = insert.source_plan {
    pinned(|| execute_query_plan(bridge, plan, param_li.to_vec(), Some(source), None)).await?
  } else {
    let expr_li = expr_ref_li(plan_ref, insert.source_li.clone())?;
    let width = insert.row_len.max(1) as usize;
    let mut row_li = Vec::with_capacity(expr_li.len() / width);
    let mut scratch = EvalScratch::new(plan_ref);
    let env = EvalEnv {
      host: sys_host,
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(anydb_base::now_us()),
      effect: sys_host.and_then(|host| host.effect()),
    };
    for chunk in expr_li.chunks(width) {
      let mut row = Vec::with_capacity(chunk.len());
      for expr in chunk {
        let value = eval_expr_with_refill(bridge.engine, bridge.budget, || {
          eval_expr_with_env(plan_ref, *expr, &[], slot, &mut scratch, env)
        })
        .await
        .map_err(exec_diag)?;
        row.push(value);
      }
      row_li.push(row);
    }
    row_li
  };

  let mut txn = bridge.txn.lock().await;
  let has_triggers = needs_pl_host(bridge.engine, &table);
  let has_checks = table
    .constraint_li
    .iter()
    .any(|c| c.kind == ConstraintKind::Check);
  let has_generated = table
    .column_li
    .iter()
    .any(|c| c.attgenerated != GeneratedKind::None);
  let has_default = table.column_li.iter().any(|c| {
    c.attgenerated == GeneratedKind::None && matches!(c.default_val, Some(OwnedDatum::Text(_)))
  });
  let has_gin = bridge.engine.tier2.has_gin(table.table_id.get());
  let need_pl_session = has_triggers || has_checks || has_generated || has_default;
  let mut pl_host = if need_pl_session {
    Some(
      pinned(|| {
        build_pl_host(
          bridge.engine,
          bridge.auth,
          bridge.bypass_rls,
          &mut txn,
          PlHostOpts {
            full_snapshot: has_triggers,
            budget: bridge.budget,
          },
          bridge.guc,
        )
      })
      .await?,
    )
  } else {
    None
  };
  let mut capture = if has_triggers {
    TransitionCapture::new(true, true, bridge.engine.exec.work_mem)
  } else {
    TransitionCapture::new(false, false, 0)
  };
  // One spill device owns every sealed transition segment for this statement,
  // so the trigger replay reads exactly what the capture wrote.
  let mut spill = HioSpill::default();

  if has_triggers && let Some(host) = pl_host.as_mut() {
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: table.table_id.get(),
        meta: &table,
        event: Event::Insert,
        timing: Timing::Before,
        host,
        capture: None,
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }

  let mut out = Vec::new();
  let mut after_row_li: Vec<AfterRowPending> = Vec::new();
  let mut affected_cnt = 0_usize;
  let mut auto_id_fetch_cnt = 0_u64;
  let mut touched: HashSet<Vec<u8>> = HashSet::default();
  let mut written: HashSet<Vec<u8>> = HashSet::default();
  let full_projection = store.full_projection();
  let identity = table_identity(bridge.engine, bridge.auth, insert.table_id);
  let is_partitioned =
    bridge
      .engine
      .tier2
      .is_partitioned(table.tenant_id, table.db_id, table.name.as_str());
  let fk_li = table_fk_li(bridge.engine, bridge.auth, insert.table_id);
  let need_validate = !fk_li.is_empty()
    || has_checks
    || table.column_li.iter().any(|c| !c.dropped && c.not_null)
    || table
      .constraint_li
      .iter()
      .any(|c| c.kind == ConstraintKind::NotNull)
    || table.column_li.iter().any(|c| c.enum_type_oid.is_some());
  let col_pos_li = if has_gin {
    col_pos_map(&table)
  } else {
    Vec::new()
  };
  let empty_row_vals: Vec<(ColId, OwnedDatum)> = if insert.returning_li.is_empty() {
    Vec::new()
  } else {
    full_projection
      .iter()
      .map(|cid| (*cid, OwnedDatum::Null))
      .collect()
  };
  // The arbiter columns decide which unique index may absorb the conflict. A
  // conflict on any other index must remain a unique violation instead of
  // being misread as an arbiter hit.
  let arbiter_col_li = insert
    .on_conflict
    .as_ref()
    .map(|conflict| col_ref_li(plan_ref, conflict.target_li.clone()))
    .transpose()?;

  for source_row in source_row_li {
    check_abort(bridge.abort)?;
    let mut supplied: Vec<(ColId, OwnedDatum)> =
      target_col_li.iter().copied().zip(source_row).collect();
    let identity_missing = identity.is_some_and(|col| {
      supplied
        .iter()
        .all(|(id, value)| *id != col || value.is_null())
    });
    let mut allocated = None;
    if identity_missing
      && !defer_autoid
      && let Some(col) = identity
    {
      let alloc = pinned(|| alloc_auto_id(bridge, &table, col)).await?;
      auto_id_fetch_cnt = auto_id_fetch_cnt.saturating_add(1);
      supplied.retain(|(id, _)| *id != col);
      supplied.push((col, value_of_kind(alloc.kind, alloc.value)));
      allocated = Some(alloc);
    }

    let mut row = full_row(&table, &full_projection, &supplied)?;
    if has_default && let Some(host) = pl_host.as_mut() {
      apply_default_li(bridge, &table, &supplied, &mut row, host).await?;
    }
    let mut row_image = if has_triggers || has_gin {
      Some(to_row_image(&table, &row))
    } else {
      None
    };
    if has_triggers
      && let Some(host) = pl_host.as_mut()
      && let Some(img) = row_image.take()
    {
      let before_act = bridge
        .engine
        .tier2
        .fire_before_row(BeforeRowReq {
          table_id: table.table_id.get(),
          meta: &table,
          event: Event::Insert,
          old: None,
          new: img.clone(),
          target_col_li: &target_col_li,
          host,
          engine: bridge.engine,
          budget: bridge.budget,
          abort: bridge.abort,
        })
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
      match before_act.action {
        Action::Skip => continue,
        Action::Proceed(rewritten) => {
          from_row_image(&table, &rewritten, &mut row);
          row_image = Some(rewritten);
        }
        Action::Continue => {
          row_image = Some(img);
        }
      }
    }

    // Generated columns are computed after BEFORE triggers and before any
    // constraint, index or handle uses the row.
    if has_generated && let Some(host) = pl_host.as_mut() {
      let mut img = to_row_image(&table, &row);
      recompute_generated_with_host(&table, &mut img, host)
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
      from_row_image(&table, &img, &mut row);
      if has_triggers || has_gin {
        row_image = Some(img);
      }
    }

    let resolved_part = if is_partitioned {
      Some(resolve_target_partition(bridge, &table, &row)?)
    } else {
      None
    };
    let (target_meta, target_store) = match &resolved_part {
      Some((m, s)) => (m, s),
      None => (&table, &store),
    };
    // A plan is bound against the parent descriptor, but the row lands in a
    // child whose own version can change independently. Fencing the child
    // makes the commit conflict with a concurrent partition DDL instead of
    // writing through a stale child schema.
    if resolved_part.is_some() {
      txn.set_schema_fence(SchemaFence::from_meta(target_meta));
    }
    let mut target_row = remap_row_if_needed(&table, target_meta, &row);
    let mut target_row_image = if has_triggers || has_checks {
      Some(to_row_image(target_meta, &target_row))
    } else {
      None
    };
    let target_proj = if is_partitioned {
      target_store.full_projection()
    } else {
      full_projection.clone()
    };

    let handle_opt = encode_pk_handle(target_meta, &target_row);
    // A partition child may order its columns differently from the parent the
    // statement was bound against, so the arbiter target is remapped by name.
    let target_arbiter_li = arbiter_col_li
      .as_ref()
      .map(|col_li| remap_col_li(&table, target_meta, col_li));
    let conflict = pinned(|| {
      find_conflict(
        ConflictProbe {
          store: target_store,
          table: target_meta,
          projection: &target_proj,
          row: &target_row,
          handle: handle_opt.as_ref(),
          arbiter: target_arbiter_li.as_deref(),
        },
        &mut txn,
      )
    })
    .await?;

    if let Some((existing_handle, existing, constraint)) = conflict {
      if let Some(alloc) = allocated.take() {
        let _ = rollback_auto_id(bridge.engine, &alloc);
      }
      let Some(conflict) = &insert.on_conflict else {
        let diag = PgDiag::new(
          SQLSTATE_UNIQUE_VIOLATION,
          "duplicate key value violates unique constraint",
        )
        .with_table(table.name.as_str());
        let diag = if constraint.is_empty() {
          diag
        } else {
          diag.with_constraint(constraint.as_str())
        };
        return Err(diag.into());
      };
      let existing_parent = remap_row_if_needed(target_meta, &table, &existing);
      let existing_value = value_row(&existing_parent);
      let mut combined = existing_value.clone();
      combined.extend(value_row(&row));
      if !matches!(conflict.action, ConflictAction::Nothing)
        && let Some(filter) = conflict.using_filter
        && !predicate_holds(plan_ref, filter, &combined, slot).map_err(exec_diag)?
      {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "new row violates row security policy",
        ));
      }
      match &conflict.action {
        ConflictAction::Nothing => continue,
        ConflictAction::Select {
          lock_mode,
          where_clause,
        } => {
          let conflict_key = target_store.row_key(&existing_handle);
          if (lock_mode.is_some() && written.contains(&conflict_key))
            || !touched.insert(conflict_key)
          {
            return Err(Box::new(PgErr::on_conflict_select_affects_row_twice()));
          }
          if let Some(where_clause) = where_clause
            && !predicate_holds(plan_ref, *where_clause, &combined, slot).map_err(exec_diag)?
          {
            continue;
          }
          if let Some(strength) = lock_mode {
            let key_li = [target_store.row_key(&existing_handle)];
            txn
              .lock_key_li(&key_li, store_lock_strength(*strength), LockWait::Block)
              .await
              .map_err(store_diag)?;
          }
          if !insert.returning_li.is_empty() {
            out.push(returning_row(ReturningRowArgs {
              plan_ref,
              slot,
              sys_host,
              range: insert.returning_li.clone(),
              returning_old_new: insert.returning_old_new.as_ref(),
              old_row: Some(&existing_parent),
              new_row: &existing_parent,
              default_to_old: false,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
          continue;
        }
        ConflictAction::Update {
          set_li,
          where_clause,
        } => {
          if let Some(where_clause) = where_clause
            && !predicate_holds(plan_ref, *where_clause, &combined, slot).map_err(exec_diag)?
          {
            continue;
          }
          let conflict_key = target_store.row_key(&existing_handle);
          if written.contains(&conflict_key) || !touched.insert(conflict_key.clone()) {
            return Err(
              Box::new(PgDiag::new(
                SQLSTATE_CARDINALITY_VIOLATION,
                "ON CONFLICT DO UPDATE command cannot affect row a second time",
              )
              .with_hint(
                "Ensure that no rows proposed for insertion within the same command have duplicate constrained values.",
              ),
            ));
          }
          txn
            .lock_key_li(&[conflict_key], StoreLockStrength::Update, LockWait::Block)
            .await
            .map_err(store_diag)?;
          let upd_assign_li = assignment_li(plan_ref, set_li.clone())?;
          let upd_col_li: Vec<ColId> = upd_assign_li.iter().map(|a| a.col_id).collect();
          let mut updated_parent = existing_parent.clone();
          for assignment in &upd_assign_li {
            let value =
              eval_expr(plan_ref, assignment.value, &combined, slot).map_err(exec_diag)?;
            if let Some(pos) = full_projection
              .iter()
              .position(|col| *col == assignment.col_id)
            {
              updated_parent[pos].1 = value;
            }
          }
          let mut upd_img = if has_triggers || has_gin || has_checks {
            Some(to_row_image(&table, &updated_parent))
          } else {
            None
          };
          if has_triggers
            && let Some(host) = pl_host.as_mut()
            && let Some(img) = upd_img.take()
          {
            let old_parent_img = to_row_image(&table, &existing_parent);
            let before_upd = bridge
              .engine
              .tier2
              .fire_before_row(BeforeRowReq {
                table_id: table.table_id.get(),
                meta: &table,
                event: Event::Update,
                old: Some(&old_parent_img),
                new: img.clone(),
                target_col_li: &upd_col_li,
                host,
                engine: bridge.engine,
                budget: bridge.budget,
                abort: bridge.abort,
              })
              .await
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            match before_upd.action {
              Action::Skip => continue,
              Action::Proceed(rewritten) => {
                from_row_image(&table, &rewritten, &mut updated_parent);
                upd_img = Some(rewritten);
              }
              Action::Continue => {
                upd_img = Some(img);
              }
            }
          }
          if let Some(check) = insert.check {
            let updated_val_li = value_row(&updated_parent);
            if !predicate_holds(plan_ref, check, &updated_val_li, slot).map_err(exec_diag)? {
              return Err(pg_error(
                SQLSTATE_INSUFFICIENT_PRIVILEGE,
                "new row violates row security policy",
              ));
            }
          }
          let resolved_dest = if is_partitioned {
            Some(resolve_target_partition(bridge, &table, &updated_parent)?)
          } else {
            None
          };
          let (dest_meta, dest_store) = match &resolved_dest {
            Some((m, s)) => (m, s),
            None => (target_meta, target_store),
          };
          let target_updated = remap_row_if_needed(&table, dest_meta, &updated_parent);
          let target_upd_img = has_checks.then(|| to_row_image(dest_meta, &target_updated));
          if need_validate {
            validate_row_constraints(ValidateRowArgs {
              bridge,
              table: dest_meta,
              fk_li: &fk_li,
              row: &target_updated,
              row_img: target_upd_img.as_ref(),
              pl_host: pl_host.as_mut(),
              txn: &mut txn,
            })
            .await?;
          }
          let moved = dest_meta.name.as_str() != target_meta.name.as_str();
          let updated_key = match encode_pk_handle(dest_meta, &target_updated) {
            Some(handle) => handle,
            None if moved => Handle::Int(
              bridge
                .engine
                .alloc_row_id(dest_meta.tenant_id, dest_meta.db_id, bridge.budget)
                .await
                .map_err(store_diag)?,
            ),
            None => existing_handle.clone(),
          };
          if moved || updated_key != existing_handle {
            target_store
              .delete(&mut txn, &existing_handle)
              .await
              .map_err(store_diag)?;
            dest_store
              .insert(&mut txn, &updated_key, &target_updated)
              .map_err(store_diag)?;
          } else {
            dest_store
              .update(&mut txn, &existing_handle, &target_updated)
              .await
              .map_err(store_diag)?;
          }
          if has_gin && let Some(img) = upd_img.as_ref() {
            let mut pending = bridge.gin_pending.borrow_mut();
            pending.stage_delete(&bridge.engine.tier2, table.table_id.get(), &existing_handle);
            pending.stage_upsert(
              &bridge.engine.tier2,
              table.table_id.get(),
              &updated_key,
              &img.val_li,
              &col_pos_li,
            );
          }
          if has_triggers && let Some(img) = upd_img {
            let old_parent_img = to_row_image(&table, &existing_parent);
            Tier2State::capture_transition_row(
              &mut capture,
              &mut spill,
              Some(old_parent_img.clone()),
              Some(img.clone()),
            )
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            after_row_li.push(AfterRowPending {
              event: Event::Update,
              old: Some(old_parent_img),
              new: Some(img),
              target_col_li: upd_col_li,
            });
          }
          if !insert.returning_li.is_empty() {
            out.push(returning_row(ReturningRowArgs {
              plan_ref,
              slot,
              sys_host,
              range: insert.returning_li.clone(),
              returning_old_new: insert.returning_old_new.as_ref(),
              old_row: Some(&existing_parent),
              new_row: &updated_parent,
              default_to_old: false,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
          continue;
        }
      }
    }

    if identity_missing
      && defer_autoid
      && let Some(col) = identity
    {
      let alloc = pinned(|| alloc_auto_id(bridge, &table, col)).await?;
      auto_id_fetch_cnt = auto_id_fetch_cnt.saturating_add(1);
      supplied.retain(|(id, _)| *id != col);
      supplied.push((col, value_of_kind(alloc.kind, alloc.value)));
      row = full_row(&table, &full_projection, &supplied)?;
      if has_default && let Some(host) = pl_host.as_mut() {
        apply_default_li(bridge, &table, &supplied, &mut row, host).await?;
      }
      if has_generated && let Some(host) = pl_host.as_mut() {
        let mut img = to_row_image(&table, &row);
        recompute_generated_with_host(&table, &mut img, host)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        from_row_image(&table, &img, &mut row);
        if has_triggers || has_gin {
          row_image = Some(img);
        }
      } else if has_triggers || has_gin {
        row_image = Some(to_row_image(&table, &row));
      }
      target_row = remap_row_if_needed(&table, target_meta, &row);
      if has_triggers || has_checks {
        target_row_image = Some(to_row_image(target_meta, &target_row));
      }
      allocated = Some(alloc);
    }

    if need_validate {
      validate_row_constraints(ValidateRowArgs {
        bridge,
        table: target_meta,
        fk_li: &fk_li,
        row: &target_row,
        row_img: target_row_image.as_ref(),
        pl_host: pl_host.as_mut(),
        txn: &mut txn,
      })
      .await?;
    }
    if let Some(check) = insert.check {
      let row_val_li = value_row(&row);
      if !predicate_holds(plan_ref, check, &row_val_li, slot).map_err(exec_diag)? {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "new row violates row security policy",
        ));
      }
    }

    let key = match handle_opt {
      Some(handle) => handle,
      None => row_handle_for_insert(bridge.engine, target_meta, &target_row, bridge.budget).await?,
    };
    let row_key_bytes = target_store.row_key(&key);
    txn
      .lock_key_li(
        from_ref(&row_key_bytes),
        StoreLockStrength::Update,
        LockWait::Block,
      )
      .await
      .map_err(store_diag)?;
    if let Err(diag) = target_store
      .insert(&mut txn, &key, &target_row)
      .map_err(store_diag)
    {
      if let Some(alloc) = allocated.take() {
        let _ = rollback_auto_id(bridge.engine, &alloc);
      }
      return Err(diag);
    }
    written.insert(row_key_bytes);
    if has_gin && let Some(img) = row_image.as_ref() {
      bridge.gin_pending.borrow_mut().stage_upsert(
        &bridge.engine.tier2,
        table.table_id.get(),
        &key,
        &img.val_li,
        &col_pos_li,
      );
    }
    if has_triggers && let Some(img) = row_image {
      Tier2State::capture_transition_row(&mut capture, &mut spill, None, Some(img.clone()))
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
      after_row_li.push(AfterRowPending {
        event: Event::Insert,
        old: None,
        new: Some(img),
        target_col_li: target_col_li.clone(),
      });
    }

    if !insert.returning_li.is_empty() {
      out.push(returning_row(ReturningRowArgs {
        plan_ref,
        slot,
        sys_host,
        range: insert.returning_li.clone(),
        returning_old_new: insert.returning_old_new.as_ref(),
        old_row: Some(&empty_row_vals),
        new_row: &row,
        default_to_old: false,
      })?);
    }
    affected_cnt = affected_cnt.saturating_add(1);
    check_abort(bridge.abort)?;
  }

  if has_triggers && let Some(host) = pl_host.as_mut() {
    flush_after_row_li(
      bridge,
      &table,
      &after_row_li,
      host,
      &mut capture,
      &mut spill,
    )
    .await?;
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: table.table_id.get(),
        meta: &table,
        event: Event::Insert,
        timing: Timing::After,
        host,
        capture: Some(&mut capture),
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
    capture
      .clear(&mut spill)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  if let Some(host) = pl_host.as_mut() {
    flush_pl_host(
      bridge.engine,
      host,
      &mut txn,
      &bridge.gin_pending,
      bridge.budget,
    )
    .await?;
  }

  Ok(DmlOut {
    row_li: out,
    affected_cnt,
    tag: String::from("INSERT"),
    auto_id_fetch_cnt,
    copy_out: None,
    copy_in: None,
  })
}

struct DmlTargetRow {
  part_name: String,
  store: TableStore,
  handle: Handle,
  val_li: Vec<(ColId, OwnedDatum)>,
}

struct TargetFetchReq<'a> {
  table: &'a TableMeta,
  plan_ref: &'a PlanRef<'a>,
  slot: &'a SlotValue,
  filter_opt: Option<ExprId>,
  allow_point_get: bool,
  store_li: Vec<(String, TableMeta, TableStore)>,
}

async fn load_dml_target_rows(
  txn: &mut SqlTxn,
  req: TargetFetchReq<'_>,
) -> PgResult<Vec<DmlTargetRow>> {
  let TargetFetchReq {
    table,
    plan_ref,
    slot,
    filter_opt,
    allow_point_get,
    store_li,
  } = req;
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(handle_li) = extract_pk_point_handle_li(plan_ref, &[filter], table, None, slot)
  {
    let (part_name, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    let proj = src_store.full_projection();
    let fetched_li = src_store
      .batch_get(txn, &handle_li, &proj)
      .await
      .map_err(store_diag)?;
    return build_target_rows_from_batch(&part_name, table, &src_meta, handle_li, fetched_li);
  }
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(range_li) = extract_dml_pk_range_li(plan_ref, filter, table, slot)
  {
    let (part_name, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    let proj = src_store.full_projection();
    let mut pair_li = Vec::new();
    for (start, stop) in range_li {
      let batch = src_store
        .scan(txn, start.as_deref(), stop.as_deref(), SCAN_LIMIT, &proj)
        .await
        .map_err(store_diag)?;
      pair_li.extend(batch);
    }
    return build_target_rows_from_pairs(&part_name, table, &src_meta, &src_store, pair_li);
  }
  if allow_point_get
    && store_li.len() == 1
    && let Some(filter) = filter_opt
    && let Some(idx_pick) = select_dml_secondary_index(plan_ref, filter, table, slot)
  {
    let (part_name, src_meta, src_store) = store_li
      .into_iter()
      .next()
      .ok_or_else(|| internal("store missing"))?;
    if txn.isolation().is_serializable() {
      txn
        .track_epoch(src_meta.phys_table_id, src_meta.scope_id)
        .await
        .map_err(store_diag)?;
    }
    let spec = IndexSpec::from_meta(
      src_meta.tenant_id,
      src_meta.phys_table_id,
      src_meta.scope_id,
      &idx_pick.index,
      None,
      None,
    )
    .map_err(store_diag)?;
    let idx_pairs = txn
      .scan(&idx_pick.start, &idx_pick.stop, SCAN_LIMIT)
      .await
      .map_err(store_diag)?;
    let mut handle_li = Vec::with_capacity(idx_pairs.len());
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(idx_pairs.len());
    for (key, value) in idx_pairs {
      let decoded = spec
        .decode(&IndexEntry { key, value })
        .map_err(store_diag)?;
      if seen.insert(decoded.handle.encode_handle()) {
        handle_li.push(decoded.handle);
      }
    }
    if handle_li.is_empty() {
      return Ok(Vec::new());
    }
    let proj = src_store.full_projection();
    let fetched_li = src_store
      .batch_get(txn, &handle_li, &proj)
      .await
      .map_err(store_diag)?;
    return build_target_rows_from_batch(&part_name, table, &src_meta, handle_li, fetched_li);
  }
  let mut scanned = Vec::new();
  for (part_name, src_meta, src_store) in store_li {
    let proj = src_store.full_projection();
    let pair_li = src_store
      .scan(txn, None, None, SCAN_LIMIT, &proj)
      .await
      .map_err(store_diag)?;
    scanned.extend(build_target_rows_from_pairs(
      &part_name, table, &src_meta, &src_store, pair_li,
    )?);
  }
  Ok(scanned)
}

type BatchRowLi = Vec<Option<Vec<(ColId, OwnedDatum)>>>;
type ScanPairLi = Vec<(Vec<u8>, Vec<(ColId, OwnedDatum)>)>;

fn build_target_rows_from_batch(
  part_name: &str,
  table: &TableMeta,
  src_meta: &TableMeta,
  handle_li: Vec<Handle>,
  fetched_li: BatchRowLi,
) -> PgResult<Vec<DmlTargetRow>> {
  let same_meta = src_meta.table_id == table.table_id;
  let child_handle = handle_col(src_meta);
  let mut out = Vec::with_capacity(fetched_li.len());
  for (pk_handle, row_opt) in handle_li.into_iter().zip(fetched_li) {
    let Some(val_li) = row_opt else {
      continue;
    };
    let parent_val_li = if same_meta {
      val_li
    } else {
      remap_row_if_needed(src_meta, table, &val_li)
    };
    out.push(DmlTargetRow {
      part_name: String::from(part_name),
      store: TableStore::new(src_meta.clone(), child_handle).map_err(store_diag)?,
      handle: pk_handle,
      val_li: parent_val_li,
    });
  }
  Ok(out)
}

fn build_target_rows_from_pairs(
  part_name: &str,
  table: &TableMeta,
  src_meta: &TableMeta,
  src_store: &TableStore,
  pair_li: ScanPairLi,
) -> PgResult<Vec<DmlTargetRow>> {
  let child_handle = handle_col(src_meta);
  let mut out = Vec::with_capacity(pair_li.len());
  for (raw_key, val_li) in pair_li {
    let handle = src_store.decode_row_handle(&raw_key).map_err(store_diag)?;
    let parent_val_li = remap_row_if_needed(src_meta, table, &val_li);
    out.push(DmlTargetRow {
      part_name: String::from(part_name),
      store: TableStore::new(src_meta.clone(), child_handle).map_err(store_diag)?,
      handle,
      val_li: parent_val_li,
    });
  }
  Ok(out)
}

/// Inputs needed to pessimistically lock and optionally EPQ-refresh one DML target row.
struct LockRefreshReq<'a> {
  table: &'a TableMeta,
  store: &'a TableStore,
  row_uid: &'a Vec<u8>,
  plan_ref: &'a PlanRef<'a>,
  slot: &'a SlotValue,
  sys_host: Option<&'a PgHost>,
  filter_opt: Option<ExprId>,
  extra: &'a [OwnedDatum],
  snap_val_li: &'a [(ColId, OwnedDatum)],
  snap_eval_row: DataRow,
}

type RefreshedDmlRow = (Option<Vec<u8>>, Vec<(ColId, OwnedDatum)>, DataRow);

/// Locks a DML candidate row and re-evaluates its filter under `READ COMMITTED`.
async fn lock_and_refresh_dml_row(
  txn: &mut SqlTxn,
  req: LockRefreshReq<'_>,
) -> PgResult<Option<RefreshedDmlRow>> {
  let LockRefreshReq {
    table,
    store,
    row_uid,
    plan_ref,
    slot,
    sys_host,
    filter_opt,
    extra,
    snap_val_li,
    snap_eval_row,
  } = req;
  if !txn.isolation().is_read_committed() {
    txn
      .lock_key_li(
        from_ref(row_uid),
        StoreLockStrength::Update,
        LockWait::Block,
      )
      .await
      .map_err(store_diag)?;
    return Ok(Some((None, snap_val_li.to_vec(), snap_eval_row)));
  }
  let Some(fresh_raw) = txn
    .get_for_update(row_uid, StoreLockStrength::Update, LockWait::Block)
    .await
    .map_err(store_diag)?
  else {
    return Ok(None);
  };
  let full_proj = store.full_projection();
  let child_val_li = store.decode(&fresh_raw, &full_proj).map_err(store_diag)?;
  let parent_val_li = remap_row_if_needed(store.meta(), table, &child_val_li);
  let mut fresh_eval = value_row(&parent_val_li);
  fresh_eval.extend(extra.iter().cloned());
  if let Some(filter) = filter_opt {
    let eval_env = EvalEnv {
      host: sys_host,
      policy: dialect_policy::<PgDialect>(),
      now_micro: Some(anydb_base::now_us()),
      effect: sys_host.and_then(|host| host.effect()),
    };
    if !predicate_holds_env(plan_ref, filter, &fresh_eval, slot, eval_env).map_err(exec_diag)? {
      return Ok(None);
    }
  }
  Ok(Some((Some(fresh_raw), parent_val_li, fresh_eval)))
}

async fn run_update(ctx: DmlExecCtx<'_>, update: &UpdateNode) -> PgResult<DmlOut> {
  let DmlExecCtx {
    bridge,
    plan,
    plan_ref,
    slot,
    sys_host,
    param_li,
  } = ctx;
  let table = bridge.table_meta(update.table_id)?;
  let handle = handle_col(&table);
  let from_plan_id_li = plan_ref
    .plan_ref_li
    .get(update.from_plan_li.start as usize..update.from_plan_li.end as usize)
    .map(<[PlanId]>::to_vec)
    .unwrap_or_default();
  let mut from_row_li: Vec<Vec<DataRow>> = Vec::with_capacity(from_plan_id_li.len());
  for pid in from_plan_id_li {
    from_row_li.push(execute_query_plan(bridge, plan, param_li.to_vec(), Some(pid), None).await?);
  }

  let mut txn = bridge.txn.lock().await;
  let has_triggers = needs_pl_host(bridge.engine, &table);
  let has_checks = table
    .constraint_li
    .iter()
    .any(|c| c.kind == ConstraintKind::Check);
  let has_generated = table
    .column_li
    .iter()
    .any(|c| c.attgenerated != GeneratedKind::None);
  let has_gin = bridge.engine.tier2.has_gin(table.table_id.get());
  let need_pl_session = has_triggers || has_checks || has_generated;
  let mut pl_host = if need_pl_session {
    Some(
      pinned(|| {
        build_pl_host(
          bridge.engine,
          bridge.auth,
          bridge.bypass_rls,
          &mut txn,
          PlHostOpts {
            full_snapshot: has_triggers,
            budget: bridge.budget,
          },
          bridge.guc,
        )
      })
      .await?,
    )
  } else {
    None
  };
  let mut capture = if has_triggers {
    TransitionCapture::new(true, true, bridge.engine.exec.work_mem)
  } else {
    TransitionCapture::new(false, false, 0)
  };
  let mut spill = HioSpill::default();

  if has_triggers && let Some(host) = pl_host.as_mut() {
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: table.table_id.get(),
        meta: &table,
        event: Event::Update,
        timing: Timing::Before,
        host,
        capture: None,
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }

  let assignment_li = assignment_li(plan_ref, update.assignment_li.clone())?;
  let target_col_li: Vec<ColId> = assignment_li.iter().map(|a| a.col_id).collect();
  let store_li = collect_target_stores(bridge, &table, handle)?;
  for (_, meta, _) in &store_li {
    if meta.table_id != table.table_id {
      txn.set_schema_fence(SchemaFence::from_meta(meta));
    }
  }
  let fk_li = table_fk_li(bridge.engine, bridge.auth, update.table_id);
  let need_validate = !fk_li.is_empty()
    || has_checks
    || table.column_li.iter().any(|c| !c.dropped && c.not_null)
    || table
      .constraint_li
      .iter()
      .any(|c| c.kind == ConstraintKind::NotNull)
    || table.column_li.iter().any(|c| c.enum_type_oid.is_some());
  let col_pos_li = if has_gin {
    col_pos_map(&table)
  } else {
    Vec::new()
  };
  let is_partitioned =
    bridge
      .engine
      .tier2
      .is_partitioned(table.tenant_id, table.db_id, table.name.as_str());
  let dest_base_store = if !is_partitioned {
    Some(TableStore::new(table.clone(), handle).map_err(store_diag)?)
  } else {
    None
  };

  let raw_target_li = load_dml_target_rows(
    &mut txn,
    TargetFetchReq {
      table: &table,
      plan_ref,
      slot,
      filter_opt: update.filter,
      allow_point_get: from_row_li.is_empty() && !is_partitioned,
      store_li,
    },
  )
  .await?;
  let scanned: Vec<UpdateRow> = raw_target_li
    .into_iter()
    .map(|row| UpdateRow {
      part_name: row.part_name,
      old_store: row.store,
      old_key: row.handle,
      val_li: row.val_li,
    })
    .collect();

  let joined_row_li = combine_extra_row_li(&from_row_li);
  let mut out = Vec::new();
  let mut after_row_li: Vec<AfterRowPending> = Vec::new();
  let mut affected_cnt = 0_usize;
  let mut updated_key_set: HashSet<Vec<u8>> = HashSet::default();

  for UpdateRow {
    part_name: old_part,
    old_store,
    old_key,
    val_li: value_li,
  } in scanned
  {
    check_abort(bridge.abort)?;
    let old_row_val_li = value_row(&value_li);
    let row_uid = old_store.row_key(&old_key);

    for extra in &joined_row_li {
      if updated_key_set.contains(&row_uid) {
        break;
      }
      let mut eval_row = old_row_val_li.clone();
      eval_row.extend(extra.iter().cloned());
      let eval_env = EvalEnv {
        host: sys_host,
        policy: dialect_policy::<PgDialect>(),
        now_micro: Some(anydb_base::now_us()),
        effect: sys_host.and_then(|host| host.effect()),
      };
      if let Some(filter) = update.filter
        && !predicate_holds_env(plan_ref, filter, &eval_row, slot, eval_env).map_err(exec_diag)?
      {
        continue;
      }
      let Some((fresh_raw_opt, value_li, eval_row)) = lock_and_refresh_dml_row(
        &mut txn,
        LockRefreshReq {
          table: &table,
          store: &old_store,
          row_uid: &row_uid,
          plan_ref,
          slot,
          sys_host,
          filter_opt: update.filter,
          extra,
          snap_val_li: &value_li,
          snap_eval_row: eval_row,
        },
      )
      .await?
      else {
        continue;
      };
      updated_key_set.insert(row_uid.clone());

      let mut new_value_li = value_li.clone();
      for assignment in &assignment_li {
        if let Some(col_meta) = table.column(assignment.col_id)
          && col_meta.attgenerated != GeneratedKind::None
        {
          return Err(pg_error(
            "428C9",
            format!(
              "column \"{}\" can only be updated to DEFAULT",
              col_meta.name.as_str()
            ),
          ));
        }
        let value = eval_expr_with_refill(bridge.engine, bridge.budget, || {
          eval_expr_env(plan_ref, assignment.value, &eval_row, slot, eval_env)
        })
        .await
        .map_err(exec_diag)?;
        let coerced = if let Some(col_meta) = table.column(assignment.col_id) {
          coerce_for_column(col_meta, value)?
        } else {
          value
        };
        if let Some((_, existing)) = new_value_li
          .iter_mut()
          .find(|(col, _)| *col == assignment.col_id)
        {
          *existing = coerced;
        }
      }

      let mut new_img = if has_triggers || has_gin || has_checks {
        Some(to_row_image(&table, &new_value_li))
      } else {
        None
      };
      if has_triggers
        && let Some(host) = pl_host.as_mut()
        && let Some(img) = new_img.take()
      {
        let old_img = to_row_image(&table, &value_li);
        let before_act = bridge
          .engine
          .tier2
          .fire_before_row(BeforeRowReq {
            table_id: table.table_id.get(),
            meta: &table,
            event: Event::Update,
            old: Some(&old_img),
            new: img.clone(),
            target_col_li: &target_col_li,
            host,
            engine: bridge.engine,
            budget: bridge.budget,
            abort: bridge.abort,
          })
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
        match before_act.action {
          Action::Skip => continue,
          Action::Proceed(rewritten) => {
            from_row_image(&table, &rewritten, &mut new_value_li);
            new_img = Some(rewritten);
          }
          Action::Continue => {
            new_img = Some(img);
          }
        }
      }

      if has_generated && let Some(host) = pl_host.as_mut() {
        let mut img = to_row_image(&table, &new_value_li);
        recompute_generated_with_host(&table, &mut img, host)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        from_row_image(&table, &img, &mut new_value_li);
        if has_triggers || has_gin || has_checks {
          new_img = Some(img);
        }
      }

      if let Some(check) = update.check {
        let new_val_li = value_row(&new_value_li);
        if !predicate_holds(plan_ref, check, &new_val_li, slot).map_err(exec_diag)? {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
      }

      let resolved_dest = if is_partitioned {
        Some(resolve_target_partition(bridge, &table, &new_value_li)?)
      } else {
        None
      };
      let (dest_meta, dest_store) = match &resolved_dest {
        Some((m, s)) => (m, s),
        None => (
          &table,
          dest_base_store
            .as_ref()
            .ok_or_else(|| internal("base store missing"))?,
        ),
      };
      if resolved_dest.is_some() {
        txn.set_schema_fence(SchemaFence::from_meta(dest_meta));
      }
      let dest_row = remap_row_if_needed(&table, dest_meta, &new_value_li);
      let dest_img = has_checks.then(|| to_row_image(dest_meta, &dest_row));
      if need_validate {
        validate_row_constraints(ValidateRowArgs {
          bridge,
          table: dest_meta,
          fk_li: &fk_li,
          row: &dest_row,
          row_img: dest_img.as_ref(),
          pl_host: pl_host.as_mut(),
          txn: &mut txn,
        })
        .await?;
      }

      let moved = dest_meta.name.as_str() != old_part.as_str();
      let new_key = match encode_pk_handle(dest_meta, &dest_row) {
        Some(handle) => handle,
        None if moved => Handle::Int(
          bridge
            .engine
            .alloc_row_id(dest_meta.tenant_id, dest_meta.db_id, bridge.budget)
            .await
            .map_err(store_diag)?,
        ),
        None => old_key.clone(),
      };
      if moved || new_key != old_key {
        old_store
          .delete_with_old(&mut txn, &old_key, fresh_raw_opt.as_deref())
          .await
          .map_err(store_diag)?;
        dest_store
          .insert(&mut txn, &new_key, &dest_row)
          .map_err(store_diag)?;
      } else {
        dest_store
          .update_with_old(&mut txn, &old_key, &dest_row, fresh_raw_opt.as_deref())
          .await
          .map_err(store_diag)?;
      }

      if has_gin && let Some(img) = new_img.as_ref() {
        let mut pending = bridge.gin_pending.borrow_mut();
        pending.stage_delete(&bridge.engine.tier2, table.table_id.get(), &old_key);
        pending.stage_upsert(
          &bridge.engine.tier2,
          table.table_id.get(),
          &new_key,
          &img.val_li,
          &col_pos_li,
        );
      }
      if has_triggers && let Some(img) = new_img {
        let old_img = to_row_image(&table, &value_li);
        Tier2State::capture_transition_row(
          &mut capture,
          &mut spill,
          Some(old_img.clone()),
          Some(img.clone()),
        )
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
        after_row_li.push(AfterRowPending {
          event: Event::Update,
          old: Some(old_img),
          new: Some(img),
          target_col_li: target_col_li.clone(),
        });
      }

      if !update.returning_li.is_empty() {
        out.push(returning_row(ReturningRowArgs {
          plan_ref,
          slot,
          sys_host,
          range: update.returning_li.clone(),
          returning_old_new: update.returning_old_new.as_ref(),
          old_row: Some(&value_li),
          new_row: &new_value_li,
          default_to_old: false,
        })?);
      }
      affected_cnt = affected_cnt.saturating_add(1);
    }
  }

  if has_triggers && let Some(host) = pl_host.as_mut() {
    flush_after_row_li(
      bridge,
      &table,
      &after_row_li,
      host,
      &mut capture,
      &mut spill,
    )
    .await?;
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: table.table_id.get(),
        meta: &table,
        event: Event::Update,
        timing: Timing::After,
        host,
        capture: Some(&mut capture),
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
    capture
      .clear(&mut spill)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  if let Some(host) = pl_host.as_mut() {
    flush_pl_host(
      bridge.engine,
      host,
      &mut txn,
      &bridge.gin_pending,
      bridge.budget,
    )
    .await?;
  }

  Ok(DmlOut {
    row_li: out,
    affected_cnt,
    tag: String::from("UPDATE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}

async fn run_delete(ctx: DmlExecCtx<'_>, delete: &DeleteNode) -> PgResult<DmlOut> {
  let DmlExecCtx {
    bridge,
    plan,
    plan_ref,
    slot,
    sys_host,
    param_li,
  } = ctx;
  let table = bridge.table_meta(delete.table_id)?;
  let handle = handle_col(&table);
  let using_plan_id_li = plan_ref
    .plan_ref_li
    .get(delete.using_plan_li.start as usize..delete.using_plan_li.end as usize)
    .map(<[PlanId]>::to_vec)
    .unwrap_or_default();
  let mut using_row_li: Vec<Vec<DataRow>> = Vec::with_capacity(using_plan_id_li.len());
  for pid in using_plan_id_li {
    using_row_li.push(execute_query_plan(bridge, plan, param_li.to_vec(), Some(pid), None).await?);
  }

  let mut txn = bridge.txn.lock().await;
  let has_triggers = needs_pl_host(bridge.engine, &table);
  let has_gin = bridge.engine.tier2.has_gin(table.table_id.get());
  let mut pl_host = if has_triggers {
    Some(
      build_pl_host(
        bridge.engine,
        bridge.auth,
        bridge.bypass_rls,
        &mut txn,
        PlHostOpts {
          full_snapshot: true,
          budget: bridge.budget,
        },
        bridge.guc,
      )
      .await?,
    )
  } else {
    None
  };
  let mut capture = if has_triggers {
    TransitionCapture::new(true, true, bridge.engine.exec.work_mem)
  } else {
    TransitionCapture::new(false, false, 0)
  };
  let mut spill = HioSpill::default();

  if has_triggers && let Some(host) = pl_host.as_mut() {
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: table.table_id.get(),
        meta: &table,
        event: Event::Delete,
        timing: Timing::Before,
        host,
        capture: None,
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }

  let store_li = collect_target_stores(bridge, &table, handle)?;
  for (_, meta, _) in &store_li {
    if meta.table_id != table.table_id {
      txn.set_schema_fence(SchemaFence::from_meta(meta));
    }
  }
  let is_partitioned =
    bridge
      .engine
      .tier2
      .is_partitioned(table.tenant_id, table.db_id, table.name.as_str());
  let raw_target_li = load_dml_target_rows(
    &mut txn,
    TargetFetchReq {
      table: &table,
      plan_ref,
      slot,
      filter_opt: delete.filter,
      allow_point_get: using_row_li.is_empty() && !is_partitioned,
      store_li,
    },
  )
  .await?;
  let scanned: Vec<DeleteRow> = raw_target_li
    .into_iter()
    .map(|row| DeleteRow {
      src_store: row.store,
      key: row.handle,
      val_li: row.val_li,
    })
    .collect();

  let joined_row_li = combine_extra_row_li(&using_row_li);
  let empty_new: Vec<(ColId, OwnedDatum)> = table
    .column_li
    .iter()
    .filter(|c| !c.dropped)
    .map(|c| (c.col_id, OwnedDatum::Null))
    .collect();
  let mut out = Vec::new();
  let mut after_row_li: Vec<AfterRowPending> = Vec::new();
  let mut affected_cnt = 0_usize;
  let mut deleted_key_set: HashSet<Vec<u8>> = HashSet::default();

  for DeleteRow {
    src_store,
    key,
    val_li: value_li,
  } in scanned
  {
    check_abort(bridge.abort)?;
    let row_val_li = value_row(&value_li);
    let row_uid = src_store.row_key(&key);

    for extra in &joined_row_li {
      if deleted_key_set.contains(&row_uid) {
        break;
      }
      let mut eval_row = row_val_li.clone();
      eval_row.extend(extra.iter().cloned());
      let eval_env = EvalEnv {
        host: sys_host,
        policy: dialect_policy::<PgDialect>(),
        now_micro: Some(anydb_base::now_us()),
        effect: sys_host.and_then(|host| host.effect()),
      };
      if let Some(filter) = delete.filter
        && !predicate_holds_env(plan_ref, filter, &eval_row, slot, eval_env).map_err(exec_diag)?
      {
        continue;
      }
      let Some((fresh_raw_opt, value_li, _eval_row)) = lock_and_refresh_dml_row(
        &mut txn,
        LockRefreshReq {
          table: &table,
          store: &src_store,
          row_uid: &row_uid,
          plan_ref,
          slot,
          sys_host,
          filter_opt: delete.filter,
          extra,
          snap_val_li: &value_li,
          snap_eval_row: eval_row,
        },
      )
      .await?
      else {
        continue;
      };
      deleted_key_set.insert(row_uid.clone());
      let old_img = if has_triggers {
        let img = to_row_image(&table, &value_li);
        if let Some(host) = pl_host.as_mut() {
          let before_act = bridge
            .engine
            .tier2
            .fire_before_row(BeforeRowReq {
              table_id: table.table_id.get(),
              meta: &table,
              event: Event::Delete,
              old: Some(&img),
              new: img.clone(),
              target_col_li: &[],
              host,
              engine: bridge.engine,
              budget: bridge.budget,
              abort: bridge.abort,
            })
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
          if matches!(before_act.action, Action::Skip) {
            continue;
          }
        }
        Some(img)
      } else {
        None
      };
      src_store
        .delete_with_old(&mut txn, &key, fresh_raw_opt.as_deref())
        .await
        .map_err(store_diag)?;
      if has_gin {
        bridge.gin_pending.borrow_mut().stage_delete(
          &bridge.engine.tier2,
          table.table_id.get(),
          &key,
        );
      }
      if let Some(img) = old_img {
        Tier2State::capture_transition_row(&mut capture, &mut spill, Some(img.clone()), None)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
        after_row_li.push(AfterRowPending {
          event: Event::Delete,
          old: Some(img),
          new: None,
          target_col_li: Vec::new(),
        });
      }

      if !delete.returning_li.is_empty() {
        out.push(returning_row(ReturningRowArgs {
          plan_ref,
          slot,
          sys_host,
          range: delete.returning_li.clone(),
          returning_old_new: delete.returning_old_new.as_ref(),
          old_row: Some(&value_li),
          new_row: &empty_new,
          default_to_old: true,
        })?);
      }
      affected_cnt = affected_cnt.saturating_add(1);
    }
  }

  if has_triggers && let Some(host) = pl_host.as_mut() {
    flush_after_row_li(
      bridge,
      &table,
      &after_row_li,
      host,
      &mut capture,
      &mut spill,
    )
    .await?;
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: table.table_id.get(),
        meta: &table,
        event: Event::Delete,
        timing: Timing::After,
        host,
        capture: Some(&mut capture),
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
    capture
      .clear(&mut spill)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    flush_pl_host(
      bridge.engine,
      host,
      &mut txn,
      &bridge.gin_pending,
      bridge.budget,
    )
    .await?;
  }

  Ok(DmlOut {
    row_li: out,
    affected_cnt,
    tag: String::from("DELETE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}

async fn run_merge(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  param_li: &[OwnedDatum],
  merge: &MergeNode,
) -> PgResult<DmlOut> {
  let table = bridge.table_meta(merge.table_id)?;
  let handle_id = handle_col(&table);
  let store = TableStore::new(table.clone(), handle_id).map_err(store_diag)?;
  let projection = store.full_projection();
  let source_row_li =
    execute_query_plan(bridge, plan, param_li.to_vec(), Some(merge.source), None).await?;

  let mut txn = bridge.txn.lock().await;
  let need_host = needs_pl_host(bridge.engine, &table);
  let mut pl_host = build_pl_host(
    bridge.engine,
    bridge.auth,
    bridge.bypass_rls,
    &mut txn,
    PlHostOpts {
      full_snapshot: need_host,
      budget: bridge.budget,
    },
    bridge.guc,
  )
  .await?;
  let target_pair_li = store
    .scan(&mut txn, None, None, SCAN_LIMIT, &projection)
    .await
    .map_err(store_diag)?;
  type TargetRowEntry = (Handle, Vec<(ColId, OwnedDatum)>);
  let mut target_row_li: Vec<TargetRowEntry> = Vec::with_capacity(target_pair_li.len());
  for (raw_key, value_li) in target_pair_li {
    if let Some(using_filter) = merge.using_filter {
      let target_val_li = value_row(&value_li);
      if !predicate_holds(plan_ref, using_filter, &target_val_li, slot).map_err(exec_diag)? {
        continue;
      }
    }
    let key = store.decode_row_handle(&raw_key).map_err(store_diag)?;
    target_row_li.push((key, value_li));
  }
  let when_li = merge_when_li(plan_ref, merge.when_li.clone())?;
  let fk_li = table_fk_li(bridge.engine, bridge.auth, merge.table_id);
  let col_pos_li = col_pos_map(&table);
  let empty_row: Vec<(ColId, OwnedDatum)> = projection
    .iter()
    .map(|cid| (*cid, OwnedDatum::Null))
    .collect();

  let mut matched_li = vec![false; target_row_li.len()];
  let mut touched_li = vec![false; target_row_li.len()];
  let mut out = Vec::new();
  let mut affected_cnt = 0_usize;

  for source_row in &source_row_li {
    check_abort(bridge.abort)?;
    let mut any_match = false;
    for (index, (key, target_row)) in target_row_li.iter().enumerate() {
      let mut combined = value_row(target_row);
      combined.extend(source_row.iter().cloned());
      if !predicate_holds(plan_ref, merge.on, &combined, slot).map_err(exec_diag)? {
        continue;
      }
      any_match = true;
      matched_li[index] = true;
      let Some(when) = pick_merge_action(plan_ref, slot, &when_li, MergeMatch::Matched, &combined)?
      else {
        continue;
      };
      let action = &when.action;
      if matches!(
        action,
        MergeActionPlan::Update { .. } | MergeActionPlan::Delete
      ) {
        if touched_li[index] {
          return Err(pg_error(
            SQLSTATE_CARDINALITY_VIOLATION,
            "MERGE command cannot affect row a second time",
          ));
        }
        touched_li[index] = true;
      }
      match action {
        MergeActionPlan::Nothing => continue,
        MergeActionPlan::Delete => {
          if let Some(using_filter) = when.using_filter
            && !predicate_holds(plan_ref, using_filter, &value_row(target_row), slot)
              .map_err(exec_diag)?
          {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              "new row violates row security policy",
            ));
          }
          txn
            .lock_key_li(
              &[store.row_key(key)],
              StoreLockStrength::Update,
              LockWait::Block,
            )
            .await
            .map_err(store_diag)?;
          store.delete(&mut txn, key).await.map_err(store_diag)?;
          bridge.gin_pending.borrow_mut().stage_delete(
            &bridge.engine.tier2,
            table.table_id.get(),
            key,
          );
          if !merge.returning_li.is_empty() {
            out.push(returning_row(ReturningRowArgs {
              plan_ref,
              slot,
              sys_host: None,
              range: merge.returning_li.clone(),
              returning_old_new: merge.returning_old_new.as_ref(),
              old_row: Some(target_row),
              new_row: &empty_row,
              default_to_old: true,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
        }
        MergeActionPlan::Update { .. } => {
          if let Some(using_filter) = when.using_filter
            && !predicate_holds(plan_ref, using_filter, &value_row(target_row), slot)
              .map_err(exec_diag)?
          {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              "new row violates row security policy",
            ));
          }
          let mut updated =
            merge_updated_li(plan_ref, slot, &projection, target_row, action, &combined)?;
          let mut img = to_row_image(&table, &updated);
          recompute_generated_with_host(&table, &mut img, &mut pl_host)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          from_row_image(&table, &img, &mut updated);
          if let Some(check) = when.check
            && !predicate_holds(plan_ref, check, &value_row(&updated), slot).map_err(exec_diag)?
          {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              "new row violates row security policy",
            ));
          }
          validate_row_constraints(ValidateRowArgs {
            bridge,
            table: &table,
            fk_li: &fk_li,
            row: &updated,
            row_img: Some(&img),
            pl_host: Some(&mut pl_host),
            txn: &mut txn,
          })
          .await?;
          txn
            .lock_key_li(
              &[store.row_key(key)],
              StoreLockStrength::Update,
              LockWait::Block,
            )
            .await
            .map_err(store_diag)?;
          let new_key = encode_pk_handle(&table, &updated).unwrap_or_else(|| key.clone());
          if new_key != *key {
            store.delete(&mut txn, key).await.map_err(store_diag)?;
            store
              .insert(&mut txn, &new_key, &updated)
              .map_err(store_diag)?;
          } else {
            store
              .update(&mut txn, key, &updated)
              .await
              .map_err(store_diag)?;
          }
          let mut pending = bridge.gin_pending.borrow_mut();
          pending.stage_delete(&bridge.engine.tier2, table.table_id.get(), key);
          pending.stage_upsert(
            &bridge.engine.tier2,
            table.table_id.get(),
            &new_key,
            &img.val_li,
            &col_pos_li,
          );
          if !merge.returning_li.is_empty() {
            out.push(returning_row(ReturningRowArgs {
              plan_ref,
              slot,
              sys_host: None,
              range: merge.returning_li.clone(),
              returning_old_new: merge.returning_old_new.as_ref(),
              old_row: Some(target_row),
              new_row: &updated,
              default_to_old: false,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
        }
        MergeActionPlan::Insert { .. } => {
          let mut inserted =
            merge_insert_row(plan_ref, slot, &projection, &table, action, &combined)?;
          let mut img = to_row_image(&table, &inserted);
          recompute_generated_with_host(&table, &mut img, &mut pl_host)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          from_row_image(&table, &img, &mut inserted);
          if let Some(check) = when.check
            && !predicate_holds(plan_ref, check, &value_row(&inserted), slot).map_err(exec_diag)?
          {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              "new row violates row security policy",
            ));
          }
          validate_row_constraints(ValidateRowArgs {
            bridge,
            table: &table,
            fk_li: &fk_li,
            row: &inserted,
            row_img: Some(&img),
            pl_host: Some(&mut pl_host),
            txn: &mut txn,
          })
          .await?;
          let new_key =
            row_handle_for_insert(bridge.engine, &table, &inserted, bridge.budget).await?;
          store
            .insert(&mut txn, &new_key, &inserted)
            .map_err(store_diag)?;
          bridge.gin_pending.borrow_mut().stage_upsert(
            &bridge.engine.tier2,
            table.table_id.get(),
            &new_key,
            &img.val_li,
            &col_pos_li,
          );
          if !merge.returning_li.is_empty() {
            out.push(returning_row(ReturningRowArgs {
              plan_ref,
              slot,
              sys_host: None,
              range: merge.returning_li.clone(),
              returning_old_new: merge.returning_old_new.as_ref(),
              old_row: Some(&empty_row),
              new_row: &inserted,
              default_to_old: false,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
        }
      }
    }
    if !any_match {
      let mut combined = vec![OwnedDatum::Null; projection.len()];
      combined.extend(source_row.iter().cloned());
      if let Some(when) = pick_merge_action(
        plan_ref,
        slot,
        &when_li,
        MergeMatch::NotMatchedByTarget,
        &combined,
      )? && matches!(when.action, MergeActionPlan::Insert { .. })
      {
        let mut inserted =
          merge_insert_row(plan_ref, slot, &projection, &table, &when.action, &combined)?;
        let mut img = to_row_image(&table, &inserted);
        recompute_generated_with_host(&table, &mut img, &mut pl_host)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        from_row_image(&table, &img, &mut inserted);
        if let Some(check) = when.check
          && !predicate_holds(plan_ref, check, &value_row(&inserted), slot).map_err(exec_diag)?
        {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
        validate_row_constraints(ValidateRowArgs {
          bridge,
          table: &table,
          fk_li: &fk_li,
          row: &inserted,
          row_img: Some(&img),
          pl_host: Some(&mut pl_host),
          txn: &mut txn,
        })
        .await?;
        let new_key =
          row_handle_for_insert(bridge.engine, &table, &inserted, bridge.budget).await?;
        store
          .insert(&mut txn, &new_key, &inserted)
          .map_err(store_diag)?;
        bridge.gin_pending.borrow_mut().stage_upsert(
          &bridge.engine.tier2,
          table.table_id.get(),
          &new_key,
          &img.val_li,
          &col_pos_li,
        );
        if !merge.returning_li.is_empty() {
          out.push(returning_row(ReturningRowArgs {
            plan_ref,
            slot,
            sys_host: None,
            range: merge.returning_li.clone(),
            returning_old_new: merge.returning_old_new.as_ref(),
            old_row: Some(&empty_row),
            new_row: &inserted,
            default_to_old: false,
          })?);
        }
        affected_cnt = affected_cnt.saturating_add(1);
      }
    }
  }
  for (index, (key, target_row)) in target_row_li.iter().enumerate() {
    if matched_li[index] {
      continue;
    }
    let combined = value_row(target_row);
    let Some(when) = pick_merge_action(
      plan_ref,
      slot,
      &when_li,
      MergeMatch::NotMatchedBySource,
      &combined,
    )?
    else {
      continue;
    };
    let action = &when.action;
    match action {
      MergeActionPlan::Delete => {
        if let Some(using_filter) = when.using_filter
          && !predicate_holds(plan_ref, using_filter, &value_row(target_row), slot)
            .map_err(exec_diag)?
        {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
        store.delete(&mut txn, key).await.map_err(store_diag)?;
        bridge.gin_pending.borrow_mut().stage_delete(
          &bridge.engine.tier2,
          table.table_id.get(),
          key,
        );
        if !merge.returning_li.is_empty() {
          out.push(returning_row(ReturningRowArgs {
            plan_ref,
            slot,
            sys_host: None,
            range: merge.returning_li.clone(),
            returning_old_new: merge.returning_old_new.as_ref(),
            old_row: Some(target_row),
            new_row: &empty_row,
            default_to_old: true,
          })?);
        }
        affected_cnt = affected_cnt.saturating_add(1);
      }
      MergeActionPlan::Update { .. } => {
        if let Some(using_filter) = when.using_filter
          && !predicate_holds(plan_ref, using_filter, &value_row(target_row), slot)
            .map_err(exec_diag)?
        {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
        let mut updated =
          merge_updated_li(plan_ref, slot, &projection, target_row, action, &combined)?;
        let mut img = to_row_image(&table, &updated);
        recompute_generated_with_host(&table, &mut img, &mut pl_host)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        from_row_image(&table, &img, &mut updated);
        if let Some(check) = when.check
          && !predicate_holds(plan_ref, check, &value_row(&updated), slot).map_err(exec_diag)?
        {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
        validate_row_constraints(ValidateRowArgs {
          bridge,
          table: &table,
          fk_li: &fk_li,
          row: &updated,
          row_img: Some(&img),
          pl_host: Some(&mut pl_host),
          txn: &mut txn,
        })
        .await?;
        let new_key = encode_pk_handle(&table, &updated).unwrap_or_else(|| key.clone());
        if new_key != *key {
          store.delete(&mut txn, key).await.map_err(store_diag)?;
          store
            .insert(&mut txn, &new_key, &updated)
            .map_err(store_diag)?;
        } else {
          store
            .update(&mut txn, key, &updated)
            .await
            .map_err(store_diag)?;
        }
        if !merge.returning_li.is_empty() {
          out.push(returning_row(ReturningRowArgs {
            plan_ref,
            slot,
            sys_host: None,
            range: merge.returning_li.clone(),
            returning_old_new: merge.returning_old_new.as_ref(),
            old_row: Some(target_row),
            new_row: &updated,
            default_to_old: false,
          })?);
        }
        affected_cnt = affected_cnt.saturating_add(1);
      }
      MergeActionPlan::Nothing | MergeActionPlan::Insert { .. } => {}
    }
  }

  flush_pl_host(
    bridge.engine,
    &mut pl_host,
    &mut txn,
    &bridge.gin_pending,
    bridge.budget,
  )
  .await?;
  Ok(DmlOut {
    row_li: out,
    affected_cnt,
    tag: String::from("MERGE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}

async fn run_copy(
  bridge: &BridgeCtx<'_>,
  plan: &PlanIr,
  plan_ref: &PlanRef<'_>,
  param_li: &[OwnedDatum],
  copy: &CopyNode,
  raw_sql: &str,
) -> PgResult<DmlOut> {
  if copy.from_stdin {
    let Some(table_id) = copy.table_id else {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "COPY (query) FROM STDIN is not supported",
      ));
    };
    let table = bridge.table_meta(table_id)?;
    let projection = col_ref_li(plan_ref, copy.col_li.clone())?;
    if projection.is_empty() {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "COPY FROM STDIN requires at least one column",
      ));
    }
    let (binary, delimiter) = parse_copy_wire_format(raw_sql);
    let schema = bridge
      .engine
      .dir
      .borrow()
      .schema_by_id(table.tenant_id, table.db_id, table.schema_id)
      .map(|schema| schema.name.as_str().to_owned());
    return Ok(DmlOut {
      copy_in: Some(CopyInPayload {
        insert_sql: copy_insert_sql(&table, schema.as_deref(), &projection)?,
        binary,
        delimiter: u8::try_from(delimiter).unwrap_or(b'\t'),
        col_cnt: projection.len(),
      }),
      ..DmlOut::default()
    });
  }
  let (row_li, fallback_col_cnt) = if let Some(query) = copy.query {
    let row_li = execute_query_plan(bridge, plan, param_li.to_vec(), Some(query), None).await?;
    let col_cnt = plan.output_li().len().max(1);
    (row_li, col_cnt)
  } else if let Some(table_id) = copy.table_id {
    let table = bridge.table_meta(table_id)?;
    let store = TableStore::new(table.clone(), handle_col(&table)).map_err(store_diag)?;
    let projection = col_ref_li(plan_ref, copy.col_li.clone())?;
    let col_cnt = projection.len().max(1);
    let mut txn = bridge.txn.lock().await;
    let pair_li = store
      .scan(&mut txn, None, None, SCAN_LIMIT, &projection)
      .await
      .map_err(store_diag)?;
    let row_li = pair_li
      .into_iter()
      .map(|(_, value_li)| {
        projection
          .iter()
          .map(|col| {
            value_li
              .iter()
              .find(|(id, _)| id == col)
              .map_or(OwnedDatum::Null, |(_, value)| value.clone())
          })
          .collect()
      })
      .collect();
    (row_li, col_cnt)
  } else {
    (Vec::new(), 1)
  };

  let (binary, delimiter) = parse_copy_wire_format(raw_sql);
  let col_cnt = row_li.first().map_or(fallback_col_cnt, Vec::len).max(1);
  let (col_format_li, chunk_li) = if binary {
    let mut chunk_li = Vec::with_capacity(row_li.len().max(1) + 1);
    let mut header = Some({
      let mut buf = Vec::with_capacity(19);
      buf.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
      buf.extend_from_slice(&0_u32.to_be_bytes());
      buf.extend_from_slice(&0_u32.to_be_bytes());
      buf
    });
    let mut field_buf = Vec::with_capacity(64);
    for (idx, row) in row_li.iter().enumerate() {
      let mut frame = Vec::with_capacity(2 + row.len() * 12);
      let ncol = i16::try_from(row.len())
        .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "too many COPY columns"))?;
      frame.extend_from_slice(&ncol.to_be_bytes());
      for cell in row {
        if cell.is_null() {
          frame.extend_from_slice(&(-1_i32).to_be_bytes());
        } else {
          field_buf.clear();
          encode_datum_binary(cell.as_datum(), &mut field_buf)
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
          let len = i32::try_from(field_buf.len())
            .map_err(|_| PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "COPY field exceeds i32"))?;
          frame.extend_from_slice(&len.to_be_bytes());
          frame.extend_from_slice(&field_buf);
        }
      }
      if idx == 0 {
        // PostgreSQL emits the stream header together with the first row.
        let mut first = header.take().unwrap_or_default();
        first.extend_from_slice(&frame);
        chunk_li.push(first);
      } else {
        chunk_li.push(frame);
      }
    }
    if let Some(header) = header {
      chunk_li.push(header);
    }
    chunk_li.push((-1_i16).to_be_bytes().to_vec());
    (vec![FormatCode::Binary; col_cnt], chunk_li)
  } else {
    let chunk_li = copy_to_text_row_li(&row_li, delimiter);
    (vec![FormatCode::Text; col_cnt], chunk_li)
  };
  Ok(DmlOut {
    affected_cnt: row_li.len(),
    row_li: Vec::new(),
    tag: command_tag("COPY", row_li.len()),
    auto_id_fetch_cnt: 0,
    copy_in: None,
    copy_out: Some(CopyOutPayload {
      binary,
      col_format_li,
      chunk_li,
    }),
  })
}

/// Builds the parameterized `INSERT` that consumes one `COPY FROM STDIN` row.
fn copy_insert_sql(
  table: &TableMeta,
  schema: Option<&str>,
  projection: &[ColId],
) -> PgResult<String> {
  let mut sql = String::with_capacity(32 + projection.len() * 16);
  sql.push_str("INSERT INTO ");
  if let Some(schema) = schema {
    push_quoted_ident(&mut sql, schema);
    sql.push('.');
  }
  push_quoted_ident(&mut sql, table.name.as_str());
  sql.push_str(" (");
  for (idx, col_id) in projection.iter().enumerate() {
    let Some(col) = table.column(*col_id) else {
      return Err(pg_error(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "COPY column does not exist",
      ));
    };
    if idx > 0 {
      sql.push_str(", ");
    }
    push_quoted_ident(&mut sql, col.name.as_str());
  }
  sql.push_str(") VALUES (");
  for idx in 0..projection.len() {
    if idx > 0 {
      sql.push_str(", ");
    }
    let _ = write!(sql, "${}", idx + 1);
  }
  sql.push(')');
  Ok(sql)
}

/// Appends one identifier quoted with the PostgreSQL double-quote rule.
fn push_quoted_ident(out: &mut String, name: &str) {
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
}

fn parse_copy_wire_format(raw_sql: &str) -> (bool, char) {
  let Ok(parsed) = parse(raw_sql) else {
    let upper = raw_sql.to_ascii_uppercase();
    return (
      upper.contains("FORMAT BINARY") || upper.ends_with("BINARY"),
      '\t',
    );
  };
  let mut binary = false;
  let mut delimiter = '\t';
  for stmt_id in &parsed.stmt_li {
    if let Stmt::Copy(copy) = parsed.arena.stmt(*stmt_id) {
      for opt_id in parsed.arena.list_slice(copy.option_li) {
        if let Node::CopyOption(CopyOption { name, value, .. }) = parsed.arena.node(*opt_id) {
          let key = name.as_str().to_ascii_lowercase();
          if key == "binary" {
            binary = true;
          } else if key == "format"
            && let Some(val) = value
          {
            let text = match val {
              CopyValue::Name(ident) => ident.as_str(),
              CopyValue::String(s) => s.as_str(),
              CopyValue::Bool(flag) => {
                if *flag {
                  "true"
                } else {
                  "false"
                }
              }
              _ => "",
            };
            if text.eq_ignore_ascii_case("binary") {
              binary = true;
            } else if text.eq_ignore_ascii_case("csv") {
              delimiter = ',';
            }
          } else if key == "delimiter"
            && let Some(CopyValue::String(s)) = value
            && let Some(ch) = s.as_str().chars().next()
          {
            delimiter = ch;
          }
        }
      }
    }
  }
  (binary, delimiter)
}

fn collect_target_stores(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<TargetStoreSpec>> {
  if bridge
    .engine
    .tier2
    .is_partitioned(table.tenant_id, table.db_id, table.name.as_str())
  {
    let mut out = Vec::new();
    let mut stack =
      bridge
        .engine
        .tier2
        .partition_child_li(table.tenant_id, table.db_id, table.name.as_str());
    let dir = bridge.engine.dir.borrow();
    while let Some(route) = stack.pop() {
      if bridge
        .engine
        .tier2
        .is_partitioned(table.tenant_id, table.db_id, &route.child_name)
      {
        stack.extend(bridge.engine.tier2.partition_child_li(
          table.tenant_id,
          table.db_id,
          &route.child_name,
        ));
        continue;
      }
      if let Some(child_embed) =
        dir.table(bridge.auth.tenant_id, bridge.auth.db_id, &route.child_name)
      {
        let store = TableStore::new(child_embed.meta.clone(), handle_col(&child_embed.meta))
          .map_err(store_diag)?;
        out.push((route.child_name, child_embed.meta.clone(), store));
      }
    }
    return Ok(out);
  }
  let store = TableStore::new(table.clone(), handle).map_err(store_diag)?;
  Ok(vec![(table.name.as_str().to_owned(), table.clone(), store)])
}

fn resolve_target_partition(
  bridge: &BridgeCtx<'_>,
  parent: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<(TableMeta, TableStore)> {
  let mut current_meta = parent.clone();
  loop {
    let key_col_li = bridge
      .engine
      .tier2
      .partition_key_col_li(
        current_meta.tenant_id,
        current_meta.db_id,
        current_meta.name.as_str(),
      )
      .unwrap_or_default();
    let mut tuple: Vec<PartValue> = Vec::with_capacity(key_col_li.len());
    for cid in key_col_li {
      let val = row_value(row, cid);
      let pv = datum_to_part_value(&val).ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_CHECK_VIOLATION,
          format!(
            "no partition of relation \"{}\" found for row",
            current_meta.name.as_str()
          ),
        )
      })?;
      tuple.push(pv);
    }
    let route = bridge
      .engine
      .tier2
      .route_partition_row(
        current_meta.tenant_id,
        current_meta.db_id,
        current_meta.name.as_str(),
        &[tuple],
      )
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!(
            "partition directory for \"{}\" missing",
            current_meta.name.as_str()
          ),
        )
      })?
      .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err))?;
    let child_meta = bridge
      .engine
      .dir
      .borrow()
      .table(bridge.auth.tenant_id, bridge.auth.db_id, &route.child_name)
      .map(|embed| embed.meta.clone())
      .ok_or_else(|| {
        PgDiag::new(
          SQLSTATE_UNDEFINED_TABLE,
          format!("child partition \"{}\" does not exist", route.child_name),
        )
      })?;
    if bridge.engine.tier2.is_partitioned(
      child_meta.tenant_id,
      child_meta.db_id,
      child_meta.name.as_str(),
    ) {
      current_meta = child_meta;
      continue;
    }
    let handle = handle_col(&child_meta);
    let child_store = TableStore::new(child_meta.clone(), handle).map_err(store_diag)?;
    return Ok((child_meta, child_store));
  }
}

async fn validate_row_constraints(args: ValidateRowArgs<'_>) -> PgResult<()> {
  let ValidateRowArgs {
    bridge,
    table,
    fk_li,
    row,
    row_img,
    mut pl_host,
    txn,
  } = args;
  // 0. User-defined enum labels.
  validate_enum_row(bridge, table, row)?;
  // 1. NOT NULL columns and explicit NOT NULL constraints.
  for col in &table.column_li {
    if col.dropped || !col.not_null {
      continue;
    }
    if row_value(row, col.col_id).is_null() {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_NOT_NULL_VIOLATION,
          format!(
            "null value in column \"{}\" violates not-null constraint",
            col.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_column(col.name.as_str()),
      ));
    }
  }
  for constraint in &table.constraint_li {
    match constraint.kind {
      ConstraintKind::NotNull => {
        for cid in &constraint.col_li {
          if row_value(row, *cid).is_null() {
            let col_name = table.column(*cid).map_or("?", |c| c.name.as_str());
            return Err(Box::new(
              PgDiag::new(
                SQLSTATE_NOT_NULL_VIOLATION,
                format!("null value in column \"{col_name}\" violates not-null constraint"),
              )
              .with_table(table.name.as_str())
              .with_column(col_name)
              .with_constraint(constraint.name.as_str()),
            ));
          }
        }
      }
      ConstraintKind::Check => {
        if let Some(raw) = &constraint.expr_raw
          && let Ok(expr_sql) = from_utf8(raw)
          && let Some(host) = pl_host.as_deref_mut()
        {
          let owned_img;
          let check_img = match row_img {
            Some(img) => img,
            None => {
              owned_img = to_row_image(table, row);
              &owned_img
            }
          };
          let ok = host
            .eval_row_expr(table, expr_sql, None, Some(check_img))
            .map_err(|err| pg_error(SQLSTATE_CHECK_VIOLATION, err.to_string()))?;
          if matches!(ok, OwnedDatum::Bool(false)) {
            return Err(Box::new(
              PgDiag::new(
                SQLSTATE_CHECK_VIOLATION,
                format!(
                  "new row for relation \"{}\" violates check constraint \"{}\"",
                  table.name.as_str(),
                  constraint.name.as_str()
                ),
              )
              .with_table(table.name.as_str())
              .with_constraint(constraint.name.as_str()),
            ));
          }
        }
      }
      _ => {}
    }
  }

  // 2. Foreign key checks against referenced tables.
  for fk in fk_li {
    let mut fk_val_li = Vec::with_capacity(fk.col_li.len());
    for cid in &fk.col_li {
      fk_val_li.push(row_value(row, *cid));
    }
    if fk_val_li.iter().any(OwnedDatum::is_null) {
      continue;
    }
    let ref_meta = bridge
      .engine
      .dir
      .borrow()
      .table(
        bridge.auth.tenant_id,
        bridge.auth.db_id,
        fk.ref_table.as_str(),
      )
      .map(|embed| embed.meta.clone());
    let Some(ref_meta) = ref_meta else {
      continue;
    };
    let ref_col_li: Vec<ColId> = fk
      .ref_col_name_li
      .iter()
      .filter_map(|name| {
        ref_meta
          .column_li
          .iter()
          .find(|c| c.name.as_str() == name.as_str())
          .map(|c| c.col_id)
      })
      .collect();
    if ref_col_li.len() != fk_val_li.len() {
      continue;
    }
    let ref_store = TableStore::new(ref_meta.clone(), handle_col(&ref_meta)).map_err(store_diag)?;
    let pk_cnt = pk_col_li(&ref_meta).map_or(0, <[ColId]>::len);
    let paired: Vec<(ColId, OwnedDatum)> = ref_col_li
      .iter()
      .copied()
      .zip(fk_val_li.iter().cloned())
      .collect();
    let matched = if ref_col_li.len() == pk_cnt
      && let Some(ref_handle) = encode_pk_handle(&ref_meta, &paired)
    {
      ref_store
        .get(txn, &ref_handle, &ref_col_li)
        .await
        .map_err(store_diag)?
        .is_some()
    } else {
      let existing = ref_store
        .scan(txn, None, None, SCAN_LIMIT, &ref_col_li)
        .await
        .map_err(store_diag)?;
      existing.iter().any(|(_, ref_row)| {
        ref_col_li.iter().zip(&fk_val_li).all(|(cid, expected)| {
          let actual = row_value(ref_row, *cid);
          anydb_exec::cmp_datum(&actual, expected) == Ordering::Equal
        })
      })
    };
    if !matched {
      return Err(Box::new(
        PgDiag::new(
          SQLSTATE_FOREIGN_KEY_VIOLATION,
          format!(
            "insert or update on table \"{}\" violates foreign key constraint \"{}\"",
            table.name.as_str(),
            fk.name.as_str()
          ),
        )
        .with_table(table.name.as_str())
        .with_constraint(fk.name.as_str()),
      ));
    }
  }

  Ok(())
}

/// Rejects a label missing from one user-defined enum type.
fn check_enum_label(item: &anydb_catalog::EnumTypeMeta, value: &OwnedDatum) -> PgResult<()> {
  match value {
    OwnedDatum::Text(text) => {
      if !item.has_label(text.as_str()) {
        return Err(pg_error(
          "22P02",
          format!(
            "invalid input value for enum {}: \"{}\"",
            item.name.as_str(),
            text.as_str()
          ),
        ));
      }
      Ok(())
    }
    OwnedDatum::Array(array) => {
      let raw = array.as_ref();
      for index in 0..raw.len() {
        let element = raw.get_owned(index).unwrap_or(OwnedDatum::Null);
        check_enum_label(item, &element)?;
      }
      Ok(())
    }
    _ => Ok(()),
  }
}

/// Validates every enum-typed column of one row.
fn validate_enum_row(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> PgResult<()> {
  if !table
    .column_li
    .iter()
    .any(|col| col.enum_type_oid.is_some())
  {
    return Ok(());
  }
  let dir = bridge.engine.dir.borrow();
  for col in &table.column_li {
    let Some(oid) = col.enum_type_oid else {
      continue;
    };
    let Some(item) = dir.enum_by_oid(bridge.auth.tenant_id, bridge.auth.db_id, oid) else {
      continue;
    };
    check_enum_label(item, &row_value(row, col.col_id))?;
  }
  Ok(())
}

struct ReturningRowArgs<'a> {
  plan_ref: &'a PlanRef<'a>,
  slot: &'a SlotValue,
  sys_host: Option<&'a PgHost>,
  range: Range<u32>,
  returning_old_new: Option<&'a ReturningOldNew>,
  old_row: Option<&'a [(ColId, OwnedDatum)]>,
  new_row: &'a [(ColId, OwnedDatum)],
  default_to_old: bool,
}

fn returning_row(args: ReturningRowArgs<'_>) -> PgResult<DataRow> {
  let ReturningRowArgs {
    plan_ref,
    slot,
    sys_host,
    range,
    returning_old_new,
    old_row,
    new_row,
    default_to_old,
  } = args;
  let expr_li = expr_ref_li(plan_ref, range)?;
  let explicit_old_new = returning_old_new.is_some_and(|cfg| cfg.explicit);
  let eval_row = if explicit_old_new {
    let mut combined = match old_row {
      Some(old) => value_row(old),
      None => vec![OwnedDatum::Null; new_row.len()],
    };
    combined.extend(value_row(new_row));
    combined
  } else if default_to_old && let Some(old) = old_row {
    value_row(old)
  } else {
    value_row(new_row)
  };
  let eval_env = EvalEnv {
    host: sys_host,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(anydb_base::now_us()),
    effect: sys_host.and_then(|host| host.effect()),
  };
  let mut out = Vec::with_capacity(expr_li.len());
  for expr in expr_li {
    out.push(eval_expr_env(plan_ref, expr, &eval_row, slot, eval_env).map_err(exec_diag)?);
  }
  Ok(out)
}

fn combine_extra_row_li(plan_row_li: &[Vec<DataRow>]) -> Vec<DataRow> {
  if plan_row_li.is_empty() {
    return vec![Vec::new()];
  }
  let mut acc = vec![Vec::new()];
  for table_row_li in plan_row_li {
    if table_row_li.is_empty() {
      return Vec::new();
    }
    let mut next = Vec::with_capacity(acc.len().saturating_mul(table_row_li.len()));
    for prefix in &acc {
      for extra in table_row_li {
        let mut combined = prefix.clone();
        combined.extend(extra.iter().cloned());
        next.push(combined);
      }
    }
    acc = next;
  }
  acc
}

/// Evaluates every omitted column default for one insert row.
///
/// `full_row` fills omitted columns with the stored expression text so catalog
/// introspection sees the source. Before triggers, constraints or storage run,
/// replace those placeholders with the value PostgreSQL would compute, which
/// keeps volatile defaults such as `now()` per row.
async fn apply_default_li(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  supplied: &[(ColId, OwnedDatum)],
  row: &mut [(ColId, OwnedDatum)],
  host: &mut PlSessionHost,
) -> PgResult<()> {
  for (col_id, value) in row.iter_mut() {
    if supplied.iter().any(|(id, _)| id == col_id) {
      continue;
    }
    let Some(meta) = table.column(*col_id) else {
      continue;
    };
    if meta.attgenerated != GeneratedKind::None {
      continue;
    }
    let Some(OwnedDatum::Text(expr)) = &meta.default_val else {
      continue;
    };
    // The PL/pgSQL host evaluates defaults synchronously, so reserve every
    // `nextval` value the expression mentions before entering it.
    prefetch_default_nextval_li(bridge, expr.as_str()).await?;
    let raw = host
      .eval_row_expr(table, expr.as_str(), None, None)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    *value = coerce_for_column(meta, raw)?;
  }
  Ok(())
}

/// Reserves one value for every `nextval('...')` call in a default expression.
async fn prefetch_default_nextval_li(bridge: &BridgeCtx<'_>, expr: &str) -> PgResult<()> {
  let engine = bridge.engine;
  let auth = bridge.auth;
  for name in nextval_name_li(expr) {
    let resolved = {
      let dir = engine.dir.borrow();
      let qualified = name
        .rsplit_once('.')
        .map(|(schema, seq)| (schema.trim(), seq.trim()));
      match qualified {
        Some((schema_name, seq_name)) => dir
          .schema(auth.tenant_id, auth.db_id, schema_name)
          .and_then(|schema| {
            dir
              .sequence_in(auth.tenant_id, auth.db_id, schema.schema_id, seq_name)
              .map(|entry| (schema.schema_id, entry.meta.name.to_string()))
          }),
        None => dir
          .sequence_in(auth.tenant_id, auth.db_id, DEFAULT_SCHEMA_ID, &name)
          .or_else(|| {
            dir
              .sequence_li(auth.tenant_id, auth.db_id)
              .find(|entry| entry.meta.name.as_str().eq_ignore_ascii_case(&name))
          })
          .map(|entry| (entry.meta.schema_id, entry.meta.name.to_string())),
      }
    };
    let Some((schema_id, seq_name)) = resolved else {
      continue;
    };
    let value = engine
      .alloc_sequence_nextval(
        auth.tenant_id,
        auth.db_id,
        schema_id,
        &seq_name,
        bridge.budget,
      )
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    engine.sequence.borrow_mut().push_allocated(
      auth.tenant_id,
      auth.db_id,
      schema_id,
      &seq_name,
      value,
    );
  }
  Ok(())
}

/// Extracts the sequence names of literal `nextval('...')` calls.
fn nextval_name_li(expr: &str) -> Vec<String> {
  let lower = expr.to_ascii_lowercase();
  let mut out = Vec::new();
  let mut from = 0;
  while let Some(offset) = lower[from..].find("nextval") {
    let mut cursor = from + offset + "nextval".len();
    from = cursor;
    let rest = &expr[cursor..];
    let rest_trim = rest.trim_start();
    cursor += rest.len() - rest_trim.len();
    if !expr[cursor..].starts_with('(') {
      continue;
    }
    cursor += 1;
    let rest = expr[cursor..].trim_start();
    let Some(raw) = rest.strip_prefix('\'') else {
      continue;
    };
    let Some(end) = raw.find('\'') else {
      continue;
    };
    let name = raw[..end].trim();
    if !name.is_empty() {
      out.push(name.to_owned());
    }
  }
  out
}

fn full_row(
  table: &TableMeta,
  projection: &[ColId],
  supplied: &[(ColId, OwnedDatum)],
) -> PgResult<Vec<(ColId, OwnedDatum)>> {
  let mut row = Vec::with_capacity(projection.len());
  for col in projection {
    let value = if let Some(raw) = supplied
      .iter()
      .rev()
      .find(|(id, _)| id == col)
      .map(|(_, value)| value.clone())
    {
      if let Some(meta) = table.column(*col) {
        coerce_for_column(meta, raw)?
      } else {
        raw
      }
    } else {
      table
        .column(*col)
        .and_then(|meta| meta.default_val.clone())
        .unwrap_or(OwnedDatum::Null)
    };
    row.push((*col, value));
  }
  Ok(row)
}

pub(crate) fn coerce_for_column(col: &ColumnMeta, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if value.is_null() {
    return Ok(OwnedDatum::Null);
  }
  if col.pg_type == SqlType::AnyArray {
    return match value {
      OwnedDatum::Array(arr) => {
        let Some(target_elem) = col.elem_type else {
          return Ok(OwnedDatum::Array(arr));
        };
        let arr_ref = arr.as_ref();
        if arr_ref.elem_type() == target_elem {
          return Ok(OwnedDatum::Array(arr));
        }
        if arr_ref.is_empty() {
          return Ok(OwnedDatum::Array(SqlArray::empty(target_elem)));
        }
        let ndim = arr_ref.ndim();
        let mut dim_li = Vec::with_capacity(ndim);
        let mut lbound_li = Vec::with_capacity(ndim);
        for d in 0..ndim {
          dim_li.push(arr_ref.dim_len(d).unwrap_or(0));
          lbound_li.push(arr_ref.lbound(d).unwrap_or(1));
        }
        let elem_col = ColumnMeta::new(col.col_id, col.name.as_str(), target_elem);
        let len = arr_ref.len();
        let mut coerced_li = Vec::with_capacity(len);
        for idx in 0..len {
          let item = arr_ref.get_owned(idx).unwrap_or(OwnedDatum::Null);
          if item.is_null() {
            coerced_li.push(OwnedDatum::Null);
            continue;
          }
          let coerced = coerce_for_column(&elem_col, item)?;
          if !coerced
            .as_datum()
            .sql_type()
            .is_some_and(|actual| datum_matches(target_elem, actual))
          {
            return Err(pg_error("42804", "array element type mismatch"));
          }
          coerced_li.push(coerced);
        }
        let has_null = coerced_li.iter().any(OwnedDatum::is_null);
        let mut builder =
          SqlArrayBuilder::with_dim_li(target_elem, &dim_li, &lbound_li, has_null, 0)
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        for item in coerced_li {
          builder
            .push_datum(item.as_datum())
            .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        }
        let array = builder
          .finish()
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        Ok(OwnedDatum::Array(array))
      }
      OwnedDatum::Text(text) => {
        let elem = col.elem_type.unwrap_or(SqlType::Text);
        let arr = decode_pg_array_text(elem, text.as_bytes())
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        Ok(OwnedDatum::Array(arr))
      }
      _ => Err(pg_error("42804", "column requires an array value")),
    };
  }
  if col.pg_type == SqlType::Vector {
    return match value {
      OwnedDatum::Vector(mut vec) => {
        for val in &mut vec {
          if !val.is_finite() {
            return Err(pg_error(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              "vector element must be finite",
            ));
          }
          if *val == 0.0 {
            *val = 0.0;
          }
        }
        Ok(OwnedDatum::Vector(vec))
      }
      OwnedDatum::Text(text) => {
        let mut buf = DecodeBuf::new();
        let datum = buf
          .decode_text(SqlType::Vector, text.as_bytes())
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        Ok(OwnedDatum::from(datum))
      }
      other => Ok(other),
    };
  }
  if col.pg_type.is_integer() {
    return coerce_integer_datum(col.pg_type, value);
  }
  if matches!(col.pg_type, SqlType::Numeric | SqlType::Money) {
    if matches!(&value, OwnedDatum::Numeric(_)) {
      return Ok(value);
    }
    let numeric = match &value {
      OwnedDatum::Int1(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int2(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int4(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int8(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Int128(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(*v, 0))),
      OwnedDatum::Uint1(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint2(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint4(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint8(v) => Some(OwnedDatum::Numeric(SqlDecimal::small(i128::from(*v), 0))),
      OwnedDatum::Uint128(v) => i128::try_from(*v)
        .ok()
        .map(|coef| OwnedDatum::Numeric(SqlDecimal::small(coef, 0))),
      OwnedDatum::Float4(v) => SqlDecimal::from_str(&v.to_string())
        .ok()
        .map(OwnedDatum::Numeric),
      OwnedDatum::Float8(v) => SqlDecimal::from_str(&v.to_string())
        .ok()
        .map(OwnedDatum::Numeric),
      _ => None,
    };
    if let Some(numeric) = numeric {
      return Ok(numeric);
    }
  }
  if let OwnedDatum::Text(text) = &value
    && !matches!(
      col.pg_type,
      SqlType::Text
        | SqlType::Varchar
        | SqlType::Bpchar
        | SqlType::Char
        | SqlType::Name
        | SqlType::Cstring
        | SqlType::Unknown
    )
  {
    let mut buf = DecodeBuf::new();
    if let Ok(datum) = buf.decode_text(col.pg_type, text.as_bytes()) {
      return Ok(OwnedDatum::from(datum));
    }
  }
  Ok(value)
}

fn coerce_integer_datum(target: SqlType, value: OwnedDatum) -> PgResult<OwnedDatum> {
  if let OwnedDatum::Text(text) = &value {
    let mut buf = DecodeBuf::new();
    let datum = buf
      .decode_text(target, text.as_bytes())
      .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
    return Ok(OwnedDatum::from(datum));
  }
  let range_err = || {
    exec_diag(AnyDbExecError::Expr(AnyDbExprError::NumericOutOfRange(
      "integer",
    )))
  };
  if matches!(
    target,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  ) {
    let unsigned: u128 = match &value {
      OwnedDatum::Uint1(v) => u128::from(*v),
      OwnedDatum::Uint2(v) => u128::from(*v),
      OwnedDatum::Uint4(v) => u128::from(*v),
      OwnedDatum::Uint8(v) => u128::from(*v),
      OwnedDatum::Uint128(v) => *v,
      OwnedDatum::Int1(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int2(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int4(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int8(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Int128(v) => u128::try_from(*v).map_err(|_| range_err())?,
      OwnedDatum::Float4(v) => {
        let r = f64::from(*v).round();
        if !r.is_finite() || r < 0.0 || r >= 128.0_f64.exp2() {
          return Err(range_err());
        }
        r as u128
      }
      OwnedDatum::Float8(v) => {
        let r = v.round();
        if !r.is_finite() || r < 0.0 || r >= 128.0_f64.exp2() {
          return Err(range_err());
        }
        r as u128
      }
      OwnedDatum::Numeric(num) => num.to_u128_trunc().ok_or_else(range_err)?,
      _ => return Ok(value),
    };
    return Ok(match target {
      SqlType::Uint1 => OwnedDatum::Uint1(u8::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint2 => OwnedDatum::Uint2(u16::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint4 => OwnedDatum::Uint4(u32::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint8 => OwnedDatum::Uint8(u64::try_from(unsigned).map_err(|_| range_err())?),
      SqlType::Uint128 => OwnedDatum::Uint128(unsigned),
      _ => value,
    });
  }
  let signed: i128 = match &value {
    OwnedDatum::Int1(v) => i128::from(*v),
    OwnedDatum::Int2(v) => i128::from(*v),
    OwnedDatum::Int4(v) => i128::from(*v),
    OwnedDatum::Int8(v) => i128::from(*v),
    OwnedDatum::Int128(v) => *v,
    OwnedDatum::Uint1(v) => i128::from(*v),
    OwnedDatum::Uint2(v) => i128::from(*v),
    OwnedDatum::Uint4(v) => i128::from(*v),
    OwnedDatum::Uint8(v) => i128::from(*v),
    OwnedDatum::Uint128(v) => i128::try_from(*v).map_err(|_| range_err())?,
    OwnedDatum::Float4(v) => {
      let r = f64::from(*v).round();
      if !r.is_finite() || r < i128::MIN as f64 || r >= -(i128::MIN as f64) {
        return Err(range_err());
      }
      r as i128
    }
    OwnedDatum::Float8(v) => {
      let r = v.round();
      if !r.is_finite() || r < i128::MIN as f64 || r >= -(i128::MIN as f64) {
        return Err(range_err());
      }
      r as i128
    }
    OwnedDatum::Numeric(num) => num.to_i128_trunc().ok_or_else(range_err)?,
    _ => return Ok(value),
  };
  Ok(match target {
    SqlType::Int1 => OwnedDatum::Int1(i8::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int2 => OwnedDatum::Int2(i16::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int4 => OwnedDatum::Int4(i32::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int8 => OwnedDatum::Int8(i64::try_from(signed).map_err(|_| range_err())?),
    SqlType::Int128 => OwnedDatum::Int128(signed),
    _ => value,
  })
}

pub(crate) fn remap_row_if_needed(
  src: &TableMeta,
  dst: &TableMeta,
  row: &[(ColId, OwnedDatum)],
) -> Vec<(ColId, OwnedDatum)> {
  if src.table_id == dst.table_id {
    return row.to_vec();
  }
  let mut out = Vec::with_capacity(dst.column_li.len());
  for dcol in &dst.column_li {
    if dcol.dropped {
      continue;
    }
    let val = src
      .column_li
      .iter()
      .find(|scol| !scol.dropped && scol.name.as_str().eq_ignore_ascii_case(dcol.name.as_str()))
      .map_or(OwnedDatum::Null, |scol| row_value(row, scol.col_id));
    out.push((dcol.col_id, val));
  }
  out
}

fn value_row(row: &[(ColId, OwnedDatum)]) -> Vec<OwnedDatum> {
  row.iter().map(|(_, value)| value.clone()).collect()
}

fn row_value(row: &[(ColId, OwnedDatum)], col: ColId) -> OwnedDatum {
  row
    .iter()
    .find(|(id, _)| *id == col)
    .map_or(OwnedDatum::Null, |(_, value)| value.clone())
}

/// Whether two column lists name the same set of columns.
fn same_col_set(left: &[ColId], right: &[ColId]) -> bool {
  left.len() == right.len() && left.iter().all(|col| right.contains(col))
}

/// Sorted, deduplicated column set used to match an arbiter target.
fn col_set(col_li: &[ColId]) -> Vec<ColId> {
  let mut out = col_li.to_vec();
  out.sort_unstable();
  out.dedup();
  out
}

/// Remaps a column list from the bound table onto a partition child by name.
fn remap_col_li(src: &TableMeta, dst: &TableMeta, col_li: &[ColId]) -> Vec<ColId> {
  if src.table_id == dst.table_id {
    return col_li.to_vec();
  }
  col_li
    .iter()
    .filter_map(|col| {
      let name = src.column(*col)?.name.as_str();
      dst
        .column_li
        .iter()
        .find(|dcol| !dcol.dropped && dcol.name.as_str().eq_ignore_ascii_case(name))
        .map(|dcol| dcol.col_id)
    })
    .collect()
}

/// One arbiter probe request against a table or partition child.
struct ConflictProbe<'a> {
  store: &'a TableStore,
  table: &'a TableMeta,
  projection: &'a [ColId],
  row: &'a [(ColId, OwnedDatum)],
  handle: Option<&'a Handle>,
  arbiter: Option<&'a [ColId]>,
}

async fn find_conflict(
  probe: ConflictProbe<'_>,
  txn: &mut SqlTxn,
) -> PgResult<Option<(Handle, Vec<(ColId, OwnedDatum)>, String)>> {
  let ConflictProbe {
    store,
    table,
    projection,
    row,
    handle,
    arbiter,
  } = probe;
  // A targetless `ON CONFLICT DO NOTHING` accepts any unique violation, while
  // a targeted clause may only absorb the arbiter index it names.
  let target_li = arbiter.filter(|col_li| !col_li.is_empty());
  let pk_arbiter = target_li
    .is_none_or(|target| pk_col_li(table).is_some_and(|pk_li| col_set(pk_li) == col_set(target)));
  if pk_arbiter {
    if let Some(handle) = handle
      && let Some(value_li) = pinned(|| store.get(txn, handle, projection))
        .await
        .map_err(store_diag)?
    {
      let name = table
        .constraint_li
        .iter()
        .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
        .map(|constraint| constraint.name.as_str().to_owned())
        .unwrap_or_default();
      return Ok(Some((handle.clone(), value_li, name)));
    }
    // A targeted primary-key arbiter never falls through to a secondary
    // index; the store assertion reports such a duplicate when it writes.
    if target_li.is_some() {
      return Ok(None);
    }
  }
  let probe_handle = handle.cloned().unwrap_or(Handle::Int(0));
  let mut index_row = IndexRow::new();
  for (col, value) in row {
    index_row = index_row.with_field(*col, value.clone());
  }
  for index in &table.index_li {
    if !index.unique
      || !index.state.maintains_write()
      || index.key_col_li.is_empty()
      || index.expr_raw.is_some()
      || index.pred_raw.is_some()
    {
      continue;
    }
    if let Some(target) = target_li
      && col_set(&index.key_col_li) != col_set(target)
    {
      continue;
    }
    let Ok(spec) = IndexSpec::from_meta(
      table.tenant_id,
      table.phys_table_id,
      table.scope_id,
      index,
      None,
      None,
    ) else {
      continue;
    };
    let Some(entry) = spec.entry(&index_row, &probe_handle).map_err(store_diag)? else {
      continue;
    };
    let Some(raw) = pinned(|| txn.get(&entry.key)).await.map_err(store_diag)? else {
      continue;
    };
    let decoded = spec
      .decode(&IndexEntry {
        key: entry.key,
        value: raw,
      })
      .map_err(store_diag)?;
    if handle == Some(&decoded.handle) {
      continue;
    }
    if let Some(value_li) = pinned(|| store.get(txn, &decoded.handle, projection))
      .await
      .map_err(store_diag)?
    {
      let name = table
        .constraint_li
        .iter()
        .find(|constraint| {
          matches!(
            constraint.kind,
            ConstraintKind::PrimaryKey | ConstraintKind::Unique
          ) && same_col_set(&constraint.col_li, &index.key_col_li)
        })
        .map_or_else(
          || index.name.as_str().to_owned(),
          |constraint| constraint.name.as_str().to_owned(),
        );
      return Ok(Some((decoded.handle, value_li, name)));
    }
  }
  Ok(None)
}

fn pick_merge_action<'a>(
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  when_li: &'a [MergeWhenPlan],
  matched: MergeMatch,
  row: &[OwnedDatum],
) -> PgResult<Option<&'a MergeWhenPlan>> {
  for when in when_li {
    if when.matched != matched {
      continue;
    }
    if let Some(condition) = when.condition
      && !predicate_holds(plan_ref, condition, row, slot).map_err(exec_diag)?
    {
      continue;
    }
    return Ok(Some(when));
  }
  Ok(None)
}

fn merge_updated_li(
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  projection: &[ColId],
  target_row: &[(ColId, OwnedDatum)],
  action: &MergeActionPlan,
  combined: &[OwnedDatum],
) -> PgResult<Vec<(ColId, OwnedDatum)>> {
  let MergeActionPlan::Update {
    assignment_li: range,
  } = action
  else {
    return Ok(target_row.to_vec());
  };
  let mut updated = target_row.to_vec();
  for assignment in assignment_li(plan_ref, range.clone())? {
    let value = eval_expr(plan_ref, assignment.value, combined, slot).map_err(exec_diag)?;
    if let Some(pos) = projection.iter().position(|col| *col == assignment.col_id) {
      updated[pos].1 = value;
    }
  }
  Ok(updated)
}

fn merge_insert_row(
  plan_ref: &PlanRef<'_>,
  slot: &SlotValue,
  projection: &[ColId],
  table: &TableMeta,
  action: &MergeActionPlan,
  combined: &[OwnedDatum],
) -> PgResult<Vec<(ColId, OwnedDatum)>> {
  let MergeActionPlan::Insert { col_li, value_li } = action else {
    return Err(internal("MERGE action is not INSERT"));
  };
  let target_col_li = col_ref_li(plan_ref, col_li.clone())?;
  let expr_li = expr_ref_li(plan_ref, value_li.clone())?;
  let mut supplied = Vec::with_capacity(target_col_li.len());
  for (col, expr) in target_col_li.iter().zip(expr_li) {
    supplied.push((
      *col,
      eval_expr(plan_ref, expr, combined, slot).map_err(exec_diag)?,
    ));
  }
  full_row(table, projection, &supplied)
}

fn merge_when_li(plan_ref: &PlanRef<'_>, range: Range<u32>) -> PgResult<Vec<MergeWhenPlan>> {
  plan_ref
    .merge_when_li
    .get(range.start as usize..range.end as usize)
    .map(<[MergeWhenPlan]>::to_vec)
    .ok_or_else(|| internal("MERGE WHEN range is out of bounds"))
}

fn needs_pl_host(engine: &EngineCtx, table: &TableMeta) -> bool {
  engine.tier2.has_trigger(table.table_id.get())
}

pub(crate) fn col_pos_map(table: &TableMeta) -> Vec<(ColId, usize)> {
  table
    .column_li
    .iter()
    .enumerate()
    .map(|(ord, col)| (col.col_id, ord))
    .collect()
}

fn table_identity(engine: &EngineCtx, auth: &SessionIdentity, table_id: TableId) -> Option<ColId> {
  engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, table_id)
    .and_then(|table| table.identity_col)
}

fn table_fk_li(engine: &EngineCtx, auth: &SessionIdentity, table_id: TableId) -> Vec<ForeignKey> {
  engine
    .dir
    .borrow()
    .table_by_id(auth.tenant_id, auth.db_id, table_id)
    .map(|table| table.fk_li.clone())
    .unwrap_or_default()
}

async fn alloc_auto_id(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  col: ColId,
) -> PgResult<AutoIdAlloc> {
  let (key, kind) =
    auto_id_key_for_column(table, col).map_err(|err| pg_error("XX000", err.to_string()))?;
  // A serial column owns a PostgreSQL sequence. Both implicit allocation and
  // an explicit `nextval` reserve through the same distributed watermark, so
  // two nodes never hand out the same identifier.
  let value = bridge
    .engine
    .auto_id
    .alloc_one_budget(key, kind, super::util::unix_now_ms(), bridge.budget)
    .await
    .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
  if let Some(meta) = table.column(col) {
    let seq_name = format!("{}_{}_seq", table.name.as_str(), meta.name.as_str());
    if bridge
      .engine
      .dir
      .borrow()
      .sequence_in(
        bridge.auth.tenant_id,
        bridge.auth.db_id,
        table.schema_id,
        &seq_name,
      )
      .is_some()
    {
      bridge.engine.sequence.borrow_mut().setval_local(
        bridge.auth.tenant_id,
        bridge.auth.db_id,
        table.schema_id,
        &seq_name,
        value,
      );
    }
  }
  Ok(AutoIdAlloc { key, kind, value })
}

/// Evaluates one expression, reserving distributed sequence values on demand.
async fn eval_expr_with_refill(
  engine: &EngineCtx,
  budget: TimeoutBudget,
  mut eval_fn: impl FnMut() -> Result<OwnedDatum, AnyDbExecError>,
) -> Result<OwnedDatum, AnyDbExecError> {
  engine.sequence.borrow_mut().begin_eval();
  let outcome = loop {
    match eval_fn() {
      Ok(value) => break Ok(value),
      Err(AnyDbExecError::SequenceRefill) => {
        if let Err(err) = engine.refill_sequence_pending(budget).await {
          break Err(AnyDbExecError::SysView {
            sqlstate: "XX000",
            message: err.to_string(),
          });
        }
        // The retried expression replays the values already handed out, so
        // `nextval('s') + nextval('s')` consumes one fresh value per call.
        engine.sequence.borrow_mut().reset_eval_cursor();
      }
      Err(err) => break Err(err),
    }
  };
  engine.sequence.borrow_mut().finish_eval();
  outcome
}

fn rollback_auto_id(engine: &EngineCtx, alloc: &AutoIdAlloc) -> bool {
  engine.auto_id.try_rollback_last(alloc.key, alloc.value)
}

#[derive(Debug, Clone, Copy)]
struct AutoIdAlloc {
  key: AutoIdKey,
  kind: AutoIdKind,
  value: i64,
}

fn value_of_kind(kind: AutoIdKind, value: i64) -> OwnedDatum {
  match kind {
    AutoIdKind::Int2 => match i16::try_from(value) {
      Ok(value) => OwnedDatum::Int2(value),
      Err(_) => OwnedDatum::Int8(value),
    },
    AutoIdKind::Int4 => match i32::try_from(value) {
      Ok(value) => OwnedDatum::Int4(value),
      Err(_) => OwnedDatum::Int8(value),
    },
    _ => OwnedDatum::Int8(value),
  }
}

fn store_lock_strength(strength: ParserLockStrength) -> StoreLockStrength {
  match strength {
    ParserLockStrength::Update | ParserLockStrength::NoKeyUpdate => StoreLockStrength::Update,
    ParserLockStrength::Share | ParserLockStrength::KeyShare => StoreLockStrength::Share,
  }
}

fn check_abort(abort: &hio_sync::AbortToken) -> PgResult<()> {
  if abort.is_aborted() {
    Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"))
  } else {
    Ok(())
  }
}

async fn flush_after_row_li(
  bridge: &BridgeCtx<'_>,
  table: &TableMeta,
  pending_li: &[AfterRowPending],
  pl_host: &mut PlSessionHost,
  capture: &mut TransitionCapture,
  spill: &mut HioSpill,
) -> PgResult<()> {
  for item in pending_li {
    bridge
      .engine
      .tier2
      .fire_after_row(AfterRowReq {
        table_id: table.table_id.get(),
        meta: table,
        event: item.event,
        old: item.old.as_ref(),
        new: item.new.as_ref(),
        target_col_li: &item.target_col_li,
        host: pl_host,
        capture: Some(capture),
        spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }
  Ok(())
}

fn command_tag(prefix: &str, count: usize) -> String {
  let mut tag = String::with_capacity(prefix.len() + 8);
  tag.push_str(prefix);
  tag.push(' ');
  tag.push_str(Buffer::new().format(count));
  tag
}
