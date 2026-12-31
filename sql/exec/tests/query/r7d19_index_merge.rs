//! r7d19: `IndexMerge` OR multi-index planning + execution tests.

use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{ColId, IndexId, OwnedDatum, TierPolicy, TimeoutBudget};
use anydb_catalog::TableMeta;
use anydb_exec::{Error as ExecError, ExecContext, compile_rc_as};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  OutputCol, PlanId, PlanIr, PlanNode, ScanNode, TableSnapshot, opt::OptimizerPipeline,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxnOwner, TableStore};
use hio::MockRuntime;
use hio_sync::AbortSource;

use crate::index_merge::{
  StoreLeaf, begin, collect_rows, int, selective_stats, table_meta, text, ty,
};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

struct OrPlanSpec {
  col_left: u32,
  op_left: BinaryOp,
  val_left: i64,
  col_right: u32,
  op_right: BinaryOp,
  val_right: i64,
  extra_tag: Option<&'static str>,
}

fn build_or_plan(meta: &TableMeta, spec: OrPlanSpec) -> TestResult<(PlanIr, PlanId)> {
  let OrPlanSpec {
    col_left,
    op_left,
    val_left,
    col_right,
    op_right,
    val_right,
    extra_tag,
  } = spec;
  let mut plan = PlanIr::new();
  let c_start = u32::try_from(plan.col_ref_li.len())?;
  plan
    .col_ref_li
    .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
  let c_end = u32::try_from(plan.col_ref_li.len())?;

  let lc = plan.push_expr(ExprNode::Column(col_left), ty(SqlType::Int8))?;
  let lv = plan.push_expr(ExprNode::Int8(val_left), ty(SqlType::Int8))?;
  let lp = plan.push_expr(
    ExprNode::Binary {
      op: op_left,
      left: lc,
      right: lv,
    },
    ty(SqlType::Bool),
  )?;

  let rc = plan.push_expr(ExprNode::Column(col_right), ty(SqlType::Int8))?;
  let rv = plan.push_expr(ExprNode::Int8(val_right), ty(SqlType::Int8))?;
  let rp = plan.push_expr(
    ExprNode::Binary {
      op: op_right,
      left: rc,
      right: rv,
    },
    ty(SqlType::Bool),
  )?;

  let or_pred = plan.push_expr(ExprNode::Or(lp, rp), ty(SqlType::Bool))?;
  let root_pred = if let Some(tag) = extra_tag {
    let tc = plan.push_expr(ExprNode::Column(3), ty(SqlType::Text))?;
    let tv = plan.push_expr(ExprNode::Text(tag), ty(SqlType::Text))?;
    let tp = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: tc,
        right: tv,
      },
      ty(SqlType::Bool),
    )?;
    plan.push_expr(ExprNode::And(or_pred, tp), ty(SqlType::Bool))?
  } else {
    or_pred
  };

  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: meta.table_id,
    schema_sig: 1,
    col_li: c_start..c_end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let filter_id = plan.push_node(PlanNode::Filter {
    input: scan_id,
    pred: root_pred,
  })?;
  plan.root = filter_id;
  plan.output_li = vec![
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Int8,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Int8,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Int8,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
    OutputCol {
      name_id: 0,
      sql_type: SqlType::Text,
      type_mod: -1,
      elem_type: None,
      enum_type_oid: None,
      nullable: true,
      hidden: false,
    },
  ];
  Ok((plan, scan_id))
}

#[test]
fn index_merge_deduplicates_overlapping_rows_and_honors_residual_and_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = table_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    for (id, a, b, tag) in [
      (1_i64, 1_i64, 99_i64, "keep"),
      (2, 1, 2, "keep"), // matches BOTH a=1 AND b=2 -> must emit once!
      (3, 99, 2, "drop"),
      (4, 99, 2, "keep"),
      (5, 50, 50, "keep"),
    ] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), int(a)),
          (ColId::new(3), int(b)),
          (ColId::new(4), text(tag)),
        ],
      )?;
    }
    txn.commit().await?;

    let read_txn = SqlTxnOwner::new(begin(&cluster).await?);
    let (mut plan, scan_id) = build_or_plan(
      &meta,
      OrPlanSpec {
        col_left: 1,
        op_left: BinaryOp::Eq,
        val_left: 1,
        col_right: 2,
        op_right: BinaryOp::Eq,
        val_right: 2,
        extra_tag: Some("keep"),
      },
    )?;
    let snap = TableSnapshot::from_meta(meta.clone());
    let stats = selective_stats(meta.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    let merge = plan
      .index_merge_of(scan_id)
      .ok_or("index merge plan missing")?;
    assert_eq!(merge.branch_li.len(), 2);

    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta,
      txn: read_txn.handle(),
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    let ids: Vec<OwnedDatum> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(ids, vec![int(1), int(2), int(4)]);

    // Re-execution via reset returns identical deduplicated rows.
    exec.reset()?;
    let rows2 = collect_rows(&mut exec, &mut ctx).await?;
    assert_eq!(rows2, rows);
    Ok(())
  }))
}

#[test]
fn index_merge_observes_local_txn_writes_savepoints_pk_range_and_limits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = table_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut seed_txn = begin(&cluster).await?;
    for (id, a, b, tag) in [
      (1_i64, 1_i64, 10_i64, "committed"),
      (2, 99, 9_920, "committed"),
      (3, 1, 9_920, "will_delete"),
    ] {
      store.insert(
        &mut seed_txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), int(a)),
          (ColId::new(3), int(b)),
          (ColId::new(4), text(tag)),
        ],
      )?;
    }
    seed_txn.commit().await?;

    // Active transaction with uncommitted insert, update, delete, and savepoint rollback.
    let mut txn = begin(&cluster).await?;
    store.delete(&mut txn, &Handle::Int(3)).await?;
    store.insert(
      &mut txn,
      &Handle::Int(10),
      &[
        (ColId::new(1), int(10)),
        (ColId::new(2), int(99)),
        (ColId::new(3), int(9_950)),
        (ColId::new(4), text("local_insert")),
      ],
    )?;
    let _sp = txn.savepoint("sp1")?;
    store.insert(
      &mut txn,
      &Handle::Int(11),
      &[
        (ColId::new(1), int(11)),
        (ColId::new(2), int(99)),
        (ColId::new(3), int(9_950)),
        (ColId::new(4), text("rolled_back")),
      ],
    )?;
    txn.rollback_to_savepoint("sp1").await?;

    let shared_txn = SqlTxnOwner::new(txn);
    // Query: `id = 1 OR b >= 9900` (PK + secondary index range).
    let (mut plan, scan_id) = build_or_plan(
      &meta,
      OrPlanSpec {
        col_left: 0,
        op_left: BinaryOp::Eq,
        val_left: 1,
        col_right: 2,
        op_right: BinaryOp::Ge,
        val_right: 9_900,
        extra_tag: None,
      },
    )?;
    let snap = TableSnapshot::from_meta(meta.clone());
    let stats = selective_stats(meta.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    let merge = plan.index_merge_of(scan_id).expect("pk + range merge");
    assert_eq!(merge.branch_li[0].index_id, None);
    assert_eq!(merge.branch_li[1].index_id, Some(IndexId::new(102)));

    let plan_rc = Rc::new(plan);
    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta,
      txn: shared_txn.handle(),
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(
      Rc::clone(&plan_rc),
      Rc::clone(&leaf),
    )?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    let ids: Vec<OwnedDatum> = rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(ids, vec![int(1), int(2), int(10)]);

    // Tight work_mem rejects oversized handle set.
    let mut exec_tight = compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(
      Rc::clone(&plan_rc),
      Rc::clone(&leaf),
    )?;
    let mut tight_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(16);
    let err = collect_rows(&mut exec_tight, &mut tight_ctx)
      .await
      .expect_err("tight work_mem must fail");
    assert!(matches!(err, ExecError::WorkMemExceeded), "{err:?}");

    // Pre-aborted context cancels cleanly.
    let source = AbortSource::new();
    source.abort();
    let mut exec_abort = compile_rc_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(plan_rc, leaf)?;
    let mut abort_ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_abort(source.token());
    let err = collect_rows(&mut exec_abort, &mut abort_ctx)
      .await
      .expect_err("aborted context must cancel");
    assert!(matches!(err, ExecError::Canceled), "{err:?}");
    Ok(())
  }))
}

#[path = "r7d19_index_merge/scope_cast.rs"]
mod scope_cast;
