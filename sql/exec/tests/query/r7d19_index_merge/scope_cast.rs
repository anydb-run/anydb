use anydb_base::{ColId, IndexId, OwnedDatum, ScopeId, SqlType, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, IndexMeta};
use anydb_exec::{ExecContext, compile_rc_as};
use anydb_expr::{BinaryOp, ExprNode};
use anydb_index::Handle;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{OutputCol, PlanIr, PlanNode, ScanNode, TableSnapshot, opt::OptimizerPipeline};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::TableStore;
use hio::{MockRuntime, sync::Mutex};
use std::{cell::RefCell, rc::Rc};

use super::{TestResult, int, text, ty, table_meta, selective_stats, begin, StoreLeaf, OrPlanSpec, build_or_plan, collect_rows};

#[test]
fn index_merge_mode_a_scoped_table_pk_branch_returns_matching_rows_without_cross_scope_leak()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta7 = table_meta();
    meta7.scope_id = Some(ScopeId::new(7));
    let mut meta8 = meta7.clone();
    meta8.scope_id = Some(ScopeId::new(8));

    let store7 = TableStore::new(meta7.clone(), ColId::new(1))?;
    let store8 = TableStore::new(meta8, ColId::new(1))?;
    let mut seed_txn = begin(&cluster).await?;

    // Seed matching keys in both scopes sharing the same physical table id.
    for (id, a, b, tag) in [
      (1_i64, 10_i64, 100_i64, "s7_pk"),
      (2, 20, 200, "s7_idx"),
      (3, 30, 300, "s7_skip"),
    ] {
      store7.insert(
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
    for (id, a, b, tag) in [
      (1_i64, 10_i64, 200_i64, "s8_leak"),
      (2, 20, 200, "s8_leak2"),
    ] {
      store8.insert(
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

    let read_txn = Rc::new(Mutex::new(begin(&cluster).await?));
    // `id = 1 OR b = 200` combines PK branch and secondary index branch inside scope 7.
    let (mut plan, scan_id) = build_or_plan(
      &meta7,
      OrPlanSpec {
        col_left: 0,
        op_left: BinaryOp::Eq,
        val_left: 1,
        col_right: 2,
        op_right: BinaryOp::Eq,
        val_right: 200,
        extra_tag: None,
      },
    )?;
    let snap = TableSnapshot::from_meta(meta7.clone());
    let stats = selective_stats(meta7.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    let merge = plan.index_merge_of(scan_id).expect("scoped PK + idx merge");
    assert_eq!(merge.branch_li[0].index_id, None);
    assert_eq!(merge.branch_li[1].index_id, Some(IndexId::new(102)));

    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta: meta7,
      txn: read_txn,
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), int(10), int(100), text("s7_pk")],
        vec![int(2), int(20), int(200), text("s7_idx")],
      ]
    );
    Ok(())
  })
}

#[test]
fn index_merge_executes_typed_date_cast_and_skips_unsafe_cross_family_cast() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta();
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "a", SqlType::Int8),
      ColumnMeta::new(ColId::new(3), "d", SqlType::Date),
      ColumnMeta::new(ColId::new(4), "tag", SqlType::Text),
    ];
    meta.index_li = vec![
      IndexMeta::new(
        IndexId::new(101),
        "idx_items_a",
        FIRST_USER_OID + 2,
        vec![ColId::new(2)],
      ),
      IndexMeta::new(
        IndexId::new(102),
        "idx_items_d",
        FIRST_USER_OID + 3,
        vec![ColId::new(3)],
      ),
    ];
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut seed_txn = begin(&cluster).await?;
    // 2024-01-15 in days since 1970-01-01 (Unix epoch) = 19737.
    let target_day = 19_737_i32;
    for (id, a, d, tag) in [
      (1_i64, 1_i64, 10_i32, "pk_hit"),
      (2, 99, target_day, "date_hit"),
      (3, 99, target_day + 1, "skip"),
    ] {
      store.insert(
        &mut seed_txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), int(a)),
          (ColId::new(3), OwnedDatum::Date(d)),
          (ColId::new(4), text(tag)),
        ],
      )?;
    }
    seed_txn.commit().await?;

    // Build `id = 1 OR d = CAST('2024-01-15' AS date)`.
    let mut plan = PlanIr::new();
    let c_start = u32::try_from(plan.col_ref_li.len())?;
    plan
      .col_ref_li
      .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
    let c_end = u32::try_from(plan.col_ref_li.len())?;
    let id_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
    let id_lit = plan.push_expr(ExprNode::Int8(1), ty(SqlType::Int8))?;
    let p_id = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: id_col,
        right: id_lit,
      },
      ty(SqlType::Bool),
    )?;
    let d_col = plan.push_expr(ExprNode::Column(2), ty(SqlType::Date))?;
    let d_txt = plan.push_expr(ExprNode::Text("2024-01-15"), ty(SqlType::Text))?;
    let d_lit = plan.push_expr(
      ExprNode::Cast {
        arg: d_txt,
        to: SqlType::Date,
        type_mod: -1,
      },
      ty(SqlType::Date),
    )?;
    let p_date = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: d_col,
        right: d_lit,
      },
      ty(SqlType::Bool),
    )?;
    let or_pred = plan.push_expr(ExprNode::Or(p_id, p_date), ty(SqlType::Bool))?;
    let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: meta.table_id,
      schema_sig: 1,
      scope_id: meta.scope_id,
      col_li: c_start..c_end,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))?;
    plan.root = plan.push_node(PlanNode::Filter {
      input: scan_id,
      pred: or_pred,
    })?;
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
        sql_type: SqlType::Date,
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

    let snap = TableSnapshot::from_meta(meta.clone());
    let stats = selective_stats(meta.table_id);
    assert!(OptimizerPipeline::plan_index_merge(
      &mut plan, &snap, &stats
    ));
    assert!(plan.index_merge_of(scan_id).is_some());

    let read_txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let leaf = Rc::new(RefCell::new(StoreLeaf {
      meta: meta.clone(),
      txn: read_txn,
    }));
    let mut exec = compile_rc_as::<PgDialect, NoSysView, MockTiKvClient, _>(Rc::new(plan), leaf)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let rows = collect_rows(&mut exec, &mut ctx).await?;
    assert_eq!(
      rows,
      vec![
        vec![int(1), int(1), OwnedDatum::Date(10), text("pk_hit")],
        vec![
          int(2),
          int(99),
          OwnedDatum::Date(target_day),
          text("date_hit")
        ],
      ]
    );

    // Unsafe cross-family cast `CAST(a AS text) = '1' OR d = CAST('2024-01-15' AS date)`
    // must NOT plan `IndexMerge` (still executes accurately via SeqScan + Filter).
    let mut unsafe_plan = PlanIr::new();
    let u_start = u32::try_from(unsafe_plan.col_ref_li.len())?;
    unsafe_plan
      .col_ref_li
      .extend([ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)]);
    let u_end = u32::try_from(unsafe_plan.col_ref_li.len())?;
    let a_col = unsafe_plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
    let a_txt = unsafe_plan.push_expr(
      ExprNode::Cast {
        arg: a_col,
        to: SqlType::Text,
        type_mod: -1,
      },
      ty(SqlType::Text),
    )?;
    let one_txt = unsafe_plan.push_expr(ExprNode::Text("1"), ty(SqlType::Text))?;
    let p_cross = unsafe_plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: a_txt,
        right: one_txt,
      },
      ty(SqlType::Bool),
    )?;
    let d_col2 = unsafe_plan.push_expr(ExprNode::Column(2), ty(SqlType::Date))?;
    let d_txt2 = unsafe_plan.push_expr(ExprNode::Text("2024-01-15"), ty(SqlType::Text))?;
    let d_lit2 = unsafe_plan.push_expr(
      ExprNode::Cast {
        arg: d_txt2,
        to: SqlType::Date,
        type_mod: -1,
      },
      ty(SqlType::Date),
    )?;
    let p_date2 = unsafe_plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: d_col2,
        right: d_lit2,
      },
      ty(SqlType::Bool),
    )?;
    let unsafe_or = unsafe_plan.push_expr(ExprNode::Or(p_cross, p_date2), ty(SqlType::Bool))?;
    let unsafe_scan = unsafe_plan.push_node(PlanNode::Scan(Box::new(ScanNode {
      table_id: meta.table_id,
      schema_sig: 1,
      scope_id: meta.scope_id,
      col_li: u_start..u_end,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))?;
    unsafe_plan.root = unsafe_plan.push_node(PlanNode::Filter {
      input: unsafe_scan,
      pred: unsafe_or,
    })?;
    unsafe_plan.output_li = vec![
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
        sql_type: SqlType::Date,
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
    assert!(!OptimizerPipeline::plan_index_merge(
      &mut unsafe_plan,
      &snap,
      &stats
    ));
    assert!(unsafe_plan.index_merge_of(unsafe_scan).is_none());
    Ok(())
  })
}
