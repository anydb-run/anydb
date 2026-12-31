use core::num::NonZeroU32;

use anydb_expr::{BinaryOp as PlanBinaryOp, ExprNode as PlanExprNode};
use anydb_plan::{
  ExprTy as PlanExprTy, JoinNode as PlanJoinNode, PlanIr as TestPlanIr, PlanNode as PlanNodeIr,
  ScanNode, SystemColumn, ValuesNode,
};
use anydb_sql_ir::JoinKind as PlanJoinKind;

#[test]
fn pk_lookup_join_exec_handles_single_null_swap_and_residuals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta();
    meta.constraint_li = vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "pk_users".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }];
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "alice"), (2, "bob"), (3, "carol")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let outer = value_exec(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Int8(2)],
        vec![OwnedDatum::Null],
        vec![OwnedDatum::Int8(999)],
        vec![OwnedDatum::Int8(1)],
      ],
    );
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: Some(Predicate::Ne(
          ScalarExpr::Col(0),
          ScalarExpr::Const(OwnedDatum::Int8(2)),
        )),
        join_residual: None,
        swap_output: true,
        left_join: false,
        inner_width: 2,
        out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      },
    )));
    assert_eq!(exec.name(), "PkLookupJoin");
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("alice".into()),
        OwnedDatum::Int8(1),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_scan_two_phase_late_materialization_and_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "keep_a"), (2, "drop"), (3, "keep_b"), (4, "keep_c")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let scan = TableScanExec::new(
      store,
      txn.handle(),
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_filter_slot_li(vec![0])
    .with_residual(Predicate::Ge(
      ScalarExpr::Col(0),
      ScalarExpr::Const(OwnedDatum::Int8(3)),
    ))
    .with_limit(1);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![OwnedDatum::Int8(3), OwnedDatum::Text("keep_b".into())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pk_lookup_left_join_keeps_unmatched_outer_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut meta = table_meta();
    meta.constraint_li = vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "pk_users".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }];
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "alice"), (2, "bob")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let outer = value_exec(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Int8(1)],
        vec![OwnedDatum::Int8(3)],
        vec![OwnedDatum::Int8(2)],
      ],
    );
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: None,
        join_residual: None,
        swap_output: false,
        left_join: true,
        inner_width: 2,
        out_ty: vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      },
    )));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(1),
          OwnedDatum::Text("alice".into()),
        ],
        vec![OwnedDatum::Int8(3), OwnedDatum::Null, OwnedDatum::Null],
        vec![
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(2),
          OwnedDatum::Text("bob".into()),
        ],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn composite_pk_meta(column_li: Vec<ColumnMeta>, pk_col_li: Vec<ColId>) -> TableMeta {
  let mut meta = table_meta();
  meta.column_li = column_li;
  meta.constraint_li = vec![ConstraintMeta {
    pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
    name: "composite_pk".into(),
    kind: ConstraintKind::PrimaryKey,
    col_li: pk_col_li,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    expr_raw: None,
  }];
  meta
}

fn lineitem_meta() -> TableMeta {
  composite_pk_meta(
    vec![
      ColumnMeta::new(ColId::new(1), "l_orderkey", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "l_linenumber", SqlType::Int4),
      ColumnMeta::new(ColId::new(3), "l_quantity", SqlType::Int8),
    ],
    vec![ColId::new(1), ColId::new(2)],
  )
}

fn partsupp_meta() -> TableMeta {
  composite_pk_meta(
    vec![
      ColumnMeta::new(ColId::new(1), "ps_partkey", SqlType::Int4),
      ColumnMeta::new(ColId::new(2), "ps_suppkey", SqlType::Int4),
      ColumnMeta::new(ColId::new(3), "ps_availqty", SqlType::Int8),
    ],
    vec![ColId::new(1), ColId::new(2)],
  )
}

fn insert_lineitem(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  orderkey: i64,
  linenumber: i32,
  quantity: i64,
) -> TestResult {
  let val_li = [
    OwnedDatum::Int8(orderkey),
    OwnedDatum::Int4(linenumber),
    OwnedDatum::Int8(quantity),
  ];
  let ref_li = [&val_li[0], &val_li[1]];
  let handle = anydb_exec::encode_pk_handle_ordered(store.meta(), &ref_li)?
    .ok_or(Error::Invalid("invalid lineitem key"))?;
  store.insert(
    txn,
    &handle,
    &[
      (ColId::new(1), val_li[0].clone()),
      (ColId::new(2), val_li[1].clone()),
      (ColId::new(3), val_li[2].clone()),
    ],
  )?;
  Ok(())
}

fn insert_partsupp(
  store: &TableStore,
  txn: &mut SqlTxn<ScopedMemKvStore>,
  partkey: i32,
  suppkey: i32,
  availqty: i64,
) -> TestResult {
  let val_li = [
    OwnedDatum::Int4(partkey),
    OwnedDatum::Int4(suppkey),
    OwnedDatum::Int8(availqty),
  ];
  let ref_li = [&val_li[0], &val_li[1]];
  let handle = anydb_exec::encode_pk_handle_ordered(store.meta(), &ref_li)?
    .ok_or(Error::Invalid("invalid partsupp key"))?;
  store.insert(
    txn,
    &handle,
    &[
      (ColId::new(1), val_li[0].clone()),
      (ColId::new(2), val_li[1].clone()),
      (ColId::new(3), val_li[2].clone()),
    ],
  )?;
  Ok(())
}

/// A composite primary-key prefix join returns every suffix row, dedupes
/// repeated probes, keeps NULL misses empty, and leaves suffix columns out of
/// the projection without mistaking the prefix for a point key.
#[test]
fn pk_lookup_prefix_join_returns_multiple_rows_and_dedupes_probes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta();
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (orderkey, linenumber, quantity) in
      [(100_i64, 1, 5), (100, 2, 7), (100, 3, 9), (200, 1, 11)]
    {
      insert_lineitem(&store, &mut txn, orderkey, linenumber, quantity)?;
    }
    txn.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let outer = value_exec(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Int8(100)],
        vec![OwnedDatum::Int8(100)],
        vec![OwnedDatum::Int8(200)],
        vec![OwnedDatum::Int8(300)],
        vec![OwnedDatum::Null],
      ],
    );
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn.handle(),
      PkLookupJoinCfg {
        // The suffix PK column is intentionally absent from the projection.
        projection: vec![ColId::new(1), ColId::new(3)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: Some(Predicate::Ge(
          ScalarExpr::Col(1),
          ScalarExpr::Const(OwnedDatum::Int8(7)),
        )),
        join_residual: None,
        swap_output: false,
        left_join: false,
        inner_width: 2,
        out_ty: vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      },
    )));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(7),
        ],
        vec![
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(9),
        ],
        vec![
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(7),
        ],
        vec![
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(9),
        ],
        vec![
          OwnedDatum::Int8(200),
          OwnedDatum::Int8(200),
          OwnedDatum::Int8(11),
        ],
      ]
    );
    // Three distinct outer prefixes scan three ranges; the duplicate probe is
    // answered from the first range result.
    assert_eq!(cluster.scan_call_cnt(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// A prefix `LEFT JOIN` keeps unmatched and NULL outer rows, while a residual
/// rejection still preserves the outer row when no suffix matches remain.
#[test]
fn pk_lookup_prefix_left_join_keeps_residual_null_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta();
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (orderkey, linenumber, quantity) in [(10_i64, 1, 100), (10, 2, 200), (20, 1, 300)] {
      insert_lineitem(&store, &mut txn, orderkey, linenumber, quantity)?;
    }
    txn.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let outer = value_exec(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(30)],
        vec![OwnedDatum::Null],
      ],
    );
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: Some(Predicate::Ne(
          ScalarExpr::Col(2),
          ScalarExpr::Const(OwnedDatum::Int8(200)),
        )),
        join_residual: None,
        swap_output: true,
        left_join: true,
        inner_width: 3,
        out_ty: vec![SqlType::Int8, SqlType::Int4, SqlType::Int8, SqlType::Int8],
      },
    )));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![
          OwnedDatum::Int8(10),
          OwnedDatum::Int4(1),
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(10),
        ],
        vec![
          OwnedDatum::Int8(10),
          OwnedDatum::Int4(1),
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(10),
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Int8(30),
        ],
        vec![
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
          OwnedDatum::Null,
        ],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// `partsupp` shape: a leading prefix scans every supplier under the part, and
/// a full composite key keeps the single-row point probe path.
#[test]
fn pk_lookup_join_supports_partsupp_prefix_and_full_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = partsupp_meta();
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (partkey, suppkey, availqty) in [(1_i32, 10, 5), (1, 20, 6), (2, 10, 7)] {
      insert_partsupp(&store, &mut txn, partkey, suppkey, availqty)?;
    }
    txn.commit().await?;

    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let outer = value_exec(
      vec![SqlType::Int4],
      vec![
        vec![OwnedDatum::Int4(1)],
        vec![OwnedDatum::Int4(2)],
        vec![OwnedDatum::Int4(9)],
      ],
    );
    let mut prefix_exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      TableStore::new(partsupp_meta(), ColId::new(1))?,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: None,
        join_residual: None,
        swap_output: false,
        left_join: false,
        inner_width: 3,
        out_ty: vec![SqlType::Int4, SqlType::Int4, SqlType::Int4, SqlType::Int8],
      },
    )));
    let row_li = collect(&mut prefix_exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![
          OwnedDatum::Int4(1),
          OwnedDatum::Int4(1),
          OwnedDatum::Int4(10),
          OwnedDatum::Int8(5),
        ],
        vec![
          OwnedDatum::Int4(1),
          OwnedDatum::Int4(1),
          OwnedDatum::Int4(20),
          OwnedDatum::Int8(6),
        ],
        vec![
          OwnedDatum::Int4(2),
          OwnedDatum::Int4(2),
          OwnedDatum::Int4(10),
          OwnedDatum::Int8(7),
        ],
      ]
    );

    let full_outer = value_exec(
      vec![SqlType::Int4, SqlType::Int4],
      vec![
        vec![OwnedDatum::Int4(1), OwnedDatum::Int4(20)],
        vec![OwnedDatum::Int4(1), OwnedDatum::Int4(30)],
        vec![OwnedDatum::Int4(2), OwnedDatum::Int4(10)],
      ],
    );
    let mut full_exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      full_outer,
      store,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
        pk_source_li: vec![PkKeySource::OuterCol(0), PkKeySource::OuterCol(1)],
        inner_scan_residual: None,
        inner_right_residual: None,
        join_residual: None,
        swap_output: false,
        left_join: false,
        inner_width: 3,
        out_ty: vec![
          SqlType::Int4,
          SqlType::Int4,
          SqlType::Int4,
          SqlType::Int4,
          SqlType::Int8,
        ],
      },
    )));
    let full_row_li = collect(&mut full_exec).await?;
    assert_eq!(
      full_row_li,
      vec![
        vec![
          OwnedDatum::Int4(1),
          OwnedDatum::Int4(20),
          OwnedDatum::Int4(1),
          OwnedDatum::Int4(20),
          OwnedDatum::Int8(6),
        ],
        vec![
          OwnedDatum::Int4(2),
          OwnedDatum::Int4(10),
          OwnedDatum::Int4(2),
          OwnedDatum::Int4(10),
          OwnedDatum::Int8(7),
        ],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// The compiler lowers a join that covers only a leading composite-PK prefix
/// to `PkLookupJoin` instead of a full-table hash join.
#[test]
fn compiler_chooses_pk_prefix_lookup_join() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = lineitem_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (orderkey, linenumber, quantity) in [(100_i64, 1, 5), (100, 2, 9), (200, 1, 11)] {
      insert_lineitem(&store, &mut txn, orderkey, linenumber, quantity)?;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);

    let mut plan = TestPlanIr::new();
    let outer_start = plan.mark_expr_ref();
    for value in [100_i64, 200] {
      let lit = plan.push_expr(
        PlanExprNode::Int8(value),
        PlanExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )?;
      plan.push_expr_ref(lit)?;
    }
    let item_li = plan.range_tail(outer_start)?;
    let outer = plan.push_node(PlanNodeIr::Values(ValuesNode {
      item_li,
      col_len: 1,
    }))?;
    plan.col_ref_li = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
    let inner = plan.push_node(PlanNodeIr::Scan(Box::new(ScanNode {
      table_id: TableId::new(4),
      schema_sig: 0,
      col_li: 0..3,
      key_slot: Some(0),
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))?;
    let outer_col = plan.push_expr(
      PlanExprNode::Column(0),
      PlanExprTy {
        sql_type: SqlType::Int8,
        nullable: true,
      },
    )?;
    let inner_col = plan.push_expr(
      PlanExprNode::Column(1),
      PlanExprTy {
        sql_type: SqlType::Int8,
        nullable: true,
      },
    )?;
    let on = plan.push_expr(
      PlanExprNode::Binary {
        op: PlanBinaryOp::Eq,
        left: inner_col,
        right: outer_col,
      },
      PlanExprTy {
        sql_type: SqlType::Bool,
        nullable: true,
      },
    )?;
    let root = plan.push_node(PlanNodeIr::Join(PlanJoinNode {
      kind: PlanJoinKind::Inner,
      left: outer,
      right: inner,
      on: Some(on),
    }))?;
    plan.root = root;

    let mut store_opt = Some(store);
    let leaf = Rc::new(RefCell::new(
      move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
        let Some(store) = store_opt.take() else {
          return Ok(None);
        };
        Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
          TableScanExec::new(
            store,
            txn.handle(),
            vec![ColId::new(1), ColId::new(2), ColId::new(3)],
            vec![SqlType::Int8, SqlType::Int4, SqlType::Int8],
          ),
        ))))))
      },
    ));
    let mut exec =
      anydb_exec::compile_as::<PgDialect, NoSysView, ScopedMemKvStore, _>(&plan, Rc::clone(&leaf))?;
    assert!(matches!(exec, PhysExec::PkLookupJoin(_)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(100),
          OwnedDatum::Int4(1),
          OwnedDatum::Int8(5),
        ],
        vec![
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(100),
          OwnedDatum::Int4(2),
          OwnedDatum::Int8(9),
        ],
        vec![
          OwnedDatum::Int8(200),
          OwnedDatum::Int8(200),
          OwnedDatum::Int4(1),
          OwnedDatum::Int8(11),
        ],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pk_lookup_join_prefix_scan_honors_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(partsupp_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for suppkey in 1..=80_i32 {
      insert_partsupp(&store, &mut txn, 1, suppkey, i64::from(suppkey))?;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let outer = value_exec(vec![SqlType::Int4], vec![vec![OwnedDatum::Int4(1)]]);
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      TableStore::new(partsupp_meta(), ColId::new(1))?,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: None,
        join_residual: None,
        swap_output: false,
        left_join: false,
        inner_width: 3,
        out_ty: vec![SqlType::Int4, SqlType::Int4, SqlType::Int4, SqlType::Int8],
      },
    )));
    let mut ctx = ctx().with_work_mem(256);
    let err = exec
      .next_chunk(&mut ctx)
      .await
      .expect_err("prefix join output must stay within work_mem");
    assert!(matches!(err, Error::WorkMemExceeded), "{err:?}");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn pk_lookup_join_prefix_scan_completes_across_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(partsupp_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for suppkey in 1..=300_i32 {
      insert_partsupp(&store, &mut txn, 1, suppkey, i64::from(suppkey))?;
    }
    txn.commit().await?;
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let outer = value_exec(vec![SqlType::Int4], vec![vec![OwnedDatum::Int4(1)]]);
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      TableStore::new(partsupp_meta(), ColId::new(1))?,
      txn.handle(),
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: None,
        join_residual: None,
        swap_output: false,
        left_join: false,
        inner_width: 3,
        out_ty: vec![SqlType::Int4, SqlType::Int4, SqlType::Int4, SqlType::Int8],
      },
    )));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 300);
    for (index, row) in row_li.iter().enumerate() {
      let want = i32::try_from(index + 1)?;
      assert_eq!(row[1], OwnedDatum::Int4(1));
      assert_eq!(row[2], OwnedDatum::Int4(want));
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
