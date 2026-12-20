//! Tests for `r24p1`: batched multi-range `PkLookupJoinExec` `Semi`/`AntiSemi`
//! support (dedup, residual predicates, NULL keys, left-only schema) and
//! `compile_as` lowering.

use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity,
  TableMeta,
};
use anydb_exec::{
  DataRow, Error, ExecContext, JoinKind, PhysExec, PkKeySource, PkLookupJoinCfg, PkLookupJoinExec,
  Predicate, ScalarExpr, ScanExec, TableScanExec, ValuesExec, encode_pk_handle_ordered,
};
use anydb_expr::{BinaryOp as PlanBinaryOp, ExprNode as PlanExprNode};
use anydb_index::Handle;
use anydb_kv::KvClient;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{
  ExprTy as PlanExprTy, JoinNode as PlanJoinNode, PlanIr as TestPlanIr, PlanNode as PlanNodeIr,
  ScanNode, ValuesNode,
};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::JoinKind as PlanJoinKind;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};

#[path = "r24p1_semi_anti_rf_test/rf_budget.rs"]
mod rf_budget;
use rf_budget::CountingScanClient;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ctx() -> ExecContext<PgDialect, NoSysView, MockTiKvClient> {
  ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<MockTiKvClient>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect(exec: &mut PhysExec<MockTiKvClient>) -> Result<Vec<DataRow>, Error> {
  let mut ctx = ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

async fn begin(cluster: &MockCluster, cfg: SqlTxnCfg) -> Result<SqlTxn<MockTiKvClient>, Error> {
  let codec = cluster.codec("anydb").map_err(Error::from)?;
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let mut txn = SqlTxn::begin(client, cfg).await.map_err(Error::from)?;
  txn.set_write_xid(FIRST_NORMAL_TXID).map_err(Error::from)?;
  Ok(txn)
}

fn table_meta(name: &str, phys_table_id: i64, col_li: Vec<ColumnMeta>, pk_li: Vec<ColId>) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: name.into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: col_li,
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "pk".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: pk_li,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn lineitem_meta() -> TableMeta {
  table_meta(
    "lineitem",
    2048,
    vec![
      ColumnMeta::new(ColId::new(1), "l_orderkey", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "l_linenumber", SqlType::Int4),
      ColumnMeta::new(ColId::new(3), "l_suppkey", SqlType::Int4),
    ],
    vec![ColId::new(1), ColId::new(2)],
  )
}

fn insert_lineitem<B: KvClient>(
  store: &TableStore,
  txn: &mut SqlTxn<B>,
  orderkey: i64,
  linenumber: i32,
  suppkey: Option<i32>,
) -> TestResult {
  let vals = [
    OwnedDatum::Int8(orderkey),
    OwnedDatum::Int4(linenumber),
    suppkey.map_or(OwnedDatum::Null, OwnedDatum::Int4),
  ];
  let handle = encode_pk_handle_ordered(store.meta(), &[&vals[0], &vals[1]])?
    .ok_or(Error::Invalid("invalid lineitem key"))?;
  store.insert(
    txn,
    &handle,
    &[
      (ColId::new(1), vals[0].clone()),
      (ColId::new(2), vals[1].clone()),
      (ColId::new(3), vals[2].clone()),
    ],
  )?;
  Ok(())
}

#[test]
fn pk_lookup_prefix_semi_dedup_and_anti_unmatched() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(lineitem_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (orderkey, linenumber, suppkey) in [
      (100_i64, 1, Some(1)),
      (100, 2, Some(2)),
      (100, 3, Some(3)),
      (200, 1, Some(10)),
    ] {
      insert_lineitem(&store, &mut txn, orderkey, linenumber, suppkey)?;
    }
    txn.commit().await?;

    let outer_rows = vec![
      vec![OwnedDatum::Int8(100)],
      vec![OwnedDatum::Int8(200)],
      vec![OwnedDatum::Int8(300)],
      vec![OwnedDatum::Null],
      vec![OwnedDatum::Int8(100)],
    ];

    let run = |kind: JoinKind, rows: Vec<DataRow>| {
      let cluster = cluster.clone();
      async move {
        let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
        let mut exec = PhysExec::PkLookupJoin(Box::new(
          PkLookupJoinExec::new(
            value_exec(vec![SqlType::Int8], rows),
            TableStore::new(lineitem_meta(), ColId::new(1))?,
            txn,
            PkLookupJoinCfg {
              projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
              pk_source_li: vec![PkKeySource::OuterCol(0)],
              inner_scan_residual: None,
              inner_right_residual: None,
              join_residual: None,
              swap_output: false,
              left_join: false,
              inner_width: 3,
              out_ty: vec![SqlType::Int8],
            },
          )
          .with_join_kind(kind),
        ));
        assert_eq!(exec.schema(), &[SqlType::Int8]);
        collect(&mut exec).await
      }
    };

    assert_eq!(
      run(JoinKind::Semi, outer_rows.clone()).await?,
      vec![
        vec![OwnedDatum::Int8(100)],
        vec![OwnedDatum::Int8(200)],
        vec![OwnedDatum::Int8(100)],
      ]
    );
    assert_eq!(
      run(JoinKind::Anti, outer_rows).await?,
      vec![vec![OwnedDatum::Int8(300)], vec![OwnedDatum::Null]]
    );

    // All-NULL batch emits nothing for Semi and preserves every row for Anti.
    let all_null = vec![vec![OwnedDatum::Null], vec![OwnedDatum::Null]];
    assert!(run(JoinKind::Semi, all_null.clone()).await?.is_empty());
    assert_eq!(run(JoinKind::Anti, all_null.clone()).await?, all_null);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pk_lookup_prefix_semi_anti_residual_ne_and_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(lineitem_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (orderkey, linenumber, suppkey) in [
      (10_i64, 1, Some(1)),
      (10, 2, Some(2)),
      (20, 1, Some(1)),
      (30, 1, None),
    ] {
      insert_lineitem(&store, &mut txn, orderkey, linenumber, suppkey)?;
    }
    txn.commit().await?;

    // Outer columns: (0: l1_orderkey, 1: l1_suppkey).
    // Combined row:  (0: l1_orderkey, 1: l1_suppkey, 2: l2_orderkey, 3: l2_linenumber, 4: l2_suppkey).
    let outer_rows = vec![
      vec![OwnedDatum::Int8(10), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int8(20), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int8(30), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int8(10), OwnedDatum::Null],
      vec![OwnedDatum::Null, OwnedDatum::Int4(1)],
    ];
    let residual = Predicate::Ne(ScalarExpr::Col(4), ScalarExpr::Col(1));

    let run = |kind: JoinKind| {
      let cluster = cluster.clone();
      let outer_rows = outer_rows.clone();
      let residual = residual.clone();
      async move {
        let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
        let mut exec = PhysExec::PkLookupJoin(Box::new(
          PkLookupJoinExec::new(
            value_exec(vec![SqlType::Int8, SqlType::Int4], outer_rows),
            TableStore::new(lineitem_meta(), ColId::new(1))?,
            txn,
            PkLookupJoinCfg {
              projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
              pk_source_li: vec![PkKeySource::OuterCol(0)],
              inner_scan_residual: None,
              inner_right_residual: None,
              join_residual: Some(residual),
              swap_output: false,
              left_join: false,
              inner_width: 3,
              out_ty: vec![SqlType::Int8, SqlType::Int4],
            },
          )
          .with_join_kind(kind),
        ));
        collect(&mut exec).await
      }
    };

    assert_eq!(
      run(JoinKind::Semi).await?,
      vec![vec![OwnedDatum::Int8(10), OwnedDatum::Int4(1)]]
    );
    assert_eq!(
      run(JoinKind::Anti).await?,
      vec![
        vec![OwnedDatum::Int8(20), OwnedDatum::Int4(1)],
        vec![OwnedDatum::Int8(30), OwnedDatum::Int4(1)],
        vec![OwnedDatum::Int8(10), OwnedDatum::Null],
        vec![OwnedDatum::Null, OwnedDatum::Int4(1)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pk_lookup_point_semi_and_anti_residual_and_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let meta = table_meta(
      "items",
      2049,
      vec![
        ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
        ColumnMeta::new(ColId::new(2), "tag", SqlType::Int4),
      ],
      vec![ColId::new(1)],
    );
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, tag) in [(1_i64, 10_i32), (2, 20), (3, 30)] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Int4(tag)),
        ],
      )?;
    }
    txn.commit().await?;

    let outer_rows = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int4(99)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Int4(20)],
      vec![OwnedDatum::Int8(999), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Null, OwnedDatum::Int4(1)],
    ];
    let residual = Predicate::Ne(ScalarExpr::Col(3), ScalarExpr::Col(1));
    let run = |kind: JoinKind| {
      let cluster = cluster.clone();
      let meta = meta.clone();
      let outer_rows = outer_rows.clone();
      let residual = residual.clone();
      async move {
        let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
        let mut exec = PhysExec::PkLookupJoin(Box::new(
          PkLookupJoinExec::new(
            value_exec(vec![SqlType::Int8, SqlType::Int4], outer_rows),
            TableStore::new(meta, ColId::new(1))?,
            txn,
            PkLookupJoinCfg {
              projection: vec![ColId::new(1), ColId::new(2)],
              pk_source_li: vec![PkKeySource::OuterCol(0)],
              inner_scan_residual: None,
              inner_right_residual: None,
              join_residual: Some(residual),
              swap_output: false,
              left_join: false,
              inner_width: 2,
              out_ty: vec![SqlType::Int8, SqlType::Int4],
            },
          )
          .with_join_kind(kind),
        ));
        collect(&mut exec).await
      }
    };

    assert_eq!(
      run(JoinKind::Semi).await?,
      vec![vec![OwnedDatum::Int8(1), OwnedDatum::Int4(99)]]
    );
    assert_eq!(
      run(JoinKind::Anti).await?,
      vec![
        vec![OwnedDatum::Int8(2), OwnedDatum::Int4(20)],
        vec![OwnedDatum::Int8(999), OwnedDatum::Int4(1)],
        vec![OwnedDatum::Null, OwnedDatum::Int4(1)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pk_lookup_prefix_batches_multiple_ranges_in_one_scan_multi() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(lineitem_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for orderkey in [10_i64, 20, 30, 40, 50] {
      insert_lineitem(&store, &mut txn, orderkey, 1, Some(1))?;
      insert_lineitem(&store, &mut txn, orderkey, 2, Some(2))?;
    }
    txn.commit().await?;

    let codec = cluster.codec("anydb").map_err(Error::from)?;
    let client = CountingScanClient::new(MockTiKvClient::new(cluster, codec));
    let scan_cnt = Rc::clone(&client.scan_cnt);
    let batch_li = Rc::clone(&client.scan_multi_batch_li);
    let txn = Rc::new(Mutex::new(
      SqlTxn::begin(client, SqlTxnCfg::new())
        .await
        .map_err(Error::from)?,
    ));
    let outer = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Int8(10)],
        vec![OwnedDatum::Int8(20)],
        vec![OwnedDatum::Int8(30)],
        vec![OwnedDatum::Int8(40)],
        vec![OwnedDatum::Int8(50)],
        vec![OwnedDatum::Int8(10)],
      ],
    )));
    let mut exec = PhysExec::PkLookupJoin(Box::new(
      PkLookupJoinExec::new(
        outer,
        TableStore::new(lineitem_meta(), ColId::new(1))?,
        txn,
        PkLookupJoinCfg {
          projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
          pk_source_li: vec![PkKeySource::OuterCol(0)],
          inner_scan_residual: None,
          inner_right_residual: None,
          join_residual: None,
          swap_output: false,
          left_join: false,
          inner_width: 3,
          out_ty: vec![SqlType::Int8],
        },
      )
      .with_join_kind(JoinKind::Semi),
    ));
    let mut exec_ctx = ExecContext::<PgDialect, NoSysView, CountingScanClient>::new_in(
      TimeoutBudget::empty(),
    );
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut exec_ctx).await? {
      out.extend(chunk.row_iter());
    }
    assert_eq!(out.len(), 6);
    assert_eq!(*scan_cnt.borrow(), 0, "prefix lookup must not issue per-key scans");
    assert_eq!(*batch_li.borrow(), vec![5], "5 unique prefixes must batch into one scan_multi");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pk_lookup_prefix_semi_and_anti_span_multiple_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(lineitem_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    // Match lives at linenumber 280 (past the 256-row first page).
    for linenumber in 1..=280_i32 {
      let suppkey = if linenumber == 280 { 2 } else { 1 };
      insert_lineitem(&store, &mut txn, 1, linenumber, Some(suppkey))?;
    }
    txn.commit().await?;

    let outer_rows = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Int4(1)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Int4(9)],
    ];
    let residual = Predicate::Ne(ScalarExpr::Col(4), ScalarExpr::Col(1));
    let run = |kind: JoinKind| {
      let cluster = cluster.clone();
      let outer_rows = outer_rows.clone();
      let residual = residual.clone();
      async move {
        let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
        let mut exec = PhysExec::PkLookupJoin(Box::new(
          PkLookupJoinExec::new(
            value_exec(vec![SqlType::Int8, SqlType::Int4], outer_rows),
            TableStore::new(lineitem_meta(), ColId::new(1))?,
            txn,
            PkLookupJoinCfg {
              projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
              pk_source_li: vec![PkKeySource::OuterCol(0)],
              inner_scan_residual: None,
              inner_right_residual: None,
              join_residual: Some(residual),
              swap_output: false,
              left_join: false,
              inner_width: 3,
              out_ty: vec![SqlType::Int8, SqlType::Int4],
            },
          )
          .with_join_kind(kind),
        ));
        collect(&mut exec).await
      }
    };

    assert_eq!(run(JoinKind::Semi).await?, outer_rows);
    assert!(run(JoinKind::Anti).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn compiler_lowers_semi_and_anti_semi_to_pk_lookup_left_only() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(lineitem_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (orderkey, linenumber, suppkey) in [
      (10_i64, 1, Some(1)),
      (10, 2, Some(2)),
      (20, 1, Some(5)),
    ] {
      insert_lineitem(&store, &mut txn, orderkey, linenumber, suppkey)?;
    }
    txn.commit().await?;

    let build_and_run = |kind: PlanJoinKind| {
      let cluster = cluster.clone();
      let store = TableStore::new(lineitem_meta(), ColId::new(1));
      async move {
        let store = store?;
        let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
        let mut plan = TestPlanIr::new();
        let outer_start = plan.mark_expr_ref();
        for (orderkey, suppkey) in [(10_i64, 1_i32), (20, 5), (30, 1)] {
          let ok = plan.push_expr(
            PlanExprNode::Int8(orderkey),
            PlanExprTy {
              sql_type: SqlType::Int8,
              nullable: false,
            },
          )?;
          let sk = plan.push_expr(
            PlanExprNode::Int4(suppkey),
            PlanExprTy {
              sql_type: SqlType::Int4,
              nullable: false,
            },
          )?;
          plan.push_expr_ref(ok)?;
          plan.push_expr_ref(sk)?;
        }
        let item_li = plan.range_tail(outer_start)?;
        let outer = plan.push_node(PlanNodeIr::Values(ValuesNode {
          item_li,
          col_len: 2,
        }))?;
        plan.col_ref_li = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
        let inner = plan.push_node(PlanNodeIr::Scan(Box::new(ScanNode {
          table_id: TableId::new(4),
          schema_sig: 0,
          scope_id: None,
          col_li: 0..3,
          key_slot: Some(0),
          sys_col_li: Vec::new(),
          filter: None,
          tier_policy: TierPolicy::HOT_ONLY,
          order_li: Vec::new(),
        })))?;
        let l1_orderkey = plan.push_expr(
          PlanExprNode::Column(0),
          PlanExprTy {
            sql_type: SqlType::Int8,
            nullable: true,
          },
        )?;
        let l1_suppkey = plan.push_expr(
          PlanExprNode::Column(1),
          PlanExprTy {
            sql_type: SqlType::Int4,
            nullable: true,
          },
        )?;
        let l2_orderkey = plan.push_expr(
          PlanExprNode::Column(2),
          PlanExprTy {
            sql_type: SqlType::Int8,
            nullable: true,
          },
        )?;
        let l2_suppkey = plan.push_expr(
          PlanExprNode::Column(4),
          PlanExprTy {
            sql_type: SqlType::Int4,
            nullable: true,
          },
        )?;
        let eq = plan.push_expr(
          PlanExprNode::Binary {
            op: PlanBinaryOp::Eq,
            left: l2_orderkey,
            right: l1_orderkey,
          },
          PlanExprTy {
            sql_type: SqlType::Bool,
            nullable: true,
          },
        )?;
        let ne = plan.push_expr(
          PlanExprNode::Binary {
            op: PlanBinaryOp::Ne,
            left: l2_suppkey,
            right: l1_suppkey,
          },
          PlanExprTy {
            sql_type: SqlType::Bool,
            nullable: true,
          },
        )?;
        let on = plan.push_expr(
          PlanExprNode::And(eq, ne),
          PlanExprTy {
            sql_type: SqlType::Bool,
            nullable: true,
          },
        )?;
        plan.root = plan.push_node(PlanNodeIr::Join(PlanJoinNode {
          kind,
          left: outer,
          right: inner,
          on: Some(on),
        }))?;
        let mut store_opt = Some(store);
        let leaf = Rc::new(RefCell::new(
          move |_: &anydb_plan::PlanRef<'_>, _: anydb_plan::PlanId| {
            let Some(store) = store_opt.take() else {
              return Ok(None);
            };
            Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
              TableScanExec::new(
                store,
                Rc::clone(&txn),
                vec![ColId::new(1), ColId::new(2), ColId::new(3)],
                vec![SqlType::Int8, SqlType::Int4, SqlType::Int4],
              ),
            ))))))
          },
        ));
        let mut exec =
          anydb_exec::compile_as::<PgDialect, NoSysView, MockTiKvClient, _>(&plan, leaf)?;
        assert!(matches!(exec, PhysExec::PkLookupJoin(_)));
        assert_eq!(exec.schema(), &[SqlType::Int8, SqlType::Int4]);
        Ok::<_, Box<dyn error::Error>>(collect(&mut exec).await?)
      }
    };

    assert_eq!(
      build_and_run(PlanJoinKind::Semi).await?,
      vec![vec![OwnedDatum::Int8(10), OwnedDatum::Int4(1)]]
    );
    assert_eq!(
      build_and_run(PlanJoinKind::AntiSemi).await?,
      vec![
        vec![OwnedDatum::Int8(20), OwnedDatum::Int4(5)],
        vec![OwnedDatum::Int8(30), OwnedDatum::Int4(1)],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
