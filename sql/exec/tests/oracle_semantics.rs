//! Oracle-mode plan and executor semantics over the generic binder.
//!
//! The fixtures materialize a table scan from literal rows, so every test
//! exercises the real binder, compiler and operators without touching TiKV.
use std::{cell::RefCell, collections::VecDeque, error, rc::Rc};

use anydb_base::{
  ColId, OwnedDatum, RoleId, SchemaId, ScopeId, SqlType, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DataRow, Error as ExecError, ExecContext, LeafBuilder, MergeActionSpec, MergeCfg, MergeExec,
  MergeWhen, PhysExec, Predicate, ScalarExpr, ValuesExec, compile,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{
  BindContext, CatalogSnapshotView, Error as PlanError, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME,
  OFFLINE_TENANT_ID, PlanId, PlanIr, PlanRef, RoleContext, SchemaMeta, TableSnapshot,
};
use anydb_sql_dialect::{NoSysView, OracleDialect};
use anydb_sql_ir::{
  BinaryOp, FromItem, FuncCall, Ident, IrExpr, IrStmt, JoinCondition, JoinKind, MergeMatch,
  NullOrder, ObjectName, OrderByItem, QueryStmt, SelectCore, SelectItem, SetExpr, SortDir,
};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Output schema and literal rows of one fixture scan.
type FixtureSource = (Vec<SqlType>, Vec<DataRow>);

const SCHEMA_ID: SchemaId = SchemaId::new(2);

/// Literal-row scan sources handed to storage leaves in build order.
struct FixtureLeaf {
  source_li: VecDeque<FixtureSource>,
}

impl LeafBuilder for FixtureLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec>>> {
    let (ty, row_li) = self
      .source_li
      .pop_front()
      .ok_or(ExecError::Invalid("missing fixture source"))?;
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      ty, row_li,
    )))))
  }
}

fn table(name: &str, table_id: u64, col_li: &[(&str, SqlType)]) -> TableSnapshot {
  let column_li = col_li
    .iter()
    .enumerate()
    .map(|(index, (col_name, ty))| {
      ColumnMeta::new(
        ColId::new(u32::try_from(index + 1).unwrap_or(1)),
        col_name,
        *ty,
      )
    })
    .collect();
  let meta = TableMeta {
    tenant_id: OFFLINE_TENANT_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(table_id),
    name: LocalHipStr::from(String::from(name)),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(1),
    phys_table_id: 1_024 + table_id as i64,
    scope_id: Some(ScopeId::new(7)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  TableSnapshot::from_meta(meta)
}

fn schema() -> SchemaMeta {
  SchemaMeta {
    schema_id: SCHEMA_ID,
    db_id: OFFLINE_DB_ID,
    name: LocalHipStr::from(String::from("ALICE")),
    owner_role_id: RoleId::new(1),
  }
}

fn bind(table_li: &[TableSnapshot], stmt: &IrStmt) -> Result<PlanIr, PlanError> {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, table_li, &[], &[]);
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_TENANT_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1))).bind(stmt)
}

fn text(value: &str) -> IrExpr {
  IrExpr::Text(LocalHipStr::from(String::from(value)))
}

fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

fn qcol(qualifier: &str, name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: vec![Ident::new(qualifier)],
    name: Ident::new(name),
  }
}

fn int(value: i128) -> IrExpr {
  IrExpr::Int(value)
}

fn call(name: &str, arg_li: Vec<IrExpr>) -> IrExpr {
  IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple(name),
    arg_li,
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  }))
}

fn binary(op: BinaryOp, left: IrExpr, right: IrExpr) -> IrExpr {
  IrExpr::Binary {
    op,
    left: Box::new(left),
    right: Box::new(right),
  }
}

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

fn table_from(name: &str) -> FromItem {
  FromItem::Table {
    name: ObjectName::simple(name),
    alias: None,
  }
}

fn query(
  item_li: Vec<SelectItem>,
  from_li: Vec<FromItem>,
  where_clause: Option<IrExpr>,
  order_by_li: Vec<OrderByItem>,
) -> QueryStmt {
  QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li,
      from_li,
      where_clause: where_clause.map(Box::new),
      group_by_li: Vec::new(),
      having: None,
    })),
    order_by_li,
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }
}

fn select(stmt: QueryStmt) -> IrStmt {
  IrStmt::Select(Box::new(stmt))
}

fn order(expr: IrExpr, direction: SortDir) -> OrderByItem {
  OrderByItem {
    expr,
    direction,
    null_order: NullOrder::Default,
  }
}

async fn run_plan(
  plan: &PlanIr,
  ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
) -> Result<Vec<DataRow>, ExecError> {
  run_plan_multi(plan, vec![(ty, row_li)]).await
}

async fn run_plan_multi(
  plan: &PlanIr,
  source_li: Vec<FixtureSource>,
) -> Result<Vec<DataRow>, ExecError> {
  let leaf = Rc::new(RefCell::new(FixtureLeaf {
    source_li: source_li.into(),
  }));
  let mut exec = compile::<OracleDialect, NoSysView, _>(plan, leaf)?;
  let mut ctx = ExecContext::<OracleDialect, NoSysView>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

fn int_row(value_li: &[i64]) -> DataRow {
  value_li
    .iter()
    .map(|value| OwnedDatum::Int8(*value))
    .collect()
}

#[test]
fn empty_string_is_null_and_concat_ignores_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let stmt = select(query(
      vec![
        item(IrExpr::IsNull {
          expr: Box::new(text("")),
          negated: false,
        }),
        item(binary(
          BinaryOp::Eq,
          binary(BinaryOp::Concat, IrExpr::Null, text("a")),
          text("a"),
        )),
        item(IrExpr::IsNull {
          expr: Box::new(binary(BinaryOp::Concat, IrExpr::Null, IrExpr::Null)),
          negated: false,
        }),
        item(binary(
          BinaryOp::Eq,
          binary(BinaryOp::Concat, text("a"), IrExpr::Null),
          text("a"),
        )),
        item(binary(
          BinaryOp::Eq,
          binary(BinaryOp::Concat, text("a"), text("b")),
          text("ab"),
        )),
      ],
      Vec::new(),
      None,
      Vec::new(),
    ));
    let plan = bind(&[], &stmt)?;
    let out = run_plan(&plan, Vec::new(), Vec::new()).await?;
    let expected = vec![vec![
      OwnedDatum::Bool(true),
      OwnedDatum::Bool(true),
      OwnedDatum::Bool(true),
      OwnedDatum::Bool(true),
      OwnedDatum::Bool(true),
    ]];
    assert_eq!(out, expected);
    Ok(())
  })
}

#[test]
fn oracle_null_ordering_places_nulls_last_on_asc_and_first_on_desc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let table_li = [table("T", 1, &[("ID", SqlType::Int8)])];
    let row_li = vec![vec![OwnedDatum::Null], int_row(&[1]), int_row(&[2])];
    for (direction, expected) in [
      (
        SortDir::Asc,
        vec![int_row(&[1]), int_row(&[2]), vec![OwnedDatum::Null]],
      ),
      (
        SortDir::Desc,
        vec![vec![OwnedDatum::Null], int_row(&[2]), int_row(&[1])],
      ),
    ] {
      let stmt = select(query(
        vec![item(col("ID"))],
        vec![table_from("T")],
        None,
        vec![order(col("ID"), direction)],
      ));
      let plan = bind(&table_li, &stmt)?;
      let out = run_plan(&plan, vec![SqlType::Int8], row_li.clone()).await?;
      assert_eq!(out, expected, "{direction:?}");
    }
    Ok(())
  })
}

#[test]
fn sequence_nextval_then_currval_shares_the_session_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let stmt = select(query(
      vec![
        item(call("NEXTVAL", vec![text("SEQ")])),
        item(call("CURRVAL", vec![text("SEQ")])),
      ],
      Vec::new(),
      None,
      Vec::new(),
    ));
    let plan = bind(&[], &stmt)?;
    let out = run_plan(&plan, Vec::new(), Vec::new()).await?;
    assert_eq!(out, vec![int_row(&[1, 1])]);

    let currval = select(query(
      vec![item(call("CURRVAL", vec![text("SEQ")]))],
      Vec::new(),
      None,
      Vec::new(),
    ));
    let plan = bind(&[], &currval)?;
    let err = run_plan(&plan, Vec::new(), Vec::new())
      .await
      .expect_err("CURRVAL before NEXTVAL");
    assert!(matches!(err, ExecError::CurrvalBeforeNextval(_)));
    Ok(())
  })
}

#[test]
fn rownum_is_assigned_before_projection_and_stops_at_the_bound() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let table_li = [table("T", 1, &[("ID", SqlType::Int8)])];
    let row_li: Vec<DataRow> = (1..=5).map(|value| int_row(&[value])).collect();
    let bound = binary(BinaryOp::LtEq, col("ROWNUM"), int(3));
    let stmt = select(query(
      vec![item(col("ID")), item(col("ROWNUM"))],
      vec![table_from("T")],
      Some(bound),
      Vec::new(),
    ));
    let plan = bind(&table_li, &stmt)?;
    let out = run_plan(&plan, vec![SqlType::Int8], row_li.clone()).await?;
    let expected = vec![int_row(&[1, 1]), int_row(&[2, 2]), int_row(&[3, 3])];
    assert_eq!(out, expected);

    let ordered = select(query(
      vec![item(col("ID")), item(col("ROWNUM"))],
      vec![table_from("T")],
      None,
      vec![order(col("ID"), SortDir::Desc)],
    ));
    let plan = bind(&table_li, &ordered)?;
    let out = run_plan(&plan, vec![SqlType::Int8], row_li.clone()).await?;
    // `ROWNUM` is assigned in scan order, so the row that sorts first keeps
    // the number it received before `ORDER BY`.
    let expected = vec![
      int_row(&[5, 5]),
      int_row(&[4, 4]),
      int_row(&[3, 3]),
      int_row(&[2, 2]),
      int_row(&[1, 1]),
    ];
    assert_eq!(out, expected);

    let impossible = select(query(
      vec![item(col("ID"))],
      vec![table_from("T")],
      Some(binary(BinaryOp::Gt, col("ROWNUM"), int(1))),
      Vec::new(),
    ));
    let plan = bind(&table_li, &impossible)?;
    let out = run_plan(&plan, vec![SqlType::Int8], row_li).await?;
    assert!(out.is_empty());
    Ok(())
  })
}

#[test]
fn ordered_top_n_subquery_is_bounded_by_rownum() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let table_li = [table("T", 1, &[("ID", SqlType::Int8)])];
    let row_li: Vec<DataRow> = (1..=5).map(|value| int_row(&[value])).collect();
    let inner = query(
      vec![item(col("ID"))],
      vec![table_from("T")],
      None,
      vec![order(col("ID"), SortDir::Desc)],
    );
    let stmt = select(query(
      vec![item(col("ID"))],
      vec![FromItem::Subquery {
        query: Box::new(inner),
        alias: Some(Ident::new("S")),
      }],
      Some(binary(BinaryOp::LtEq, col("ROWNUM"), int(2))),
      Vec::new(),
    ));
    let plan = bind(&table_li, &stmt)?;
    let out = run_plan(&plan, vec![SqlType::Int8], row_li).await?;
    assert_eq!(out, vec![int_row(&[5]), int_row(&[4])]);
    Ok(())
  })
}

fn emp_table() -> TableSnapshot {
  table(
    "EMP",
    2,
    &[
      ("EMPNO", SqlType::Int8),
      ("MGR", SqlType::Int8),
      ("ENAME", SqlType::Text),
    ],
  )
}

fn emp_row(empno: i64, mgr: Option<i64>, name: &str) -> DataRow {
  vec![
    OwnedDatum::Int8(empno),
    mgr.map_or(OwnedDatum::Null, OwnedDatum::Int8),
    OwnedDatum::Text(name.into()),
  ]
}

fn hierarchy_where(nocycle: bool) -> IrExpr {
  let start = call(
    "start_with",
    vec![IrExpr::IsNull {
      expr: Box::new(col("MGR")),
      negated: false,
    }],
  );
  let connect = call(
    if nocycle {
      "connect_by_nocycle"
    } else {
      "connect_by"
    },
    vec![binary(
      BinaryOp::Eq,
      IrExpr::Prior {
        expr: Box::new(col("EMPNO")),
      },
      col("MGR"),
    )],
  );
  binary(BinaryOp::And, start, connect)
}

fn merge_table_meta() -> TableMeta {
  TableMeta {
    tenant_id: OFFLINE_TENANT_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(9),
    name: LocalHipStr::from(String::from("M")),
    pg_oid: FIRST_USER_OID + 9,
    phys_table_id: 1_033,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "ID", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "NAME", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn merge_duplicate_source_rows_report_instability() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let txn = SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      SqlTxnCfg::new(),
    )
    .await?;
    let store = TableStore::new(merge_table_meta(), ColId::new(1))?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into())]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![OwnedDatum::Int8(1), OwnedDatum::Text("A".into())],
        vec![OwnedDatum::Int8(1), OwnedDatum::Text("B".into())],
      ],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Col(3))],
      },
    }];
    let exec = MergeExec::new(
      store,
      txn,
      target,
      source,
      on,
      MergeCfg {
        target_projection: vec![ColId::new(1), ColId::new(2)],
        pk_col_li: vec![ColId::new(1)],
        where_pred: None,
        out_ty: Vec::new(),
      },
    )
    .with_when_li(when);
    let mut exec = PhysExec::Merge(Box::new(exec));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let err = exec
      .next_chunk(&mut ctx)
      .await
      .expect_err("duplicate source rows are unstable");
    assert!(matches!(err, ExecError::MultipleMergeMatch));
    assert_eq!(err.sqlstate(), "21000");
    Ok(())
  })
}

#[test]
fn outer_join_marker_lowering_executes_a_left_join() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let table_li = [
      table("A", 4, &[("ID", SqlType::Int8), ("NAME", SqlType::Text)]),
      table("B", 5, &[("ID", SqlType::Int8), ("TAG", SqlType::Text)]),
    ];
    let join = FromItem::Join {
      kind: JoinKind::Left,
      left: Box::new(FromItem::Table {
        name: ObjectName::simple("A"),
        alias: Some(Ident::new("A")),
      }),
      right: Box::new(FromItem::Table {
        name: ObjectName::simple("B"),
        alias: Some(Ident::new("B")),
      }),
      condition: JoinCondition::On(Box::new(binary(
        BinaryOp::Eq,
        qcol("A", "ID"),
        qcol("B", "ID"),
      ))),
    };
    let stmt = select(query(
      vec![
        item(qcol("A", "ID")),
        item(qcol("A", "NAME")),
        item(qcol("B", "TAG")),
      ],
      vec![join],
      None,
      vec![order(col("ID"), SortDir::Asc)],
    ));
    let plan = bind(&table_li, &stmt)?;
    let a_li = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("one".into())],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("two".into())],
    ];
    let b_li = vec![vec![OwnedDatum::Int8(1), OwnedDatum::Text("x".into())]];
    let out = run_plan_multi(
      &plan,
      vec![
        (vec![SqlType::Int8, SqlType::Text], a_li),
        (vec![SqlType::Int8, SqlType::Text], b_li),
      ],
    )
    .await?;
    let expected = vec![
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("one".into()),
        OwnedDatum::Text("x".into()),
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Text("two".into()),
        OwnedDatum::Null,
      ],
    ];
    assert_eq!(out, expected);
    Ok(())
  })
}

#[test]
fn connect_by_walks_depth_first_with_pseudo_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let table_li = [emp_table()];
    let row_li = vec![
      emp_row(7839, None, "KING"),
      emp_row(7782, Some(7839), "CLARK"),
      emp_row(7566, Some(7839), "JONES"),
      emp_row(7788, Some(7566), "SCOTT"),
    ];
    let sibling_marker = OrderByItem {
      expr: IrExpr::OrderSibling {
        item_li: vec![order(col("ENAME"), SortDir::Asc)],
      },
      direction: SortDir::Default,
      null_order: NullOrder::Default,
    };
    let stmt = select(query(
      vec![
        item(col("ENAME")),
        item(col("LEVEL")),
        item(call("CONNECT_BY_ISLEAF", Vec::new())),
        item(call("SYS_CONNECT_BY_PATH", vec![col("ENAME"), text("/")])),
        item(call("CONNECT_BY_ISCYCLE", Vec::new())),
      ],
      vec![table_from("EMP")],
      Some(hierarchy_where(false)),
      vec![sibling_marker, order(col("ENAME"), SortDir::Asc)],
    ));
    let plan = bind(&table_li, &stmt)?;
    let out = run_plan(
      &plan,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      row_li,
    )
    .await?;
    let name = |value: &str| OwnedDatum::Text(value.into());
    let expected = vec![
      vec![
        name("KING"),
        OwnedDatum::Int8(1),
        OwnedDatum::Bool(false),
        name("/KING"),
        OwnedDatum::Bool(false),
      ],
      vec![
        name("CLARK"),
        OwnedDatum::Int8(2),
        OwnedDatum::Bool(true),
        name("/KING/CLARK"),
        OwnedDatum::Bool(false),
      ],
      vec![
        name("JONES"),
        OwnedDatum::Int8(2),
        OwnedDatum::Bool(false),
        name("/KING/JONES"),
        OwnedDatum::Bool(false),
      ],
      vec![
        name("SCOTT"),
        OwnedDatum::Int8(3),
        OwnedDatum::Bool(true),
        name("/KING/JONES/SCOTT"),
        OwnedDatum::Bool(false),
      ],
    ];
    assert_eq!(out, expected);
    Ok(())
  })
}

#[test]
fn connect_by_detects_cycles_and_nocycle_marks_them() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let table_li = [table(
      "CY",
      3,
      &[("EMPNO", SqlType::Int8), ("MGR", SqlType::Int8)],
    )];
    let row_li = vec![int_row(&[1, 2]), int_row(&[2, 1])];
    let where_clause = binary(
      BinaryOp::And,
      call(
        "start_with",
        vec![binary(BinaryOp::Eq, col("EMPNO"), int(1))],
      ),
      call(
        "connect_by",
        vec![binary(
          BinaryOp::Eq,
          IrExpr::Prior {
            expr: Box::new(col("EMPNO")),
          },
          col("MGR"),
        )],
      ),
    );
    let stmt = select(query(
      vec![item(col("EMPNO")), item(col("LEVEL"))],
      vec![table_from("CY")],
      Some(where_clause),
      Vec::new(),
    ));
    let plan = bind(&table_li, &stmt)?;
    let err = run_plan(&plan, vec![SqlType::Int8, SqlType::Int8], row_li.clone())
      .await
      .expect_err("cycle without NOCYCLE");
    assert!(matches!(err, ExecError::HierarchyCycle));

    let nocycle = select(query(
      vec![
        item(col("EMPNO")),
        item(col("LEVEL")),
        item(call("CONNECT_BY_ISCYCLE", Vec::new())),
        item(call("CONNECT_BY_ISLEAF", Vec::new())),
      ],
      vec![table_from("CY")],
      Some(binary(
        BinaryOp::And,
        call(
          "start_with",
          vec![binary(BinaryOp::Eq, col("EMPNO"), int(1))],
        ),
        call(
          "connect_by_nocycle",
          vec![binary(
            BinaryOp::Eq,
            IrExpr::Prior {
              expr: Box::new(col("EMPNO")),
            },
            col("MGR"),
          )],
        ),
      )),
      Vec::new(),
    ));
    let plan = bind(&table_li, &nocycle)?;
    let out = run_plan(&plan, vec![SqlType::Int8, SqlType::Int8], row_li).await?;
    let expected = vec![
      // The cycle-closing child is not emitted; the parent row carries both
      // `CONNECT_BY_ISCYCLE` and, because it had no non-cycle child,
      // `CONNECT_BY_ISLEAF`.
      vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Int8(1),
        OwnedDatum::Bool(false),
        OwnedDatum::Bool(false),
      ],
      vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Int8(2),
        OwnedDatum::Bool(true),
        OwnedDatum::Bool(true),
      ],
    ];
    assert_eq!(out, expected);
    Ok(())
  })
}
