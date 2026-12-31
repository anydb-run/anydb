//! Oracle hierarchical query semantics over the generic binder and executor.

use std::{cell::RefCell, collections::VecDeque, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataRow, Error, ExecContext, HierarchyCfg, HierarchyExec, LeafBuilder,
  PhysExec, Predicate, ScalarExpr, ValuesExec, compile,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{
  BindContext, CatalogSnapshotView, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME, OFFLINE_ORG_ID,
  PlanId, PlanIr, PlanRef, RoleContext, SchemaMeta, TableSnapshot,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, OracleDialect};
use anydb_sql_ir::{
  BinaryOp, FromItem, HierarchyQuery, Ident, IrExpr, IrStmt, ObjectName, QueryStmt, SelectCore,
  SelectItem, SetExpr,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

const SCHEMA_ID: SchemaId = SchemaId::new(2);

type FixtureSource = (Vec<SqlType>, Vec<DataRow>);

struct FixtureLeaf {
  source_li: VecDeque<FixtureSource>,
}

impl LeafBuilder<ScopedMemKvStore> for FixtureLeaf {
  fn build_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    let (ty, row_li) = self
      .source_li
      .pop_front()
      .ok_or(Error::Invalid("missing fixture source"))?;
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
  TableSnapshot::from_meta(TableMeta {
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TableId::new(table_id),
    name: LocalHipStr::from(String::from(name)),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(1),
    phys_table_id: 4_096 + table_id as i64,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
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
  })
}

fn schema() -> SchemaMeta {
  SchemaMeta {
    schema_id: SCHEMA_ID,
    db_id: OFFLINE_DB_ID,
    name: LocalHipStr::from(String::from("ALICE")),
    owner_role_id: RoleId::new(1),
  }
}

fn bind(table_li: &[TableSnapshot], stmt: &IrStmt) -> PlanIr {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, table_li, &[], &[]);
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_ORG_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(stmt)
    .expect("bind statement")
}

fn col(name: &str) -> IrExpr {
  IrExpr::Column {
    qualifier_li: Vec::new(),
    name: Ident::new(name),
  }
}

fn int(value: i128) -> IrExpr {
  IrExpr::Int(value)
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

fn select(
  item_li: Vec<SelectItem>,
  from_li: Vec<FromItem>,
  where_clause: Option<IrExpr>,
  hierarchy: Option<HierarchyQuery>,
) -> IrStmt {
  IrStmt::Select(Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li,
      from_li,
      where_clause: where_clause.map(Box::new),
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: hierarchy.map(Box::new),
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }))
}

async fn run(plan: &PlanIr, source_li: Vec<FixtureSource>) -> anydb_exec::Result<Vec<DataRow>> {
  let leaf = Rc::new(RefCell::new(FixtureLeaf {
    source_li: source_li.into(),
  }));
  let mut exec = compile::<OracleDialect, NoSysView, ScopedMemKvStore, _>(plan, leaf)?;
  let mut ctx =
    ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn emp_row(empno: i64, mgr: Option<i64>, name: &str) -> DataRow {
  vec![
    OwnedDatum::Int8(empno),
    mgr.map_or(OwnedDatum::Null, OwnedDatum::Int8),
    OwnedDatum::Text(LocalHipStr::from(String::from(name))),
  ]
}

#[test]
fn prior_in_select_and_where_reads_parent_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let table_li = [table(
      "EMP",
      2,
      &[
        ("EMPNO", SqlType::Int8),
        ("MGR", SqlType::Int8),
        ("ENAME", SqlType::Text),
      ],
    )];
    let residual = binary(
      BinaryOp::Eq,
      IrExpr::Prior {
        expr: Box::new(col("ENAME")),
      },
      IrExpr::Text(LocalHipStr::from(String::from("KING"))),
    );
    let stmt = select(
      vec![
        item(col("EMPNO")),
        item(IrExpr::Prior {
          expr: Box::new(col("ENAME")),
        }),
        item(col("LEVEL")),
      ],
      vec![FromItem::Table {
        name: ObjectName::simple("EMP"),
        alias: None,
      }],
      Some(residual),
      Some(HierarchyQuery {
        start_with: Some(Box::new(IrExpr::IsNull {
          expr: Box::new(col("MGR")),
          negated: false,
        })),
        connect_by: Box::new(binary(
          BinaryOp::Eq,
          IrExpr::Prior {
            expr: Box::new(col("EMPNO")),
          },
          col("MGR"),
        )),
        nocycle: false,
      }),
    );
    let plan = bind(&table_li, &stmt);
    let row_li = vec![
      emp_row(1, None, "KING"),
      emp_row(2, Some(1), "CLARK"),
      emp_row(3, Some(2), "SCOTT"),
    ];
    let out = run(
      &plan,
      vec![(vec![SqlType::Int8, SqlType::Int8, SqlType::Text], row_li)],
    )
    .await?;
    assert_eq!(
      out,
      vec![vec![
        OwnedDatum::Int8(2),
        OwnedDatum::Text(LocalHipStr::from(String::from("KING"))),
        OwnedDatum::Int8(2),
      ]]
    );
    Ok(())
  }))
}

#[test]
fn connect_by_without_prior_fans_out_levels_instead_of_cycling() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let stmt = select(
      vec![item(col("LEVEL"))],
      Vec::new(),
      None,
      Some(HierarchyQuery {
        start_with: None,
        connect_by: Box::new(binary(BinaryOp::LtEq, col("LEVEL"), int(5))),
        nocycle: false,
      }),
    );
    let plan = bind(&[], &stmt);
    let out = run(&plan, Vec::new()).await?;
    let expected = (1..=5)
      .map(|level| vec![OwnedDatum::Int8(level)])
      .collect::<Vec<_>>();
    assert_eq!(out, expected);
    Ok(())
  }))
}

#[test]
fn a_leaf_at_the_depth_limit_is_not_an_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(1)]],
    )));
    let cfg = HierarchyCfg {
      out_ty: vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Bool,
        SqlType::Bool,
      ],
      base_width: 1,
      start_with: None,
      connect_by: Predicate::always(false),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: 1,
      uses_prior: false,
    };
    let mut exec = PhysExec::Hierarchy(Box::new(HierarchyExec::new(input, cfg)));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let chunk = exec
      .next_chunk(&mut ctx)
      .await?
      .expect("a leaf at the depth limit still emits its row");
    assert_eq!(
      chunk.row_iter().collect::<Vec<_>>(),
      vec![vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Null,
        OwnedDatum::Int8(1),
        OwnedDatum::Bool(true),
        OwnedDatum::Bool(false),
      ]]
    );
    Ok(())
  }))
}

#[test]
fn hierarchy_streams_bounded_chunks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_cnt = DEFAULT_CHUNK_ROW_CNT * 2 + 7;
    let row_li = (0..row_cnt)
      .map(|value| vec![OwnedDatum::Int8(i64::try_from(value).unwrap_or(0))])
      .collect();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      row_li,
    )));
    let cfg = HierarchyCfg {
      out_ty: vec![
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Bool,
        SqlType::Bool,
      ],
      base_width: 1,
      start_with: None,
      connect_by: Predicate::always(false),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: 1,
      uses_prior: false,
    };
    let mut exec = PhysExec::Hierarchy(Box::new(HierarchyExec::new(input, cfg)));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut chunk_cnt = 0;
    let mut total = 0;
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      assert!(chunk.row_len() <= DEFAULT_CHUNK_ROW_CNT);
      assert!(!chunk.is_empty());
      chunk_cnt += 1;
      total += chunk.row_len();
    }
    assert_eq!(total, row_cnt);
    assert_eq!(chunk_cnt, 3);
    Ok(())
  }))
}

#[test]
fn deep_chain_uses_the_equi_index_and_streams_paths() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let node_cnt = 5_000i64;
    let row_li: Vec<DataRow> = (0..node_cnt)
      .map(|id| {
        vec![
          OwnedDatum::Int8(id),
          if id == 0 {
            OwnedDatum::Null
          } else {
            OwnedDatum::Int8(id - 1)
          },
        ]
      })
      .collect();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      row_li,
    )));
    let cfg = HierarchyCfg {
      out_ty: vec![SqlType::Int8; 8],
      base_width: 2,
      start_with: Some(Predicate::Eq(
        ScalarExpr::Col(0),
        ScalarExpr::Const(OwnedDatum::Int8(0)),
      )),
      connect_by: Predicate::Eq(ScalarExpr::Col(2), ScalarExpr::Col(1)),
      nocycle: false,
      path_li: vec![anydb_plan::HierarchyPath {
        col_slot: 0,
        sep: String::from("/"),
      }],
      sibling_key_li: Vec::new(),
      max_depth: u32::MAX,
      uses_prior: true,
    };
    let mut exec = PhysExec::Hierarchy(Box::new(HierarchyExec::new(input, cfg)));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut row_cnt = 0usize;
    let mut last_path = String::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      let rows = chunk.row_iter().collect::<Vec<_>>();
      row_cnt = row_cnt.saturating_add(rows.len());
      if let Some(row) = rows.last()
        && let Some(OwnedDatum::Text(text)) = row.get(7)
      {
        last_path = text.to_string();
      }
    }
    assert_eq!(
      row_cnt,
      usize::try_from(node_cnt).unwrap_or(usize::MAX),
      "row_cnt"
    );
    assert_eq!(
      last_path.matches('/').count(),
      usize::try_from(node_cnt).unwrap_or(0),
      "path={last_path}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
