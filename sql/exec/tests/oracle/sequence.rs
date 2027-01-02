//! Oracle sequence session state and empty-string normalization.
use core::num::NonZeroU32;
use std::{cell::RefCell, error, rc::Rc};

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, KvAutoIdStore};
use anydb_base::{ColId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  AutoIdCache, Compiler, DataRow, Error, ExecContext, LeafBuilder, PhysExec, SequenceExec,
  SequenceMeta, SequenceState, ValuesExec,
};
use anydb_expr::ExprNode;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{
  BindContext, BoundValue, CatalogSnapshotView, ExprTy, IrBinder, OFFLINE_DB_ID, OFFLINE_DB_NAME,
  OFFLINE_ORG_ID, PlanId, PlanIr, PlanNode, ProjectItem, RoleContext, SchemaMeta, SequenceCall,
  SequenceCallKind, SequenceMeta as PlanSequenceMeta, Slot, TableSnapshot,
};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, OracleDialect};
use anydb_sql_ir::{
  FromItem, FuncCall, Ident, IrExpr, IrStmt, ObjectName, QueryStmt, SelectCore, SelectItem, SetExpr,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Session sequence state shared across statements.
type SequenceCell = Rc<RefCell<SequenceState<ScopedMemKvStore>>>;

/// Two session states over one durable allocator.
type StatePair = (SequenceCell, SequenceCell);

const SCHEMA_ID: SchemaId = SchemaId::new(2);

struct NoLeaf;

impl LeafBuilder<ScopedMemKvStore> for NoLeaf {
  fn build_leaf(
    &mut self,
    _plan: &anydb_plan::PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    Ok(None)
  }
}

struct RowLeaf(Vec<SqlType>, Vec<DataRow>);

impl LeafBuilder<ScopedMemKvStore> for RowLeaf {
  fn build_leaf(
    &mut self,
    _plan: &anydb_plan::PlanRef<'_>,
    _id: PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<ScopedMemKvStore>>>> {
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      self.0.clone(),
      self.1.clone(),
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

fn bind_with_sequence(
  table_li: &[TableSnapshot],
  sequence_li: &[PlanSequenceMeta],
  stmt: &IrStmt,
) -> PlanIr {
  let schema_li = [schema()];
  let view = CatalogSnapshotView::new(&[], &schema_li, table_li, &[], sequence_li);
  let ctx =
    BindContext::<OracleDialect>::new(OFFLINE_ORG_ID, OFFLINE_DB_ID, OFFLINE_DB_NAME, "ALICE");
  IrBinder::<_, OracleDialect>::new(&view, ctx, RoleContext::role(RoleId::new(1)))
    .bind(stmt)
    .expect("bind statement")
}

fn select(item_li: Vec<SelectItem>, from_li: Vec<FromItem>) -> IrStmt {
  IrStmt::Select(Box::new(QueryStmt {
    with: None,
    body: SetExpr::Select(Box::new(SelectCore {
      distinct: false,
      item_li,
      from_li,
      where_clause: None,
      group_by_li: Vec::new(),
      having: None,
    })),
    hierarchy: None,
    sibling_order: false,
    order_by_li: Vec::new(),
    limit: None,
    offset: None,
    locking_li: Vec::new(),
  }))
}

fn sequence_call(name: &str, seq: &str) -> IrExpr {
  IrExpr::FuncCall(Box::new(FuncCall {
    name: ObjectName::simple(name),
    arg_li: vec![IrExpr::Text(LocalHipStr::from(String::from(seq)))],
    distinct: false,
    filter: None,
    order_by_li: Vec::new(),
    over: None,
  }))
}

fn item(expr: IrExpr) -> SelectItem {
  SelectItem { expr, alias: None }
}

async fn run_with_state<L: LeafBuilder<ScopedMemKvStore> + 'static>(
  plan: &PlanIr,
  leaf: L,
  state: SequenceCell,
  ctx: &mut ExecContext<OracleDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, anydb_exec::Error> {
  let mut exec = Compiler::<OracleDialect, NoSysView, L, ScopedMemKvStore>::new(
    plan,
    Rc::new(RefCell::new(leaf)),
  )
  .with_sequence_state(state)
  .build_root()?;
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

async fn run<L: LeafBuilder<ScopedMemKvStore> + 'static>(
  plan: &PlanIr,
  leaf: L,
  ctx: &mut ExecContext<OracleDialect, NoSysView, ScopedMemKvStore>,
) -> Result<Vec<DataRow>, anydb_exec::Error> {
  let mut exec = Compiler::<OracleDialect, NoSysView, L, ScopedMemKvStore>::new(
    plan,
    Rc::new(RefCell::new(leaf)),
  )
  .build_root()?;
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

#[test]
fn session_sequence_state_continues_across_statements() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let state: SequenceCell = Rc::new(RefCell::new(SequenceState::<ScopedMemKvStore>::new()));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sequence_state(Rc::clone(&state));

    let next = bind(
      &[],
      &select(vec![item(sequence_call("NEXTVAL", "SEQ"))], Vec::new()),
    );
    assert_eq!(
      run(&next, NoLeaf, &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(1)]]
    );

    // `CURRVAL` in the next statement reads the value handed out before.
    let curr = bind(
      &[],
      &select(vec![item(sequence_call("CURRVAL", "SEQ"))], Vec::new()),
    );
    assert_eq!(
      run(&curr, NoLeaf, &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(1)]]
    );

    // `NEXTVAL` advances monotonically instead of restarting at one.
    assert_eq!(
      run(&next, NoLeaf, &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(2)]]
    );
    Ok(())
  }))
}

#[test]
fn empty_text_column_reads_as_null_under_oracle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let table_li = [table("T", 3, &[("NAME", SqlType::Text)])];
    let stmt = select(
      vec![item(IrExpr::Column {
        qualifier_li: Vec::new(),
        name: Ident::new("NAME"),
      })],
      vec![FromItem::Table {
        name: ObjectName::simple("T"),
        alias: None,
      }],
    );
    let plan = bind(&table_li, &stmt);
    let leaf = RowLeaf(
      vec![SqlType::Text],
      vec![vec![OwnedDatum::Text(LocalHipStr::from(String::from("")))]],
    );
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let out = run(&plan, leaf, &mut ctx).await?;
    assert_eq!(out, vec![vec![OwnedDatum::Null]]);
    Ok(())
  }))
}

#[test]
fn empty_text_literal_parameter_reads_as_null_under_oracle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let mut plan = PlanIr::new();
    let slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::new())))?;
    let expr = plan.push_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: true,
      },
    )?;
    let name_id = plan.push_name("v")?;
    let input = plan.push_node(PlanNode::SingleRow)?;
    let start = plan.mark_project_item();
    plan.push_project_item(ProjectItem { expr, name_id })?;
    let item_li = plan.project_range_tail(start)?;
    let root = plan.push_node(PlanNode::Project { input, item_li })?;
    let plan = plan.with_root(root);
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let out = run(&plan, NoLeaf, &mut ctx).await?;
    assert_eq!(out, vec![vec![OwnedDatum::Null]]);
    Ok(())
  }))
}

#[test]
fn compiler_sequence_state_alone_keeps_nextval_monotonic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let state: SequenceCell = Rc::new(RefCell::new(SequenceState::<ScopedMemKvStore>::new()));
    let plan = bind(
      &[],
      &select(vec![item(sequence_call("NEXTVAL", "SEQ"))], Vec::new()),
    );
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    assert_eq!(
      run_with_state(&plan, NoLeaf, Rc::clone(&state), &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(1)]]
    );
    assert_eq!(
      run_with_state(&plan, NoLeaf, Rc::clone(&state), &mut ctx).await?,
      vec![vec![OwnedDatum::Int8(2)]]
    );
    Ok(())
  }))
}

fn distributed_sequence_state() -> Result<SequenceCell, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let client = cluster.scoped_by_name("anydb")?;
  let store = KvAutoIdStore::new(client);
  let cache = AutoIdCache::new(BoundedAutoIdCache::new(store, AutoIdCfg::default())?);
  Ok(Rc::new(RefCell::new(
    SequenceState::<ScopedMemKvStore>::new().with_auto_id(Rc::new(cache)),
  )))
}

#[test]
fn distributed_sequence_state_advances_from_the_durable_window() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let state = distributed_sequence_state()?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(0)]; 5],
    )));
    let exec = SequenceExec::new(
      input,
      vec![SqlType::Int8, SqlType::Int8],
      vec![SequenceCall {
        kind: SequenceCallKind::NextVal,
        name: String::from("SEQ"),
      }],
    )?
    .with_state(Rc::clone(&state))
    .with_seq_id(SCHEMA_ID.get(), 1);
    let mut exec = PhysExec::Sequence(Box::new(exec));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut value_li = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      value_li.extend(chunk.row_iter().filter_map(|row| match row.get(1) {
        Some(OwnedDatum::Int8(value)) => Some(*value),
        _ => None,
      }));
    }
    assert_eq!(value_li.len(), 5);
    assert!(value_li.windows(2).all(|pair| pair[1] == pair[0] + 1));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn standalone_sequence_meta_cycles_inside_its_bounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(0)]; 4],
    )));
    let exec = SequenceExec::new(
      input,
      vec![SqlType::Int8, SqlType::Int8],
      vec![SequenceCall {
        kind: SequenceCallKind::NextVal,
        name: String::from("SEQ"),
      }],
    )?
    .with_meta(SequenceMeta {
      start: 10,
      increment: 5,
      min_value: 10,
      max_value: 20,
      cycle: true,
    });
    let mut exec = PhysExec::Sequence(Box::new(exec));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut value_li = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      value_li.extend(chunk.row_iter().filter_map(|row| match row.get(1) {
        Some(OwnedDatum::Int8(value)) => Some(*value),
        _ => None,
      }));
    }
    assert_eq!(value_li, vec![10, 15, 20, 10]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn standalone_sequence_rejects_zero_increment() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(0)]],
    )));
    let exec = SequenceExec::new(
      input,
      vec![SqlType::Int8, SqlType::Int8],
      vec![SequenceCall {
        kind: SequenceCallKind::NextVal,
        name: String::from("SEQ"),
      }],
    )?
    .with_meta(SequenceMeta {
      increment: 0,
      ..SequenceMeta::default()
    });
    let mut exec = PhysExec::Sequence(Box::new(exec));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let error = exec.next_chunk(&mut ctx).await.expect_err("zero increment");
    assert!(matches!(error, Error::Invalid(_)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn standalone_sequence_stops_at_i64_max() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(0)]; 3],
    )));
    let exec = SequenceExec::new(
      input,
      vec![SqlType::Int8, SqlType::Int8],
      vec![SequenceCall {
        kind: SequenceCallKind::NextVal,
        name: String::from("SEQ"),
      }],
    )?
    .with_meta(SequenceMeta {
      start: i64::MAX - 1,
      increment: 1,
      min_value: i64::MIN,
      max_value: i64::MAX,
      cycle: false,
    });
    let mut exec = PhysExec::Sequence(Box::new(exec));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let error = exec
      .next_chunk(&mut ctx)
      .await
      .expect_err("exhausted at i64::MAX");
    assert!(matches!(error, Error::SequenceExhausted(_)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn per_occurrence_sequence_metadata_steps_independently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(0)]; 2],
    )));
    let call = |name: &str| SequenceCall {
      kind: SequenceCallKind::NextVal,
      name: String::from(name),
    };
    let exec = SequenceExec::new(
      input,
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      vec![call("A"), call("B")],
    )?
    .with_meta_li(vec![
      SequenceMeta {
        start: 100,
        increment: 10,
        min_value: 0,
        max_value: 1_000,
        cycle: false,
      },
      SequenceMeta {
        start: 5,
        increment: -1,
        min_value: 1,
        max_value: 10,
        cycle: true,
      },
    ]);
    let mut exec = PhysExec::Sequence(Box::new(exec));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      row_li.extend(chunk.row_iter());
    }
    assert_eq!(
      row_li,
      vec![
        vec![
          OwnedDatum::Int8(0),
          OwnedDatum::Int8(100),
          OwnedDatum::Int8(5)
        ],
        vec![
          OwnedDatum::Int8(0),
          OwnedDatum::Int8(110),
          OwnedDatum::Int8(4)
        ],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// Two session states sharing one durable allocator.
fn distributed_state_pair(cluster: &MockKvCluster) -> Result<StatePair, Box<dyn error::Error>> {
  let client = cluster.scoped_by_name("anydb")?;
  let store = KvAutoIdStore::new(client);
  let cache = Rc::new(AutoIdCache::new(BoundedAutoIdCache::new(
    store,
    AutoIdCfg::default(),
  )?));
  let state_a = Rc::new(RefCell::new(
    SequenceState::<ScopedMemKvStore>::new().with_auto_id(Rc::clone(&cache)),
  ));
  let state_b = Rc::new(RefCell::new(
    SequenceState::<ScopedMemKvStore>::new().with_auto_id(Rc::clone(&cache)),
  ));
  Ok((state_a, state_b))
}

async fn distributed_next_value(
  state: &SequenceCell,
  meta: SequenceMeta,
  ctx: &mut ExecContext<OracleDialect, NoSysView, ScopedMemKvStore>,
) -> Result<i64, Error> {
  let input = Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8],
    vec![vec![OwnedDatum::Int8(0)]],
  )));
  let exec = SequenceExec::new(
    input,
    vec![SqlType::Int8, SqlType::Int8],
    vec![SequenceCall {
      kind: SequenceCallKind::NextVal,
      name: String::from("SEQ"),
    }],
  )?
  .with_state(Rc::clone(state))
  .with_meta(meta)
  .with_seq_id(SCHEMA_ID.get(), 1);
  let mut exec = PhysExec::Sequence(Box::new(exec));
  let chunk = exec
    .next_chunk(ctx)
    .await?
    .ok_or(Error::Invalid("sequence produced no row"))?;
  let row = chunk.row_iter().last().ok_or(Error::Invalid("empty row"))?;
  match row.get(1) {
    Some(OwnedDatum::Int8(value)) => Ok(*value),
    _ => Err(Error::Invalid("sequence value is missing")),
  }
}

#[test]
fn distributed_sequences_share_non_default_metadata_across_instances() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (state_a, state_b) = distributed_state_pair(&cluster)?;
    let meta = SequenceMeta {
      start: 10,
      increment: 5,
      min_value: 10,
      max_value: 20,
      cycle: true,
    };
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut value_li = Vec::new();
    for index in 0..4 {
      let state = if index % 2 == 0 { &state_a } else { &state_b };
      value_li.push(distributed_next_value(state, meta, &mut ctx).await?);
    }
    assert_eq!(value_li, vec![10, 15, 20, 10]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn distributed_sequences_stop_at_max_without_cycle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (state_a, state_b) = distributed_state_pair(&cluster)?;
    let meta = SequenceMeta {
      start: i64::MAX - 1,
      increment: 1,
      min_value: i64::MIN,
      max_value: i64::MAX,
      cycle: false,
    };
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    assert_eq!(
      distributed_next_value(&state_a, meta, &mut ctx).await?,
      i64::MAX - 1
    );
    assert_eq!(
      distributed_next_value(&state_b, meta, &mut ctx).await?,
      i64::MAX
    );
    let error = distributed_next_value(&state_a, meta, &mut ctx)
      .await
      .expect_err("distributed sequence is exhausted");
    assert!(matches!(error, Error::SequenceExhausted(_)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn binder_sequence_metadata_reaches_the_executor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (state, _) = distributed_state_pair(&cluster)?;
    let sequence = PlanSequenceMeta {
      pg_oid: NonZeroU32::MIN,
      schema_id: SCHEMA_ID,
      name: LocalHipStr::from("SEQ"),
      start: 10,
      increment: 5,
      min_value: 10,
      max_value: 20,
      cycle: true,
    };
    let plan = bind_with_sequence(
      &[],
      &[sequence],
      &select(vec![item(sequence_call("NEXTVAL", "SEQ"))], Vec::new()),
    );
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut value_li = Vec::new();
    for _ in 0..4 {
      let row_li = run_with_state(&plan, NoLeaf, Rc::clone(&state), &mut ctx).await?;
      value_li.push(match row_li.first().and_then(|row| row.first()) {
        Some(OwnedDatum::Int8(value)) => *value,
        _ => return Err("sequence value is missing".into()),
      });
    }
    assert_eq!(value_li, vec![10, 15, 20, 10]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv6_06_unbound_distributed_sequence_fails_closed_and_same_name_across_schemas_is_isolated()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (state, _) = distributed_state_pair(&cluster)?;
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());

    // Unbound sequence with distributed AutoIdCache fails closed instead of hashing name.
    let unbound_input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![OwnedDatum::Int8(0)]],
    )));
    let mut unbound = PhysExec::Sequence(Box::new(
      SequenceExec::new(
        unbound_input,
        vec![SqlType::Int8, SqlType::Int8],
        vec![SequenceCall {
          kind: SequenceCallKind::NextVal,
          name: String::from("UNBOUND_SEQ"),
        }],
      )?
      .with_state(Rc::clone(&state)),
    ));
    let err = unbound
      .next_chunk(&mut ctx)
      .await
      .expect_err("unbound distributed sequence must fail closed");
    assert!(matches!(err, Error::Invalid(_)));

    // Two distinct catalog sequences (even with identical name) are strictly isolated by (schema_id, seq_id).
    let run_bound = |schema_id: u64, seq_id: u64| {
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8],
        vec![vec![OwnedDatum::Int8(0)]],
      )));
      SequenceExec::new(
        input,
        vec![SqlType::Int8, SqlType::Int8],
        vec![SequenceCall {
          kind: SequenceCallKind::NextVal,
          name: String::from("SHARED_NAME"),
        }],
      )
      .map(|exec| {
        PhysExec::Sequence(Box::new(
          exec
            .with_state(Rc::clone(&state))
            .with_seq_id(schema_id, seq_id),
        ))
      })
    };

    let mut s1 = run_bound(10, 100)?;
    let mut s2 = run_bound(20, 100)?;
    let c1 = s1.next_chunk(&mut ctx).await?.ok_or("missing chunk 1")?;
    let c2 = s2.next_chunk(&mut ctx).await?.ok_or("missing chunk 2")?;
    assert_eq!(
      c1.row_iter().next().and_then(|r| r.get(1).cloned()),
      Some(OwnedDatum::Int8(1))
    );
    assert_eq!(
      c2.row_iter().next().and_then(|r| r.get(1).cloned()),
      Some(OwnedDatum::Int8(1))
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
