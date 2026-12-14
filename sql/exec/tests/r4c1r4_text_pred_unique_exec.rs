//! MERGE and COPY wiring of the text-predicate unique funnel (r4c1r4).
//!
//! Since `f647e2a3` the DDL layer rejects text-form index predicates with
//! `0A000`, so a text-form partial unique index can only arise from legacy
//! catalogs loaded from old snapshots; this funnel wiring is therefore
//! defense-in-depth rather than a live-path fix.
//!
//! The compiled storage probe cannot see a unique index whose predicate is
//! stored as SQL text, so `MERGE` and `COPY FROM` must consult the
//! [`DmlHostSpi::find_partial_unique`] funnel exactly like `INSERT` and
//! `UPDATE` do. The host below answers the funnel directly: when armed it
//! reports one conflicting row, when disarmed it reports a clean scan. Each
//! scenario pins one acceptance item — a violating `MERGE` insert, a violating
//! in-place `MERGE` update and a violating `COPY` row raise `23505`, while a
//! compliant row still lands in the store through the same funnel.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  BeforeOutcome, CopyCfg, CopyFormat, CopyFromExec, DataRow, DmlEvent, DmlHostSpi, Error,
  ExecContext, Handle, IndexHandle, MergeActionSpec, MergeCfg, MergeExec, MergeWhen,
  PartitionTarget, PhysExec, Predicate, Result as ExecResult, ScalarExpr, ValuesExec,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_sql_ir::MergeMatch;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};

type TestResult = Result<(), Box<dyn error::Error>>;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

/// Host that stands in for the dialect-side text-predicate unique scan.
///
/// `armed` simulates a stored row conflicting through a text-form predicate;
/// `probe_cnt` counts every funnel call so the compliant scenarios prove the
/// `MERGE`/`COPY` paths really consult the funnel.
struct ProbeHost {
  meta: TableMeta,
  armed: Cell<bool>,
  probe_cnt: Cell<usize>,
}

impl ProbeHost {
  fn new(meta: TableMeta) -> Self {
    Self {
      meta,
      armed: Cell::new(false),
      probe_cnt: Cell::new(0),
    }
  }
}

impl DmlHostSpi<MockTiKvClient> for ProbeHost {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    for (col, value) in projection.iter().zip(row) {
      let Some(column) = self.meta.column(*col) else {
        continue;
      };
      if !column.dropped && column.not_null && value.is_null() {
        return Err(Error::Invalid(
          "null value in column violates not-null constraint",
        ));
      }
    }
    Ok(())
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> ExecResult<Handle> {
    let mut val_li = Vec::with_capacity(pk_col_li.len());
    for col in pk_col_li {
      let slot = projection
        .iter()
        .position(|item| item == col)
        .ok_or(Error::Invalid("primary key column is not projected"))?;
      val_li.push(
        row
          .get(slot)
          .ok_or(Error::Invalid("primary key column is missing"))?,
      );
    }
    anydb_exec::encode_pk_handle_for_col_li(store.meta(), pk_col_li, &val_li)
      .ok_or(Error::Invalid("unsupported primary key type"))
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    Some(&self.meta)
  }

  fn coerce_value(
    &self,
    _store: &TableStore,
    _col_id: ColId,
    value: OwnedDatum,
  ) -> ExecResult<OwnedDatum> {
    Ok(value)
  }

  async fn find_partial_unique(
    &self,
    _txn: &mut SqlTxn<MockTiKvClient>,
    _probe: (
      &TableStore,
      &[ColId],
      &[OwnedDatum],
      Option<&Handle>,
      Option<&[ColId]>,
      &[anydb_base::IndexId],
    ),
  ) -> ExecResult<Option<(Handle, bool)>> {
    self.probe_cnt.set(self.probe_cnt.get() + 1);
    if self.armed.get() {
      Ok(Some((Handle::Int(999), true)))
    } else {
      Ok(None)
    }
  }

  async fn eval_default(
    &mut self,
    _col_id: ColId,
    _expr: &str,
    _generated: bool,
  ) -> ExecResult<Option<OwnedDatum>> {
    Ok(None)
  }

  async fn before_stmt(&mut self, _event: DmlEvent) -> ExecResult<()> {
    Ok(())
  }

  async fn before_row(
    &mut self,
    _event: DmlEvent,
    _row: &mut DataRow,
    _old_row: Option<&[OwnedDatum]>,
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<BeforeOutcome> {
    Ok(BeforeOutcome::Keep)
  }

  async fn compute_generated_col_li(
    &mut self,
    _event: DmlEvent,
    _row: &mut DataRow,
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    Ok(())
  }

  async fn validate_check_constraint_li(
    &mut self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<bool> {
    Ok(true)
  }

  async fn validate_fk(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    Ok(())
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<Option<PartitionTarget>> {
    Ok(None)
  }

  async fn maintain_custom_index(
    &mut self,
    _event: DmlEvent,
    _handle: IndexHandle<'_>,
    _store: &TableStore,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
  ) -> ExecResult<()> {
    Ok(())
  }

  async fn capture_transition_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    Ok(())
  }

  async fn after_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    Ok(())
  }

  async fn after_stmt(&mut self, _event: DmlEvent) -> ExecResult<()> {
    Ok(())
  }

  fn has_before_insert_trigger(&self) -> bool {
    false
  }

  fn has_partition_key(&self) -> bool {
    false
  }
}

fn meta() -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "tag", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "v", SqlType::Int8),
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

/// The target projection is the table's full projection, matching the
/// production caller that hands `MERGE` its whole row.
fn merge_cfg() -> MergeCfg {
  MergeCfg {
    target_projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
    pk_col_li: vec![ColId::new(1)],
    where_pred: None,
    out_ty: Vec::new(),
  }
}

async fn begin(
  cluster: &MockCluster,
) -> Result<Rc<Mutex<SqlTxn<MockTiKvClient>>>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(Rc::new(Mutex::new(
    SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      SqlTxnCfg::new(),
    )
    .await?,
  )))
}

async fn seed_row(
  store: &TableStore,
  txn: &mut SqlTxn<MockTiKvClient>,
  id: i64,
  tag: &str,
  v: i64,
) -> Result<(), Box<dyn error::Error>> {
  let pair_li = vec![
    (ColId::new(1), int(id)),
    (ColId::new(2), text(tag)),
    (ColId::new(3), int(v)),
  ];
  store.insert(txn, &Handle::Int(id), &pair_li)?;
  Ok(())
}

async fn stored_row(
  store: &TableStore,
  txn: &mut SqlTxn<MockTiKvClient>,
  id: i64,
) -> Result<Vec<OwnedDatum>, Box<dyn error::Error>> {
  let row = store
    .get(
      txn,
      &Handle::Int(id),
      &[ColId::new(1), ColId::new(2), ColId::new(3)],
    )
    .await?
    .ok_or("row is missing from the store")?;
  Ok(row.iter().map(|(_, value)| value.clone()).collect())
}

fn source_exec(width: usize, rows: Vec<Vec<OwnedDatum>>) -> Box<PhysExec<MockTiKvClient>> {
  Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Unknown; width],
    rows,
  )))
}

#[test]
fn copy_from_reports_text_predicate_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = begin(&cluster).await?;
    let meta = meta();
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      col_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
    };
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut exec = CopyFromExec::new(exec_store, Rc::clone(&txn), cfg, CopyFormat::Text);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let mut host = ProbeHost::new(meta);
    host.armed.set(true);
    let err = exec
      .run(b"1\tdupe\t5\n", &mut ctx, &mut host)
      .await
      .expect_err("a text-predicate unique hit must raise 23505");
    assert_eq!(err.sqlstate(), "23505");
    assert_eq!(host.probe_cnt.get(), 1, "one funnel call per copied row");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copy_from_stores_compliant_row_through_the_text_predicate_funnel() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = begin(&cluster).await?;
    let meta = meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      col_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
    };
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut exec = CopyFromExec::new(exec_store, Rc::clone(&txn), cfg, CopyFormat::Text);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let mut host = ProbeHost::new(meta);
    let report = exec.run(b"1\tfresh\t5\n", &mut ctx, &mut host).await?;
    assert_eq!(report.row_cnt, 1);
    assert_eq!(host.probe_cnt.get(), 1, "the funnel still runs when clean");
    let mut guard = txn.lock().await;
    let row = stored_row(&store, &mut guard, 1).await?;
    assert_eq!(row, vec![int(1), text("fresh"), int(5)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn merge_when_insert() -> Vec<MergeWhen> {
  vec![MergeWhen {
    matched: MergeMatch::NotMatchedByTarget,
    condition: None,
    using_filter: None,
    check: None,
    delete_where: None,
    action: MergeActionSpec::Insert {
      col_li: vec![0, 1, 2],
      // Insert values were bound against `target ++ source`, so the source
      // columns start after the three target columns.
      value_li: vec![ScalarExpr::Col(3), ScalarExpr::Col(4), ScalarExpr::Col(5)],
    },
  }]
}

fn merge_when_update_tag() -> Vec<MergeWhen> {
  vec![MergeWhen {
    matched: MergeMatch::Matched,
    condition: None,
    using_filter: None,
    check: None,
    delete_where: None,
    action: MergeActionSpec::Update {
      set_li: vec![(1, ScalarExpr::Col(4))],
    },
  }]
}

#[test]
fn merge_insert_reports_text_predicate_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = begin(&cluster).await?;
    let meta = meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let target = source_exec(3, Vec::new());
    let source = source_exec(3, vec![vec![int(1), text("dupe"), int(5)]]);
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3));
    let exec = MergeExec::new(store, Rc::clone(&txn), target, source, on, merge_cfg())
      .with_when_li(merge_when_insert());
    let mut exec = PhysExec::Merge(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let mut host = ProbeHost::new(meta);
    host.armed.set(true);
    let err = exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await
      .expect_err("a text-predicate unique hit on the insert arm must raise 23505");
    assert_eq!(err.sqlstate(), "23505");
    assert_eq!(host.probe_cnt.get(), 1, "one funnel call per merged row");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_insert_stores_compliant_row_through_the_text_predicate_funnel() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = begin(&cluster).await?;
    let meta = meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let target = source_exec(3, Vec::new());
    let source = source_exec(3, vec![vec![int(1), text("fresh"), int(5)]]);
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3));
    let exec = MergeExec::new(store, Rc::clone(&txn), target, source, on, merge_cfg())
      .with_when_li(merge_when_insert());
    let mut exec = PhysExec::Merge(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let mut host = ProbeHost::new(meta.clone());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(host.probe_cnt.get(), 1, "the funnel still runs when clean");
    let read_store = TableStore::new(meta, ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = stored_row(&read_store, &mut guard, 1).await?;
    assert_eq!(row, vec![int(1), text("fresh"), int(5)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_update_reports_text_predicate_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = begin(&cluster).await?;
    let meta = meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    {
      let mut guard = txn.lock().await;
      seed_row(&store, &mut guard, 1, "alpha", 0).await?;
    }
    let target = source_exec(3, vec![vec![int(1), text("alpha"), int(0)]]);
    let source = source_exec(3, vec![vec![int(1), text("dupe"), int(0)]]);
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3));
    let exec = MergeExec::new(store, Rc::clone(&txn), target, source, on, merge_cfg())
      .with_when_li(merge_when_update_tag());
    let mut exec = PhysExec::Merge(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let mut host = ProbeHost::new(meta);
    host.armed.set(true);
    let err = exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await
      .expect_err("a text-predicate unique hit on the update arm must raise 23505");
    assert_eq!(err.sqlstate(), "23505");
    assert_eq!(host.probe_cnt.get(), 1, "one funnel call per merged row");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_update_rewrites_row_through_the_text_predicate_funnel() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = begin(&cluster).await?;
    let meta = meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    {
      let mut guard = txn.lock().await;
      seed_row(&store, &mut guard, 1, "alpha", 0).await?;
    }
    let target = source_exec(3, vec![vec![int(1), text("alpha"), int(0)]]);
    let source = source_exec(3, vec![vec![int(1), text("renamed"), int(0)]]);
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3));
    let exec = MergeExec::new(store, Rc::clone(&txn), target, source, on, merge_cfg())
      .with_when_li(merge_when_update_tag());
    let mut exec = PhysExec::Merge(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let mut host = ProbeHost::new(meta.clone());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(host.probe_cnt.get(), 1, "the funnel still runs when clean");
    let read_store = TableStore::new(meta, ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = stored_row(&read_store, &mut guard, 1).await?;
    assert_eq!(row, vec![int(1), text("renamed"), int(0)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
