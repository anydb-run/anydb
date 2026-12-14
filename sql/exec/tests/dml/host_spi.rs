/// Host that records the lifecycle hooks the executor invokes.
struct RecordHost {
  inner: BaseHost,
  log: Rc<RefCell<Vec<&'static str>>>,
  before_trigger: bool,
  partition_key: bool,
  /// Values handed out by `eval_default`, standing in for a sequence.
  default_seq: Rc<Cell<u64>>,
}

impl RecordHost {
  fn push(&self, event: &'static str) {
    self.log.borrow_mut().push(event);
  }
}

impl DmlHostSpi<MockTiKvClient> for RecordHost {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    self.inner.validate_row(projection, row)
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> ExecResult<Handle> {
    self.inner.resolve_handle(store, projection, row, pk_col_li)
  }

  fn coerce_value(
    &self,
    store: &TableStore,
    col_id: ColId,
    value: OwnedDatum,
  ) -> ExecResult<OwnedDatum> {
    self.inner.coerce_value(store, col_id, value)
  }

  fn find_partial_unique(
    &self,
    txn: &mut SqlTxn<MockTiKvClient>,
    probe: DmlProbe<'_>,
  ) -> impl Future<Output = ExecResult<Option<(Handle, bool)>>> {
    self.inner.find_partial_unique(txn, probe)
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    self.inner.target_meta()
  }

  fn has_before_insert_trigger(&self) -> bool {
    self.before_trigger
  }

  fn has_partition_key(&self) -> bool {
    self.partition_key
  }

  fn eval_default(
    &mut self,
    _col_id: ColId,
    expr: &str,
    _generated: bool,
  ) -> impl Future<Output = ExecResult<Option<OwnedDatum>>> {
    let is_nextval = expr.to_ascii_lowercase().contains("nextval");
    let seq = Rc::clone(&self.default_seq);
    async move {
      if !is_nextval {
        return Ok(None);
      }
      let value = seq.get().saturating_add(1);
      seq.set(value);
      Ok(Some(OwnedDatum::Int8(
        i64::try_from(value).unwrap_or(i64::MAX),
      )))
    }
  }

  fn before_stmt(&mut self, _event: DmlEvent) -> impl Future<Output = ExecResult<()>> {
    self.push("before_stmt");
    async { Ok(()) }
  }

  fn before_row(
    &mut self,
    _event: DmlEvent,
    _row: &mut DataRow,
    _old_row: Option<&[OwnedDatum]>,
    _view: (&TableStore, &[ColId]),
  ) -> impl Future<Output = ExecResult<BeforeOutcome>> {
    self.push("before_row");
    async { Ok(BeforeOutcome::Keep) }
  }

  fn compute_generated_col_li(
    &mut self,
    _event: DmlEvent,
    _row: &mut DataRow,
    _view: (&TableStore, &[ColId]),
  ) -> impl Future<Output = ExecResult<()>> {
    self.push("generated");
    async { Ok(()) }
  }

  fn validate_check_constraint_li(
    &mut self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> impl Future<Output = ExecResult<bool>> {
    self.push("check");
    async { Ok(true) }
  }

  fn validate_fk(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> impl Future<Output = ExecResult<()>> {
    self.push("fk");
    async { Ok(()) }
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<Option<PartitionTarget>> {
    self.push("route");
    Ok(None)
  }

  fn maintain_custom_index(
    &mut self,
    _event: DmlEvent,
    _handle: IndexHandle<'_>,
    _store: &TableStore,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
  ) -> impl Future<Output = ExecResult<()>> {
    self.push("index");
    async { Ok(()) }
  }

  async fn capture_transition_row(
    &mut self,
    event: DmlEvent,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    self
      .inner
      .capture_transition_row(event, old_row, new_row, view)
      .await
  }

  fn after_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> impl Future<Output = ExecResult<()>> {
    self.push("after_row");
    async { Ok(()) }
  }

  fn after_stmt(&mut self, _event: DmlEvent) -> impl Future<Output = ExecResult<()>> {
    self.push("after_stmt");
    async { Ok(()) }
  }
}

/// An insert routes before probing, so the arbiter sees the final partition.
const INSERT_HOST_ORDER: &[&str] = &[
  "before_stmt",
  "before_row",
  "generated",
  "route",
  "check",
  "fk",
  "index",
  "after_row",
  "after_stmt",
];

/// `UPDATE`/`DELETE` locate the physical leaf before locking and route the
/// rewritten row again before writing.
const ROUTED_HOST_ORDER: &[&str] = &[
  "before_stmt",
  "route",
  "before_row",
  "generated",
  "check",
  "route",
  "fk",
  "index",
  "after_row",
  "after_stmt",
];

#[test]
fn insert_runs_the_host_lifecycle_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = InsertExec::new(store, Rc::clone(&txn), input, insert_cfg(Vec::new()))?;
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = RecordHost {
      inner: BaseHost::new(host_store.meta().clone()),
      log: Rc::clone(&log),
      before_trigger: false,
      partition_key: false,
      default_seq: Rc::new(Cell::new(0)),
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(log.borrow().as_slice(), INSERT_HOST_ORDER);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn seed(
  cluster: &MockCluster,
  txn: &Rc<Mutex<SqlTxn<MockTiKvClient>>>,
  store: &TableStore,
) -> TestResult {
  let input = Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8, SqlType::Text],
    vec![vec![int(1), text("a")]],
  )));
  let exec = InsertExec::new(
    TableStore::new(table_meta(), ColId::new(1))?,
    Rc::clone(txn),
    input,
    insert_cfg(Vec::new()),
  )?;
  let mut exec = PhysExec::Insert(Box::new(exec));
  let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
  pull(&mut exec, &mut ctx).await?;
  let _ = (cluster, store);
  Ok(())
}

#[test]
fn update_runs_the_host_lifecycle_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &txn, &seed_store).await?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec = UpdateExec::new(store, Rc::clone(&txn), input, cfg)?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = RecordHost {
      inner: BaseHost::new(host_store.meta().clone()),
      log: Rc::clone(&log),
      before_trigger: false,
      partition_key: false,
      default_seq: Rc::new(Cell::new(0)),
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(log.borrow().as_slice(), ROUTED_HOST_ORDER);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_runs_the_host_lifecycle_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &txn, &seed_store).await?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec = DeleteExec::new(store, Rc::clone(&txn), input, cfg);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = RecordHost {
      inner: BaseHost::new(host_store.meta().clone()),
      log: Rc::clone(&log),
      before_trigger: false,
      partition_key: false,
      default_seq: Rc::new(Cell::new(0)),
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(log.borrow().as_slice(), ROUTED_HOST_ORDER);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_runs_the_host_lifecycle_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let seed_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &txn, &seed_store).await?;
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("b")]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3));
    let cfg = MergeCfg {
      target_projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec =
      MergeExec::new(store, Rc::clone(&txn), target, source, on, cfg).with_when_li(vec![
        MergeWhen {
          matched: MergeMatch::Matched,
          condition: None,
          using_filter: None,
          check: None,
          delete_where: None,
          action: MergeActionSpec::Update {
            set_li: vec![(1, ScalarExpr::Col(4))],
          },
        },
      ]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = RecordHost {
      inner: BaseHost::new(host_store.meta().clone()),
      log: Rc::clone(&log),
      before_trigger: false,
      partition_key: false,
      default_seq: Rc::new(Cell::new(0)),
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    // `MERGE` resolves the physical source leaf before locking, then routes
    // the rewritten target row again, matching `UPDATE` / `DELETE`.
    assert_eq!(log.borrow().as_slice(), ROUTED_HOST_ORDER);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn wrapper_host_overrides_block_deferred_autoid() -> TestResult {
  let cluster = MockCluster::new();
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  let auto = deferred_auto_id(
    auto_id_cache(&cluster)?,
    AutoIdKey::column(1, 2, 0, 3),
    AutoIdKind::Int8,
    2,
    true,
  );
  let projection = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
  let arbiter = [ColId::new(1)];
  let free = ConflictSpec {
    action: ConflictActionSpec::Update {
      set_li: vec![(1, ScalarExpr::Const(text("x")))],
      where_clause: None,
    },
    using_filter: None,
    check: None,
    skip_unchanged_update: false,
    allow_repeat_update: false,
  };
  let mut host = RecordHost {
    inner: BaseHost::new(store.meta().clone()),
    log: Rc::new(RefCell::new(Vec::new())),
    before_trigger: false,
    partition_key: false,
    default_seq: Rc::new(Cell::new(0)),
  };
  assert!(
    host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "the default delegation must allow a safe deferral"
  );
  host.before_trigger = true;
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "an outer BEFORE INSERT trigger must block the inner host's deferral"
  );
  host.before_trigger = false;
  host.partition_key = true;
  assert!(
    !host.defer_auto_id(
      &auto,
      Some(&free),
      Some(&arbiter),
      &projection,
      &[ColId::new(1)]
    ),
    "an outer partition key must block the inner host's deferral"
  );
  Ok(())
}

/// Host that routes every row into one read-only partition.
struct ReadOnlyRouteHost {
  inner: BaseHost,
  log: Rc<RefCell<Vec<&'static str>>>,
  target: TableMeta,
}

impl DmlHostSpi<MockTiKvClient> for ReadOnlyRouteHost {
  delegate_base!(inner);
  delegate_simple!(inner);
  delegate_row_hooks!(inner);

  fn route_partition(
    &self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<Option<PartitionTarget>> {
    self.log.borrow_mut().push("route");
    let store = TableStore::new(self.target.clone(), ColId::new(1))?;
    let projection = store.full_projection();
    Ok(Some(PartitionTarget {
      store,
      projection,
      fence: SchemaFence::from_meta(&self.target),
    }))
  }

  fn maintain_custom_index(
    &mut self,
    _event: DmlEvent,
    _handle: IndexHandle<'_>,
    _store: &TableStore,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
  ) -> impl Future<Output = ExecResult<()>> {
    self.log.borrow_mut().push("index");
    async { Ok(()) }
  }
}

#[test]
fn rejected_storage_write_does_not_maintain_custom_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut target = table_meta();
    target.tier_policy.write_policy = TierWritePolicy::ReadOnly;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = InsertExec::new(store, Rc::clone(&txn), input, insert_cfg(Vec::new()))?;
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = ReadOnlyRouteHost {
      inner: BaseHost::new(host_store.meta().clone()),
      log: Rc::clone(&log),
      target,
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    assert!(
      exec
        .next_chunk_with_host(&mut ctx, &mut host)
        .await
        .is_err()
    );
    assert!(
      !log.borrow().contains(&"index"),
      "a rejected storage write must not touch the custom index"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_partition_update_deletes_the_old_row_and_inserts_the_new_one() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &txn, &source_store).await?;
    let mut target_meta = table_meta();
    target_meta.phys_table_id = 2048;
    let target_store = TableStore::new(target_meta.clone(), ColId::new(1))?;
    let full = source_store.full_projection();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: full.clone(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = ReadOnlyRouteHost {
      inner: BaseHost::new(host_store.meta().clone()),
      log: Rc::new(RefCell::new(Vec::new())),
      target: target_meta,
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let mut guard = txn.lock().await;
    assert!(
      source_store
        .get(&mut guard, &Handle::Int(1), &full)
        .await?
        .is_none(),
      "the old partition must lose the row"
    );
    let moved = target_store
      .get_projected_row(&mut guard, &Handle::Int(1), &full)
      .await?
      .ok_or("the new partition must receive the row")?;
    assert_eq!(moved[1], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn failed_delete_does_not_maintain_custom_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &txn, &source_store).await?;
    let mut target = table_meta();
    target.phys_table_id = 2048;
    target.tier_policy.write_policy = TierWritePolicy::ReadOnly;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: source_store.full_projection(),
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = DeleteExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    );
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let log = Rc::new(RefCell::new(Vec::new()));
    let mut host = ReadOnlyRouteHost {
      inner: BaseHost::new(host_store.meta().clone()),
      log: Rc::clone(&log),
      target,
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    assert!(
      exec
        .next_chunk_with_host(&mut ctx, &mut host)
        .await
        .is_err()
    );
    assert!(
      !log.borrow().contains(&"index"),
      "a failed delete must not touch the custom index"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cross_partition_update_checks_the_target_secondary_unique_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let source_store = TableStore::new(table_meta(), ColId::new(1))?;
    seed(&cluster, &txn, &source_store).await?;
    let mut target_meta = meta_with_unique();
    target_meta.phys_table_id = 2048;
    let target_store = TableStore::new(target_meta.clone(), ColId::new(1))?;
    {
      let mut guard = txn.lock().await;
      target_store.insert(
        &mut guard,
        &Handle::Int(2),
        &[
          (ColId::new(1), int(2)),
          (ColId::new(2), text("b")),
          (ColId::new(3), int(0)),
        ],
      )?;
    }
    let full = source_store.full_projection();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: full,
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]);
    let host_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = ReadOnlyRouteHost {
      inner: BaseHost::new(host_store.meta().clone()),
      log: Rc::new(RefCell::new(Vec::new())),
      target: target_meta,
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let error = exec
      .next_chunk_with_host(&mut ctx, &mut host)
      .await
      .expect_err("the destination partition already owns the secondary key");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
