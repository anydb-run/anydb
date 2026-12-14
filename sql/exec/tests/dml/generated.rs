// Regression for r4d2b4: a `GENERATED ALWAYS AS (...) STORED` column never
// enters the default evaluation channel. Its expression reads the row being
// written, so a scope-less evaluation cannot resolve a same-row base column;
// the value is derived from the assembled row by the host refresh on every
// write path (`INSERT`, `MERGE` insert arm, `INSERT ... ON CONFLICT`).

/// Host standing in for the dialect engine after the text-collision guard.
///
/// `eval_default` rejects a generated-column call exactly like the engine:
/// the expression has no empty-row scope. The refresh hook derives
/// `gen = base + 1` from the assembled row.
struct GeneratedHost {
  inner: BaseHost,
  /// Calls the default channel received for a generated column.
  generated_default_cnt: Rc<Cell<usize>>,
  /// Generated-column refresh invocations.
  refresh_cnt: Rc<Cell<usize>>,
}

impl DmlHostSpi<MockTiKvClient> for GeneratedHost {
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
    _store: &TableStore,
    _col_id: ColId,
    value: OwnedDatum,
  ) -> ExecResult<OwnedDatum> {
    Ok(value)
  }

  async fn find_partial_unique(
    &self,
    _txn: &mut SqlTxn<MockTiKvClient>,
    _probe: DmlProbe<'_>,
  ) -> ExecResult<Option<(Handle, bool)>> {
    Ok(None)
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    Some(&self.inner.meta)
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
    row: &mut DataRow,
    view: (&TableStore, &[ColId]),
  ) -> ExecResult<()> {
    let (_, projection) = view;
    self.refresh_cnt.set(self.refresh_cnt.get().saturating_add(1));
    let Some(base_slot) = projection.iter().position(|col| *col == ColId::new(2)) else {
      return Ok(());
    };
    let Some(gen_slot) = projection.iter().position(|col| *col == ColId::new(3)) else {
      return Ok(());
    };
    let OwnedDatum::Int8(base) = row.get(base_slot).cloned().unwrap_or(OwnedDatum::Null) else {
      return Ok(());
    };
    if let Some(slot) = row.get_mut(gen_slot) {
      *slot = OwnedDatum::Int8(base.saturating_add(1));
    }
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

  async fn eval_default(
    &mut self,
    _col_id: ColId,
    _expr: &str,
    generated: bool,
  ) -> ExecResult<Option<OwnedDatum>> {
    if generated {
      self
        .generated_default_cnt
        .set(self.generated_default_cnt.get().saturating_add(1));
      return Err(ExecError::Invalid(
        "42703: a generated expression has no empty-row scope",
      ));
    }
    Ok(None)
  }

  fn has_before_insert_trigger(&self) -> bool {
    false
  }

  fn has_partition_key(&self) -> bool {
    false
  }
}

/// Target descriptor: `id` primary key, plain `base` column and the stored
/// generated column `gen = base + 1` whose `default_val` carries the
/// generation expression text.
fn generated_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "base", SqlType::Int8),
    ColumnMeta {
      default_val: Some(OwnedDatum::Text("base + 1".into())),
      attgenerated: GeneratedKind::Stored,
      ..ColumnMeta::new(ColId::new(3), "gen", SqlType::Int8)
    },
  ];
  meta
}

fn generated_host(meta: &TableMeta) -> GeneratedHost {
  GeneratedHost {
    inner: BaseHost::new(meta.clone()),
    generated_default_cnt: Rc::new(Cell::new(0)),
    refresh_cnt: Rc::new(Cell::new(0)),
  }
}

async fn pull_generated(
  exec: &mut PhysExec<MockTiKvClient>,
  host: &mut GeneratedHost,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk_with_host(&mut ctx, host).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

/// Reads the stored row back through a fresh store handle.
async fn generated_row(
  meta: &TableMeta,
  txn: &Rc<Mutex<SqlTxn<MockTiKvClient>>>,
) -> Result<DataRow, Box<dyn error::Error>> {
  let read = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut guard = txn.lock().await;
  let row = read
    .get(
      &mut guard,
      &Handle::Int(1),
      &[ColId::new(1), ColId::new(2), ColId::new(3)],
    )
    .await?
    .ok_or("generated-column row missing")?;
  Ok(row.into_iter().map(|(_, value)| value).collect())
}

#[test]
fn insert_keeps_the_generated_column_off_the_default_channel() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let meta = generated_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), int(10)]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, Rc::clone(&txn), input, insert_cfg(vec![SqlType::Int8]))?
        .with_returning(ReturningSpec {
          item_li: vec![ScalarExpr::Col(2)],
          old_new: false,
          returning_into_li: Vec::new(),
          sys_col_li: Vec::new(),
        }),
    ));
    let mut host = generated_host(&meta);
    let row_li = pull_generated(&mut exec, &mut host).await?;
    assert_eq!(row_li, vec![vec![int(11)]], "RETURNING reports gen = base + 1");
    let row = generated_row(&meta, &txn).await?;
    assert_eq!(row, vec![int(1), int(10), int(11)]);
    assert_eq!(
      host.generated_default_cnt.get(),
      0,
      "the generated column must never reach the default channel"
    );
    assert!(host.refresh_cnt.get() > 0, "the row refresh derived gen");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_insert_keeps_the_generated_column_off_the_default_channel() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let meta = generated_meta();
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      Vec::new(),
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), int(10)]],
    )));
    let when = vec![MergeWhen {
      matched: MergeMatch::NotMatchedByTarget,
      condition: None,
      using_filter: None,
      check: None,
      delete_where: None,
      action: MergeActionSpec::Insert {
        col_li: vec![0, 1],
        // Source columns start after the three-column target projection.
        value_li: vec![ScalarExpr::Col(3), ScalarExpr::Col(4)],
      },
    }];
    let cfg = MergeCfg {
      target_projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&txn),
        target,
        source,
        Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(3)),
        cfg,
      )
      .with_when_li(when),
    ));
    let mut host = generated_host(&meta);
    pull_generated(&mut exec, &mut host).await?;
    let row = generated_row(&meta, &txn).await?;
    assert_eq!(row, vec![int(1), int(10), int(11)]);
    assert_eq!(
      host.generated_default_cnt.get(),
      0,
      "the generated column must never reach the default channel"
    );
    assert!(host.refresh_cnt.get() > 0, "the row refresh derived gen");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_keeps_the_generated_column_off_the_default_channel() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let meta = generated_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), int(1)),
        (ColId::new(2), int(5)),
        (ColId::new(3), int(6)),
      ],
    )?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8],
      vec![vec![int(1), int(10)]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, Rc::clone(&txn), input, insert_cfg(Vec::new()))?.with_conflict(
        ConflictSpec {
          action: ConflictActionSpec::Update {
            // `base = excluded.base`: the proposed row occupies slots 3..6 of
            // the `existing || proposed` combined row.
            set_li: vec![(1, ScalarExpr::Col(4))],
            where_clause: None,
          },
          using_filter: None,
          check: None,
          skip_unchanged_update: false,
          allow_repeat_update: false,
        },
      ),
    ));
    let mut host = generated_host(&meta);
    pull_generated(&mut exec, &mut host).await?;
    let row = generated_row(&meta, &txn).await?;
    assert_eq!(row, vec![int(1), int(10), int(11)]);
    assert_eq!(
      host.generated_default_cnt.get(),
      0,
      "the generated column must never reach the default channel"
    );
    assert!(host.refresh_cnt.get() > 0, "the row refresh derived gen");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
