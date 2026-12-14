/// Host that logs every write-side hook and routes into one child partition.
struct ReviewRouteHost {
  inner: BaseHost,
  target: TableMeta,
  handle_col: ColId,
  after_cnt: Rc<Cell<u32>>,
  transition_cnt: Rc<Cell<u32>>,
  index_cnt: Rc<Cell<u32>>,
}

impl DmlHostSpi<MockTiKvClient> for ReviewRouteHost {
  delegate_simple!(inner);
  delegate_before_row!(inner);
  delegate_validate_fk!(inner);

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

  fn target_meta(&self) -> Option<&TableMeta> {
    self.inner.target_meta()
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<Option<PartitionTarget>> {
    let store = TableStore::new(self.target.clone(), self.handle_col)?;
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
    let cnt = Rc::clone(&self.index_cnt);
    async move {
      cnt.set(cnt.get().saturating_add(1));
      Ok(())
    }
  }

  fn capture_transition_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
) -> impl Future<Output = ExecResult<()>> {
    let cnt = Rc::clone(&self.transition_cnt);
    async move {
      cnt.set(cnt.get().saturating_add(1));
      Ok(())
    }
  }

  fn after_row(
    &mut self,
    _event: DmlEvent,
    _old_row: Option<&[OwnedDatum]>,
    _new_row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
) -> impl Future<Output = ExecResult<()>> {
    let cnt = Rc::clone(&self.after_cnt);
    async move {
      cnt.set(cnt.get().saturating_add(1));
      Ok(())
    }
  }
}

#[test]
fn cross_partition_update_skips_a_row_deleted_after_the_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    // The scan saw a row that a concurrent transaction has already removed
    // from every physical leaf.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: vec![SqlType::Int8],
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))])
    .with_returning(ReturningSpec {
      item_li: vec![ScalarExpr::Col(0)],
      old_new: false,
      returning_into_li: Vec::new(),
      sys_col_li: Vec::new(),
    });
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let after_cnt = Rc::new(Cell::new(0));
    let transition_cnt = Rc::new(Cell::new(0));
    let index_cnt = Rc::new(Cell::new(0));
    let mut host = ReviewRouteHost {
      inner: BaseHost::new(parent_store.meta().clone()),
      target: child_table_meta(),
      handle_col: ColId::new(11),
      after_cnt: Rc::clone(&after_cnt),
      transition_cnt: Rc::clone(&transition_cnt),
      index_cnt: Rc::clone(&index_cnt),
    };
    let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let out = exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert!(out.is_none(), "a vanished row returns no `RETURNING` row");
    assert_eq!(exec.affected_cnt(), 0);
    assert_eq!(
      (after_cnt.get(), transition_cnt.get(), index_cnt.get()),
      (0, 0, 0),
      "no write hook may observe a row that was already deleted"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn insert_on_duplicate_key_updates_a_row_inserted_by_the_statement() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(
        store,
        Rc::clone(&txn),
        input,
        insert_cfg(vec![SqlType::Text]),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Update {
          set_li: vec![(1, ScalarExpr::Col(4))],
          where_clause: None,
        },
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: true,
      })
      .with_returning(ReturningSpec {
        item_li: vec![ScalarExpr::Col(1)],
        old_new: false,
        returning_into_li: Vec::new(),
        sys_col_li: Vec::new(),
      }),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![vec![text("a")], vec![text("b")]]);
    let read = TableStore::new(table_meta(), ColId::new(1))?;
    let mut guard = txn.lock().await;
    let row = read
      .get_projected_row(&mut guard, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("the repeated conflict must keep the row")?;
    assert_eq!(row[0], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn locked_do_select_rejects_a_row_inserted_by_the_statement() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, txn, input, insert_cfg(Vec::new()))?.with_conflict(ConflictSpec {
        action: ConflictActionSpec::Select {
          lock: Some(LockStrength::Share),
          where_clause: None,
        },
        using_filter: None,
        check: None,
        skip_unchanged_update: false,
        allow_repeat_update: false,
      }),
    ));
    let error = pull(&mut exec, &mut ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(
        TimeoutBudget::empty(),
      ))
      .await
      .expect_err("a locked DO SELECT on an own-inserted row affects it twice");
    assert_eq!(error.sqlstate(), "21000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn reordered_child_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.phys_table_id = 2048;
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(12), "name", SqlType::Text),
    ColumnMeta::new(ColId::new(11), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(13), "seq", SqlType::Int8),
  ];
  let mut index = IndexMeta::new(
    IndexId::new(1),
    "uq_name",
    FIRST_USER_OID + 1,
    vec![ColId::new(12)],
  );
  index.unique = true;
  meta.index_li = vec![index];
  meta
}

/// Old and new row handed to one custom-index maintenance call.
type HookRow = (Option<DataRow>, DataRow);

/// Host whose child projection is parent-ordered but whose stored columns are
/// reordered and renamed.
struct ReorderedRouteHost {
  inner: BaseHost,
  target: TableMeta,
  projection: Vec<ColId>,
  /// Old and new row handed to each custom-index maintenance call.
  hook_li: Rc<RefCell<Vec<HookRow>>>,
}

impl DmlHostSpi<MockTiKvClient> for ReorderedRouteHost {
  delegate_simple!(inner);
  delegate_row_hooks!(inner);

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

  fn target_meta(&self) -> Option<&TableMeta> {
    self.inner.target_meta()
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<Option<PartitionTarget>> {
    let store = TableStore::new(self.target.clone(), ColId::new(11))?;
    Ok(Some(PartitionTarget {
      store,
      projection: self.projection.clone(),
      fence: SchemaFence::from_meta(&self.target),
    }))
  }

  fn maintain_custom_index(
    &mut self,
    _event: DmlEvent,
    _handle: IndexHandle<'_>,
    _store: &TableStore,
    old_row: Option<&[OwnedDatum]>,
    new_row: &[OwnedDatum],
  ) -> impl Future<Output = ExecResult<()>> {
    let entry = (old_row.map(|row| row.to_vec()), new_row.to_vec());
    let hook_li = Rc::clone(&self.hook_li);
    async move {
      hook_li.borrow_mut().push(entry);
      Ok(())
    }
  }}

#[test]
fn insert_on_conflict_probes_a_reordered_child_partition() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let child_meta = reordered_child_meta();
    let child_store = TableStore::new(child_meta.clone(), ColId::new(11))?;
    child_store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(12), text("x")),
        (ColId::new(11), int(1)),
        (ColId::new(13), int(0)),
      ],
    )?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(2), text("x")]],
    )));
    let mut exec = InsertExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      insert_cfg(vec![SqlType::Text]),
    )?
    .with_conflict_target(vec![ColId::new(2)])
    .with_conflict(ConflictSpec {
      action: ConflictActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Const(text("y")))],
        where_clause: None,
      },
      using_filter: None,
      check: None,
      skip_unchanged_update: false,
      allow_repeat_update: false,
    })
    .with_returning(ReturningSpec {
      item_li: vec![ScalarExpr::Col(1)],
      old_new: false,
      returning_into_li: Vec::new(),
      sys_col_li: Vec::new(),
    });
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let hook_li = Rc::new(RefCell::new(Vec::new()));
    let mut host = ReorderedRouteHost {
      inner: BaseHost::new(parent_store.meta().clone()),
      target: child_meta,
      projection: vec![ColId::new(11), ColId::new(12), ColId::new(13)],
      hook_li: Rc::clone(&hook_li),
    };
    let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let chunk = exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let row_li = chunk.map(|chunk| chunk.row_iter().collect::<Vec<_>>()).unwrap_or_default();
    assert_eq!(row_li, vec![vec![text("y")]]);
    // Index maintenance must observe both rows in the child's full order.
    {
      let hook_li = hook_li.borrow();
      let (old_row, new_row) = hook_li.first().ok_or("missing index maintenance")?;
      let old_row = old_row.as_ref().ok_or("missing old row")?;
      assert_eq!(old_row.as_slice(), [text("x"), int(1), int(0)]);
      assert_eq!(new_row.as_slice(), [text("y"), int(1), int(0)]);
    }
    let mut guard = txn.lock().await;
    let row = child_store
      .get_projected_row(
        &mut guard,
        &Handle::Int(1),
        &[ColId::new(12), ColId::new(11), ColId::new(13)],
      )
      .await?
      .ok_or("the conflicted child row must survive")?;
    assert_eq!(row[0], text("y"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn insert_routed_child_passes_full_projection_order_to_custom_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let child_meta = reordered_child_meta();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = InsertExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      insert_cfg(Vec::new()),
    )?;
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let hook_li = Rc::new(RefCell::new(Vec::new()));
    let mut host = ReorderedRouteHost {
      inner: BaseHost::new(parent_store.meta().clone()),
      target: child_meta,
      projection: vec![ColId::new(11), ColId::new(12), ColId::new(13)],
      hook_li: Rc::clone(&hook_li),
    };
    let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let hook_li = hook_li.borrow();
    let (old_row, new_row) = hook_li.first().ok_or("missing index maintenance")?;
    assert!(old_row.is_none(), "a plain insert has no old row");
    assert_eq!(
      new_row.as_slice(),
      [text("a"), int(1), OwnedDatum::Null],
      "index maintenance must see the child full-projection order"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Host that records the projection passed to `validate_row` and routes into
/// a child whose column identifiers differ from the parent.
struct ValidateRecordHost {
  inner: BaseHost,
  target: TableMeta,
  seen: Rc<RefCell<Vec<Vec<ColId>>>>,
}

impl DmlHostSpi<MockTiKvClient> for ValidateRecordHost {
  delegate_simple!(inner);
  delegate_row_hooks!(inner);
  delegate_index!(inner);

  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    self.seen.borrow_mut().push(projection.to_vec());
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

  fn target_meta(&self) -> Option<&TableMeta> {
    self.inner.target_meta()
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    _row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<Option<PartitionTarget>> {
    let store = TableStore::new(self.target.clone(), ColId::new(11))?;
    let projection = store.full_projection();
    Ok(Some(PartitionTarget {
      store,
      projection,
      fence: SchemaFence::from_meta(&self.target),
    }))
  }}

#[test]
fn routed_update_validates_with_parent_column_ids() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let child_meta = child_table_meta();
    let child_store = TableStore::new(child_meta.clone(), ColId::new(11))?;
    seed_child(&child_store, &mut txn, Handle::Int(1), "a")?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("stale"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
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
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let seen = Rc::new(RefCell::new(Vec::new()));
    let mut host = ValidateRecordHost {
      inner: BaseHost::new(parent_store.meta().clone()),
      target: child_meta,
      seen: Rc::clone(&seen),
    };
    let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(
      seen.borrow().as_slice(),
      &[vec![ColId::new(1), ColId::new(2), ColId::new(3)]],
      "validation must see the parent column identifiers"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// Host routing two primary-key-less children that both use `Handle::Int(1)`.
struct TwoPartitionHost {
  inner: BaseHost,
  part_li: Vec<TableMeta>,
}

impl DmlHostSpi<MockTiKvClient> for TwoPartitionHost {
  delegate_simple!(inner);
  delegate_row_hooks!(inner);
  delegate_index!(inner);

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

  fn target_meta(&self) -> Option<&TableMeta> {
    self.inner.target_meta()
  }

  fn route_partition(
    &self,
    _event: DmlEvent,
    row: &[OwnedDatum],
    _view: (&TableStore, &[ColId]),
  ) -> ExecResult<Option<PartitionTarget>> {
    let tag = match row.get(1) {
      Some(OwnedDatum::Text(text)) if text.as_str() == "A" => 0,
      _ => 1,
    };
    let meta = self
      .part_li
      .get(tag)
      .cloned()
      .ok_or(ExecError::Invalid("partition target is missing"))?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let projection = store.full_projection();
    Ok(Some(PartitionTarget {
      store,
      projection,
      fence: SchemaFence::from_meta(&meta),
    }))
  }}

#[test]
fn pk_less_update_keeps_partition_handles_distinct() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut part_a = table_meta();
    part_a.phys_table_id = 2048;
    let mut part_b = table_meta();
    part_b.phys_table_id = 3072;
    let store_a = TableStore::new(part_a.clone(), ColId::new(1))?;
    let store_b = TableStore::new(part_b.clone(), ColId::new(1))?;
    for (store, id, tag) in [(&store_a, 1, "A"), (&store_b, 2, "B")] {
      store.insert(
        &mut txn,
        &Handle::Int(1),
        &[
          (ColId::new(1), int(id)),
          (ColId::new(2), text(tag)),
          (ColId::new(3), int(0)),
        ],
      )?;
    }
    let txn = Rc::new(Mutex::new(txn));
    // A PK-less scan carries the raw handle right after the projected columns.
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(1), text("A"), int(0), int(1)],
        vec![int(2), text("B"), int(0), int(1)],
      ],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: Vec::new(),
      out_ty: Vec::new(),
      where_pred: None,
    };
    let mut exec = UpdateExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(2, ScalarExpr::Const(int(7)))]);
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = TwoPartitionHost {
      inner: BaseHost::new(parent_store.meta().clone()),
      part_li: vec![part_a, part_b],
    };
    let mut ctx = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(exec.affected_cnt(), 2);
    let mut guard = txn.lock().await;
    for store in [&store_a, &store_b] {
      let row = store
        .get_projected_row(
          &mut guard,
          &Handle::Int(1),
          &[ColId::new(1), ColId::new(2), ColId::new(3)],
        )
        .await?
        .ok_or("both partitions must keep their row")?;
      assert_eq!(row[2], int(7));
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
