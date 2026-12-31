fn review_route_host(
  meta: TableMeta,
  target: TableMeta,
  handle_col: ColId,
  after_cnt: Rc<Cell<u32>>,
  transition_cnt: Rc<Cell<u32>>,
  index_cnt: Rc<Cell<u32>>,
) -> TestDmlHost {
  TestDmlHost::new(meta)
    .with_fixed_partition(target, handle_col, None)
    .on_maintain_index(move |_, _, _, _, _| {
      index_cnt.set(index_cnt.get().saturating_add(1));
      Ok(())
    })
    .on_capture_transition(move |_, _, _, _| {
      transition_cnt.set(transition_cnt.get().saturating_add(1));
      Ok(())
    })
    .on_after_row(move |_, _, _, _| {
      after_cnt.set(after_cnt.get().saturating_add(1));
      Ok(())
    })
}

#[test]
fn cross_partition_update_skips_a_row_deleted_after_the_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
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
      txn.handle(),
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
    let mut host = review_route_host(
      parent_store.meta().clone(),
      child_table_meta(),
      ColId::new(11),
      Rc::clone(&after_cnt),
      Rc::clone(&transition_cnt),
      Rc::clone(&index_cnt),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let out = exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert!(out.is_none(), "a vanished row returns no `RETURNING` row");
    assert_eq!(exec.affected_cnt(), 0);
    assert_eq!(
      (after_cnt.get(), transition_cnt.get(), index_cnt.get()),
      (0, 0, 0),
      "no write hook may observe a row that was already deleted"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn insert_on_duplicate_key_updates_a_row_inserted_by_the_statement() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, txn.handle(), input, insert_cfg(vec![SqlType::Text]))?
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
    let mut guard = txn.lease()?;
    let row = read
      .get_projected_row(&mut guard, &Handle::Int(1), &[ColId::new(2)])
      .await?
      .ok_or("the repeated conflict must keep the row")?;
    assert_eq!(row[0], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn locked_do_select_rejects_a_row_inserted_by_the_statement() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(Box::new(
      InsertExec::new(store, txn.handle(), input, insert_cfg(Vec::new()))?.with_conflict(
        ConflictSpec {
          action: ConflictActionSpec::Select {
            lock: Some(LockStrength::Share),
            where_clause: None,
          },
          using_filter: None,
          check: None,
          skip_unchanged_update: false,
          allow_repeat_update: false,
        },
      ),
    ));
    let error = pull(
      &mut exec,
      &mut ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty()),
    )
    .await
    .expect_err("a locked DO SELECT on an own-inserted row affects it twice");
    assert_eq!(error.sqlstate(), "21000");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn reordered_child_meta() -> TableMeta {
  let mut meta = table_meta();
  meta.phys_table_id = 5120;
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

fn reordered_route_host(
  meta: TableMeta,
  target: TableMeta,
  projection: Vec<ColId>,
  hook_li: Rc<RefCell<Vec<HookRow>>>,
) -> TestDmlHost {
  TestDmlHost::new(meta)
    .with_fixed_partition(target, ColId::new(11), Some(projection))
    .on_maintain_index(move |_, _, _, old_row, new_row| {
      hook_li
        .borrow_mut()
        .push((old_row.map(|row| row.to_vec()), new_row.to_vec()));
      Ok(())
    })
}

#[test]
fn insert_on_conflict_probes_a_reordered_child_partition() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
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
    let txn = SqlTxnOwner::new(txn);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(2), text("x")]],
    )));
    let mut exec = InsertExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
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
    let mut host = reordered_route_host(
      parent_store.meta().clone(),
      child_meta,
      vec![ColId::new(11), ColId::new(12), ColId::new(13)],
      Rc::clone(&hook_li),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let chunk = exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    let row_li = chunk
      .map(|chunk| chunk.row_iter().collect::<Vec<_>>())
      .unwrap_or_default();
    assert_eq!(row_li, vec![vec![text("y")]]);
    // Index maintenance must observe both rows in the child's full order.
    {
      let hook_li = hook_li.borrow();
      let (old_row, new_row) = hook_li.first().ok_or("missing index maintenance")?;
      let old_row = old_row.as_ref().ok_or("missing old row")?;
      assert_eq!(old_row.as_slice(), [text("x"), int(1), int(0)]);
      assert_eq!(new_row.as_slice(), [text("y"), int(1), int(0)]);
    }
    let mut guard = txn.lease()?;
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
  }))?;
  Ok(())
}

#[test]
fn insert_routed_child_passes_full_projection_order_to_custom_index() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster, SqlTxnCfg::new()).await?);
    let child_meta = reordered_child_meta();
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = InsertExec::new(
      TableStore::new(table_meta(), ColId::new(1))?,
      txn.handle(),
      input,
      insert_cfg(Vec::new()),
    )?;
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let hook_li = Rc::new(RefCell::new(Vec::new()));
    let mut host = reordered_route_host(
      parent_store.meta().clone(),
      child_meta,
      vec![ColId::new(11), ColId::new(12), ColId::new(13)],
      Rc::clone(&hook_li),
    );
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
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
  }))?;
  Ok(())
}

fn validate_record_host(
  meta: TableMeta,
  target: TableMeta,
  seen: Rc<RefCell<Vec<Vec<ColId>>>>,
) -> TestDmlHost {
  TestDmlHost::new(meta)
    .with_fixed_partition(target, ColId::new(11), None)
    .on_validate_row(move |projection, _| {
      seen.borrow_mut().push(projection.to_vec());
      Ok(())
    })
}

#[test]
fn routed_update_validates_with_parent_column_ids() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let child_meta = child_table_meta();
    let child_store = TableStore::new(child_meta.clone(), ColId::new(11))?;
    seed_child(&child_store, &mut txn, Handle::Int(1), "a")?;
    let txn = SqlTxnOwner::new(txn);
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
      txn.handle(),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(1, ScalarExpr::Const(text("b")))]);
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let seen = Rc::new(RefCell::new(Vec::new()));
    let mut host = validate_record_host(parent_store.meta().clone(), child_meta, Rc::clone(&seen));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(
      seen.borrow().as_slice(),
      &[vec![ColId::new(1), ColId::new(2), ColId::new(3)]],
      "validation must see the parent column identifiers"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn two_partition_host(meta: TableMeta, part_li: Vec<TableMeta>) -> TestDmlHost {
  TestDmlHost::new(meta).on_route_partition(move |_, row, _| {
    let tag = match row.get(1) {
      Some(OwnedDatum::Text(text)) if text.as_str() == "A" => 0,
      _ => 1,
    };
    let target = part_li
      .get(tag)
      .cloned()
      .ok_or(ExecError::Invalid("partition target is missing"))?;
    let store = TableStore::new(target.clone(), ColId::new(1))?;
    let projection = store.full_projection();
    Ok(Some(PartitionTarget {
      store,
      projection,
      fence: SchemaFence::from_meta(&target),
    }))
  })
}

#[test]
fn pk_less_update_keeps_partition_handles_distinct() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut part_a = table_meta();
    part_a.phys_table_id = 5120;
    let mut part_b = table_meta();
    part_b.phys_table_id = 6144;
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
    let txn = SqlTxnOwner::new(txn);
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
      txn.handle(),
      input,
      cfg,
    )?
    .with_assignment_li(vec![(2, ScalarExpr::Const(int(7)))]);
    let parent_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut host = two_partition_host(parent_store.meta().clone(), vec![part_a, part_b]);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(exec.affected_cnt(), 2);
    let mut guard = txn.lease()?;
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
  }))?;
  Ok(())
}
