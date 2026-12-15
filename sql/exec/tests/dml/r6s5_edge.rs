mod r6s5_edge_test {
  use std::time::Duration;

  use anydb_base::LockWait;
  use hio::sync::AbortSource;

  use super::*;

  fn two_unique_meta() -> TableMeta {
    let mut uq_one = IndexMeta::new(
      IndexId::new(1),
      "uq_u1",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    uq_one.unique = true;
    let mut uq_two = IndexMeta::new(
      IndexId::new(2),
      "uq_u2",
      FIRST_USER_OID + 2,
      vec![ColId::new(3)],
    );
    uq_two.unique = true;
    let mut meta = table_meta();
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "u1", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "u2", SqlType::Int8),
    ];
    meta.index_li = vec![uq_one, uq_two];
    meta
  }

  fn three_col_cfg() -> InsertCfg {
    InsertCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
      out_ty: Vec::new(),
    }
  }

  struct RejectCheckOnIdHost {
    inner: BaseHost,
    bad_id: i64,
  }

  impl DmlHostSpi<MockTiKvClient> for RejectCheckOnIdHost {
    delegate_row_hooks!(inner);
    delegate_route!(inner);
    delegate_index!(inner);

    fn coerce_value(
      &self,
      store: &TableStore,
      col_id: ColId,
      value: OwnedDatum,
    ) -> ExecResult<OwnedDatum> {
      self.inner.coerce_value(store, col_id, value)
    }

    async fn find_partial_unique(
      &self,
      txn: &mut SqlTxn<MockTiKvClient>,
      probe: DmlProbe<'_>,
    ) -> ExecResult<Option<(Handle, bool)>> {
      self.inner.find_partial_unique(txn, probe).await
    }

    async fn before_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
      self.inner.before_stmt(event).await
    }

    async fn compute_generated_col_li(
      &mut self,
      event: DmlEvent,
      row: &mut DataRow,
      view: (&TableStore, &[ColId]),
    ) -> ExecResult<()> {
      self.inner.compute_generated_col_li(event, row, view).await
    }

    async fn after_stmt(&mut self, event: DmlEvent) -> ExecResult<()> {
      self.inner.after_stmt(event).await
    }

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

    async fn validate_check_constraint_li(
      &mut self,
      _event: DmlEvent,
      row: &[OwnedDatum],
      _view: (&TableStore, &[ColId]),
    ) -> ExecResult<bool> {
      Ok(row.first() != Some(&int(self.bad_id)))
    }
  }

  struct DualPartitionHost {
    inner: BaseHost,
    even_meta: TableMeta,
    odd_meta: TableMeta,
  }

  impl DmlHostSpi<MockTiKvClient> for DualPartitionHost {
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
      row: &[OwnedDatum],
      _view: (&TableStore, &[ColId]),
    ) -> ExecResult<Option<PartitionTarget>> {
      let OwnedDatum::Int8(id) = row.first().cloned().unwrap_or(OwnedDatum::Null) else {
        return Err(ExecError::Invalid("missing partition key"));
      };
      let target = if id % 2 == 0 {
        &self.even_meta
      } else {
        &self.odd_meta
      };
      let store = TableStore::new(target.clone(), ColId::new(1))?;
      let projection = store.full_projection();
      Ok(Some(PartitionTarget {
        store,
        projection,
        fence: SchemaFence::from_meta(target),
      }))
    }
  }

  #[test]
  fn r6s5_error_precedence_prep_error_and_dual_constraint_collision() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      // Case 1: row 1 fails CHECK while row 3 has 23505; CHECK must win.
      let cluster = MockCluster::new();
      let meta = two_unique_meta();
      let store = TableStore::new(meta.clone(), ColId::new(1))?;
      let mut seed = begin(&cluster, SqlTxnCfg::new()).await?;
      store.insert(
        &mut seed,
        &Handle::Int(4),
        &[
          (ColId::new(1), int(4)),
          (ColId::new(2), text("dup")),
          (ColId::new(3), int(40)),
        ],
      )?;
      seed.commit().await?;

      let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        vec![
          vec![int(1), text("a"), int(10)],
          vec![int(2), text("b"), int(20)],
          vec![int(3), text("dup"), int(30)],
        ],
      )));
      let mut exec = InsertExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        three_col_cfg(),
      )?;
      let mut host = RejectCheckOnIdHost {
        inner: BaseHost::new(meta.clone()),
        bad_id: 2,
      };
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
      let err = exec
        .next_chunk_with_host(&mut ctx, &mut host)
        .await
        .expect_err("row 2 check violation must surface before row 3 duplicate");
      assert!(err.to_string().contains("check constraint"));
      assert_eq!(exec.inserted_cnt(), 1);

      // Case 2: row 0 has 23505 while row 1 has NULL PK; 23505 must win.
      let txn2 = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
      let input2 = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        vec![
          vec![int(4), text("fresh"), int(44)],
          vec![OwnedDatum::Null, text("nullpk"), int(55)],
        ],
      )));
      let mut exec2 = InsertExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&txn2),
        input2,
        three_col_cfg(),
      )?;
      let mut host2 = BaseHost::new(meta.clone());
      let err2 = exec2
        .next_chunk_with_host(&mut ctx, &mut host2)
        .await
        .expect_err("row 0 duplicate must surface before row 1 prep error");
      assert_eq!(err2.sqlstate(), "23505");

      // Case 3: two unique constraints colliding simultaneously on one row.
      let txn3 = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
      let input3 = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        vec![
          vec![int(10), text("ok"), int(100)],
          vec![int(4), text("dup"), int(40)],
        ],
      )));
      let mut exec3 = InsertExec::new(store, Rc::clone(&txn3), input3, three_col_cfg())?;
      let err3 = exec3
        .next_chunk_with_host(&mut ctx, &mut host2)
        .await
        .expect_err("dual constraint hit must report 23505");
      assert_eq!(err3.sqlstate(), "23505");
      assert_eq!(exec3.inserted_cnt(), 1);
      Ok::<(), Box<dyn error::Error>>(())
    })?;
    Ok(())
  }

  #[test]
  fn r6s5_nulls_distinct_and_nulls_not_distinct_batch() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      for nulls_not_distinct in [false, true] {
        let cluster = MockCluster::new();
        let mut meta = two_unique_meta();
        meta.index_li[0].nulls_not_distinct = nulls_not_distinct;
        let store = TableStore::new(meta.clone(), ColId::new(1))?;
        let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
        let row_li: Vec<DataRow> = (1_i64..=10)
          .map(|id| vec![int(id), OwnedDatum::Null, int(id)])
          .collect();
        let input = Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
          row_li,
        )));
        let mut exec = InsertExec::new(store, Rc::clone(&txn), input, three_col_cfg())?;
        let mut host = BaseHost::new(meta);
        let mut ctx =
          ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
        let res = exec.next_chunk_with_host(&mut ctx, &mut host).await;
        if nulls_not_distinct {
          let err = res.expect_err("NULLS NOT DISTINCT must reject second NULL");
          assert_eq!(err.sqlstate(), "23505");
          assert_eq!(exec.inserted_cnt(), 1);
        } else {
          res?;
          assert_eq!(exec.inserted_cnt(), 10);
          txn.lock().await.commit().await?;
        }
      }
      Ok::<(), Box<dyn error::Error>>(())
    })?;
    Ok(())
  }

  #[test]
  fn r6s5_read_committed_concurrent_commit_cancel_timeout_and_rollback() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      // Read Committed pessimistic batch sees a concurrent late commit.
      let cluster = MockCluster::new();
      let meta = two_unique_meta();
      let store = TableStore::new(meta.clone(), ColId::new(1))?;
      let mut reader = begin(
        &cluster,
        SqlTxnCfg::new()
          .pessimistic()
          .with_isolation(IsolationLevel::ReadCommitted),
      )
      .await?;
      reader.begin_stmt_snapshot().await?;

      let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
      store.insert(
        &mut writer,
        &Handle::Int(50),
        &[
          (ColId::new(1), int(50)),
          (ColId::new(2), text("late")),
          (ColId::new(3), int(500)),
        ],
      )?;
      writer.commit().await?;

      let reader_rc = Rc::new(Mutex::new(reader));
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        vec![
          vec![int(1), text("ok1"), int(1)],
          vec![int(2), text("late"), int(2)],
        ],
      )));
      let mut exec = InsertExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&reader_rc),
        input,
        three_col_cfg(),
      )?;
      let mut host = BaseHost::new(meta.clone());
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
      let err = exec
        .next_chunk_with_host(&mut ctx, &mut host)
        .await
        .expect_err("RC batch lock probe must detect concurrent commit");
      assert_eq!(err.sqlstate(), "23505");
      reader_rc.lock().await.rollback().await?;

      // Cancellation via AbortSource.
      let txn_cancel = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
      let abort = AbortSource::new();
      abort.abort();
      let input_cancel = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        vec![
          vec![int(1), text("a"), int(1)],
          vec![int(2), text("b"), int(2)],
        ],
      )));
      let mut exec_cancel = InsertExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&txn_cancel),
        input_cancel,
        three_col_cfg(),
      )?;
      let mut ctx_cancel =
        ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty())
          .with_abort(abort.token());
      let cancel_err = exec_cancel
        .next_chunk_with_host(&mut ctx_cancel, &mut host)
        .await
        .expect_err("aborted context must cancel");
      assert!(matches!(cancel_err, ExecError::Canceled));

      // Lock timeout on a contending pessimistic lock.
      let mut holder = begin(&cluster, SqlTxnCfg::new().pessimistic()).await?;
      let locked_key = store.row_key(&Handle::Int(200));
      holder
        .lock_key_li(&[locked_key], LockStrength::Update, LockWait::Block)
        .await?;
      let waiter = Rc::new(Mutex::new(
        begin(
          &cluster,
          SqlTxnCfg::new().pessimistic().with_lock_wait_ms(1),
        )
        .await?,
      ));
      let input_lock = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        vec![
          vec![int(199), text("k199"), int(199)],
          vec![int(200), text("k200"), int(200)],
        ],
      )));
      let mut exec_lock = InsertExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&waiter),
        input_lock,
        three_col_cfg(),
      )?;
      let mut ctx_lock = ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(
        TimeoutBudget::new(None, None, Some(Instant::now() + Duration::from_millis(5))),
      );
      let lock_err = exec_lock
        .next_chunk_with_host(&mut ctx_lock, &mut host)
        .await
        .expect_err("contended lock must time out");
      assert_eq!(exec_lock.inserted_cnt(), 0);
      assert!(!lock_err.to_string().is_empty());
      waiter.lock().await.rollback().await?;
      holder.rollback().await?;

      // Optimistic pipeline batch: concurrent commit between probe and commit is caught by prewrite assertion.
      let opt_reader = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
      let opt_input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        vec![
          vec![int(301), text("opt-a"), int(301)],
          vec![int(302), text("opt-b"), int(302)],
        ],
      )));
      let mut opt_exec = InsertExec::new(
        TableStore::new(meta.clone(), ColId::new(1))?,
        Rc::clone(&opt_reader),
        opt_input,
        three_col_cfg(),
      )?;
      while opt_exec
        .next_chunk_with_host(&mut ctx, &mut host)
        .await?
        .is_some()
      {}
      assert_eq!(opt_exec.inserted_cnt(), 2);

      let mut race_writer = begin(&cluster, SqlTxnCfg::new()).await?;
      store.insert(
        &mut race_writer,
        &Handle::Int(302),
        &[
          (ColId::new(1), int(302)),
          (ColId::new(2), text("race")),
          (ColId::new(3), int(999)),
        ],
      )?;
      race_writer.commit().await?;

      let commit_err = opt_reader
        .lock()
        .await
        .commit()
        .await
        .expect_err("optimistic commit must reject concurrent write on same key");
      assert_eq!(commit_err.sqlstate(), "40001");
      Ok::<(), Box<dyn error::Error>>(())
    })?;
    Ok(())
  }

  #[test]
  fn r6s5_partitioned_cross_partition_and_fallback_semantics() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      let cluster = MockCluster::new();
      let mut even_meta = two_unique_meta();
      even_meta.phys_table_id = 2001;
      let mut odd_meta = two_unique_meta();
      odd_meta.phys_table_id = 2002;
      let even_store = TableStore::new(even_meta.clone(), ColId::new(1))?;
      let odd_store = TableStore::new(odd_meta.clone(), ColId::new(1))?;

      let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
      let row_li: Vec<DataRow> = (1_i64..=200)
        .map(|id| vec![int(id), text(&format!("p-{id:03}")), int(id)])
        .collect();
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        row_li,
      )));
      let parent_meta = two_unique_meta();
      let mut exec = InsertExec::new(
        TableStore::new(parent_meta.clone(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        three_col_cfg(),
      )?;
      let mut host = DualPartitionHost {
        inner: BaseHost::new(parent_meta.clone()),
        even_meta,
        odd_meta,
      };
      let mut ctx =
        ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
      while exec
        .next_chunk_with_host(&mut ctx, &mut host)
        .await?
        .is_some()
      {}
      assert_eq!(exec.inserted_cnt(), 200);
      {
        let mut guard = txn.lock().await;
        assert!(
          even_store
            .get(&mut guard, &Handle::Int(200), &[ColId::new(1)])
            .await?
            .is_some()
        );
        assert!(
          odd_store
            .get(&mut guard, &Handle::Int(199), &[ColId::new(1)])
            .await?
            .is_some()
        );
      }

      // Same value in different partitions is allowed; same value in same partition conflicts.
      let dup_input = Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
        vec![
          vec![int(202), text("p-199"), int(202)],
          vec![int(204), text("p-200"), int(204)],
        ],
      )));
      let mut exec_dup = InsertExec::new(
        TableStore::new(parent_meta, ColId::new(1))?,
        Rc::clone(&txn),
        dup_input,
        three_col_cfg(),
      )?;
      let err = exec_dup
        .next_chunk_with_host(&mut ctx, &mut host)
        .await
        .expect_err("even partition duplicate must fail after odd-partition distinct write");
      assert_eq!(err.sqlstate(), "23505");
      assert_eq!(exec_dup.inserted_cnt(), 1);
      Ok::<(), Box<dyn error::Error>>(())
    })?;
    Ok(())
  }
}
