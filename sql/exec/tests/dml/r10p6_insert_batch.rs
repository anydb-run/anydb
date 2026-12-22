// Batched multi-row inserts must track the partial-unique predicate epoch for
// every physical target so serializable phantom writes still abort.

fn partial_unique_table() -> TableMeta {
  let mut meta = table_meta();
  meta.index_li = vec![partial_seq_index(3)];
  meta
}

fn batch_cfg() -> InsertCfg {
  let mut cfg = insert_cfg(Vec::new());
  cfg.col_li = vec![ColId::new(1), ColId::new(2), ColId::new(3)];
  cfg
}

async fn insert_batch_rows(
  meta: &TableMeta,
  txn: &Rc<Mutex<SqlTxn<ScopedMemKvStore>>>,
  row_li: Vec<Vec<OwnedDatum>>,
) -> TestResult {
  let input = Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
    row_li,
  )));
  let mut exec = InsertExec::new(
    TableStore::new(meta.clone(), ColId::new(1))?,
    Rc::clone(txn),
    input,
    batch_cfg(),
  )?;
  let mut host = TestDmlHost::new(meta.clone()).with_predicate_epoch_tracking();
  let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  exec.next_chunk_with_host(&mut ctx, &mut host).await?;
  Ok(())
}

#[test]
fn r10p6_batched_insert_tracks_partial_unique_predicate_epoch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let meta = partial_unique_table();
    let serial = || {
      SqlTxnCfg::new()
        .optimistic()
        .with_isolation(IsolationLevel::Serializable)
    };
    let t1 = Rc::new(Mutex::new(begin(&cluster, serial()).await?));
    let t2 = Rc::new(Mutex::new(begin(&cluster, serial()).await?));
    insert_batch_rows(
      &meta,
      &t1,
      vec![
        vec![int(1), text("a"), int(1)],
        vec![int(2), text("b"), int(1)],
      ],
    )
    .await?;
    insert_batch_rows(
      &meta,
      &t2,
      vec![
        vec![int(3), text("c"), int(1)],
        vec![int(4), text("d"), int(1)],
      ],
    )
    .await?;
    t1.lock().await.commit().await?;
    let err = t2
      .lock()
      .await
      .commit()
      .await
      .err()
      .ok_or("expected a serializable predicate conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10p6_batched_insert_tracks_routed_child_predicate_epoch() -> TestResult {
  use anydb_store::ssi_range_bounds;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let parent = partial_unique_table();
    let mut child = partial_unique_table();
    child.phys_table_id = 2048;
    let txn = Rc::new(Mutex::new(
      begin(
        &cluster,
        SqlTxnCfg::new()
          .optimistic()
          .with_isolation(IsolationLevel::Serializable),
      )
      .await?,
    ));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("a"), int(1)],
        vec![int(2), text("b"), int(1)],
      ],
    )));
    let mut exec = InsertExec::new(
      TableStore::new(parent.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      batch_cfg(),
    )?;
    let mut host = TestDmlHost::new(parent)
      .with_fixed_partition(child, ColId::new(1), None)
      .with_predicate_epoch_tracking();
    let mut ctx = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(
      txn.lock().await.range_epoch_li(),
      &[ssi_range_bounds(2048, &[], &[])]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
