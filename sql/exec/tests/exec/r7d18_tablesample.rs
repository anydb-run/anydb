// `TABLESAMPLE` executor and compiler wiring coverage.
use anydb_expr::ExprNode;
use anydb_plan::{
  PlanIr, PlanNode, StmtKind,
  ir::{TableSampleMethod, TableSamplePlan},
};

async fn r7d18_seed_rows(
  row_cnt: i64,
) -> Result<(MockCluster, Rc<Mutex<SqlTxn<MockTiKvClient>>>), Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  for id in 1..=row_cnt {
    store.insert(
      &mut txn,
      &Handle::Int(id),
      &[
        (ColId::new(1), OwnedDatum::Int8(id)),
        (ColId::new(2), OwnedDatum::Text("row".into())),
      ],
    )?;
  }
  Ok((cluster, Rc::new(Mutex::new(txn))))
}

async fn r7d18_run_sample(
  txn: Rc<Mutex<SqlTxn<MockTiKvClient>>>,
  method: SampleMethod,
  seed: Option<u64>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  residual: Option<Predicate>,
) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let store = TableStore::new(table_meta(), ColId::new(1))?;
  let mut exec = TableSampleExec::new(store, txn, method, projection, out_ty);
  if let Some(seed) = seed {
    exec = exec.with_seed(seed);
  }
  if let Some(residual) = residual {
    exec = exec.with_residual(residual);
  }
  let mut phys = PhysExec::Scan(Box::new(ScanExec::Sample(exec)));
  collect(&mut phys).await.map_err(Into::into)
}

#[test]
fn table_sample_bernoulli_rate_bounds_and_projection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, txn) = r7d18_seed_rows(20).await?;
    let all = r7d18_run_sample(
      Rc::clone(&txn),
      SampleMethod::Bernoulli(1.0),
      Some(1),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
      None,
    )
    .await?;
    assert_eq!(all.len(), 20);
    assert!(all.iter().all(|row| row.len() == 1));
    let none = r7d18_run_sample(
      Rc::clone(&txn),
      SampleMethod::Bernoulli(0.0),
      Some(1),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
      None,
    )
    .await?;
    assert!(none.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_sample_repeatable_seed_is_deterministic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, txn) = r7d18_seed_rows(40).await?;
    let run = |seed: u64| {
      let txn = Rc::clone(&txn);
      async move {
        r7d18_run_sample(
          txn,
          SampleMethod::Bernoulli(0.5),
          Some(seed),
          vec![ColId::new(1)],
          vec![SqlType::Int8],
          None,
        )
        .await
      }
    };
    let first = run(7).await?;
    let again = run(7).await?;
    assert_eq!(first, again);
    let mut differed = false;
    for seed in 8..24 {
      if run(seed).await? != first {
        differed = true;
        break;
      }
    }
    assert!(differed, "different seeds must change the sampled rows");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_sample_filters_after_sampling_on_projected_columns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, txn) = r7d18_seed_rows(10).await?;
    let residual = Predicate::Ne(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(3)));
    let rows = r7d18_run_sample(
      txn,
      SampleMethod::Bernoulli(1.0),
      Some(5),
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
      Some(residual),
    )
    .await?;
    assert_eq!(rows.len(), 9);
    assert!(rows.iter().all(|row| row[0] != OwnedDatum::Int8(3)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_sample_empty_table_yields_no_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, txn) = r7d18_seed_rows(0).await?;
    let rows = r7d18_run_sample(
      txn,
      SampleMethod::Bernoulli(1.0),
      Some(1),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
      None,
    )
    .await?;
    assert!(rows.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_sample_regions_returns_one_row_per_store_region() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let meta1 = table_meta();
    let mut meta2 = table_meta();
    meta2.table_id = TableId::new(5);
    meta2.phys_table_id = 1025;
    meta2.name = "t2".into();
    let store1 = TableStore::new(meta1.clone(), ColId::new(1))?;
    let store2 = TableStore::new(meta2.clone(), ColId::new(1))?;
    for (store, id) in [(&store1, 1_i64), (&store1, 2), (&store2, 3)] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text("row".into())),
        ],
      )?;
    }
    let txn = Rc::new(Mutex::new(txn));
    let store_a = TableStore::new(meta1.clone(), ColId::new(1))?;
    let store_b = TableStore::new(meta2, ColId::new(1))?;
    let exec = TableSampleExec::new(
      store_a,
      Rc::clone(&txn),
      SampleMethod::Regions,
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    )
    .with_parent_meta(meta1)
    .with_store_li(vec![store1, store_b]);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::Sample(exec)));
    let rows = collect(&mut phys).await?;
    assert_eq!(rows.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_sample_streams_bounded_chunks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, txn) = r7d18_seed_rows(1_100).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let exec = TableSampleExec::new(
      store,
      txn,
      SampleMethod::Bernoulli(1.0),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    )
    .with_seed(1);
    let mut phys = PhysExec::Scan(Box::new(ScanExec::Sample(exec)));
    let mut ctx = ctx();
    let mut chunk_cnt = 0usize;
    let mut row_cnt = 0usize;
    while let Some(chunk) = phys.next_chunk(&mut ctx).await? {
      chunk_cnt += 1;
      row_cnt += chunk.row_len();
      assert!(chunk.row_len() <= DEFAULT_CHUNK_ROW_CNT);
    }
    assert!(chunk_cnt >= 2);
    assert_eq!(row_cnt, 1_100);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_sample_observes_cancellation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, txn) = r7d18_seed_rows(5).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let exec = TableSampleExec::new(
      store,
      txn,
      SampleMethod::Bernoulli(1.0),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    );
    let mut phys = PhysExec::Scan(Box::new(ScanExec::Sample(exec)));
    let abort = AbortSource::new();
    abort.abort();
    let mut ctx = ctx().with_abort(abort.token());
    let err = phys
      .next_chunk(&mut ctx)
      .await
      .expect_err("aborted table sample must stop");
    assert!(matches!(err, Error::Canceled));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

struct R7d18SampleLeaf {
  txn: Rc<Mutex<SqlTxn<MockTiKvClient>>>,
}

impl anydb_exec::LeafBuilder<MockTiKvClient> for R7d18SampleLeaf {
  fn build_leaf(
    &mut self,
    plan: &anydb_plan::PlanRef<'_>,
    id: anydb_plan::PlanId,
  ) -> anydb_exec::Result<Option<Box<PhysExec<MockTiKvClient>>>> {
    let Some(PlanNode::Scan(scan)) = plan.node(id) else {
      return Ok(None);
    };
    let projection: Vec<ColId> = plan
      .col_ref_li
      .get(scan.col_li.start as usize..scan.col_li.end as usize)
      .ok_or(Error::Invalid("bad scan column range"))?
      .to_vec();
    let meta = table_meta();
    let out_ty = projection
      .iter()
      .map(|cid| {
        meta
          .column(*cid)
          .map_or(SqlType::Unknown, |col| col.pg_type)
      })
      .collect();
    let store = TableStore::new(meta, ColId::new(1)).map_err(|err| Error::Store(Box::new(err)))?;
    let table = TableScanExec::new(store, Rc::clone(&self.txn), projection, out_ty);
    Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
      table,
    ))))))
  }
}

#[test]
fn compiled_tablesample_plan_wraps_table_scan_leaf() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, txn) = r7d18_seed_rows(100).await?;
    let mut plan = PlanIr::new();
    plan.push_col_ref(ColId::new(1))?;
    plan.push_col_ref(ColId::new(2))?;
    let scan_id = plan.push_node(PlanNode::Scan(Box::new(anydb_plan::ScanNode {
      table_id: TableId::new(4),
      schema_sig: 0,
      scope_id: None,
      col_li: 0..2,
      key_slot: None,
      sys_col_li: Vec::new(),
      filter: None,
      tier_policy: TierPolicy::HOT_ONLY,
      order_li: Vec::new(),
    })))?;
    let rate_ty = anydb_plan::ExprTy {
      sql_type: SqlType::Float8,
      nullable: false,
    };
    let rate = plan.push_expr(ExprNode::Float8(50.0), rate_ty)?;
    let seed = plan.push_expr(ExprNode::Float8(3.0), rate_ty)?;
    plan.push_sample(
      scan_id,
      TableSamplePlan {
        method: TableSampleMethod::Bernoulli,
        rate: Some(rate),
        repeatable: Some(seed),
      },
    );
    let col = plan.push_expr(
      ExprNode::Column(0),
      anydb_plan::ExprTy {
        sql_type: SqlType::Int8,
        nullable: true,
      },
    )?;
    let name_id = plan.push_name("id")?;
    plan.push_project_item(anydb_plan::ProjectItem { expr: col, name_id })?;
    let root = plan.push_node(PlanNode::Project {
      input: scan_id,
      item_li: 0..1,
    })?;
    plan.root = root;
    plan.stmt_kind = StmtKind::Select;
    let leaf = Rc::new(RefCell::new(R7d18SampleLeaf {
      txn: Rc::clone(&txn),
    }));
    let mut exec = anydb_exec::compile_as::<PgDialect, NoSysView, MockTiKvClient, _>(&plan, leaf)?;
    let compiled = collect(&mut exec).await?;
    let direct = r7d18_run_sample(
      txn,
      SampleMethod::Bernoulli(0.5),
      Some(3.0_f64.to_bits()),
      vec![ColId::new(1)],
      vec![SqlType::Int8],
      None,
    )
    .await?;
    assert_eq!(compiled, direct);
    assert!(compiled.len() < 100);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
