#[test]
fn enum_dispatch_pipeline_filter_limit_and_portal() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Int8],
      (0..5).map(|value| int(&[value])).collect(),
    );
    let filtered = Box::new(PhysExec::Filter(FilterExec::new(
      input,
      Predicate::Ge(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(1))),
      vec![SqlType::Int8],
    )));
    let mut limited = PhysExec::Limit(LimitExec::new(filtered, vec![SqlType::Int8], 2, 1));
    assert_eq!(limited.name(), "Limit");
    assert_eq!(limited.schema(), &[SqlType::Int8]);
    let row_li = collect(&mut limited).await?;
    assert_eq!(row_li, vec![int(&[2]), int(&[3])]);

    let mut portal = PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      (0..5).map(|v| int(&[v])).collect(),
    ));
    let mut context = ctx().with_max_row(Some(1));
    let first = portal
      .pull_portal(&mut context)
      .await?
      .ok_or("missing portal batch")?;
    assert_eq!(first.row_len(), 1);
    assert!(context.suspended);
    assert_eq!(first.owned(0, 0), Some(OwnedDatum::Int8(0)));
    let exhausted = portal.pull_portal(&mut context).await?;
    assert!(exhausted.is_none());
    context.resume(Some(10));
    let second = portal
      .pull_portal(&mut context)
      .await?
      .ok_or("missing resumed batch")?;
    assert_eq!(second.owned(0, 0), Some(OwnedDatum::Int8(1)));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

fn limit_ties_rows(limit: usize, offset: usize) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let row_li: Vec<DataRow> = (0..2_500_i64)
    .map(|idx| vec![OwnedDatum::Int8(if idx < 1_300 { 0 } else { 1 })])
    .collect();
  let sorted = SortedExec::new(
    value_exec(vec![SqlType::Int8], row_li),
    vec![SqlType::Int8],
    vec![SortKeySpec::asc(0)],
  )
  .with_work_mem(1)
  .with_spill(hio_spill(64 * 1024));
  let limit_exec = LimitExec::new(
    Box::new(PhysExec::Sort(Box::new(sorted))),
    vec![SqlType::Int8],
    limit,
    offset,
  )
  .with_ties(vec![SortKeySpec::asc(0)]);
  let rt = Runtime::new()?;
  Ok(
    rt.block_on(Box::pin(collect(&mut PhysExec::<ScopedMemKvStore>::Limit(
      limit_exec,
    ))))?,
  )
}

#[test]
fn limit_with_ties_keeps_peers_across_spilled_chunks_and_offset() -> TestResult {
  let rows = limit_ties_rows(1_000, 0)?;
  assert_eq!(rows.len(), 1_300);
  assert!(rows.iter().all(|row| row[0] == OwnedDatum::Int8(0)));

  let rows = limit_ties_rows(1_000, 100)?;
  assert_eq!(rows.len(), 1_200);
  assert!(rows.iter().all(|row| row[0] == OwnedDatum::Int8(0)));

  let rows = limit_ties_rows(0, 0)?;
  assert!(rows.is_empty());
  Ok(())
}

#[test]
fn abort_token_and_failed_txn_state_map_to_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let source = AbortSource::new();
    source.abort();
    let mut context = ctx().with_abort(source.token());
    let mut exec = PhysExec::Values(ValuesExec::new(vec![SqlType::Int8], vec![int(&[1])]));
    let error = exec.next_chunk(&mut context).await.expect_err("canceled");
    assert_eq!(error.sqlstate(), "57014");

    // Align the expired deadline with `now_instant()`, which `ExecContext`
    // checks inside `MockRuntime` instead of raw `Instant::now()`.
    let past = now_instant() - Duration::from_millis(1);
    let mut context = ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(
      TimeoutBudget::new(Some(past), None, None),
    );
    let mut exec = PhysExec::Values(ValuesExec::new(vec![SqlType::Int8], vec![int(&[1])]));
    let error = exec.next_chunk(&mut context).await.expect_err("timeout");
    assert_eq!(error.sqlstate(), "57014");

    let error = Error::ensure_active(TxnStateTag::Failed).expect_err("failed");
    assert_eq!(error.sqlstate(), "25P02");
    let error = Error::from_state_char('E').expect_err("failed");
    assert_eq!(error.sqlstate(), "25P02");
    Error::from_state_char('T')?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn point_get_reads_rows_and_applies_residual_selection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("alpha".into())),
      ],
    )?;
    store.insert(
      &mut txn,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("beta".into())),
      ],
    )?;
    let txn = SqlTxnOwner::new(txn);
    let exec = PointGetExec::new(
      store,
      txn.handle(),
      vec![Handle::Int(1), Handle::Int(2)],
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_residual(Predicate::eq_col(1, OwnedDatum::Text("alpha".into())))
    .with_lock(LockStrength::Update, LockWait::Block);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Point(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(1));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_scan_pull_returns_seeded_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(1),
      &[
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(2), OwnedDatum::Text("a".into())),
      ],
    )?;
    store.insert(
      &mut txn,
      &Handle::Int(2),
      &[
        (ColId::new(1), OwnedDatum::Int8(2)),
        (ColId::new(2), OwnedDatum::Text("b".into())),
      ],
    )?;
    let txn = SqlTxnOwner::new(txn);
    let exec = TableScanExec::new(
      store,
      txn.handle(),
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[1][1], OwnedDatum::Text("b".into()));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_scan_decodes_stage_one_extended_types() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut meta = table_meta();
    meta.column_li = vec![
      ColumnMeta::new(ColId::new(1), "y", SqlType::Year),
      ColumnMeta::new(ColId::new(2), "o", SqlType::Oid),
      ColumnMeta::new(ColId::new(3), "s", SqlType::Set64),
      ColumnMeta::new(ColId::new(4), "x", SqlType::Xid),
      ColumnMeta::new(ColId::new(5), "c", SqlType::Cid),
      ColumnMeta::new(ColId::new(6), "f4", SqlType::BinaryFloat),
      ColumnMeta::new(ColId::new(7), "f8", SqlType::BinaryDouble),
      ColumnMeta::new(ColId::new(8), "r", SqlType::Raw),
      ColumnMeta::new(ColId::new(9), "b", SqlType::Blob),
      ColumnMeta::new(ColId::new(10), "cl", SqlType::Clob),
    ];
    let store = TableStore::new(meta, ColId::new(1))?;
    store.insert(
      &mut txn,
      &Handle::Int(2024),
      &[
        (ColId::new(1), OwnedDatum::Int2(2024)),
        (ColId::new(2), OwnedDatum::Oid(7)),
        (ColId::new(3), OwnedDatum::Uint8(7)),
        (ColId::new(4), OwnedDatum::Uint4(7)),
        (ColId::new(5), OwnedDatum::Uint4(7)),
        (ColId::new(6), OwnedDatum::Float4(1.5)),
        (ColId::new(7), OwnedDatum::Float8(2.5)),
        (ColId::new(8), OwnedDatum::Bytea(vec![1, 2].into())),
        (ColId::new(9), OwnedDatum::Bytea(b"x".to_vec().into())),
        (ColId::new(10), OwnedDatum::Text("7".into())),
      ],
    )?;
    let txn = SqlTxnOwner::new(txn);
    let out_ty = vec![
      SqlType::Year,
      SqlType::Oid,
      SqlType::Set64,
      SqlType::Xid,
      SqlType::Cid,
      SqlType::BinaryFloat,
      SqlType::BinaryDouble,
      SqlType::Raw,
      SqlType::Blob,
      SqlType::Clob,
    ];
    let exec = TableScanExec::new(
      store,
      txn.handle(),
      (1..=10).map(ColId::new).collect(),
      out_ty,
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Int2(2024),
        OwnedDatum::Oid(7),
        OwnedDatum::Uint8(7),
        OwnedDatum::Uint4(7),
        OwnedDatum::Uint4(7),
        OwnedDatum::Float4(1.5),
        OwnedDatum::Float8(2.5),
        OwnedDatum::Bytea(vec![1, 2].into()),
        OwnedDatum::Bytea(b"x".to_vec().into()),
        OwnedDatum::Text("7".into()),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

// Keep per-row values compact. Result must reuse the error's storage.
const _: () = {
  use core::mem::size_of;

  assert!(size_of::<ScalarExpr>() <= 40);
  assert!(size_of::<Error>() == 24);
  assert!(size_of::<anydb_exec::Result<()>>() == size_of::<Error>());
  assert!(size_of::<PhysExec<ScopedMemKvStore>>() <= 256);
};

#[test]
fn pull_future_stays_within_the_frame_budget() {
  use core::mem::size_of_val;

  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let mut exec = PhysExec::Values(ValuesExec::new(vec![SqlType::Int8], vec![int(&[1])]));
    let mut context = ctx();
    let future = exec.next_chunk(&mut context);
    let future_byte = size_of_val(&future);
    assert!(
      future_byte <= 16 * 1024,
      "next_chunk future is {future_byte} bytes"
    );
    drop(future);
  }));
}

mod scratch_reuse_tests {
  use anydb_exec::{
    BoundScalar, ChunkRowsExec, EvalScratch, Result as ExecResult, RowChunkSource, SlotValue,
  };
  use anydb_expr::{BinaryOp as PlanBinaryOp, ExprNode};
  use anydb_plan::{ExprTy, PlanIr};

  use super::*;

  struct MultiChunkSource {
    batches: Vec<Vec<DataRow>>,
    cursor: usize,
  }

  impl MultiChunkSource {
    fn new(batches: Vec<Vec<DataRow>>) -> Self {
      Self { batches, cursor: 0 }
    }
  }

  impl RowChunkSource for MultiChunkSource {
    fn next_chunk(&mut self) -> ExecResult<Option<Vec<DataRow>>> {
      let Some(batch) = self.batches.get(self.cursor).cloned() else {
        return Ok(None);
      };
      self.cursor = self.cursor.saturating_add(1);
      Ok(Some(batch))
    }

    fn reset(&mut self) {
      self.cursor = 0;
    }
  }

  fn chunk_exec(ty: Vec<SqlType>, batches: Vec<Vec<DataRow>>) -> Box<PhysExec<ScopedMemKvStore>> {
    Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
      ChunkRowsExec::new(ty, Box::new(MultiChunkSource::new(batches))),
    ))))
  }

  fn coalesce_col_expr(col: u32, fallback: i64) -> Result<ScalarExpr, Box<dyn error::Error>> {
    let int_ty = ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    };
    let mut plan = PlanIr::new();
    let c = plan.push_expr(ExprNode::Column(col), int_ty)?;
    let fb = plan.push_expr(ExprNode::Int8(fallback), int_ty)?;
    let mark = plan.mark_expr_arg();
    plan.push_expr_arg(c)?;
    plan.push_expr_arg(fb)?;
    let rng = plan.expr_arg_range_tail(mark)?;
    let coal = plan.push_expr(ExprNode::Coalesce(rng), int_ty)?;
    let plan = Rc::new(plan);
    let plan_ref = PlanIr::as_ref(&plan);
    let scratch = Rc::new(RefCell::new(EvalScratch::new(&plan_ref)));
    Ok(ScalarExpr::Bound(Box::new(BoundScalar {
      plan,
      expr: coal,
      slot: Rc::new(SlotValue {
        scratch: Some(scratch),
        ..SlotValue::default()
      }),
    })))
  }

  fn residual_col_lt_expr(
    left_col: u32,
    right_col: u32,
  ) -> Result<Predicate, Box<dyn error::Error>> {
    let int_ty = ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    };
    let bool_ty = ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    };
    let mut plan = PlanIr::new();
    let left = plan.push_expr(ExprNode::Column(left_col), int_ty)?;
    let right = plan.push_expr(ExprNode::Column(right_col), int_ty)?;
    let lt = plan.push_expr(
      ExprNode::Binary {
        op: PlanBinaryOp::Lt,
        left,
        right,
      },
      bool_ty,
    )?;
    let plan = Rc::new(plan);
    let plan_ref = PlanIr::as_ref(&plan);
    let scratch = Rc::new(RefCell::new(EvalScratch::new(&plan_ref)));
    Ok(Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
      plan,
      expr: lt,
      slot: Rc::new(SlotValue {
        scratch: Some(scratch),
        ..SlotValue::default()
      }),
    }))))
  }

  #[test]
  fn project_sparse_reuses_used_cols_and_scratch_across_chunks() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(Box::pin(async {
      let row_4 = |a: i64, b: Option<i64>, c: Option<i64>, d: i64| {
        vec![
          OwnedDatum::Int8(a),
          b.map_or(OwnedDatum::Null, OwnedDatum::Int8),
          c.map_or(OwnedDatum::Null, OwnedDatum::Int8),
          OwnedDatum::Int8(d),
        ]
      };
      let batches = vec![
        vec![
          row_4(1, Some(10), None, 90),
          row_4(2, Some(20), Some(5), 91),
          row_4(3, None, None, 92),
        ],
        vec![row_4(-1, Some(0), Some(0), 88)],
        vec![
          row_4(0, Some(30), Some(7), 93),
          row_4(4, Some(40), None, 94),
          row_4(5, Some(50), Some(8), 95),
        ],
        vec![row_4(6, None, Some(12), 96)],
      ];
      let schema = vec![SqlType::Int8; 4];

      // Pure bound fallback (`all_pure == true`) over sparse filtered chunks.
      let filtered_pure = Box::new(PhysExec::Filter(FilterExec::new(
        chunk_exec(schema.clone(), batches.clone()),
        Predicate::Ge(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(2))),
        schema.clone(),
      )));
      let coal_col2 = coalesce_col_expr(2, 99)?;
      let mut proj_pure = PhysExec::Project(ProjectExec::new(
        filtered_pure,
        vec![ScalarExpr::Col(0), coal_col2.clone()],
        vec![SqlType::Int8, SqlType::Int8],
      ));
      let expected_pure = vec![
        int(&[2, 5]),
        int(&[3, 99]),
        int(&[4, 99]),
        int(&[5, 8]),
        int(&[6, 12]),
      ];
      assert_eq!(collect(&mut proj_pure).await?, expected_pure);
      proj_pure.reset()?;
      assert_eq!(collect(&mut proj_pure).await?, expected_pure);

      // Mixed fallback (`all_pure == false`, `Const` + `Bound`) across chunks.
      let filtered_mixed = Box::new(PhysExec::Filter(FilterExec::new(
        chunk_exec(schema.clone(), batches),
        Predicate::Ge(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(2))),
        schema,
      )));
      let mut proj_mixed = PhysExec::Project(ProjectExec::new(
        filtered_mixed,
        vec![
          ScalarExpr::Col(0),
          coal_col2,
          ScalarExpr::Const(OwnedDatum::Int8(777)),
        ],
        vec![SqlType::Int8; 3],
      ));
      let expected_mixed = vec![
        int(&[2, 5, 777]),
        int(&[3, 99, 777]),
        int(&[4, 99, 777]),
        int(&[5, 8, 777]),
        int(&[6, 12, 777]),
      ];
      assert_eq!(collect(&mut proj_mixed).await?, expected_mixed);
      proj_mixed.reset()?;
      assert_eq!(collect(&mut proj_mixed).await?, expected_mixed);
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
    Ok(())
  }

  #[test]
  fn hash_join_residual_batched_multi_row_empty_and_kinds() -> TestResult {
    let rt = MockRuntime::new()?;
    rt.block_on(Box::pin(async {
      let pair = |k: Option<i64>, v: i64| {
        vec![
          k.map_or(OwnedDatum::Null, OwnedDatum::Int8),
          OwnedDatum::Int8(v),
        ]
      };
      // Build rows: key 1 has two rows (v=5, v=20), key 2 has one row (v=1), key 3 has no probe match.
      let build_batches = vec![
        vec![pair(Some(1), 5), pair(Some(1), 20)],
        vec![pair(Some(2), 1), pair(Some(3), 100), pair(None, 50)],
      ];
      // Probe rows: (1, 10) matches only (1, 20); (2, 10) fails residual; (9, 10) misses; (None, 10) is null key.
      let probe_batches = vec![
        vec![pair(Some(1), 10), pair(Some(2), 10)],
        vec![pair(None, 10), pair(Some(9), 10)],
      ];
      // Residual on `probe || build`: probe.col(1) < build.col(3).
      let residual = residual_col_lt_expr(1, 3)?;
      let ty2 = vec![SqlType::Int8; 2];
      let ty4 = vec![SqlType::Int8; 4];

      let run_join = |kind: JoinKind,
                      b_batches: Vec<Vec<DataRow>>,
                      p_batches: Vec<Vec<DataRow>>,
                      out_ty: Vec<SqlType>| {
        HashJoinExec::new(
          chunk_exec(ty2.clone(), b_batches),
          chunk_exec(ty2.clone(), p_batches),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          out_ty,
        )
        .with_residual(residual.clone())
      };

      // Inner: only (1, 10, 1, 20).
      let mut inner = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Inner,
        build_batches.clone(),
        probe_batches.clone(),
        ty4.clone(),
      )));
      assert_eq!(collect(&mut inner).await?, vec![int(&[1, 10, 1, 20])]);
      inner.reset()?;
      assert_eq!(collect(&mut inner).await?, vec![int(&[1, 10, 1, 20])]);

      // Left: (1,10)->(1,20), plus unmatched (2,10), (None,10), (9,10) NULL-padded.
      let mut left = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Left,
        build_batches.clone(),
        probe_batches.clone(),
        ty4.clone(),
      )));
      assert_eq!(
        collect(&mut left).await?,
        vec![
          int(&[1, 10, 1, 20]),
          vec![
            OwnedDatum::Int8(2),
            OwnedDatum::Int8(10),
            OwnedDatum::Null,
            OwnedDatum::Null,
          ],
          vec![
            OwnedDatum::Null,
            OwnedDatum::Int8(10),
            OwnedDatum::Null,
            OwnedDatum::Null,
          ],
          vec![
            OwnedDatum::Int8(9),
            OwnedDatum::Int8(10),
            OwnedDatum::Null,
            OwnedDatum::Null,
          ],
        ]
      );

      // Right: (1,10,1,20) plus unmatched build rows (1,5), (2,1), (3,100), (None,50).
      let mut right = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Right,
        build_batches.clone(),
        probe_batches.clone(),
        ty4.clone(),
      )));
      let right_rows = collect(&mut right).await?;
      assert_eq!(right_rows.len(), 5);
      assert_eq!(
        right_rows
          .iter()
          .filter(|r| r[0] != OwnedDatum::Null)
          .count(),
        1
      );

      // Full: 1 matched + 3 unmatched probe + 4 unmatched build = 8 rows.
      let mut full = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Full,
        build_batches.clone(),
        probe_batches.clone(),
        ty4.clone(),
      )));
      assert_eq!(collect(&mut full).await?.len(), 8);

      // Semi with duplicate passing build rows: (1, 10) emitted only once!
      let dup_build = vec![vec![pair(Some(1), 20), pair(Some(1), 30), pair(Some(1), 5)]];
      let mut semi = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Semi,
        dup_build.clone(),
        probe_batches.clone(),
        ty2.clone(),
      )));
      assert_eq!(collect(&mut semi).await?, vec![int(&[1, 10])]);

      // Anti: (2, 10), (None, 10), (9, 10) pass; (1, 10) is excluded.
      let mut anti = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Anti,
        dup_build,
        probe_batches.clone(),
        ty2.clone(),
      )));
      assert_eq!(
        collect(&mut anti).await?,
        vec![pair(Some(2), 10), pair(None, 10), pair(Some(9), 10)]
      );

      // Empty build with residual: Left pads all probe rows, Anti keeps all, Semi/Inner empty.
      for (kind, width, expected) in [
        (JoinKind::Inner, 4, 0),
        (JoinKind::Left, 4, 4),
        (JoinKind::Full, 4, 4),
        (JoinKind::Semi, 2, 0),
        (JoinKind::Anti, 2, 4),
      ] {
        let mut empty_build = PhysExec::HashJoin(Box::new(run_join(
          kind,
          Vec::new(),
          probe_batches.clone(),
          vec![SqlType::Int8; width],
        )));
        assert_eq!(collect(&mut empty_build).await?.len(), expected, "{kind:?}");
      }

      // RightSemi / RightAnti with residual: build key 1 has (1,5) failing and (1,20) passing.
      let mut right_semi = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::RightSemi,
        build_batches.clone(),
        probe_batches.clone(),
        ty2.clone(),
      )));
      assert_eq!(collect(&mut right_semi).await?, vec![int(&[1, 20])]);

      let mut right_anti = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::RightAnti,
        build_batches,
        probe_batches.clone(),
        ty2.clone(),
      )));
      assert_eq!(collect(&mut right_anti).await?.len(), 4);

      // Large duplicate fan-out (> DEFAULT_CHUNK_ROW_CNT) across probe rows to verify
      // multi-batch ProbeCursor pause/resume with residual filtering.
      let large_build: Vec<DataRow> = (0..1_200_i64).map(|v| pair(Some(1), v)).collect();
      let large_probe = vec![
        vec![pair(Some(1), 1_190)],
        vec![pair(Some(1), 1_200), pair(Some(2), 0)],
      ];
      let mut fanout_left = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Left,
        vec![large_build],
        large_probe,
        ty4.clone(),
      )));
      // Probe row (1, 1190) matches 1191..=1199 (9 rows); (1, 1200) fails all -> 1 NULL row; (2, 0) misses -> 1 NULL row.
      let fanout_rows = collect(&mut fanout_left).await?;
      assert_eq!(fanout_rows.len(), 11);

      // > DEFAULT_CHUNK_ROW_CNT probe rows batched across residual evaluations.
      let many_build = vec![vec![pair(Some(1), 10)]];
      let many_probe: Vec<DataRow> = (0..1_100_i64)
        .map(|i| pair(Some(1), if i % 2 == 0 { 5 } else { 15 }))
        .collect();
      let mut batched_semi = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Semi,
        many_build.clone(),
        vec![many_probe.clone()],
        ty2.clone(),
      )));
      assert_eq!(collect(&mut batched_semi).await?.len(), 550);
      let mut batched_left = PhysExec::HashJoin(Box::new(run_join(
        JoinKind::Left,
        many_build,
        vec![many_probe],
        ty4,
      )));
      assert_eq!(collect(&mut batched_left).await?.len(), 1_100);
      Ok::<(), Box<dyn error::Error>>(())
    }))?;
    Ok(())
  }
}
