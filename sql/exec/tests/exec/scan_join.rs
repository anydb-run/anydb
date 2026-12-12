use core::num::NonZeroU32;
use anydb_plan::SystemColumn;

#[test]
fn pk_lookup_join_exec_handles_single_null_swap_and_residuals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta();
    meta.constraint_li = vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "pk_users".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      expr_raw: None,
    }];
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "alice"), (2, "bob"), (3, "carol")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let outer = value_exec(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Int8(2)],
        vec![OwnedDatum::Null],
        vec![OwnedDatum::Int8(999)],
        vec![OwnedDatum::Int8(1)],
      ],
    );
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn,
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: Some(Predicate::Ne(
          ScalarExpr::Col(0),
          ScalarExpr::Const(OwnedDatum::Int8(2)),
        )),
        join_residual: None,
        swap_output: true,
        left_join: false,
        inner_width: 2,
        out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      },
    )));
    assert_eq!(exec.name(), "PkLookupJoin");
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Int8(1),
        OwnedDatum::Text("alice".into()),
        OwnedDatum::Int8(1),
      ]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_scan_two_phase_late_materialization_and_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "keep_a"), (2, "drop"), (3, "keep_b"), (4, "keep_c")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let scan = TableScanExec::new(
      store,
      txn,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_filter_slot_li(vec![0])
    .with_residual(Predicate::Ge(
      ScalarExpr::Col(0),
      ScalarExpr::Const(OwnedDatum::Int8(3)),
    ))
    .with_limit(1);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Table(scan)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![vec![OwnedDatum::Int8(3), OwnedDatum::Text("keep_b".into())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pk_lookup_left_join_keeps_unmatched_outer_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta();
    meta.constraint_li = vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).expect("non-zero test OID"),
      name: "pk_users".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      expr_raw: None,
    }];
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    for (id, name) in [(1_i64, "alice"), (2, "bob")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    txn.commit().await?;

    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let outer = value_exec(
      vec![SqlType::Int8],
      vec![
        vec![OwnedDatum::Int8(1)],
        vec![OwnedDatum::Int8(3)],
        vec![OwnedDatum::Int8(2)],
      ],
    );
    let mut exec = PhysExec::PkLookupJoin(Box::new(PkLookupJoinExec::new(
      outer,
      store,
      txn,
      PkLookupJoinCfg {
        projection: vec![ColId::new(1), ColId::new(2)],
        pk_source_li: vec![PkKeySource::OuterCol(0)],
        inner_scan_residual: None,
        inner_right_residual: None,
        join_residual: None,
        swap_output: false,
        left_join: true,
        inner_width: 2,
        out_ty: vec![SqlType::Int8, SqlType::Int8, SqlType::Text],
      },
    )));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![
          OwnedDatum::Int8(1),
          OwnedDatum::Int8(1),
          OwnedDatum::Text("alice".into()),
        ],
        vec![OwnedDatum::Int8(3), OwnedDatum::Null, OwnedDatum::Null],
        vec![
          OwnedDatum::Int8(2),
          OwnedDatum::Int8(2),
          OwnedDatum::Text("bob".into()),
        ],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

