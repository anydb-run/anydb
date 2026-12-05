//! `INSERT ... ON CONFLICT`, deferred AutoID, COPY and limit enforcement.

use std::{error, rc::Rc};

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind};
use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, SqlType, StorageTier, TableId,
  TenantId, TierPolicy, TimeoutBudget, TimeoutKind,
};
use anydb_catalog::{
  ColumnMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta, TenantMeta,
};
use anydb_exec::{
  AnalyzeExec, AutoIdCache, ConflictActionSpec, ConflictSpec, CopyCfg, CopyFormat, CopyFromExec,
  DataRow, DeleteCfg, DeleteExec, Error, ExecContext, InsertCfg, InsertExec, MergeActionSpec,
  MergeCfg, MergeExec, MergeWhen, PhysExec, Predicate, ReturningSpec, ScalarExpr, UpdateCfg,
  UpdateExec, ValuesExec, copy_to_text, decode_analyze_resp, deferred_auto_id, parse_copy,
  reject_copy_from_system, stats_key, validate_timeout_set,
};
use anydb_index::Handle;
use anydb_kv::{MockCluster, TxnCfg, TxnMode};
use anydb_plan::opt::AnalyzePlan;
use anydb_sql_dialect::NoopSysViewProvider;
use anydb_sql_ir::MergeMatch;
use anydb_store::{LockStrength, SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta() -> TableMeta {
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
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "seq", SqlType::Int8),
    ],
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn begin(cluster: &MockCluster, cfg: SqlTxnCfg) -> Result<SqlTxn, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(SqlTxn::begin_mock(cluster.clone(), codec, cfg).await?)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn insert_cfg(out_ty: Vec<SqlType>) -> InsertCfg {
  InsertCfg {
    col_li: vec![ColId::new(1), ColId::new(2)],
    table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
    handle_col: ColId::new(1),
    out_ty,
  }
}

#[test]
fn on_conflict_do_update_returning_old_and_new() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let conflict = ConflictSpec {
      action: ConflictActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Const(text("b")))],
        where_clause: None,
      },
      using_filter: None,
      check: None,
    };
    let returning = ReturningSpec {
      item_li: vec![
        ScalarExpr::Col(1),
        ScalarExpr::Col(1),
        ScalarExpr::Col(4),
        ScalarExpr::Col(4),
      ],
      old_new: true,
    };
    let mut exec = PhysExec::Insert(
      InsertExec::new(
        store,
        Rc::clone(&txn),
        input,
        insert_cfg(vec![
          SqlType::Text,
          SqlType::Text,
          SqlType::Text,
          SqlType::Text,
        ]),
      )?
      .with_conflict(conflict)
      .with_returning(returning),
    );
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let chunk = exec
      .next_chunk(&mut ctx)
      .await?
      .ok_or("missing returning")?;
    let row_li = chunk.into_row_li();
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[0][0], OwnedDatum::Null);
    assert_eq!(row_li[0][1], OwnedDatum::Null);
    assert_eq!(row_li[0][2], text("a"));
    assert_eq!(row_li[0][3], text("a"));
    assert_eq!(row_li[1][0], text("a"));
    assert_eq!(row_li[1][1], text("a"));
    assert_eq!(row_li[1][2], text("b"));
    assert_eq!(row_li[1][3], text("b"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_do_select_touches_a_row_twice() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), text("a")],
        vec![int(1), text("b")],
        vec![int(1), text("c")],
      ],
    )));
    let conflict = ConflictSpec {
      action: ConflictActionSpec::Select {
        lock: Some(LockStrength::Update),
        // The filter hides the row but the lock is still taken first.
        where_clause: Some(Predicate::eq_col(1, text("never"))),
      },
      using_filter: None,
      check: None,
    };
    let mut exec = PhysExec::Insert(
      InsertExec::new(store, Rc::clone(&txn), input, insert_cfg(Vec::new()))?
        .with_conflict(conflict),
    );
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let error = exec.next_chunk(&mut ctx).await.expect_err("second touch");
    assert_eq!(error.sqlstate(), "21000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn deferred_autoid_consumes_no_identifier_on_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), text("a")],
        vec![int(1), text("b")],
        vec![int(1), text("c")],
      ],
    )));
    let cache = AutoIdCache::mem(AutoIdCfg::default())?;
    let auto_id = deferred_auto_id(cache, AutoIdKey::new(1, 2, 4), AutoIdKind::Int8, 2, true);
    let conflict = ConflictSpec {
      action: ConflictActionSpec::Nothing,
      using_filter: None,
      check: None,
    };
    let exec = InsertExec::new(store, Rc::clone(&txn), input, insert_cfg(Vec::new()))?
      .with_conflict(conflict)
      .with_auto_id(auto_id);
    let fetch_cnt = exec.auto_id_fetch_cnt();
    let _ = fetch_cnt;
    let mut exec = PhysExec::Insert(exec);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    exec.next_chunk(&mut ctx).await?;
    let deferred_cnt = match &exec {
      PhysExec::Insert(inner) => inner.auto_id_fetch_cnt(),
      _ => 0,
    };
    assert_eq!(deferred_cnt, 1, "only the inserted row reserves a window");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copy_from_uses_pipelined_path_only_for_optimistic_txn() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1), ColId::new(2)],
      col_ty: vec![SqlType::Int8, SqlType::Text],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      handle_col: ColId::new(1),
    };
    let data = b"1\talpha\n2\tbeta\n".to_vec();
    let mut exec = CopyFromExec::new(store, Rc::clone(&txn), cfg.clone(), CopyFormat::Text, data);
    let mut ctx = ExecContext::new(TimeoutBudget::empty());
    let report = exec.run(&mut ctx).await?;
    assert!(report.pipelined);
    assert_eq!(report.row_cnt, 2);
    assert!(report.flush_cnt >= 1);

    let mut kv = TxnCfg::new();
    kv.mode = TxnMode::Pessimistic;
    let pessimistic = SqlTxnCfg {
      kv,
      ..SqlTxnCfg::new()
    };
    let txn = Rc::new(Mutex::new(begin(&cluster, pessimistic).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut exec = CopyFromExec::new(
      store,
      Rc::clone(&txn),
      cfg,
      CopyFormat::Text,
      b"3\tgamma\n".to_vec(),
    );
    let report = exec.run(&mut ctx).await?;
    assert!(!report.pipelined);
    assert_eq!(report.row_cnt, 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tenant_ceiling_rejects_child_set() {
  let mut tenant = TenantMeta::default();
  tenant.timeout_ceiling.statement_ms = 1_000;
  assert!(validate_timeout_set(TimeoutKind::Statement, 500, &tenant).is_ok());
  let error = validate_timeout_set(TimeoutKind::Statement, 2_000, &tenant).expect_err("ceiling");
  assert_eq!(error.sqlstate(), "42501");
  let zero = validate_timeout_set(TimeoutKind::Statement, 0, &tenant).expect_err("zero");
  assert_eq!(zero.sqlstate(), "42501");

  let error = reject_copy_from_system::<NoopSysViewProvider>(9005, "pg_billing_current", |_| {
    Err(Error::SysView {
      sqlstate: "42501",
      message: String::from("virtual system relations are read-only"),
    })
  })
  .expect_err("read-only");
  assert_eq!(error.sqlstate(), "42501");
}

fn table_meta_with(policy: TierPolicy) -> TableMeta {
  TableMeta {
    tier_policy: policy,
    ..table_meta()
  }
}

async fn collect(exec: &mut PhysExec) -> Result<Vec<DataRow>, Box<dyn error::Error>> {
  let mut ctx = ExecContext::new(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

async fn seed_row(
  store: &TableStore,
  txn: &mut SqlTxn,
  id: i64,
  name: &str,
  seq: i64,
) -> Result<(), Box<dyn error::Error>> {
  store.insert(
    txn,
    &Handle::Int(id),
    &[
      (ColId::new(1), int(id)),
      (ColId::new(2), text(name)),
      (ColId::new(3), int(seq)),
    ],
  )?;
  Ok(())
}

#[test]
fn update_streams_returning_with_old_and_new() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    seed_row(&store, &mut txn, 2, "beta", 0).await?;
    let txn = Rc::new(Mutex::new(txn));

    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("alpha"), int(0)],
        vec![int(2), text("beta"), int(0)],
      ],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      handle_col: ColId::new(1),
      out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Text],
    };
    let exec = UpdateExec::new(store, Rc::clone(&txn), input, cfg)?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("updated")))])
      .with_returning(ReturningSpec {
        item_li: vec![
          ScalarExpr::Col(0),
          ScalarExpr::Col(1),
          ScalarExpr::Col(3),
          ScalarExpr::Col(4),
        ],
        old_new: true,
      });
    let mut exec = PhysExec::Update(exec);
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(
      row_li[0],
      vec![int(1), text("alpha"), int(1), text("updated")]
    );
    assert_eq!(
      row_li[1],
      vec![int(2), text("beta"), int(2), text("updated")]
    );

    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let values = read_store
      .get(
        &mut txn,
        &Handle::Int(1),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(values[1].1, text("updated"));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_rejects_duplicate_target_and_existing_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    seed_row(&store, &mut txn, 2, "beta", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let cfg = || UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      handle_col: ColId::new(1),
      out_ty: Vec::new(),
    };

    let duplicate = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("alpha"), int(0)],
        vec![int(1), text("alpha"), int(0)],
      ],
    )));
    let mut exec = PhysExec::Update(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        duplicate,
        cfg(),
      )?
      .with_assignment_li(vec![(2, ScalarExpr::Const(int(1)))]),
    );
    let error = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await
      .expect_err("duplicate target");
    assert_eq!(error.sqlstate(), "21000");

    let move_handle = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("alpha"), int(0)]],
    )));
    let mut exec = PhysExec::Update(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        txn,
        move_handle,
        cfg(),
      )?
      .with_assignment_li(vec![(0, ScalarExpr::Const(int(2)))]),
    );
    let error = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await
      .expect_err("existing handle");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_partial_projection_keeps_unprojected_column() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 7).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2)],
      handle_col: ColId::new(1),
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Update(
      UpdateExec::new(
        TableStore::new(table_meta(), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("updated")))]),
    );
    exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await?;
    let read_store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut txn = txn.lock().await;
    let values = read_store
      .get(
        &mut txn,
        &Handle::Int(1),
        &[ColId::new(1), ColId::new(2), ColId::new(3)],
      )
      .await?
      .ok_or("updated row missing")?;
    assert_eq!(values[1].1, text("updated"));
    assert_eq!(values[2].1, int(7));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_streams_returning_and_rejects_read_only_tier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("alpha"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      handle_col: ColId::new(1),
      out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Text],
    };
    let exec = DeleteExec::new(store, Rc::clone(&txn), input, cfg).with_returning(ReturningSpec {
      item_li: vec![
        ScalarExpr::Col(0),
        ScalarExpr::Col(1),
        ScalarExpr::Col(3),
        ScalarExpr::Col(4),
      ],
      old_new: true,
    });
    let mut exec = PhysExec::Delete(exec);
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(
      row_li[0],
      vec![int(1), text("alpha"), OwnedDatum::Null, OwnedDatum::Null]
    );
    {
      let read_store = TableStore::new(table_meta(), ColId::new(1))?;
      let mut txn = txn.lock().await;
      let values = read_store
        .get(
          &mut txn,
          &Handle::Int(1),
          &[ColId::new(1), ColId::new(2), ColId::new(3)],
        )
        .await?;
      assert!(values.is_none());
    }

    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let read_only = table_meta_with(TierPolicy {
      tier: StorageTier::Cold,
      ..TierPolicy::HOT_ONLY
    });
    let store = TableStore::new(read_only, ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("alpha"), int(0)]],
    )));
    let cfg = DeleteCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      handle_col: ColId::new(1),
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Delete(DeleteExec::new(store, txn, input, cfg));
    let error = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await
      .expect_err("read-only tier");
    assert_eq!(error.sqlstate(), "25006");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn merge_cfg() -> MergeCfg {
  MergeCfg {
    target_projection: vec![ColId::new(1), ColId::new(2)],
    target_handle_col: ColId::new(1),
    out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8, SqlType::Text],
  }
}

fn merge_when_update_insert() -> Vec<MergeWhen> {
  vec![
    MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Col(3))],
      },
    },
    MergeWhen {
      matched: MergeMatch::NotMatchedByTarget,
      condition: None,
      using_filter: None,
      check: None,
      action: MergeActionSpec::Insert {
        col_li: vec![0, 1],
        value_li: vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      },
    },
  ]
}

#[test]
fn merge_updates_inserts_and_reports_cardinality() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    seed_row(&store, &mut txn, 2, "beta", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")], vec![int(2), text("beta")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![
        vec![int(1), text("A")],
        vec![int(2), text("B")],
        vec![int(3), text("C")],
      ],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let exec = MergeExec::new(store, Rc::clone(&txn), target, source, on, merge_cfg())
      .with_when_li(merge_when_update_insert())
      .with_returning(ReturningSpec {
        item_li: vec![
          ScalarExpr::Col(0),
          ScalarExpr::Col(1),
          ScalarExpr::Col(2),
          ScalarExpr::Col(3),
        ],
        old_new: true,
      });
    let mut exec = PhysExec::Merge(Box::new(exec));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(row_li[0], vec![int(1), text("alpha"), int(1), text("A")]);
    assert_eq!(row_li[1], vec![int(2), text("beta"), int(2), text("B")]);
    assert_eq!(
      row_li[2],
      vec![OwnedDatum::Null, OwnedDatum::Null, int(3), text("C")]
    );
    {
      let read_store = TableStore::new(table_meta(), ColId::new(1))?;
      let mut txn = txn.lock().await;
      let values = read_store
        .get(
          &mut txn,
          &Handle::Int(3),
          &[ColId::new(1), ColId::new(2), ColId::new(3)],
        )
        .await?
        .ok_or("merged row missing")?;
      assert_eq!(values[1].1, text("C"));
    }

    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("A")], vec![int(1), text("B")]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(store, txn, target, source, on, merge_cfg())
        .with_when_li(merge_when_update_insert()),
    ));
    let error = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await
      .expect_err("cardinality violation");
    assert_eq!(error.sqlstate(), "21000");
    assert_eq!(
      error.to_string(),
      "MERGE command cannot affect row a second time"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_matched_delete_returns_the_old_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "alpha", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("alpha")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8],
      vec![vec![int(1)]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: None,
      check: None,
      action: MergeActionSpec::Delete,
    }];
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(store, Rc::clone(&txn), target, source, on, merge_cfg())
        .with_when_li(when)
        .with_returning(ReturningSpec {
          item_li: vec![
            ScalarExpr::Col(0),
            ScalarExpr::Col(1),
            ScalarExpr::Col(2),
            ScalarExpr::Col(3),
          ],
          old_new: true,
        }),
    ));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(
      row_li[0],
      vec![int(1), text("alpha"), OwnedDatum::Null, OwnedDatum::Null]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_when_enforces_per_branch_using_and_check_rls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "secret", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let target = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("secret")]],
    )));
    let source = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("public")]],
    )));
    let on = Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Col(2));
    let when = vec![MergeWhen {
      matched: MergeMatch::Matched,
      condition: None,
      using_filter: Some(Predicate::Eq(
        ScalarExpr::Col(1),
        ScalarExpr::Const(text("public")),
      )),
      check: None,
      action: MergeActionSpec::Update {
        set_li: vec![(1, ScalarExpr::Col(3))],
      },
    }];
    let mut exec = PhysExec::Merge(Box::new(
      MergeExec::new(store, txn, target, source, on, merge_cfg()).with_when_li(when),
    ));
    let err = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await
      .expect_err("per-branch USING failure must return PolicyViolation");
    assert_eq!(err.sqlstate(), "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn analyze_builds_internal_request_and_publishes_sys_stats() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    for (id, name) in [(1, "alpha"), (2, "beta"), (3, "alpha")] {
      seed_row(&store, &mut txn, id, name, 0).await?;
    }
    let txn = Rc::new(Mutex::new(txn));
    let plan = AnalyzePlan::column(
      1024,
      vec![ColId::new(2)],
      ColId::new(1),
      100,
      vec![SqlType::Text],
    );
    let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(store, Rc::clone(&txn), plan)));
    let chunk = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await?;
    assert!(chunk.is_none());

    let PhysExec::Analyze(analyze) = &exec else {
      return Err("wrong operator".into());
    };
    assert_eq!(analyze.request_source(), "internal_stats");
    assert_eq!(analyze.req_type(), 104);
    assert!(analyze.not_fill_cache());
    let request = analyze.last_request().ok_or("missing request")?;
    assert!(request.start_ts_fallback > 0);
    assert_eq!(request.tp, 1);
    let col_req = request.col_req.as_ref().ok_or("missing column request")?;
    assert_eq!(col_req.column_info_li.len(), 1);
    assert_eq!(col_req.column_info_li[0].column_id, 2);
    assert_eq!(col_req.primary_column_id_li, vec![1]);
    assert_eq!(col_req.sample_size, 100);
    let resp = analyze.last_resp().ok_or("missing response")?;
    assert_eq!(resp.row_cnt, 3);
    assert_eq!(resp.column_li[0].ndv, 2);
    assert!(resp.column_li[0].sketch.is_some());

    let key = stats_key(TenantId::new(1), DatabaseId::new(2), 1024, 2);
    let raw = {
      let mut txn = txn.lock().await;
      txn.get(&key).await?
    }
    .ok_or("missing SYS_STATS row")?;
    let decoded = decode_analyze_resp(&raw)?;
    assert_eq!(decoded.table_id, 1024);
    assert_eq!(decoded.column_li[0].column_id, 2);
    assert_eq!(decoded.column_li[0].row_cnt, 3);
    assert_eq!(decoded.column_li[0].null_cnt, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn insert_fills_omitted_columns_from_the_catalog_default() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let mut meta = table_meta();
    meta.column_li[2] = ColumnMeta {
      default_val: Some(int(42)),
      ..meta.column_li[2].clone()
    };
    let store = TableStore::new(meta, ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")]],
    )));
    let mut exec = PhysExec::Insert(
      InsertExec::new(
        store,
        Rc::clone(&txn),
        input,
        insert_cfg(vec![SqlType::Int8]),
      )?
      .with_returning(ReturningSpec {
        item_li: vec![ScalarExpr::Col(2)],
        old_new: false,
      }),
    );
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![vec![int(42)]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn insert_detects_secondary_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut index = IndexMeta::new(
      IndexId::new(1),
      "uq_name",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let mut meta = table_meta();
    meta.index_li = vec![index];
    let store = TableStore::new(meta, ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "x", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(2), text("x")]],
    )));
    let mut exec = PhysExec::Insert(
      InsertExec::new(
        TableStore::new(meta_from(1), ColId::new(1))?,
        Rc::clone(&txn),
        input,
        insert_cfg(Vec::new()),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Nothing,
        using_filter: None,
        check: None,
      }),
    );
    assert!(
      exec
        .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
        .await?
        .is_none()
    );

    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(3), text("x")]],
    )));
    let mut exec = PhysExec::Insert(InsertExec::new(
      TableStore::new(meta_with_unique(), ColId::new(1))?,
      txn,
      input,
      insert_cfg(Vec::new()),
    )?);
    let error = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await
      .expect_err("unique conflict");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn meta_from(_id: i64) -> TableMeta {
  let mut index = IndexMeta::new(
    IndexId::new(1),
    "uq_name",
    FIRST_USER_OID + 1,
    vec![ColId::new(2)],
  );
  index.unique = true;
  let mut meta = table_meta();
  meta.index_li = vec![index];
  meta
}

fn meta_with_unique() -> TableMeta {
  meta_from(0)
}

#[test]
fn on_conflict_do_select_supports_share_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(
      InsertExec::new(store, txn, input, insert_cfg(vec![SqlType::Int8]))?
        .with_conflict(ConflictSpec {
          action: ConflictActionSpec::Select {
            lock: Some(LockStrength::Share),
            where_clause: None,
          },
          using_filter: None,
          check: None,
        })
        .with_returning(ReturningSpec {
          item_li: vec![ScalarExpr::Col(0)],
          old_new: false,
        }),
    );
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[1], vec![int(1)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copy_csv_handles_multiline_and_doubled_quote() -> TestResult {
  let data = b"1,\"hello\nworld\"\n2,\"a\"\"b\"\n";
  let row_li = parse_copy(data, CopyFormat::Csv, &[SqlType::Int8, SqlType::Text])?;
  assert_eq!(row_li.len(), 2);
  assert_eq!(row_li[0][1], text("hello\nworld"));
  assert_eq!(row_li[1][1], text("a\"b"));
  Ok(())
}

#[test]
fn copy_to_text_escapes_and_formats_datums() {
  use anydb_base::PgNumeric;
  let row_li = vec![vec![
    int(1),
    OwnedDatum::Null,
    text("a\tb\\c"),
    OwnedDatum::Numeric(PgNumeric::finite("1.5".parse().expect("decimal"))),
    OwnedDatum::Bool(true),
  ]];
  let text = copy_to_text(&row_li, '\t');
  assert_eq!(text, "1\t\\N\ta\\tb\\\\c\t1.5\tt\n");
}

#[test]
fn copy_rejects_invalid_utf8_instead_of_truncating() {
  let error = parse_copy(
    b"1,\xff\n",
    CopyFormat::Csv,
    &[SqlType::Int8, SqlType::Text],
  )
  .expect_err("invalid utf-8");
  assert!(error.to_string().contains("UTF-8"));
}

#[test]
fn deferred_autoid_rebase_uses_the_explicit_identifier() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cache = AutoIdCache::mem(AutoIdCfg::default())?;
    let auto_id = deferred_auto_id(cache, AutoIdKey::new(1, 2, 4), AutoIdKind::Int4, 2, false);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![
        vec![int(1), text("a"), int(10)],
        vec![int(2), text("b"), OwnedDatum::Null],
      ],
    )));
    let cfg = InsertCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      handle_col: ColId::new(1),
      out_ty: Vec::new(),
    };
    let mut exec =
      PhysExec::Insert(InsertExec::new(store, Rc::clone(&txn), input, cfg)?.with_auto_id(auto_id));
    exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await?;
    let mut txn_guard = txn.lock().await;
    let row = TableStore::new(table_meta(), ColId::new(1))?
      .get(&mut txn_guard, &Handle::Int(2), &[ColId::new(3)])
      .await
      .map_err(|err| format!("{err:?}"))?
      .ok_or("missing second row")?;
    let Some((_, OwnedDatum::Int8(seq))) = row.first() else {
      return Err("missing sequence value".into());
    };
    assert_eq!(
      *seq, 11,
      "the explicit 10 advances the watermark exactly once"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn explicit_int4_maximum_does_not_overflow_the_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cache = AutoIdCache::mem(AutoIdCfg::default())?;
    let auto_id = deferred_auto_id(cache, AutoIdKey::new(1, 2, 4), AutoIdKind::Int4, 2, false);
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("a"), int(i64::from(i32::MAX))]],
    )));
    let mut exec = PhysExec::Insert(
      InsertExec::new(store, txn, input, insert_cfg(Vec::new()))?.with_auto_id(auto_id),
    );
    exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_do_update_reads_the_excluded_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(
      InsertExec::new(
        store,
        Rc::clone(&txn),
        input,
        insert_cfg(vec![SqlType::Text]),
      )?
      .with_conflict(ConflictSpec {
        action: ConflictActionSpec::Update {
          // `excluded.name` sits one target width after the existing row.
          set_li: vec![(1, ScalarExpr::Col(4))],
          where_clause: None,
        },
        using_filter: None,
        check: None,
      })
      .with_returning(ReturningSpec {
        item_li: vec![ScalarExpr::Col(1)],
        old_new: false,
      }),
    );
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li, vec![vec![text("a")], vec![text("b")]]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn update_detects_secondary_unique_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(meta_with_unique(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "x", 0).await?;
    seed_row(&store, &mut txn, 2, "y", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("x"), int(0)]],
    )));
    let cfg = UpdateCfg {
      projection: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      handle_col: ColId::new(1),
      out_ty: Vec::new(),
    };
    let mut exec = PhysExec::Update(
      UpdateExec::new(
        TableStore::new(meta_with_unique(), ColId::new(1))?,
        txn,
        input,
        cfg,
      )?
      .with_assignment_li(vec![(1, ScalarExpr::Const(text("y")))]),
    );
    let error = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await
      .expect_err("secondary unique conflict");
    assert_eq!(error.sqlstate(), "23505");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn on_conflict_do_update_enforces_with_check() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster, SqlTxnCfg::new()).await?));
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(1), text("a")], vec![int(1), text("b")]],
    )));
    let mut exec = PhysExec::Insert(
      InsertExec::new(store, txn, input, insert_cfg(Vec::new()))?.with_conflict(ConflictSpec {
        action: ConflictActionSpec::Update {
          set_li: vec![(1, ScalarExpr::Col(4))],
          where_clause: None,
        },
        using_filter: None,
        check: Some(Predicate::eq_col(1, text("allowed"))),
      }),
    );
    let error = exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await
      .expect_err("WITH CHECK rejects the new row");
    assert_eq!(error.sqlstate(), "42501");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn analyze_index_samples_the_index_prefix() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let mut index = IndexMeta::new(
      IndexId::new(1),
      "idx_name",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    index.unique = false;
    let mut meta = table_meta();
    meta.index_li = vec![index];
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    seed_row(&store, &mut txn, 1, "x", 0).await?;
    seed_row(&store, &mut txn, 2, "y", 0).await?;
    seed_row(&store, &mut txn, 3, "x", 0).await?;
    let txn = Rc::new(Mutex::new(txn));
    let plan = AnalyzePlan::index(1024, 1, vec![ColId::new(2)], 100, vec![SqlType::Text]);
    let mut exec = PhysExec::Analyze(Box::new(AnalyzeExec::new(
      TableStore::new(meta, ColId::new(1))?,
      Rc::clone(&txn),
      plan,
    )));
    exec
      .next_chunk(&mut ExecContext::new(TimeoutBudget::empty()))
      .await?;
    let PhysExec::Analyze(analyze) = &exec else {
      return Err("wrong operator".into());
    };
    let resp = analyze.last_resp().ok_or("missing response")?;
    assert_eq!(resp.row_cnt, 3);
    assert_eq!(resp.column_li[0].ndv, 2);
    assert_eq!(
      resp.column_li[0].mcv_li.first().map(|item| item.0.as_str()),
      Some("x")
    );
    assert_eq!(resp.column_li[0].mcv_li.first().map(|item| item.1), Some(2));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
