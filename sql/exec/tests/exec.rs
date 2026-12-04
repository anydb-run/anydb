//! End-to-end executor behaviour over the deterministic mock cluster.

use std::{
  cmp::Ordering,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  ColId, DatabaseId, IndexId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TenantId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, Error, ExecContext, ExecutorMeta, FilterExec, HashJoinExec,
  IndexLookUpExec, JoinKind, LimitExec, MergeJoinExec, PhysExec, PkKeySource, PkLookupJoinCfg,
  PkLookupJoinExec, PointGetExec, Predicate, ProjectExec, SampleMethod, ScalarExpr, ScanExec,
  SortKeySpec, SortedExec, TableSampleExec, TableScanExec, TiKvDagExec, ValuesExec, cmp_datum,
  cmp_row, decode_response, decode_response_with_default,
};
use anydb_index::Handle;
use anydb_kv::{
  CoprRow, CoprValue, DagPlan, KvBackend, LocalRegionCache, MockCluster, MockTiKvClient,
};
use anydb_kv_proto::tipb;
use anydb_parser::{NullOrder, SortDir};
use anydb_plan::AggFunc;
use anydb_store::{LockStrength, LockWaitPolicy, SqlTxn, SqlTxnCfg, TableStore, TxnStateTag};
use anydb_tuple::KeyDatum;
use hio::{
  MockRuntime,
  sync::{AbortSource, Mutex},
};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

fn ctx() -> ExecContext {
  ExecContext::new(TimeoutBudget::empty())
}

fn values(ty: Vec<SqlType>, rows: Vec<DataRow>) -> Box<PhysExec> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, rows)))
}

fn int(row: &[i64]) -> Vec<OwnedDatum> {
  row.iter().map(|value| OwnedDatum::Int8(*value)).collect()
}

async fn collect(exec: &mut PhysExec) -> Result<Vec<DataRow>, Error> {
  let mut ctx = ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.into_row_li());
  }
  Ok(out)
}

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

#[test]
fn enum_dispatch_pipeline_filter_limit_and_portal() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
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
    assert_eq!(first.value(0, 0), Some(&OwnedDatum::Int8(0)));
    let exhausted = portal.pull_portal(&mut context).await?;
    assert!(exhausted.is_none());
    context.resume(Some(10));
    let second = portal
      .pull_portal(&mut context)
      .await?
      .ok_or("missing resumed batch")?;
    assert_eq!(second.value(0, 0), Some(&OwnedDatum::Int8(1)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn abort_token_and_failed_txn_state_map_to_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    source.abort();
    let mut context = ctx().with_abort(source.token());
    let mut exec = PhysExec::Values(ValuesExec::new(vec![SqlType::Int8], vec![int(&[1])]));
    let error = exec.next_chunk(&mut context).await.expect_err("canceled");
    assert_eq!(error.sqlstate(), "57014");

    let past = Instant::now() - Duration::from_millis(1);
    let mut context = ExecContext::new(TimeoutBudget::new(Some(past), None, None));
    let mut exec = PhysExec::Values(ValuesExec::new(vec![SqlType::Int8], vec![int(&[1])]));
    let error = exec.next_chunk(&mut context).await.expect_err("timeout");
    assert_eq!(error.sqlstate(), "57014");

    let error = Error::ensure_active(TxnStateTag::Failed).expect_err("failed");
    assert_eq!(error.sqlstate(), "25P02");
    let error = Error::from_state_char('E').expect_err("failed");
    assert_eq!(error.sqlstate(), "25P02");
    assert!(Error::from_state_char('T').is_ok());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn point_get_reads_rows_and_applies_residual_selection() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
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
    let txn = Rc::new(Mutex::new(txn));
    let exec = PointGetExec::new(
      store,
      Rc::clone(&txn),
      vec![Handle::Int(1), Handle::Int(2)],
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_residual(Predicate::eq_col(1, OwnedDatum::Text("alpha".into())))
    .with_lock(LockStrength::Update, LockWaitPolicy::Wait);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Point(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0][0], OwnedDatum::Int8(1));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tikv_dag_pull_returns_seeded_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1024,
      vec![
        CoprRow::new(
          Vec::new(),
          vec![CoprValue::Int(1), CoprValue::Text("a".into())],
        ),
        CoprRow::new(
          Vec::new(),
          vec![CoprValue::Int(2), CoprValue::Text("b".into())],
        ),
      ],
    );
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let plan = DagPlan::table_scan(1024, Vec::new());
    let exec = TiKvDagExec::new(
      KvBackend::Mock(client),
      plan,
      Vec::new(),
      Vec::new(),
      cluster.tso_one(),
      vec![SqlType::Int8, SqlType::Text],
    );
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Dag(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 2);
    assert_eq!(row_li[1][1], OwnedDatum::Text("b".into()));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn datum_encode(value: i64, out: &mut Vec<u8>) -> Result<(), Box<dyn error::Error>> {
  anydb_tuple::encode_key(&KeyDatum::Int(value), out)?;
  Ok(())
}

#[test]
fn select_response_decodes_default_and_chunk_rows() -> TestResult {
  let field_li = vec![
    anydb_kv::field_type(SqlType::Int8),
    anydb_kv::field_type(SqlType::Int8),
  ];
  let out_ty = vec![SqlType::Int8, SqlType::Int8];

  let mut default_row = Vec::new();
  datum_encode(7, &mut default_row)?;
  datum_encode(8, &mut default_row)?;
  let response = tipb::SelectResponse {
    encode_type: tipb::EncodeType::TypeDefault as i32,
    chunk_li: vec![tipb::Chunk {
      row_data: default_row,
      row_meta_li: Vec::new(),
    }],
    ..Default::default()
  };
  let row_li = anydb_exec::decode_response(&response.encode_to_vec(), &field_li, &out_ty)?;
  assert_eq!(row_li, vec![int(&[7, 8])]);

  let mut chunk_row = Vec::new();
  for value in [11_i64, 12] {
    chunk_row.extend_from_slice(&1_u32.to_le_bytes());
    chunk_row.extend_from_slice(&0_u32.to_le_bytes());
    chunk_row.extend_from_slice(&value.to_le_bytes());
  }
  let response = tipb::SelectResponse {
    encode_type: tipb::EncodeType::TypeChunk as i32,
    chunk_li: vec![tipb::Chunk {
      row_data: chunk_row,
      row_meta_li: Vec::new(),
    }],
    ..Default::default()
  };
  let row_li = anydb_exec::decode_response(&response.encode_to_vec(), &field_li, &out_ty)?;
  assert_eq!(row_li, vec![int(&[11, 12])]);
  Ok(())
}

#[test]
fn hash_join_supports_every_kind_and_not_in_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let build = vec![int(&[2]), int(&[3]), int(&[4])];
    let probe = vec![int(&[1]), int(&[2]), int(&[3])];
    for (kind, width, expected) in [
      (JoinKind::Inner, 2, 2),
      (JoinKind::Left, 2, 3),
      (JoinKind::Right, 2, 3),
      (JoinKind::Full, 2, 4),
      (JoinKind::Semi, 1, 2),
      (JoinKind::Anti, 1, 1),
      (JoinKind::AntiNullAware, 1, 1),
    ] {
      let exec = HashJoinExec::new(
        values(vec![SqlType::Int8], build.clone()),
        values(vec![SqlType::Int8], probe.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; width],
      );
      let mut exec = PhysExec::HashJoin(exec);
      let row_li = collect(&mut exec).await?;
      assert_eq!(row_li.len(), expected, "join kind {kind:?}");
    }
    let null_build = vec![int(&[2]), vec![OwnedDatum::Null]];
    let exec = HashJoinExec::new(
      values(vec![SqlType::Int8], null_build),
      values(vec![SqlType::Int8], probe),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(exec);
    assert!(collect(&mut exec).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_join_and_external_sort_are_ordered() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let left = values(vec![SqlType::Int8], vec![int(&[3]), int(&[1]), int(&[2])]);
    let right = values(vec![SqlType::Int8], vec![int(&[2]), int(&[3]), int(&[4])]);
    let exec = MergeJoinExec::new(
      left,
      right,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::MergeJoin(exec);
    assert_eq!(collect(&mut exec).await?.len(), 2);

    let input = values(
      vec![SqlType::Int8],
      vec![int(&[9]), int(&[1]), int(&[5]), int(&[3])],
    );
    let mut sorted = PhysExec::Sort(
      SortedExec::new(
        input,
        vec![SqlType::Int8],
        vec![SortKeySpec {
          col: 0,
          dir: SortDir::Asc,
          null_order: NullOrder::Last,
        }],
      )
      .with_work_mem(1),
    );
    let row_li = collect(&mut sorted).await?;
    assert_eq!(row_li, vec![int(&[1]), int(&[3]), int(&[5]), int(&[9])]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn index_lookup_streams_index_pages_and_applies_residual() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let index = IndexMeta::new(
      IndexId::new(1),
      "idx_name",
      FIRST_USER_OID + 1,
      vec![ColId::new(2)],
    );
    let mut meta = table_meta();
    meta.index_li = vec![index.clone()];
    let store = TableStore::new(meta, ColId::new(1))?;
    for (id, name) in [(1, "delta"), (2, "alpha"), (3, "charlie"), (4, "bravo")] {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text(name.into())),
        ],
      )?;
    }
    let txn = Rc::new(Mutex::new(txn));
    let exec = IndexLookUpExec::from_index(
      store,
      txn,
      index,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )?
    .with_residual(Predicate::Ne(
      ScalarExpr::Col(1),
      ScalarExpr::Const(OwnedDatum::Text("charlie".into())),
    ))
    .with_batch_size(2)
    .with_index_page(1, 2);
    let mut exec = PhysExec::Scan(Box::new(ScanExec::IndexLookUp(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(
      row_li,
      vec![
        vec![OwnedDatum::Int8(2), OwnedDatum::Text("alpha".into())],
        vec![OwnedDatum::Int8(4), OwnedDatum::Text("bravo".into())],
        vec![OwnedDatum::Int8(1), OwnedDatum::Text("delta".into())],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_sample_regions_reads_one_row_per_region() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut txn = begin(&cluster, SqlTxnCfg::new()).await?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    for id in 1..=3 {
      store.insert(
        &mut txn,
        &Handle::Int(id),
        &[
          (ColId::new(1), OwnedDatum::Int8(id)),
          (ColId::new(2), OwnedDatum::Text("row".into())),
        ],
      )?;
    }
    let split_two = codec.pack_key(&store.row_key(&Handle::Int(2)));
    let split_three = codec.pack_key(&store.row_key(&Handle::Int(3)));
    cluster.split_region(&split_two);
    cluster.split_region(&split_three);
    let mut cache = LocalRegionCache::default();
    cluster.fill_cache(&mut cache);
    let txn = Rc::new(Mutex::new(txn));
    let exec = TableSampleExec::new(
      store,
      txn,
      SampleMethod::Regions,
      vec![ColId::new(1), ColId::new(2)],
      vec![SqlType::Int8, SqlType::Text],
    )
    .with_region_cache(&cache, &codec)?;
    let mut exec = PhysExec::Scan(Box::new(ScanExec::Sample(exec)));
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 3);
    assert_eq!(
      row_li[0],
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("row".into())]
    );
    assert_eq!(
      row_li[1],
      vec![OwnedDatum::Int8(2), OwnedDatum::Text("row".into())]
    );
    assert_eq!(
      row_li[2],
      vec![OwnedDatum::Int8(3), OwnedDatum::Text("row".into())]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn portal_limit_is_root_only_above_project_and_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = values(
      vec![SqlType::Int8],
      (0..6).map(|value| int(&[value])).collect(),
    );
    let project = Box::new(PhysExec::Project(ProjectExec::new(
      input,
      vec![ScalarExpr::Col(0)],
      vec![SqlType::Int8],
    )));
    let filter = Box::new(PhysExec::Filter(FilterExec::new(
      project,
      Predicate::Ge(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(0))),
      vec![SqlType::Int8],
    )));
    let mut exec = PhysExec::Limit(LimitExec::new(filter, vec![SqlType::Int8], 6, 0));
    let mut context = ctx().with_max_row(Some(2));
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.pull_portal(&mut context).await? {
      row_li.extend(chunk.into_row_li());
      if context.suspended {
        context.resume(Some(2));
      }
    }
    assert_eq!(row_li.len(), 6);
    assert_eq!(row_li[0], int(&[0]));
    assert_eq!(row_li[5], int(&[5]));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_join_empty_build_pads_left_and_keeps_anti_null() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let probe = vec![vec![OwnedDatum::Null], int(&[1])];
    for (kind, width) in [
      (JoinKind::Left, 2),
      (JoinKind::Anti, 1),
      (JoinKind::AntiNullAware, 1),
    ] {
      let exec = HashJoinExec::new(
        values(vec![SqlType::Int8], Vec::new()),
        values(vec![SqlType::Int8], probe.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; width],
      );
      let mut exec = PhysExec::HashJoin(exec);
      let row_li = collect(&mut exec).await?;
      assert_eq!(row_li.len(), 2, "join kind {kind:?}");
      if kind == JoinKind::Left {
        assert_eq!(row_li[0], vec![OwnedDatum::Null, OwnedDatum::Null]);
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_join_null_keys_never_match() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let exec = MergeJoinExec::new(
      values(vec![SqlType::Int8], vec![vec![OwnedDatum::Null], int(&[1])]),
      values(vec![SqlType::Int8], vec![vec![OwnedDatum::Null], int(&[1])]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Int8],
    );
    let mut exec = PhysExec::MergeJoin(exec);
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0], int(&[1, 1]));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn descending_default_null_order_places_nulls_first() {
  let key = [SortKeySpec {
    col: 0,
    dir: SortDir::Desc,
    null_order: NullOrder::Default,
  }];
  assert_eq!(
    cmp_row(&[OwnedDatum::Null], &[OwnedDatum::Int8(1)], &key),
    Ordering::Less
  );
}

#[test]
fn cross_width_integer_comparison_is_exact() {
  assert_eq!(
    cmp_datum(&OwnedDatum::Int2(-1), &OwnedDatum::Uint4(1)),
    Ordering::Less
  );
  assert_eq!(
    cmp_datum(&OwnedDatum::Uint8(u64::MAX), &OwnedDatum::Int8(i64::MAX)),
    Ordering::Greater
  );
  assert_eq!(
    cmp_datum(&OwnedDatum::Uint1(0), &OwnedDatum::Int8(-1)),
    Ordering::Greater
  );
}

#[test]
fn dag_default_backfill_and_decimal_conversion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let field_li = vec![anydb_kv::field_type(SqlType::Int8)];
    let out_ty = vec![SqlType::Int8, SqlType::Text];
    let mut raw = Vec::new();
    datum_encode(7, &mut raw)?;
    let response = tipb::SelectResponse {
      encode_type: tipb::EncodeType::TypeDefault as i32,
      chunk_li: vec![tipb::Chunk {
        row_data: raw,
        row_meta_li: Vec::new(),
      }],
      ..Default::default()
    };
    let row_li = decode_response_with_default(
      &response.encode_to_vec(),
      &field_li,
      &out_ty,
      &[None, Some(OwnedDatum::Text("default".into()))],
    )?;
    assert_eq!(
      row_li,
      vec![vec![
        OwnedDatum::Int8(7),
        OwnedDatum::Text("default".into())
      ]]
    );

    let field_li = vec![anydb_kv::field_type(SqlType::Numeric)];
    let mut raw = Vec::new();
    anydb_tuple::encode_key(&KeyDatum::Decimal(&[2, 1, 0x81, 0x05]), &mut raw)?;
    let response = tipb::SelectResponse {
      encode_type: tipb::EncodeType::TypeDefault as i32,
      chunk_li: vec![tipb::Chunk {
        row_data: raw,
        row_meta_li: Vec::new(),
      }],
      ..Default::default()
    };
    let row_li = decode_response(&response.encode_to_vec(), &field_li, &[SqlType::Numeric])?;
    let OwnedDatum::Numeric(value) = &row_li[0][0] else {
      return Err("expected numeric".into());
    };
    assert_eq!(value.to_string(), "1.5");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_join_anti_null_aware_ignores_null_probe_with_nonempty_build() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let exec = HashJoinExec::new(
      values(vec![SqlType::Int8], vec![int(&[2])]),
      values(vec![SqlType::Int8], vec![vec![OwnedDatum::Null]]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::AntiNullAware,
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::HashJoin(exec);
    assert!(collect(&mut exec).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_join_matches_cross_width_integer_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let exec = HashJoinExec::new(
      values(vec![SqlType::Int8], vec![int(&[1])]),
      values(vec![SqlType::Uint4], vec![vec![OwnedDatum::Uint4(1)]]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Uint4],
    );
    let mut exec = PhysExec::HashJoin(exec);
    let row_li = collect(&mut exec).await?;
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0], vec![OwnedDatum::Uint4(1), OwnedDatum::Int8(1)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn decode_decimal_text(raw: &[u8]) -> Result<String, Box<dyn error::Error>> {
  let field_li = vec![anydb_kv::field_type(SqlType::Numeric)];
  let mut data = Vec::new();
  anydb_tuple::encode_key(&KeyDatum::Decimal(raw), &mut data)?;
  let response = tipb::SelectResponse {
    encode_type: tipb::EncodeType::TypeDefault as i32,
    chunk_li: vec![tipb::Chunk {
      row_data: data,
      row_meta_li: Vec::new(),
    }],
    ..Default::default()
  };
  let row_li = decode_response(&response.encode_to_vec(), &field_li, &[SqlType::Numeric])?;
  let OwnedDatum::Numeric(value) = &row_li[0][0] else {
    return Err("expected numeric".into());
  };
  Ok(value.to_string())
}

#[test]
fn negative_my_decimal_decodes_exactly() -> TestResult {
  assert_eq!(decode_decimal_text(&[1, 0, 0x7E])?, "-1");
  assert_eq!(decode_decimal_text(&[2, 1, 0x7E, 0xFA])?, "-1.5");
  Ok(())
}

#[test]
fn col_offset_right_side_filter_evaluates_without_plan_mutation() -> TestResult {
  let pred = Predicate::Eq(
    ScalarExpr::col_offset(ScalarExpr::Col(3), 2),
    ScalarExpr::Const(OwnedDatum::Int8(42)),
  );
  assert!(pred.holds(&[OwnedDatum::Int8(10), OwnedDatum::Int8(42)])?);
  assert!(!pred.holds(&[OwnedDatum::Int8(10), OwnedDatum::Int8(99)])?);
  Ok(())
}

#[test]
fn pk_lookup_join_exec_handles_single_null_swap_and_residuals() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let mut meta = table_meta();
    meta.constraint_li = vec![ConstraintMeta {
      pg_oid: FIRST_USER_OID + 1,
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
    let outer = values(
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
        out_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      },
    )));
    assert_eq!(exec.name(), "PkLookupJoin");
    let rows = collect(&mut exec).await?;
    assert_eq!(
      rows,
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
    let rows = collect(&mut exec).await?;
    assert_eq!(
      rows,
      vec![vec![OwnedDatum::Int8(3), OwnedDatum::Text("keep_b".into())]]
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn hash_agg_single_key_int_text_composite_and_distinct_set() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 1. Single-key Text GROUP BY (with NULL group key) + DistinctSet (Int + Text + NULL ArrayAgg).
    let text_rows = vec![
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Null],
      vec![OwnedDatum::Text("g1".into()), OwnedDatum::Null],
      vec![OwnedDatum::Null, OwnedDatum::Int8(5)],
    ];
    let mut distinct_cnt = AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(1)));
    distinct_cnt.distinct = true;
    let mut distinct_arr = AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(1)));
    distinct_arr.distinct = true;
    let mut text_agg = PhysExec::Aggregate(AggregateExec::new(
      values(vec![SqlType::Text, SqlType::Int8], text_rows),
      vec![0],
      Vec::new(),
      vec![
        AggSpec::count_star(),
        distinct_cnt,
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
        distinct_arr,
      ],
      vec![
        SqlType::Text,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Int8,
        SqlType::Text,
      ],
    ));
    let out = collect(&mut text_agg).await?;
    assert_eq!(out.len(), 2);
    let g1 = out
      .iter()
      .find(|r| r[0] == OwnedDatum::Text("g1".into()))
      .expect("g1 group");
    assert_eq!(g1[1], OwnedDatum::Int8(4));
    assert_eq!(g1[2], OwnedDatum::Int8(1));
    assert_eq!(g1[3], OwnedDatum::Int8(20));
    assert_eq!(g1[4], OwnedDatum::Text("{10,NULL}".into()));

    // 2. Single-key Int GROUP BY + Composite GROUP BY.
    let int_rows = vec![
      vec![
        OwnedDatum::Int4(1),
        OwnedDatum::Text("x".into()),
        OwnedDatum::Int8(2),
      ],
      vec![
        OwnedDatum::Int4(1),
        OwnedDatum::Text("x".into()),
        OwnedDatum::Int8(3),
      ],
      vec![
        OwnedDatum::Null,
        OwnedDatum::Text("y".into()),
        OwnedDatum::Int8(7),
      ],
    ];
    let mut dist_txt = AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(1)));
    dist_txt.distinct = true;
    let mut int_agg = PhysExec::Aggregate(AggregateExec::new(
      values(
        vec![SqlType::Int4, SqlType::Text, SqlType::Int8],
        int_rows.clone(),
      ),
      vec![0],
      Vec::new(),
      vec![
        dist_txt,
        AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2))),
      ],
      vec![SqlType::Int4, SqlType::Int8, SqlType::Int8],
    ));
    let int_out = collect(&mut int_agg).await?;
    assert_eq!(int_out.len(), 2);
    let k1 = int_out
      .iter()
      .find(|r| r[0] == OwnedDatum::Int4(1))
      .expect("k1");
    assert_eq!(k1[1], OwnedDatum::Int8(1));
    assert_eq!(k1[2], OwnedDatum::Int8(5));

    let mut comp_agg = PhysExec::Aggregate(AggregateExec::new(
      values(vec![SqlType::Int4, SqlType::Text, SqlType::Int8], int_rows),
      vec![0, 1],
      Vec::new(),
      vec![AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(2)))],
      vec![SqlType::Int4, SqlType::Text, SqlType::Int8],
    ));
    let comp_out = collect(&mut comp_agg).await?;
    assert_eq!(comp_out.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
