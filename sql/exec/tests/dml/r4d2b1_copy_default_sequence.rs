//! COPY validation, host-evaluated defaults, sequence prefetch and hierarchy
//! regressions of r4d2b1.
//!
//! Every scenario pins one acceptance item: binary `bytea` `COPY FROM`, one
//! `COPY TO` frame per row, unified default evaluation through the DML host,
//! and the batched distributed sequence prefetch.

use core::cell::{Cell, RefCell};
use std::{
  collections::BTreeMap,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, KvAutoIdStore};
use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  AutoIdCache, CopyCfg, CopyFromExec, CopyToExec, DataRow, ExecContext, HierarchyCfg,
  HierarchyExec, InsertCfg, InsertExec, PhysExec, Predicate, ScalarExpr, SequenceExec,
  SequenceMeta, SequenceState, ValuesExec, copy_to_text, parse_copy,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::{SequenceCall, SequenceCallKind, ir::CopyFormat};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, OracleDialect, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::MockRuntime;

use crate::{
  dml_host::TestDmlHost,
  support::{BaseHost, pull},
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn row(value_li: &[i64]) -> DataRow {
  value_li.iter().map(|value| int(*value)).collect()
}

fn values<B: KvStore>(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<B>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn meta_with(mut extra_li: Vec<ColumnMeta>) -> TableMeta {
  let mut column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ColumnMeta::new(ColId::new(3), "seq", SqlType::Int8),
  ];
  column_li.append(&mut extra_li);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn bytea_meta() -> TableMeta {
  meta_with(vec![ColumnMeta::new(
    ColId::new(4),
    "payload",
    SqlType::Bytea,
  )])
}

fn default_meta() -> TableMeta {
  let mut col = ColumnMeta::new(ColId::new(4), "gen", SqlType::Int8);
  // A textual catalog default is opaque SQL; only the host can resolve it.
  col.default_val = Some(text("gen_random_id()"));
  meta_with(vec![col])
}

async fn begin(cluster: &MockKvCluster) -> Result<SqlTxn<ScopedMemKvStore>, Box<dyn error::Error>> {
  let mut txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

fn default_host(meta: TableMeta, next_seq: Rc<Cell<u64>>) -> TestDmlHost {
  TestDmlHost::new(meta).on_eval_default(move |_, _, _| {
    let value = next_seq.get().saturating_add(1);
    next_seq.set(value);
    Ok(Some(int(i64::try_from(value).unwrap_or(i64::MAX))))
  })
}

#[test]
fn copy_from_binary_bytea_octal_escape_round_trip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Octal escapes decode into raw bytes before any field is finalized, so a
    // `bytea` column accepts `\377` even though it is not valid UTF-8.
    let parsed = parse_copy(
      b"1\t\\377\\x41\n",
      CopyFormat::Text,
      &[SqlType::Int8, SqlType::Bytea],
    )?;
    assert_eq!(parsed.len(), 1);
    assert_eq!(parsed[0][0], int(1));
    assert_eq!(parsed[0][1], OwnedDatum::Bytea(vec![0xff, 0x41].into()));

    // A text column keeps the strict validation.
    let rejected = parse_copy(b"\\377\n", CopyFormat::Text, &[SqlType::Text]);
    assert!(
      matches!(
        rejected,
        Err(anydb_exec::Error::Invalid("COPY payload is not UTF-8"))
      ),
      "text fields still reject invalid UTF-8"
    );

    // The executor path stores the binary payload end to end.
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let meta = bytea_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1), ColId::new(4)],
      col_ty: vec![SqlType::Int8, SqlType::Bytea],
      table_col_li: vec![ColId::new(1), ColId::new(4)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
    };
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut exec = CopyFromExec::new(exec_store, txn.handle(), cfg, CopyFormat::Text);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut host = BaseHost::new(meta.clone());
    let report = exec.run(b"1\t\\377\\x41\n", &mut ctx, &mut host).await?;
    assert_eq!(report.row_cnt, 1);
    let mut guard = txn.lease()?;
    let stored = store
      .get_projected_row(&mut guard, &Handle::Int(1), &[ColId::new(1), ColId::new(4)])
      .await?
      .ok_or("copied row is missing")?;
    assert_eq!(stored[1], OwnedDatum::Bytea(vec![0xff, 0x41].into()));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_from_textual_default_evaluates_through_host() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let meta = default_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1)],
      col_ty: vec![SqlType::Int8],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(4)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
    };
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut exec = CopyFromExec::new(exec_store, txn.handle(), cfg, CopyFormat::Text);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let next_seq = Rc::new(Cell::new(0));
    let mut host = default_host(meta.clone(), Rc::clone(&next_seq));
    let report = exec.run(b"1\n2\n", &mut ctx, &mut host).await?;
    assert_eq!(report.row_cnt, 2);
    // Every omitted column resolved through the host instead of storing the
    // raw SQL text.
    assert_eq!(next_seq.get(), 2);
    let projection = &[ColId::new(1), ColId::new(2), ColId::new(4)];
    let mut guard = txn.lease()?;
    let first = store
      .get_projected_row(&mut guard, &Handle::Int(1), projection)
      .await?
      .ok_or("first copied row is missing")?;
    let second = store
      .get_projected_row(&mut guard, &Handle::Int(2), projection)
      .await?
      .ok_or("second copied row is missing")?;
    assert_eq!(first[2], int(1));
    assert_eq!(second[2], int(2));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn insert_textual_default_evaluates_through_host() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let meta = default_meta();
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let cfg = InsertCfg {
      col_li: vec![ColId::new(1), ColId::new(2)],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(4)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let input = values(
      vec![SqlType::Int8, SqlType::Text],
      vec![vec![int(5), text("a")]],
    );
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut exec = InsertExec::new(exec_store, txn.handle(), input, cfg)?;
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let next_seq = Rc::new(Cell::new(0));
    let mut host = default_host(meta.clone(), Rc::clone(&next_seq));
    exec.next_chunk_with_host(&mut ctx, &mut host).await?;
    assert_eq!(next_seq.get(), 1, "one default evaluation per row");
    let mut guard = txn.lease()?;
    let stored = store
      .get_projected_row(
        &mut guard,
        &Handle::Int(5),
        &[ColId::new(1), ColId::new(2), ColId::new(4)],
      )
      .await?
      .ok_or("inserted row is missing")?;
    assert_eq!(stored[0], int(5));
    assert_eq!(stored[1], text("a"));
    // The generated default replaced the raw expression text.
    assert_eq!(stored[2], int(1));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn distributed_sequence_prefetches_one_batch_per_chunk() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let store = KvAutoIdStore::new(client);
    let cache = Rc::new(AutoIdCache::new(BoundedAutoIdCache::new(
      store,
      AutoIdCfg::default(),
    )?));
    let state = Rc::new(RefCell::new(
      SequenceState::<ScopedMemKvStore>::new().with_auto_id(Rc::clone(&cache)),
    ));
    let meta = SequenceMeta {
      start: 10,
      increment: 5,
      min_value: 10,
      max_value: 1_000,
      cycle: false,
    };
    let call_li = vec![SequenceCall {
      kind: SequenceCallKind::NextVal,
      name: String::from("s.x"),
    }];

    let first_input = values(vec![SqlType::Int8], vec![vec![int(0)]; 5]);
    let mut first = PhysExec::<ScopedMemKvStore>::Sequence(Box::new(
      SequenceExec::new(
        first_input,
        vec![SqlType::Int8, SqlType::Int8],
        call_li.clone(),
      )?
      .with_state(Rc::clone(&state))
      .with_meta(meta)
      .with_seq_id(1, 1001),
    ));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut value_li = Vec::new();
    while let Some(chunk) = first.next_chunk(&mut ctx).await? {
      for row in chunk.row_iter() {
        if let Some(OwnedDatum::Int8(value)) = row.get(1) {
          value_li.push(*value);
        }
      }
    }
    // The whole chunk is one batch reservation mapped through the policy.
    assert_eq!(value_li, vec![10, 15, 20, 25, 30]);

    // A second statement continues from the durable watermark without gaps.
    let second_input = values(vec![SqlType::Int8], vec![vec![int(0)]; 2]);
    let mut second = PhysExec::<ScopedMemKvStore>::Sequence(Box::new(
      SequenceExec::new(second_input, vec![SqlType::Int8, SqlType::Int8], call_li)?
        .with_state(Rc::clone(&state))
        .with_meta(meta)
        .with_seq_id(1, 1001),
    ));
    let mut tail_li = Vec::new();
    while let Some(chunk) = second.next_chunk(&mut ctx).await? {
      for row in chunk.row_iter() {
        if let Some(OwnedDatum::Int8(value)) = row.get(1) {
          tail_li.push(*value);
        }
      }
    }
    assert_eq!(tail_li, vec![35, 40]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hierarchy_bigint_key_build_the_exact_tree() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let big_a = (1_i64 << 53) + 1;
    let big_b = (1_i64 << 53) + 2;
    let input = values(
      vec![SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(0), OwnedDatum::Null],
        vec![int(big_a), int(0)],
        vec![int(big_b), int(0)],
        vec![int(100), int(big_a)],
        vec![int(101), int(big_b)],
      ],
    );
    let cfg = HierarchyCfg {
      out_ty: vec![SqlType::Int8; 7],
      base_width: 2,
      start_with: Some(Predicate::Eq(ScalarExpr::Col(0), ScalarExpr::Const(int(0)))),
      connect_by: Predicate::Eq(ScalarExpr::Col(2), ScalarExpr::Col(1)),
      nocycle: false,
      path_li: Vec::new(),
      sibling_key_li: Vec::new(),
      max_depth: u32::MAX,
      uses_prior: true,
    };
    let mut exec = PhysExec::Hierarchy(Box::new(HierarchyExec::new(input, cfg)));
    let mut ctx =
      ExecContext::<OracleDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut level_of = BTreeMap::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      for out_row in chunk.row_iter() {
        let id = match out_row.first() {
          Some(OwnedDatum::Int8(value)) => *value,
          _ => continue,
        };
        let level = match out_row.get(4) {
          Some(OwnedDatum::Int8(value)) => *value,
          _ => continue,
        };
        level_of.insert(id, level);
      }
    }
    assert_eq!(level_of.get(&0), Some(&1));
    assert_eq!(level_of.get(&big_a), Some(&2));
    assert_eq!(level_of.get(&big_b), Some(&2));
    assert_eq!(level_of.get(&100), Some(&3));
    assert_eq!(level_of.get(&101), Some(&3));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_to_emits_one_frame_per_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let row_li = vec![row(&[1]), row(&[2]), row(&[3])];
    let input = values(vec![SqlType::Int8], row_li.clone());
    let mut exec = PhysExec::CopyTo(Box::new(CopyToExec::new(input, CopyFormat::Text)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut frame_li = Vec::new();
    while let Some(chunk) = pull(&mut exec, &mut ctx).await? {
      for out_row in chunk.row_iter() {
        match out_row.first() {
          Some(OwnedDatum::Text(payload)) => frame_li.push(payload.to_string()),
          None => {}
          other => panic!("copy frame must be text: {other:?}"),
        }
      }
    }
    // The frames concatenate into the same payload the whole-chunk path built.
    assert_eq!(frame_li.join(""), copy_to_text(&row_li, '\t'));
    assert_eq!(frame_li.len(), 3, "one frame per input row");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_from_single_row_reports_no_pipelined_flush() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let meta = default_meta();
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1)],
      col_ty: vec![SqlType::Int8],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(4)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
    };
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut exec = CopyFromExec::new(exec_store, txn.handle(), cfg, CopyFormat::Text);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut host = default_host(meta.clone(), Rc::new(Cell::new(0)));
    let report = exec.run(b"7\n", &mut ctx, &mut host).await?;
    assert_eq!(report.row_cnt, 1);
    assert!(!report.pipelined);
    assert_eq!(report.flush_cnt, 0);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_from_flushed_row_reject_single_row_insert_and_copy() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let meta = meta_with(Vec::new());
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      col_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
    };
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut copy = CopyFromExec::new(exec_store, txn.handle(), cfg.clone(), CopyFormat::Text);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut host = BaseHost::new(meta.clone());
    let report = copy.run(b"1\ta\t0\n2\tb\t0\n", &mut ctx, &mut host).await?;
    assert_eq!(report.row_cnt, 2);
    assert_eq!(report.flush_cnt, 1);
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut copy2 = CopyFromExec::new(exec_store, txn.handle(), cfg, CopyFormat::Text);
    let copy_err = copy2
      .run(b"1\tc\t0\n", &mut ctx, &mut host)
      .await
      .expect_err("the second copy must reject a flushed duplicate");
    assert_eq!(copy_err.sqlstate(), "23505");
    let insert_cfg = InsertCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: Vec::new(),
      where_pred: None,
    };
    let input = values(
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      vec![vec![int(1), text("d"), int(0)]],
    );
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut insert = InsertExec::new(exec_store, txn.handle(), input, insert_cfg)?;
    let insert_err = match insert.next_chunk_with_host(&mut ctx, &mut host).await {
      Ok(_) => return Err("the single-row insert must see the flushed key".into()),
      Err(err) => err,
    };
    assert_eq!(insert_err.sqlstate(), "23505");
    txn.rollback().await?;
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_from_primary_key_table_use_batched_probe_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let txn = SqlTxnOwner::new(begin(&cluster).await?);
    let meta = meta_with(Vec::new());
    let cfg = CopyCfg {
      col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      col_ty: vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      where_pred: None,
    };
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut exec = CopyFromExec::new(exec_store, txn.handle(), cfg, CopyFormat::Text);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let mut host = default_host(meta, Rc::new(Cell::new(0)));
    let payload: String = (0..200).map(|id| format!("{id}\tname-{id}\t0\n")).collect();
    let started = Instant::now();
    let report = exec.run(payload.as_bytes(), &mut ctx, &mut host).await?;
    let elapsed = started.elapsed();
    assert_eq!(report.row_cnt, 200);
    assert_eq!(report.flush_cnt, 1);
    assert!(
      elapsed < Duration::from_secs(5),
      "primary-key batch probe took {elapsed:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
