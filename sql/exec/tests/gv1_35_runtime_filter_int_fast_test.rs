#![recursion_limit = "256"]

//! Regression tests for `GV1_35`:
//! - Single-integer/date `AggregateExec` fast path backed by `FlatGroupTable`
//!   (`NULL` group separation, table growth across >300 groups, selection-vector
//!   chunks, and tight `work_mem` spill handoff).
//! - Pushed `InSet` runtime-filter sorting/dedup and binary-search probing in
//!   `TableScanExec` via `HashJoinExec`, plus `RuntimeFilter` membership checks.

use core::num::NonZeroU32;
use std::{env, error, fs, path::PathBuf, process};

use anydb_base::{
  ColId, DatabaseId, Datum, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity,
  TableMeta,
};
use anydb_exec::{
  AggSpec, AggregateExec, DataRow, Error, ExecContext, FilterExec, HashJoinExec, HioSpillDevice,
  JoinKind, PhysExec, Predicate, RuntimeFilter, ScalarExpr, ScanExec, SpillManager, TableScanExec,
  ValuesExec,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, SqlTxnOwner, TableStore};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct TempSpillDir(PathBuf);

impl TempSpillDir {
  fn new(tag: &str) -> Self {
    let dir = env::temp_dir().join(format!("anydb-gv1-35-{}-{tag}", process::id()));
    fs::create_dir_all(&dir).ok();
    Self(dir)
  }
}

impl Drop for TempSpillDir {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).ok();
  }
}

fn dec(coef: i128, scale: i16) -> OwnedDatum {
  OwnedDatum::Numeric(SqlDecimal::small(coef, scale))
}

fn values(ty_li: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty_li, row_li)))
}

async fn collect_rows(exec: &mut PhysExec<ScopedMemKvStore>) -> Result<Vec<DataRow>, Error> {
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn test_table_meta(phys_table_id: i64) -> Result<TableMeta, Box<dyn error::Error>> {
  Ok(TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(40),
    name: "gv1_35_probe".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "k", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "d", SqlType::Date),
      ColumnMeta::new(ColId::new(3), "payload", SqlType::Int4),
    ],
    constraint_li: vec![ConstraintMeta {
      pg_oid: NonZeroU32::new(FIRST_USER_OID + 1).ok_or("non-zero constraint OID")?,
      name: "pk".into(),
      kind: ConstraintKind::PrimaryKey,
      col_li: vec![ColId::new(1)],
      conenforced: true,
      conperiod: false,
      convalidated: true,
      expr_raw: None,
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

#[test]
fn flat_int_group_table_aggregates_nulls_growth_and_decimal_promotion() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let in_ty = vec![SqlType::Int8, SqlType::Numeric, SqlType::Int4];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Numeric,
      SqlType::Numeric,
    ];
    let mut rows = Vec::with_capacity(960);
    // 320 distinct non-null integer groups repeated 3 times, plus 3 NULL-key rows.
    for round in 0..3_i64 {
      for g in 0..320_i64 {
        let maybe_col = if round == 1 && g % 2 == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Int4((round + 1) as i32)
        };
        rows.push(vec![
          OwnedDatum::Int8(g * 17 - 500),
          dec(i128::from((g + 1) * 100), 2),
          maybe_col,
        ]);
      }
      rows.push(vec![
        OwnedDatum::Null,
        dec(i128::from((round + 1) * 250), 2),
        if round == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Int4(round as i32)
        },
      ]);
    }
    let agg_li = vec![
      AggSpec::new(AggFunc::Count, None),
      AggSpec::new(AggFunc::Count, Some(ScalarExpr::Col(2))),
      AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
      AggSpec::new(AggFunc::Avg, Some(ScalarExpr::Col(1))),
    ];
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      values(in_ty, rows),
      vec![0],
      Vec::new(),
      agg_li,
      out_ty,
    )));
    let mut out = collect_rows(&mut exec).await?;
    assert_eq!(out.len(), 321);
    out.sort_by_key(|row| match row[0] {
      OwnedDatum::Int8(v) => Some(v),
      _ => None,
    });
    assert_eq!(out[0][0], OwnedDatum::Null);
    assert_eq!(out[0][1], OwnedDatum::Int8(3));
    assert_eq!(out[0][2], OwnedDatum::Int8(2));
    assert_eq!(out[0][3], dec(1500, 2));
    assert_eq!(out[0][4], dec(50_000_000_000_000_000, 16));

    // Group `g = 0` -> key `-500`: 3 rows, even `g` drops round 1 in Col(2).
    assert_eq!(out[1][0], OwnedDatum::Int8(-500));
    assert_eq!(out[1][1], OwnedDatum::Int8(3));
    assert_eq!(out[1][2], OwnedDatum::Int8(2));
    assert_eq!(out[1][3], dec(300, 2));
    assert_eq!(out[1][4], dec(10_000_000_000_000_000, 16));

    // Group `g = 319` -> key `4923`: odd `g` keeps all 3 non-null Col(2) values.
    let last = out.last().ok_or("expected non-empty aggregate output")?;
    assert_eq!(last[0], OwnedDatum::Int8(319 * 17 - 500));
    assert_eq!(last[1], OwnedDatum::Int8(3));
    assert_eq!(last[2], OwnedDatum::Int8(3));
    assert_eq!(last[3], dec(320 * 300, 2));
    assert_eq!(last[4], dec(3_200_000_000_000_000_000, 16));
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn flat_int_group_table_date_sparse_and_spill_handoff() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let in_ty = vec![SqlType::Date, SqlType::Int4];
    let out_ty = vec![SqlType::Date, SqlType::Int8, SqlType::Int8];
    let mut rows = Vec::new();
    for day in 19_000..19_040_i32 {
      rows.push(vec![OwnedDatum::Date(day), OwnedDatum::Int4(10)]);
      rows.push(vec![OwnedDatum::Date(day), OwnedDatum::Int4(20)]);
      rows.push(vec![OwnedDatum::Date(day), OwnedDatum::Int4(-1)]);
    }
    rows.push(vec![OwnedDatum::Null, OwnedDatum::Int4(7)]);

    // Selection vector keeps positive values while still matching the NULL group.
    let filtered = Box::new(PhysExec::Filter(FilterExec::new(
      values(in_ty.clone(), rows.clone()),
      Predicate::Gt(ScalarExpr::Col(1), ScalarExpr::Const(OwnedDatum::Int4(0))),
      in_ty.clone(),
    )));
    let agg_li = vec![
      AggSpec::new(AggFunc::Count, None),
      AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
    ];
    let mut mem_exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      filtered,
      vec![0],
      Vec::new(),
      agg_li.clone(),
      out_ty.clone(),
    )));
    let mut mem_out = collect_rows(&mut mem_exec).await?;
    assert_eq!(mem_out.len(), 41);
    mem_out.sort_by_key(|row| match row[0] {
      OwnedDatum::Date(d) => Some(d),
      _ => None,
    });
    assert_eq!(mem_out[0][0], OwnedDatum::Null);
    assert_eq!(mem_out[0][1], OwnedDatum::Int8(1));
    assert_eq!(mem_out[0][2], OwnedDatum::Int8(7));
    assert_eq!(mem_out[1][0], OwnedDatum::Date(19_000));
    assert_eq!(mem_out[1][1], OwnedDatum::Int8(2));
    assert_eq!(mem_out[1][2], OwnedDatum::Int8(30));

    // Tiny `work_mem` forces `FlatGroupTable` -> `into_group_value_li` spill handoff.
    let dir = TempSpillDir::new("int-flat-spill");
    let mut spill_exec = PhysExec::Aggregate(Box::new(
      AggregateExec::new(values(in_ty, rows), vec![0], Vec::new(), agg_li, out_ty)
        .with_work_mem(1)
        .with_spill(SpillManager::new(HioSpillDevice::new(dir.0.clone()), 1)),
    ));
    let mut spill_out = collect_rows(&mut spill_exec).await?;
    assert_eq!(spill_out.len(), 41);
    spill_out.sort_by_key(|row| match row[0] {
      OwnedDatum::Date(d) => Some(d),
      _ => None,
    });
    assert_eq!(
      spill_out[0],
      vec![OwnedDatum::Null, OwnedDatum::Int8(1), OwnedDatum::Int8(7)]
    );
    assert_eq!(
      spill_out[40],
      vec![
        OwnedDatum::Date(19_039),
        OwnedDatum::Int8(3),
        OwnedDatum::Int8(29)
      ]
    );
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn scan_runtime_filter_inset_binary_search_and_bloom_hash_join() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = test_table_meta(5610)?;
    let store = TableStore::new(meta, ColId::new(1))?;
    let mut write_txn = SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?;
    write_txn.set_write_xid(FIRST_NORMAL_TXID)?;
    for k in 1..=300_i64 {
      store.insert(
        &mut write_txn,
        &Handle::Int(k),
        &[
          (ColId::new(1), OwnedDatum::Int8(k)),
          (ColId::new(2), OwnedDatum::Date((19_000 + k) as i32)),
          (ColId::new(3), OwnedDatum::Int4((k * 10) as i32)),
        ],
      )?;
    }
    write_txn.commit().await?;

    let read_txn =
      SqlTxnOwner::new(SqlTxn::begin(cluster.scoped_by_name("anydb")?, SqlTxnCfg::new()).await?);
    let probe = Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
      TableScanExec::new(
        store,
        read_txn.handle(),
        vec![ColId::new(1), ColId::new(2), ColId::new(3)],
        vec![SqlType::Int8, SqlType::Date, SqlType::Int4],
      ),
    ))));

    // Reverse-sorted duplicate build keys exercise InSet sort/dedup and binary search.
    let mut build_rows = Vec::new();
    for &k in &[250_i64, 17, 250, 999, 42, 17, 199] {
      build_rows.push(vec![
        OwnedDatum::Int8(k),
        OwnedDatum::Date((19_000 + k) as i32),
      ]);
    }
    build_rows.push(vec![OwnedDatum::Null, OwnedDatum::Null]);
    let build = values(vec![SqlType::Int8, SqlType::Date], build_rows);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
      JoinKind::Inner,
      vec![
        SqlType::Int8,
        SqlType::Date,
        SqlType::Int4,
        SqlType::Int8,
        SqlType::Date,
      ],
    )));
    let mut out = collect_rows(&mut join).await?;
    assert_eq!(out.len(), 6);
    out.sort_by_key(|row| match row[0] {
      OwnedDatum::Int8(v) => v,
      _ => i64::MIN,
    });
    assert_eq!(out[0][0], OwnedDatum::Int8(17));
    assert_eq!(out[0][2], OwnedDatum::Int4(170));
    assert_eq!(out[2][0], OwnedDatum::Int8(42));
    assert_eq!(out[4][0], OwnedDatum::Int8(250));
    assert_eq!(out[5][0], OwnedDatum::Int8(250));

    // Static RuntimeFilter exact integer probing (Bloom path).
    let sample_keys: Vec<OwnedDatum> = (0..1024_i64).map(|v| OwnedDatum::Int8(v * 3)).collect();
    let filter = RuntimeFilter::build_with_null_datum_exact(
      sample_keys.iter().map(OwnedDatum::as_datum),
      SqlType::Int8,
      false,
    )?;
    assert!(filter.is_enabled());
    for probe_val in (0..1024_i64).step_by(37) {
      assert!(filter.may_contain_datum(Datum::Int8(probe_val * 3), SqlType::Int8));
    }
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
