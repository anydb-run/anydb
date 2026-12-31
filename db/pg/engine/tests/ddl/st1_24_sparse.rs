//! Online ADD COLUMN leaves sparse rows whose float payload still needs widening.

use std::error;

use anydb_base::OwnedDatum;
use anydb_catalog::handle_col;
use anydb_pg_engine::QueryOutcome;
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_type::SqlType;
use anydb_store::TableStore;
use anydb_tuple::{RowKeyAad, RowV2};
use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_query::{cell, run},
  dir_meta,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type SparseOutcome = Result<(SqlType, usize), Box<dyn error::Error>>;
const QUERY: &str = "SELECT a,f,b,seq_n FROM w WHERE id=1";

fn check_row(out: &QueryOutcome) {
  assert_eq!(out.row_li.len(), 1);
  assert_eq!(out.row_li[0].len(), 4);
  for (i, expected) in ["-3", "1.25", "5", "1"].into_iter().enumerate() {
    assert_eq!(cell(out, 0, i), expected);
  }
}

#[test]
fn st1_24_sparse_float_commit_preserves_xmin() -> TestResult {
  assert_eq!(verify_sparse_widening(true)?, (SqlType::Float8, 1));
  Ok(())
}

#[test]
fn st1_24_sparse_float_rollback_restores_original_frame() -> TestResult {
  assert_eq!(verify_sparse_widening(false)?, (SqlType::Float4, 1));
  Ok(())
}

fn verify_sparse_widening(commit: bool) -> SparseOutcome {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    for sql in [
      "CREATE SEQUENCE w_seq START 1",
      "CREATE TABLE w(id bigint PRIMARY KEY, a integer, f float4, b integer)",
      "INSERT INTO w VALUES (1, -3, 1.25, 5)",
    ] {
      run(&mut session, sql).await?;
    }
    let table = || dir_meta(&engine, org, db, "w").ok_or("missing w");
    let original = table()?;
    let handle = handle_col(&original);
    let store = TableStore::new(original, handle)?;
    let (start, end) = store.row_range().to_kv_bounds();
    let range = KeyRange::forward(start, end, 2);
    let kv = engine.kv_backend();
    let inserted = kv.scan(&range, None, None).await?;
    assert_eq!(inserted.len(), 1);
    let row = &inserted[0];
    assert!(RowV2::is_dense_frame(&row.val));
    let aad = RowKeyAad::new(engine.probe().keyspace.id(), &row.key);
    let xmin = store.prepare_row(&row.val, aad)?.xmin();
    assert_ne!(xmin, 0);

    // Use the online backfill instead of injecting a synthetic sparse frame.
    run(
      &mut session,
      "ALTER TABLE w ADD COLUMN seq_n int8 DEFAULT nextval('w_seq')",
    )
    .await?;
    let before = kv.scan(&range, None, None).await?;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].key, row.key);
    assert!(!RowV2::is_dense_frame(&before[0].val));
    let base = table()?;
    let f = base
      .column_li
      .iter()
      .find(|col| col.name.as_str() == "f")
      .ok_or("missing f")?
      .col_id;
    let sparse = TableStore::new(base.clone(), handle_col(&base))?;
    let prepared = sparse.prepare_row(&before[0].val, aad)?;
    assert_eq!(prepared.xmin(), xmin);
    assert!(matches!(prepared.decode_col(f)?, OwnedDatum::Float4(_)));
    check_row(&run(&mut session, QUERY).await?);

    run(&mut session, "BEGIN").await?;
    run(&mut session, "ALTER TABLE w ALTER COLUMN f TYPE float8").await?;
    assert_eq!(table()?, base);
    assert_eq!(kv.scan(&range, None, None).await?, before);
    check_row(&run(&mut session, QUERY).await?);
    run(&mut session, if commit { "COMMIT" } else { "ROLLBACK" }).await?;
    check_row(&run(&mut session, QUERY).await?);
    let after = kv.scan(&range, None, None).await?;
    let meta = table()?;
    let col_ty = meta.column(f).ok_or("lost f")?.pg_type;
    if commit {
      assert_eq!(after.len(), 1);
      assert_eq!(after[0].key, row.key);
      assert_ne!(after[0].val, before[0].val);
      assert_eq!(col_ty, SqlType::Float8);
      let handle = handle_col(&meta);
      let widened = TableStore::new(meta, handle)?;
      let rewritten = widened.prepare_row(&after[0].val, aad)?;
      assert_eq!(rewritten.xmin(), xmin);
      assert!(matches!(rewritten.decode_col(f)?, OwnedDatum::Float8(_)));
    } else {
      assert_eq!(meta, base);
      assert_eq!(after, before);
    }
    Ok((col_ty, after.len()))
  }))
}
