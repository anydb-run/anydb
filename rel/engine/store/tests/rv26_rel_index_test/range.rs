//! Index range bound, limit and concurrent watermark reservation tests.

use core::{
  pin::pin,
  task::{Context, Waker},
};

use anydb_spi_rel::{IndexRange, PutMode, RelAutoId, RelIndex, RelTxn, ShardKey};
use anydb_spi_type::{ColId, TenantId};
use anydb_store::KvRelEngine;
use hio::MockRuntime;

use super::{
  DB_ID, IDX_CODE, IDX_EMAIL, RowPut, SCHEMA_ID, TBL_ID, Telemetry, TelemetryKv, TestResult,
  db_meta, encode_text_key, handle_i64, put_row, table_meta,
};

#[test]
fn if251_competing_reservations_retry_at_the_new_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = TelemetryKv::new();
    let a = KvRelEngine::new(kv.clone());
    let b = KvRelEngine::new(kv.clone());
    a.register_table(table_meta());
    b.register_table(table_meta());
    let col = ColId::new(1);
    // Exercise both creation and update races after the first reader observes its snapshot.
    for start in [1, 9] {
      kv.stats.set(Telemetry {
        pause_next_get: true,
        ..Telemetry::default()
      });
      let mut pending = pin!(a.fetch_range(TBL_ID, col, 5));
      assert!(
        pending
          .as_mut()
          .poll(&mut Context::from_waker(Waker::noop()))
          .is_pending()
      );
      let winner = b.fetch_range(TBL_ID, col, 3).await?;
      let retried = pending.await?;
      assert_eq!((winner.start(), winner.end()), (start, start + 3));
      assert_eq!((retried.start(), retried.end()), (winner.end(), start + 8));
      assert_eq!(kv.stats().get_cnt, 3);
    }
    Ok(())
  }))
}

#[test]
fn rv26_02_unique_range_bounds_and_nullable_merge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = TelemetryKv::new();
    let engine = KvRelEngine::new(kv);
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(7);
    let mut txn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    for (id, email, code) in [
      (1_i64, Some("a@x.io"), Some("c1")),
      (2_i64, Some("b@x.io"), Some("c2")),
      (3_i64, Some("c@x.io"), Some("c3")),
      (4_i64, Some("d@x.io"), None),
      (5_i64, None, Some("c5")),
      (6_i64, None, Some("c6")),
    ] {
      put_row(
        &mut txn,
        &shard,
        RowPut(7, id, email, code, "t", PutMode::Insert),
      )
      .await?;
    }
    txn.commit().await?;

    let rtxn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    let half_open = IndexRange::forward(
      shard.clone(),
      encode_text_key("b@x.io"),
      encode_text_key("d@x.io"),
      16,
    );
    assert_eq!(
      RelIndex::range(&rtxn, TBL_ID, IDX_EMAIL, &half_open).await?,
      vec![handle_i64(2), handle_i64(3)]
    );

    let open_end = IndexRange::forward(shard.clone(), encode_text_key("b@x.io"), Vec::new(), 16);
    assert_eq!(
      RelIndex::range(&rtxn, TBL_ID, IDX_EMAIL, &open_end).await?,
      vec![handle_i64(2), handle_i64(3), handle_i64(4)]
    );

    let rev_open = IndexRange::reverse(shard.clone(), encode_text_key("b@x.io"), Vec::new(), 16);
    assert_eq!(
      RelIndex::range(&rtxn, TBL_ID, IDX_EMAIL, &rev_open).await?,
      vec![handle_i64(4), handle_i64(3), handle_i64(2)]
    );

    let full_email = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 4);
    assert_eq!(
      RelIndex::range(&rtxn, TBL_ID, IDX_EMAIL, &full_email).await?,
      vec![handle_i64(5), handle_i64(6), handle_i64(1), handle_i64(2)]
    );

    let rev_full_email = IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), 3);
    assert_eq!(
      RelIndex::range(&rtxn, TBL_ID, IDX_EMAIL, &rev_full_email).await?,
      vec![handle_i64(4), handle_i64(3), handle_i64(2)]
    );

    // `IDX_CODE` has `null_not_distinct = true`: NULL lives under `b'u'` and must appear in range.
    let code_full = IndexRange::forward(shard, Vec::new(), Vec::new(), 10);
    assert_eq!(
      RelIndex::range(&rtxn, TBL_ID, IDX_CODE, &code_full).await?,
      vec![
        handle_i64(4),
        handle_i64(1),
        handle_i64(2),
        handle_i64(3),
        handle_i64(5),
        handle_i64(6),
      ]
    );
    rtxn.rollback().await?;
    Ok(())
  }))
}

#[test]
fn rv26_02_range_limit_bounds_kv_scan_over_ten_thousand_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = TelemetryKv::new();
    let engine = KvRelEngine::new(kv.clone());
    engine.register_database(db_meta());
    engine.register_table(table_meta());

    let tenant = TenantId::new(9).ok_or("non-zero tenant")?;
    let shard = ShardKey::from_u64(9);
    let mut wtxn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    for id in 0..10_000_i64 {
      let email = format!("user-{id:05}@ex.io");
      let code = format!("c-{id:05}");
      put_row(
        &mut wtxn,
        &shard,
        RowPut(9, id, Some(&email), Some(&code), "hot", PutMode::Insert),
      )
      .await?;
    }
    wtxn.commit().await?;

    let mut rtxn = engine.begin(tenant, DB_ID, SCHEMA_ID, TBL_ID).await?;
    kv.reset();
    let zero_range = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 0);
    assert!(
      RelIndex::range(&rtxn, TBL_ID, IDX_EMAIL, &zero_range)
        .await?
        .is_empty()
    );
    assert_eq!(kv.stats().scan_cnt, 0);

    kv.reset();
    let bounded_code = IndexRange::forward(shard.clone(), Vec::new(), Vec::new(), 5);
    let code_hits = RelIndex::range(&rtxn, TBL_ID, IDX_CODE, &bounded_code).await?;
    assert_eq!(code_hits, (0..5_i64).map(handle_i64).collect::<Vec<_>>());
    let stats = kv.stats();
    assert_eq!(stats.scan_cnt, 1);
    assert_eq!(stats.scanned_rows, 5);
    assert_eq!(stats.max_scan_limit, 5);

    kv.reset();
    let rev_email = IndexRange::reverse(shard.clone(), Vec::new(), Vec::new(), 5);
    let email_hits = RelIndex::range(&rtxn, TBL_ID, IDX_EMAIL, &rev_email).await?;
    assert_eq!(
      email_hits,
      (9_995..10_000_i64)
        .rev()
        .map(handle_i64)
        .collect::<Vec<_>>()
    );
    let stats = kv.stats();
    assert!(stats.max_scan_limit <= 5);
    assert!(stats.scanned_rows <= 5);

    // Stage an uncommitted delete of the smallest key and check overlay merge still returns 5 rows.
    rtxn.delete(TBL_ID, &shard, &handle_i64(0)).await?;
    let after_del = RelIndex::range(&rtxn, TBL_ID, IDX_CODE, &bounded_code).await?;
    assert_eq!(after_del, (1..6_i64).map(handle_i64).collect::<Vec<_>>());
    rtxn.rollback().await?;
    Ok(())
  }))
}
