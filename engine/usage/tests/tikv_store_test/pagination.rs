//! Paginated scan, bound handling, CAS delete retry and cancellation tests.

use anydb_base::{DatabaseId, EngineKind, KeyBound, KeyRange, OrgId, RoleId};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  Error, FlushToken, SYS_USAGE_ENGINE_HOURLY, TiKvUsageStore, UsageKey, UsageRow, UsageStore,
  UsageTarget, encode_value, engine_hourly_key, table_range,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::{budget_and_abort, client, engine_row, hourly_cpu, slice, tikv_store};

#[test]
fn scan_range_preserves_included_bounds_and_skips_empty_ranges() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let pg = client(&cluster, "anydb_pg");
    let store = TiKvUsageStore::new(client(&cluster, "anydb_sys")).with_engine(EngineKind::Pg, pg);
    let (budget, abort) = budget_and_abort();
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    let row_li = [engine_row(0, 10), engine_row(1, 20), engine_row(2, 30)];
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &row_li,
        budget,
        &abort,
      )
      .await
      .expect("seed rows");

    let whole = table_range(SYS_USAGE_ENGINE_HOURLY);
    let scanned = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &whole, budget, &abort)
      .await
      .expect("scan seeded rows");
    assert_eq!(scanned.len(), 3);
    let middle_key = scanned[1].key.to_vec();
    let last_key = scanned[2].key.to_vec();

    let closed = KeyRange::with_bound(
      KeyBound::Included(last_key.clone()),
      KeyBound::Included(last_key.clone()),
    );
    let closed_rows = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &closed, budget, &abort)
      .await
      .expect("scan closed range");
    assert_eq!(closed_rows.len(), 1);
    assert_eq!(closed_rows[0].key.to_vec(), last_key);

    let excluded = KeyRange::with_bound(
      KeyBound::Excluded(middle_key.clone()),
      KeyBound::Included(last_key.clone()),
    );
    let excluded_rows = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &excluded,
        budget,
        &abort,
      )
      .await
      .expect("scan excluded begin");
    assert_eq!(excluded_rows.len(), 1);
    assert_eq!(excluded_rows[0].key.to_vec(), last_key);

    let empty = KeyRange::with_bound(
      KeyBound::Included(middle_key),
      KeyBound::Excluded(Vec::new()),
    );
    let before = cluster.user_scan_call_cnt();
    let empty_rows = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &empty, budget, &abort)
      .await
      .expect("empty scan");
    assert!(empty_rows.is_empty());
    assert_eq!(
      cluster.user_scan_call_cnt(),
      before,
      "empty range must not issue a backing scan"
    );
  });
}

#[test]
fn merge_chunks_a_batch_larger_than_one_transaction() {
  const ROW_CNT: u64 = 300;
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    let row_li: Vec<UsageRow> = (0..ROW_CNT)
      .map(|bucket| engine_row(bucket, bucket + 1))
      .collect();
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &row_li,
        budget,
        &abort,
      )
      .await
      .expect("chunked merge");
    let range = table_range(SYS_USAGE_ENGINE_HOURLY);
    let scanned = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("scan");
    assert_eq!(scanned.len(), usize::try_from(ROW_CNT).expect("row count"));
    assert_eq!(hourly_cpu(&store, 0).await, Some(1));
    assert_eq!(hourly_cpu(&store, 299).await, Some(300));

    // Replaying the same token skips every committed chunk.
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &row_li,
        budget,
        &abort,
      )
      .await
      .expect("idempotent replay");
    assert_eq!(hourly_cpu(&store, 0).await, Some(1));
    assert_eq!(
      store
        .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
        .await
        .expect("rescan")
        .len(),
      usize::try_from(ROW_CNT).expect("row count")
    );
  });
}

#[test]
fn paginated_scan_keeps_rows_after_a_trailing_ff_key() {
  // The page boundary falls at bucket 255, whose fixed-width row key ends in
  // the node byte 0xff. A `strinc` cursor would truncate that byte and could
  // advance past the remaining row.
  const ROW_CNT: u64 = 257;
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    let key = UsageKey::new(
      EngineKind::Pg,
      0xff,
      OrgId::new(5),
      DatabaseId::new(6),
      RoleId::new(7),
    );
    let row_li: Vec<UsageRow> = (0..ROW_CNT)
      .map(|bucket| UsageRow {
        target: UsageTarget::Engine(EngineKind::Pg),
        key: engine_hourly_key(&key, bucket),
        value: encode_value(&slice(bucket + 1, bucket.saturating_mul(3_600_000)))
          .expect("encoded value")
          .into(),
      })
      .collect();
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &row_li,
        budget,
        &abort,
      )
      .await
      .expect("seed rows");
    let range = table_range(SYS_USAGE_ENGINE_HOURLY);
    let scanned = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("paginated scan");
    assert_eq!(scanned.len(), usize::try_from(ROW_CNT).expect("row count"));
    let bucket_li: Vec<u64> = scanned
      .iter()
      .map(|row| {
        let (_, key, bucket) = anydb_usage::decode_engine_key(&row.key).expect("engine key");
        assert_eq!(key.node_id, 0xff);
        bucket
      })
      .collect();
    for bucket in 0..ROW_CNT {
      assert!(bucket_li.contains(&bucket), "missing bucket {bucket}");
    }
  });
}

#[test]
fn delete_range_retries_a_cas_conflict() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let sys = client(&cluster, "anydb_sys");
    let pg = client(&cluster, "anydb_pg");
    let store = TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, pg);
    let (budget, abort) = budget_and_abort();
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    let row_li = [engine_row(0, 10), engine_row(1, 20)];
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &row_li,
        budget,
        &abort,
      )
      .await
      .expect("seed rows");
    let range = table_range(SYS_USAGE_ENGINE_HOURLY);
    cluster.inject_prewrite_conflict();
    store
      .delete_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("delete retries the conflict");
    let left_li = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("rescan");
    assert!(left_li.is_empty());
  });
}

#[test]
fn paginated_scan_and_delete_cancel_after_first_page() {
  // 256 rows fill one page, so the extra four force a second round.
  const SEED_CNT: u64 = 260;
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    let row_li: Vec<UsageRow> = (0..SEED_CNT)
      .map(|bucket| engine_row(bucket, bucket + 1))
      .collect();
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &row_li,
        budget,
        &abort,
      )
      .await
      .expect("seed rows");

    let range = table_range(SYS_USAGE_ENGINE_HOURLY);
    let scan_source = AbortSource::new();
    let scan_abort = scan_source.token();
    let scan_cancel = async {
      hio::yield_now().await;
      scan_source.abort();
    };
    let scan_res = hio::join(
      scan_cancel,
      store.scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &range,
        budget,
        &scan_abort,
      ),
    )
    .await
    .1;
    assert!(matches!(scan_res, Err(Error::Canceled)));

    let delete_source = AbortSource::new();
    let delete_abort = delete_source.token();
    let delete_cancel = async {
      hio::yield_now().await;
      delete_source.abort();
    };
    let delete_res = hio::join(
      delete_cancel,
      store.delete_range(
        UsageTarget::Engine(EngineKind::Pg),
        &range,
        budget,
        &delete_abort,
      ),
    )
    .await
    .1;
    assert!(matches!(delete_res, Err(Error::Canceled)));

    // The first delete page committed before cancellation, leaving four rows.
    let (live_budget, live_abort) = budget_and_abort();
    let left_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &range,
        live_budget,
        &live_abort,
      )
      .await
      .expect("rescan after canceled delete");
    assert_eq!(left_li.len(), 4);
  });
}

