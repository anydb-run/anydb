//! TiKV usage store: multi-keyspace merge, idempotent replay and pagination.

pub mod support;
use core::slice;
use std::time::{Duration, Instant};

use anydb_base::{
  DatabaseId, EngineKind, KeyBound, KeyRange, RoleId, TenantId, TimeoutBudget, UsageSlice,
};
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  Error, FlushToken, SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_TENANT_HOURLY, TiKvUsageStore,
  UsageCounter, UsageFilter, UsageKey, UsageRollup, UsageRow, UsageStore, UsageTarget, UsageTotal,
  channel, channel_with_id, decode_total_value, decode_value, encode_total_value, encode_value,
  engine_hourly_key, table_range, tenant_hourly_key,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};
use support::MemoryUsageStore;

fn client(cluster: &MockCluster, name: &str) -> MockTiKvClient {
  cluster.add_keyspace(name);
  let codec = cluster.codec(name).expect("keyspace codec");
  MockTiKvClient::new(cluster.clone(), codec)
}

fn tikv_store() -> TiKvUsageStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let sys = client(&cluster, "anydb_sys");
  let pg = client(&cluster, "anydb_pg");
  TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, pg)
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  let source = AbortSource::new();
  (TimeoutBudget::empty(), source.token())
}

fn slice(cpu_us: u64, window_start_ms: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    9,
    TenantId::new(5),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = window_start_ms;
  slice
}

fn engine_row(bucket: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    9,
    TenantId::new(5),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_hourly_key(&key, bucket),
    value: KeyBuf::from_vec(
      encode_value(&slice(cpu_us, bucket.saturating_mul(3_600_000))).expect("encoded value"),
    ),
  }
}

fn sys_row(bucket: u64, cpu_us: u64) -> UsageRow {
  UsageRow {
    target: UsageTarget::Sys,
    key: tenant_hourly_key(5, bucket, 9),
    value: KeyBuf::from_vec(encode_total_value(&UsageTotal::from_counter(
      5,
      9,
      bucket.saturating_mul(3_600_000),
      UsageCounter {
        sql_cpu_us: cpu_us,
        ..UsageCounter::default()
      },
    ))),
  }
}

async fn tenant_hourly_cpu(store: &TiKvUsageStore<MockTiKvClient>, bucket: u64) -> Option<u64> {
  let (budget, abort) = budget_and_abort();
  let row_li = store
    .scan_range(
      UsageTarget::Sys,
      &table_range(SYS_USAGE_TENANT_HOURLY),
      budget,
      &abort,
    )
    .await
    .expect("sys scan");
  row_li
    .iter()
    .find(|row| {
      anydb_usage::decode_tenant_key(&row.key).is_some_and(|part| {
        part.table_id == SYS_USAGE_TENANT_HOURLY && part.tenant_id == 5 && part.bucket == bucket
      })
    })
    .and_then(|row| decode_total_value(&row.value).ok())
    .map(|total| total.sql_cpu_us)
}

async fn hourly_cpu(store: &TiKvUsageStore<MockTiKvClient>, bucket: u64) -> Option<u64> {
  let (budget, abort) = budget_and_abort();
  let row_li = store
    .scan_range(
      UsageTarget::Engine(EngineKind::Pg),
      &table_range(SYS_USAGE_ENGINE_HOURLY),
      budget,
      &abort,
    )
    .await
    .expect("scan");
  row_li
    .iter()
    .find(|row| {
      anydb_usage::decode_engine_key(&row.key)
        .is_some_and(|(table, _, found)| table == SYS_USAGE_ENGINE_HOURLY && found == bucket)
    })
    .map(|row| decode_value(&row.value).expect("value").sql_cpu_us)
}

#[test]
fn flush_merges_engine_and_sys_keyspace() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (sink, mut collector) = channel_with_id(8, 9, 7);
    sink.record_slice(slice(100, 1_000));
    let (budget, abort) = budget_and_abort();
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("flush"),
      5
    );
    let sys_row_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_TENANT_HOURLY),
        budget,
        &abort,
      )
      .await
      .expect("sys scan");
    assert_eq!(sys_row_li.len(), 1);
    assert_eq!(hourly_cpu(&store, 0).await, Some(100));
  });
}

#[test]
fn same_token_replay_never_double_bills() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row = engine_row(0, 10);
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("first merge");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    // Replaying the exact committed token is a no-op.
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("idempotent replay");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    // A later token is a new logical delta and accumulates.
    let next = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 2,
    };
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        next,
        &[row],
        budget,
        &abort,
      )
      .await
      .expect("second merge");
    assert_eq!(hourly_cpu(&store, 0).await, Some(20));
  });
}

#[test]
fn first_sequence_zero_is_not_mistaken_for_a_committed_replay() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 0,
    };
    let row = engine_row(0, 10);
    // A missing sequence row must not be read as a stored zero, or the very
    // first flush would be skipped as if it had already committed.
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("seq zero merge");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    // Once zero is stored, an exact replay is idempotent again.
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("seq zero replay");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
  });
}

#[test]
fn shared_keyspace_flush_seq_is_isolated_per_target() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (budget, abort) = budget_and_abort();
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    // Pg first, then Sys at the same (node, boot_epoch, seq).
    let cluster = MockCluster::new();
    let shared = client(&cluster, "anydb_shared_pg_first");
    let store = TiKvUsageStore::new(shared.clone()).with_engine(EngineKind::Pg, shared);
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &[engine_row(0, 10)],
        budget,
        &abort,
      )
      .await
      .expect("pg merge");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    store
      .merge_target(UsageTarget::Sys, token, &[sys_row(0, 20)], budget, &abort)
      .await
      .expect("sys merge after pg");
    assert_eq!(tenant_hourly_cpu(&store, 0).await, Some(20));
    // Replaying the committed Pg sequence stays idempotent.
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &[engine_row(0, 10)],
        budget,
        &abort,
      )
      .await
      .expect("pg replay");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));

    // Sys first, then Pg at the same identity in a fresh shared keyspace.
    let cluster = MockCluster::new();
    let shared = client(&cluster, "anydb_shared_sys_first");
    let store = TiKvUsageStore::new(shared.clone()).with_engine(EngineKind::Pg, shared);
    store
      .merge_target(UsageTarget::Sys, token, &[sys_row(0, 20)], budget, &abort)
      .await
      .expect("sys merge");
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token,
        &[engine_row(0, 10)],
        budget,
        &abort,
      )
      .await
      .expect("pg merge after sys");
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    assert_eq!(tenant_hourly_cpu(&store, 0).await, Some(20));
  });
}

#[test]
fn repaired_table_range_scan_and_delete() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let range = table_range(SYS_USAGE_ENGINE_HOURLY);
    // The catalog range is a real half-open interval, never `begin > end`.
    assert!(!range.is_empty());
    for (idx, cpu_us) in [10_u64, 20, 30].into_iter().enumerate() {
      let token = FlushToken {
        node_id: 9,
        boot_epoch: 7,
        seq: u64::try_from(idx).expect("index") + 1,
      };
      store
        .merge_target(
          UsageTarget::Engine(EngineKind::Pg),
          token,
          &[engine_row(u64::try_from(idx).expect("index"), cpu_us)],
          budget,
          &abort,
        )
        .await
        .expect("merge page row");
    }
    let row_li = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("scan");
    assert_eq!(row_li.len(), 3);
    store
      .delete_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("delete");
    let row_li = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("rescan");
    assert!(row_li.is_empty());
  });
}

#[test]
fn store_observes_timeout_and_abort() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let row = engine_row(0, 10);
    let source = AbortSource::new();
    let abort = source.token();
    let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_secs(1)), None, None);
    let token = FlushToken {
      node_id: 9,
      boot_epoch: 7,
      seq: 1,
    };
    assert!(matches!(
      store
        .merge_target(
          UsageTarget::Engine(EngineKind::Pg),
          token,
          slice::from_ref(&row),
          expired,
          &abort
        )
        .await,
      Err(Error::Timeout(_))
    ));
    source.abort();
    assert!(matches!(
      store
        .merge_target(
          UsageTarget::Engine(EngineKind::Pg),
          token,
          &[row],
          TimeoutBudget::empty(),
          &abort
        )
        .await,
      Err(Error::Canceled)
    ));
  });
}

#[test]
fn closed_channel_final_flush_returns_count() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    sink.record_slice(slice(10, 1_000));
    drop(sink);
    let store = MemoryUsageStore::new();
    let (budget, abort) = budget_and_abort();
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("final flush"),
      5
    );
    assert!(collector.is_closed());
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("idle flush"),
      0
    );
  });
}

#[test]
fn internal_slice_is_observed_but_never_billed() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let (sink, mut collector) = channel(4);
    let mut internal = slice(30, 1_000).with_internal(true);
    internal.tenant_id = 0;
    assert!(sink.record_slice(internal));
    let store = MemoryUsageStore::new();
    let (budget, abort) = budget_and_abort();
    assert_eq!(
      collector
        .flush(&store, budget, &abort)
        .await
        .expect("flush"),
      0
    );
    assert!(store.is_empty());
    assert!(collector.rollup().is_empty());
    assert_eq!(
      collector
        .rollup()
        .internal_for(EngineKind::Pg, 9)
        .expect("internal counter")
        .sql_cpu_us,
      30
    );
    let text = collector.rollup().render_prometheus();
    assert!(
      text.contains("anydb_usage_internal_sql_cpu_us_total{engine=\"pg\",node_id=\"9\"} 30"),
      "{text}"
    );
    assert!(!text.contains("anydb_usage_sql_cpu_us_total{"), "{text}");
  });
}

#[test]
fn bounded_rollup_keeps_observation_window() -> anydb_usage::Result<()> {
  use anydb_usage::UsageRollupCfg;
  let cfg = UsageRollupCfg {
    realtime_cap: 4,
    recent_cap: 4,
    internal_cap: 2,
    max_pending_bucket: 1,
  };
  let mut rollup = UsageRollup::with_cfg(cfg)?;
  assert!(rollup.ingest(slice(10, 1_000)));
  assert!(rollup.ingest(slice(20, 3_600_000)));
  assert_eq!(rollup.hourly_cnt(), 1);
  assert!(rollup.dropped_pending_cnt() >= 1);
  let json = rollup.render_json(&UsageFilter::default());
  assert!(json.contains("\"sql_cpu_us\":10"), "{json}");
  assert!(json.contains("\"sql_cpu_us\":20"), "{json}");
  Ok(())
}

#[test]
fn excluded_begin_bound_skips_the_first_key() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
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
    let first_key = scanned[0].key.to_vec();

    let range = KeyRange::with_bound(KeyBound::Excluded(first_key.clone()), whole.end.clone());
    let rest = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("scan after excluded begin");
    assert_eq!(rest.len(), 2);
    assert!(rest.iter().all(|row| row.key.to_vec() != first_key));

    store
      .delete_range(UsageTarget::Engine(EngineKind::Pg), &range, budget, &abort)
      .await
      .expect("delete after excluded begin");
    let after = store
      .scan_range(UsageTarget::Engine(EngineKind::Pg), &whole, budget, &abort)
      .await
      .expect("rescan");
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].key.to_vec(), first_key);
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
      TenantId::new(5),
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
