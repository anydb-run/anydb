//! TiKV usage store: multi-keyspace merge, idempotent replay and pagination.

pub mod support;
use core::slice;
use std::time::{Duration, Instant};

use anydb_base::{
  DatabaseId, EngineKind, KeyBound, KeyRange, OrgId, RoleId, TimeoutBudget, UsageSlice, UserId,
};
use anydb_catalog::commit_mutation_li_at;
use anydb_engine_spi::UsageSinkSpi;
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_mock::MockCluster;
use anydb_tuple::KeyBuf;
use anydb_usage::{
  Error, FlushToken, HOUR_MS, Progress, STORAGE_THRESHOLD, SYS_USAGE_ENGINE_HOURLY,
  SYS_USAGE_ORG_HOURLY, SYS_USAGE_STORAGE_HOURLY, StorageObject, StoragePeriod, StorageTransition,
  StorageUsage, TiKvUsageStore, UsageCounter, UsageFilter, UsageKey, UsageOwner, UsagePeriod,
  UsageRollup, UsageRow, UsageStore, UsageTarget, UsageTotal, active_bucket_key, channel,
  channel_pair, channel_with_id, decode_total_value, decode_value, encode_total_value,
  encode_value, engine_hourly_key, flush_seq_key, org_hourly_key, table_range,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};
use support::{
  MemoryUsageStore,
  clock_client::{ClockClient, clock_hour},
};

fn client(cluster: &MockCluster, name: &str) -> ClockClient {
  cluster.add_keyspace(name);
  let codec = cluster.codec(name).expect("keyspace codec");
  ClockClient::new(cluster.clone(), codec)
}

fn tikv_store() -> TiKvUsageStore<ClockClient> {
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
    OrgId::new(5),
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
    OrgId::new(5),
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
    key: org_hourly_key(5, bucket, 9),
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

async fn org_hourly_cpu(store: &TiKvUsageStore<ClockClient>, bucket: u64) -> Option<u64> {
  let (budget, abort) = budget_and_abort();
  let row_li = store
    .scan_range(
      UsageTarget::Sys,
      &table_range(SYS_USAGE_ORG_HOURLY),
      budget,
      &abort,
    )
    .await
    .expect("sys scan");
  row_li
    .iter()
    .find(|row| {
      anydb_usage::decode_org_key(&row.key).is_some_and(|part| {
        part.table_id == SYS_USAGE_ORG_HOURLY && part.org_id == 5 && part.bucket == bucket
      })
    })
    .and_then(|row| decode_total_value(&row.value).ok())
    .map(|total| total.sql_cpu_us)
}

async fn hourly_cpu(store: &TiKvUsageStore<ClockClient>, bucket: u64) -> Option<u64> {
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
        &table_range(SYS_USAGE_ORG_HOURLY),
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
    assert_eq!(org_hourly_cpu(&store, 0).await, Some(20));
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
    assert_eq!(org_hourly_cpu(&store, 0).await, Some(20));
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
    internal.org_id = 0;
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

fn resize(owner: UsageOwner, at_ms: u64, before: u64, after: u64) -> StorageTransition {
  StorageTransition {
    at_ms,
    before: (before != 0).then_some(StorageObject {
      owner,
      byte: before,
    }),
    after: (after != 0).then_some(StorageObject { owner, byte: after }),
  }
}

fn holder(id: u64) -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(5),
    db_id: DatabaseId::new(6),
    user_id: Some(UserId::new(id)),
    engine: EngineKind::Pg,
  }
}

fn period(begin_hour: u64, end_hour: u64, opening_byte: u64) -> StoragePeriod {
  StoragePeriod {
    begin_hour,
    end_hour,
    opening_byte,
    confirmed_until_hour: end_hour,
  }
}

#[test]
fn storage_flush_obeys_minute_threshold_and_hourly_tail() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let (_sink, mut c) = channel_with_id(8, 9, 7);
    let owner = holder(1);
    let size = STORAGE_THRESHOLD;
    c.storage.record(resize(owner, 0, 0, size - 1))?;
    c.storage.advance(60_000)?;
    c.ingest(slice(42, 0));
    c.flush(&store, budget, &abort).await?;
    assert_eq!(hourly_cpu(&store, 0).await, Some(42));
    assert!(
      store
        .scan_range(
          UsageTarget::Engine(EngineKind::Pg),
          &table_range(SYS_USAGE_STORAGE_HOURLY),
          budget,
          &abort
        )
        .await?
        .is_empty()
    );
    c.storage.record(resize(owner, 60_000, size - 1, size))?;
    assert!(matches!(
      c.storage.advance(60_001),
      Err(Error::InvalidUsage)
    ));
    assert_eq!(c.flush(&store, budget, &abort).await?, 0);
    c.storage.advance(120_000)?;
    assert_eq!(
      c.flush_in(Instant::now(), Duration::from_secs(60)),
      Some(Duration::ZERO)
    );
    assert_eq!(c.flush(&store, budget, &abort).await?, 1);
    assert!(c.storage.record(resize(owner, 119_999, size, 1)).is_err());
    c.storage.record(resize(owner, 120_000, size, 0))?;
    c.storage.advance(180_000)?;
    assert_eq!(c.flush(&store, budget, &abort).await?, 1);
    c.storage.record(resize(owner, 180_000, 0, 1))?;
    c.storage.record(resize(owner, HOUR_MS - 1, 1, 2))?;
    c.storage.advance(HOUR_MS)?;
    assert_eq!(c.flush(&store, budget, &abort).await?, 1);
    let usage = store
      .storage_usage(owner, period(0, 1, 0), budget, &abort)
      .await?;
    assert_eq!(
      usage,
      StorageUsage {
        closing_byte: 2,
        byte_ms: u128::from(size * 120_000 - 60_000 + HOUR_MS - 180_000 + 1)
      }
    );
    c.storage.advance(25 * HOUR_MS)?;
    assert_eq!(c.flush(&store, budget, &abort).await?, 0);
    let usage = store
      .storage_usage(owner, period(1, 25, usage.closing_byte), budget, &abort)
      .await?;
    assert_eq!(usage.byte_ms, u128::from(48 * HOUR_MS));
    assert_eq!(
      store
        .scan_range(
          UsageTarget::Engine(EngineKind::Pg),
          &table_range(SYS_USAGE_STORAGE_HOURLY),
          budget,
          &abort
        )
        .await?
        .len(),
      1
    );
    Ok(())
  })
}

#[test]
fn storage_preserves_transient_occupancy_and_merges_writer_replay() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let size = 100_000_000;
    for node in [1, 2, 1] {
      let (_sink, mut c) = channel_with_id(8, node, 9);
      if node == 1 {
        c.storage.record(resize(owner, 0, 0, size))?;
        c.storage.record(resize(holder(2), HOUR_MS / 2, 0, size))?;
        c.storage.record(resize(holder(2), 0, 0, 0))?;
        c.storage
          .record(resize(holder(2), HOUR_MS - 500, size, 0))?;
        c.storage.record(resize(holder(3), 77, 0, size))?;
        c.storage.record(resize(holder(3), 77, size, 0))?;
      } else {
        c.storage.record(resize(owner, HOUR_MS / 2, size, 0))?;
      }
      c.storage.advance(HOUR_MS)?;
      let written = c.flush(&store, budget, &abort).await?;
      assert_eq!(written, if node == 1 { 3 } else { 2 });
    }
    let mut window = period(0, 1, 0);
    let usage = store.storage_usage(owner, window, budget, &abort).await?;
    assert_eq!(
      usage,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(size * HOUR_MS / 2)
      }
    );
    let usage = store
      .storage_usage(holder(2), window, budget, &abort)
      .await?;
    assert_eq!(usage.byte_ms, u128::from(size * (HOUR_MS / 2 - 500)));
    window.confirmed_until_hour = 0;
    assert!(matches!(
      store.storage_usage(owner, window, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    Ok(())
  })
}

#[test]
fn concurrent_equal_growth_is_additive_but_lost_ack_is_idempotent() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "pg"));
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let writer = |node| {
      let (_sink, mut collector) = channel_with_id(8, node, 23);
      collector
        .storage
        .record(resize(owner, 0, 0, STORAGE_THRESHOLD))?;
      collector.storage.advance(60_000)?;
      Ok::<_, Error>(collector)
    };
    let mut first = writer(1)?;
    let mut second = writer(2)?;
    cluster.inject_prewrite_conflict();
    let (left, right) = hio::join(
      first.flush(&store, budget, &abort),
      second.flush(&store, budget, &abort),
    )
    .await;
    assert_eq!((left?, right?), (2, 2));
    // The first writer lost its reply and resends the original batch.
    let write_cnt = cluster.prewrite_call_cnt();
    let commit_cnt = cluster.commit_call_cnt();
    writer(1)?.flush(&store, budget, &abort).await?;
    assert_eq!(cluster.prewrite_call_cnt(), write_cnt);
    assert_eq!(cluster.commit_call_cnt(), commit_cnt);
    let usage = store
      .storage_usage(owner, period(0, 1, 0), budget, &abort)
      .await?;
    assert_eq!(usage.closing_byte, 2 * STORAGE_THRESHOLD);
    assert_eq!(usage.byte_ms, u128::from(2 * STORAGE_THRESHOLD * HOUR_MS));
    Ok(())
  })
}

#[test]
fn second_writer_adds_cpu_without_rewriting_activity() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"));
    let (budget, abort) = budget_and_abort();
    let marker = active_bucket_key(5, 7);
    let physical = cluster.codec("sys").expect("sys codec").pack_key(&marker);
    let row_li = [
      sys_row(7, 10),
      UsageRow {
        target: UsageTarget::Sys,
        key: marker,
        value: KeyBuf::new(),
      },
    ];
    let token = FlushToken {
      node_id: 1,
      boot_epoch: 1,
      seq: 1,
    };
    store
      .merge_target(UsageTarget::Sys, token, &row_li, budget, &abort)
      .await?;
    let ts = cluster.tso_one();
    assert_eq!(cluster.get_value(&physical, ts), Some(Vec::new()));
    let peer = FlushToken {
      node_id: 2,
      ..token
    };
    store
      .merge_target(UsageTarget::Sys, peer, &row_li, budget, &abort)
      .await?;
    assert!(!cluster.has_commit_after(&physical, ts));
    assert_eq!(org_hourly_cpu(&store, 7).await, Some(20));
    Ok(())
  })
}

#[test]
fn older_boot_cannot_reopen_a_committed_batch() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"));
    let (budget, abort) = budget_and_abort();
    let row_li = [sys_row(4, 10)];
    let old = FlushToken {
      node_id: 9,
      boot_epoch: store.writer_epoch().await?,
      seq: 31,
    };
    let new = FlushToken {
      boot_epoch: store.writer_epoch().await?,
      seq: 1,
      ..old
    };
    for token in [old, new] {
      store
        .merge_target(UsageTarget::Sys, token, &row_li, budget, &abort)
        .await?;
    }
    let before = cluster.prewrite_call_cnt();
    assert!(matches!(
      store
        .merge_target(UsageTarget::Sys, old, &row_li, budget, &abort)
        .await,
      Err(Error::StaleWriter)
    ));
    store
      .merge_target(UsageTarget::Sys, new, &row_li, budget, &abort)
      .await?;
    assert_eq!(cluster.prewrite_call_cnt(), before);
    assert_eq!(org_hourly_cpu(&store, 4).await, Some(20));
    Ok(())
  })
}

#[test]
fn superseded_collector_stops_before_other_targets_and_releases_waiters() -> anydb_usage::Result<()>
{
  MockRuntime::new().expect("runtime").block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let current = FlushToken {
      node_id: 9,
      boot_epoch: 2,
      seq: 1,
    };
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        current,
        &[engine_row(0, 10)],
        budget,
        &abort,
      )
      .await?;
    let (sink, mut old) = channel_with_id(4, 9, 1);
    sink.record_slice(slice(10, 1000));
    let (worker, result) = hio::join(sink.flush(), async {
      while let Some(delta) = old.recv(budget, &abort).await.unwrap() {
        old.ingest(delta);
      }
      old.flush(&store, budget, &abort).await
    })
    .await;
    assert!(matches!(result, Err(Error::StaleWriter)));
    assert!(worker.is_err());
    assert!(old.is_fenced());
    assert_eq!(old.flush_in(Instant::now(), Duration::from_secs(60)), None);
    assert_eq!(hourly_cpu(&store, 0).await, Some(10));
    assert_eq!(org_hourly_cpu(&store, 0).await, None);
    Ok(())
  })
}

#[test]
fn cpu_by_user_is_exact_across_writers_hours_and_engines() -> anydb_usage::Result<()> {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store().with_engine(EngineKind::Valkey, client(&cluster, "vk"));
    let (budget, abort) = budget_and_abort();
    let org_id = OrgId::new(5);
    let db_id = DatabaseId::new(6);
    let period = UsagePeriod {
      org_id,
      db_id,
      engine: EngineKind::Pg,
      begin_hour: 1,
      end_hour: 2,
      confirmed_until_hour: 3,
    };
    for (node, cpu_ns) in [(1, 4_000_000), (2, 6_000_000), (1, 4_000_000)] {
      let (sink, c) = channel_with_id(16, node, 9);
      let mut collector = c.billing_only();
      for (engine, user, hour, ns, internal) in [
        (EngineKind::Pg, 17, 1, cpu_ns, false),
        (EngineKind::Pg, 17, 1, 500, false),
        (EngineKind::Pg, 18, 1, 1_000_000, false),
        (EngineKind::Pg, 0, 1, 100, false),
        (EngineKind::Pg, 17, 2, 900, false),
        (EngineKind::Pg, 17, 1, 500, true),
        (EngineKind::Pg, 19, 1, 0, false),
        (EngineKind::Valkey, 17, 1, 9, false),
      ] {
        let mut delta = UsageSlice::new(engine, node, org_id, db_id, RoleId::new(node));
        delta.user_id = user;
        delta.cpu_ns = ns;
        delta.window_start_ms = hour * HOUR_MS;
        delta.net_byte_cnt = 42;
        assert!(sink.record_slice(delta.with_internal(internal)));
      }
      collector.flush(&store, budget, &abort).await?;
      assert_eq!(collector.flush(&store, budget, &abort).await?, 0);
    }
    let usage = store.cpu_usage(period, budget, &abort).await?;
    let user = Some(UserId::new(17));
    assert_eq!(usage.len(), 3);
    assert_eq!(usage[&user], 10_001_000);
    assert_eq!(usage[&Some(UserId::new(18))], 2_000_000);
    assert_eq!(usage[&None], 200);
    assert_eq!(usage.values().sum::<u128>(), 12_001_200);
    let other = UsagePeriod {
      engine: EngineKind::Valkey,
      ..period
    };
    assert_eq!(store.cpu_usage(other, budget, &abort).await?[&user], 18);
    let next = UsagePeriod {
      begin_hour: 2,
      end_hour: 3,
      ..period
    };
    assert_eq!(store.cpu_usage(next, budget, &abort).await?[&user], 1800);
    let gap = UsagePeriod {
      confirmed_until_hour: 1,
      ..period
    };
    assert!(matches!(
      store.cpu_usage(gap, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    let other_org = UsagePeriod {
      org_id: OrgId::new(77),
      ..period
    };
    assert!(store.cpu_usage(other_org, budget, &abort).await?.is_empty());
    Ok(())
  })
}

#[test]
fn database_usage_carries_idle_holders_across_periods_without_writes() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "pg"));
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      org_id: OrgId::new(5),
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(6),
      user_id: None,
    };
    let period = UsagePeriod {
      org_id: owner.org_id,
      engine: owner.engine,
      db_id: owner.db_id,
      begin_hour: 24,
      end_hour: 26,
      confirmed_until_hour: 26,
    };
    let holder = Some(UserId::new(45));
    let executor = Some(UserId::new(87));
    for node in [1, 2, 1] {
      let (_, c) = channel_with_id(16, node, 7);
      let mut c = c.billing_only();
      let mut delta = slice(1, 24 * HOUR_MS);
      delta.user_id = 87;
      delta.cpu_ns = 999;
      c.ingest(delta);
      let idle = UsageOwner {
        user_id: holder,
        ..owner
      };
      c.storage.record(resize(idle, 0, 0, 10))?;
      c.storage.record(resize(owner, 23 * HOUR_MS, 0, 8))?;
      c.storage
        .record(resize(owner, 25 * HOUR_MS + HOUR_MS / 2, 8, 0))?;
      c.storage.record(resize(idle, 26 * HOUR_MS, 10, 0))?;
      c.storage.stage_pending();
      c.flush(&store, budget, &abort).await?;
    }
    let before = cluster.prewrite_call_cnt();
    let share = store.database_usage(period, budget, &abort).await?;
    assert_eq!(share.len(), 3);
    assert_eq!(share[&executor].cpu_ns, 1998);
    assert_eq!(share[&executor].storage, StorageUsage::default());
    assert_eq!(
      share[&holder].storage,
      StorageUsage {
        closing_byte: 20,
        byte_ms: u128::from(40 * HOUR_MS)
      }
    );
    assert_eq!(
      share[&None].storage,
      StorageUsage {
        closing_byte: 0,
        byte_ms: u128::from(24 * HOUR_MS)
      }
    );
    let gap = UsagePeriod {
      confirmed_until_hour: 25,
      ..period
    };
    assert!(matches!(
      store.database_usage(gap, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    let next = UsagePeriod {
      begin_hour: 27,
      end_hour: 28,
      confirmed_until_hour: 28,
      ..period
    };
    assert!(store.database_usage(next, budget, &abort).await?.is_empty());
    assert_eq!(before, cluster.prewrite_call_cnt());
    Ok(())
  })
}

#[test]
fn interrupted_registration_can_retry_without_a_false_gap() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let pg = client(&cluster, "anydb_pg");
    let store =
      TiKvUsageStore::new(client(&cluster, "anydb_sys")).with_engine(EngineKind::Pg, pg.clone());
    let (budget, abort) = budget_and_abort();
    let engine = EngineKind::Pg;
    let target = UsageTarget::Engine(engine);
    clock_hour(5);
    // An empty progress value left by a crashed process forces the source
    // scan to fail after the reservation is durable.
    let key = flush_seq_key(target, 8);
    let ts = pg.tso().await?;
    commit_mutation_li_at(
      &pg,
      ts,
      vec![MutationEntry::put(key.as_slice(), &[])],
      key.as_slice(),
      budget,
      "test",
    )
    .await?;
    assert!(matches!(
      store.register_writer(engine, 7, budget, &abort).await,
      Err(Error::CorruptValue)
    ));
    for id in [8, 9] {
      let key = flush_seq_key(target, id);
      let range = KeyRange::with_bound(
        KeyBound::Included(key.to_vec()),
        KeyBound::Included(key.to_vec()),
      );
      store.delete_range(target, &range, budget, &abort).await?;
    }
    let source_li = store.source_progress(engine, budget, &abort).await?;
    assert_eq!(source_li.len(), 1);
    assert_eq!(source_li[0].engine, engine);
    assert_eq!(source_li[0].node_id, 7);
    assert_eq!(source_li[0].progress, Progress::Starting(5));
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    assert!(matches!(
      store.confirmed_usage(owner, 0, 5, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    clock_hour(6);
    let _writer = store.register_writer(engine, 7, budget, &abort).await?;
    let source_li = store.source_progress(engine, budget, &abort).await?;
    assert!(
      source_li
        .iter()
        .any(|source| { source.node_id == 7 && source.progress == Progress::Active(6) })
    );
    Ok(())
  })
}

#[test]
fn confirmation_waits_for_idle_writer_and_preserves_crash_gap() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = TiKvUsageStore::new(client(&cluster, "sys"))
      .with_engine(EngineKind::Pg, client(&cluster, "pg"));
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    let read = |end| store.confirmed_usage(owner, 0, end, budget, &abort);
    assert!(matches!(read(1).await, Err(Error::InvalidUsage)));
    clock_hour(0);
    let (_tx, rx) = channel_pair(16);
    let mut a = rx.into_metered(
      store
        .register_writer(owner.engine, 1, budget, &abort)
        .await?,
    );
    let (_tx, rx) = channel_pair(16);
    let mut b = rx.into_metered(
      store
        .register_writer(owner.engine, 2, budget, &abort)
        .await?,
    );
    let before = cluster.prewrite_call_cnt();
    assert_eq!(
      b.flush_in(Instant::now(), Duration::from_secs(60)),
      Some(Duration::from_millis(HOUR_MS - 1_000_000))
    );
    b.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(before, cluster.prewrite_call_cnt());
    let mut delta = slice(0, 0);
    delta.cpu_ns = 123;
    a.storage.record(resize(owner, 0, 0, 12))?;
    a.ingest(delta);
    clock_hour(1);
    assert_eq!(
      a.flush_in(
        Instant::now() + Duration::from_millis(HOUR_MS),
        Duration::from_secs(60)
      ),
      Some(Duration::ZERO)
    );
    a.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert!(matches!(read(1).await, Err(Error::InvalidUsage)));
    let writes = cluster.prewrite_call_cnt();
    b.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(cluster.prewrite_call_cnt(), writes + 1);
    let share = read(1).await?;
    assert_eq!(share[&None].cpu_ns, 123);
    assert_eq!(share[&None].storage.byte_ms, u128::from(12 * HOUR_MS));
    // A worker that hands off late cannot change the sealed hour.
    a.ingest(delta);
    b.finish_input(|_| {});
    b.flush_metered(&store, budget, &abort, |_| {}).await?;
    clock_hour(2);
    a.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(read(1).await?, share);
    assert_eq!(read(2).await?[&None].cpu_ns, 246);
    // A crash and takeover must neither erase a gap nor block new ingestion.
    clock_hour(3);
    let (_tx, rx) = channel_pair(16);
    let mut replacement = rx.into_metered(
      store
        .register_writer(owner.engine, 1, budget, &abort)
        .await?,
    );
    assert!(matches!(
      a.flush_metered(&store, budget, &abort, |_| {}).await,
      Err(Error::StaleWriter)
    ));
    assert!(a.is_fenced());
    replacement.ingest(delta);
    clock_hour(4);
    replacement.finish_input(|_| {});
    replacement
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    assert_eq!(read(2).await?[&None].cpu_ns, 246);
    assert!(matches!(read(3).await, Err(Error::InvalidUsage)));
    let (_tx, rx) = channel_pair(16);
    let mut third = rx.into_metered(
      store
        .register_writer(owner.engine, 1, budget, &abort)
        .await?,
    );
    clock_hour(5);
    third.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert!(matches!(read(5).await, Err(Error::InvalidUsage)));
    Ok(())
  })
}

#[test]
fn aborted_hour_retries_before_confirming_and_clean_restart_advances() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    clock_hour(0);
    let (_tx, rx) = channel_pair(8);
    let mut c = rx.into_metered(
      store
        .register_writer(owner.engine, 9, budget, &abort)
        .await?,
    );
    c.storage.record(resize(owner, 1, 0, 10))?;
    clock_hour(1);
    let canceled = AbortSource::new();
    canceled.abort();
    assert!(matches!(
      c.flush_metered(&store, budget, &canceled.token(), |_| {})
        .await,
      Err(Error::Canceled)
    ));
    assert!(matches!(
      store.confirmed_usage(owner, 0, 1, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    c.finish_input(|_| {});
    c.flush_metered(&store, budget, &abort, |_| {}).await?;
    let confirmed = store.confirmed_usage(owner, 0, 1, budget, &abort).await?;
    assert_eq!(confirmed[&None].storage.closing_byte, 10);
    assert!(
      store
        .confirmed_usage(owner, 0, 2, budget, &abort)
        .await
        .is_err()
    );
    clock_hour(2);
    let (_tx, rx) = channel_pair(8);
    let mut next = rx.into_metered(
      store
        .register_writer(owner.engine, 9, budget, &abort)
        .await?,
    );
    clock_hour(3);
    next.flush_metered(&store, budget, &abort, |_| {}).await?;
    let next = store.confirmed_usage(owner, 0, 3, budget, &abort).await?;
    assert_eq!(
      next[&None].storage.byte_ms,
      u128::from(10 * (3 * HOUR_MS - 1))
    );
    Ok(())
  })
}

#[test]
fn a_target_replay_is_independent_of_other_engines() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store().with_engine(EngineKind::Valkey, client(&cluster, "vk"));
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      engine: EngineKind::Valkey,
      user_id: None,
      ..holder(1)
    };
    for include_pg in [false, true] {
      let (_tx, collector) = channel_with_id(8, 9, 100);
      let mut collector = collector.billing_only();
      // The PG storage target is staged first on the second run.
      if include_pg {
        collector.storage.record(resize(holder(2), 0, 0, 5))?;
      }
      collector.storage.stage_pending();
      let mut vk = UsageSlice::new(owner.engine, 9, owner.org_id, owner.db_id, RoleId::new(7));
      vk.cpu_ns = 50;
      collector.ingest(vk);
      collector.flush(&store, budget, &abort).await?;
    }
    let period = UsagePeriod {
      engine: owner.engine,
      org_id: owner.org_id,
      db_id: owner.db_id,
      begin_hour: 0,
      end_hour: 1,
      confirmed_until_hour: 1,
    };
    assert_eq!(store.cpu_usage(period, budget, &abort).await?[&None], 50);
    Ok(())
  })
}

#[test]
fn slow_joiner_cannot_reopen_a_confirmed_hour_and_interruption_is_visible()
-> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let owner = UsageOwner {
      user_id: None,
      ..holder(1)
    };
    clock_hour(2);
    let (_tx, rx) = channel_pair(8);
    let mut old = rx.into_metered(
      store
        .register_writer(owner.engine, 1, budget, &abort)
        .await?,
    );
    old.finish_input(|_| {});
    old.flush_metered(&store, budget, &abort, |_| {}).await?;
    clock_hour(1);
    let (tx, rx) = channel_pair(8);
    let mut late = rx.into_metered(
      store
        .register_writer(owner.engine, 2, budget, &abort)
        .await?,
    );
    late.storage.record(resize(owner, 2 * HOUR_MS, 0, 16))?;
    let mut delta = slice(0, HOUR_MS);
    delta.cpu_ns = 8;
    late.ingest(delta);
    late.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert!(
      store
        .confirmed_usage(owner, 0, 2, budget, &abort)
        .await?
        .is_empty()
    );
    // The slice queued before the cut belongs to hour two.
    delta.window_start_ms = 2 * HOUR_MS;
    assert!(tx.sink().record_slice(delta));
    clock_hour(3);
    late.flush_metered(&store, budget, &abort, |_| {}).await?;
    let share = store.confirmed_usage(owner, 0, 3, budget, &abort).await?;
    assert_eq!(share[&None].cpu_ns, 16);
    assert_eq!(share[&None].storage.closing_byte, 16);
    clock_hour(4);
    late.interrupt_input();
    late.flush_metered(&store, budget, &abort, |_| {}).await?;
    let source_li = store.source_progress(owner.engine, budget, &abort).await?;
    assert!(
      source_li
        .iter()
        .any(|source| { source.node_id == 1 && source.progress == Progress::Closed(2) })
    );
    assert!(
      source_li
        .iter()
        .any(|source| { source.node_id == 2 && source.progress == Progress::Gap(3) })
    );
    assert!(
      store
        .confirmed_usage(owner, 0, 4, budget, &abort)
        .await
        .is_err()
    );
    Ok(())
  })
}

#[test]
fn publishable_hour_waits_for_sources_and_pauses_on_gap() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let engine = EngineKind::Pg;
    assert_eq!(store.publishable_hour(engine, budget, &abort).await?, None);
    clock_hour(0);
    let (_tx, rx) = channel_pair(8);
    let mut first = rx.into_metered(store.register_writer(engine, 1, budget, &abort).await?);
    assert_eq!(
      store.publishable_hour(engine, budget, &abort).await?,
      Some(0)
    );
    clock_hour(1);
    first.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert_eq!(
      store.publishable_hour(engine, budget, &abort).await?,
      Some(1)
    );
    clock_hour(2);
    let (_tx, _rx) = channel_pair(8);
    let _replacement = store.register_writer(engine, 1, budget, &abort).await?;
    assert!(matches!(
      store.publishable_hour(engine, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    Ok(())
  })
}
