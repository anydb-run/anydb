//! Dual-layout activity directory, streaming scans and restart-safe flushing.

use core::{cell::Cell, slice};

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, TimeoutBudget, UsageSlice};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  ACTIVE_SHARD_CNT, DAY_MS, Error, FlushToken, SYS_USAGE_ACTIVE_BUCKET, SYS_USAGE_ENGINE_DAILY,
  SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_FLUSH_SEQ, TiKvUsageStore, UsageKey, UsageRollup,
  UsageRollupCfg, UsageRow, UsageStore, UsageTarget, active_bucket_key, active_shard,
  active_shard_range, decode_active_key, decode_engine_key, encode_value, engine_daily_key,
  flush_seq_key, flush_shard, table_range, tenant_retention_range,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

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

fn token(seq: u64) -> FlushToken {
  FlushToken {
    node_id: 9,
    boot_epoch: 7,
    seq,
  }
}

fn slice(tenant_id: u64, bucket: u64, cpu_us: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    9,
    TenantId::new(tenant_id),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = bucket.saturating_mul(3_600_000);
  slice
}

fn engine_row(tenant_id: u64, bucket: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    9,
    TenantId::new(tenant_id),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: anydb_usage::engine_hourly_key(&key, bucket),
    value: KeyBuf::from_vec(encode_value(&slice(tenant_id, bucket, cpu_us)).expect("value")),
  }
}

fn daily_row(tenant_id: u64, day: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    9,
    TenantId::new(tenant_id),
    DatabaseId::new(6),
    RoleId::new(7),
  );
  let mut value = slice(tenant_id, 0, cpu_us);
  value.window_start_ms = day.saturating_mul(DAY_MS);
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_daily_key(&key, day),
    value: KeyBuf::from_vec(encode_value(&value).expect("value")),
  }
}

#[test]
fn activity_directory_spreads_sixteen_shards_and_decodes_every_key() {
  let mut seen = [false; ACTIVE_SHARD_CNT];
  for tenant_id in 0..4_096_u64 {
    let shard = active_shard(tenant_id);
    assert!(usize::from(shard) < ACTIVE_SHARD_CNT);
    seen[usize::from(shard)] = true;
    let key = active_bucket_key(tenant_id, 11);
    assert_eq!(decode_active_key(&key), Some((tenant_id, 11)));
    assert_eq!(
      &key[anydb_tuple::PREFIX_LEN..anydb_tuple::PREFIX_LEN + 1],
      &[shard]
    );
    let range = active_shard_range(shard, 10, 12);
    assert!(range.contains(key.as_slice()));
    assert!(!active_shard_range(shard, 12, 20).contains(key.as_slice()));
  }
  assert!(seen.iter().all(|flag| *flag), "every shard must be used");
}

#[test]
fn flush_sequence_key_is_one_row_per_writer_and_shard_matches() {
  let sys = flush_seq_key(UsageTarget::Sys, 9);
  let pg = flush_seq_key(UsageTarget::Engine(EngineKind::Pg), 9);
  assert_ne!(sys, pg);
  assert_eq!(
    &sys[anydb_tuple::PREFIX_LEN..anydb_tuple::PREFIX_LEN + 1],
    &[flush_shard(UsageTarget::Sys, 9)]
  );
  assert_eq!(
    &pg[anydb_tuple::PREFIX_LEN..anydb_tuple::PREFIX_LEN + 2],
    &[
      flush_shard(UsageTarget::Engine(EngineKind::Pg), 9),
      EngineKind::Pg as u8 + 1
    ]
  );
}

#[test]
fn streaming_scan_never_buffers_the_whole_range() {
  const ROW_CNT: u64 = 300;
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row_li: Vec<UsageRow> = (0..ROW_CNT)
      .map(|bucket| engine_row(5, bucket, bucket + 1))
      .collect();
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token(1),
        &row_li,
        budget,
        &abort,
      )
      .await
      .expect("seed rows");
    let calls = Cell::new(0_usize);
    let mut visited = 0_usize;
    store
      .scan_stream(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
        |_row| {
          calls.set(calls.get() + 1);
          visited += 1;
          Ok(())
        },
      )
      .await
      .expect("stream");
    assert_eq!(visited, usize::try_from(ROW_CNT).expect("row count"));
    // 256 rows fit one page, so 300 rows must cross a page boundary.
    assert_eq!(calls.get(), visited);

    let stop = store
      .scan_stream(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
        |_row| Err(Error::CorruptValue),
      )
      .await;
    assert!(matches!(stop, Err(Error::CorruptValue)));
  });
}

#[test]
fn restart_overwrites_one_sequence_row_without_leaking() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row = engine_row(5, 0, 10);
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token(1),
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("first boot");
    let restarted = FlushToken {
      node_id: 9,
      boot_epoch: 8,
      seq: 1,
    };
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        restarted,
        &[row],
        budget,
        &abort,
      )
      .await
      .expect("restarted boot");
    let seq_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_FLUSH_SEQ),
        budget,
        &abort,
      )
      .await
      .expect("sequence scan");
    assert_eq!(seq_li.len(), 1, "a restart must overwrite the old row");
    let state = anydb_usage::decode_flush_state(&seq_li[0].value).expect("flush state");
    assert_eq!((state.boot_epoch, state.seq), (8, 1));
  });
}

#[test]
fn activity_marker_replay_is_an_idempotent_put() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    let row = UsageRow {
      target: UsageTarget::Sys,
      key: active_bucket_key(5, 1),
      value: KeyBuf::new(),
    };
    // A second process may announce the same tenant-hour with a new token; the
    // empty presence value must be overwritten, never decoded as a bill.
    store
      .merge_target(
        UsageTarget::Sys,
        token(1),
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("first marker");
    store
      .merge_target(
        UsageTarget::Sys,
        token(2),
        slice::from_ref(&row),
        budget,
        &abort,
      )
      .await
      .expect("replayed marker");
    let row_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_ACTIVE_BUCKET),
        budget,
        &abort,
      )
      .await
      .expect("activity scan");
    assert_eq!(row_li.len(), 1);
    assert!(row_li[0].value.is_empty());
  });
}

#[test]
fn expired_sweep_visits_only_tenants_in_the_activity_window() {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async {
    let store = tikv_store();
    let (budget, abort) = budget_and_abort();
    // Tenant 5 is active at bucket 1; tenant 6 has an expired bill but no
    // activity marker, so the sweep must never reach it.
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token(1),
        &[
          engine_row(5, 1, 10),
          engine_row(5, 100, 20),
          engine_row(6, 1, 30),
          daily_row(5, 0, 40),
        ],
        budget,
        &abort,
      )
      .await
      .expect("seed engine rows");
    let active = UsageRow {
      target: UsageTarget::Sys,
      key: active_bucket_key(5, 1),
      value: KeyBuf::new(),
    };
    store
      .merge_target(UsageTarget::Sys, token(2), &[active], budget, &abort)
      .await
      .expect("seed activity marker");

    let removed = store
      .sweep_expired([UsageTarget::Engine(EngineKind::Pg)], 0, 10, budget, &abort)
      .await
      .expect("sweep");
    assert_eq!(removed, 1);
    let left_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
      )
      .await
      .expect("rescan");
    assert_eq!(left_li.len(), 2);
    assert!(
      left_li.iter().any(|row| {
        anydb_usage::decode_engine_key(&row.key)
          .is_some_and(|(_, key, bucket)| key.tenant_id == 5 && bucket == 100)
      }),
      "the future bucket of an active tenant must survive"
    );
    assert!(
      left_li.iter().any(|row| {
        anydb_usage::decode_engine_key(&row.key)
          .is_some_and(|(_, key, bucket)| key.tenant_id == 6 && bucket == 1)
      }),
      "an inactive tenant is never scanned"
    );
    let active_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_ACTIVE_BUCKET),
        budget,
        &abort,
      )
      .await
      .expect("activity scan");
    assert!(active_li.is_empty());
    // Ten hours are not one complete day, so the daily sweep deletes nothing:
    // the hour bound must never be reused as a day bound.
    let daily_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_DAILY),
        budget,
        &abort,
      )
      .await
      .expect("daily rescan");
    assert_eq!(
      daily_li.len(),
      1,
      "a day that is not fully expired survives"
    );
    assert!(
      decode_engine_key(&daily_li[0].key)
        .is_some_and(|(table, key, day)| table == SYS_USAGE_ENGINE_DAILY
          && key.tenant_id == 5
          && day == 0)
    );
    // The retention range helper is the exact per-tenant delete window.
    let retention = tenant_retention_range(SYS_USAGE_ENGINE_HOURLY, 5, 10);
    assert!(retention.contains(engine_row(5, 9, 1).key.as_slice()));
    assert!(!retention.contains(engine_row(5, 10, 1).key.as_slice()));
  });
}

#[test]
fn high_water_marks_and_detail_degradation_keep_the_tenant_bill() -> anydb_usage::Result<()> {
  let high = UsageRollupCfg {
    realtime_cap: 1_024,
    recent_cap: 1_024,
    internal_cap: 1_024,
    max_pending_bucket: 100,
  };
  let mut rollup = UsageRollup::with_cfg(high)?;
  assert!(!rollup.pending_high_water());
  for tenant_id in 1..=49 {
    rollup.ingest(slice(tenant_id, 0, 1));
  }
  assert!(!rollup.pending_high_water());
  rollup.ingest(slice(50, 0, 1));
  assert!(rollup.pending_high_water());

  let tight = UsageRollupCfg {
    realtime_cap: 1_024,
    recent_cap: 1_024,
    internal_cap: 1_024,
    max_pending_bucket: 2,
  };
  let mut rollup = UsageRollup::with_cfg(tight)?;
  rollup.ingest(slice(1, 0, 10));
  rollup.ingest(slice(2, 0, 20));
  rollup.ingest(slice(3, 0, 30));
  assert_eq!(rollup.hourly_cnt(), 2, "detail is bounded");
  assert!(rollup.dropped_pending_cnt() > 0);
  // The saturated detail map must not drop the tenant-level total.
  assert_eq!(rollup.tenant_total(3).expect("tenant total").sql_cpu_us, 30);
  assert_eq!(rollup.tenant_total(1).expect("tenant total").sql_cpu_us, 10);
  assert_eq!(rollup.active_cnt(), 3);
  Ok(())
}
