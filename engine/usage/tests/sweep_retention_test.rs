//! The hourly retention bound sweeps only the last fully expired day.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, TimeoutBudget, UsageSlice};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_tuple::KeyBuf;
use anydb_usage::{
  DAY_MS, FlushToken, HOUR_MS, SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY,
  SYS_USAGE_TENANT_DAILY, TiKvUsageStore, UsageCounter, UsageKey, UsageRow, UsageStore,
  UsageTarget, UsageTotal, active_bucket_key, decode_engine_key, decode_tenant_key,
  encode_total_value, encode_value, engine_daily_key, engine_hourly_key, table_range,
  tenant_daily_key,
};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

const TENANT: u64 = 5;
const NODE: u64 = 9;
const DB: u64 = 6;
const ROLE: u64 = 7;
const HOURLY_BUCKET_LI: [u64; 3] = [70, 71, 72];
const DAY_LI: [u64; 5] = [0, 1, 2, 3, 4];

/// Rows that survive one sweep, grouped by keyspace.
#[derive(Debug, PartialEq, Eq)]
struct Retention {
  hourly_li: Vec<u64>,
  engine_day_li: Vec<u64>,
  tenant_day_li: Vec<u64>,
}

fn client(cluster: &MockCluster, name: &str) -> MockTiKvClient {
  cluster.add_keyspace(name);
  let codec = cluster.codec(name).expect("keyspace codec");
  MockTiKvClient::new(cluster.clone(), codec)
}

fn store() -> TiKvUsageStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let sys = client(&cluster, "anydb_sys");
  let pg = client(&cluster, "anydb_pg");
  TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, pg)
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  let source = AbortSource::new();
  (TimeoutBudget::empty(), source.token())
}

fn usage_key() -> UsageKey {
  UsageKey::new(
    EngineKind::Pg,
    NODE,
    TenantId::new(TENANT),
    DatabaseId::new(DB),
    RoleId::new(ROLE),
  )
}

fn slice(window_start_ms: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    NODE,
    TenantId::new(TENANT),
    DatabaseId::new(DB),
    RoleId::new(ROLE),
  );
  slice.sql_cpu_us = 1;
  slice.window_start_ms = window_start_ms;
  slice
}

fn hourly_row(bucket: u64) -> UsageRow {
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_hourly_key(&usage_key(), bucket),
    value: KeyBuf::from_vec(
      encode_value(&slice(bucket.saturating_mul(HOUR_MS))).expect("hourly value"),
    ),
  }
}

fn engine_day_row(day: u64) -> UsageRow {
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_daily_key(&usage_key(), day),
    value: KeyBuf::from_vec(encode_value(&slice(day.saturating_mul(DAY_MS))).expect("daily value")),
  }
}

fn tenant_day_row(day: u64) -> UsageRow {
  let window_start_ms = day.saturating_mul(DAY_MS);
  let total = UsageTotal::from_counter(
    TENANT,
    NODE,
    window_start_ms,
    UsageCounter::from_slice(&slice(window_start_ms)),
  );
  UsageRow {
    target: UsageTarget::Sys,
    key: tenant_daily_key(TENANT, day, NODE),
    value: KeyBuf::from_vec(encode_total_value(&total)),
  }
}

/// Seeds one active tenant and sweeps `[0, end_bucket)` of hourly buckets.
fn sweep(end_bucket: u64) -> Retention {
  let runtime = MockRuntime::new().expect("runtime");
  runtime.block_on(async move {
    let store = store();
    let (budget, abort) = budget_and_abort();
    let mut row_li: Vec<UsageRow> = HOURLY_BUCKET_LI.into_iter().map(hourly_row).collect();
    row_li.extend(DAY_LI.into_iter().map(engine_day_row));
    row_li.extend(DAY_LI.into_iter().map(tenant_day_row));
    // The activity marker keeps the tenant inside the sweep window.
    row_li.push(UsageRow {
      target: UsageTarget::Sys,
      key: active_bucket_key(TENANT, end_bucket.saturating_sub(1)),
      value: KeyBuf::new(),
    });
    store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        token(),
        &row_li,
        budget,
        &abort,
      )
      .await
      .expect("seed engine rows");
    store
      .merge_target(UsageTarget::Sys, token(), &row_li, budget, &abort)
      .await
      .expect("seed sys rows");
    store
      .sweep_expired(
        [UsageTarget::Sys, UsageTarget::Engine(EngineKind::Pg)],
        0,
        end_bucket,
        budget,
        &abort,
      )
      .await
      .expect("sweep");

    let hourly_row_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
      )
      .await
      .expect("hourly rescan");
    let engine_daily_row_li = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_ENGINE_DAILY),
        budget,
        &abort,
      )
      .await
      .expect("engine daily rescan");
    let tenant_daily_row_li = store
      .scan_range(
        UsageTarget::Sys,
        &table_range(SYS_USAGE_TENANT_DAILY),
        budget,
        &abort,
      )
      .await
      .expect("tenant daily rescan");
    Retention {
      hourly_li: hourly_row_li
        .iter()
        .filter_map(|row| match decode_engine_key(&row.key) {
          Some((SYS_USAGE_ENGINE_HOURLY, _, bucket)) => Some(bucket),
          _ => None,
        })
        .collect(),
      engine_day_li: engine_daily_row_li
        .iter()
        .filter_map(|row| match decode_engine_key(&row.key) {
          Some((SYS_USAGE_ENGINE_DAILY, _, day)) => Some(day),
          _ => None,
        })
        .collect(),
      tenant_day_li: tenant_daily_row_li
        .iter()
        .filter_map(|row| match decode_tenant_key(&row.key) {
          Some(part) if part.table_id == SYS_USAGE_TENANT_DAILY => Some(part.bucket),
          _ => None,
        })
        .collect(),
    }
  })
}

fn token() -> FlushToken {
  FlushToken {
    node_id: NODE,
    boot_epoch: 3,
    seq: 1,
  }
}

#[test]
fn sweep_below_one_day_keeps_every_daily_bill() {
  // One hour is not a complete day, so the daily sweep must delete nothing.
  assert_eq!(
    sweep(1),
    Retention {
      hourly_li: HOURLY_BUCKET_LI.to_vec(),
      engine_day_li: DAY_LI.to_vec(),
      tenant_day_li: DAY_LI.to_vec(),
    }
  );
}

#[test]
fn sweep_truncates_the_hour_bound_to_the_last_complete_day() {
  // Seventy-two hours are three complete days: days 0..3 expire, days 3 and 4
  // stay. Reusing 72 as a day index would also erase the current and future
  // bills.
  assert_eq!(
    sweep(72),
    Retention {
      hourly_li: vec![72],
      engine_day_li: vec![3, 4],
      tenant_day_li: vec![3, 4],
    }
  );
}

#[test]
fn sweep_does_not_round_a_partial_day_up() {
  // Seventy-one hours are two complete days and twenty-three hours, so only
  // days 0 and 1 expire while hours 70 and below do.
  assert_eq!(
    sweep(71),
    Retention {
      hourly_li: vec![71, 72],
      engine_day_li: vec![2, 3, 4],
      tenant_day_li: vec![2, 3, 4],
    }
  );
}
