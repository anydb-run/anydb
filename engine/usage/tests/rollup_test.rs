//! Hourly, daily and cross-engine tenant rollups stay isolated per key.

use anydb_base::{DatabaseId, EngineKind, RoleId, TenantId, UsageSlice};
use anydb_usage::{
  DAY_MS, HOUR_MS, SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_TENANT_DAILY,
  SYS_USAGE_TENANT_HOURLY, UsageKey, UsageRollup, UsageTarget, decode_total_value, decode_value,
};

fn slice(
  engine: EngineKind,
  tenant_id: u64,
  db_id: u64,
  role_id: u64,
  cpu_us: u64,
  window_start_ms: u64,
) -> UsageSlice {
  let mut slice = UsageSlice::new(
    engine,
    3,
    TenantId::new(tenant_id),
    DatabaseId::new(db_id),
    RoleId::new(role_id),
  );
  slice.sql_cpu_us = cpu_us;
  slice.read_op_cnt = cpu_us / 10;
  slice.window_start_ms = window_start_ms;
  slice
}

#[test]
fn hourly_daily_and_tenant_totals_merge_independently() {
  let mut rollup = UsageRollup::new();
  assert!(rollup.ingest(slice(EngineKind::Pg, 1, 10, 1, 100, 1_000)));
  assert!(rollup.ingest(slice(EngineKind::Pg, 1, 10, 1, 250, 2_000)));
  assert!(rollup.ingest(slice(EngineKind::MariaDb, 1, 10, 1, 400, 3_000)));
  assert!(rollup.ingest(slice(EngineKind::Pg, 1, 10, 2, 50, 4_000)));
  assert!(rollup.ingest(slice(EngineKind::Pg, 1, 20, 1, 70, 5_000)));
  assert!(rollup.ingest(slice(EngineKind::Pg, 2, 10, 1, 900, 6_000)));

  let pg_key = UsageKey::new(
    EngineKind::Pg,
    3,
    TenantId::new(1),
    DatabaseId::new(10),
    RoleId::new(1),
  );
  let hourly = rollup.hourly_for(pg_key, 0).expect("first hour bucket");
  assert_eq!(hourly.sql_cpu_us, 350);
  assert_eq!(hourly.read_op_cnt, 35);
  assert_eq!(rollup.hourly_for(pg_key, 1), None);

  let maria_key = UsageKey::new(
    EngineKind::MariaDb,
    3,
    TenantId::new(1),
    DatabaseId::new(10),
    RoleId::new(1),
  );
  assert_eq!(
    rollup
      .hourly_for(maria_key, 0)
      .expect("maria bucket")
      .sql_cpu_us,
    400
  );

  let daily = rollup.daily_for(pg_key, 0).expect("first day bucket");
  assert_eq!(daily.sql_cpu_us, 350);

  // The tenant total is cross-engine and covers every role of one database.
  let tenant = rollup.tenant_total(1, 10).expect("tenant total");
  assert_eq!(tenant.sql_cpu_us, 800);
  assert_eq!(tenant.read_op_cnt, 80);
  assert_eq!(
    rollup
      .tenant_total(2, 10)
      .expect("second tenant total")
      .sql_cpu_us,
    900
  );
  // Another database keeps its own total.
  assert_eq!(
    rollup
      .tenant_total(1, 20)
      .expect("second database total")
      .sql_cpu_us,
    70
  );
}

#[test]
fn windows_split_hourly_and_daily_buckets() {
  let mut rollup = UsageRollup::new();
  let hour = 5 * HOUR_MS;
  let day = 30 * DAY_MS;
  rollup.ingest(slice(EngineKind::Valkey, 4, 1, 9, 10, hour + 10));
  rollup.ingest(slice(EngineKind::Valkey, 4, 1, 9, 20, hour + HOUR_MS));
  rollup.ingest(slice(EngineKind::Valkey, 4, 1, 9, 30, day + 1));

  let key = UsageKey::new(
    EngineKind::Valkey,
    3,
    TenantId::new(4),
    DatabaseId::new(1),
    RoleId::new(9),
  );
  assert_eq!(
    rollup
      .hourly_for(key, hour / HOUR_MS)
      .expect("hour bucket")
      .sql_cpu_us,
    10
  );
  assert_eq!(
    rollup
      .hourly_for(key, hour / HOUR_MS + 1)
      .expect("next hour")
      .sql_cpu_us,
    20
  );
  assert_eq!(
    rollup
      .daily_for(key, day / DAY_MS)
      .expect("day bucket")
      .sql_cpu_us,
    30
  );
  assert_eq!(rollup.daily_cnt(), 2);
  assert_eq!(rollup.hourly_cnt(), 3);
}

#[test]
fn rows_route_engine_buckets_to_engine_keyspaces_and_totals_to_sys() {
  let mut rollup = UsageRollup::new();
  rollup.ingest(slice(EngineKind::Pg, 1, 10, 1, 100, 1_000));
  rollup.ingest(slice(EngineKind::Oracle, 1, 10, 1, 200, 2_000));
  let row_li = rollup.row_li();
  // Two engine buckets per engine plus one tenant row per engine and bucket.
  assert_eq!(row_li.len(), 8);

  let mut engine_pg_cnt = 0;
  let mut engine_oracle_cnt = 0;
  let mut sys_cnt = 0;
  for row in &row_li {
    match row.target {
      UsageTarget::Engine(EngineKind::Pg) => {
        engine_pg_cnt += 1;
        assert!(
          row.key.starts_with(&table_prefix(SYS_USAGE_ENGINE_HOURLY))
            || row.key.starts_with(&table_prefix(SYS_USAGE_ENGINE_DAILY))
        );
        let decoded = decode_value(&row.value).expect("engine row value");
        assert_eq!(decoded.tenant_id, 1);
        assert_eq!(decoded.db_id, 10);
      }
      UsageTarget::Engine(EngineKind::Oracle) => {
        engine_oracle_cnt += 1;
      }
      UsageTarget::Engine(_) => panic!("unexpected engine row"),
      UsageTarget::Sys => {
        sys_cnt += 1;
        assert!(
          row.key.starts_with(&table_prefix(SYS_USAGE_TENANT_HOURLY))
            || row.key.starts_with(&table_prefix(SYS_USAGE_TENANT_DAILY))
        );
        let decoded = decode_total_value(&row.value).expect("tenant row value");
        assert_eq!(decoded.tenant_id, 1);
        assert_eq!(decoded.node_id, 3);
        let (_, tenant_id, _, engine, db_id, role_id, node_id) =
          anydb_usage::decode_tenant_key(&row.key).expect("tenant key");
        assert_eq!((tenant_id, db_id, role_id, node_id), (1, 10, 1, 3));
        assert!(matches!(engine, EngineKind::Pg | EngineKind::Oracle));
      }
    }
  }
  assert_eq!(engine_pg_cnt, 2);
  assert_eq!(engine_oracle_cnt, 2);
  assert_eq!(sys_cnt, 4);

  let drained = rollup.drain_row_li();
  assert_eq!(drained.len(), row_li.len());
  assert!(rollup.is_empty());
  assert!(rollup.drain_row_li().is_empty());
}

#[test]
fn per_target_rows_are_isolated_and_committed_separately() {
  let mut rollup = UsageRollup::new();
  rollup.ingest(slice(EngineKind::Pg, 1, 10, 1, 100, 1_000));
  rollup.ingest(slice(EngineKind::Valkey, 1, 10, 1, 200, 2_000));

  let target_li = rollup.pending_target_li();
  assert_eq!(target_li.len(), 3);
  for target in target_li {
    let row_li = rollup.row_li_for(target);
    assert!(!row_li.is_empty());
    assert!(row_li.iter().all(|row| row.target == target));
    rollup.commit_target(target);
  }
  assert!(rollup.is_empty());
}

#[test]
fn zero_system_and_invalid_slices_are_ignored() {
  let mut rollup = UsageRollup::new();
  assert!(!rollup.ingest(UsageSlice::default()));
  assert!(!rollup.ingest(slice(EngineKind::Pg, 0, 1, 1, 10, 1_000)));
  assert!(rollup.is_empty());
}

#[test]
fn prune_drops_old_pending_buckets() {
  let mut rollup = UsageRollup::new();
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 10, 0));
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 20, 2 * HOUR_MS));
  rollup.prune_before(2, 0);
  assert_eq!(rollup.hourly_cnt(), 1);
}

fn table_prefix(table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(11);
  out.push(b't');
  out.extend_from_slice(&anydb_tuple::encode_i64(table_id));
  out.extend_from_slice(b"_r");
  out
}
