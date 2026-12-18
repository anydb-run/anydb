//! Hourly, daily and cross-engine org rollups stay isolated per key.

use anydb_base::{DatabaseId, EngineKind, OrgId, OwnedDatum, RoleId, UsageSlice};
use anydb_usage::{
  DAY_MS, Error, HOUR_MS, SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_ORG_DAILY,
  SYS_USAGE_ORG_HOURLY, UsageCounter, UsageFilter, UsageKey, UsageRollup, UsageRollupCfg,
  UsageTarget, decode_total_value, decode_value,
};

fn slice(
  engine: EngineKind,
  org_id: u64,
  db_id: u64,
  role_id: u64,
  cpu_us: u64,
  window_start_ms: u64,
) -> UsageSlice {
  let mut slice = UsageSlice::new(
    engine,
    3,
    OrgId::new(org_id),
    DatabaseId::new(db_id),
    RoleId::new(role_id),
  );
  slice.sql_cpu_us = cpu_us;
  slice.read_op_cnt = cpu_us / 10;
  slice.window_start_ms = window_start_ms;
  slice
}

#[test]
fn hourly_daily_and_org_total_merge_independently() {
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
    OrgId::new(1),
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
    OrgId::new(1),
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

  // The org total is cross-engine, cross-database and cross-role.
  let org = rollup.org_total(1).expect("org total");
  assert_eq!(org.sql_cpu_us, 870);
  assert_eq!(org.read_op_cnt, 87);
  assert_eq!(
    rollup.org_total(2).expect("second org total").sql_cpu_us,
    900
  );
  assert_eq!(rollup.org_total(3), None);
}

#[test]
fn window_split_hourly_and_daily_bucket() {
  let mut rollup = UsageRollup::new();
  let hour = 5 * HOUR_MS;
  let day = 30 * DAY_MS;
  rollup.ingest(slice(EngineKind::Valkey, 4, 1, 9, 10, hour + 10));
  rollup.ingest(slice(EngineKind::Valkey, 4, 1, 9, 20, hour + HOUR_MS));
  rollup.ingest(slice(EngineKind::Valkey, 4, 1, 9, 30, day + 1));

  let key = UsageKey::new(
    EngineKind::Valkey,
    3,
    OrgId::new(4),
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
fn row_route_engine_bucket_to_engine_keyspace_and_total_to_sys() {
  let mut rollup = UsageRollup::new();
  rollup.ingest(slice(EngineKind::Pg, 1, 10, 1, 100, 1_000));
  rollup.ingest(slice(EngineKind::Oracle, 1, 10, 1, 200, 2_000));
  let row_li = rollup.row_li();
  // Two engine buckets per engine, one org row per resolution and one
  // activity directory marker.
  assert_eq!(row_li.len(), 7);

  let mut engine_pg_cnt = 0;
  let mut engine_oracle_cnt = 0;
  let mut sys_cnt = 0;
  for row in &row_li {
    if active_row(row) {
      assert_eq!(row.value.len(), 0, "the activity marker carries no value");
      continue;
    }
    match row.target {
      UsageTarget::Engine(EngineKind::Pg) => {
        engine_pg_cnt += 1;
        assert!(
          row.key.starts_with(&table_prefix(SYS_USAGE_ENGINE_HOURLY))
            || row.key.starts_with(&table_prefix(SYS_USAGE_ENGINE_DAILY))
        );
        let decoded = decode_value(&row.value).expect("engine row value");
        assert_eq!(decoded.org_id, 1);
        assert_eq!(decoded.db_id, 10);
      }
      UsageTarget::Engine(EngineKind::Oracle) => {
        engine_oracle_cnt += 1;
      }
      UsageTarget::Engine(_) => panic!("unexpected engine row"),
      UsageTarget::Sys => {
        sys_cnt += 1;
        assert!(
          row.key.starts_with(&table_prefix(SYS_USAGE_ORG_HOURLY))
            || row.key.starts_with(&table_prefix(SYS_USAGE_ORG_DAILY))
        );
        let decoded = decode_total_value(&row.value).expect("org row value");
        assert_eq!(decoded.org_id, 1);
        assert_eq!(decoded.node_id, 3);
        let part = anydb_usage::decode_org_key(&row.key).expect("org key");
        assert_eq!((part.org_id, part.node_id), (1, 3));
        assert!(matches!(
          part.table_id,
          SYS_USAGE_ORG_HOURLY | SYS_USAGE_ORG_DAILY
        ));
      }
    }
  }
  assert_eq!(engine_pg_cnt, 2);
  assert_eq!(engine_oracle_cnt, 2);
  assert_eq!(sys_cnt, 2);

  let drained = rollup.drain_row_li();
  assert_eq!(drained.len(), row_li.len());
  assert!(rollup.is_empty());
  assert!(rollup.drain_row_li().is_empty());
}

#[test]
fn per_target_row_is_isolated_and_committed_separately() {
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
fn zero_system_and_invalid_slice_are_ignored() {
  let mut rollup = UsageRollup::new();
  assert!(!rollup.ingest(UsageSlice::default()));
  assert!(!rollup.ingest(slice(EngineKind::Pg, 0, 1, 1, 10, 1_000)));
  assert!(rollup.is_empty());
  // The system-org slice still reaches the non-billable observation.
  assert!(
    rollup
      .internal_for(EngineKind::Pg, 3)
      .expect("internal counter")
      .sql_cpu_us
      == 10
  );
}

#[test]
fn org_scope_separates_system_and_user_orgs() {
  let mut rollup = UsageRollup::new();
  assert!(!rollup.ingest(slice(EngineKind::Pg, 0, 1, 1, 10, 0)));
  assert!(!rollup.ingest(slice(EngineKind::Pg, 5, 1, 1, 20, 0).with_internal(true)));
  assert_eq!(
    rollup
      .internal_for(EngineKind::Pg, 3)
      .expect("internal counter")
      .sql_cpu_us,
    30
  );
  assert!(rollup.ingest(slice(EngineKind::Pg, 5, 1, 1, 40, 0)));
  let key = UsageKey::new(
    EngineKind::Pg,
    3,
    OrgId::new(5),
    DatabaseId::new(1),
    RoleId::new(1),
  );
  assert!(rollup.hourly_for(key, 0).is_some());
}

#[test]
fn datum_array_matches_dictionary_column_order() {
  let mut value = slice(EngineKind::Pg, 1, 2, 3, 11, 0);
  value.tikv_cpu_us = 22;
  value.read_op_cnt = 33;
  value.write_op_cnt = 44;
  value.processed_byte_cnt = 55;
  value.write_byte_cnt = 66;
  value.net_byte_cnt = 77;
  assert_eq!(
    UsageCounter::from_slice(&value).as_datum_array(),
    [
      OwnedDatum::Uint8(11),
      OwnedDatum::Uint8(22),
      OwnedDatum::Uint8(33),
      OwnedDatum::Uint8(44),
      OwnedDatum::Uint8(55),
      OwnedDatum::Uint8(66),
      OwnedDatum::Uint8(77),
    ]
  );
}

#[test]
fn prune_drop_old_pending_bucket() {
  let mut rollup = UsageRollup::new();
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 10, 0));
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 20, 2 * HOUR_MS));
  rollup.prune_before(2, 0);
  assert_eq!(rollup.hourly_cnt(), 1);
}

#[test]
fn prune_drops_stale_active_pending_from_snapshot_and_water_level() {
  let cfg = UsageRollupCfg {
    realtime_cap: 64,
    recent_cap: 64,
    internal_cap: 64,
    max_pending_bucket: 4,
  };
  let mut rollup = UsageRollup::with_cfg(cfg).expect("rollup cfg");
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 10, 0));
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 20, HOUR_MS));
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 30, 2 * HOUR_MS));
  assert_eq!(rollup.active_cnt(), 3);
  assert!(rollup.pending_high_water());

  // The boundary hour is retained and only older activity markers disappear.
  rollup.prune_before(0, 0);
  assert_eq!(rollup.active_cnt(), 3);
  rollup.prune_before(1, 0);
  assert_eq!(rollup.active_cnt(), 2);
  assert_eq!(active_key_li(&rollup), vec![(1, 1), (1, 2)]);
  assert!(rollup.pending_high_water());

  // Pruning the boundary hour leaves one live marker, so neither the snapshot
  // nor the high-water check counts the expired entries anymore.
  rollup.prune_before(2, 0);
  assert_eq!(rollup.active_cnt(), 1);
  assert_eq!(active_key_li(&rollup), vec![(1, 2)]);
  assert!(!rollup.pending_high_water());
}

#[test]
fn pending_cap_refuses_new_bucket_and_keeps_observation() -> anydb_usage::Result<()> {
  let cfg = UsageRollupCfg {
    realtime_cap: 2,
    recent_cap: 2,
    internal_cap: 1,
    max_pending_bucket: 1,
  };
  let mut rollup = UsageRollup::with_cfg(cfg)?;
  assert!(rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 10, 1_000)));
  assert!(rollup.ingest(slice(EngineKind::Pg, 1, 2, 1, 20, 1_000)));
  assert_eq!(rollup.hourly_cnt(), 1);
  assert!(rollup.dropped_pending_cnt() >= 2);
  // The rolling window still records both keys even when pending refuses one.
  let json = rollup.render_json(&UsageFilter::default());
  assert!(json.contains("\"sql_cpu_us\":10"), "{json}");
  Ok(())
}

#[test]
fn saturated_active_pending_still_announces_a_later_org() -> anydb_usage::Result<()> {
  let cfg = UsageRollupCfg {
    realtime_cap: 64,
    recent_cap: 64,
    internal_cap: 64,
    max_pending_bucket: 2,
  };
  let mut rollup = UsageRollup::with_cfg(cfg)?;
  // The org maps admit four times the detail budget, so eight orgs fill
  // the pending activity set.
  for org_id in 1..=8 {
    assert!(rollup.ingest(slice(EngineKind::Pg, org_id, 1, 1, 1, 0)));
  }
  assert_eq!(rollup.active_cnt(), 8);
  assert!(rollup.ingest(slice(EngineKind::Pg, 9, 1, 1, 1, 0)));
  assert_eq!(
    rollup.active_cnt(),
    8,
    "a full pending set refuses the new activity marker"
  );
  rollup.commit_target(UsageTarget::Sys);
  // A flushed marker set must not remember the refused marker as announced,
  // otherwise no later slice could ever queue that org again.
  assert!(rollup.ingest(slice(EngineKind::Pg, 9, 1, 1, 1, 0)));
  assert_eq!(rollup.active_cnt(), 1);
  assert!(
    rollup
      .row_li_for(UsageTarget::Sys)
      .iter()
      .any(|row| { anydb_usage::decode_active_key(&row.key) == Some((9, 0)) })
  );
  Ok(())
}

#[test]
fn with_cfg_rejects_zero_capacity() {
  for cfg in [
    UsageRollupCfg {
      realtime_cap: 0,
      ..UsageRollupCfg::default()
    },
    UsageRollupCfg {
      recent_cap: 0,
      ..UsageRollupCfg::default()
    },
    UsageRollupCfg {
      internal_cap: 0,
      ..UsageRollupCfg::default()
    },
    UsageRollupCfg {
      max_pending_bucket: 0,
      ..UsageRollupCfg::default()
    },
  ] {
    assert!(matches!(
      UsageRollup::with_cfg(cfg),
      Err(Error::Capacity { cap: 0 })
    ));
  }
}

fn table_prefix(table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(11);
  out.push(b't');
  out.extend_from_slice(&anydb_tuple::encode_i64(table_id));
  out.extend_from_slice(b"_r");
  out
}

#[test]
fn org_total_tracks_prune_and_commit() {
  let mut rollup = UsageRollup::new();
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 10, 0));
  rollup.ingest(slice(EngineKind::Pg, 1, 1, 1, 20, 2 * HOUR_MS));
  assert_eq!(rollup.org_total(1).expect("total").sql_cpu_us, 30);

  rollup.prune_before(2, 0);
  assert_eq!(rollup.org_total(1).expect("pruned total").sql_cpu_us, 20);

  rollup.commit_target(UsageTarget::Sys);
  assert_eq!(rollup.org_total(1), None);

  rollup.ingest(slice(EngineKind::Oracle, 2, 1, 1, 40, 3 * HOUR_MS));
  assert_eq!(rollup.org_total(2).expect("second org").sql_cpu_us, 40);
  rollup.clear();
  assert_eq!(rollup.org_total(2), None);
}

#[test]
fn row_route_groups_every_engine_in_one_pass() {
  let mut rollup = UsageRollup::new();
  for (idx, engine) in EngineKind::ALL.into_iter().enumerate() {
    let cpu_us = u64::try_from(idx).expect("index") + 1;
    rollup.ingest(slice(engine, 9, 1, 1, cpu_us, 1_000));
  }
  let row_li = rollup.row_li();
  // Two bucket resolutions per engine, two org rows and one activity marker.
  assert_eq!(row_li.len(), EngineKind::ALL.len() * 2 + 3);
  let engine_row_cnt = row_li
    .iter()
    .filter(|row| matches!(row.target, UsageTarget::Engine(_)))
    .count();
  assert_eq!(engine_row_cnt, EngineKind::ALL.len() * 2);
  assert_eq!(rollup.pending_target_li().len(), EngineKind::ALL.len() + 1);
}

/// Whether one row is an activity directory marker instead of a bill.
fn active_row(row: &anydb_usage::UsageRow) -> bool {
  anydb_usage::decode_active_key(&row.key).is_some()
}

/// Sorted `(org, bucket)` activity markers of the current snapshot.
fn active_key_li(rollup: &UsageRollup) -> Vec<(u64, u64)> {
  let mut out: Vec<(u64, u64)> = rollup
    .row_li_for(UsageTarget::Sys)
    .iter()
    .filter_map(|row| anydb_usage::decode_active_key(&row.key))
    .collect();
  out.sort_unstable();
  out
}
