//! A full activity queue refuses a marker without remembering it as announced,
//! so a later row retries it and the persisted marker lets sweeps reclaim the
//! org ledger.

#[path = "support/clock_client.rs"]
mod clock_client;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice};
use anydb_kv_mock::MockCluster;
use anydb_usage::{
  ACTIVE_SHARD_CNT, FlushToken, HOUR_MS, Result, SYS_USAGE_CPU_HOURLY, TiKvUsageStore,
  UsageRollup, UsageRollupCfg, UsageStore, UsageTarget, active_shard_range, channel_pair,
  decode_active_key, table_range,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

const DB: u64 = 6;

fn client(cluster: &MockCluster, name: &str) -> ClockClient {
  if cluster.codec(name).is_err() {
    cluster.add_keyspace(name);
  }
  let codec = cluster.codec(name).expect("keyspace codec");
  ClockClient::new(cluster.clone(), codec)
}

fn store(cluster: &MockCluster) -> TiKvUsageStore<ClockClient> {
  TiKvUsageStore::new(client(cluster, "anydb_sys"))
    .with_engine(EngineKind::Pg, client(cluster, "anydb_pg"))
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

fn slice(org_id: u64, hour: u64, cpu_us: u64) -> UsageSlice {
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    1,
    OrgId::new(org_id),
    DatabaseId::new(DB),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = hour.saturating_mul(HOUR_MS);
  slice
}

fn cpu_slice(org_id: u64, hour: u64, cpu_ns: u64) -> UsageSlice {
  let mut slice = slice(org_id, hour, 0);
  slice.cpu_ns = cpu_ns;
  slice
}

fn token(seq: u64) -> FlushToken {
  FlushToken {
    node_id: 9,
    boot_epoch: 3,
    seq,
  }
}

fn ledger_hour(key: &[u8], table: i64) -> u64 {
  let offset = if table == SYS_USAGE_CPU_HOURLY {
    key.len() - 16
  } else {
    key.len() - 8
  };
  u64::from_be_bytes(
    key[offset..offset + 8]
      .try_into()
      .expect("eight hour bytes"),
  )
}

async fn ledger_hour_li(store: &TiKvUsageStore<ClockClient>, table: i64) -> Result<Vec<u64>> {
  let (budget, abort) = budget_and_abort();
  let mut hour_li: Vec<u64> = store
    .scan_range(
      UsageTarget::Engine(EngineKind::Pg),
      &table_range(table),
      budget,
      &abort,
    )
    .await?
    .iter()
    .map(|row| ledger_hour(&row.key, table))
    .collect();
  hour_li.sort_unstable();
  Ok(hour_li)
}

#[test]
fn r11a10_refused_marker_is_retried_and_sweep_reclaims_ledger() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = store(&cluster);
    let (budget, abort) = budget_and_abort();
    clock_hour(0);

    // Register a writer and advance the confirmed watermark to hour one so a
    // sweep of `[0, 1)` is allowed to delete hour-zero ledger rows.
    let (_tx, rx) = channel_pair(16);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    clock_hour(1);
    collector.ingest(cpu_slice(9, 0, 10));
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    // The collector wrote org nine's production CPU ledger row and an initial
    // activity marker; remove the marker so the retry below is its only source.
    assert_eq!(
      ledger_hour_li(&store, SYS_USAGE_CPU_HOURLY).await?,
      vec![0]
    );
    for shard in 0..ACTIVE_SHARD_CNT as u8 {
      let range = active_shard_range(shard, 0, 1);
      store
        .delete_range(UsageTarget::Sys, &range, budget, &abort)
        .await?;
    }
    assert!(store.active_org_li(0, 1, budget, &abort).await?.is_empty());

    // A small detail budget makes the activity pending set hold eight org
    // hours, so org nine is refused while the queue is full.
    let mut rollup = UsageRollup::with_cfg(UsageRollupCfg {
      realtime_cap: 64,
      recent_cap: 64,
      internal_cap: 64,
      max_pending_bucket: 2,
    })?;
    for org_id in 1..=8 {
      assert!(rollup.ingest(slice(org_id, 0, 1)));
    }
    assert_eq!(rollup.active_cnt(), 8);
    assert!(rollup.ingest(slice(9, 0, 1)));
    assert_eq!(rollup.active_cnt(), 8, "the full queue refuses org nine");

    // The first flush commits the eight accepted markers without ever seeing
    // org nine's marker. A refused marker must not block a later retry.
    rollup.commit_target(UsageTarget::Sys);
    assert!(
      !rollup
        .row_li_for(UsageTarget::Sys)
        .iter()
        .any(|row| decode_active_key(&row.key) == Some((9, 0)))
    );
    assert!(rollup.ingest(slice(9, 0, 1)));
    assert_eq!(rollup.active_cnt(), 1);
    let sys_row_li = rollup.row_li_for(UsageTarget::Sys);
    assert!(
      sys_row_li
        .iter()
        .any(|row| decode_active_key(&row.key) == Some((9, 0))),
      "the retried org-hour must emit an activity marker"
    );
    store
      .merge_target(UsageTarget::Sys, token(1), &sys_row_li, budget, &abort)
      .await?;
    assert!(
      store
        .active_org_li(0, 1, budget, &abort)
        .await?
        .contains(&(9, 0))
    );

    // With the marker persisted, the sweep finds org nine and removes both
    // its expired hour-zero ledger row and the marker itself.
    store
      .sweep_expired(
        [UsageTarget::Sys, UsageTarget::Engine(EngineKind::Pg)],
        0,
        1,
        budget,
        &abort,
      )
      .await?;
    assert!(ledger_hour_li(&store, SYS_USAGE_CPU_HOURLY).await?.is_empty());
    assert!(store.active_org_li(0, 1, budget, &abort).await?.is_empty());
    Ok(())
  })
}
