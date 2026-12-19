//! r11a8: storage gap evidence clears only through audited recovery with
//! supplemented data, while unsupported rejected gaps remain explicit.

#[path = "support/clock_client.rs"]
mod clock_client;

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, UserId};
use anydb_kv_mock::MockCluster;
use anydb_tuple::{KeyBuf, PREFIX_LEN, push_record_prefix};
use anydb_usage::{
  Error, GapEvidence, GapRecovery, HOUR_MS, OperatorId, Progress, Result, SYS_USAGE_STORAGE_GAP,
  SYS_USAGE_STORAGE_HOURLY, StorageGap, StorageGapKind, StorageState, StorageUsage,
  TiKvUsageStore, UsageOwner, UsageRow, UsageStore, UsageTarget, channel_pair, table_range,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

fn client(cluster: &MockCluster, name: &str) -> ClockClient {
  if cluster.codec(name).is_err() {
    cluster.add_keyspace(name);
  }
  let codec = cluster.codec(name).expect("keyspace codec");
  ClockClient::new(cluster.clone(), codec)
}

fn tikv_store(cluster: &MockCluster) -> TiKvUsageStore<ClockClient> {
  TiKvUsageStore::new(client(cluster, "anydb_sys"))
    .with_engine(EngineKind::Pg, client(cluster, "anydb_pg"))
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

fn holder() -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(5),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(6),
    user_id: Some(UserId::new(1)),
  }
}

fn storage_row(owner: UsageOwner, hour: u64, net: i128) -> UsageRow {
  let mut key = KeyBuf::with_capacity(PREFIX_LEN + 4 * 8 + 1);
  push_record_prefix(&mut key, SYS_USAGE_STORAGE_HOURLY);
  key.extend_from_slice(&owner.org_id.get().to_be_bytes());
  key.push(owner.engine as u8);
  key.extend_from_slice(&owner.db_id.get().to_be_bytes());
  key.extend_from_slice(&owner.user_id.map_or(0, UserId::get).to_be_bytes());
  key.extend_from_slice(&hour.to_be_bytes());
  let weighted = net * i128::from(HOUR_MS);
  let mut value = [0_u8; 32];
  value[..16].copy_from_slice(&net.to_be_bytes());
  value[16..].copy_from_slice(&weighted.to_be_bytes());
  UsageRow {
    target: UsageTarget::Engine(owner.engine),
    key,
    value: KeyBuf::from_slice(&value),
  }
}

/// Creates a rejected gap at hour five and stops the source at `Progress::Gap(5)`.
async fn rejected_gap(store: &TiKvUsageStore<ClockClient>, owner: UsageOwner) -> Result<Vec<UsageRow>> {
  let (budget, abort) = budget_and_abort();
  clock_hour(5);
  let (_tx, rx) = channel_pair(8);
  let mut collector = rx.into_metered(
    store
      .register_writer(EngineKind::Pg, 1, budget, &abort)
      .await?,
  );
  collector
    .storage
    .record_gap(owner, 5, StorageGapKind::Rejected)?;
  clock_hour(6);
  collector.finish_input(|_| {});
  collector
    .flush_metered(store, budget, &abort, |_| {})
    .await?;
  store
    .scan_range(
      UsageTarget::Engine(EngineKind::Pg),
      &table_range(SYS_USAGE_STORAGE_GAP),
      budget,
      &abort,
    )
    .await
}

fn recovery(source: &anydb_usage::SourceProgress, end_hour: u64, row_li: Vec<UsageRow>) -> Result<GapRecovery> {
  Ok(GapRecovery {
    operator: OperatorId::new(77)?,
    evidence: GapEvidence {
      engine: EngineKind::Pg,
      node_id: source.node_id,
      boot_epoch: source.boot_epoch,
      seq: source.seq,
      end_hour,
      row_li,
    },
  })
}

#[test]
fn unsupplemented_rejected_gap_cannot_be_cleared_after_confirmed_progress() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = holder();
    let gap_rows = rejected_gap(&store, owner).await?;
    assert_eq!(gap_rows.len(), 1);
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = source_li.first().ok_or(Error::InvalidUsage)?;
    assert_eq!(source.progress, Progress::Gap(5));

    // Recovery with only the gap row confirms progress but cannot supplement
    // the missing hour, so the rejected gap stays explicit at confirmed 100.
    clock_hour(101);
    let confirmed = store
      .recover_gap(&recovery(source, 100, gap_rows.clone())?, budget, &abort)
      .await?;
    assert_eq!(confirmed.after, Progress::Closed(100));
    assert_eq!(confirmed.audit.operator, 77);
    let report = store.storage_report(owner, 0, 100, budget, &abort).await?;
    assert_eq!(report.confirmed_until_hour, 100);
    assert_eq!(report.state(100), StorageState::Missing);
    assert_eq!(
      report.gap_li,
      vec![StorageGap {
        begin_hour: 5,
        end_hour: 6,
        kind: StorageGapKind::Rejected,
      }]
    );
    assert_eq!(report.usage, StorageUsage::default());

    // A later attempt to supply data cannot rewrite the confirmed audit.
    let mut supplemented = gap_rows;
    supplemented.push(storage_row(owner, 5, 2_048));
    assert!(matches!(
      store
        .recover_gap(&recovery(source, 100, supplemented)?, budget, &abort)
        .await,
      Err(Error::InvalidUsage)
    ));
    let still = store.storage_report(owner, 0, 100, budget, &abort).await?;
    assert_eq!(still.state(100), StorageState::Missing);
    assert_eq!(
      store
        .storage_gap_li(owner, 0, 100, budget, &abort)
        .await?
        .len(),
      1
    );
    Ok(())
  })
}

#[test]
fn supplemented_gap_clears_with_recovery_audit_and_ledger_data() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = holder();
    let mut row_li = rejected_gap(&store, owner).await?;
    assert_eq!(row_li.len(), 1);
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = source_li.first().ok_or(Error::InvalidUsage)?.clone();
    assert_eq!(source.progress, Progress::Gap(5));

    clock_hour(101);
    row_li.push(storage_row(owner, 5, 2_048));
    let report = store
      .recover_gap(&recovery(&source, 100, row_li)?, budget, &abort)
      .await?;
    assert_eq!(report.before, Progress::Gap(5));
    assert_eq!(report.after, Progress::Closed(100));
    assert_eq!(report.audit.operator, 77);
    assert!(report.audit.evidence_hash.iter().any(|byte| *byte != 0));

    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let after = source_li.first().ok_or(Error::InvalidUsage)?;
    assert_eq!(after.recovery.as_ref(), Some(&report.audit));
    assert_eq!(
      store
        .scan_range(
          UsageTarget::Engine(EngineKind::Pg),
          &table_range(SYS_USAGE_STORAGE_GAP),
          budget,
          &abort,
        )
        .await?
        .len(),
      0
    );
    assert!(
      store
        .storage_gap_li(owner, 0, 100, budget, &abort)
        .await?
        .is_empty()
    );
    let confirmed = store.storage_report(owner, 0, 100, budget, &abort).await?;
    assert_eq!(confirmed.state(100), StorageState::Confirmed);
    assert!(confirmed.gap_li.is_empty());
    assert_eq!(
      confirmed.usage,
      StorageUsage {
        closing_byte: 2_048,
        byte_ms: u128::from(2_048_u64) * u128::from(95 * HOUR_MS),
      }
    );
    Ok(())
  })
}
