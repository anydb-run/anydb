//! Durable storage gap evidence, trusted opening progress and repair replay.

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, UserId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_usage::{
  Error, HOUR_MS, OperatorId, Progress, Result, SYS_USAGE_STORAGE_GAP, StorageGap, StorageGapKind,
  StorageObject, StoragePeriod, StorageState, StorageTransition, StorageUsage, TiKvUsageStore,
  UsageOwner, UsageStore, UsageTarget, channel_pair, table_range,
};
use hio::{MockRuntime, time::try_set_wall_clock_us};
use hio_sync::{AbortSource, AbortToken};

const GIB: u64 = 1_000_000_000;

fn client(cluster: &MockCluster, name: &str) -> MockTiKvClient {
  if cluster.codec(name).is_err() {
    cluster.add_keyspace(name);
  }
  let codec = cluster.codec(name).expect("keyspace codec");
  MockTiKvClient::new(cluster.clone(), codec)
}

fn tikv_store(cluster: &MockCluster) -> TiKvUsageStore<MockTiKvClient> {
  TiKvUsageStore::new(client(cluster, "anydb_sys"))
    .with_engine(EngineKind::Pg, client(cluster, "anydb_pg"))
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  let source = AbortSource::new();
  (TimeoutBudget::empty(), source.token())
}

fn holder(id: u64) -> UsageOwner {
  UsageOwner {
    org_id: OrgId::new(5),
    engine: EngineKind::Pg,
    db_id: DatabaseId::new(6),
    user_id: Some(UserId::new(id)),
  }
}

fn clock_hour(hour: u64) {
  try_set_wall_clock_us(hour * HOUR_MS * 1000).expect("clock");
}

fn create(owner: UsageOwner, at_ms: u64, byte: u64) -> StorageTransition {
  StorageTransition {
    at_ms,
    before: None,
    after: Some(StorageObject { owner, byte }),
  }
}

#[test]
fn gap_evidence_survives_restart_and_classifies_states() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    let other = holder(2);
    clock_hour(3);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    collector
      .storage
      .record_gap(owner, 0, StorageGapKind::Rejected)?;
    collector
      .storage
      .record_gap(owner, 1, StorageGapKind::Replay)?;
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    let expected_gap_li = vec![
      StorageGap {
        begin_hour: 0,
        end_hour: 1,
        kind: StorageGapKind::Rejected,
      },
      StorageGap {
        begin_hour: 1,
        end_hour: 2,
        kind: StorageGapKind::Replay,
      },
    ];
    assert_eq!(
      store.storage_gap_li(owner, 0, 3, budget, &abort).await?,
      expected_gap_li
    );
    let rows = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_GAP),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(rows.len(), 2);

    // A fresh store over the same cluster still sees the durable evidence.
    let restarted = tikv_store(&cluster);
    let missing = restarted
      .storage_report(owner, 0, 2, budget, &abort)
      .await?;
    assert_eq!(missing.confirmed_until_hour, 3);
    assert_eq!(missing.state(2), StorageState::Missing);
    assert!(missing.is_missing());
    assert!(!missing.is_unconfirmed(2));
    assert_eq!(missing.usage, StorageUsage::default());
    assert_eq!(missing.gap_li, expected_gap_li);

    let zero = restarted
      .storage_report(other, 0, 2, budget, &abort)
      .await?;
    assert_eq!(zero.state(2), StorageState::Confirmed);
    assert_eq!(zero.usage, StorageUsage::default());
    assert!(zero.gap_li.is_empty());

    let unconfirmed = restarted
      .storage_report(other, 0, 4, budget, &abort)
      .await?;
    assert_eq!(unconfirmed.state(4), StorageState::Unconfirmed);
    assert!(unconfirmed.is_unconfirmed(4));
    assert_eq!(unconfirmed.usage, StorageUsage::default());

    // The legacy fixed reading refuses a missing interval instead of zeroing.
    let period = StoragePeriod {
      begin_hour: 0,
      end_hour: 2,
      confirmed_until_hour: 3,
      opening_byte: 0,
    };
    assert!(matches!(
      restarted.storage_usage(owner, period, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    assert_eq!(
      restarted
        .storage_usage(
          other,
          StoragePeriod {
            begin_hour: 0,
            end_hour: 2,
            confirmed_until_hour: 3,
            opening_byte: 0,
          },
          budget,
          &abort,
        )
        .await?,
      StorageUsage::default()
    );
    Ok(())
  })
}

#[test]
fn trusted_opening_carries_across_month_and_repeated_read_is_read_only() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    // 743 is 1970-01-31 23:00 UTC; 744 starts February.
    clock_hour(743);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    collector
      .storage
      .record(create(owner, 743 * HOUR_MS, GIB))?;
    clock_hour(744);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    let opening = store.storage_opening(owner, 744, budget, &abort).await?;
    assert_eq!(opening.opening_byte, GIB);
    assert_eq!(opening.confirmed_until_hour, 744);
    let jan = store
      .storage_report(owner, 743, 744, budget, &abort)
      .await?;
    assert_eq!(jan.state(744), StorageState::Confirmed);
    assert_eq!(jan.opening_byte, 0);
    assert_eq!(
      jan.usage,
      StorageUsage {
        closing_byte: GIB,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS),
      }
    );

    clock_hour(745);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let feb = store
      .storage_report(owner, 744, 745, budget, &abort)
      .await?;
    assert_eq!(feb.state(745), StorageState::Confirmed);
    assert_eq!(feb.opening_byte, GIB);
    assert_eq!(feb.confirmed_until_hour, 745);
    assert_eq!(
      feb.usage,
      StorageUsage {
        closing_byte: GIB,
        byte_ms: u128::from(GIB) * u128::from(HOUR_MS),
      }
    );

    let prewrite = cluster.prewrite_call_cnt();
    let commit = cluster.commit_call_cnt();
    let again = store
      .storage_report(owner, 744, 745, budget, &abort)
      .await?;
    assert_eq!(again, feb);
    let current = store.storage_opening(owner, 744, budget, &abort).await?;
    assert_eq!(current.opening_byte, opening.opening_byte);
    assert_eq!(current.confirmed_until_hour, 745);
    assert_eq!(cluster.prewrite_call_cnt(), prewrite);
    assert_eq!(cluster.commit_call_cnt(), commit);
    Ok(())
  })
}

#[test]
fn repair_follows_confirmed_progress_and_replay_does_not_double_bill() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let store = tikv_store(&cluster);
    let (budget, abort) = budget_and_abort();
    let owner = holder(1);
    clock_hour(0);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    collector
      .storage
      .record_gap(owner, 0, StorageGapKind::Rejected)?;
    clock_hour(1);
    collector.finish_input(|_| {});
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    // The rejected change paused trusted progress at hour zero.
    assert!(matches!(
      store.repair_storage_gap(owner, 0, 1, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = source_li.first().ok_or(Error::InvalidUsage)?;
    assert_eq!(source.progress, Progress::Gap(0));
    let gap_rows = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_GAP),
        budget,
        &abort,
      )
      .await?;
    let report = store
      .recover_gap(
        &anydb_usage::GapRecovery {
          operator: OperatorId::new(7)?,
          evidence: anydb_usage::GapEvidence {
            engine: EngineKind::Pg,
            node_id: source.node_id,
            boot_epoch: source.boot_epoch,
            seq: source.seq,
            end_hour: 1,
            row_li: gap_rows.clone(),
          },
        },
        budget,
        &abort,
      )
      .await?;
    assert_eq!(report.after, Progress::Closed(1));
    // Replaying the same gap evidence is idempotent and does not double it.
    let replay = store
      .recover_gap(
        &anydb_usage::GapRecovery {
          operator: OperatorId::new(7)?,
          evidence: anydb_usage::GapEvidence {
            engine: EngineKind::Pg,
            node_id: source.node_id,
            boot_epoch: source.boot_epoch,
            seq: source.seq,
            end_hour: 1,
            row_li: gap_rows,
          },
        },
        budget,
        &abort,
      )
      .await?;
    assert!(replay.already_confirmed);
    assert_eq!(replay.after, Progress::Closed(1));
    assert_eq!(
      store
        .storage_gap_li(owner, 0, 1, budget, &abort)
        .await?
        .len(),
      1
    );

    // Confirmed progress now authorizes clearing the explicit gap evidence.
    store
      .repair_storage_gap(owner, 0, 1, budget, &abort)
      .await?;
    assert!(
      store
        .storage_gap_li(owner, 0, 1, budget, &abort)
        .await?
        .is_empty()
    );
    let repaired = store.storage_report(owner, 0, 1, budget, &abort).await?;
    assert_eq!(repaired.state(1), StorageState::Confirmed);
    assert_eq!(repaired.usage, StorageUsage::default());

    let prewrite = cluster.prewrite_call_cnt();
    let commit = cluster.commit_call_cnt();
    assert_eq!(
      store.storage_report(owner, 0, 1, budget, &abort).await?,
      repaired
    );
    assert_eq!(cluster.prewrite_call_cnt(), prewrite);
    assert_eq!(cluster.commit_call_cnt(), commit);
    Ok(())
  })
}
