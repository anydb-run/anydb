use super::*;

#[test]
fn lua_engine_usage_reads_same_confirmed_hour() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = FEB + 4;
    clock(&cluster, hour - 1);
    let owner = UsageOwner {
      org_id: OrgId::new(42),
      engine: EngineKind::Valkey,
      db_id: DatabaseId::new(21),
      user_id: None,
    };
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(3);
    let mut slice = UsageSlice::new(
      EngineKind::Valkey,
      3,
      owner.org_id,
      owner.db_id,
      RoleId::new(1),
    );
    slice.user_id = 7;
    slice.cpu_ns = 7_000;
    slice.window_start_ms = (hour - 1) * HOUR_MS;
    collector.ingest(slice);
    collector
      .storage
      .record(resize(owner, (hour - 1) * HOUR_MS, 0, 1_024))?;
    clock(&cluster, hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let directory = TestDirectory::new(
      vec![resource(
        ResourceSpec::new(42, 21, "valkey", "cache").ticket(9),
      )],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    let month = month_of(hour)?;
    let usage = publisher
      .row(42, month, "valkey", 21)
      .and_then(|row| row.usage)
      .expect("lua usage");
    assert_eq!(usage.cpu_us, 7);
    assert_eq!(usage.storage_byte, 1_024);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn retry_discards_batch_when_directory_resource_is_removed() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let first_hour = JAN + 2;
    clock(&cluster, first_hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    clock(&cluster, first_hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let directory = TestDirectory::new(
      vec![
        resource(ResourceSpec::new(42, 1, "pg", "one")),
        resource(ResourceSpec::new(42, 2, "pg", "two")),
      ],
      8,
    );
    let publisher = MemoryPublisher::default();
    *publisher.fail_db.borrow_mut() = Some(2);
    publisher.fail_remaining.set(1);
    let mut scheduler = UsagePublisher::new();
    assert!(
      scheduler
        .run(&store, &directory, &publisher, budget, &abort)
        .await
        .is_err()
    );
    assert!(scheduler.retry_pending());
    let month = month_of(first_hour)?;
    assert!(publisher.row(42, month, "pg", 2).unwrap().usage.is_none());
    let detail_before = publisher.detail(42, month, "pg", 2, 7);
    let events_before = publisher.events().len();

    // Removing the resource from the directory (retired and finalized) must
    // discard the saved batch and keep the scheduler paused without writes.
    directory.remove_db(42, 2);
    assert!(
      scheduler
        .run(&store, &directory, &publisher, budget, &abort)
        .await
        .is_err()
    );
    assert!(!scheduler.retry_pending());
    assert_eq!(publisher.events().len(), events_before);
    assert!(publisher.row(42, month, "pg", 2).unwrap().usage.is_none());
    assert_eq!(publisher.detail(42, month, "pg", 2, 7), detail_before);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn retry_discards_batch_when_directory_binding_changes() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    for (idx, remove_binding) in [false, true].into_iter().enumerate() {
      let (cluster, store) = mock_store();
      let (budget, abort) = budget_abort().await;
      let hour = JAN + 10 + idx as u64;
      clock(&cluster, hour - 1);
      let (_tx, rx) = channel_pair(8);
      let mut collector = rx.into_billing_collector(1);
      clock(&cluster, hour);
      collector
        .flush_metered(&store, budget, &abort, |_| {})
        .await?;
      let directory = TestDirectory::new(vec![resource(ResourceSpec::new(42, 1, "pg", "one"))], 8);
      let publisher = MemoryPublisher::default();
      *publisher.fail_db.borrow_mut() = Some(1);
      publisher.fail_remaining.set(1);
      let mut scheduler = UsagePublisher::new();
      assert!(
        scheduler
          .run(&store, &directory, &publisher, budget, &abort)
          .await
          .is_err()
      );
      assert!(scheduler.retry_pending());
      let month = month_of(hour)?;
      assert!(publisher.row(42, month, "pg", 1).unwrap().usage.is_none());
      let detail_before = publisher.detail(42, month, "pg", 1, 7);
      let events_before = publisher.events().len();

      if remove_binding {
        directory.remove_binding(1, 1);
      } else {
        directory.reassign_binding(1, 1, 43);
      }
      assert!(
        scheduler
          .run(&store, &directory, &publisher, budget, &abort)
          .await
          .is_err()
      );
      assert!(!scheduler.retry_pending());
      assert_eq!(publisher.events().len(), events_before);
      assert!(publisher.row(42, month, "pg", 1).unwrap().usage.is_none());
      assert_eq!(publisher.detail(42, month, "pg", 1, 7), detail_before);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rename_same_hour_retry_updates_name_without_blocking() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 20;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    clock(&cluster, hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    let month = month_of(hour)?;
    let first = publisher.row(42, month, "pg", 9).expect("row");
    assert_eq!(first.name, "shop");

    // The same confirmed hour now carries a new display name. One failed
    // rename publish must retry at the same hour without conflicting.
    directory.replace_entries(vec![resource(
      ResourceSpec::new(42, 9, "pg", "market").ticket(3),
    )]);
    *publisher.fail_db.borrow_mut() = Some(9);
    publisher.fail_remaining.set(1);
    assert!(
      scheduler
        .run(&store, &directory, &publisher, budget, &abort)
        .await
        .is_err()
    );
    assert!(scheduler.retry_pending());
    assert_eq!(publisher.row(42, month, "pg", 9).unwrap().name, "shop");

    let report = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.published_cnt, 1);
    assert!(!scheduler.retry_pending());
    let renamed = publisher.row(42, month, "pg", 9).expect("renamed");
    assert_eq!(renamed.name, "market");
    assert_eq!(renamed.usage, first.usage);
    let replay = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(replay.published_cnt, 0);
    assert_eq!(
      publisher.row(42, month, "pg", 9).unwrap().usage,
      first.usage
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rename_retry_revalidates_directory_and_never_reverts_name() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 30;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      1,
      OrgId::new(42),
      DatabaseId::new(9),
      RoleId::new(1),
    );
    slice.user_id = 7;
    slice.cpu_ns = 9_000;
    slice.window_start_ms = JAN * HOUR_MS;
    collector.ingest(slice);
    clock(&cluster, hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let month = month_of(hour)?;
    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    *publisher.fail_db.borrow_mut() = Some(9);
    publisher.fail_remaining.set(1);
    assert!(
      scheduler
        .run(&store, &directory, &publisher, budget, &abort)
        .await
        .is_err()
    );
    assert!(scheduler.retry_pending());
    assert!(publisher.row(42, month, "pg", 9).unwrap().usage.is_none());

    // The directory renamed before the failed original receipt is retried.
    // Revalidation resolves the current directory name instead of the old one.
    directory.replace_entries(vec![resource(
      ResourceSpec::new(42, 9, "pg", "market").ticket(3),
    )]);
    let report = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.published_cnt, 1);
    assert!(!scheduler.retry_pending());
    let row = publisher.row(42, month, "pg", 9).expect("confirmed row");
    assert_eq!(row.name, "market");
    assert_eq!(row.usage.unwrap().cpu_us, 9);
    let writes = publisher.detail_writes();
    assert_eq!(writes, 1);
    let replay = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(replay.published_cnt, 0);
    assert_eq!(publisher.detail_writes(), writes);
    assert_eq!(publisher.row(42, month, "pg", 9).unwrap().name, "market");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn directory_rejects_receipts_without_trusted_binding() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    for remove in [false, true] {
      let (_cluster, store) = mock_store();
      let (budget, abort) = budget_abort().await;
      let directory = TestDirectory::new(
        vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
        8,
      );
      if remove {
        directory.remove_binding(1, 1);
      } else {
        directory.reassign_binding(1, 1, 43);
      }
      let publisher = MemoryPublisher::default();
      let mut scheduler = UsagePublisher::new();
      assert!(
        scheduler
          .run(&store, &directory, &publisher, budget, &abort)
          .await
          .is_err()
      );
      assert!(!scheduler.retry_pending());
      assert!(publisher.events().is_empty());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pending_month_follows_pd_tso_when_local_clock_drifts() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    // PD TSO is already in February while the node wall clock still reports January.
    cluster.set_physical_ms((FEB + 1) * HOUR_MS + SETTLE_GRACE_MS);
    try_set_wall_clock_us(JAN * HOUR_MS * 1000).expect("clock");
    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    let report = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.pending_cnt, 1);
    let pd_month = month_of(FEB + 1)?;
    let local_month = month_of(JAN + 1)?;
    assert_ne!(pd_month, local_month);
    assert!(publisher.row(42, pd_month, "pg", 9).is_some());
    assert!(publisher.row(42, local_month, "pg", 9).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn retry_pending_scans_directory_once_per_run() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 2;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    clock(&cluster, hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
      8,
    );
    let publisher = MemoryPublisher::default();
    *publisher.fail_db.borrow_mut() = Some(9);
    publisher.fail_remaining.set(1);
    let mut scheduler = UsagePublisher::new();
    assert!(
      scheduler
        .run(&store, &directory, &publisher, budget, &abort)
        .await
        .is_err()
    );
    assert!(scheduler.retry_pending());
    let before = directory.calls.get();
    scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert!(!scheduler.retry_pending());
    assert_eq!(directory.calls.get() - before, 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn retry_conflict_is_observable_and_discards_single_retry() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 2;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    clock(&cluster, hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
      8,
    );
    let publisher = MemoryPublisher::default();
    *publisher.fail_db.borrow_mut() = Some(9);
    // One conflict on the original pass and one on the retry pass.
    publisher.fail_remaining.set(2);
    let mut scheduler = UsagePublisher::new();
    assert!(
      scheduler
        .run(&store, &directory, &publisher, budget, &abort)
        .await
        .is_err()
    );
    assert!(scheduler.retry_pending());
    let report = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.retry_conflict_cnt, 1);
    assert!(!scheduler.retry_pending());
    let month = month_of(hour)?;
    assert!(
      publisher
        .row(42, month, "pg", 9)
        .and_then(|row| row.usage)
        .is_some()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
