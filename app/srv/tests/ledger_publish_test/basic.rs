use super::*;

#[test]
fn scheduler_reads_live_engine_directory_receipts() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb").expect("sys codec"));
    let pg_meta = cluster.add_keyspace("pg");
    let pg = MockTiKvClient::new(
      cluster.clone(),
      KeyspaceCodec::new(
        KeyspaceId::new(pg_meta.id.unwrap_or(2).max(1)).expect("pg space"),
        &pg_meta.name,
      ),
    );
    let store = TiKvUsageStore::new(sys.clone()).with_engine(EngineKind::Pg, pg);
    let org_store = TiKvOrgStore::new(sys);
    let (budget, abort) = budget_abort().await;
    let org = org_store.ensure_bound_org(2, 42, budget).await?;
    let mut meta = org_store.get_org(org, budget).await?.expect("org");
    meta.name = "acme".into();
    meta.enabled_engine_set = EnabledEngineSet::NONE;
    meta.enabled_engine_set.insert(EngineKind::Pg);
    org_store.upsert_org(&meta, budget).await?;
    let created = org_store
      .create_db(
        anydb_org::DbRequest {
          source: 2,
          binding: 42,
          namespace: 9,
          ticket: 3,
        },
        &TestEngine,
        "shop",
        b"fixture",
        budget,
      )
      .await?;
    let db_id = created.resource.db_id.get();
    let owner = UsageOwner {
      org_id: org,
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(db_id),
      user_id: None,
    };
    let hour = JAN + 1;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    let mut slice = UsageSlice::new(EngineKind::Pg, 1, org, owner.db_id, RoleId::new(1));
    slice.user_id = created.resource.user_id.get();
    slice.cpu_ns = 4_000;
    slice.window_start_ms = JAN * HOUR_MS;
    collector.ingest(slice);
    clock(&cluster, hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    let report = scheduler
      .run(&store, &org_store, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.resource_cnt, 1);
    assert_eq!(report.published_cnt, 1);
    let month = month_of(hour)?;
    let row = publisher
      .row(org.get(), month, "pg", db_id)
      .expect("directory row");
    assert_eq!(row.name, "shop");
    assert_eq!(row.source, 2);
    assert_eq!(row.usage.expect("confirmed").cpu_us, 4);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn directory_pages_deduplicate_and_register_pending_before_publish() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 5;
    clock(&cluster, hour - 1);
    for (_engine, node) in [(EngineKind::Pg, 1), (EngineKind::Valkey, 2)] {
      let (_tx, rx) = channel_pair(8);
      let mut collector =
        rx.into_billing_collector(node);
      clock(&cluster, hour);
      collector
        .flush_metered(&store, budget, &abort, |_| {})
        .await?;
    }
    let duplicate = resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3));
    let directory = TestDirectory::new(
      vec![
        resource(ResourceSpec::new(42, 1, "pg", "one")),
        resource(ResourceSpec::new(42, 2, "valkey", "two")),
        duplicate.clone(),
        duplicate,
        resource(
          ResourceSpec::new(42, 3, "pg", "three")
            .source(2)
            .ticket(4)
            .retired(true),
        ),
        resource(ResourceSpec::new(43, 1, "pg", "other").source(3).ticket(5)),
      ],
      2,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    let report = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.resource_cnt, 5);
    assert_eq!(report.retired_cnt, 1);
    assert_eq!(report.pending_cnt, 5);
    assert_eq!(report.published_cnt, 5);
    assert!(directory.calls.get() > 1);
    let events = publisher.events();
    let last_pending = events
      .iter()
      .rposition(|event| event.starts_with("pending:"))
      .expect("pending event");
    let first_publish = events
      .iter()
      .position(|event| event.starts_with("publish:"))
      .expect("publish event");
    assert!(last_pending < first_publish);
    assert_eq!(
      events
        .iter()
        .filter(|event| event.starts_with("pending:"))
        .count(),
      5
    );
    assert_eq!(
      events
        .iter()
        .filter(|event| event.starts_with("publish:"))
        .count(),
      5
    );
    let month = month_of(hour)?;
    let row = publisher.row(42, month, "pg", 9).expect("pending row");
    assert_eq!(row.usage.expect("confirmed").as_of_ms, hour * HOUR_MS);
    // Replay is a no-op and never doubles cumulative values.
    let replay = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(replay.published_cnt, 0);
    assert!(!scheduler.retry_pending());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn idle_storage_carries_across_month_without_new_rows_or_double_count() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let owner = UsageOwner {
      org_id: OrgId::new(42),
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(9),
      user_id: None,
    };
    let size = 1_000_000_000_u64;
    clock(&cluster, JAN - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    let mut slice = UsageSlice::new(EngineKind::Pg, 1, owner.org_id, owner.db_id, RoleId::new(1));
    slice.user_id = 7;
    slice.cpu_ns = 5_000;
    slice.window_start_ms = JAN * HOUR_MS;
    collector.ingest(slice);
    collector
      .storage
      .record(resize(owner, (JAN - 1) * HOUR_MS, 0, size))?;
    clock(&cluster, JAN + 1);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    let first = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(first.published_cnt, 1);
    let jan_month = month_of(JAN + 1)?;
    let jan = publisher
      .row(42, jan_month, "pg", 9)
      .expect("jan row")
      .usage
      .expect("confirmed");
    assert_eq!(jan.cpu_us, 5);
    let detail = publisher
      .detail(42, jan_month, "pg", 9, 7)
      .expect("user detail");
    assert_eq!(detail.cpu_us, 5);
    assert_eq!(storage_row_cnt(&store).await?, 1);

    // Idle hours advance the opening balance without writing new detail rows.
    clock(&cluster, JAN + 3);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let second = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(second.published_cnt, 1);
    assert_eq!(storage_row_cnt(&store).await?, 1);
    let later = publisher
      .row(42, jan_month, "pg", 9)
      .expect("later row")
      .usage
      .expect("confirmed");
    assert_eq!(later.cpu_us, 5);
    assert!(later.storage_byte_day > jan.storage_byte_day);

    // Close the month at the exclusive boundary, then start the next month
    // from the carried opening balance with zero new CPU.
    clock(&cluster, FEB);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let close = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(close.published_cnt, 1);
    let jan_close = publisher
      .row(42, jan_month, "pg", 9)
      .expect("jan close")
      .usage
      .expect("confirmed");
    assert_eq!(jan_close.cpu_us, 5);
    assert_eq!(jan_close.storage_byte, size);

    clock(&cluster, FEB + 1);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let next = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(next.published_cnt, 1);
    let feb_month = month_of(FEB + 1)?;
    let feb = publisher
      .row(42, feb_month, "pg", 9)
      .expect("feb row")
      .usage
      .expect("confirmed");
    assert_eq!(feb.cpu_us, 0);
    assert_eq!(feb.storage_byte, size);
    let expected_day = u128::from(size) * u128::from(HOUR_MS) / 86_400_000;
    assert_eq!(feb.storage_byte_day, expected_day);
    assert_eq!(storage_row_cnt(&store).await?, 1);

    // A fresh scheduler after restart replays the same confirmed hour with no
    // extra rows or doubled counters.
    let mut restarted = UsagePublisher::new();
    let replay = restarted
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(replay.published_cnt, 0);
    assert_eq!(
      publisher
        .row(42, feb_month, "pg", 9)
        .expect("feb row")
        .usage
        .expect("confirmed")
        .cpu_us,
      0
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn publication_failure_pauses_and_retries_the_original_batch_first() -> TestResult {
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
    assert!(
      publisher
        .row(42, month, "pg", 1)
        .and_then(|row| row.usage)
        .is_some()
    );
    assert!(publisher.row(42, month, "pg", 2).unwrap().usage.is_none());
    // The failed batch wrote one detail row before the total was rejected.
    assert!(publisher.detail(42, month, "pg", 2, 7).is_some());

    // Persisted progress and previously confirmed snapshots survive the pause.
    let second_hour = JAN + 4;
    clock(&cluster, second_hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let events_before = publisher.events().len();
    scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert!(!scheduler.retry_pending());
    let events = publisher.events();
    let replay = events.get(events_before).expect("retry publish event");
    assert!(
      replay.starts_with("publish:42:")
        && replay.ends_with(&format!(":2:{}", first_hour * HOUR_MS)),
      "expected original batch first, got {replay}"
    );
    assert!(
      publisher
        .row(42, month, "pg", 1)
        .and_then(|row| row.usage)
        .is_some_and(|usage| usage.as_of_ms == second_hour * HOUR_MS)
    );
    assert!(
      publisher
        .row(42, month, "pg", 2)
        .and_then(|row| row.usage)
        .is_some_and(|usage| usage.as_of_ms == second_hour * HOUR_MS)
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn missing_source_registers_pending_without_publishing_zero() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    cluster.set_physical_ms(1_000);
    try_set_wall_clock_us(1_000_000).expect("clock");
    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    let report = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.resource_cnt, 1);
    assert_eq!(report.pending_cnt, 1);
    assert_eq!(report.published_cnt, 0);
    assert_eq!(report.skipped_cnt, 1);
    let month = month_of(1)?;
    let row = publisher.row(42, month, "pg", 9).expect("pending row");
    assert!(row.usage.is_none());
    assert!(publisher.detail(42, month, "pg", 9, 7).is_none());

    // Once a writer registers and confirms, zero is published only for the
    // confirmed interval.
    let hour = JAN + 2;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    clock(&cluster, hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let report = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.published_cnt, 1);
    let confirmed_month = month_of(hour)?;
    let row = publisher
      .row(42, confirmed_month, "pg", 9)
      .expect("confirmed row");
    let usage = row.usage.expect("confirmed usage");
    assert_eq!(usage.as_of_ms, hour * HOUR_MS);
    assert_eq!(usage.cpu_us, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rename_rebuild_and_retirement_keep_separate_database_history() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let owner = UsageOwner {
      org_id: OrgId::new(42),
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(10),
      user_id: None,
    };
    let first_hour = JAN + 1;
    clock(&cluster, first_hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_billing_collector(1);
    let mut slice = UsageSlice::new(EngineKind::Pg, 1, owner.org_id, owner.db_id, RoleId::new(1));
    slice.user_id = 7;
    slice.cpu_ns = 9_000;
    slice.window_start_ms = JAN * HOUR_MS;
    collector.ingest(slice);
    clock(&cluster, first_hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let month = month_of(first_hour)?;
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 10, "pg", "shop").ticket(3))],
      8,
    );
    scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(
      publisher
        .row(42, month, "pg", 10)
        .unwrap()
        .usage
        .unwrap()
        .cpu_us,
      9
    );

    // Rename keeps the database id and cumulative usage.
    let second_hour = JAN + 2;
    clock(&cluster, second_hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let renamed = TestDirectory::new(
      vec![resource(
        ResourceSpec::new(42, 10, "pg", "market").ticket(3),
      )],
      8,
    );
    scheduler
      .run(&store, &renamed, &publisher, budget, &abort)
      .await?;
    let row = publisher.row(42, month, "pg", 10).unwrap();
    assert_eq!(row.name, "market");
    assert_eq!(row.usage.unwrap().cpu_us, 9);

    // Retirement keeps the final reading while a same-name rebuild gets a new
    // database id and starts from zero.
    let rebuilt = TestDirectory::new(
      vec![
        resource(
          ResourceSpec::new(42, 10, "pg", "market")
            .ticket(3)
            .retired(true),
        ),
        resource(ResourceSpec::new(42, 11, "pg", "shop").ticket(4)),
      ],
      8,
    );
    scheduler
      .run(&store, &rebuilt, &publisher, budget, &abort)
      .await?;
    let retired = publisher.row(42, month, "pg", 10).unwrap();
    assert_eq!(retired.usage.unwrap().cpu_us, 9);
    let fresh = publisher.row(42, month, "pg", 11).unwrap();
    assert_eq!(fresh.name, "shop");
    assert_eq!(fresh.usage.unwrap().cpu_us, 0);

    // Removing the retired row from the directory leaves its published history
    // untouched and does not disturb the live rebuild.
    let after_retire = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 11, "pg", "shop").ticket(4))],
      8,
    );
    let report = scheduler
      .run(&store, &after_retire, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.resource_cnt, 1);
    assert_eq!(
      publisher
        .row(42, month, "pg", 10)
        .unwrap()
        .usage
        .unwrap()
        .cpu_us,
      9
    );
    assert_eq!(
      publisher
        .row(42, month, "pg", 11)
        .unwrap()
        .usage
        .unwrap()
        .cpu_us,
      0
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

