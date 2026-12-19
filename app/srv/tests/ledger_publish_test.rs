//! Automatic usage publication from a paginated trusted directory.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  error,
};

use anydb_admin_core::{
  AdminIdentity, Error as AdminError, Page, UsageAdminSpi, UsageDetailRow, UsageGapStatus,
  UsageManifest, UsageManifestDetail, UsageManifestRow, UsageReading,
  rule::usage::scope_through_hour,
};
use anydb_admin_core::spi::{
  AdminScanReq, UsageDetailReq, UsageDetailScanReq, UsageKeyReq, UsagePendingReq,
};
use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, KeyspaceId, OrgId, RoleId, RoleScope, TimeoutBudget,
  UsageSlice, UserId,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DEFAULT_ORG, DbEngine, DbInstall, DbReceipt, DbReservation, EnabledEngineSet, InstallFuture,
  Result as OrgResult, TiKvOrgStore, seed_org_id,
};
use anydb_srv::server::ledger::{
  DirectoryBinding, DirectoryPage, DirectoryResource, PublishError, ResourceCursor,
  ResourceDirectory, UsagePublisher, recover_usage_gap,
};
use anydb_usage::{
  Error as UsageError, GapEvidence, HOUR_MS, OperatorIdentity, Progress, SYS_USAGE_CPU_HOURLY,
  SYS_USAGE_STORAGE_HOURLY, StorageBatch, StorageGapKind, StorageObject, StorageTransition,
  TiKvUsageStore, UsageOwner, UsageStore, UsageTarget, channel_pair, table_range,
};
use hio::{
  MockRuntime,
  sync::{AbortSource, AbortToken},
  time::try_set_wall_clock_us,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn clock(cluster: &MockCluster, hour: u64) {
  cluster.set_physical_ms(hour * HOUR_MS);
  try_set_wall_clock_us(hour * HOUR_MS * 1000).expect("clock");
}

fn resize(owner: UsageOwner, at_ms: u64, before: u64, after: u64) -> StorageTransition {
  let object = |byte| (byte != 0).then_some(StorageObject { owner, byte });
  StorageTransition {
    at_ms,
    before: object(before),
    after: object(after),
  }
}

fn mock_store() -> (MockCluster, TiKvUsageStore<MockTiKvClient>) {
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
  let vk_meta = cluster.add_keyspace("valkey");
  let vk = MockTiKvClient::new(
    cluster.clone(),
    KeyspaceCodec::new(
      KeyspaceId::new(vk_meta.id.unwrap_or(3).max(1)).expect("vk space"),
      &vk_meta.name,
    ),
  );
  let store = TiKvUsageStore::new(sys)
    .with_engine(EngineKind::Pg, pg)
    .with_engine(EngineKind::Valkey, vk);
  (cluster, store)
}

async fn budget_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

struct ResourceSpec<'a> {
  org: u64,
  db: u64,
  engine: &'a str,
  name: &'a str,
  source: u64,
  ticket: u64,
  retired: bool,
}

impl<'a> ResourceSpec<'a> {
  fn new(org: u64, db: u64, engine: &'a str, name: &'a str) -> Self {
    Self {
      org,
      db,
      engine,
      name,
      source: 1,
      ticket: db,
      retired: false,
    }
  }

  fn source(mut self, source: u64) -> Self {
    self.source = source;
    self
  }

  fn ticket(mut self, ticket: u64) -> Self {
    self.ticket = ticket;
    self
  }

  fn retired(mut self, retired: bool) -> Self {
    self.retired = retired;
    self
  }
}

fn month_of(hour: u64) -> Result<u32, AdminError> {
  Ok(scope_through_hour(hour)?.0)
}

fn parse_engine_kind(name: &str) -> EngineKind {
  EngineKind::from_name(name).expect("valid engine kind")
}

fn resource(spec: ResourceSpec<'_>) -> DirectoryResource {
  let ResourceSpec {
    org,
    db,
    engine,
    name,
    source,
    ticket,
    retired,
  } = spec;
  DirectoryResource {
    receipt: DbReceipt {
      resource: DbInstall {
        reservation: DbReservation {
          org_id: OrgId::new(org),
          token: 1,
          engine: parse_engine_kind(engine),
          name: name.to_owned().into(),
          source,
          binding: 1,
          namespace: 0,
          ticket,
        },
        db_id: DatabaseId::new(db),
        user_id: UserId::new(7),
        role_id: RoleId::new(1),
        ready: !retired,
      },
      org_name: format!("org{org}").into(),
      login: format!("db_{db}").into(),
    },
    retired,
  }
}

struct TestDirectory {
  entries: RefCell<Vec<DirectoryResource>>,
  binding_li: RefCell<Vec<DirectoryBinding>>,
  page_cap: usize,
  calls: Cell<usize>,
}

impl TestDirectory {
  fn new(mut entries: Vec<DirectoryResource>, page_cap: usize) -> Self {
    entries.sort_by_key(|entry| {
      (
        entry.receipt.resource.reservation.org_id,
        entry.receipt.resource.db_id,
      )
    });
    let mut binding_li = Vec::new();
    for entry in &entries {
      let res = &entry.receipt.resource.reservation;
      let binding = DirectoryBinding {
        source: res.source,
        binding: res.binding,
        org: res.org_id.get(),
      };
      if !binding_li.contains(&binding) {
        binding_li.push(binding);
      }
    }
    Self {
      entries: RefCell::new(entries),
      binding_li: RefCell::new(binding_li),
      page_cap,
      calls: Cell::new(0),
    }
  }

  fn remove_db(&self, org: u64, db: u64) {
    self.entries.borrow_mut().retain(|entry| {
      (
        entry.receipt.resource.reservation.org_id.get(),
        entry.receipt.resource.db_id.get(),
      ) != (org, db)
    });
  }

  fn replace_entries(&self, mut entries: Vec<DirectoryResource>) {
    entries.sort_by_key(|entry| {
      (
        entry.receipt.resource.reservation.org_id,
        entry.receipt.resource.db_id,
      )
    });
    *self.entries.borrow_mut() = entries;
  }

  fn reassign_binding(&self, source: u64, binding: u64, org: u64) {
    for entry in self.binding_li.borrow_mut().iter_mut() {
      if entry.source == source && entry.binding == binding {
        entry.org = org;
      }
    }
  }

  fn remove_binding(&self, source: u64, binding: u64) {
    self
      .binding_li
      .borrow_mut()
      .retain(|entry| (entry.source, entry.binding) != (source, binding));
  }
}

impl ResourceDirectory for TestDirectory {
  async fn page(
    &self,
    after: Option<ResourceCursor>,
    limit: u32,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<DirectoryPage, PublishError> {
    self.calls.set(self.calls.get() + 1);
    let entries = self.entries.borrow();
    let start = after
      .and_then(|cursor| {
        entries.iter().position(|entry| {
          (
            entry.receipt.resource.reservation.org_id.get(),
            entry.receipt.resource.db_id.get(),
          ) > (cursor.org, cursor.db)
        })
      })
      .unwrap_or(0);
    let cap = self.page_cap.min(limit as usize).max(1);
    let end = (start + cap).min(entries.len());
    let entry_li = entries[start..end].to_vec();
    let next = entry_li.last().and_then(|last| {
      (end < entries.len()).then_some(ResourceCursor {
        org: last.receipt.resource.reservation.org_id.get(),
        db: last.receipt.resource.db_id.get(),
      })
    });
    Ok(DirectoryPage {
      entry_li,
      binding_li: self.binding_li.borrow().clone(),
      next,
    })
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct StoredRow {
  source: u64,
  name: String,
  usage: Option<UsageReading>,
  members: Vec<u64>,
}

type RowKey = (u64, u32, String, u64);
type DetailKey = (u64, u32, String, u64, u64);

#[derive(Default)]
struct MemoryPublisher {
  rows: RefCell<BTreeMap<RowKey, StoredRow>>,
  details: RefCell<BTreeMap<DetailKey, UsageReading>>,
  events: RefCell<Vec<String>>,
  detail_writes: Cell<usize>,
  fail_db: RefCell<Option<u64>>,
  fail_remaining: Cell<u32>,
}

impl MemoryPublisher {
  fn row(&self, org: u64, month: u32, engine: &str, db: u64) -> Option<StoredRow> {
    self
      .rows
      .borrow()
      .get(&(org, month, engine.to_owned(), db))
      .cloned()
  }

  fn detail(&self, org: u64, month: u32, engine: &str, db: u64, user: u64) -> Option<UsageReading> {
    self
      .details
      .borrow()
      .get(&(org, month, engine.to_owned(), db, user))
      .copied()
  }

  fn events(&self) -> Vec<String> {
    self.events.borrow().clone()
  }

  fn detail_writes(&self) -> usize {
    self.detail_writes.get()
  }
}

impl UsageAdminSpi for MemoryPublisher {
  async fn publish_pending_usage(
    &self,
    req: UsagePendingReq<'_>,
  ) -> Result<bool, AdminError> {
    let UsagePendingReq {
      identity,
      org_id,
      month,
      engine,
      db_id,
      name,
      source,
      budget: _,
    } = req;
    identity.require_platform()?;
    let key = (org_id.get(), month, engine.as_str().to_owned(), db_id.get());
    self.events.borrow_mut().push(format!(
      "pending:{}:{month}:{}:{}",
      org_id.get(),
      engine.as_str(),
      db_id.get()
    ));
    let mut rows = self.rows.borrow_mut();
    if let Some(prior) = rows.get(&key) {
      if prior.source != source {
        return Err(AdminError::Conflict("source mismatch"));
      }
      return Ok(false);
    }
    rows.insert(
      key,
      StoredRow {
        source,
        name: name.to_owned(),
        usage: None,
        members: Vec::new(),
      },
    );
    Ok(true)
  }

  async fn publish_database_usage(
    &self,
    identity: &AdminIdentity,
    receipt: &DbReceipt,
    month: u32,
    share_li: &[(u64, UsageReading)],
    _budget: TimeoutBudget,
  ) -> Result<bool, AdminError> {
    identity.require_platform()?;
    let res = &receipt.resource.reservation;
    let org = res.org_id.get();
    let db = receipt.resource.db_id.get();
    let engine = res.engine.as_str();
    let db_name = res.name.as_str();
    if share_li.windows(2).any(|window| window[0].0 >= window[1].0)
      || share_li
        .binary_search_by_key(&receipt.resource.user_id.get(), |entry| entry.0)
        .is_err()
    {
      return Err(AdminError::Snapshot);
    }
    let total = UsageReading::from_shares(share_li.iter().map(|(_, usage)| usage))?;
    let key = (org, month, engine.to_owned(), db);
    let members: Vec<u64> = share_li.iter().map(|(user, _)| *user).collect();
    self.events.borrow_mut().push(format!(
      "publish:{org}:{month}:{engine}:{db}:{}",
      total.as_of_ms
    ));
    let prior = self.rows.borrow().get(&key).cloned();
    if let Some(prior) = &prior {
      if prior.source != res.source {
        return Err(AdminError::Conflict("source mismatch"));
      }
      if let Some(prev) = prior.usage {
        if prev.as_of_ms > total.as_of_ms {
          return Ok(false);
        }
        if prev.as_of_ms == total.as_of_ms {
          if prev != total || prior.members != members {
            return Err(AdminError::Conflict("mismatch at same timestamp"));
          }
          if prior.name == db_name {
            return Ok(false);
          }
        }
        if prev.as_of_ms < total.as_of_ms
          && (total.cpu_us < prev.cpu_us || total.storage_byte_day < prev.storage_byte_day)
        {
          return Err(AdminError::Regression);
        }
      }
    }
    for &(user, usage) in share_li {
      let detail_key = (org, month, engine.to_owned(), db, user);
      let mut details = self.details.borrow_mut();
      if let Some(prev) = details.get(&detail_key) {
        if prev.as_of_ms > usage.as_of_ms {
          return Err(AdminError::Conflict("detail timestamp regression"));
        }
        if prev.as_of_ms == usage.as_of_ms {
          if *prev != usage {
            return Err(AdminError::Conflict("detail mismatch at same timestamp"));
          }
          continue;
        }
      }
      details.insert(detail_key, usage);
      self.detail_writes.set(self.detail_writes.get() + 1);
    }
    if self.fail_db.borrow().as_ref().is_some_and(|v| *v == db) {
      let remaining = self.fail_remaining.get();
      if remaining > 0 {
        self.fail_remaining.set(remaining - 1);
        return Err(AdminError::Conflict("injected failure"));
      }
    }
    self.rows.borrow_mut().insert(
      key,
      StoredRow {
        source: res.source,
        name: db_name.to_owned(),
        usage: Some(total),
        members,
      },
    );
    Ok(true)
  }

  async fn get_usage_manifest(
    &self,
    _req: UsageKeyReq<'_>,
  ) -> Result<Option<UsageManifest>, AdminError> {
    unreachable!("not used by MemoryPublisher")
  }

  async fn get_usage_detail(
    &self,
    _req: UsageDetailReq<'_>,
  ) -> Result<Option<UsageManifestDetail>, AdminError> {
    unreachable!("not used by MemoryPublisher")
  }

  async fn scan_usage_manifest(
    &self,
    _req: AdminScanReq<'_>,
  ) -> Result<Page<UsageManifestRow>, AdminError> {
    unreachable!("not used by MemoryPublisher")
  }

  async fn scan_usage_detail(
    &self,
    _req: UsageDetailScanReq<'_>,
  ) -> Result<Page<UsageDetailRow>, AdminError> {
    unreachable!("not used by MemoryPublisher")
  }

  async fn recover_usage_gap(
    &self,
    _identity: &AdminIdentity,
    _engine: EngineKind,
    _evidence: GapEvidence,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<anydb_usage::RecoveryReport, AdminError> {
    unreachable!("not used by MemoryPublisher")
  }
}

async fn storage_row_cnt(store: &TiKvUsageStore<MockTiKvClient>) -> anydb_usage::Result<usize> {
  let (budget, abort) = budget_abort().await;
  Ok(
    store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_STORAGE_HOURLY),
        budget,
        &abort,
      )
      .await?
      .len(),
  )
}

struct TestEngine;

impl DbEngine for TestEngine {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    1
  }

  fn credential(&self, raw: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ScramSha256(raw.to_vec()))
  }

  fn install<'a>(&'a self, _: &'a DbInstall, _: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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

const JAN: u64 = 1_798_761_600 / 3600;
const FEB: u64 = JAN + 31 * 24;

#[test]
fn directory_pages_deduplicate_and_register_pending_before_publish() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 5;
    clock(&cluster, hour - 1);
    for (engine, node) in [(EngineKind::Pg, 1), (EngineKind::Valkey, 2)] {
      let (_tx, rx) = channel_pair(8);
      let mut collector =
        rx.into_metered(store.register_writer(engine, node, budget, &abort).await?);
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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
    clock(&cluster, JAN + 1);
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
    let month = month_of(JAN + 2)?;
    let row = publisher.row(42, month, "pg", 9).expect("pending row");
    assert!(row.usage.is_none());
    assert!(publisher.detail(42, month, "pg", 9, 7).is_none());

    // Once a writer registers and confirms, zero is published only for the
    // confirmed interval.
    let hour = JAN + 2;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    clock(&cluster, hour);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    let report = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(report.published_cnt, 1);
    let row = publisher.row(42, month, "pg", 9).expect("confirmed row");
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Valkey, 3, budget, &abort)
        .await?,
    );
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
fn gap_pauses_scheduler_after_pending_registration() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 2;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut first = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    clock(&cluster, hour);
    first.flush_metered(&store, budget, &abort, |_| {}).await?;
    // A takeover while the previous writer is still active leaves a gap.
    clock(&cluster, hour + 1);
    let (_tx, _rx) = channel_pair(8);
    let _replacement = store
      .register_writer(EngineKind::Pg, 1, budget, &abort)
      .await?;
    let directory = TestDirectory::new(
      vec![resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3))],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    assert!(matches!(
      scheduler
        .run(&store, &directory, &publisher, budget, &abort)
        .await,
      Err(PublishError::Usage(UsageError::InvalidUsage))
    ));
    assert!(!scheduler.retry_pending());
    let month = month_of(hour)?;
    let row = publisher.row(42, month, "pg", 9).expect("pending row");
    assert!(row.usage.is_none());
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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
      let mut collector = rx.into_metered(
        store
          .register_writer(EngineKind::Pg, 1, budget, &abort)
          .await?,
      );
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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
fn gap_recovery_unblocks_pg_while_valkey_keeps_publishing() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 2;
    clock(&cluster, hour - 1);
    let (_pg_tx, pg_rx) = channel_pair(8);
    let mut pg = pg_rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    let (_vk_tx, vk_rx) = channel_pair(8);
    let mut vk = vk_rx.into_metered(
      store
        .register_writer(EngineKind::Valkey, 2, budget, &abort)
        .await?,
    );
    let mut pg_slice = UsageSlice::new(
      EngineKind::Pg,
      1,
      OrgId::new(42),
      DatabaseId::new(9),
      RoleId::new(1),
    );
    pg_slice.user_id = 7;
    pg_slice.cpu_ns = 4_000;
    pg_slice.window_start_ms = (hour - 1) * HOUR_MS;
    pg.ingest(pg_slice);
    let mut vk_slice = UsageSlice::new(
      EngineKind::Valkey,
      2,
      OrgId::new(42),
      DatabaseId::new(21),
      RoleId::new(1),
    );
    vk_slice.user_id = 7;
    vk_slice.cpu_ns = 7_000;
    vk_slice.window_start_ms = (hour - 1) * HOUR_MS;
    vk.ingest(vk_slice);
    clock(&cluster, hour);
    pg.flush_metered(&store, budget, &abort, |_| {}).await?;
    vk.flush_metered(&store, budget, &abort, |_| {}).await?;
    let directory = TestDirectory::new(
      vec![
        resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3)),
        resource(ResourceSpec::new(42, 21, "valkey", "cache").ticket(9)),
      ],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    let first = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(first.published_cnt, 2);
    let month = month_of(hour)?;
    let pg_before = publisher
      .row(42, month, "pg", 9)
      .and_then(|row| row.usage)
      .expect("pg snapshot");
    assert_eq!(pg_before.cpu_us, 4);
    let vk_before = publisher
      .row(42, month, "valkey", 21)
      .and_then(|row| row.usage)
      .expect("valkey snapshot");
    assert_eq!(vk_before.cpu_us, 7);

    // Pg takeover leaves an unreconciled gap; Valkey keeps its writer.
    clock(&cluster, hour + 1);
    let (_pg_new_tx, _pg_new_rx) = channel_pair(8);
    let _pg_replacement = store
      .register_writer(EngineKind::Pg, 1, budget, &abort)
      .await?;
    let mut vk_next = UsageSlice::new(
      EngineKind::Valkey,
      2,
      OrgId::new(42),
      DatabaseId::new(21),
      RoleId::new(1),
    );
    vk_next.user_id = 7;
    vk_next.cpu_ns = 3_000;
    vk_next.window_start_ms = hour * HOUR_MS;
    vk.ingest(vk_next);
    clock(&cluster, hour + 2);
    vk.flush_metered(&store, budget, &abort, |_| {}).await?;

    // The gap pauses Pg without blocking the unaffected engine.
    assert!(matches!(
      scheduler
        .run(&store, &directory, &publisher, budget, &abort)
        .await,
      Err(PublishError::Usage(UsageError::InvalidUsage))
    ));
    assert_eq!(
      publisher.row(42, month, "pg", 9).and_then(|row| row.usage),
      Some(pg_before)
    );
    let vk_advanced = publisher
      .row(42, month, "valkey", 21)
      .and_then(|row| row.usage)
      .expect("valkey advanced");
    assert_eq!(vk_advanced.cpu_us, 10);
    assert_eq!(vk_advanced.as_of_ms, (hour + 2) * HOUR_MS);

    // Reconcile Pg with the original committed batch and confirmed boundary.
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = source_li
      .iter()
      .find(|source| source.node_id == 1)
      .expect("pg source");
    assert_eq!(source.progress, Progress::Gap(hour));
    let interrupted = source.interrupted.as_ref().expect("original batch");
    let rows = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_CPU_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert!(!rows.is_empty());
    let operator = OperatorIdentity::new(
      seed_org_id(DEFAULT_ORG).get(),
      DEFAULT_ORG,
      1,
      "default",
      None,
      RoleScope::OrgAdmin,
    );
    let recovery = recover_usage_gap(
      &store,
      &operator,
      GapEvidence {
        engine: EngineKind::Pg,
        node_id: 1,
        boot_epoch: interrupted.boot_epoch,
        seq: interrupted.seq,
        end_hour: hour,
        row_li: rows,
      },
      budget,
      &abort,
    )
    .await?;
    assert_eq!(recovery.after, Progress::Closed(hour));

    // The next pass advances again and keeps the confirmed Pg reading.
    scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    assert_eq!(
      publisher.row(42, month, "pg", 9).and_then(|row| row.usage),
      Some(pg_before)
    );
    assert_eq!(
      publisher
        .row(42, month, "valkey", 21)
        .and_then(|row| row.usage),
      Some(vk_advanced)
    );

    // A fresh Pg writer after reconciliation publishes later hours.
    clock(&cluster, hour + 3);
    let (_tx, rx) = channel_pair(8);
    let mut next = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      1,
      OrgId::new(42),
      DatabaseId::new(9),
      RoleId::new(1),
    );
    slice.user_id = 7;
    slice.cpu_ns = 1_000;
    slice.window_start_ms = (hour + 2) * HOUR_MS;
    next.ingest(slice);
    clock(&cluster, hour + 4);
    next.flush_metered(&store, budget, &abort, |_| {}).await?;
    scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await?;
    let pg_after = publisher
      .row(42, month, "pg", 9)
      .and_then(|row| row.usage)
      .expect("pg advanced");
    assert_eq!(pg_after.cpu_us, 5);
    assert_eq!(pg_after.as_of_ms, (hour + 4) * HOUR_MS);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gap_recovery_entry_rejects_unauthorized_operator_and_is_idempotent() -> TestResult {
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let (cluster, store) = mock_store();
    let (budget, abort) = budget_abort().await;
    let hour = JAN + 1;
    clock(&cluster, hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut writer = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      1,
      OrgId::new(42),
      DatabaseId::new(9),
      RoleId::new(1),
    );
    slice.user_id = 7;
    slice.cpu_ns = 4_000;
    slice.window_start_ms = (hour - 1) * HOUR_MS;
    writer.ingest(slice);
    clock(&cluster, hour);
    writer.flush_metered(&store, budget, &abort, |_| {}).await?;

    // A takeover turns the interrupted source into a gap.
    clock(&cluster, hour + 1);
    let (_new_tx, _new_rx) = channel_pair(8);
    let _replacement = store
      .register_writer(EngineKind::Pg, 1, budget, &abort)
      .await?;
    assert!(matches!(
      store.publishable_hour(EngineKind::Pg, budget, &abort).await,
      Err(UsageError::InvalidUsage)
    ));
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = source_li
      .iter()
      .find(|source| source.node_id == 1)
      .expect("pg source");
    assert_eq!(source.progress, Progress::Gap(hour));
    let interrupted = source.interrupted.as_ref().expect("original batch");
    let rows = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_CPU_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert!(!rows.is_empty());
    let evidence = || GapEvidence {
      engine: EngineKind::Pg,
      node_id: 1,
      boot_epoch: interrupted.boot_epoch,
      seq: interrupted.seq,
      end_hour: hour,
      row_li: rows.clone(),
    };
    let authorized = OperatorIdentity::new(
      seed_org_id(DEFAULT_ORG).get(),
      DEFAULT_ORG,
      1,
      "default",
      None,
      RoleScope::OrgAdmin,
    );
    let narrower = OperatorIdentity::new(
      seed_org_id(DEFAULT_ORG).get(),
      DEFAULT_ORG,
      1,
      "default",
      None,
      RoleScope::DatabaseScoped,
    );
    let foreign_org = OperatorIdentity::new(42, "org42", 1, "admin", None, RoleScope::OrgAdmin);
    for operator in [&narrower, &foreign_org] {
      assert!(matches!(
        recover_usage_gap(&store, operator, evidence(), budget, &abort).await,
        Err(PublishError::Usage(UsageError::InvalidUsage))
      ));
    }
    let still_gap = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let still_gap = still_gap
      .iter()
      .find(|source| source.node_id == 1)
      .expect("pg source");
    assert_eq!(still_gap.progress, Progress::Gap(hour));
    assert_eq!(still_gap.recovery, None);
    assert!(matches!(
      store.publishable_hour(EngineKind::Pg, budget, &abort).await,
      Err(UsageError::InvalidUsage)
    ));

    let report = recover_usage_gap(&store, &authorized, evidence(), budget, &abort).await?;
    assert!(!report.already_confirmed);
    assert_eq!(report.before, Progress::Gap(hour));
    assert_eq!(report.after, Progress::Closed(hour));
    assert_eq!(
      report.audit.operator,
      authorized
        .authorize_platform(seed_org_id(DEFAULT_ORG).get(), DEFAULT_ORG)?
        .get()
    );
    assert_eq!(
      store
        .publishable_hour(EngineKind::Pg, budget, &abort)
        .await?,
      Some(hour)
    );
    let rows_after = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_CPU_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(rows_after.len(), rows.len());

    let duplicate = recover_usage_gap(&store, &authorized, evidence(), budget, &abort).await?;
    assert!(duplicate.already_confirmed);
    assert_eq!(duplicate.recovered_commit_chunk_cnt, 0);
    assert_eq!(duplicate.audit, report.audit);
    let rows_duplicate = store
      .scan_range(
        UsageTarget::Engine(EngineKind::Pg),
        &table_range(SYS_USAGE_CPU_HOURLY),
        budget,
        &abort,
      )
      .await?;
    assert_eq!(rows_duplicate.len(), rows.len());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn storage_gap_rejects_zero_and_publishes_nonzero_status() -> TestResult {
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
    let zero_owner = UsageOwner {
      db_id: DatabaseId::new(10),
      ..owner
    };
    clock(&cluster, JAN);
    let (_tx, rx) = channel_pair(8);
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
    collector.storage.record(StorageTransition {
      at_ms: JAN * HOUR_MS,
      before: None,
      after: Some(StorageObject { owner, byte: 1_024 }),
    })?;
    clock(&cluster, JAN + 1);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    clock(&cluster, JAN + 3);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    // Gaps below the sealed hour are rejected, so record at the sealed hour
    // and flush without a checkpoint before advancing one more hour.
    collector
      .storage
      .record_gap(owner, JAN + 3, StorageGapKind::Rejected)?;
    collector
      .storage
      .record_gap(zero_owner, JAN + 3, StorageGapKind::Rejected)?;
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;
    // The committed gap rows are durable; a fresh batch continues after them.
    collector.storage = StorageBatch::default();
    clock(&cluster, JAN + 4);
    collector
      .flush_metered(&store, budget, &abort, |_| {})
      .await?;

    let directory = TestDirectory::new(
      vec![
        resource(ResourceSpec::new(42, 9, "pg", "shop").ticket(3)),
        resource(ResourceSpec::new(42, 10, "pg", "zero").ticket(4)),
      ],
      8,
    );
    let publisher = MemoryPublisher::default();
    let mut scheduler = UsagePublisher::new();
    let result = scheduler
      .run(&store, &directory, &publisher, budget, &abort)
      .await;
    assert!(
      matches!(result, Err(PublishError::Admin(AdminError::Snapshot))),
      "unexpected publish result: {result:?}"
    );
    let month = month_of(JAN + 3)?;
    let usage = publisher
      .row(42, month, "pg", 9)
      .expect("non-zero missing row")
      .usage
      .expect("confirmed row");
    assert_eq!(usage.gap, UsageGapStatus::Missing);
    assert_eq!(usage.storage_byte, 1_024);
    assert!(
      publisher
        .row(42, month, "pg", 10)
        .and_then(|row| row.usage)
        .is_none()
    );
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
    cluster.set_physical_ms(FEB * HOUR_MS);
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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
    let mut collector = rx.into_metered(
      store
        .register_writer(EngineKind::Pg, 1, budget, &abort)
        .await?,
    );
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
