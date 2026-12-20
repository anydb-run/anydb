//! Automatic usage publication from a paginated trusted directory.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  error,
};

use anydb_admin_core::{
  AdminIdentity, Error as AdminError, Page, UsageAdminSpi, UsageDetailRow, UsageManifest,
  UsageManifestDetail, UsageManifestRow, UsageReading, rule::usage::scope_through_hour,
};
use anydb_admin_core::spi::{
  AdminScanReq, UsageDetailReq, UsageDetailScanReq, UsageKeyReq, UsagePendingReq,
};
use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, KeyspaceId, OrgId, RoleId, TimeoutBudget, UsageSlice,
  UserId,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DbEngine, DbInstall, DbReceipt, DbReservation, EnabledEngineSet, InstallFuture,
  Result as OrgResult, TiKvOrgStore,
};
use anydb_srv::server::ledger::{
  DirectoryBinding, DirectoryPage, DirectoryResource, PublishError, ResourceCursor,
  ResourceDirectory, UsagePublisher,
};
use anydb_usage::{
  HOUR_MS, SETTLE_GRACE_MS, SYS_USAGE_STORAGE_HOURLY, StorageObject, StorageTransition,
  TiKvUsageStore, UsageOwner, UsageStore, UsageTarget, channel_pair, table_range,
};
use hio::{
  MockRuntime,
  sync::{AbortSource, AbortToken},
  time::try_set_wall_clock_us,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn clock(cluster: &MockCluster, hour: u64) {
  let ms = hour * HOUR_MS + SETTLE_GRACE_MS;
  cluster.set_physical_ms(ms);
  try_set_wall_clock_us(ms * 1000).expect("clock");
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


const JAN: u64 = 1_798_761_600 / 3600;
const FEB: u64 = JAN + 31 * 24;

mod basic;
mod retry;
