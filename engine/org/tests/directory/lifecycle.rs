//! Shared database directory rename, retirement and org binding lifecycle.

use core::cell::{Cell, RefCell};
use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, KeyspaceId, OrgId, RoleId, RoleScope, TimeoutBudget,
  TimeoutCeiling,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DbCleanupBatch, DbEngine, DbInstall, DbRename, DbRequest, DbResourceState, DbResourceVisibility,
  DbRetirePhase, DbRetireSpi, DbRetireTarget, EnabledEngineSet, EngineBootstrapReq, Error,
  InstallFuture, OrgDestroySpi, OrgRole, Result as OrgResult, TiKvOrgStore,
  bootstrap_default_engine, register_db_retire_handler, register_org_destroy_handler, seed_org_id,
  unregister_db_retire_hook, unregister_org_destroy_hook,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct Engine {
  kind: EngineKind,
  interrupt: Cell<bool>,
  interrupted_db: RefCell<Option<DatabaseId>>,
}

impl Engine {
  fn new(kind: EngineKind) -> Self {
    Self {
      kind,
      interrupt: Cell::new(false),
      interrupted_db: RefCell::new(None),
    }
  }
}

impl DbEngine for Engine {
  fn kind(&self) -> EngineKind {
    self.kind
  }

  fn keyspace_id(&self) -> u32 {
    3
  }

  fn credential(&self, raw: &[u8]) -> OrgResult<AuthCredential> {
    Ok(match self.kind {
      EngineKind::Pg => AuthCredential::ScramSha256(raw.to_vec()),
      _ => AuthCredential::ValkeySha256([7; 32]),
    })
  }

  fn install<'a>(&'a self, job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    if self.interrupt.get() {
      *self.interrupted_db.borrow_mut() = Some(job.db_id);
      return Box::pin(async { Err(Error::ProvisionPending) });
    }
    Box::pin(async { Ok(()) })
  }
}

struct RetireHandler {
  prepare_cnt: Cell<u32>,
  cleanup_call_li: RefCell<Vec<Vec<u8>>>,
  event_li: RefCell<Vec<String>>,
  fail_prepare: Cell<bool>,
  fail_cleanup_at: Cell<Option<u32>>,
  batch_total: Cell<u32>,
}

impl RetireHandler {
  fn new(batch_total: u32) -> Self {
    Self {
      prepare_cnt: Cell::new(0),
      cleanup_call_li: RefCell::new(Vec::new()),
      event_li: RefCell::new(Vec::new()),
      fail_prepare: Cell::new(false),
      fail_cleanup_at: Cell::new(None),
      batch_total: Cell::new(batch_total),
    }
  }
}

impl DbRetireSpi for RetireHandler {
  type Error = String;

  async fn prepare_db_retire(
    &self,
    target: DbRetireTarget,
    _budget: TimeoutBudget,
  ) -> Result<(), Self::Error> {
    self
      .prepare_cnt
      .set(self.prepare_cnt.get().saturating_add(1));
    self.event_li.borrow_mut().push(format!(
      "prepare:{:?}:{}:{:?}:{}",
      target.org_id, target.engine, target.db_id, target.generation
    ));
    if self.fail_prepare.get() {
      return Err(String::from("prepare failed"));
    }
    Ok(())
  }

  async fn cleanup_db_batch(
    &self,
    _target: DbRetireTarget,
    cursor: &[u8],
    _budget: TimeoutBudget,
  ) -> Result<DbCleanupBatch, Self::Error> {
    self.cleanup_call_li.borrow_mut().push(cursor.to_vec());
    self
      .event_li
      .borrow_mut()
      .push(format!("cleanup:{cursor:?}"));
    let next = u32::from(cursor.first().copied().unwrap_or(0)) + 1;
    if self.fail_cleanup_at.get() == Some(next) {
      return Err(String::from("cleanup failed"));
    }
    let done = next >= self.batch_total.get();
    Ok(DbCleanupBatch {
      cursor: vec![u8::try_from(next).unwrap_or(u8::MAX)],
      done,
    })
  }
}

struct DestroyHandler {
  prepare_cnt: Cell<u32>,
  finish_cnt: Cell<u32>,
}

impl DestroyHandler {
  fn new() -> Self {
    Self {
      prepare_cnt: Cell::new(0),
      finish_cnt: Cell::new(0),
    }
  }
}

impl OrgDestroySpi for DestroyHandler {
  type Error = String;

  async fn prepare_org_destroy(
    &self,
    _org_id: OrgId,
    _budget: TimeoutBudget,
  ) -> Result<u64, String> {
    self
      .prepare_cnt
      .set(self.prepare_cnt.get().saturating_add(1));
    Ok(41)
  }

  async fn finish_org_destroy(
    &self,
    _org_id: OrgId,
    _reclaim_token: u64,
    _budget: TimeoutBudget,
  ) -> Result<(), String> {
    self.finish_cnt.set(self.finish_cnt.get().saturating_add(1));
    Ok(())
  }
}

struct RetireGuard(EngineKind);

impl Drop for RetireGuard {
  fn drop(&mut self) {
    unregister_db_retire_hook(self.0);
  }
}

struct DestroyGuard(EngineKind);

impl Drop for DestroyGuard {
  fn drop(&mut self) {
    unregister_org_destroy_hook(self.0);
  }
}

fn open_store(
  cluster: &MockCluster,
) -> Result<TiKvOrgStore<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(TiKvOrgStore::new(MockTiKvClient::new(
    cluster.clone(),
    codec,
  )))
}

async fn bind_only_pg(
  store: &TiKvOrgStore<MockTiKvClient>,
  source: u64,
  binding: u64,
  budget: TimeoutBudget,
) -> Result<OrgId, Box<dyn error::Error>> {
  let org = store.ensure_bound_org(source, binding, budget).await?;
  let mut meta = store.get_org(org, budget).await?.expect("bound org");
  meta.enabled_engine_set = EnabledEngineSet::NONE;
  meta.enabled_engine_set.insert(EngineKind::Pg);
  store.upsert_org(&meta, budget).await?;
  Ok(org)
}

#[test]
fn org_binding_is_unique_and_removed_with_the_org() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let old = store.ensure_bound_org(1, 7, budget).await?;
    let mut meta = store.get_org(old, budget).await?.expect("bound org");
    meta.name = "acme".into();
    store.upsert_org(&meta, budget).await?;
    assert_eq!(store.ensure_bound_org(1, 7, budget).await?, old);
    assert_eq!(store.lookup_bound_org(1, 7, budget).await?, Some(old));
    let sibling = store.ensure_bound_org(1, 8, budget).await?;
    assert_ne!(old, sibling);

    store.delete_org(old, budget).await?;
    assert_eq!(store.lookup_bound_org(1, 7, budget).await?, None);
    assert!(store.get_org(old, budget).await?.is_none());
    assert_eq!(store.lookup_bound_org(1, 8, budget).await?, Some(sibling));

    // Recreating the same org id must not resurrect the deleted binding.
    let mut reborn = meta.clone();
    reborn.org_id = old;
    reborn.name = "reborn".into();
    store.ensure_org(&reborn, budget).await?;
    assert_eq!(store.lookup_bound_org(1, 7, budget).await?, None);
    // An explicit re-bind creates a new organization identity.
    let fresh = store.ensure_bound_org(1, 7, budget).await?;
    assert_ne!(fresh, old);
    assert_eq!(store.lookup_bound_org(1, 7, budget).await?, Some(fresh));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn bootstrap_creates_only_the_system_org_and_ordinary_identity_is_stable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let req = EngineBootstrapReq {
      engine: EngineKind::Pg,
      org_name: "system",
      keyspace_id: KeyspaceId::new(2).expect("keyspace"),
      role_name: "sysadmin",
      role_oid: 10,
      role_scope: RoleScope::ClusterSuperuser,
      credential: AuthCredential::ScramSha256(b"system-verifier".to_vec()),
      can_create_db: true,
      can_create_role: true,
      timeout_ceiling: TimeoutCeiling::strict_multi_org(),
    };
    let system = bootstrap_default_engine(&store, &req, || false).await?;
    assert_eq!(system, seed_org_id("system"));
    assert_eq!(
      bootstrap_default_engine(&store, &req, || false).await?,
      system
    );
    assert_eq!(store.list_org_li(budget).await?.len(), 1);

    let ordinary = store.ensure_bound_org(9, 11, budget).await?;
    assert_ne!(ordinary, system);
    let mut meta = store.get_org(ordinary, budget).await?.expect("tenant");
    meta.name = "tenant".into();
    store.upsert_org(&meta, budget).await?;

    let reopened = open_store(&cluster)?;
    assert_eq!(reopened.ensure_bound_org(9, 11, budget).await?, ordinary);
    let role = OrgRole {
      org_id: ordinary,
      role_id: RoleId::new(5),
      user_id: None,
      engine: EngineKind::Pg,
      pg_oid: 0,
      name: "app".into(),
      credential: AuthCredential::ScramSha256(b"old-verifier".to_vec()),
      scope: RoleScope::OrgAdmin,
      allowed_db_id: None,
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    reopened.create_role(&role, budget).await?;
    let mut rotated = role.clone();
    rotated.credential = AuthCredential::ScramSha256(b"new-verifier".to_vec());
    reopened.alter_role(&rotated, budget).await?;
    assert_eq!(reopened.ensure_bound_org(9, 11, budget).await?, ordinary);
    assert_eq!(
      reopened.get_org(ordinary, budget).await?.map(|m| m.org_id),
      Some(ordinary)
    );
    assert_eq!(reopened.list_org_li(budget).await?.len(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn listing_distinguishes_unpublished_from_unavailable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let empty = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::Published, budget)
      .await?;
    assert!(empty.entry_li.is_empty());
    assert_eq!(empty.next_after, None);

    let engine = Engine::new(EngineKind::Pg);
    engine.interrupt.set(true);
    let req1 = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    assert!(matches!(
      store
        .create_db(req1, &engine, "pending", b"fixture", budget)
        .await,
      Err(Error::ProvisionPending)
    ));
    let all = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
      .await?;
    assert_eq!(all.entry_li.len(), 1);
    assert_eq!(all.entry_li[0].state, DbResourceState::Unpublished);
    assert_eq!(all.entry_li[0].resource.name.as_str(), "pending");
    assert_eq!(all.entry_li[0].resource.engine, EngineKind::Pg);
    assert_eq!(all.entry_li[0].resource.namespace, 0);
    assert!(all.entry_li[0].resource.retired_at.is_none());
    let published = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::Published, budget)
      .await?;
    assert!(published.entry_li.is_empty());

    engine.interrupt.set(false);
    let receipt = store
      .create_db(req1, &engine, "pending", b"fixture", budget)
      .await?;
    let resource = store
      .get_db_resource(org, receipt.resource.db_id, budget)
      .await?
      .expect("resource");
    assert_eq!(resource.generation, receipt.resource.reservation.token);
    let published = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::Published, budget)
      .await?;
    assert_eq!(published.entry_li.len(), 1);
    assert_eq!(published.entry_li[0].state, DbResourceState::Published);

    // Disabling the only enabled engine makes a published database temporarily
    // unavailable rather than missing.
    let mut meta = store.get_org(org, budget).await?.expect("org");
    meta.enabled_engine_set = EnabledEngineSet::NONE;
    store.upsert_org(&meta, budget).await?;
    let all = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
      .await?;
    assert_eq!(all.entry_li[0].state, DbResourceState::Unavailable);
    let published = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::Published, budget)
      .await?;
    assert!(published.entry_li.is_empty());
    meta.enabled_engine_set = EnabledEngineSet::NONE;
    meta.enabled_engine_set.insert(EngineKind::Pg);
    store.upsert_org(&meta, budget).await?;

    // Revoking the generated login is also temporarily unavailable, distinct
    // from the never-published state above.
    let mut role = store
      .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
      .await?
      .expect("role");
    role.can_login = false;
    store.alter_role(&role, budget).await?;
    let all = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
      .await?;
    assert_eq!(all.entry_li[0].state, DbResourceState::Unavailable);
    role.can_login = true;
    store.alter_role(&role, budget).await?;

    for (ticket, name) in [(2, "second"), (3, "third")] {
      store
        .create_db(
          DbRequest { ticket, ..req1 },
          &engine,
          name,
          b"fixture",
          budget,
        )
        .await?;
    }
    let page1 = store
      .list_db_resource_li(org, None, 2, DbResourceVisibility::Published, budget)
      .await?;
    assert_eq!(page1.entry_li.len(), 2);
    let cursor = page1.next_after.expect("more resources");
    let page2 = store
      .list_db_resource_li(
        org,
        Some(cursor),
        2,
        DbResourceVisibility::Published,
        budget,
      )
      .await?;
    assert_eq!(page2.entry_li.len(), 1);
    assert_eq!(page2.next_after, None);
    assert!(page1.entry_li[1].resource.db_id < page2.entry_li[0].resource.db_id);

    store.set_org_suspended(2, 42, true, budget).await?;
    let all = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
      .await?;
    assert!(
      all
        .entry_li
        .iter()
        .all(|entry| entry.state == DbResourceState::Unavailable)
    );
    store.set_org_suspended(2, 42, false, budget).await?;

    let expired = TimeoutBudget::new(Some(Instant::now() - Duration::from_secs(1)), None, None);
    assert!(matches!(
      store
        .list_db_resource_li(org, None, 10, DbResourceVisibility::All, expired)
        .await,
      Err(Error::Timeout(_))
    ));

    // Only PostgreSQL is enabled; Valkey provisioning is rejected.
    assert!(matches!(
      store
        .create_db(
          DbRequest { ticket: 9, ..req1 },
          &Engine::new(EngineKind::Valkey),
          "disabled",
          b"fixture",
          budget
        )
        .await,
      Err(Error::EngineDisabled { .. })
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn rename_swaps_unique_index_and_keeps_old_ticket_on_the_same_resource() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req1 = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let original = store
      .create_db(req1, &engine, "shop", b"fixture", budget)
      .await?;
    let db_id = original.resource.db_id;
    let generation = original.resource.reservation.token;
    let renamed = store
      .rename_db(
        DbRename {
          org_id: org,
          db_id,
          generation,
          old_name: "shop",
          new_name: "market",
        },
        budget,
      )
      .await?;
    assert_eq!(renamed.name.as_str(), "market");
    assert_eq!(renamed.db_id, db_id);
    assert_eq!(renamed.generation, generation);
    assert!(matches!(
      store
        .rename_db(
          DbRename {
            org_id: org,
            db_id,
            generation,
            old_name: "completely_wrong",
            new_name: "market",
          },
          budget,
        )
        .await,
      Err(Error::RequestConflict)
    ));
    let noop = store
      .rename_db(
        DbRename {
          org_id: org,
          db_id,
          generation,
          old_name: "market",
          new_name: "market",
        },
        budget,
      )
      .await?;
    assert_eq!(noop.name.as_str(), "market");

    let resource = store
      .get_db_resource(org, db_id, budget)
      .await?
      .expect("resource");
    assert_eq!(resource.name.as_str(), "market");
    let old_lookup = store.lookup_db(req1, budget).await?.expect("old receipt");
    assert_eq!(old_lookup.resource.db_id, db_id);
    assert_eq!(old_lookup.resource.user_id, original.resource.user_id);
    assert_eq!(old_lookup.resource.role_id, original.resource.role_id);
    assert_eq!(old_lookup.login, original.login);
    assert_eq!(old_lookup.resource.reservation.name.as_str(), "market");

    // Same-ticket replay validates the original parameters against the request
    // row even though the old display-name index was deleted.
    let replayed = store
      .create_db(req1, &engine, "shop", b"fixture", budget)
      .await?;
    assert_eq!(replayed.resource.db_id, db_id);
    assert_eq!(replayed.login, original.login);
    assert_eq!(replayed.resource.reservation.name.as_str(), "market");
    assert!(matches!(
      store
        .create_db(req1, &engine, "market", b"fixture", budget)
        .await,
      Err(Error::RequestConflict)
    ));
    assert!(matches!(
      store
        .rename_db(
          DbRename {
            org_id: org,
            db_id,
            generation,
            old_name: "shop",
            new_name: "other",
          },
          budget,
        )
        .await,
      Err(Error::RequestConflict)
    ));

    // Reusing the old name creates a distinct database and never steals the old
    // ticket's receipt.
    let req2 = DbRequest { ticket: 2, ..req1 };
    let recreated = store
      .create_db(req2, &engine, "shop", b"fixture", budget)
      .await?;
    assert_ne!(recreated.resource.db_id, db_id);
    let old_lookup = store.lookup_db(req1, budget).await?.expect("old receipt");
    assert_eq!(old_lookup.resource.db_id, db_id);
    assert_eq!(old_lookup.resource.reservation.name.as_str(), "market");
    let new_lookup = store.lookup_db(req2, budget).await?.expect("new receipt");
    assert_eq!(new_lookup.resource.db_id, recreated.resource.db_id);
    assert_eq!(new_lookup.resource.reservation.name.as_str(), "shop");
    assert!(matches!(
      store
        .rename_db(
          DbRename {
            org_id: org,
            db_id,
            generation,
            old_name: "market",
            new_name: "shop",
          },
          budget,
        )
        .await,
      Err(Error::DatabaseExists)
    ));
    assert!(matches!(
      store
        .rename_db(
          DbRename {
            org_id: org,
            db_id,
            generation: generation + 1,
            old_name: "market",
            new_name: "new",
          },
          budget,
        )
        .await,
      Err(Error::Retired)
    ));

    let reopened = open_store(&cluster)?;
    assert_eq!(
      reopened
        .lookup_db(req1, budget)
        .await?
        .map(|receipt| receipt.resource.reservation.name.to_string()),
      Some(String::from("market"))
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn concurrent_rename_and_create_have_only_one_winner() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req1 = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let original = store
      .create_db(req1, &engine, "shop", b"fixture", budget)
      .await?;
    let db_id = original.resource.db_id;
    let generation = original.resource.reservation.token;
    let req2 = DbRequest { ticket: 2, ..req1 };
    let (rename_res, create_res) = hio::join(
      store.rename_db(
        DbRename {
          org_id: org,
          db_id,
          generation,
          old_name: "shop",
          new_name: "market",
        },
        budget,
      ),
      store.create_db(req2, &engine, "market", b"fixture", budget),
    )
    .await;
    match (rename_res, create_res) {
      (Ok(renamed), Err(Error::DatabaseExists)) => {
        assert_eq!(renamed.name.as_str(), "market");
        let old = store.lookup_db(req1, budget).await?.expect("old receipt");
        assert_eq!(old.resource.db_id, db_id);
        assert_eq!(old.resource.reservation.name.as_str(), "market");
        assert_eq!(store.lookup_db(req2, budget).await?, None);
      }
      (Err(Error::DatabaseExists), Ok(created)) => {
        assert_ne!(created.resource.db_id, db_id);
        let old = store.lookup_db(req1, budget).await?.expect("old receipt");
        assert_eq!(old.resource.db_id, db_id);
        assert_eq!(old.resource.reservation.name.as_str(), "shop");
        let new = store.lookup_db(req2, budget).await?.expect("new receipt");
        assert_eq!(new.resource.db_id, created.resource.db_id);
      }
      result => panic!("unexpected rename/create race: {result:?}"),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_db_resumes_persisted_progress_after_failure_and_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req1 = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let receipt = store
      .create_db(req1, &engine, "shop", b"fixture", budget)
      .await?;
    let db_id = receipt.resource.db_id;
    let generation = receipt.resource.reservation.token;
    let handler = Rc::new(RetireHandler::new(3));
    handler.fail_cleanup_at.set(Some(2));
    register_db_retire_handler(EngineKind::Pg, Rc::clone(&handler));
    let _guard = RetireGuard(EngineKind::Pg);

    assert!(matches!(
      store.delete_db(org, db_id, generation, budget).await,
      Err(Error::DbRetire(_))
    ));
    assert_eq!(handler.prepare_cnt.get(), 1);
    assert_eq!(handler.cleanup_call_li.borrow().as_slice().len(), 2);
    assert!(
      handler
        .event_li
        .borrow()
        .first()
        .is_some_and(|event| event.starts_with("prepare:"))
    );
    let role = store
      .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
      .await?
      .expect("role");
    assert!(
      !role.can_login,
      "retirement must freeze login before cleanup"
    );
    let resource = store
      .get_db_resource(org, db_id, budget)
      .await?
      .expect("retiring resource");
    assert!(resource.is_retired());
    let task_li = store.pending_db_retire_li(budget).await?;
    assert_eq!(task_li.len(), 1);
    assert_eq!(task_li[0].phase, DbRetirePhase::Cleanup);
    assert_eq!(task_li[0].cursor, vec![1]);

    // Requests during reclaim are rejected or deduplicated against the same
    // generation task.
    assert!(matches!(
      store.lookup_db(req1, budget).await,
      Err(Error::Retired)
    ));
    assert!(matches!(
      store
        .create_db(
          DbRequest { ticket: 2, ..req1 },
          &engine,
          "shop",
          b"fixture",
          budget
        )
        .await,
      Err(Error::DatabaseExists)
    ));
    assert!(matches!(
      store.delete_db(org, db_id, generation, budget).await,
      Err(Error::DbRetire(_))
    ));
    assert_eq!(store.pending_db_retire_li(budget).await?.len(), 1);
    assert_eq!(handler.prepare_cnt.get(), 1);

    // Simulate a process restart with a fresh store and handler on the same
    // durable state.
    let restarted_handler = Rc::new(RetireHandler::new(3));
    register_db_retire_handler(EngineKind::Pg, Rc::clone(&restarted_handler));
    let reopened = open_store(&cluster)?;
    assert_eq!(reopened.resume_db_retire(budget).await?, 1);
    assert!(reopened.pending_db_retire_li(budget).await?.is_empty());
    assert!(
      reopened
        .get_db_resource(org, db_id, budget)
        .await?
        .is_none()
    );
    assert!(
      reopened
        .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
        .await?
        .is_none()
    );
    assert!(matches!(
      reopened.lookup_db(req1, budget).await,
      Err(Error::Retired)
    ));
    assert!(matches!(
      reopened
        .create_db(req1, &engine, "shop", b"fixture", budget)
        .await,
      Err(Error::Retired)
    ));
    assert_eq!(restarted_handler.cleanup_call_li.borrow()[0], vec![1]);
    let recreated = reopened
      .create_db(
        DbRequest { ticket: 3, ..req1 },
        &engine,
        "shop",
        b"fixture",
        budget,
      )
      .await?;
    assert_ne!(recreated.resource.db_id, db_id);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn delete_db_handles_interrupted_install_and_revoked_login() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req1 = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    engine.interrupt.set(true);
    assert!(matches!(
      store
        .create_db(req1, &engine, "half", b"fixture", budget)
        .await,
      Err(Error::ProvisionPending)
    ));
    let pending = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
      .await?;
    assert_eq!(pending.entry_li.len(), 1);
    assert_eq!(pending.entry_li[0].state, DbResourceState::Unpublished);
    let db_id = pending.entry_li[0].resource.db_id;
    let generation = pending.entry_li[0].resource.generation;

    let handler = Rc::new(RetireHandler::new(1));
    register_db_retire_handler(EngineKind::Pg, Rc::clone(&handler));
    let _guard = RetireGuard(EngineKind::Pg);
    store.delete_db(org, db_id, generation, budget).await?;
    assert!(store.pending_db_retire_li(budget).await?.is_empty());
    assert!(
      store
        .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
        .await?
        .entry_li
        .is_empty()
    );
    assert!(matches!(
      store.lookup_db(req1, budget).await,
      Err(Error::Retired)
    ));

    engine.interrupt.set(false);
    let req2 = DbRequest { ticket: 2, ..req1 };
    let receipt = store
      .create_db(req2, &engine, "live", b"fixture", budget)
      .await?;
    let mut role = store
      .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget)
      .await?
      .expect("role");
    role.can_login = false;
    store.alter_role(&role, budget).await?;
    let all = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
      .await?;
    assert_eq!(all.entry_li.len(), 1);
    assert_eq!(all.entry_li[0].state, DbResourceState::Unavailable);
    store
      .delete_db(
        org,
        receipt.resource.db_id,
        receipt.resource.reservation.token,
        budget,
      )
      .await?;
    assert!(matches!(
      store.lookup_db(req2, budget).await,
      Err(Error::Retired)
    ));
    assert!(
      store
        .list_db_resource_li(org, None, 10, DbResourceVisibility::All, budget)
        .await?
        .entry_li
        .is_empty()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn suspend_last_drop_and_engine_disable_do_not_drop_the_org() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let destroy = Rc::new(DestroyHandler::new());
    register_org_destroy_handler(EngineKind::Pg, Rc::clone(&destroy));
    let _destroy_guard = DestroyGuard(EngineKind::Pg);

    store.set_org_suspended(2, 42, true, budget).await?;
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    assert!(store.get_org_destroy_task(org, budget).await?.is_none());
    assert_eq!(destroy.prepare_cnt.get(), 0);
    assert!(store.get_org(org, budget).await?.is_some());
    store.set_org_suspended(2, 42, false, budget).await?;
    assert!(store.get_org_destroy_task(org, budget).await?.is_none());
    assert_eq!(destroy.prepare_cnt.get(), 0);

    let engine = Engine::new(EngineKind::Pg);
    let req = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let receipt = store
      .create_db(req, &engine, "shop", b"fixture", budget)
      .await?;
    assert_eq!(
      store.org_of_db(receipt.resource.db_id, budget).await?,
      Some(org)
    );
    assert_eq!(
      store.org_of_user(receipt.resource.user_id, budget).await?,
      Some(org)
    );
    let entry = store
      .get_db_resource_entry(org, receipt.resource.db_id, budget)
      .await?
      .expect("db entry");
    assert_eq!(entry.state, DbResourceState::Published);
    let (standalone, _) = store.create_user(org, "standalone", None, budget).await?;
    assert_eq!(
      store.org_of_user(standalone.user_id, budget).await?,
      Some(org)
    );
    store.delete_user(org, standalone.user_id, budget).await?;
    assert_eq!(store.org_of_user(standalone.user_id, budget).await?, None);
    let retire = Rc::new(RetireHandler::new(1));
    register_db_retire_handler(EngineKind::Pg, Rc::clone(&retire));
    let _retire_guard = RetireGuard(EngineKind::Pg);
    store
      .delete_db(
        org,
        receipt.resource.db_id,
        receipt.resource.reservation.token,
        budget,
      )
      .await?;
    assert_eq!(store.org_of_db(receipt.resource.db_id, budget).await?, None);
    assert_eq!(
      store.org_of_user(receipt.resource.user_id, budget).await?,
      None
    );
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    assert!(store.get_org(org, budget).await?.is_some());

    let (second_user, _) = store.create_user(org, "cleanup_user", None, budget).await?;
    assert_eq!(
      store.org_of_user(second_user.user_id, budget).await?,
      Some(org)
    );
    let mut meta = store.get_org(org, budget).await?.expect("org");
    meta.enabled_engine_set = EnabledEngineSet::NONE;
    store.upsert_org(&meta, budget).await?;
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    assert!(store.get_org(org, budget).await?.is_some());

    store.delete_org(org, budget).await?;
    assert_eq!(store.org_of_user(second_user.user_id, budget).await?, None);
    assert_eq!(destroy.prepare_cnt.get(), 1);
    assert_eq!(destroy.finish_cnt.get(), 1);
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    assert!(store.get_org(org, budget).await?.is_none());
    assert_eq!(store.lookup_bound_org(2, 42, budget).await?, None);
    assert!(matches!(
      store.lookup_db(req, budget).await,
      Err(Error::UnknownOrg)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn billing_resource_pages_join_reservations_and_include_retiring_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let mut meta = store.get_org(org, budget).await?.expect("org");
    meta.name = "acme".into();
    store.upsert_org(&meta, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req1 = DbRequest {
      source: 2,
      binding: 42,
      namespace: 7,
      ticket: 1,
    };
    let first = store
      .create_db(req1, &engine, "shop", b"fixture", budget)
      .await?;
    let second = store
      .create_db(
        DbRequest { ticket: 2, ..req1 },
        &engine,
        "market",
        b"fixture",
        budget,
      )
      .await?;
    let other_org = bind_only_pg(&store, 3, 43, budget).await?;
    let third = store
      .create_db(
        DbRequest {
          source: 3,
          binding: 43,
          namespace: 8,
          ticket: 3,
        },
        &engine,
        "other",
        b"fixture",
        budget,
      )
      .await?;

    // An unpublished install row never appears in the billing directory.
    engine.interrupt.set(true);
    assert!(matches!(
      store
        .create_db(
          DbRequest { ticket: 9, ..req1 },
          &engine,
          "pending",
          b"fixture",
          budget
        )
        .await,
      Err(Error::ProvisionPending)
    ));
    engine.interrupt.set(false);

    // Retiring one database keeps its row visible with the retired marker.
    let handler = Rc::new(RetireHandler::new(3));
    handler.fail_cleanup_at.set(Some(2));
    register_db_retire_handler(EngineKind::Pg, Rc::clone(&handler));
    let _guard = RetireGuard(EngineKind::Pg);
    assert!(matches!(
      store
        .delete_db(
          org,
          second.resource.db_id,
          second.resource.reservation.token,
          budget
        )
        .await,
      Err(Error::DbRetire(_))
    ));

    let mut cursor = None;
    let mut seen = Vec::new();
    loop {
      let page = store.list_billing_resource_li(cursor, 1, budget).await?;
      assert!(page.entry_li.len() <= 1);
      for entry in page.entry_li {
        seen.push(entry);
      }
      match page.next_after {
        Some(next) => cursor = Some(next),
        None => break,
      }
    }
    assert_eq!(seen.len(), 3);
    assert!(
      seen
        .windows(2)
        .all(|pair| { (pair[0].org_id, pair[0].db_id) < (pair[1].org_id, pair[1].db_id) })
    );
    let exact = store.list_billing_resource_li(None, 3, budget).await?;
    assert_eq!(exact.entry_li.len(), 3);
    assert_eq!(exact.next_after, None);
    let shop = seen
      .iter()
      .find(|entry| entry.db_id == first.resource.db_id)
      .expect("shop entry");
    assert_eq!(shop.org_id, org);
    assert_eq!(shop.org_name.as_str(), "acme");
    assert_eq!(shop.engine, EngineKind::Pg);
    assert_eq!(shop.name.as_str(), "shop");
    assert_eq!(shop.namespace, 7);
    assert_eq!(shop.source, 2);
    assert_eq!(shop.binding, 42);
    assert_eq!(shop.ticket, 1);
    assert_eq!(shop.user_id, first.resource.user_id);
    assert_eq!(shop.role_id, first.resource.role_id);
    assert!(!shop.retired);
    let market = seen
      .iter()
      .find(|entry| entry.db_id == second.resource.db_id)
      .expect("market entry");
    assert!(market.retired);
    let other = seen
      .iter()
      .find(|entry| entry.db_id == third.resource.db_id)
      .expect("other entry");
    assert_eq!(other.org_id, other_org);
    assert_eq!(other.source, 3);
    assert_eq!(other.binding, 43);
    assert_eq!(other.namespace, 8);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn raw_binding_key(source: u64, binding: u64) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&((anydb_org::SYS_ORG as u64) ^ (1_u64 << 63)).to_be_bytes());
  key.extend_from_slice(b"_r");
  key.push(b'b');
  key.extend_from_slice(&source.to_be_bytes());
  key.extend_from_slice(&binding.to_be_bytes());
  key
}

fn rewrite_binding_row(
  cluster: &MockCluster,
  source: u64,
  binding: u64,
  value: Option<u64>,
) -> Result<(), Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let key = codec.pack_key(&raw_binding_key(source, binding));
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(
    vec![(key, value.map(|org| org.to_be_bytes().to_vec()))],
    start_ts,
    commit_ts,
    0,
  );
  Ok(())
}

#[test]
fn billing_directory_requires_matching_org_binding() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req = DbRequest {
      source: 2,
      binding: 42,
      namespace: 7,
      ticket: 1,
    };
    store
      .create_db(req, &engine, "shop", b"fixture", budget)
      .await?;
    assert_eq!(
      store
        .list_billing_resource_li(None, 10, budget)
        .await?
        .entry_li
        .len(),
      1
    );

    // A binding row pointing at another org rejects the directory page.
    rewrite_binding_row(&cluster, 2, 42, Some(org.get() + 1))?;
    assert!(matches!(
      store.list_billing_resource_li(None, 10, budget).await,
      Err(Error::CorruptValue)
    ));

    // A missing binding row also rejects the directory page.
    rewrite_binding_row(&cluster, 2, 42, None)?;
    assert!(matches!(
      store.list_billing_resource_li(None, 10, budget).await,
      Err(Error::CorruptKey)
    ));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn directory_pagination_ends_on_filtered_tail_and_reports_disabled_user() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let req = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let mut created = Vec::new();
    for (ticket, name) in [(1, "shop"), (2, "market"), (3, "other")] {
      created.push(
        store
          .create_db(DbRequest { ticket, ..req }, &engine, name, b"fixture", budget)
          .await?,
      );
    }
    let disabled = created.last().expect("third resource");
    store
      .set_user_disabled(org, disabled.resource.user_id, true, budget)
      .await?;
    let entry = store
      .get_db_resource_entry(org, disabled.resource.db_id, budget)
      .await?
      .expect("resource entry");
    assert_eq!(entry.state, DbResourceState::Unavailable);

    // The filtered tail must not emit a cursor past the last visible row.
    let published = store
      .list_db_resource_li(org, None, 10, DbResourceVisibility::Published, budget)
      .await?;
    assert_eq!(published.entry_li.len(), 2);
    assert_eq!(published.next_after, None);
    let exact = store
      .list_db_resource_li(org, None, 2, DbResourceVisibility::Published, budget)
      .await?;
    assert_eq!(exact.entry_li.len(), 2);
    assert_eq!(exact.next_after, None);
    let all = store
      .list_db_resource_li(org, None, 3, DbResourceVisibility::All, budget)
      .await?;
    assert_eq!(all.entry_li.len(), 3);
    assert_eq!(all.next_after, None);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
