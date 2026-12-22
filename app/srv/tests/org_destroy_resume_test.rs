//! Startup recovery of durable org-destroy tasks with retry and PG wiring.

use anydb_org::Error;
mod support;

use core::cell::{Cell, RefCell};
use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_admin_core::{AdminIdentity, FrozenAdminSpi as _};
use anydb_base::{
  DatabaseId, EngineKind, LeaseOwnerId, OrgId, RoleId, RoleScope, TimeoutBudget, Tso,
};
use anydb_engine_spi::OrgDestroySpi;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_net::Shutdown;
use anydb_org::{
  DbResource, EnabledEngineSet, EngineAllocation, OrgDestroyPhase, OrgLoader, OrgMeta, OrgStore,
  db_resource_key, register_org_destroy_handler, unregister_org_destroy_hook,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  WriteCond, WriteItem,
};
use anydb_srv::{
  config,
  server::{
    self,
    pg::{GC_RECOVERY_IDLE_MAX, GC_RECOVERY_IDLE_MIN, next_gc_idle_delay, resume_org_destroy_loop},
  },
};
use clap_args::clap::Command;
use hio::{Runtime, spawn_local};
use hio_exec::{sleep, timeout};
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Clone)]
struct FailCommitStore {
  inner: ScopedMemKvStore,
  fail_commit: Rc<Cell<bool>>,
}

struct FailCommitTxn {
  inner: ScopedMemKvTxn,
  fail_commit: Rc<Cell<bool>>,
}

impl KvTxn for FailCommitTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }
  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }
  async fn scan(&self, range: &KeyRange, deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }
  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<Instant>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }
  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }

  async fn commit(self, deadline: Option<Instant>) -> KvResult<CommitRes> {
    if self.fail_commit.replace(false) {
      return Err(KvErr::Unavailable(Box::from("injected commit error")));
    }
    self.inner.commit(deadline).await
  }
}

impl KvStore for FailCommitStore {
  type Txn = FailCommitTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn write_batch(&self, batch: &[WriteItem], deadline: Option<Instant>) -> KvResult<HlcTs> {
    self.inner.write_batch(batch, deadline).await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<Instant>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn begin(&self, deadline: Option<Instant>) -> KvResult<Self::Txn> {
    Ok(FailCommitTxn {
      inner: self.inner.begin(deadline).await?,
      fail_commit: Rc::clone(&self.fail_commit),
    })
  }
}

struct StageHandler {
  token: Cell<u64>,
  fail_finish: Cell<bool>,
  prepare_cnt: Cell<u32>,
  finish_li: RefCell<Vec<(OrgId, u64)>>,
  arm_fail_commit: Cell<bool>,
  fail_commit: Rc<Cell<bool>>,
}

impl StageHandler {
  fn new(token: u64, fail_commit: Rc<Cell<bool>>) -> Self {
    Self {
      token: Cell::new(token),
      fail_finish: Cell::new(false),
      prepare_cnt: Cell::new(0),
      finish_li: RefCell::new(Vec::new()),
      arm_fail_commit: Cell::new(false),
      fail_commit,
    }
  }

  fn inject_delete_failure_once(&self) {
    self.arm_fail_commit.set(true);
  }
}

impl OrgDestroySpi for StageHandler {
  type Error = String;

  async fn prepare_org_destroy(
    &self,
    _org_id: OrgId,
    _budget: TimeoutBudget,
  ) -> Result<u64, String> {
    self
      .prepare_cnt
      .set(self.prepare_cnt.get().saturating_add(1));
    Ok(self.token.get())
  }

  async fn finish_org_destroy(
    &self,
    org_id: OrgId,
    reclaim_token: u64,
    _budget: TimeoutBudget,
  ) -> Result<(), String> {
    if self.fail_finish.get() {
      return Err(String::from("simulated engine cleanup failure"));
    }
    if self.arm_fail_commit.replace(false) {
      self.fail_commit.set(true);
    }
    self.finish_li.borrow_mut().push((org_id, reclaim_token));
    Ok(())
  }
}

/// Store handle and its failure switch, as returned by `open_store`.
type OpenedStore = Result<(OrgStore<FailCommitStore>, Rc<Cell<bool>>), Box<dyn error::Error>>;

fn open_store(cluster: &MockKvCluster) -> OpenedStore {
  let inner = cluster.scoped_by_name("anydb")?;
  let fail_commit = Rc::new(Cell::new(false));
  let store = FailCommitStore {
    inner,
    fail_commit: Rc::clone(&fail_commit),
  };
  Ok((OrgStore::new(store), fail_commit))
}

async fn seed_org(store: &OrgStore<FailCommitStore>, org_id: OrgId, name: &str) -> TestResult {
  let meta = OrgMeta {
    org_id,
    name: name.into(),
    enabled_engine_set: EnabledEngineSet::ALL,
    ..OrgMeta::default()
  };
  store.ensure_org(&meta, TimeoutBudget::empty()).await?;
  store
    .ensure_allocation(
      &EngineAllocation::new(org_id, EngineKind::Valkey, 3, 0),
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

async fn raw_put(cluster: &MockKvCluster, logical_key: &[u8], value: Vec<u8>) -> TestResult {
  let store = cluster.scoped_by_name("anydb")?;
  let mut txn = store.begin(None).await?;
  txn.put(logical_key.to_vec(), value)?;
  txn.commit(None).await?;
  Ok(())
}

fn assert_org_frozen(meta: &OrgMeta, org_id: OrgId) {
  assert!(meta.suspended);
  assert!(matches!(
    meta.check_engine(EngineKind::Valkey),
    Err(Error::EngineDisabled { org_id: id, .. }) if id == org_id
  ));
}

#[test]
fn gc_idle_backoff_grows_from_five_to_sixty_seconds() {
  assert_eq!(GC_RECOVERY_IDLE_MIN, Duration::from_secs(5));
  assert_eq!(GC_RECOVERY_IDLE_MAX, Duration::from_secs(60));
  let mut delay = GC_RECOVERY_IDLE_MIN;
  let mut seen = Vec::new();
  for _ in 0..8 {
    seen.push(delay);
    delay = next_gc_idle_delay(delay);
  }
  assert_eq!(
    seen,
    vec![
      Duration::from_secs(5),
      Duration::from_secs(10),
      Duration::from_secs(20),
      Duration::from_secs(40),
      Duration::from_secs(60),
      Duration::from_secs(60),
      Duration::from_secs(60),
      Duration::from_secs(60),
    ]
  );
}

#[test]
fn resume_loop_drains_intent_directory_and_reclaim_pending_stages() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (store, fail_commit) = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let handler = Rc::new(StageHandler::new(55, fail_commit));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));

    // Intent stage: only the durable intent exists.
    let intent_org = OrgId::new(101);
    seed_org(&store, intent_org, "intent_org").await?;
    store.begin_org_destroy(intent_org, budget).await?;
    assert_eq!(
      store
        .get_org_destroy_task(intent_org, budget)
        .await?
        .expect("intent task")
        .phase,
      OrgDestroyPhase::Intent
    );

    // DirectoryDeleted stage: cleanup failed after the directory commit.
    let dir_org = OrgId::new(102);
    seed_org(&store, dir_org, "dir_org").await?;
    handler.fail_finish.set(true);
    assert!(store.delete_org(dir_org, budget).await.is_err());
    handler.fail_finish.set(false);
    assert_eq!(
      store
        .get_org_destroy_task(dir_org, budget)
        .await?
        .expect("directory-deleted task")
        .phase,
      OrgDestroyPhase::DirectoryDeleted
    );

    // Reclaim-completed stage: the reclaim ran but the task delete failed.
    let reclaim_org = OrgId::new(103);
    seed_org(&store, reclaim_org, "reclaim_org").await?;
    handler.inject_delete_failure_once();
    assert!(store.delete_org(reclaim_org, budget).await.is_err());
    assert_eq!(
      store
        .get_org_destroy_task(reclaim_org, budget)
        .await?
        .expect("reclaim-completed task")
        .phase,
      OrgDestroyPhase::DirectoryDeleted
    );
    assert!(
      handler
        .finish_li
        .borrow()
        .iter()
        .any(|(id, _)| *id == reclaim_org)
    );

    let stop = Shutdown::new();
    resume_org_destroy_loop(
      store.clone(),
      &stop,
      Duration::from_millis(5),
      Duration::from_millis(20),
    )
    .await;
    unregister_org_destroy_hook(EngineKind::Valkey);
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    for org_id in [intent_org, dir_org, reclaim_org] {
      assert!(store.load_by_id(org_id, budget).await?.is_none());
    }
    assert!(handler.prepare_cnt.get() >= 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn resume_loop_retries_until_offline_engine_comes_online() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (store, fail_commit) = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(201);
    seed_org(&store, org, "offline_retry").await?;
    store.begin_org_destroy(org, budget).await?;
    unregister_org_destroy_hook(EngineKind::Valkey);

    let stop = Shutdown::new();
    let loop_store = store.clone();
    let loop_stop = stop.clone();
    let task = spawn_local(async move {
      resume_org_destroy_loop(
        loop_store,
        &loop_stop,
        Duration::from_millis(10),
        Duration::from_millis(40),
      )
      .await;
    });

    // With the engine offline the first pass advances to DirectoryDeleted but
    // keeps the task frozen awaiting cleanup.
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
      let task = store.get_org_destroy_task(org, budget).await?;
      if task
        .as_ref()
        .is_some_and(|task| task.phase == OrgDestroyPhase::DirectoryDeleted)
      {
        break;
      }
      assert!(
        Instant::now() < deadline,
        "resume did not reach DirectoryDeleted"
      );
      sleep(Duration::from_millis(5)).await;
    }
    assert!(store.pending_org_destroy(org, budget).await?);

    // Registering the engine hook lets a later backoff retry finish cleanup.
    let handler = Rc::new(StageHandler::new(88, fail_commit));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    let deadline = Instant::now() + Duration::from_secs(2);
    while store.pending_org_destroy(org, budget).await? {
      assert!(
        Instant::now() < deadline,
        "resume retry did not finish after the engine came online"
      );
      sleep(Duration::from_millis(5)).await;
    }
    timeout(Duration::from_secs(1), task)
      .await
      .map_err(|_| "resume loop did not exit after draining")?
      .map_err(|err| err.to_string())?;
    unregister_org_destroy_hook(EngineKind::Valkey);
    assert_eq!(
      handler.finish_li.borrow().as_slice(),
      &[(org, 0)],
      "an offline prepare must be reclaimed with the durable zero token"
    );
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn resume_loop_retries_cleanup_failure_after_backoff() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (store, fail_commit) = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(202);
    seed_org(&store, org, "flaky_engine").await?;
    let handler = Rc::new(StageHandler::new(91, fail_commit));
    handler.fail_finish.set(true);
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    assert!(store.delete_org(org, budget).await.is_err());

    let stop = Shutdown::new();
    let loop_store = store.clone();
    let loop_stop = stop.clone();
    let task = spawn_local(async move {
      resume_org_destroy_loop(
        loop_store,
        &loop_stop,
        Duration::from_millis(10),
        Duration::from_millis(30),
      )
      .await;
    });
    sleep(Duration::from_millis(35)).await;
    assert!(
      store.pending_org_destroy(org, budget).await?,
      "failed cleanup must stay blocked across retries"
    );
    handler.fail_finish.set(false);
    let deadline = Instant::now() + Duration::from_secs(2);
    while store.pending_org_destroy(org, budget).await? {
      assert!(Instant::now() < deadline, "backoff retry did not complete");
      sleep(Duration::from_millis(5)).await;
    }
    timeout(Duration::from_secs(1), task)
      .await
      .map_err(|_| "resume loop did not exit after draining")?
      .map_err(|err| err.to_string())?;
    unregister_org_destroy_hook(EngineKind::Valkey);
    assert_eq!(handler.finish_li.borrow().as_slice(), &[(org, 91)]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn resume_loop_keeps_incomplete_manifest_frozen_until_stop() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (store, fail_commit) = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(301);
    seed_org(&store, org, "incomplete").await?;
    let resource = DbResource {
      org_id: org,
      db_id: DatabaseId::new(9),
      namespace: 0,
      engine: EngineKind::Pg,
      name: "ghost".into(),
      generation: 1,
      retired_at: Some(Tso::new(1)),
    };
    raw_put(
      &cluster,
      &db_resource_key(org, DatabaseId::new(9)),
      resource.encode()?,
    )
    .await?;
    store.begin_org_destroy(org, budget).await?;
    let handler = Rc::new(StageHandler::new(99, fail_commit));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));

    let stop = Shutdown::new();
    let loop_store = store.clone();
    let loop_stop = stop.clone();
    let task = spawn_local(async move {
      resume_org_destroy_loop(
        loop_store,
        &loop_stop,
        Duration::from_millis(10),
        Duration::from_millis(30),
      )
      .await;
    });
    sleep(Duration::from_millis(80)).await;
    let frozen = store.get_org(org, budget).await?.expect("org stays frozen");
    assert_org_frozen(&frozen, org);
    let task_state = store
      .get_org_destroy_task(org, budget)
      .await?
      .expect("task stays pending");
    assert_eq!(task_state.phase, OrgDestroyPhase::Intent);
    assert!(!task_state.dbs_cleared);
    assert_eq!(handler.prepare_cnt.get(), 0);
    stop.trigger();
    timeout(Duration::from_secs(1), task)
      .await
      .map_err(|_| "resume loop ignored shutdown")?
      .map_err(|err| err.to_string())?;
    unregister_org_destroy_hook(EngineKind::Valkey);
    assert!(store.pending_org_destroy(org, budget).await?);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn normal_suspend_and_resume_do_not_trigger_destroy_recovery() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (store, fail_commit) = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let handler = Rc::new(StageHandler::new(44, fail_commit));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    let org = store.ensure_bound_org(2, 42, budget).await?;
    store
      .ensure_allocation(
        &EngineAllocation::new(org, EngineKind::Valkey, 3, 0),
        budget,
      )
      .await?;
    store.set_org_suspended(2, 42, true, budget).await?;
    store.set_org_suspended(2, 42, false, budget).await?;
    let stop = Shutdown::new();
    resume_org_destroy_loop(
      store.clone(),
      &stop,
      Duration::from_millis(5),
      Duration::from_millis(20),
    )
    .await;
    unregister_org_destroy_hook(EngineKind::Valkey);
    assert_eq!(handler.prepare_cnt.get(), 0);
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    assert!(store.get_org_destroy_task(org, budget).await?.is_none());
    assert!(store.get_org(org, budget).await?.is_some());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gc_lease_follower_does_not_scan_org_destroy_tasks() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
      "--valkey-enabled",
      "false",
      "--mariadb-enabled",
      "false",
      "--oracle-enabled",
      "false",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    let store = engine.org_store()?;
    let org = OrgId::new(4242);
    store
      .ensure_org(
        &OrgMeta {
          org_id: org,
          name: "deferred".into(),
          enabled_engine_set: EnabledEngineSet::ALL,
          ..OrgMeta::default()
        },
        TimeoutBudget::empty(),
      )
      .await?;
    store.begin_org_destroy(org, TimeoutBudget::empty()).await?;
    let keyspace_id = engine.probe().keyspace.id().get();
    let owner = LeaseOwnerId::new([7; 16]);
    let lease = engine
      .probe()
      .kv
      .acquire_gc_lease(keyspace_id, owner, 1, 120_000, TimeoutBudget::empty())
      .await?
      .ok_or("pre-acquired GC lease")?;
    let opener_cluster = cluster;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let serve = spawn_local(async move {
      server::serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });
    sleep(Duration::from_millis(250)).await;
    assert!(
      store
        .pending_org_destroy(org, TimeoutBudget::empty())
        .await?,
      "non-lease-holder must not scan or recover org destroy tasks"
    );
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    unregister_org_destroy_hook(EngineKind::Pg);
    engine
      .probe()
      .kv
      .release_gc_lease(
        keyspace_id,
        owner,
        lease.lease_epoch,
        TimeoutBudget::empty(),
      )
      .await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pg_startup_resumes_pending_destroy_task_and_drops_databases() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
      "--valkey-enabled",
      "false",
      "--mariadb-enabled",
      "false",
      "--oracle-enabled",
      "false",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let engine = instance.engine_handle();
    let (admin_org, _admin_db, _admin_role) = engine
      .seed("org_admin", "admin_db", "admin", Default::default())
      .await?;
    let (victim, victim_db, _victim_role) = engine
      .seed("org_victim", "victim_db", "victim", Default::default())
      .await?;
    let budget = TimeoutBudget::empty();
    let plane = engine.admin_plane();
    let plat = AdminIdentity {
      org_id: admin_org.org_id,
      org_name: String::from("sys"),
      role_id: RoleId::new(1),
      role_name: String::from("root"),
      user_id: None,
      scope: RoleScope::ClusterSuperuser,
      platform: true,
    };
    assert!(
      plane
        .freeze_account(&plat, "victim_login", victim.org_id, budget)
        .await?
    );
    let store = engine.org_store()?;
    store.begin_org_destroy(victim.org_id, budget).await?;
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim.org_id, victim_db.db_id, budget)
        .await?
        .is_some()
    );
    let opener_cluster = cluster;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let serve = spawn_local(async move {
      server::serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        support::NoModuleListener,
      )
      .await
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    while store.pending_org_destroy(victim.org_id, budget).await? {
      assert!(
        Instant::now() < deadline,
        "PG startup did not resume the pending org destroy task"
      );
      sleep(Duration::from_millis(10)).await;
    }
    stop.trigger();
    serve.await.map_err(|err| err.to_string())??;
    unregister_org_destroy_hook(EngineKind::Pg);
    assert!(store.load_by_id(victim.org_id, budget).await?.is_none());
    assert!(
      engine
        .probe()
        .kv
        .get_database(victim.org_id, victim_db.db_id, budget)
        .await?
        .is_none(),
      "PG startup recovery must drop the victim databases"
    );
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    assert_eq!(
      plane
        .get_frozen_org(&plat, "victim_login", victim.org_id, budget)
        .await?,
      None
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn org_destroy_pages_are_cursor_bounded() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let (store, _) = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    for idx in [301_u64, 302, 303] {
      let org = OrgId::new(idx);
      seed_org(&store, org, &format!("page_org_{idx}")).await?;
      store.begin_org_destroy(org, budget).await?;
    }
    let mut cursor = Vec::new();
    let mut seen = 0_usize;
    loop {
      let page = store.pending_destroy_page(&cursor, 1, budget).await?;
      assert!(page.task_li.len() <= 1);
      seen = seen.saturating_add(page.task_li.len());
      let Some(next) = page.next_cursor else {
        break;
      };
      assert_ne!(next, cursor);
      cursor = next;
    }
    assert_eq!(seen, 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
