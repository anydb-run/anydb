//! Durable org destroy intent, frozen ownership and idempotent recovery.

use core::cell::{Cell, RefCell};
use std::{error, rc::Rc};

use anydb_base::{
  AuthCredential, EngineKind, MetaUsageCtx, MetaUsageDelta, OrgId, RoleId, RoleScope,
  TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::OrgDestroySpi;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KvErr, KvStore};
use anydb_org::{
  EnabledEngineSet, EngineAllocation, Error, OrgDestroyPhase, OrgDestroyStep, OrgDestroyTask,
  OrgLoader, OrgMeta, OrgMetaRecorder, OrgRole, OrgStore, register_org_destroy_handler,
  unregister_org_destroy_hook,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

use crate::support::fault_client::{FaultState, FaultStore};

mod recovery;

type TestResult = Result<(), Box<dyn error::Error>>;

struct TestHandler {
  token: Cell<u64>,
  fail_finish: Cell<bool>,
  fail_prepare: Cell<bool>,
  prepare_cnt: Cell<u32>,
  alloc_cnt: Cell<u32>,
  staged_token: Cell<Option<u64>>,
  prepare_token_li: RefCell<Vec<u64>>,
  finish_li: RefCell<Vec<(OrgId, u64)>>,
  inject_delete_state: RefCell<Option<FaultState>>,
  inject_after_prepare_state: RefCell<Option<FaultState>>,
}

impl TestHandler {
  fn new(token: u64) -> Self {
    Self {
      token: Cell::new(token),
      fail_finish: Cell::new(false),
      fail_prepare: Cell::new(false),
      prepare_cnt: Cell::new(0),
      alloc_cnt: Cell::new(0),
      staged_token: Cell::new(None),
      prepare_token_li: RefCell::new(Vec::new()),
      finish_li: RefCell::new(Vec::new()),
      inject_delete_state: RefCell::new(None),
      inject_after_prepare_state: RefCell::new(None),
    }
  }

  fn inject_delete_failure_once(&self, state: FaultState) {
    *self.inject_delete_state.borrow_mut() = Some(state);
  }

  fn inject_after_prepare_failure_once(&self, state: FaultState) {
    *self.inject_after_prepare_state.borrow_mut() = Some(state);
  }
}

impl OrgDestroySpi for TestHandler {
  type Error = String;

  async fn prepare_org_destroy(
    &self,
    _org_id: OrgId,
    _budget: TimeoutBudget,
  ) -> Result<u64, String> {
    self
      .prepare_cnt
      .set(self.prepare_cnt.get().saturating_add(1));
    if self.fail_prepare.get() {
      return Err(String::from("simulated prepare failure"));
    }
    let token = match self.staged_token.get() {
      Some(token) => token,
      None => {
        let token = self.token.get();
        self.staged_token.set(Some(token));
        self.alloc_cnt.set(self.alloc_cnt.get().saturating_add(1));
        token
      }
    };
    self.prepare_token_li.borrow_mut().push(token);
    if let Some(state) = self.inject_after_prepare_state.borrow_mut().take() {
      state.inject_next_commit_err(KvErr::Unavailable("simulated data not ready".into()));
    }
    Ok(token)
  }

  async fn finish_org_destroy(
    &self,
    org_id: OrgId,
    reclaim_token: u64,
    _budget: TimeoutBudget,
  ) -> Result<(), String> {
    if self.fail_finish.get() {
      return Err(String::from("simulated cleanup failure"));
    }
    if let Some(state) = self.inject_delete_state.borrow_mut().take() {
      state.inject_next_commit_err(KvErr::Unavailable("simulated data not ready".into()));
    }
    self.finish_li.borrow_mut().push((org_id, reclaim_token));
    Ok(())
  }
}

fn store() -> Result<OrgStore<FaultStore>, Box<dyn error::Error>> {
  let cluster = MockKvCluster::new();
  let state = FaultState::new();
  Ok(OrgStore::new(FaultStore::new(&cluster, "anydb", state)?))
}

fn open_store(
  cluster: &MockKvCluster,
  state: &FaultState,
) -> Result<OrgStore<FaultStore>, Box<dyn error::Error>> {
  Ok(OrgStore::new(FaultStore::new(
    cluster,
    "anydb",
    state.clone(),
  )?))
}

async fn seed_org<B, R>(store: &OrgStore<B, R>, org_id: OrgId, name: &str) -> TestResult
where
  B: KvStore + Clone + 'static,
  R: OrgMetaRecorder,
{
  let meta = OrgMeta {
    org_id,
    name: LocalHipStr::from(name),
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

fn assert_org_frozen(meta: &OrgMeta, org_id: OrgId) {
  assert!(meta.suspended);
  assert!(matches!(
    meta.check_engine(EngineKind::Valkey),
    Err(Error::EngineDisabled { org_id: id, .. }) if id == org_id
  ));
}

#[test]
fn drop_org_freezes_intent_and_finishes_cleanly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = store()?;
    let org = OrgId::new(7);
    seed_org(&store, org, "victim").await?;
    let handler = Rc::new(TestHandler::new(41));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    store.delete_org(org, TimeoutBudget::empty()).await?;
    assert!(
      store
        .load_by_id(org, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(handler.prepare_cnt.get(), 1);
    assert_eq!(*handler.finish_li.borrow(), vec![(org, 41)]);
    assert!(
      store
        .pending_destroy_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn begin_intent_freezes_and_resume_takes_over_before_first_engine_step() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let state = FaultState::new();
    let store = open_store(&cluster, &state)?;
    let org = OrgId::new(17);
    seed_org(&store, org, "frozen").await?;
    let before = store
      .get_org(org, TimeoutBudget::empty())
      .await?
      .expect("org");
    assert!(!before.suspended);
    assert!(before.check_engine(EngineKind::Valkey).is_ok());

    store.begin_org_destroy(org, TimeoutBudget::empty()).await?;
    let frozen = store
      .get_org(org, TimeoutBudget::empty())
      .await?
      .expect("org stays visible but frozen");
    assert_org_frozen(&frozen, org);
    let task = store
      .get_org_destroy_task(org, TimeoutBudget::empty())
      .await?
      .expect("durable intent");
    assert_eq!(
      task,
      OrgDestroyTask {
        org_id: org,
        name: LocalHipStr::from("frozen"),
        phase: OrgDestroyPhase::Intent,
        dbs_cleared: false,
        step_li: Vec::new(),
      }
    );
    assert!(matches!(
      store.ensure_org(&frozen, TimeoutBudget::empty()).await,
      Ok(meta) if meta.suspended
    ));

    // Simulated restart: a fresh store instance discovers the intent task.
    let reopened = open_store(&cluster, &state)?;
    let handler = Rc::new(TestHandler::new(52));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    assert_eq!(
      reopened.resume_org_destroy(TimeoutBudget::empty()).await?,
      1
    );
    assert_eq!(handler.prepare_cnt.get(), 1);
    assert_eq!(*handler.finish_li.borrow(), vec![(org, 52)]);
    assert!(
      reopened
        .load_by_id(org, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert!(
      reopened
        .pending_destroy_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pending_destroy_blocks_normal_resume_and_policy_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = store()?;
    let budget = TimeoutBudget::empty();
    let org = store.ensure_bound_org(2, 42, budget).await?;
    store
      .ensure_allocation(
        &EngineAllocation::new(org, EngineKind::Valkey, 3, 0),
        budget,
      )
      .await?;
    let handler = Rc::new(TestHandler::new(61));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));

    // Normal suspend and resume never create a destroy task or call engines.
    store.set_org_suspended(2, 42, true, budget).await?;
    assert!(!store.pending_org_destroy(org, budget).await?);
    assert_eq!(handler.prepare_cnt.get(), 0);
    store.set_org_suspended(2, 42, false, budget).await?;
    assert!(!store.pending_org_destroy(org, budget).await?);
    assert_eq!(handler.prepare_cnt.get(), 0);
    assert!(store.pending_destroy_li(budget).await?.is_empty());

    store.begin_org_destroy(org, budget).await?;
    assert!(matches!(
      store.set_org_suspended(2, 42, false, budget).await,
      Err(Error::OrgDestroyPending { .. })
    ));
    let meta = store.get_org(org, budget).await?.expect("org");
    assert_org_frozen(&meta, org);
    assert!(matches!(
      store.upsert_org(&meta, budget).await,
      Err(Error::OrgDestroyPending { .. })
    ));
    store.mark_org_destroy_dbs_cleared(org, budget).await?;
    assert_eq!(store.resume_org_destroy(budget).await?, 1);
    assert_eq!(handler.prepare_cnt.get(), 1);
    assert!(store.get_org(org, budget).await?.is_none());
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn failed_cleanup_keeps_pending_task_and_blocks_recreation_until_resume() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = store()?;
    let org = OrgId::new(9);
    seed_org(&store, org, "retry_org").await?;
    let handler = Rc::new(TestHandler::new(33));
    handler.fail_finish.set(true);
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    let err = store.delete_org(org, TimeoutBudget::empty()).await;
    assert!(err.is_err(), "the simulated cleanup failure must surface");
    assert!(
      store
        .load_by_id(org, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    let pending = store.pending_destroy_li(TimeoutBudget::empty()).await?;
    assert_eq!(
      pending,
      vec![OrgDestroyTask {
        org_id: org,
        name: LocalHipStr::from("retry_org"),
        phase: OrgDestroyPhase::DirectoryDeleted,
        dbs_cleared: false,
        step_li: vec![OrgDestroyStep {
          engine: EngineKind::Valkey,
          reclaim_token: 33,
        }],
      }]
    );
    assert_eq!(
      store
        .get_org_destroy_task(org, TimeoutBudget::empty())
        .await?
        .map(|task| task.step_li[0].reclaim_token),
      Some(33)
    );
    let meta = OrgMeta {
      org_id: org,
      name: LocalHipStr::from("retry_org"),
      enabled_engine_set: EnabledEngineSet::ALL,
      ..OrgMeta::default()
    };
    assert!(matches!(
      store.ensure_org(&meta, TimeoutBudget::empty()).await,
      Err(Error::OrgDestroyPending { org_id }) if org_id == org
    ));
    handler.fail_finish.set(false);
    assert_eq!(store.resume_org_destroy(TimeoutBudget::empty()).await?, 1);
    assert_eq!(handler.finish_li.borrow().as_slice(), &[(org, 33)]);
    assert!(
      store
        .pending_destroy_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    store.ensure_org(&meta, TimeoutBudget::empty()).await?;
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn offline_engine_record_blocks_recreation_until_resume_completes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = store()?;
    let org = OrgId::new(13);
    seed_org(&store, org, "offline_org").await?;
    unregister_org_destroy_hook(EngineKind::Valkey);
    assert!(matches!(
      store.delete_org(org, TimeoutBudget::empty()).await,
      Err(Error::OrgDestroyPending { org_id }) if org_id == org
    ));
    let pending = store.pending_destroy_li(TimeoutBudget::empty()).await?;
    assert_eq!(
      pending,
      vec![OrgDestroyTask {
        org_id: org,
        name: LocalHipStr::from("offline_org"),
        phase: OrgDestroyPhase::DirectoryDeleted,
        dbs_cleared: false,
        step_li: vec![OrgDestroyStep {
          engine: EngineKind::Valkey,
          reclaim_token: 0,
        }],
      }]
    );
    assert!(
      store
        .pending_org_destroy(org, TimeoutBudget::empty())
        .await?,
      "an offline engine task still must block recreating the same org id"
    );
    let meta = OrgMeta {
      org_id: org,
      name: LocalHipStr::from("offline_org"),
      enabled_engine_set: EnabledEngineSet::ALL,
      ..OrgMeta::default()
    };
    assert!(matches!(
      store.ensure_org(&meta, TimeoutBudget::empty()).await,
      Err(Error::OrgDestroyPending { org_id }) if org_id == org
    ));
    // Still offline: resume keeps the task frozen and reports pending.
    assert!(
      store
        .resume_org_destroy(TimeoutBudget::empty())
        .await
        .is_err()
    );
    assert!(
      store
        .pending_org_destroy(org, TimeoutBudget::empty())
        .await?
    );
    let handler = Rc::new(TestHandler::new(0));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    assert_eq!(store.resume_org_destroy(TimeoutBudget::empty()).await?, 1);
    assert_eq!(handler.finish_li.borrow().as_slice(), &[(org, 0)]);
    assert!(
      store
        .pending_destroy_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    assert!(
      !store
        .pending_org_destroy(org, TimeoutBudget::empty())
        .await?
    );
    store.ensure_org(&meta, TimeoutBudget::empty()).await?;
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn org_delete_after_role_and_user_conserve_metadata_usage() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let ctx = MetaUsageCtx::new();
    let store = OrgStore::with_meta_usage(cluster.scoped_by_name("anydb")?, ctx.clone());
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(19);
    seed_org(&store, org, "acct").await?;
    let role = OrgRole {
      org_id: org,
      role_id: RoleId::new(21),
      user_id: None,
      engine: EngineKind::Valkey,
      pg_oid: 0,
      name: "reader".into(),
      credential: AuthCredential::None,
      scope: RoleScope::OrgAdmin,
      allowed_db_id: None,
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::strict_multi_org(),
    };
    store.create_role(&role, budget).await?;
    store.create_user(org, "alice", None, budget).await?;
    let created = ctx.take().into_iter().map(|event| event.2).fold(
      MetaUsageDelta::default(),
      |mut sum, delta| {
        sum.add(delta);
        sum
      },
    );
    assert!(created.meta_byte_delta > 0);
    assert!(created.obj_cnt_delta > 0);
    let handler = Rc::new(TestHandler::new(63));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    store.delete_org(org, budget).await?;
    unregister_org_destroy_hook(EngineKind::Valkey);
    let total = ctx
      .take()
      .into_iter()
      .map(|event| event.2)
      .fold(created, |mut sum, delta| {
        sum.add(delta);
        sum
      });
    assert!(total.is_zero(), "unbalanced org metadata usage: {total:?}");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
