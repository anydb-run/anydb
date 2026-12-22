//! Crash recovery, multi-engine retry, manifest checks and PG teardown tests.

use core::cell::{Cell, RefCell};
use std::{error, rc::Rc};

use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, Tso};
use anydb_engine_spi::OrgDestroySpi;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_org::{
  DbResource, EnabledEngineSet, EngineAllocation, Error, OrgDestroyPhase, OrgDestroyStep,
  OrgLoader, OrgMeta, OrgStore, db_resource_key, register_org_destroy_handler,
  unregister_org_destroy_hook,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

use super::{TestHandler, TestResult, assert_org_frozen, open_store, seed_org};
use crate::support::fault_client::{FaultState, FaultStore};

struct PgDropHandler {
  store: OrgStore<FaultStore>,
  fail_prepare: Cell<bool>,
  seen_cleared: RefCell<Vec<bool>>,
}

impl PgDropHandler {
  fn new(store: OrgStore<FaultStore>) -> Self {
    Self {
      store,
      fail_prepare: Cell::new(false),
      seen_cleared: RefCell::new(Vec::new()),
    }
  }
}

impl OrgDestroySpi for PgDropHandler {
  type Error = String;

  async fn prepare_org_destroy(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<u64, String> {
    let task = self
      .store
      .get_org_destroy_task(org_id, budget)
      .await
      .map_err(|err| err.to_string())?
      .ok_or_else(|| String::from("missing org destroy task"))?;
    self.seen_cleared.borrow_mut().push(task.dbs_cleared);
    if task.dbs_cleared {
      return Err(String::from(
        "pg database teardown must not be skipped by a direct delete_org",
      ));
    }
    if self.fail_prepare.get() {
      return Err(String::from("simulated pg database teardown failure"));
    }
    self
      .store
      .mark_org_destroy_dbs_cleared(org_id, budget)
      .await
      .map_err(|err| err.to_string())?;
    Ok(77)
  }

  async fn finish_org_destroy(
    &self,
    _org_id: OrgId,
    _reclaim_token: u64,
    _budget: TimeoutBudget,
  ) -> Result<(), String> {
    Ok(())
  }
}

async fn raw_put(cluster: &MockKvCluster, logical_key: &[u8], value: Vec<u8>) -> TestResult {
  let kv = cluster.scoped_by_name("anydb")?;
  kv.write_batch(
    &[WriteItem {
      key: logical_key.to_vec(),
      op: WriteOp::Put(value),
      cond: WriteCond::None,
    }],
    None,
  )
  .await?;
  Ok(())
}

#[test]
fn crash_after_prepare_commit_resumes_same_token_once() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let state = FaultState::new();
    let store = open_store(&cluster, &state)?;
    let org = OrgId::new(21);
    seed_org(&store, org, "retry_tx").await?;
    let handler = Rc::new(TestHandler::new(67));
    handler.inject_after_prepare_failure_once(state.clone());
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    let err = store.delete_org(org, TimeoutBudget::empty()).await;
    assert!(
      err.is_err(),
      "the directory transaction must fail after prepare"
    );
    assert_eq!(handler.prepare_cnt.get(), 1);
    assert!(
      store
        .load_by_id(org, TimeoutBudget::empty())
        .await?
        .is_some()
    );
    let task = store
      .get_org_destroy_task(org, TimeoutBudget::empty())
      .await?
      .expect("intent remains durable across the failed directory transaction");
    assert_eq!(task.phase, OrgDestroyPhase::Intent);
    assert!(task.step_li.is_empty(), "tokens commit with the directory");

    // A restarted runtime discovers and takes over the same intent.
    let reopened = open_store(&cluster, &state)?;
    assert_eq!(
      reopened.resume_org_destroy(TimeoutBudget::empty()).await?,
      1
    );
    assert_eq!(handler.prepare_cnt.get(), 2);
    assert_eq!(handler.alloc_cnt.get(), 1);
    assert_eq!(handler.prepare_token_li.borrow().as_slice(), &[67, 67]);
    assert_eq!(handler.finish_li.borrow().as_slice(), &[(org, 67)]);
    assert!(
      reopened
        .pending_destroy_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    assert!(
      reopened
        .load_by_id(org, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn directory_transaction_failure_finishes_on_resume_without_delete_command() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let state = FaultState::new();
    let store = open_store(&cluster, &state)?;
    let org = OrgId::new(22);
    seed_org(&store, org, "dir_fail").await?;
    let handler = Rc::new(TestHandler::new(71));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    store.begin_org_destroy(org, TimeoutBudget::empty()).await?;
    store
      .mark_org_destroy_dbs_cleared(org, TimeoutBudget::empty())
      .await?;
    state.inject_next_commit_err(KvErr::Unavailable("simulated data not ready".into()));
    assert!(store.delete_org(org, TimeoutBudget::empty()).await.is_err());
    let task = store
      .get_org_destroy_task(org, TimeoutBudget::empty())
      .await?
      .expect("failed directory transaction keeps the intent");
    assert_eq!(task.phase, OrgDestroyPhase::Intent);
    assert!(
      task.dbs_cleared,
      "delete_org on an existing task must not rewind dbs_cleared"
    );
    assert!(store.get_org(org, TimeoutBudget::empty()).await?.is_some());
    assert_eq!(handler.prepare_cnt.get(), 1);

    let reopened = open_store(&cluster, &state)?;
    assert_eq!(
      reopened.resume_org_destroy(TimeoutBudget::empty()).await?,
      1
    );
    assert_eq!(handler.prepare_token_li.borrow().as_slice(), &[71, 71]);
    assert_eq!(handler.alloc_cnt.get(), 1);
    assert!(
      reopened
        .get_org(org, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn crash_after_directory_delete_finishes_on_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let state = FaultState::new();
    let store = open_store(&cluster, &state)?;
    let org = OrgId::new(23);
    seed_org(&store, org, "retry_finish").await?;
    let handler = Rc::new(TestHandler::new(12));
    handler.fail_finish.set(true);
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    assert!(store.delete_org(org, TimeoutBudget::empty()).await.is_err());
    assert!(
      store
        .load_by_id(org, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    let task = store
      .get_org_destroy_task(org, TimeoutBudget::empty())
      .await?
      .expect("directory-deleted task awaits cleanup");
    assert_eq!(task.phase, OrgDestroyPhase::DirectoryDeleted);
    handler.fail_finish.set(false);
    let reopened = open_store(&cluster, &state)?;
    assert_eq!(
      reopened.resume_org_destroy(TimeoutBudget::empty()).await?,
      1
    );
    assert_eq!(handler.finish_li.borrow().as_slice(), &[(org, 12)]);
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
fn crash_after_reclaim_before_task_delete_resumes_idempotently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let state = FaultState::new();
    let store = open_store(&cluster, &state)?;
    let org = OrgId::new(24);
    seed_org(&store, org, "progress_rest").await?;
    let handler = Rc::new(TestHandler::new(81));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    handler.inject_delete_failure_once(state.clone());
    assert!(store.delete_org(org, TimeoutBudget::empty()).await.is_err());
    assert_eq!(handler.finish_li.borrow().as_slice(), &[(org, 81)]);
    let task = store
      .get_org_destroy_task(org, TimeoutBudget::empty())
      .await?
      .expect("completed cleanup keeps its task until the delete commits");
    assert_eq!(task.phase, OrgDestroyPhase::DirectoryDeleted);
    let reopened = open_store(&cluster, &state)?;
    assert_eq!(
      reopened.resume_org_destroy(TimeoutBudget::empty()).await?,
      1
    );
    assert_eq!(
      handler.finish_li.borrow().as_slice(),
      &[(org, 81), (org, 81)]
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
fn multi_engine_task_delete_failure_keeps_progress_and_retries_idempotently() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let state = FaultState::new();
    let store = open_store(&cluster, &state)?;
    let org = OrgId::new(25);
    seed_org(&store, org, "multi_engine").await?;
    store
      .ensure_allocation(
        &EngineAllocation::new(org, EngineKind::Pg, 2, 0),
        TimeoutBudget::empty(),
      )
      .await?;
    let pg = Rc::new(TestHandler::new(71));
    let valkey = Rc::new(TestHandler::new(72));
    pg.inject_delete_failure_once(state);
    register_org_destroy_handler(EngineKind::Pg, Rc::clone(&pg));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&valkey));
    let err = store.delete_org(org, TimeoutBudget::empty()).await;
    assert!(err.is_err(), "the task delete failure must surface");
    assert!(
      store
        .load_by_id(org, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    assert_eq!(valkey.finish_li.borrow().as_slice(), &[(org, 72)]);
    let pending = store.pending_destroy_li(TimeoutBudget::empty()).await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(
      pending[0].step_li,
      vec![
        OrgDestroyStep {
          engine: EngineKind::Pg,
          reclaim_token: 71,
        },
        OrgDestroyStep {
          engine: EngineKind::Valkey,
          reclaim_token: 72,
        },
      ]
    );
    store.delete_org(org, TimeoutBudget::empty()).await?;
    assert_eq!(pg.finish_li.borrow().as_slice(), &[(org, 71), (org, 71)]);
    assert_eq!(
      valkey.finish_li.borrow().as_slice(),
      &[(org, 72), (org, 72)]
    );
    assert!(
      store
        .pending_destroy_li(TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    unregister_org_destroy_hook(EngineKind::Pg);
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn incomplete_manifest_keeps_org_frozen_and_pending() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = open_store(&cluster, &FaultState::new())?;
    let org = OrgId::new(31);
    seed_org(&store, org, "incomplete").await?;
    let resource = DbResource {
      org_id: org,
      db_id: DatabaseId::new(9),
      namespace: 0,
      engine: EngineKind::Pg,
      name: LocalHipStr::from("ghost"),
      generation: 1,
      retired_at: Some(Tso::new(1)),
    };
    raw_put(
      &cluster,
      &db_resource_key(org, DatabaseId::new(9)),
      resource.encode()?,
    )
    .await?;
    let handler = Rc::new(TestHandler::new(91));
    register_org_destroy_handler(EngineKind::Pg, Rc::clone(&handler));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&handler));
    assert!(matches!(
      store.delete_org(org, TimeoutBudget::empty()).await,
      Err(Error::OrgDestroy(_))
    ));
    assert_eq!(
      handler.prepare_cnt.get(),
      0,
      "an incomplete manifest must fail before touching engines"
    );
    let meta = store
      .get_org(org, TimeoutBudget::empty())
      .await?
      .expect("org");
    assert_org_frozen(&meta, org);
    let task = store
      .get_org_destroy_task(org, TimeoutBudget::empty())
      .await?
      .expect("task stays pending");
    assert_eq!(task.phase, OrgDestroyPhase::Intent);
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
    unregister_org_destroy_hook(EngineKind::Pg);
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn direct_delete_org_runs_pg_database_cleanup_before_success() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = open_store(&cluster, &FaultState::new())?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(27);
    seed_org(&store, org, "pg_direct").await?;
    store
      .ensure_allocation(&EngineAllocation::new(org, EngineKind::Pg, 2, 0), budget)
      .await?;
    let pg = Rc::new(PgDropHandler::new(store.clone()));
    let valkey = Rc::new(TestHandler::new(63));
    register_org_destroy_handler(EngineKind::Pg, Rc::clone(&pg));
    register_org_destroy_handler(EngineKind::Valkey, Rc::clone(&valkey));
    let result = store.delete_org(org, budget).await;
    unregister_org_destroy_hook(EngineKind::Pg);
    unregister_org_destroy_hook(EngineKind::Valkey);
    result?;
    assert_eq!(
      pg.seen_cleared.borrow().as_slice(),
      &[false],
      "direct delete_org must leave dbs_cleared false until PG teardown runs"
    );
    assert_eq!(valkey.finish_li.borrow().as_slice(), &[(org, 63)]);
    assert!(store.load_by_id(org, budget).await?.is_none());
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn direct_delete_org_pg_failure_blocks_same_name_reuse_until_resume() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = open_store(&cluster, &FaultState::new())?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(28);
    seed_org(&store, org, "reused").await?;
    store
      .ensure_allocation(&EngineAllocation::new(org, EngineKind::Pg, 2, 0), budget)
      .await?;
    let pg = Rc::new(PgDropHandler::new(store.clone()));
    pg.fail_prepare.set(true);
    register_org_destroy_handler(EngineKind::Pg, Rc::clone(&pg));
    register_org_destroy_handler(EngineKind::Valkey, Rc::new(TestHandler::new(64)));

    let err = store.delete_org(org, budget).await;
    assert!(err.is_err(), "a failed PG teardown must not report success");
    assert_eq!(pg.seen_cleared.borrow().as_slice(), &[false]);
    let task = store
      .get_org_destroy_task(org, budget)
      .await?
      .expect("pg failure keeps the intent durable");
    assert_eq!(task.phase, OrgDestroyPhase::Intent);
    assert!(!task.dbs_cleared);
    assert!(
      store.pending_org_destroy(org, budget).await?,
      "the pending task must keep blocking recreation"
    );
    let frozen = store.get_org(org, budget).await?.expect("org stays frozen");
    assert_org_frozen(&frozen, org);
    let fresh = OrgMeta {
      org_id: OrgId::new(29),
      name: LocalHipStr::from("reused"),
      enabled_engine_set: EnabledEngineSet::ALL,
      ..OrgMeta::default()
    };
    assert!(matches!(
      store.ensure_org(&fresh, budget).await,
      Err(Error::OrgNameTaken { .. })
    ));

    pg.fail_prepare.set(false);
    assert_eq!(store.resume_org_destroy(budget).await?, 1);
    assert_eq!(pg.seen_cleared.borrow().as_slice(), &[false, false]);
    assert!(store.load_by_id(org, budget).await?.is_none());
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    store.ensure_org(&fresh, budget).await?;
    assert_eq!(
      store
        .get_org(fresh.org_id, budget)
        .await?
        .expect("recreated org")
        .name
        .as_str(),
      "reused"
    );
    assert!(
      store.load_by_id(org, budget).await?.is_none(),
      "the rebuilt name must not reuse the old org identity"
    );
    unregister_org_destroy_hook(EngineKind::Pg);
    unregister_org_destroy_hook(EngineKind::Valkey);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
