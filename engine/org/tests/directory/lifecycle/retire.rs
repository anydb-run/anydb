//! Database retirement recovery, interrupted install and org drop isolation.

use core::cell::Cell;
use std::{error, rc::Rc};

use anydb_base::{EngineKind, OrgId, TimeoutBudget};
use anydb_engine_spi::OrgDestroySpi;
use anydb_kv_mock::spi::MockKvCluster;
use anydb_org::{
  DbRequest, DbResourceState, DbResourceVisibility, DbRetirePhase, EnabledEngineSet, Error,
  register_db_retire_handler, register_org_destroy_handler, unregister_db_retire_hook,
  unregister_org_destroy_hook,
};
use hio::MockRuntime;

use super::{Engine, RetireGuard, RetireHandler, TestResult, bind_only_pg, open_store};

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

struct DestroyGuard(EngineKind);

impl Drop for DestroyGuard {
  fn drop(&mut self) {
    unregister_org_destroy_hook(self.0);
  }
}

#[test]
fn delete_db_resumes_persisted_progress_after_failure_and_restart() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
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
    let cluster = MockKvCluster::new();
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
    let cluster = MockKvCluster::new();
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
fn retire_pages_are_cursor_bounded_and_missing_hook_stays_pending() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = open_store(&cluster)?;
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine::new(EngineKind::Pg);
    let mut db_li = Vec::new();
    for (idx, name) in ["retire_a", "retire_b", "retire_c"].into_iter().enumerate() {
      let receipt = store
        .create_db(
          DbRequest {
            source: 2,
            binding: 42,
            namespace: 0,
            ticket: u64::try_from(idx + 1)?,
          },
          &engine,
          name,
          b"fixture",
          budget,
        )
        .await?;
      db_li.push((receipt.resource.db_id, receipt.resource.reservation.token));
    }

    unregister_db_retire_hook(EngineKind::Pg);
    assert!(matches!(
      store.delete_db(org, db_li[0].0, db_li[0].1, budget).await,
      Err(Error::DbRetirePending { .. })
    ));
    let pending = store.pending_db_retire_li(budget).await?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].phase, DbRetirePhase::Prepare);

    let handler = Rc::new(RetireHandler::new(1));
    handler.fail_cleanup_at.set(Some(1));
    register_db_retire_handler(EngineKind::Pg, Rc::clone(&handler));
    let _guard = RetireGuard(EngineKind::Pg);
    for &(db_id, generation) in &db_li[1..] {
      assert!(
        store
          .delete_db(org, db_id, generation, budget)
          .await
          .is_err()
      );
    }

    let mut cursor = Vec::new();
    let mut seen = 0_usize;
    loop {
      let page = store.pending_db_retire_page(&cursor, 1, budget).await?;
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
