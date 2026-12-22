//! Bounded database-retirement directory cleanup.

use std::{error, rc::Rc};

use anydb_base::{AuthCredential, DatabaseId, EngineKind, OrgId, PrefixRange, TimeoutBudget, UserId};
use anydb_catalog::table_prefix_with;
use anydb_kv_mock::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_kv_spi::{KeyRange, KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_org::{
  DbCleanupBatch, DbEngine, DbInstall, DbRequest, DbRetirePhase, DbRetireSpi, DbRetireTarget,
  DbRetireTask, EnabledEngineSet, InstallFuture, OrgStore, Result as OrgResult, SYS_ORG,
  db_resource_key, db_retire_key, grant_db_prefix, grant_key, grant_rev_key, grant_rev_org_prefix,
  register_db_retire_handler, unregister_db_retire_hook,
};
use anydb_tuple::ID_LEN;
use hio::MockRuntime;

use crate::support::fault_client::{FaultState, FaultStore};

type TestResult = Result<(), Box<dyn error::Error>>;

const BATCH_ROWS: usize = 64;
const BOUNDED_MUTATIONS: usize = BATCH_ROWS * 2 + 2;
const GRANT_CNT: u64 = 150;
const TICKET_CNT: u64 = 150;

struct Engine;

impl DbEngine for Engine {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    3
  }

  fn credential(&self, raw: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ScramSha256(raw.to_vec()))
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

struct RetireHandler;

impl DbRetireSpi for RetireHandler {
  type Error = String;

  async fn prepare_db_retire(
    &self,
    _target: DbRetireTarget,
    _budget: TimeoutBudget,
  ) -> Result<(), Self::Error> {
    Ok(())
  }

  async fn cleanup_db_batch(
    &self,
    _target: DbRetireTarget,
    _cursor: &[u8],
    _budget: TimeoutBudget,
  ) -> Result<DbCleanupBatch, Self::Error> {
    Ok(DbCleanupBatch {
      cursor: Vec::new(),
      done: true,
    })
  }
}

struct RetireGuard;

impl Drop for RetireGuard {
  fn drop(&mut self) {
    unregister_db_retire_hook(EngineKind::Pg);
  }
}

async fn raw_put(
  client: &ScopedMemKvStore,
  key: &[u8],
  value: Vec<u8>,
) -> TestResult {
  client
    .write_batch(
      &[WriteItem {
        key: key.to_vec(),
        op: WriteOp::Put(value),
        cond: WriteCond::None,
      }],
      None,
    )
    .await?;
  Ok(())
}

async fn count_prefix(
  client: &ScopedMemKvStore,
  prefix: &[u8],
) -> Result<usize, Box<dyn error::Error>> {
  let end = PrefixRange::new(prefix)
    .end()
    .map(<[u8]>::to_vec)
    .unwrap_or_default();
  Ok(
    client
      .scan(&KeyRange::forward(prefix.to_vec(), end, usize::MAX), None, None)
      .await?
      .len(),
  )
}

fn db_request_org_prefix(org: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN);
  out.push(b'q');
  out.extend_from_slice(&org.get().to_be_bytes());
  out
}

fn db_request_key(org: OrgId, source: u64, namespace: u64, ticket: u64) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_ORG, 1 + ID_LEN * 4);
  out.push(b'q');
  out.extend_from_slice(&org.get().to_be_bytes());
  out.extend_from_slice(&source.to_be_bytes());
  out.extend_from_slice(&namespace.to_be_bytes());
  out.extend_from_slice(&ticket.to_be_bytes());
  out
}

async fn bind_only_pg(
  store: &OrgStore<FaultStore>,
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
fn r10k24_retire_batches_grants_and_tickets_before_resource_delete() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw = cluster.scoped_by_name("anydb")?;
    let state = FaultState::new();
    let store = OrgStore::new(FaultStore::new(&cluster, "anydb", state.clone())?);
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine;
    let req = DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    };
    let receipt = store
      .create_db(req, &engine, "shop", b"fixture", budget)
      .await?;
    let db_id = receipt.resource.db_id;
    let generation = receipt.resource.reservation.token;
    let resource_key = db_resource_key(org, db_id);
    state.track_scan_prefix(db_request_org_prefix(org));

    for idx in 0..GRANT_CNT {
      let user_id = UserId::new(2000 + idx);
      raw_put(&raw, &grant_key(org, db_id, user_id), Vec::new()).await?;
      raw_put(&raw, &grant_rev_key(org, user_id, db_id), Vec::new()).await?;
    }
    for idx in 0..TICKET_CNT {
      raw_put(&raw, &db_request_key(org, 2, 0, 1000 + idx), vec![0]).await?;
    }
    register_db_retire_handler(EngineKind::Pg, Rc::new(RetireHandler));
    let _guard = RetireGuard;
    state.reset_stats();
    let _ = state.take_scan_ts_li();
    state.fail_on_delete_key(Some(resource_key));

    assert!(store.delete_db(org, db_id, generation, budget).await.is_err());
    assert!(
      store.get_db_resource(org, db_id, budget).await?.is_some(),
      "resource row must remain until the final directory transaction"
    );
    assert_eq!(
      count_prefix(&raw, &grant_db_prefix(org, db_id)).await?,
      0,
      "forward grants must already be removed in bounded batches"
    );
    assert_eq!(
      count_prefix(&raw, &grant_rev_org_prefix(org)).await?,
      0,
      "reverse grants must already be removed in bounded batches"
    );
    let ticket_scan_ts_li = state.take_scan_ts_li();
    assert!(
      ticket_scan_ts_li.is_empty(),
      "retirement must locate the ticket via the install handoff in O(1), not scan tickets: {ticket_scan_ts_li:?}"
    );
    let task = store
      .get_db_retire_task(org, EngineKind::Pg, db_id, generation, budget)
      .await?
      .expect("task remains durable after final commit failure");
    assert_eq!(task.phase, DbRetirePhase::Directory);

    assert_eq!(store.resume_db_retire(budget).await?, 1);
    assert!(
      store
        .get_db_resource(org, db_id, budget)
        .await?
        .is_none()
    );
    assert!(
      store
        .pending_db_retire_li(budget)
        .await?
        .is_empty()
    );
    let retired_req_val = raw.get(&db_request_key(org, 2, 0, 1), None, None).await?;
    assert_eq!(
      retired_req_val.as_deref(),
      Some(&[0][..]),
      "retired ticket must be tombstoned"
    );
    assert_eq!(
      count_prefix(&raw, &db_request_org_prefix(org)).await?,
      (TICKET_CNT + 1) as usize,
      "historical tombstones and the retired ticket tombstone remain"
    );
    assert!(
      state.max_mutation() <= BOUNDED_MUTATIONS,
      "one retirement transaction exceeded the bounded mutation cap: {} > {BOUNDED_MUTATIONS}",
      state.max_mutation()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn billing_resource_page_never_scans_historical_ticket_tombstones() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw = cluster.scoped_by_name("anydb")?;
    let state = FaultState::new();
    let store = OrgStore::new(FaultStore::new(&cluster, "anydb", state.clone())?);
    let budget = TimeoutBudget::empty();
    let org = bind_only_pg(&store, 2, 42, budget).await?;
    let engine = Engine;
    for ticket in 1..=3_u64 {
      let req = DbRequest {
        source: 2,
        binding: 42,
        namespace: 0,
        ticket,
      };
      store
        .create_db(req, &engine, &format!("db_{ticket}"), b"fixture", budget)
        .await?;
    }
    state.track_scan_prefix(db_request_org_prefix(org));
    for idx in 0..500_u64 {
      raw_put(&raw, &db_request_key(org, 2, 0, 10_000 + idx), vec![0]).await?;
    }
    let _ = state.take_scan_ts_li();
    let scan_before = state.scan_cnt();
    let page = store.list_billing_resource_li(None, 2, budget).await?;
    assert_eq!(page.entry_li.len(), 2);
    assert!(page.next_after.is_some());
    assert!(
      state.take_scan_ts_li().is_empty(),
      "billing resource listing must never scan db_request ticket tombstones"
    );
    assert_eq!(
      state.scan_cnt() - scan_before,
      1,
      "billing resource page must perform only the bounded directory scan"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r10k24_orphan_retire_task_delete_error_is_propagated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw = cluster.scoped_by_name("anydb")?;
    let state = FaultState::new();
    let store = OrgStore::new(FaultStore::new(&cluster, "anydb", state.clone())?);
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(77);
    let db_id = DatabaseId::new(9);
    let generation = 11;
    let task = DbRetireTask {
      org_id: org,
      engine: EngineKind::Pg,
      db_id,
      generation,
      phase: DbRetirePhase::Directory,
      cursor: Vec::new(),
    };
    raw_put(
      &raw,
      &db_retire_key(org, EngineKind::Pg, db_id, generation),
      task.encode()?,
    )
    .await?;
    state.inject_next_commit_err(KvErr::Unavailable("injected unavailable".into()));
    assert!(
      store.resume_db_retire(budget).await.is_err(),
      "orphan task delete failure must not be swallowed"
    );
    assert!(
      store
        .get_db_retire_task(org, EngineKind::Pg, db_id, generation, budget)
        .await?
        .is_some(),
      "failed orphan task deletion must keep the task for retry"
    );
    assert_eq!(store.resume_db_retire(budget).await?, 1);
    assert!(
      store
        .get_db_retire_task(org, EngineKind::Pg, db_id, generation, budget)
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
