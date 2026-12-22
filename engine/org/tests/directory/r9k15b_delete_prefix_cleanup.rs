//! Bounded, resumable org-directory prefix cleanup.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, EngineKind, OrgId, PrefixRange, RoleId, TimeoutBudget, UserId};
use anydb_engine_spi::OrgDestroySpi;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_org::{
  DbResource, EnabledEngineSet, EngineAllocation, OrgDestroyPhase, OrgMeta, OrgStore, acl_key,
  acl_prefix, db_resource_key, db_resource_prefix, engine_alloc_prefix, org_destroy_all_prefix,
  org_role_key, org_role_name_key, org_role_prefix, register_org_destroy_handler,
  unregister_org_destroy_hook, user_key, user_name_key, user_name_org_prefix, user_org_prefix,
};
use hio::MockRuntime;
use hipstr::LocalHipStr;

use crate::support::fault_client::{FaultState, FaultStore};

type TestResult = Result<(), Box<dyn error::Error>>;

const BATCH_ROWS: usize = 64;
const BOUNDED_MUTATIONS: usize = BATCH_ROWS * 2 + 2;

struct NoopDestroy;

impl OrgDestroySpi for NoopDestroy {
  type Error = String;

  async fn prepare_org_destroy(
    &self,
    _org_id: OrgId,
    _budget: TimeoutBudget,
  ) -> Result<u64, String> {
    Ok(11)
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

struct DestroyGuard;

impl Drop for DestroyGuard {
  fn drop(&mut self) {
    unregister_org_destroy_hook(EngineKind::Valkey);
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

async fn assert_no_residue(client: &ScopedMemKvStore, org: OrgId) -> TestResult {
  for prefix in [
    org_role_prefix(org),
    acl_prefix(org),
    user_org_prefix(org),
    user_name_org_prefix(org),
    db_resource_prefix(org),
    engine_alloc_prefix(org),
    org_destroy_all_prefix(),
  ] {
    assert_eq!(
      count_prefix(client, &prefix).await?,
      0,
      "prefix {:?} still has residual keys",
      prefix
    );
  }
  Ok(())
}

async fn seed_org(store: &OrgStore<FaultStore>, org: OrgId, name: &str) -> TestResult {
  let meta = OrgMeta {
    org_id: org,
    name: LocalHipStr::from(name),
    enabled_engine_set: EnabledEngineSet::ALL,
    ..OrgMeta::default()
  };
  store.ensure_org(&meta, TimeoutBudget::empty()).await?;
  store
    .ensure_allocation(
      &EngineAllocation::new(org, EngineKind::Valkey, 3, 0),
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

async fn seed_small_rows(client: &ScopedMemKvStore, org: OrgId) -> TestResult {
  let role_id = RoleId::new(4001);
  raw_put(client, &org_role_key(org, EngineKind::Valkey, role_id), b"role".to_vec()).await?;
  raw_put(
    client,
    &org_role_name_key(org, EngineKind::Valkey, "small-role"),
    role_id.get().to_be_bytes().to_vec(),
  )
  .await?;
  raw_put(
    client,
    &acl_key(org, EngineKind::Valkey, role_id, "small-acl"),
    b"acl".to_vec(),
  )
  .await?;
  let user_id = UserId::new(5001);
  raw_put(client, &user_key(org, user_id), b"user".to_vec()).await?;
  raw_put(
    client,
    &user_name_key(org, "small-user"),
    user_id.get().to_be_bytes().to_vec(),
  )
  .await?;
  let db_id = DatabaseId::new(6001);
  let resource = DbResource {
    org_id: org,
    db_id,
    namespace: 0,
    engine: EngineKind::Valkey,
    name: LocalHipStr::from("small-db"),
    generation: 1,
    retired_at: None,
  };
  raw_put(client, &db_resource_key(org, db_id), resource.encode()?).await?;
  Ok(())
}

async fn seed_large_rows(client: &ScopedMemKvStore, org: OrgId) -> TestResult {
  for idx in 0..140_u64 {
    let role_id = RoleId::new(1000 + idx);
    raw_put(client, &org_role_key(org, EngineKind::Valkey, role_id), b"role".to_vec()).await?;
    raw_put(
      client,
      &org_role_name_key(org, EngineKind::Valkey, &format!("role-{idx}")),
      role_id.get().to_be_bytes().to_vec(),
    )
    .await?;
    raw_put(
      client,
      &acl_key(
        org,
        EngineKind::Valkey,
        role_id,
        &format!("acl-pattern-{idx}"),
      ),
      b"acl".to_vec(),
    )
    .await?;
  }
  for idx in 0..140_u64 {
    let user_id = UserId::new(2000 + idx);
    raw_put(client, &user_key(org, user_id), b"user".to_vec()).await?;
    if idx < 70 {
      raw_put(
        client,
        &user_name_key(org, &format!("user-{idx}")),
        user_id.get().to_be_bytes().to_vec(),
      )
      .await?;
    }
  }
  for idx in 0..140_u64 {
    let db_id = DatabaseId::new(3000 + idx);
    let resource = DbResource {
      org_id: org,
      db_id,
      namespace: 0,
      engine: EngineKind::Valkey,
      name: LocalHipStr::from(format!("db-{idx}")),
      generation: idx + 1,
      retired_at: None,
    };
    raw_put(client, &db_resource_key(org, db_id), resource.encode()?).await?;
  }
  Ok(())
}

#[test]
fn r9k15b_large_delete_uses_bounded_batches_and_leaves_no_residue() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw = cluster.scoped_by_name("anydb")?;
    let state = FaultState::new();
    let store = OrgStore::new(FaultStore::new(&cluster, "anydb", state.clone())?);
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(101);
    seed_org(&store, org, "large-org").await?;
    seed_large_rows(&raw, org).await?;
    register_org_destroy_handler(EngineKind::Valkey, Rc::new(NoopDestroy));
    let _guard = DestroyGuard;
    state.reset_stats();

    store.delete_org(org, budget).await?;
    let tx_cnt = state.commit_cnt();
    assert!(
      tx_cnt > 4,
      "large org deletion must span multiple transactions, got {tx_cnt}"
    );
    assert!(
      state.max_mutation() <= BOUNDED_MUTATIONS,
      "one transaction exceeded the bounded mutation cap: {} > {BOUNDED_MUTATIONS}",
      state.max_mutation()
    );
    assert_no_residue(&raw, org).await?;
    assert!(store.get_org(org, budget).await?.is_none());
    assert!(store.pending_destroy_li(budget).await?.is_empty());
    assert_eq!(store.resume_org_destroy(budget).await?, 0);
    store.delete_org(org, budget).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k15b_crash_mid_batches_resumes_from_progress() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw = cluster.scoped_by_name("anydb")?;
    let state = FaultState::new();
    let client = FaultStore::new(&cluster, "anydb", state.clone())?;
    let store = OrgStore::new(client);
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(102);
    seed_org(&store, org, "crash-org").await?;
    seed_large_rows(&raw, org).await?;
    register_org_destroy_handler(EngineKind::Valkey, Rc::new(NoopDestroy));
    let _guard = DestroyGuard;
    store.begin_org_destroy(org, budget).await?;
    let role_before = count_prefix(&raw, &org_role_prefix(org)).await?;
    assert!(role_before > BATCH_ROWS);

    state.fail_at_commit(Some(state.commit_cnt().saturating_add(2)));
    assert!(store.delete_org(org, budget).await.is_err());
    let task = store
      .get_org_destroy_task(org, budget)
      .await?
      .expect("intent task stays durable during cleanup");
    assert_eq!(task.phase, OrgDestroyPhase::Intent);
    let frozen = store.get_org(org, budget).await?.expect("org stays frozen");
    assert!(frozen.suspended);
    assert_eq!(store.pending_destroy_li(budget).await?.len(), 1);
    let role_after = count_prefix(&raw, &org_role_prefix(org)).await?;
    assert!(
      role_after > 0 && role_after < role_before,
      "partial cleanup must commit one batch before crashing: {role_after}/{role_before}"
    );
    assert_eq!(
      count_prefix(&raw, &org_destroy_all_prefix()).await?,
      2,
      "task row and progress row must both be durable"
    );

    // Simulate a restart with a fresh store handle over the same cluster.
    let reopened = OrgStore::new(FaultStore::new(&cluster, "anydb", state.clone())?);
    assert_eq!(reopened.resume_org_destroy(budget).await?, 1);
    assert!(reopened.get_org(org, budget).await?.is_none());
    assert!(reopened.pending_destroy_li(budget).await?.is_empty());
    assert_no_residue(&raw, org).await?;
    assert_eq!(reopened.resume_org_destroy(budget).await?, 0);
    reopened.delete_org(org, budget).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r9k15b_small_org_finishes_in_few_rounds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let raw = cluster.scoped_by_name("anydb")?;
    let state = FaultState::new();
    let store = OrgStore::new(FaultStore::new(&cluster, "anydb", state.clone())?);
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(103);
    seed_org(&store, org, "small-org").await?;
    seed_small_rows(&raw, org).await?;
    register_org_destroy_handler(EngineKind::Valkey, Rc::new(NoopDestroy));
    let _guard = DestroyGuard;
    state.reset_stats();

    store.delete_org(org, budget).await?;
    let tx_cnt = state.commit_cnt();
    assert!(
      tx_cnt <= 8,
      "small org deletion must finish in a few transactions, got {tx_cnt}"
    );
    assert!(state.max_mutation() <= 8);
    assert_no_residue(&raw, org).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
