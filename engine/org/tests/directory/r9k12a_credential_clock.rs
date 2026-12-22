//! Credential validity checks follow the HLC physical clock.

use std::error;

use anydb_base::{AuthCredential, EngineKind, TimeoutBudget};
use anydb_catalog::{CatalogMutation, commit_mutation_li};
use anydb_kv_mock::spi::MockKvCluster;
use anydb_kv_spi::{KvStore, KvTxn};
use anydb_org::{
  DbEngine, DbInstall, DbRequest, Error, InstallFuture, OrgRole, OrgStore, Result as OrgResult,
  org_role_key,
};
use hio::MockRuntime;
use hio_exec::try_set_wall_clock_us;

use crate::support::clock_client::{ClockClient, clock_hour};

const HOUR_MS: u64 = 3_600_000;

type TestResult = Result<(), Box<dyn error::Error>>;

struct Engine(EngineKind);

impl DbEngine for Engine {
  fn kind(&self) -> EngineKind {
    self.0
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

async fn read_role(client: &ClockClient, key: &[u8]) -> Result<OrgRole, Box<dyn error::Error>> {
  let raw = client
    .get(key, None, None)
    .await?
    .ok_or("missing role row")?;
  Ok(OrgRole::decode(&raw)?)
}

async fn write_role(
  client: &ClockClient,
  key: &[u8],
  role: &OrgRole,
  budget: TimeoutBudget,
) -> TestResult {
  commit_mutation_li(
    client,
    vec![CatalogMutation::put(key, &role.encode()?)],
    budget,
  )
  .await?;
  Ok(())
}

#[test]
fn r9k12a_credential_validity_is_checked_against_pd_tso_clock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = ClockClient::new(&cluster, "anydb")?;
    let store = OrgStore::new(client.clone());
    let budget = TimeoutBudget::empty();
    let req = DbRequest {
      source: 2,
      namespace: 0,
      binding: 42,
      ticket: 1,
    };
    let engine = Engine(EngineKind::Pg);
    let org = store.ensure_bound_org(2, 42, budget).await?;

    // HLC and the node clock start together at hour four.
    clock_hour(4);
    try_set_wall_clock_us(4 * HOUR_MS * 1000).expect("wall clock");
    let receipt = store
      .create_db(req, &engine, "shop", b"fixture", budget)
      .await?;
    let role_key = org_role_key(org, EngineKind::Pg, receipt.resource.role_id);

    // An expired credential stays rejected even when the local wall clock is
    // rolled back one hour.
    let mut role = read_role(&client, &role_key).await?;
    let txn = client.begin(None).await?;
    let ts_ms = txn.start_ts().physical_ms;
    txn.rollback().await?;
    role.valid_until_us = Some(ts_ms.saturating_mul(1_000));
    write_role(&client, &role_key, &role, budget).await?;
    try_set_wall_clock_us(3 * HOUR_MS * 1000).expect("wall clock");
    assert!(matches!(
      store
        .create_db(req, &engine, "shop", b"fixture", budget)
        .await,
      Err(Error::Retired)
    ));

    // A live credential stays accepted even when the local wall clock is one
    // hour fast.
    role.valid_until_us = Some(ts_ms.saturating_add(HOUR_MS).saturating_mul(1_000));
    write_role(&client, &role_key, &role, budget).await?;
    try_set_wall_clock_us(5 * HOUR_MS * 1000).expect("wall clock");
    let again = store
      .create_db(req, &engine, "shop", b"fixture", budget)
      .await?;
    assert_eq!(again, receipt);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
