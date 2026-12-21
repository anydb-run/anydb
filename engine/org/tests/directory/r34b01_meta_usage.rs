//! Org control-plane metadata commits emit per-org deltas without sharing rows.

use std::error;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, MetaUsageCtx, MetaUsageDelta, TimeoutBudget,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  DbEngine, DbInstall, DbRequest, Error, InstallFuture, Result as OrgResult, TiKvOrgStore,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct FailingInstall;

impl DbEngine for FailingInstall {
  fn kind(&self) -> EngineKind {
    EngineKind::Pg
  }

  fn keyspace_id(&self) -> u32 {
    1
  }

  fn credential(&self, verifier: &[u8]) -> OrgResult<AuthCredential> {
    Ok(AuthCredential::ScramSha256(verifier.to_vec()))
  }

  fn install<'a>(&'a self, _job: &'a DbInstall, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Err(Error::InvalidReservation) })
  }
}

#[test]
fn org_directory_mutations_emit_metadata_deltas() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let ctx = MetaUsageCtx::new();
    let store = TiKvOrgStore::with_meta_usage(
      MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?),
      ctx.clone(),
    );
    let budget = TimeoutBudget::empty();

    let org_id = store.ensure_bound_org(11, 22, budget).await?;
    {
      let events = ctx.take();
      assert_eq!(events.len(), 1);
      assert_eq!(events[0].0, org_id);
      assert_eq!(events[0].1, DatabaseId::new(0));
      assert!(events[0].2.meta_byte_delta > 0);
      assert!(events[0].2.obj_cnt_delta > 0);
    }

    let mut meta = store.get_org(org_id, budget).await?.ok_or("bound org")?;
    meta.name = "acme".into();
    store.upsert_org(&meta, budget).await?;
    {
      let events = ctx.take();
      assert_eq!(events.len(), 1);
      assert_eq!(events[0].0, org_id);
      assert_eq!(events[0].1, DatabaseId::new(0));
      assert!(!events[0].2.is_zero());
      assert_ne!(events[0].2, MetaUsageDelta::default());
    }
    for _ in 0..8 {
      store.upsert_org(&meta, budget).await?;
    }
    assert!(ctx.is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn reservation_and_install_handoff_emit_metadata_deltas() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let ctx = MetaUsageCtx::new();
    let store = TiKvOrgStore::with_meta_usage(
      MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?),
      ctx.clone(),
    );
    let budget = TimeoutBudget::empty();
    let org_id = store.ensure_bound_org(11, 22, budget).await?;
    let _ = ctx.take();

    let req = DbRequest {
      source: 11,
      binding: 22,
      namespace: 1,
      ticket: 5001,
    };
    let err = store
      .create_db(req, &FailingInstall, "shop", b"fixture", budget)
      .await
      .err()
      .ok_or("install failure must surface")?;
    assert!(matches!(err, Error::InvalidReservation));
    let events = ctx.take();
    assert_eq!(
      events.len(),
      2,
      "reservation and install handoff must each emit one metadata delta"
    );
    assert!(
      events
        .iter()
        .all(|(event_org, db_id, _)| *event_org == org_id && *db_id == DatabaseId::new(0))
    );
    assert!(events[0].2.meta_byte_delta > 0);
    assert!(events[1].2.meta_byte_delta > 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
