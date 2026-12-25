//! Every admin mutation must meter non-zero metadata delta into MetaUsageCtx.

mod support;

use std::{error::Error, result::Result as StdResult};

use anydb_admin_core::{
  AdminIdentity, CAP_PLATFORM_ADMIN, CAP_TENANT_ADMIN, CAP_VIEW, DbEngine, DbReceipt, DbRequest,
  KvAdminPlane, OrgAdminSpi, Result, UserAdminSpi,
  model::InstallFuture,
  spi::{DbCreateReq, UserBindReq, UserRotateReq},
};
use anydb_base::{MetaUsageCtx, OrgId, RoleId, TimeoutBudget};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::EngineId;
use support::block_on;

type TestResult = StdResult<(), Box<dyn Error>>;

struct MockPgEngine;

impl DbEngine for MockPgEngine {
  fn engine_id(&self) -> EngineId {
    EngineId::PG
  }

  fn keyspace_id(&self) -> u32 {
    1
  }

  fn credential(&self, verifier: &[u8]) -> Result<(u8, Vec<u8>)> {
    Ok((1, verifier.to_vec()))
  }

  fn install<'a>(&'a self, _receipt: &'a DbReceipt, _budget: TimeoutBudget) -> InstallFuture<'a> {
    Box::pin(async { Ok(()) })
  }
}

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity::new(
    OrgId::new(org_id),
    1,
    true,
    CAP_PLATFORM_ADMIN.union(CAP_TENANT_ADMIN).union(CAP_VIEW),
    true,
  )
}

fn tenant_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity::new(
    OrgId::new(org_id),
    10,
    false,
    CAP_TENANT_ADMIN.union(CAP_VIEW),
    false,
  )
}

fn assert_metered(ctx: &MetaUsageCtx, org_id: OrgId, label: &str) {
  let events = ctx.take();
  assert!(!events.is_empty(), "{label} must emit a metadata delta");
  assert!(
    events
      .iter()
      .all(|(event_org, _, delta)| *event_org == org_id && !delta.is_zero()),
    "{label} must attribute a non-zero delta to the target organization"
  );
}

#[test]
fn every_admin_mutation_reports_metadata_usage() -> TestResult {
  block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let ctx = MetaUsageCtx::new();
    let plane = KvAdminPlane::new(client, OrgId::new(1), "sys").with_meta_usage(ctx.clone());
    let plat = platform_identity(1);

    let org = plane.org_ensure(&plat, 10, 100, budget()).await?;
    assert_metered(&ctx, org, "org_ensure");
    let tenant = tenant_identity(org.get());

    let receipt = plane
      .db_create(DbCreateReq {
        identity: &tenant,
        req: DbRequest {
          source: 10,
          binding: 100,
          org_id: Some(org),
          namespace: 1,
          engine: EngineId::PG,
        },
        engine: &MockPgEngine,
        name: "app_db",
        verifier: b"SCRAM-SHA-256:v1",
        budget: budget(),
      })
      .await?;
    assert_metered(&ctx, org, "db_create");

    let (extra_uid, _) = plane
      .user_create(&tenant, None, "alice", None, budget())
      .await?;
    assert_metered(&ctx, org, "user_create");

    plane
      .user_bind(UserBindReq {
        identity: &tenant,
        org_id: None,
        user_id: extra_uid,
        engine: EngineId::PG,
        role_id: RoleId::new(9001),
        budget: budget(),
      })
      .await?;
    assert_metered(&ctx, org, "user_bind");

    plane
      .user_rotate(UserRotateReq {
        identity: &tenant,
        org_id: None,
        engine: &MockPgEngine,
        role_id: RoleId::new(receipt.user_id.get()),
        verifier: b"SCRAM-SHA-256:v2-rotated-suffix",
        budget: budget(),
      })
      .await?;
    assert_metered(&ctx, org, "user_rotate");

    plane
      .db_grant(&tenant, None, receipt.db_id, extra_uid, budget())
      .await?;
    assert_metered(&ctx, org, "db_grant");

    plane
      .user_set_disabled(&tenant, None, extra_uid, true, budget())
      .await?;
    assert!(
      ctx.is_empty(),
      "user_set_disabled is an equal-length flag overwrite with zero metadata delta"
    );

    plane
      .db_revoke(&tenant, None, receipt.db_id, extra_uid, budget())
      .await?;
    assert_metered(&ctx, org, "db_revoke");
    Ok::<(), Box<dyn Error>>(())
  })
}
