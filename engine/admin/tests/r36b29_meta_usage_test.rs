//! Admin-plane mutations must all report their metadata deltas explicitly.

use std::error;

use anydb_admin_core::{
  AdminIdentity, OrgAdminSpi, TiKvAdminPlane, UserAdminSpi,
  spi::{DbCreateReq, UserBindReq, UserRotateReq},
};
use anydb_base::{
  AuthCredential, EngineKind, MetaUsageCtx, OrgId, RoleId, RoleScope, TimeoutBudget,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{DbEngine, DbInstall, DbRequest, InstallFuture, Result as OrgResult, TiKvOrgStore};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

struct MockPgEngine;

impl DbEngine for MockPgEngine {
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
    Box::pin(async { Ok(()) })
  }
}

fn budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

fn platform_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: "sys".to_owned(),
    role_id: RoleId::new(1),
    role_name: "root".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: true,
  }
}

fn tenant_identity(org_id: u64) -> AdminIdentity {
  AdminIdentity {
    org_id: OrgId::new(org_id),
    org_name: format!("org_{org_id}"),
    role_id: RoleId::new(10),
    role_name: "admin".to_owned(),
    user_id: None,
    scope: RoleScope::OrgAdmin,
    platform: false,
  }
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
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let seed_store = TiKvOrgStore::new(client.clone());
    let ctx = MetaUsageCtx::new();
    let plane = TiKvAdminPlane::new(client, OrgId::new(1), "sys").with_meta_usage(ctx.clone());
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
          namespace: 1,
          ticket: 5001,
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

    let mut role = seed_store
      .get_role(org, EngineKind::Pg, receipt.resource.role_id, budget())
      .await?
      .ok_or("default role must exist")?;
    role.role_id = RoleId::new(9001);
    role.user_id = None;
    role.name = "unbound".into();
    seed_store.create_role(&role, budget()).await?;

    plane
      .user_bind(UserBindReq {
        identity: &tenant,
        org_id: None,
        user_id: extra_uid,
        engine: EngineKind::Pg,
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
        role_id: receipt.resource.role_id,
        verifier: b"SCRAM-SHA-256:v2-rotated-suffix",
        budget: budget(),
      })
      .await?;
    assert_metered(&ctx, org, "user_rotate");

    plane
      .db_grant(&tenant, None, receipt.resource.db_id, extra_uid, budget())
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
      .db_revoke(&tenant, None, receipt.resource.db_id, extra_uid, budget())
      .await?;
    assert_metered(&ctx, org, "db_revoke");

    plane
      .org_set_suspended(&plat, 10, 100, true, budget())
      .await?;
    assert!(
      ctx.is_empty(),
      "org_set_suspended is an equal-length flag overwrite with zero metadata delta"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
