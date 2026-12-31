//! Self-routing `adb1` API token issuance, listing, revocation, and verification tests.

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{
  ApiTokenIssueReq, ApiTokenIssued, ApiTokenListReq, ApiTokenRevokeReq, ApiTokenVerifyReq, CapMask,
  TenantErr,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_tenant::{CAP_CLUSTER_ADMIN, CAP_TENANT_ADMIN, Error, TenantPlane};

use super::common::{block_on, session};

fn engine_mask_of(engine_id: EngineId) -> EngineMask {
  EngineMask::from_raw(1_u64 << engine_id.get())
}

struct TokenScope {
  engine_mask: EngineMask,
  cap_mask: CapMask,
  resource_id: Option<ResourceId>,
}

async fn issue_scoped_token(
  plane: &TenantPlane<MemKvStore>,
  tenant_id: TenantId,
  principal_id: PrincipalId,
  label: &str,
  scope: TokenScope,
) -> Result<ApiTokenIssued, Error> {
  plane
    .issue_api_token(ApiTokenIssueReq {
      tenant_id,
      caller_principal_id: principal_id,
      caller_scope: None,
      caller_engine_mask: None,
      caller_resource_id: None,
      principal_id: Some(principal_id),
      label,
      engine_mask: scope.engine_mask,
      cap_mask: scope.cap_mask,
      resource_id: scope.resource_id,
      expires_ms: None,
    })
    .await
}

#[test]
fn api_tokens_issue_list_verify_and_revoke_with_scope_intersection() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", None)
      .await
      .expect("child");
    let child_id = TenantId::new(child.tenant_id).expect("child id");
    let child_admin = session(child_id, 1, EngineId::PG, CapMask::ALL);
    let admin = plane
      .create_principal(&child_admin, "admin", CapMask::TENANT_ADMIN)
      .await
      .expect("admin");
    let admin_id = PrincipalId::new(admin.principal_id).expect("admin id");
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: child_id,
        caller_principal_id: admin_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(admin_id),
        label: "svc",
        engine_mask: engine_mask_of(EngineId::PG),
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: None,
        expires_ms: None,
      })
      .await
      .expect("issue");
    assert!(issued.token.starts_with("adb1."));
    assert_eq!(issued.tenant_id, child_id);
    assert_eq!(issued.principal_id, admin_id);

    let verified = plane
      .verify_api_token(ApiTokenVerifyReq {
        token: &issued.token,
        engine_id: EngineId::PG,
        required_cap: CapMask::TENANT_ADMIN,
        require_root_cluster_admin: false,
        resource_id: None,
      })
      .await
      .expect("verify");
    assert_eq!(verified.tenant_id, child_id);
    assert_eq!(verified.principal_id, admin_id);
    assert_eq!(verified.credential_id, issued.credential_id);
    assert!(verified.effective_cap.contains(CapMask::TENANT_ADMIN));

    assert!(matches!(
      plane
        .verify_api_token(ApiTokenVerifyReq {
          token: &issued.token,
          engine_id: EngineId::MAIL,
          required_cap: CapMask::TENANT_ADMIN,
          require_root_cluster_admin: false,
          resource_id: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    let mut tampered = issued.token.clone();
    tampered.push('x');
    assert!(matches!(
      plane
        .verify_api_token(ApiTokenVerifyReq {
          token: &tampered,
          engine_id: EngineId::PG,
          required_cap: CapMask::TENANT_ADMIN,
          require_root_cluster_admin: false,
          resource_id: None,
        })
        .await,
      Err(Error::Spi(TenantErr::InvalidCredential))
    ));

    let listed = plane
      .list_api_tokens(ApiTokenListReq {
        tenant_id: child_id,
        caller_principal_id: admin_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: None,
      })
      .await
      .expect("list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].credential_id, issued.credential_id);
    assert_eq!(listed[0].label, "svc");

    assert!(
      plane
        .revoke_api_token(ApiTokenRevokeReq {
          tenant_id: child_id,
          caller_principal_id: admin_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          credential_id: issued.credential_id,
        })
        .await
        .expect("revoke")
    );
    assert!(matches!(
      plane
        .verify_api_token(ApiTokenVerifyReq {
          token: &issued.token,
          engine_id: EngineId::PG,
          required_cap: CapMask::TENANT_ADMIN,
          require_root_cluster_admin: false,
          resource_id: None,
        })
        .await,
      Err(Error::Spi(TenantErr::InvalidCredential))
    ));
  }));
}

#[test]
fn ordinary_users_and_child_tenants_cannot_escalate_token_scope() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", None)
      .await
      .expect("child");
    let child_id = TenantId::new(child.tenant_id).expect("child id");
    let child_admin = session(child_id, 1, EngineId::PG, CapMask::ALL);
    let admin = plane
      .create_principal(&child_admin, "admin", CapMask::TENANT_ADMIN)
      .await
      .expect("admin");
    let admin_id = PrincipalId::new(admin.principal_id).expect("admin id");
    let alice = plane
      .create_principal(&child_admin, "alice", CapMask::from_raw(1))
      .await
      .expect("alice");
    let alice_id = PrincipalId::new(alice.principal_id).expect("alice id");

    assert!(matches!(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: child_id,
          caller_principal_id: admin_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: Some(admin_id),
          label: "cluster-escalation",
          engine_mask: EngineMask::ALL,
          cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN),
          resource_id: None,
          expires_ms: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    assert!(matches!(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: child_id,
          caller_principal_id: alice_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: Some(admin_id),
          label: "other-principal",
          engine_mask: EngineMask::ALL,
          cap_mask: CapMask::from_raw(1),
          resource_id: None,
          expires_ms: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    assert!(matches!(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: child_id,
          caller_principal_id: alice_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: Some(alice_id),
          label: "over-cap",
          engine_mask: EngineMask::ALL,
          cap_mask: CapMask::TENANT_ADMIN,
          resource_id: None,
          expires_ms: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    let alice_token = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: child_id,
        caller_principal_id: alice_id,
        caller_scope: Some(CapMask::from_raw(1)),
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(alice_id),
        label: "alice",
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::from_raw(1),
        resource_id: None,
        expires_ms: None,
      })
      .await
      .expect("alice token");
    let alice_principal = plane
      .verify_api_token(ApiTokenVerifyReq {
        token: &alice_token.token,
        engine_id: EngineId::PG,
        required_cap: CapMask::from_raw(1),
        require_root_cluster_admin: false,
        resource_id: None,
      })
      .await
      .expect("verify alice");
    assert_eq!(alice_principal.effective_cap.raw(), 1);

    assert!(matches!(
      plane
        .list_api_tokens(ApiTokenListReq {
          tenant_id: child_id,
          caller_principal_id: alice_id,
          caller_scope: Some(CapMask::from_raw(1)),
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: Some(admin_id),
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    let alice_list = plane
      .list_api_tokens(ApiTokenListReq {
        tenant_id: child_id,
        caller_principal_id: alice_id,
        caller_scope: Some(CapMask::from_raw(1)),
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: None,
      })
      .await
      .expect("alice list");
    assert!(alice_list.iter().all(|info| info.principal_id == alice_id));

    let admin_token = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: child_id,
        caller_principal_id: admin_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(admin_id),
        label: "admin",
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: None,
        expires_ms: None,
      })
      .await
      .expect("admin token");
    assert!(matches!(
      plane
        .revoke_api_token(ApiTokenRevokeReq {
          tenant_id: child_id,
          caller_principal_id: alice_id,
          caller_scope: Some(CapMask::from_raw(1)),
          caller_engine_mask: None,
          caller_resource_id: None,
          credential_id: admin_token.credential_id,
        })
        .await,
      Err(Error::PermissionDenied)
    ));

    let other = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "other", None)
      .await
      .expect("other");
    let other_id = TenantId::new(other.tenant_id).expect("other id");
    let other_admin = session(other_id, 1, EngineId::PG, CapMask::ALL);
    let other_principal = plane
      .create_principal(&other_admin, "admin", CapMask::TENANT_ADMIN)
      .await
      .expect("other admin");
    let other_admin_id = PrincipalId::new(other_principal.principal_id).expect("other admin id");
    assert!(matches!(
      plane
        .list_api_tokens(ApiTokenListReq {
          tenant_id: child_id,
          caller_principal_id: other_admin_id,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          principal_id: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    let root_token = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: PrincipalId::new(1).expect("root principal"),
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(PrincipalId::new(1).expect("root principal")),
        label: "root-cluster",
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN | CAP_TENANT_ADMIN),
        resource_id: None,
        expires_ms: None,
      })
      .await
      .expect("root token");
    let root_principal = plane
      .verify_api_token(ApiTokenVerifyReq {
        token: &root_token.token,
        engine_id: EngineId::SYS,
        required_cap: CapMask::CLUSTER_ADMIN,
        require_root_cluster_admin: true,
        resource_id: None,
      })
      .await
      .expect("verify root cluster");
    assert!(
      root_principal
        .effective_cap
        .contains(CapMask::CLUSTER_ADMIN)
    );
  }));
}

#[test]
fn restricted_callers_cannot_escalate_engine_cap_or_resource_scope() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", None)
      .await
      .expect("child");
    let child_id = TenantId::new(child.tenant_id).expect("child id");
    let child_admin = session(child_id, 1, EngineId::PG, CapMask::ALL);
    let admin = plane
      .create_principal(
        &child_admin,
        "admin",
        CapMask::from_raw(CAP_TENANT_ADMIN | 1),
      )
      .await
      .expect("admin");
    let admin_id = PrincipalId::new(admin.principal_id).expect("admin id");
    let resource_id = ResourceId::new(7).expect("resource id");

    // A partial tenant-admin scope cannot mint a token carrying bits outside it.
    assert!(matches!(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: child_id,
          caller_principal_id: admin_id,
          caller_scope: Some(CapMask::TENANT_ADMIN),
          caller_engine_mask: Some(engine_mask_of(EngineId::PG)),
          caller_resource_id: None,
          principal_id: Some(admin_id),
          label: "cap-escalation",
          engine_mask: engine_mask_of(EngineId::PG),
          cap_mask: CapMask::from_raw(CAP_TENANT_ADMIN | 1),
          resource_id: None,
          expires_ms: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));

    // A PG-only token cannot mint tokens for another engine or every engine.
    assert!(matches!(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: child_id,
          caller_principal_id: admin_id,
          caller_scope: Some(CapMask::TENANT_ADMIN),
          caller_engine_mask: Some(engine_mask_of(EngineId::PG)),
          caller_resource_id: None,
          principal_id: Some(admin_id),
          label: "engine-escalation",
          engine_mask: EngineMask::ALL,
          cap_mask: CapMask::TENANT_ADMIN,
          resource_id: None,
          expires_ms: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));

    // A resource-bound token cannot drop or swap its resource scope.
    assert!(matches!(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: child_id,
          caller_principal_id: admin_id,
          caller_scope: Some(CapMask::TENANT_ADMIN),
          caller_engine_mask: Some(engine_mask_of(EngineId::PG)),
          caller_resource_id: Some(resource_id),
          principal_id: Some(admin_id),
          label: "resource-drop",
          engine_mask: engine_mask_of(EngineId::PG),
          cap_mask: CapMask::TENANT_ADMIN,
          resource_id: None,
          expires_ms: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    assert!(matches!(
      plane
        .issue_api_token(ApiTokenIssueReq {
          tenant_id: child_id,
          caller_principal_id: admin_id,
          caller_scope: Some(CapMask::TENANT_ADMIN),
          caller_engine_mask: Some(engine_mask_of(EngineId::PG)),
          caller_resource_id: Some(resource_id),
          principal_id: Some(admin_id),
          label: "resource-swap",
          engine_mask: engine_mask_of(EngineId::PG),
          cap_mask: CapMask::TENANT_ADMIN,
          resource_id: ResourceId::new(8),
          expires_ms: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));

    // Exact attenuation succeeds and preserves both scopes on the new token.
    let narrowed = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: child_id,
        caller_principal_id: admin_id,
        caller_scope: Some(CapMask::TENANT_ADMIN),
        caller_engine_mask: Some(engine_mask_of(EngineId::PG)),
        caller_resource_id: Some(resource_id),
        principal_id: Some(admin_id),
        label: "resource-same",
        engine_mask: engine_mask_of(EngineId::PG),
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: Some(resource_id),
        expires_ms: None,
      })
      .await
      .expect("narrowed token");
    assert_eq!(narrowed.engine_mask, engine_mask_of(EngineId::PG));
    assert_eq!(narrowed.resource_id, Some(resource_id));
  }));
}

#[test]
fn resource_scoped_token_requires_matching_resource_route() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", None)
      .await
      .expect("child");
    let child_id = TenantId::new(child.tenant_id).expect("child id");
    let child_admin = session(child_id, 1, EngineId::PG, CapMask::ALL);
    let admin = plane
      .create_principal(&child_admin, "admin", CapMask::TENANT_ADMIN)
      .await
      .expect("admin");
    let admin_id = PrincipalId::new(admin.principal_id).expect("admin id");
    let resource_id = ResourceId::new(7).expect("resource id");
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: child_id,
        caller_principal_id: admin_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(admin_id),
        label: "resource-bound",
        engine_mask: engine_mask_of(EngineId::PG),
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: Some(resource_id),
        expires_ms: None,
      })
      .await
      .expect("resource token");

    assert!(matches!(
      plane
        .verify_api_token(ApiTokenVerifyReq {
          token: &issued.token,
          engine_id: EngineId::PG,
          required_cap: CapMask::TENANT_ADMIN,
          require_root_cluster_admin: false,
          resource_id: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    assert!(matches!(
      plane
        .verify_api_token(ApiTokenVerifyReq {
          token: &issued.token,
          engine_id: EngineId::PG,
          required_cap: CapMask::TENANT_ADMIN,
          require_root_cluster_admin: false,
          resource_id: ResourceId::new(8),
        })
        .await,
      Err(Error::PermissionDenied)
    ));
    let verified = plane
      .verify_api_token(ApiTokenVerifyReq {
        token: &issued.token,
        engine_id: EngineId::PG,
        required_cap: CapMask::TENANT_ADMIN,
        require_root_cluster_admin: false,
        resource_id: Some(resource_id),
      })
      .await
      .expect("matching resource verify");
    assert_eq!(verified.resource_id, Some(resource_id));
  }));
}

#[test]
fn wrong_secret_returns_invalid_before_engine_scope_rejection() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", None)
      .await
      .expect("child");
    let child_id = TenantId::new(child.tenant_id).expect("child id");
    let child_admin = session(child_id, 1, EngineId::PG, CapMask::ALL);
    let admin = plane
      .create_principal(&child_admin, "admin", CapMask::TENANT_ADMIN)
      .await
      .expect("admin");
    let admin_id = PrincipalId::new(admin.principal_id).expect("admin id");
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: child_id,
        caller_principal_id: admin_id,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(admin_id),
        label: "pg-only",
        engine_mask: engine_mask_of(EngineId::PG),
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: None,
        expires_ms: None,
      })
      .await
      .expect("pg token");

    let mut tampered = issued.token.clone();
    tampered.push('x');
    assert!(matches!(
      plane
        .verify_api_token(ApiTokenVerifyReq {
          token: &tampered,
          engine_id: EngineId::MAIL,
          required_cap: CapMask::TENANT_ADMIN,
          require_root_cluster_admin: false,
          resource_id: None,
        })
        .await,
      Err(Error::Spi(TenantErr::InvalidCredential))
    ));
    assert!(matches!(
      plane
        .verify_api_token(ApiTokenVerifyReq {
          token: &issued.token,
          engine_id: EngineId::MAIL,
          required_cap: CapMask::TENANT_ADMIN,
          require_root_cluster_admin: false,
          resource_id: None,
        })
        .await,
      Err(Error::PermissionDenied)
    ));
  }));
}

#[test]
fn restricted_tenant_admin_lists_and_revokes_only_within_caller_scope() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", None)
      .await
      .expect("child");
    let child_id = TenantId::new(child.tenant_id).expect("child id");
    let child_admin = session(child_id, 1, EngineId::PG, CapMask::ALL);
    let admin = plane
      .create_principal(
        &child_admin,
        "admin",
        CapMask::from_raw(CAP_TENANT_ADMIN | 1),
      )
      .await
      .expect("admin");
    let admin_id = PrincipalId::new(admin.principal_id).expect("admin id");
    let r7 = ResourceId::new(7).expect("resource 7");
    let r8 = ResourceId::new(8).expect("resource 8");
    let pg = engine_mask_of(EngineId::PG);
    let broad = issue_scoped_token(
      &plane,
      child_id,
      admin_id,
      "broad",
      TokenScope {
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: None,
      },
    )
    .await
    .expect("broad token");
    let allowed = issue_scoped_token(
      &plane,
      child_id,
      admin_id,
      "allowed",
      TokenScope {
        engine_mask: pg,
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: Some(r7),
      },
    )
    .await
    .expect("allowed token");
    let wide_engine = issue_scoped_token(
      &plane,
      child_id,
      admin_id,
      "wide-engine",
      TokenScope {
        engine_mask: EngineMask::ALL,
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: Some(r7),
      },
    )
    .await
    .expect("wide engine token");
    let other_resource = issue_scoped_token(
      &plane,
      child_id,
      admin_id,
      "other-resource",
      TokenScope {
        engine_mask: pg,
        cap_mask: CapMask::TENANT_ADMIN,
        resource_id: Some(r8),
      },
    )
    .await
    .expect("other resource token");
    let high_cap = issue_scoped_token(
      &plane,
      child_id,
      admin_id,
      "high-cap",
      TokenScope {
        engine_mask: pg,
        cap_mask: CapMask::from_raw(CAP_TENANT_ADMIN | 1),
        resource_id: Some(r7),
      },
    )
    .await
    .expect("high cap token");

    let listed = plane
      .list_api_tokens(ApiTokenListReq {
        tenant_id: child_id,
        caller_principal_id: admin_id,
        caller_scope: Some(CapMask::TENANT_ADMIN),
        caller_engine_mask: Some(pg),
        caller_resource_id: Some(r7),
        principal_id: None,
      })
      .await
      .expect("scoped list");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].credential_id, allowed.credential_id);

    for denied in [&broad, &wide_engine, &other_resource, &high_cap] {
      assert!(matches!(
        plane
          .revoke_api_token(ApiTokenRevokeReq {
            tenant_id: child_id,
            caller_principal_id: admin_id,
            caller_scope: Some(CapMask::TENANT_ADMIN),
            caller_engine_mask: Some(pg),
            caller_resource_id: Some(r7),
            credential_id: denied.credential_id,
          })
          .await,
        Err(Error::PermissionDenied)
      ));
    }
    assert!(
      plane
        .revoke_api_token(ApiTokenRevokeReq {
          tenant_id: child_id,
          caller_principal_id: admin_id,
          caller_scope: Some(CapMask::TENANT_ADMIN),
          caller_engine_mask: Some(pg),
          caller_resource_id: Some(r7),
          credential_id: allowed.credential_id,
        })
        .await
        .expect("allowed revoke")
    );
  }));
}
