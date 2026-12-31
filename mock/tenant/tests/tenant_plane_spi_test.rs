use anydb_mock_tenant::{GATE_CDC_HARD_CEILING_MS, MockEngineAdapter, MockTenantPlane};
use anydb_spi_tenant::{
  AllocCategory, AuthSession, AuthorizeSyncReq, CAP_CLUSTER_ADMIN, CapMask, ConnLeaseReq,
  CreateChildReq, EngineAuthSpi, EngineHub, PendingRetireResource, TenantDestroySpi, TenantErr,
  TenantGate, TenantPlaneSpi, TriggerCtx,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use hio_sync::AbortSource;
use hio_test_support::block_on;

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

#[test]
fn mock_tenant_plane_implements_static_tenant_plane_spi() {
  let plane = MockTenantPlane::new();
  let abort_src = AbortSource::new();
  let abort = abort_src.token();

  block_on(Box::pin(async {
    // 1. Bootstrap root and verify idempotent allocator.
    assert!(!plane.is_bootstrap_completed().await.unwrap());
    let root = plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    assert_eq!(root.tenant_id, 1);
    assert!(plane.is_bootstrap_completed().await.unwrap());
    assert_eq!(plane.alloc_id(AllocCategory::Grant).await.unwrap(), 2);
    assert_eq!(
      plane
        .alloc_global_u8(AllocCategory::Grant.code())
        .await
        .unwrap(),
      3
    );
    assert_eq!(
      plane.alloc_global_u8(255).await,
      Err(TenantErr::InvalidArgument("unknown global_alloc category"))
    );

    // 2. Child creation, lookup, mutation, and suspension via TenantPlaneSpi.
    let child = plane
      .create_child(CreateChildReq {
        caller: TenantId::ROOT,
        parent_id: TenantId::ROOT,
        name: "acme",
        route_slug: Some("acme-slug"),
        requested: None,
        timeout: Some(5_000),
      })
      .await
      .unwrap();
    let child_id = tid(child.tenant_id);
    assert!(plane.cached_gate_if_present(tid(999)).is_none());
    assert!(plane.cached_gate(tid(999)).suspended);
    assert_eq!(plane.cached_gate(tid(999)).engine_mask, EngineMask::EMPTY);
    assert_eq!(
      plane.cached_gate_if_present(child_id),
      Some(plane.cached_gate(child_id))
    );
    assert!(!plane.gate_is_stale());
    assert_eq!(
      plane.resolve_tenant_name("acme-slug").await.unwrap(),
      Some(child_id)
    );
    assert_eq!(
      plane
        .resolve_tenant_name(&format!("#{}", child.tenant_id))
        .await
        .unwrap(),
      Some(child_id)
    );
    assert_eq!(
      plane.resolve_tenant_name("ROOT").await.unwrap(),
      Some(TenantId::ROOT)
    );

    let updated = plane
      .mutate_tenant(TenantId::ROOT, child_id, |m| {
        m.home_region = 7;
        m.jurisdiction_tag = 2;
        m.default_kek_id = 42;
      })
      .await
      .unwrap();
    assert_eq!(updated.home_region, 7);
    assert_eq!(updated.jurisdiction_tag, 2);
    assert_eq!(updated.default_kek_id, 42);
    assert_eq!(plane.load_tenant(child_id).await.unwrap(), Some(updated));

    // Root cannot be suspended.
    assert_eq!(
      plane
        .set_suspended(TenantId::ROOT, TenantId::ROOT, true)
        .await,
      Err(TenantErr::PermissionDenied)
    );

    // 3. ConnLeaseReq + authorize_with_sync + fail-closed stale CDC recovery.
    let alice = PrincipalId::new(10).expect("non-zero principal");
    let res_id = ResourceId::new(20).expect("non-zero resource");
    plane
      .add_principal(child_id, alice, "alice", CapMask::ALL, false)
      .unwrap();
    plane
      .grant_resource(child_id, alice, res_id, CapMask::ALL)
      .unwrap();

    let lease = plane
      .acquire_conn_lease_with_req(
        ConnLeaseReq {
          engine_id: EngineId::PG,
          tenant_id: child_id,
          principal_id: alice,
        },
        None,
        &abort,
        || true,
      )
      .await
      .unwrap();

    plane
      .stage_gate_cdc(
        child_id,
        TenantGate {
          require_tls: true,
          ..TenantGate::default()
        },
      )
      .unwrap();
    plane.advance_ms(GATE_CDC_HARD_CEILING_MS);
    assert!(plane.gate_is_stale());
    assert_eq!(
      plane.check_gate_fresh(child_id),
      Err(TenantErr::GateBlocked)
    );

    let session = AuthSession {
      tenant_id: child_id,
      principal_id: alice,
      engine_id: EngineId::PG,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(1),
      is_system: false,
    };
    assert_eq!(
      plane
        .authorize_with_sync(
          AuthorizeSyncReq {
            session: &session,
            resource_id: res_id,
            cap: CapMask::ALL,
            deadline: None,
            abort: &abort,
          },
          || false,
        )
        .await,
      Err(TenantErr::GateBlocked)
    );
    assert!(
      plane
        .authorize_with_sync(
          AuthorizeSyncReq {
            session: &session,
            resource_id: res_id,
            cap: CapMask::ALL,
            deadline: None,
            abort: &abort,
          },
          || true,
        )
        .await
        .unwrap()
    );
    assert!(!plane.gate_is_stale());
    plane.apply_cdc_page(&[]).await.unwrap();
    assert!(!plane.gate_is_stale());
    assert!(plane.load_gate(child_id).await.unwrap().require_tls);
    assert!(
      plane
        .cached_gate_if_present(child_id)
        .is_some_and(|gate| gate.require_tls)
    );
    plane.release_conn_lease(lease).await.unwrap();

    // 4. Subtree postorder + finish_tenant_destroy_with_hub engine registration guard.
    let grandchild = plane
      .create_child(CreateChildReq {
        caller: child_id,
        parent_id: child_id,
        name: "sub",
        route_slug: None,
        requested: None,
        timeout: None,
      })
      .await
      .unwrap();
    let gc_id = tid(grandchild.tenant_id);
    assert_eq!(
      plane.collect_subtree_postorder(child_id).await.unwrap(),
      vec![gc_id, child_id]
    );

    plane.add_pending_retire_resource(PendingRetireResource {
      resource_id: 99,
      tenant_id: gc_id.get(),
      engine_id: EngineId::S3.get(),
      state: 1,
      incarnation: 1,
    });
    let token = plane.prepare_tenant_destroy(child_id, None).await.unwrap();
    let pg_only = EngineHub::new(MockEngineAdapter::<{ EngineId::PG.get() }>::new());
    assert_eq!(
      plane
        .finish_tenant_destroy_with_hub(&pg_only, child_id, token, None)
        .await,
      Err(TenantErr::EngineNotRegistered)
    );

    let with_s3 = pg_only.with(MockEngineAdapter::<{ EngineId::S3.get() }>::new());
    plane
      .finish_tenant_destroy_with_hub(&with_s3, child_id, token, None)
      .await
      .unwrap();
    assert!(plane.is_destroyed(child_id));
    assert!(plane.is_destroyed(gc_id));
    let retired = plane
      .cached_gate_if_present(child_id)
      .expect("destroyed tenant preserves retired gate");
    assert!(retired.suspended);
    assert_eq!(retired.engine_mask, EngineMask::EMPTY);
  }));
}

#[test]
fn mock_tenant_plane_rename_and_drop_recreate_keep_name_map_consistent() {
  let plane = MockTenantPlane::new();

  block_on(Box::pin(async {
    // (a) Creating a child registers its name in tenant_name_map.
    let created = plane
      .create_child(CreateChildReq {
        caller: TenantId::ROOT,
        parent_id: TenantId::ROOT,
        name: "alpha",
        route_slug: None,
        requested: None,
        timeout: None,
      })
      .await
      .unwrap();
    let id1 = tid(created.tenant_id);
    assert_eq!(plane.resolve_tenant_name("alpha").await.unwrap(), Some(id1));

    // (b) Renaming moves the tenant_name_map entry from old to new name.
    let renamed = plane
      .mutate_tenant(TenantId::ROOT, id1, |meta| meta.name = "beta".to_owned())
      .await
      .unwrap();
    assert_eq!(renamed.name, "beta");
    assert_eq!(plane.resolve_tenant_name("alpha").await.unwrap(), None);
    assert_eq!(plane.resolve_tenant_name("beta").await.unwrap(), Some(id1));

    // (c) Dropping the tenant purges its name entry and hides the record.
    let token = plane.prepare_tenant_destroy(id1, None).await.unwrap();
    plane.finish_tenant_destroy(id1, token, None).await.unwrap();
    assert_eq!(plane.resolve_tenant_name("beta").await.unwrap(), None);
    assert_eq!(plane.load_tenant(id1).await.unwrap(), None);

    // (d) Recreating the old name allocates a fresh tenant id.
    let recreated = plane
      .create_child(CreateChildReq {
        caller: TenantId::ROOT,
        parent_id: TenantId::ROOT,
        name: "beta",
        route_slug: None,
        requested: None,
        timeout: None,
      })
      .await
      .unwrap();
    let id2 = tid(recreated.tenant_id);
    assert_ne!(id2, id1);
    assert_eq!(plane.resolve_tenant_name("beta").await.unwrap(), Some(id2));
    let loaded = plane.load_tenant(id2).await.unwrap().expect("live tenant");
    assert_eq!(loaded.name, "beta");
    assert!(!loaded.suspended);
  }));
}

#[test]
fn mock_adb1_token_issue_verify_list_and_revoke() {
  use anydb_spi_tenant::{ApiTokenIssueReq, ApiTokenListReq, ApiTokenRevokeReq, ApiTokenVerifyReq};

  let plane = MockTenantPlane::new();
  block_on(Box::pin(async {
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    let root = PrincipalId::new(1).expect("root principal");
    plane
      .add_principal(
        TenantId::ROOT,
        root,
        "root",
        CapMask::from_raw(CAP_CLUSTER_ADMIN),
        true,
      )
      .unwrap();
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: root,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: Some(root),
        label: "mock",
        engine_mask: EngineMask::from_raw(1_u64 << EngineId::SYS.get()),
        cap_mask: CapMask::from_raw(CAP_CLUSTER_ADMIN),
        resource_id: None,
        expires_ms: None,
      })
      .await
      .unwrap();
    assert!(issued.token.starts_with("adb1."));
    let principal = plane
      .verify_api_token(ApiTokenVerifyReq {
        token: &issued.token,
        engine_id: EngineId::SYS,
        required_cap: CapMask::from_raw(CAP_CLUSTER_ADMIN),
        require_root_cluster_admin: true,
        resource_id: None,
      })
      .await
      .unwrap();
    assert_eq!(principal.credential_id, issued.credential_id);
    let listed = plane
      .list_api_tokens(ApiTokenListReq {
        tenant_id: TenantId::ROOT,
        caller_principal_id: root,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        principal_id: None,
      })
      .await
      .unwrap();
    assert_eq!(listed.len(), 1);
    assert!(
      plane
        .revoke_api_token(ApiTokenRevokeReq {
          tenant_id: TenantId::ROOT,
          caller_principal_id: root,
          caller_scope: None,
          caller_engine_mask: None,
          caller_resource_id: None,
          credential_id: issued.credential_id,
        })
        .await
        .unwrap()
    );
    assert!(matches!(
      plane
        .verify_api_token(ApiTokenVerifyReq {
          token: &issued.token,
          engine_id: EngineId::SYS,
          required_cap: CapMask::EMPTY,
          require_root_cluster_admin: false,
          resource_id: None,
        })
        .await,
      Err(TenantErr::InvalidCredential)
    ));
  }));
}
