//! Resource directory, principal binding, and grant constraint tests.

use anydb_base::now_ms;
use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{GrantRow, PrincipalPgRow, PrincipalPgRowKey, ResourceRow, ResourceRowKey};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  AuthorizeSyncReq, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub,
  ProvisionReq, ProvisionRes, RetireReq, TenantErr, TenantResult,
};
use anydb_spi_type::{DatabaseId, EngineId, EngineMask, ResourceId, SchemaId, TenantId};
use anydb_tenant::{
  CAP_TENANT_ADMIN, Error, RESOURCE_RETIRED, ResourceArgs, ResourceState, TenantPlane,
  is_grant_active,
};
use hio_sync::AbortSource;

use super::super::common::{block_on, hub, session};

async fn set_grant_expiry(
  plane: &TenantPlane<MemKvStore>,
  tenant: TenantId,
  resource_id: Option<u64>,
  principal_id: u64,
  expires_ms: Option<u64>,
) {
  let mut txn = plane
    .rel()
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      GrantRow::TABLE,
    )
    .await
    .unwrap();
  let mut row = GrantRow::lookup(&txn, tenant.get(), resource_id, principal_id)
    .await
    .unwrap()
    .unwrap();
  row.expires_ms = expires_ms;
  GrantRow::put(&mut txn, &row).await.unwrap();
  txn.commit().await.unwrap();
}

#[test]
fn multi_engine_resource_directory_and_tenant_isolation() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let tenant_a_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-a", None)
      .await
      .expect("a");
    let tenant_b_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "tenant-b", None)
      .await
      .expect("b");
    let tenant_a = TenantId::new(tenant_a_meta.tenant_id).expect("id");
    let tenant_b = TenantId::new(tenant_b_meta.tenant_id).expect("id");
    let session_a = session(tenant_a, 1, EngineId::S3, CapMask::ALL);
    let session_b = session(tenant_b, 1, EngineId::S3, CapMask::ALL);
    let hub = hub();
    let bucket_a = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "shared",
          config: b"v1",
          password: None,
        },
      )
      .await
      .expect("bucket a");
    let bucket_b = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &session_b,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "shared",
          config: b"v1",
          password: None,
        },
      )
      .await
      .expect("bucket b");
    assert_ne!(bucket_a.resource_id, bucket_b.resource_id);
    assert!(bucket_a.credential_id.is_none());
    assert_eq!(
      plane
        .resources_of(tenant_a)
        .await
        .expect("a resources")
        .len(),
      1
    );
    assert_eq!(
      plane
        .resources_of(tenant_b)
        .await
        .expect("b resources")
        .len(),
      1
    );
    let a_name = plane
      .resource_by_name(tenant_a, "ns", EngineId::S3.get(), "shared")
      .await
      .expect("by name")
      .expect("exists");
    assert_eq!(a_name.resource_id, bucket_a.resource_id);
    let duplicate = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "shared",
          config: b"v1",
          password: None,
        },
      )
      .await
      .expect_err("duplicate name");
    assert!(matches!(duplicate, Error::Conflict));
    let pg_same_name = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "ns",
          engine_id: EngineId::PG,
          name: "shared",
          config: b"pgcfg",
          password: Some(b"pw"),
        },
      )
      .await
      .expect("pg resource");
    assert!(pg_same_name.credential_id.expect("pg credential id") > 0);
    assert_ne!(pg_same_name.resource_id, bucket_a.resource_id);
    let no_password = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "ns",
          engine_id: EngineId::PG,
          name: "other_db",
          config: b"pgcfg",
          password: None,
        },
      )
      .await
      .expect_err("required password");
    assert!(matches!(
      no_password,
      Error::Spi(TenantErr::InvalidCredential)
    ));
    let unknown = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "ns",
          engine_id: EngineId::DNS,
          name: "zone",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect_err("unregistered engine");
    assert!(matches!(
      unknown,
      Error::Spi(TenantErr::EngineNotRegistered)
    ));
    let old_incarnation = bucket_a.incarnation;
    let retired = plane
      .retire_resource(&hub, &session_a, bucket_a.resource_id, false)
      .await
      .expect("retire");
    assert_eq!(retired.state, RESOURCE_RETIRED);
    assert_eq!(retired.lifecycle_state(), Some(ResourceState::Retired));
    assert_eq!(retired.name, "shared");
    assert!(
      plane
        .resource_by_name(tenant_a, "ns", EngineId::S3.get(), "shared")
        .await
        .expect("by name")
        .is_none()
    );
    // Retiring/retired ResourceRow keeps its original name without `#retiring:`/`#retired:` suffix.
    let rtxn = plane
      .rel()
      .begin(
        tenant_a,
        DatabaseId::new(0),
        SchemaId::new(0),
        ResourceRow::TABLE,
      )
      .await
      .unwrap();
    let retired_row = ResourceRow::get(
      &rtxn,
      &ResourceRowKey {
        tenant_id: tenant_a.get(),
        resource_id: bucket_a.resource_id,
      },
    )
    .await
    .unwrap()
    .expect("retired row");
    rtxn.rollback().await.unwrap();
    assert_eq!(retired_row.name, "shared");
    assert_eq!(retired_row.state, ResourceState::Retired.as_u8());

    // Namespace/name pairs containing colons never collide on incarnation counters,
    // and `#retiring:`/`#retired:` literal text in resource names is preserved verbatim.
    struct RawNameAdapter;
    impl EngineAdapterSpi for RawNameAdapter {
      const ENGINE_ID: EngineId = EngineId::VALKEY;
      const ENGINE_NAME: &'static str = "raw";
      fn credential_mode() -> CredentialMode {
        CredentialMode::None
      }
      fn validate_resource_name(name: &str) -> TenantResult<()> {
        if name.is_empty() {
          Err(TenantErr::InvalidResourceName(name.into()))
        } else {
          Ok(())
        }
      }
      fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
        Ok(bytes.to_vec())
      }
      fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
        Ok(CredentialPayload::new(kind, bytes.to_vec()))
      }
      async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
        Ok(ProvisionRes {
          resource_id: req.resource_id,
          incarnation: req.incarnation,
        })
      }
      async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
        Ok(())
      }
    }
    let raw_hub = EngineHub::empty().with(RawNameAdapter);
    let col_a = plane
      .provision_resource(
        &raw_hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "a:b",
          engine_id: EngineId::VALKEY,
          name: "c",
          config: b"v1",
          password: None,
        },
      )
      .await
      .expect("a:b / c");
    let col_b = plane
      .provision_resource(
        &raw_hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "a",
          engine_id: EngineId::VALKEY,
          name: "b:c",
          config: b"v1",
          password: None,
        },
      )
      .await
      .expect("a / b:c");
    assert_eq!(col_a.incarnation, 1);
    assert_eq!(col_b.incarnation, 1);
    plane
      .retire_resource(&raw_hub, &session_a, col_a.resource_id, false)
      .await
      .unwrap();
    let col_a_v2 = plane
      .provision_resource(
        &raw_hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "a:b",
          engine_id: EngineId::VALKEY,
          name: "c",
          config: b"v2",
          password: None,
        },
      )
      .await
      .expect("a:b / c v2");
    assert_eq!(col_a_v2.incarnation, 2);

    let literal_suffix_name = format!("bucket#retiring:{}", bucket_a.resource_id);
    let literal_res = plane
      .provision_resource(
        &raw_hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "ns",
          engine_id: EngineId::VALKEY,
          name: &literal_suffix_name,
          config: b"v1",
          password: None,
        },
      )
      .await
      .expect("literal suffix name");
    let literal_retired = plane
      .retire_resource(&raw_hub, &session_a, literal_res.resource_id, false)
      .await
      .unwrap();
    assert_eq!(literal_retired.name, literal_suffix_name);
    let recreated = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &session_a,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "shared",
          config: b"v2",
          password: None,
        },
      )
      .await
      .expect("recreate");
    assert_ne!(recreated.resource_id, bucket_a.resource_id);
    assert!(recreated.incarnation > old_incarnation);
    plane
      .mutate_tenant(TenantId::ROOT, tenant_b, |meta| meta.resource_limit = 1)
      .await
      .expect("set resource limit");
    let over_resource = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &session_b,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "extra",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect_err("resource quota exceeded");
    assert!(matches!(
      over_resource,
      Error::Spi(TenantErr::QuotaExceeded)
    ));
  }));
}

#[test]
fn principals_credentials_and_grants_require_local_references() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).unwrap();
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    let root = TenantId::ROOT;
    let missing = session(TenantId::new(99).unwrap(), 1, EngineId::PG, CapMask::ALL);
    assert!(matches!(
      plane
        .create_principal(&missing, "alice", CapMask::ALL)
        .await,
      Err(Error::NotFound)
    ));
    let child = plane.create_tenant(root, root, "acme", None).await.unwrap();
    let tenant = TenantId::new(child.tenant_id).unwrap();
    let admin = session(tenant, 1, EngineId::PG, CapMask::ALL);
    assert!(matches!(
      plane
        .bind_credential(&admin, 1, EngineId::PG, 1, b"pw")
        .await,
      Err(Error::NotFound)
    ));
    let alice = plane
      .create_principal(&admin, "alice", CapMask::ALL)
      .await
      .unwrap();
    assert!(alice.principal_id >= 64);
    let pg_txn = plane
      .rel()
      .begin(
        tenant,
        DatabaseId::new(0),
        SchemaId::new(0),
        PrincipalPgRow::TABLE,
      )
      .await
      .unwrap();
    let alice_pg = PrincipalPgRow::get(
      &pg_txn,
      &PrincipalPgRowKey {
        tenant_id: tenant.get(),
        principal_id: alice.principal_id,
      },
    )
    .await
    .unwrap()
    .unwrap();
    pg_txn.rollback().await.unwrap();
    assert!(alice_pg.pg_oid >= 16_384);
    let global = plane
      .get_grant(tenant, None, alice.principal_id)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(global.resource_id, None);
    assert_eq!(global.grantor_id, None);
    assert!(matches!(
      plane.get_grant(tenant, Some(0), alice.principal_id).await,
      Err(Error::InvalidRow(_))
    ));
    assert!(matches!(
      plane
        .create_grant(&admin, 0, alice.principal_id, CapMask::ALL)
        .await,
      Err(Error::InvalidRow(_))
    ));
    let mut args = ResourceArgs {
      caller: &admin,
      namespace: " ",
      engine_id: EngineId::S3,
      name: "bucket-a",
      config: b"cfg",
      password: None,
    };
    assert!(matches!(
      plane.provision_resource(&hub(), &args).await,
      Err(Error::InvalidRow(_))
    ));
    args.namespace = "ns";
    let resource = plane.provision_resource(&hub(), &args).await.unwrap();
    let id = resource.resource_id;
    let root_admin = session(root, 1, EngineId::PG, CapMask::ALL);
    for caller in [&admin, &root_admin] {
      assert!(matches!(
        plane.create_grant(caller, id, 1, CapMask::ALL).await,
        Err(Error::NotFound)
      ));
      assert!(
        plane
          .get_grant(caller.tenant_id, Some(id), 1)
          .await
          .unwrap()
          .is_none()
      );
    }
    let first = plane
      .create_grant(&admin, id, alice.principal_id, CapMask::ALL)
      .await
      .unwrap();
    assert_ne!(global.grant_id, first.grant_id);
    assert_eq!(first.grantor_id, None);
    let local = session(tenant, alice.principal_id, EngineId::S3, CapMask::ALL);
    let updated = plane
      .create_grant(&local, id, alice.principal_id, CapMask::from_raw(1))
      .await
      .unwrap();
    assert_eq!(updated.grant_id, first.grant_id);
    assert_eq!(updated.grantor_id, Some(alice.principal_id));
    assert_eq!(updated.cap_mask, 1);
    assert_eq!(
      plane
        .get_grant(tenant, Some(id), alice.principal_id)
        .await
        .unwrap(),
      Some(updated)
    );
    assert_eq!(
      plane
        .get_grant(tenant, None, alice.principal_id)
        .await
        .unwrap(),
      Some(global)
    );
  }));
}

#[test]
fn new_grants_reject_duplicate_ids_null_scopes_and_zero_references() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).unwrap();
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    let root = TenantId::ROOT;
    let original = plane.get_grant(root, None, 1).await.unwrap().unwrap();
    let insert = async |grant_id, resource_id, grantor_id| {
      let mut txn = plane
        .rel()
        .begin(root, DatabaseId::new(0), SchemaId::new(0), GrantRow::TABLE)
        .await
        .unwrap();
      let result = TenantPlane::insert_grant(
        &mut txn,
        &GrantRow {
          grant_id,
          tenant_id: root.get(),
          resource_id,
          grantor_id,
          principal_id: 1,
          ..GrantRow::default()
        },
      )
      .await;
      txn.rollback().await.unwrap();
      result
    };
    assert_eq!(
      insert(original.grant_id, Some(7), None).await,
      Err(Error::Conflict)
    );
    assert_eq!(insert(2, None, None).await, Err(Error::Conflict));
    assert!(matches!(
      insert(2, Some(0), None).await,
      Err(Error::InvalidRow(_))
    ));
    assert!(matches!(
      insert(2, None, Some(0)).await,
      Err(Error::InvalidRow(_))
    ));
    assert!(matches!(
      insert(0, None, None).await,
      Err(Error::InvalidRow(_))
    ));
    assert_eq!(
      plane.get_grant(root, None, 1).await.unwrap(),
      Some(original)
    );
  }));
}

#[test]
fn expired_grants_stop_authorizing_and_granting_capabilities() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).unwrap();
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    let child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "expiry", None)
      .await
      .unwrap();
    let tenant = TenantId::new(child.tenant_id).unwrap();
    let admin = session(tenant, 1, EngineId::S3, CapMask::ALL);
    let alice = plane
      .create_principal(&admin, "alice", CapMask::from_raw(0b01))
      .await
      .unwrap();
    let resource = plane
      .provision_resource(
        &hub(),
        &ResourceArgs {
          caller: &admin,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "bucket-exp",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .unwrap();
    plane
      .create_grant(
        &admin,
        resource.resource_id,
        alice.principal_id,
        CapMask::from_raw(0b01),
      )
      .await
      .unwrap();
    assert_eq!(
      plane
        .get_grant(tenant, Some(resource.resource_id), alice.principal_id)
        .await
        .unwrap()
        .unwrap()
        .expires_ms,
      None
    );
    let resource_id = ResourceId::new(resource.resource_id).unwrap();
    let alice_session = session(
      tenant,
      alice.principal_id,
      EngineId::S3,
      CapMask::from_raw(0b01),
    );
    let abort = AbortSource::new();
    let token = abort.token();
    let cap = CapMask::from_raw(0b01);
    let expired_at = now_ms().saturating_sub(1);
    let live_until = now_ms().saturating_add(60_000);
    assert!(!is_grant_active(Some(live_until), live_until));
    assert!(is_grant_active(None, live_until));

    set_grant_expiry(
      &plane,
      tenant,
      Some(resource.resource_id),
      alice.principal_id,
      Some(expired_at),
    )
    .await;
    assert!(
      !plane
        .authorize_with_sync(
          AuthorizeSyncReq {
            session: &alice_session,
            resource_id,
            cap,
            deadline: None,
            abort: &token,
          },
          || false,
        )
        .await
        .unwrap()
    );
    set_grant_expiry(
      &plane,
      tenant,
      Some(resource.resource_id),
      alice.principal_id,
      Some(live_until),
    )
    .await;
    assert!(
      plane
        .authorize_with_sync(
          AuthorizeSyncReq {
            session: &alice_session,
            resource_id,
            cap,
            deadline: None,
            abort: &token,
          },
          || false,
        )
        .await
        .unwrap()
    );

    set_grant_expiry(&plane, tenant, None, alice.principal_id, Some(expired_at)).await;
    assert_eq!(
      plane
        .get_principal(tenant, alice.principal_id)
        .await
        .unwrap()
        .unwrap()
        .cap_mask,
      0
    );
    set_grant_expiry(&plane, tenant, None, alice.principal_id, Some(live_until)).await;
    assert_eq!(
      plane
        .get_principal(tenant, alice.principal_id)
        .await
        .unwrap()
        .unwrap()
        .cap_mask,
      0b01
    );

    let root_admin = session(TenantId::ROOT, 1, EngineId::PG, CapMask::ALL);
    let admin_one = plane
      .create_principal(
        &root_admin,
        "admin-one",
        CapMask::from_raw(CAP_TENANT_ADMIN),
      )
      .await
      .unwrap();
    let admin_two = plane
      .create_principal(
        &root_admin,
        "admin-two",
        CapMask::from_raw(CAP_TENANT_ADMIN),
      )
      .await
      .unwrap();
    set_grant_expiry(
      &plane,
      TenantId::ROOT,
      None,
      admin_two.principal_id,
      Some(expired_at),
    )
    .await;
    assert!(matches!(
      plane
        .disable_principal(&root_admin, admin_one.principal_id)
        .await,
      Err(Error::PermissionDenied)
    ));
    set_grant_expiry(
      &plane,
      TenantId::ROOT,
      None,
      admin_two.principal_id,
      Some(live_until),
    )
    .await;
    plane
      .disable_principal(&root_admin, admin_one.principal_id)
      .await
      .unwrap();
  }));
}
