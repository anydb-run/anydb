use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::CdcSource;
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq, MAX_TENANT_DEPTH, TenantErr};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::{
  ACCESS_KEY_LEN, AccessKeyId, CAP_TENANT_ADMIN, Error, RESOURCE_RETIRED, ResourceArgs,
  TenantPlane, is_valid_route_slug, parse_tenant_route,
};
use hio_sync::AbortSource;

use super::common::{block_on, drain_cdc, hub, session};

#[test]
fn tenant_tree_depth_conflict_and_immutable_move() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let mut current = TenantId::ROOT;
    for level in 0..(MAX_TENANT_DEPTH - 1) {
      let meta = plane
        .create_tenant(TenantId::ROOT, current, &format!("level{level}"), None)
        .await
        .expect("child");
      assert_eq!(meta.ancestor_li.len(), level + 2);
      current = TenantId::new(meta.tenant_id).expect("tenant id");
    }
    let err = plane
      .create_tenant(TenantId::ROOT, current, "too-deep", None)
      .await
      .expect_err("depth limit");
    assert!(matches!(err, Error::Spi(TenantErr::DepthExceeded)));

    let first = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "alpha", Some("slug-a"))
      .await
      .expect("alpha");
    let dup = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "alpha", None)
      .await
      .expect_err("duplicate sibling");
    assert!(matches!(dup, Error::Conflict));
    let other_parent = TenantId::new(first.tenant_id).expect("id");
    let nested = plane
      .create_tenant(TenantId::ROOT, other_parent, "alpha", None)
      .await
      .expect("same name different parent");
    assert_ne!(nested.tenant_id, first.tenant_id);
    let slug_dup = plane
      .create_tenant(TenantId::ROOT, other_parent, "beta", Some("slug-a"))
      .await
      .expect_err("duplicate slug");
    assert!(matches!(slug_dup, Error::Conflict));
    let bad_slug = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "badsl", Some("Bad_Slug"))
      .await
      .expect_err("invalid route slug");
    assert!(matches!(
      bad_slug,
      Error::Spi(TenantErr::InvalidArgument(_))
    ));
    assert_eq!(parse_tenant_route("#42"), TenantId::new(42));
    assert!(parse_tenant_route("42").is_none());
    assert!(parse_tenant_route("#0").is_none());
    assert!(is_valid_route_slug("acme-1"));
    assert!(!is_valid_route_slug("Acme"));
    let quota_parent_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "quota-parent", None)
      .await
      .expect("quota parent");
    let quota_parent = TenantId::new(quota_parent_meta.tenant_id).expect("id");
    plane
      .mutate_tenant(TenantId::ROOT, quota_parent, |meta| meta.child_limit = 1)
      .await
      .expect("set child limit");
    plane
      .create_tenant(TenantId::ROOT, quota_parent, "first", None)
      .await
      .expect("first child within quota");
    let over_quota = plane
      .create_tenant(TenantId::ROOT, quota_parent, "second", None)
      .await
      .expect_err("child quota exceeded");
    assert!(matches!(over_quota, Error::Spi(TenantErr::QuotaExceeded)));
    assert!(matches!(
      plane
        .set_suspended(TenantId::ROOT, TenantId::ROOT, true)
        .await,
      Err(Error::PermissionDenied)
    ));
    assert!(matches!(
      plane
        .delete_tenant(TenantId::ROOT, TenantId::ROOT, false)
        .await,
      Err(Error::PermissionDenied)
    ));
    let moved = plane
      .move_tenant(TenantId::ROOT, other_parent, TenantId::ROOT)
      .await;
    assert!(matches!(moved, Err(Error::Unsupported(_))));
    let loaded = plane
      .load_tenant(other_parent)
      .await
      .expect("load")
      .expect("meta");
    assert_eq!(loaded.parent_id, TenantId::ROOT.get());
  });
}

#[test]
fn access_key_id_is_self_routing_and_checksummed() {
  let tenant = TenantId::new(42).expect("id");
  let key = AccessKeyId::encode(tenant, 7);
  assert_eq!(key.as_bytes().len(), ACCESS_KEY_LEN);
  let decoded = AccessKeyId::from_raw(key.as_bytes()).expect("valid key");
  assert_eq!(decoded.tenant_id(), Some(tenant));
  assert_eq!(decoded.seq(), 7);
  let mut tampered = key.as_bytes().to_vec();
  tampered[12] ^= 0xFF;
  assert!(AccessKeyId::from_raw(&tampered).is_none());
  assert!(AccessKeyId::from_raw(&key.as_bytes()[..15]).is_none());
}

#[test]
fn parent_freeze_is_one_put_and_blocks_all_descendants() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let parent_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "big", None)
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("parent id");
    for index in 0..10_000u32 {
      plane
        .create_tenant(TenantId::ROOT, parent, &format!("c{index:05}"), None)
        .await
        .expect("child");
    }
    let children = plane.children_of(parent).await.expect("children");
    assert_eq!(children.len(), 10_000);
    let child = children[0];
    assert!(!plane.cached_gate(child).suspended);
    let before_ts = drain_cdc(&store).await;
    plane
      .set_suspended(TenantId::ROOT, parent, true)
      .await
      .expect("freeze");
    let delta = store
      .poll_cdc(before_ts, 100, None)
      .await
      .expect("cdc delta");
    assert_eq!(
      delta.event_li.len(),
      1,
      "freeze must issue exactly one KV Put"
    );
    assert!(plane.cached_gate(parent).suspended);
    assert!(plane.cached_gate(child).suspended);
    assert!(plane.cached_gate(children[9_999]).suspended);
  });
}

#[test]
fn authentication_authorization_and_gate_policy() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "acme", Some("acme"))
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("child id");
    let child_admin = session(child, 1, EngineId::PG, CapMask::ALL);
    let principal = plane
      .create_principal(&child_admin, "user", CapMask::from_raw(0b11))
      .await
      .expect("principal");
    let _ = plane
      .create_principal(&child_admin, "user", CapMask::from_raw(0b1))
      .await
      .expect_err("duplicate principal");
    plane
      .bind_credential(
        &child_admin,
        principal.principal_id,
        EngineId::PG,
        1,
        b"s3cr3t",
      )
      .await
      .expect("credential");
    let abort = AbortSource::new();
    let tok = abort.token();
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      tenant_hint: Some("acme"),
      sni_host: None,
      principal_name: "user",
      database_name: "",
      is_tls: true,
      default_tenant: None,
    };
    let lookup = plane.resolve_auth(&req, None, &tok).await.expect("resolve");
    assert_eq!(lookup.tenant.tenant_id, child.get());
    assert_eq!(lookup.principal.principal_id, principal.principal_id);
    assert!(lookup.cred_li.iter().any(|c| c.secret == b"s3cr3t"));
    assert!(!lookup.cred_li.iter().any(|c| c.secret == b"wrong"));
    let user_session = session(
      child,
      principal.principal_id,
      EngineId::PG,
      CapMask::from_raw(0b11),
    );
    let plain = EngineLoginReq {
      is_tls: false,
      ..req
    };
    let plain_lookup = plane
      .resolve_auth(&plain, None, &tok)
      .await
      .expect("plain resolve");
    assert_eq!(plain_lookup.tenant.tenant_id, child.get());
    assert_eq!(plain_lookup.principal.principal_id, principal.principal_id);
    plane
      .mutate_tenant(TenantId::ROOT, child, |meta| meta.require_tls = true)
      .await
      .expect("tls policy");
    assert_eq!(
      plane.resolve_auth(&plain, None, &tok).await,
      Err(TenantErr::PermissionDenied)
    );
    let tls_lookup = plane
      .resolve_auth(&req, None, &tok)
      .await
      .expect("tls resolve");
    assert_eq!(tls_lookup.tenant.tenant_id, child.get());
    assert_eq!(tls_lookup.principal.principal_id, principal.principal_id);
    plane
      .mutate_tenant(TenantId::ROOT, child, |meta| meta.quota_exceeded = true)
      .await
      .expect("quota");
    assert_eq!(
      plane.resolve_auth(&req, None, &tok).await,
      Err(TenantErr::GateBlocked)
    );
    plane
      .mutate_tenant(TenantId::ROOT, child, |meta| {
        meta.quota_exceeded = false;
        meta.engine_mask =
          EngineMask::ALL.raw() & !EngineMask::one(EngineId::PG).expect("pg bit").raw();
      })
      .await
      .expect("mask");
    assert_eq!(
      plane.resolve_auth(&req, None, &tok).await,
      Err(TenantErr::GateBlocked)
    );
    plane
      .mutate_tenant(TenantId::ROOT, child, |meta| {
        meta.engine_mask = EngineMask::ALL.raw()
      })
      .await
      .expect("restore");
    let reader = plane
      .create_principal(&child_admin, "reader", CapMask::from_raw(0b01))
      .await
      .expect("reader");
    let resource = plane
      .provision_resource(
        &hub(),
        &ResourceArgs {
          caller: &user_session,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "bucket-a",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect("resource");
    plane
      .create_grant(
        &child_admin,
        resource.resource_id,
        reader.principal_id,
        CapMask::from_raw(0b01),
      )
      .await
      .expect("grant");
    let reader_session = session(
      child,
      reader.principal_id,
      EngineId::S3,
      CapMask::from_raw(0b01),
    );
    let grant_only_session = session(child, reader.principal_id, EngineId::S3, CapMask::EMPTY);
    let resource_id = anydb_spi_type::ResourceId::new(resource.resource_id).expect("rid");
    assert!(
      plane
        .authorize(
          &reader_session,
          resource_id,
          CapMask::from_raw(0b01),
          None,
          &tok
        )
        .await
        .expect("authorize")
    );
    assert!(
      !plane
        .authorize(
          &grant_only_session,
          resource_id,
          CapMask::from_raw(0b01),
          None,
          &tok
        )
        .await
        .expect("single-sided grant without session cap must be denied")
    );
    assert!(
      !plane
        .authorize(
          &reader_session,
          resource_id,
          CapMask::from_raw(0b10),
          None,
          &tok
        )
        .await
        .expect("authorize")
    );
    let sibling_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "other", None)
      .await
      .expect("sibling");
    let sibling = TenantId::new(sibling_meta.tenant_id).expect("id");
    let sibling_session = session(sibling, 1, EngineId::S3, CapMask::ALL);
    assert!(
      !plane
        .authorize(
          &sibling_session,
          resource_id,
          CapMask::from_raw(0b01),
          None,
          &tok
        )
        .await
        .expect("authorize")
    );
    let mut lease_lookup = tls_lookup;
    lease_lookup.principal.principal_id =
      PrincipalId::new(principal.principal_id).expect("pid").get();
    let lease = plane
      .acquire_conn_lease(&lease_lookup, None, &tok)
      .await
      .expect("lease");
    plane.release_conn_lease(lease).await.expect("release");
    let root_admin = session(TenantId::ROOT, 1, EngineId::PG, CapMask::ALL);
    let admin_one = plane
      .create_principal(
        &root_admin,
        "admin-one",
        CapMask::from_raw(CAP_TENANT_ADMIN),
      )
      .await
      .expect("admin one");
    let admin_two = plane
      .create_principal(
        &root_admin,
        "admin-two",
        CapMask::from_raw(CAP_TENANT_ADMIN),
      )
      .await
      .expect("admin two");
    plane
      .disable_principal(&root_admin, admin_one.principal_id)
      .await
      .expect("disable one of two root admins");
    let last_admin = plane
      .disable_principal(&root_admin, admin_two.principal_id)
      .await
      .expect_err("last root admin is protected");
    assert!(matches!(last_admin, Error::PermissionDenied));
  });
}

#[test]
fn multi_engine_resource_directory_and_tenant_isolation() {
  block_on(async {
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
    assert!(
      plane
        .resource_by_name(tenant_a, "ns", EngineId::S3.get(), "shared")
        .await
        .expect("by name")
        .is_none()
    );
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
  });
}

#[test]
fn cascade_retirement_freezes_then_drains_and_reuses_names() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let parent_meta = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "parent",
        Some("parent-slug"),
      )
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("id");
    let child_meta = plane
      .create_tenant(TenantId::ROOT, parent, "child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");
    let grandchild_meta = plane
      .create_tenant(TenantId::ROOT, child, "grandchild", None)
      .await
      .expect("grandchild");
    let grandchild = TenantId::new(grandchild_meta.tenant_id).expect("id");
    let child_session = session(child, 1, EngineId::S3, CapMask::ALL);
    plane
      .provision_resource(
        &hub(),
        &ResourceArgs {
          caller: &child_session,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "bucket",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect("resource");
    let blocked = plane
      .delete_tenant(TenantId::ROOT, parent, false)
      .await
      .expect_err("children and resources block");
    assert!(matches!(blocked, Error::Conflict));
    let started = plane
      .delete_tenant(TenantId::ROOT, parent, true)
      .await
      .expect("cascade start");
    assert!(!started);
    assert!(plane.cached_gate(parent).suspended);
    assert!(plane.cached_gate(child).suspended);
    assert!(plane.cached_gate(grandchild).suspended);
    let steps = plane.drain_retire_with_hub(&hub()).await.expect("drain");
    assert!(steps >= 3);
    assert!(plane.load_tenant(parent).await.expect("load").is_none());
    assert!(plane.load_tenant(child).await.expect("load").is_none());
    assert!(plane.load_tenant(grandchild).await.expect("load").is_none());
    assert!(
      plane
        .children_of(TenantId::ROOT)
        .await
        .expect("children")
        .is_empty()
    );
    let recreated_parent = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "parent",
        Some("parent-slug"),
      )
      .await
      .expect("reuse parent name and slug");
    assert_ne!(recreated_parent.tenant_id, parent_meta.tenant_id);
    let recreated_child = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::new(recreated_parent.tenant_id).expect("id"),
        "child",
        None,
      )
      .await
      .expect("reuse child name");
    assert_ne!(recreated_child.tenant_id, child_meta.tenant_id);
  });
}
