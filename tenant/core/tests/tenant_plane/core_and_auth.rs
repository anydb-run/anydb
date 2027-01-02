use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::CdcSource;
use anydb_spi_tenant::{CapMask, EngineAuthSpi, EngineLoginReq, MAX_TENANT_DEPTH, TenantErr};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_tenant::{
  ACCESS_KEY_LEN, AccessKeyId, AllocCategory, CAP_TENANT_ADMIN, Error, ResourceArgs, TenantPlane,
  format_s3_access_key_u64, is_valid_route_slug, parse_tenant_route,
};
use hio_sync::AbortSource;

use super::common::{block_on, drain_cdc, hub, session};

#[path = "core_and_auth/rename_and_alloc.rs"]
mod rename_and_alloc;
#[path = "core_and_auth/resources_and_grants.rs"]
mod resources_and_grants;

#[test]
fn child_inherits_policy_without_parent_local_state() {
  block_on(Box::pin(async {
    let root = TenantId::ROOT;
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    plane
      .mutate_tenant(root, root, |parent| {
        parent.require_tls = true;
        parent.child_limit = 7;
        parent.resource_limit = 11;
        parent.timeout_ceiling = 4100;
        parent.has_subtree_sys_rule = true;
        parent.has_local_rule_mask = 3;
      })
      .await
      .expect("set policy");
    let child = plane
      .create_tenant(root, root, "child", None)
      .await
      .expect("create child");
    assert!(child.require_tls);
    assert!(child.has_subtree_sys_rule);
    assert_eq!(child.child_limit, 7);
    assert_eq!(child.resource_limit, 11);
    assert_eq!(child.timeout_ceiling, 4100);
    assert_eq!(child.has_local_rule_mask, 0);
    assert_eq!(child.epoch, 1);
    assert!(!child.suspended && !child.quota_exceeded);
  }));
}

#[test]
fn g01_reserved_locality_fields_round_trip_for_tenant_and_resources() {
  block_on(Box::pin(async {
    let plane = TenantPlane::new(MemKvStore::new()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let root = TenantId::ROOT;
    let child = plane
      .create_tenant(root, root, "g01", None)
      .await
      .expect("child");
    let child_id = TenantId::new(child.tenant_id).expect("child id");
    assert_eq!(
      (
        child.home_region,
        child.jurisdiction_tag,
        child.jurisdiction_custom,
        child.default_kek_id
      ),
      (0, 0, 0, 0)
    );

    plane
      .mutate_tenant(root, child_id, |meta| {
        meta.home_region = 7;
        meta.jurisdiction_tag = 2;
        meta.jurisdiction_custom = 9;
        meta.default_kek_id = 0x0a0b_0c0d;
      })
      .await
      .expect("update reserved tenant fields");
    let loaded = plane
      .load_tenant(child_id)
      .await
      .expect("load")
      .expect("tenant exists");
    assert_eq!(
      (
        loaded.home_region,
        loaded.jurisdiction_tag,
        loaded.jurisdiction_custom,
        loaded.default_kek_id
      ),
      (7, 2, 9, 0x0a0b_0c0d)
    );

    let caller = session(child_id, 1, EngineId::S3, CapMask::ALL);
    let resource = plane
      .provision_resource(
        &hub(),
        &ResourceArgs {
          caller: &caller,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "bucket",
          config: b"cfg",
          password: None,
        },
      )
      .await
      .expect("resource");
    assert_eq!(
      (
        resource.home_region,
        resource.jurisdiction_tag,
        resource.jurisdiction_custom,
        resource.default_kek_id
      ),
      (0, 0, 0, 0)
    );
    let loaded_resource = plane
      .get_resource(child_id, resource.resource_id)
      .await
      .expect("get resource")
      .expect("resource exists");
    assert_eq!(
      (
        loaded_resource.home_region,
        loaded_resource.jurisdiction_tag,
        loaded_resource.jurisdiction_custom,
        loaded_resource.default_kek_id
      ),
      (0, 0, 0, 0)
    );
  }));
}

#[test]
fn tenant_tree_depth_conflict_and_immutable_move() {
  block_on(Box::pin(async {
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
  }));
}

#[test]
fn access_key_id_is_self_routing_and_checksummed() {
  let tenant = TenantId::new(0x0123_4567_89ab_cdef).expect("id");
  let high_cred = 0xfedc_ba98_7654_3210_u64;
  let key = AccessKeyId::encode_u64(tenant, high_cred);
  assert_eq!(key.as_bytes().len(), ACCESS_KEY_LEN);
  let ak2_str = key.format_ak2();
  assert_eq!(ak2_str, format_s3_access_key_u64(tenant, high_cred));
  assert!(ak2_str.starts_with("AK2"));
  assert_eq!(ak2_str.len(), 51);
  let decoded = AccessKeyId::from_raw(key.as_bytes()).expect("valid key");
  assert_eq!(decoded.tenant_id(), Some(tenant));
  assert_eq!(decoded.credential_id(), high_cred);
  assert_eq!(AccessKeyId::parse_ak2(&ak2_str), Some(decoded));
  assert_eq!(
    AccessKeyId::parse_ak2(&ak2_str.to_ascii_lowercase()),
    Some(decoded)
  );
  // Any changed payload or tag byte must fail validation.
  for index in 0..ACCESS_KEY_LEN {
    let mut bytes = key.as_bytes().to_vec();
    bytes[index] ^= 0x01;
    assert!(
      AccessKeyId::from_raw(&bytes).is_none(),
      "byte {index} must be covered by version/tag check"
    );
  }
  assert!(AccessKeyId::from_raw(&key.as_bytes()[..ACCESS_KEY_LEN - 1]).is_none());
  assert!(AccessKeyId::parse_ak2("AK00000000000000010000000000000001").is_none());
  let zero_tid_raw = [
    2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0,
  ];
  assert!(AccessKeyId::from_raw(&zero_tid_raw).is_none());
}

#[test]
fn allocator_categories_round_trip_and_reject_unknown_values() {
  let known: [(AllocCategory, u8, &[u8]); 10] = [
    (AllocCategory::Tenant, 1, b"tenant_id"),
    (AllocCategory::Principal, 2, b"principal_id"),
    (AllocCategory::Credential, 3, b"credential_id"),
    (AllocCategory::Resource, 4, b"resource_id"),
    (AllocCategory::Grant, 5, b"grant_id"),
    (AllocCategory::TriggerError, 6, b"trigger_error"),
    (AllocCategory::Event, 7, b"event_id"),
    (AllocCategory::RetireTask, 8, b"retire_task"),
    (AllocCategory::S3Blob, 9, b"s3_blob"),
    (AllocCategory::S3Upload, 10, b"s3_upload"),
  ];
  for (category, code, name) in known {
    assert_eq!(category.code(), code);
    assert_eq!(AllocCategory::from_code(code), Some(category));
    assert_eq!(AllocCategory::from_name(name), Some(category));
  }
  for raw in 0u8..=u8::MAX {
    let expected = known
      .iter()
      .find(|(_, code, _)| *code == raw)
      .map(|(category, ..)| *category);
    assert_eq!(AllocCategory::from_code(raw), expected);
  }
  let unknown_names: [&[u8]; 4] = [b"", b"trigger_rule", b"unknown_category", b"s3_blob_extra"];
  for name in unknown_names {
    assert_eq!(AllocCategory::from_name(name), None);
  }
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    for (category, _, name) in known {
      let first = plane.alloc_global(name).await.expect("known category");
      assert!(first >= 1);
      assert_eq!(
        plane.alloc_global(name).await.expect("named allocation"),
        first + 1
      );
      assert_eq!(
        plane.alloc_id(category).await.expect("typed allocation"),
        first + 2
      );
    }
    for name in unknown_names {
      assert_eq!(
        plane.alloc_global(name).await,
        Err(Error::Unsupported("unknown global_alloc category"))
      );
    }
    for raw in [0u8, 11, 200, 255] {
      assert_eq!(
        plane.alloc_global_u8(raw).await,
        Err(Error::Unsupported("unknown global_alloc category"))
      );
    }
  }));
}

#[test]
fn parent_freeze_is_one_put_and_blocks_all_descendants() {
  block_on(Box::pin(async {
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
  }));
}

#[test]
fn authentication_authorization_and_gate_policy() {
  block_on(Box::pin(async {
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
    let resource_id = ResourceId::new(resource.resource_id).expect("rid");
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
  }));
}

#[test]
fn cascade_retirement_freezes_then_drains_and_reuses_names() {
  block_on(Box::pin(async {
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
  }));
}
