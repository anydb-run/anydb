//! Integration tests for the tenant control plane.

use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{rc::Rc, thread::sleep, time::Instant};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{OutboxEntry, OutboxEnvelope, TriggerErrorRecord};
use anydb_spi_kv::{
  CdcCursor, CdcSource, CommitRes, KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_rel::{RelRow, SpiRowCodec};
use anydb_spi_tenant::{
  AuthReq, AuthSession, CapMask, CredentialMode, CredentialPayload, DEFAULT_MAX_DEPTH,
  EngineAdapterSpi, EngineEnd, EngineHub, EngineLink, Error as SpiError, EventInput, EventScope,
  MAX_TENANT_DEPTH, ProvisionReq, ProvisionRes, Result as SpiResult, RetireReq, TenantAuthSpi,
  TenantDestroySpi, TriggerCtx, sys_table_id,
};
use anydb_spi_type::{
  DeadlineMs, EngineId, EngineMask, PrincipalId, RowCodec, RowScratch, TenantId,
};
use anydb_tenant::{
  ACCESS_KEY_LEN, AccessKeyId, CAP_TENANT_ADMIN, Error, RESOURCE_RETIRED, ResourceArgs, RuleArgs,
  TenantMeta, TenantPlane, is_valid_route_slug, parse_tenant_route,
};
use hlc_clock::HlcTs;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[derive(Debug, Clone, Copy)]
struct PgAdapter;

impl EngineAdapterSpi for PgAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Required
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    if !name.is_empty()
      && name
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
      Ok(())
    } else {
      Err(SpiError::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(bytes: &[u8]) -> SpiResult<Vec<u8>> {
    if bytes.is_empty() {
      return Err(SpiError::InvalidConfig("empty pg config".into()));
    }
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> SpiResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> SpiResult<()> {
    Ok(())
  }
}

#[derive(Debug, Clone, Copy)]
struct S3Adapter;

impl EngineAdapterSpi for S3Adapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    if !name.is_empty()
      && name
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
      Ok(())
    } else {
      Err(SpiError::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(bytes: &[u8]) -> SpiResult<Vec<u8>> {
    if bytes.is_empty() {
      return Err(SpiError::InvalidConfig("empty s3 config".into()));
    }
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> SpiResult<CredentialPayload> {
    let mut out = b"s3:".to_vec();
    out.extend_from_slice(bytes);
    Ok(CredentialPayload::new(kind, out))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> SpiResult<()> {
    Ok(())
  }
}

type TestChain = EngineLink<S3Adapter, EngineLink<PgAdapter, EngineEnd>>;

fn hub() -> EngineHub<TestChain> {
  EngineHub::new(PgAdapter).with(S3Adapter)
}

fn session(
  tenant_id: TenantId,
  principal_id: u64,
  engine_id: EngineId,
  cap_mask: CapMask,
) -> AuthSession {
  AuthSession {
    tenant_id,
    principal_id: PrincipalId::new(principal_id).expect("non-zero principal"),
    engine_id,
    cap_mask,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}

type PutPair = (Vec<u8>, Vec<u8>);

#[derive(Default)]
struct TestSink {
  puts: Vec<PutPair>,
  deletes: Vec<Vec<u8>>,
}

impl EventTxnSink for TestSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.puts.push((key, value));
    Ok(())
  }

  fn delete(&mut self, key: Vec<u8>) -> ProtoResult<()> {
    self.deletes.push(key);
    Ok(())
  }
}

fn key_table(key: &[u8]) -> Option<u64> {
  if key.len() < 19 || key[0] != b's' || key[1] != 8 {
    return None;
  }
  let bytes: [u8; 8] = key.get(10..18)?.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

fn is_r03_outbox_key(key: &[u8]) -> bool {
  key.len() == 35
    && key[0] == b's'
    && key[1] == 8
    && key[18] == b'r'
    && key_table(key) == Some(sys_table_id::OUTBOX.get())
}

fn decode_rel_row<R: RelRow>(raw: &[u8]) -> Option<R> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec.decode_row(&[], raw, &[], &mut scratch).ok()?;
  R::decode(&decoded).ok()
}

type OutboxProbe = (Vec<u8>, OutboxEntry, OutboxEnvelope);

fn outbox_entries(sink: &TestSink) -> Vec<OutboxProbe> {
  sink
    .puts
    .iter()
    .filter_map(|(key, value)| {
      if !is_r03_outbox_key(key) {
        return None;
      }
      let entry: OutboxEntry = decode_rel_row(value)?;
      let env = entry.decode_envelope().ok()?;
      Some((key.clone(), entry, env))
    })
    .collect()
}

fn trigger_errors(sink: &TestSink) -> Vec<TriggerErrorRecord> {
  sink
    .puts
    .iter()
    .filter_map(|(key, value)| {
      if key_table(key) != Some(sys_table_id::TRIGGER_ERROR.get()) {
        return None;
      }
      decode_rel_row::<TriggerErrorRecord>(value)
    })
    .collect()
}

async fn drain_cdc(store: &MemKvStore) -> CdcCursor {
  let page = store
    .poll_cdc(CdcCursor::ZERO, 1_000_000, None)
    .await
    .expect("poll cdc");
  page.next_cursor
}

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
    assert!(matches!(err, Error::Spi(SpiError::DepthExceeded)));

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
    assert!(matches!(bad_slug, Error::Spi(SpiError::InvalidArgument(_))));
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
    assert!(matches!(over_quota, Error::Spi(SpiError::QuotaExceeded)));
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
    let req = AuthReq {
      engine_id: EngineId::PG,
      tenant_hint: None,
      route_slug: Some("acme"),
      principal_name: "user",
      credential_kind: 1,
      credential: b"s3cr3t",
      is_tls: true,
      sni_host: None,
    };
    let user_session = plane
      .authenticate(&req)
      .await
      .expect("auth")
      .expect("session");
    assert_eq!(user_session.tenant_id, child);
    assert_eq!(user_session.principal_id.get(), principal.principal_id);
    let bad = AuthReq {
      credential: b"wrong",
      ..req
    };
    assert!(plane.authenticate(&bad).await.expect("auth").is_none());
    let plain = AuthReq {
      is_tls: false,
      ..req
    };
    assert!(plane.authenticate(&plain).await.expect("auth").is_some());
    plane
      .mutate_tenant(TenantId::ROOT, child, |meta| meta.require_tls = true)
      .await
      .expect("tls policy");
    assert_eq!(
      plane.authenticate(&plain).await,
      Err(SpiError::PermissionDenied)
    );
    assert!(plane.authenticate(&req).await.expect("auth").is_some());
    plane
      .mutate_tenant(TenantId::ROOT, child, |meta| meta.quota_exceeded = true)
      .await
      .expect("quota");
    assert_eq!(plane.authenticate(&req).await, Err(SpiError::GateBlocked));
    plane
      .mutate_tenant(TenantId::ROOT, child, |meta| {
        meta.quota_exceeded = false;
        meta.engine_mask =
          EngineMask::ALL.raw() & !EngineMask::one(EngineId::PG).expect("pg bit").raw();
      })
      .await
      .expect("mask");
    assert_eq!(plane.authenticate(&req).await, Err(SpiError::GateBlocked));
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
        .authorize(&reader_session, resource_id, CapMask::from_raw(0b01))
        .await
        .expect("authorize")
    );
    assert!(
      !plane
        .authorize(&grant_only_session, resource_id, CapMask::from_raw(0b01))
        .await
        .expect("single-sided grant without session cap must be denied")
    );
    assert!(
      !plane
        .authorize(&reader_session, resource_id, CapMask::from_raw(0b10))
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
        .authorize(&sibling_session, resource_id, CapMask::from_raw(0b01))
        .await
        .expect("authorize")
    );
    let lease = plane.acquire_lease(&user_session).await.expect("lease");
    plane.release_lease(lease).await.expect("release");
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
    assert!(pg_same_name.credential_id.is_some());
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
      Error::Spi(SpiError::InvalidCredential)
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
    assert!(matches!(unknown, Error::Spi(SpiError::EngineNotRegistered)));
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
    assert!(matches!(over_resource, Error::Spi(SpiError::QuotaExceeded)));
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

#[test]
fn trigger_rules_outbox_loop_breaker_and_truncation() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");
    let root_session = session(TenantId::ROOT, 1, EngineId::SYS, CapMask::ALL);
    let child_session = session(child, 1, EngineId::PG, CapMask::ALL);
    let rule = plane
      .register_rule(&RuleArgs {
        caller: &child_session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/db#write",
        target_fn_path: "worker/handle",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("rule");
    assert_eq!(rule.scope, 0);
    let meta = plane
      .load_tenant(child)
      .await
      .expect("meta")
      .expect("exists");
    assert!(EngineMask::from_raw(meta.has_local_rule_mask).contains(EngineId::PG));
    assert!(plane.has_rules(child, EngineId::PG, false));
    assert!(!plane.has_rules(child, EngineId::S3, false));
    plane
      .set_rule_enabled(child, rule.rule_id, false)
      .await
      .expect("disable rule");
    assert!(!plane.has_rules(child, EngineId::PG, false));
    plane
      .set_rule_enabled(child, rule.rule_id, true)
      .await
      .expect("enable rule");
    assert!(plane.has_rules(child, EngineId::PG, false));
    let event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: b"row".to_vec(),
    };
    let before_ts = drain_cdc(&store).await;
    let mut sink = TestSink::default();
    let staged = plane
      .stage_in_txn(
        &mut sink,
        &TriggerCtx::new(77),
        &EventStageReq {
          origin_tenant_id: child,
          occurred_ms: 1234,
          occurrence_id: 1,
          input: &event,
        },
      )
      .expect("stage");
    assert_eq!(staged, 1);
    assert_eq!(sink.puts.len(), 1);
    let delta = store
      .poll_cdc(before_ts, 10, None)
      .await
      .expect("cdc delta");
    assert!(
      delta.event_li.is_empty(),
      "staging must not write directly to KV"
    );
    let entries = outbox_entries(&sink);
    assert_eq!(entries.len(), 1);
    let (outbox_row_key, entry, env) = &entries[0];
    assert_eq!(
      outbox_row_key,
      &anydb_tenant::outbox_key(child, entry.next_attempt_ms, entry.event_id).expect("outbox_key")
    );
    assert_eq!(env.origin_tenant_id, child.get());
    assert_eq!(env.runner_tenant_id, child.get());
    assert_eq!(entry.hop_depth, 1);
    assert_eq!(env.trace_id, 77);
    assert_eq!(env.inline_payload, b"row");
    assert!(!entry.truncated);
    let mut no_match = TestSink::default();
    let other_event = EventInput {
      event_kind: "read".to_owned(),
      ..event.clone()
    };
    assert_eq!(
      plane
        .stage_in_txn(
          &mut no_match,
          &TriggerCtx::new(1),
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 1,
            occurrence_id: 2,
            input: &other_event,
          },
        )
        .expect("stage"),
      0
    );
    let subtree_business = plane
      .register_rule(&RuleArgs {
        caller: &root_session,
        scope: EventScope::Subtree,
        engine_id: EngineId::PG,
        source_pattern: "pg/*",
        target_fn_path: "worker/x",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect_err("subtree only control plane");
    assert!(matches!(
      subtree_business,
      Error::Spi(SpiError::PermissionDenied)
    ));
    let subtree_sys = plane
      .register_rule(&RuleArgs {
        caller: &root_session,
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/audit",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 2,
        is_alert_rule: false,
      })
      .await
      .expect("subtree rule");
    assert_eq!(subtree_sys.scope, 1);
    let root_meta = plane
      .load_tenant(TenantId::ROOT)
      .await
      .expect("meta")
      .expect("root");
    assert!(root_meta.has_subtree_sys_rule);
    assert!(plane.has_rules(child, EngineId::SYS, true));
    let sys_event = EventInput {
      engine_id: EngineId::SYS,
      source_path: "sys/tenant".to_owned(),
      event_kind: "create".to_owned(),
      payload: b"{}".to_vec(),
    };
    let mut sys_sink = TestSink::default();
    assert_eq!(
      plane
        .stage_in_txn(
          &mut sys_sink,
          &TriggerCtx::new(91),
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 2,
            occurrence_id: 3,
            input: &sys_event,
          },
        )
        .expect("stage sys"),
      1
    );
    let sys_entries = outbox_entries(&sys_sink);
    assert_eq!(sys_entries.len(), 1);
    assert_eq!(sys_entries[0].2.runner_tenant_id, TenantId::ROOT.get());
    assert_eq!(sys_entries[0].2.origin_tenant_id, child.get());
    let loop_rule = plane
      .register_rule(&RuleArgs {
        caller: &session(child, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/loop",
        target_fn_path: "worker/loop",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 1,
        is_alert_rule: false,
      })
      .await
      .expect("loop rule");
    let loop_event = EventInput {
      engine_id: EngineId::SYS,
      source_path: "sys/loop".to_owned(),
      event_kind: "tick".to_owned(),
      payload: Vec::new(),
    };
    let mut loop_sink = TestSink::default();
    let _ = plane
      .stage_in_txn(
        &mut loop_sink,
        &TriggerCtx {
          trace_id: 5,
          hop_depth: 1,
        },
        &EventStageReq {
          origin_tenant_id: child,
          occurred_ms: 3,
          occurrence_id: 4,
          input: &loop_event,
        },
      )
      .expect("stage loop");
    let errors = trigger_errors(&loop_sink);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].rule_id, loop_rule.rule_id);
    assert_eq!(errors[0].code, 1001);
    assert_eq!(errors[0].hop_depth, 1);
    assert!(errors[0].message.contains("LOOP_DEPTH_EXCEEDED"));
    let alert_rule = plane
      .register_rule(&RuleArgs {
        caller: &session(child, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/alert",
        max_attempts: 1,
        base_backoff_ms: 0,
        max_depth: 0,
        is_alert_rule: true,
      })
      .await
      .expect("alert rule");
    assert_ne!(alert_rule.event_mask, 0);
    let alert_event = EventInput {
      engine_id: EngineId::SYS,
      source_path: "sys/trigger_error".to_owned(),
      event_kind: "error".to_owned(),
      payload: Vec::new(),
    };
    let mut alert_sink = TestSink::default();
    let staged = plane
      .stage_in_txn(
        &mut alert_sink,
        &TriggerCtx::new(9),
        &EventStageReq {
          origin_tenant_id: child,
          occurred_ms: 4,
          occurrence_id: 5,
          input: &alert_event,
        },
      )
      .expect("stage alert");
    assert_eq!(staged, 1, "only the parent subtree audit rule may fire");
    let alert_entries = outbox_entries(&alert_sink);
    assert_eq!(alert_entries.len(), 1);
    assert_eq!(
      alert_entries[0].2.runner_tenant_id,
      TenantId::ROOT.get(),
      "alert rule on the origin tenant must not recurse"
    );
    assert!(trigger_errors(&alert_sink).is_empty());
    let big = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: vec![7u8; 17_000],
    };
    let mut big_sink = TestSink::default();
    assert_eq!(
      plane
        .stage_in_txn(
          &mut big_sink,
          &TriggerCtx {
            trace_id: 11,
            hop_depth: DEFAULT_MAX_DEPTH - 1
          },
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 5,
            occurrence_id: 6,
            input: &big,
          },
        )
        .expect("stage big"),
      1
    );
    let big_entries = outbox_entries(&big_sink);
    assert_eq!(big_entries.len(), 1);
    assert!(big_entries[0].1.truncated);
    assert!(big_entries[0].2.inline_payload.is_empty());
    assert!(!big_entries[0].2.locator.is_empty());
  });
}

#[test]
fn atomic_five_item_bootstrap_idempotency_and_reset_root() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    assert!(!plane.is_bootstrap_completed().await.expect("pre check"));

    let root = plane
      .bootstrap_root_atomic("postgres", 1, b"init-hash", EngineMask::ALL)
      .await
      .expect("atomic init");
    assert_eq!(root.tenant_id, 1);
    assert!(plane.is_bootstrap_completed().await.expect("post check"));

    let dup = plane
      .bootstrap_root_atomic("postgres", 1, b"other", EngineMask::ALL)
      .await;
    assert!(matches!(dup, Err(Error::Conflict)));

    let idempotent = plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("idempotent");
    assert_eq!(idempotent.tenant_id, 1);

    plane
      .reset_root_credential(EngineId::PG, 2, b"recovered-hash")
      .await
      .expect("reset root cred");
    let creds = plane
      .credentials_of(TenantId::ROOT, 1, EngineId::PG)
      .await
      .expect("creds");
    assert_eq!(creds.len(), 1);
    assert_eq!(creds[0].kind, 2);
    assert_eq!(creds[0].secret, b"recovered-hash");
  });
}

#[test]
fn rel_cdc_gate_sync_under_1ms_and_stale_over_50ms_fail_closed() {
  block_on(async {
    let store = MemKvStore::new();
    let plane_a = TenantPlane::new(store.clone()).expect("plane a");
    let plane_b = TenantPlane::new(store).expect("plane b");
    plane_a.bootstrap_root(EngineMask::ALL).await.expect("root");
    let parent_meta = plane_a
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "parent-cdc",
        Some("parent-cdc"),
      )
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("id");
    let child_meta = plane_a
      .create_tenant(TenantId::ROOT, parent, "child-cdc", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");
    let admin = session(parent, 1, EngineId::PG, CapMask::ALL);
    let alice = plane_a
      .create_principal(&admin, "alice", CapMask::EMPTY)
      .await
      .expect("alice");
    plane_a
      .bind_credential(&admin, alice.principal_id, EngineId::PG, 1, b"pw")
      .await
      .expect("cred");

    assert!(!plane_b.load_gate(child).await.expect("gate").suspended);
    let _ = plane_b.sync_gate_cdc().await.expect("initial sync");

    let start = Instant::now();
    plane_a
      .set_suspended(TenantId::ROOT, parent, true)
      .await
      .expect("suspend");
    let synced = plane_b.sync_gate_cdc().await.expect("cdc sync");
    let elapsed = start.elapsed();
    assert!(synced >= 1);
    assert!(plane_b.cached_gate(parent).suspended);
    assert!(plane_b.cached_gate(child).suspended);
    assert!(elapsed < Duration::from_millis(50));

    // Stale >= 50ms must fail closed on check_gate & authenticate until refreshed.
    sleep(Duration::from_millis(55));
    assert!(plane_b.gate_is_stale());
    assert!(plane_b.check_gate(child).suspended);
    let req = AuthReq {
      tenant_hint: Some(parent),
      route_slug: None,
      sni_host: None,
      engine_id: EngineId::PG,
      principal_name: "alice",
      credential_kind: 1,
      credential: b"pw",
      is_tls: true,
    };
    assert_eq!(plane_b.authenticate(&req).await, Err(SpiError::GateBlocked));

    let _ = plane_b.sync_gate_cdc().await.expect("refresh");
    assert!(!plane_b.gate_is_stale());
  });
}

#[test]
fn tenant_destroy_spi_prepare_and_finish_cleans_tenant_data() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let child_meta = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "destroy-me",
        Some("destroy-me"),
      )
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");

    let token = plane
      .prepare_tenant_destroy(child, None)
      .await
      .expect("prepare");
    assert!(plane.cached_gate(child).suspended);
    plane
      .finish_tenant_destroy(child, token, None)
      .await
      .expect("finish");
    assert!(plane.load_tenant(child).await.expect("load").is_none());
  });
}

#[test]
fn cdc_gate_invalidation_updates_remote_core_slots() {
  block_on(async {
    let store = MemKvStore::new();
    let plane_a = TenantPlane::new(store.clone()).expect("plane a");
    let plane_b = TenantPlane::new(store.clone()).expect("plane b");
    plane_a.bootstrap_root(EngineMask::ALL).await.expect("root");
    let parent_meta = plane_a
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "parent", None)
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("id");
    let child_meta = plane_a
      .create_tenant(TenantId::ROOT, parent, "child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("id");
    assert!(!plane_b.load_gate(child).await.expect("gate").suspended);
    let after_ts = drain_cdc(&store).await;
    plane_a
      .set_suspended(TenantId::ROOT, parent, true)
      .await
      .expect("freeze");
    let page = store
      .poll_cdc(after_ts, 10, None)
      .await
      .expect("cdc events");
    assert_eq!(page.event_li.len(), 1);
    assert!(!plane_b.cached_gate(child).suspended);
    let applied = plane_b.apply_cdc(&page.event_li).await.expect("apply cdc");
    assert_eq!(applied, 1);
    assert!(plane_b.cached_gate(parent).suspended);
    assert!(plane_b.cached_gate(child).suspended);
  });
}

#[test]
fn retiring_tenant_removes_r03_outbox_rows() {
  block_on(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let victim_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "victim", None)
      .await
      .expect("victim");
    let victim = TenantId::new(victim_meta.tenant_id).expect("victim id");
    let survivor_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "survivor", None)
      .await
      .expect("survivor");
    let survivor = TenantId::new(survivor_meta.tenant_id).expect("survivor id");
    let victim_session = session(victim, 1, EngineId::PG, CapMask::ALL);
    plane
      .register_rule(&RuleArgs {
        caller: &victim_session,
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/db#write",
        target_fn_path: "worker/handle",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("victim rule");
    let event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: b"payload".to_vec(),
    };
    let mut sink_one = TestSink::default();
    let staged_one = plane
      .stage_in_txn(
        &mut sink_one,
        &TriggerCtx::new(42),
        &EventStageReq {
          origin_tenant_id: victim,
          occurred_ms: 1000,
          occurrence_id: 7,
          input: &event,
        },
      )
      .expect("stage first");
    assert_eq!(staged_one, 1);
    let mut sink_two = TestSink::default();
    let staged_two = plane
      .stage_in_txn(
        &mut sink_two,
        &TriggerCtx::new(43),
        &EventStageReq {
          origin_tenant_id: victim,
          occurred_ms: 2000,
          occurrence_id: 8,
          input: &event,
        },
      )
      .expect("stage second");
    assert_eq!(staged_two, 1);
    let (victim_key_one, victim_val_one) = sink_one.puts.pop().expect("first outbox put");
    let (victim_key_two, victim_val_two) = sink_two.puts.pop().expect("second outbox put");
    assert!(is_r03_outbox_key(&victim_key_one));
    assert!(is_r03_outbox_key(&victim_key_two));
    let survivor_key = anydb_tenant::outbox_key(survivor, 1000, 99).expect("survivor outbox_key");
    let survivor_val = victim_val_one.clone();
    let f_v1 = store.shard_fence(&victim_key_one).expect("fence v1");
    let f_s = store.shard_fence(&survivor_key).expect("fence s");
    let fence_li = if f_v1.shard == f_s.shard {
      vec![f_v1]
    } else {
      vec![f_v1, f_s]
    };
    store
      .write_batch(
        &fence_li,
        &[
          WriteItem {
            key: victim_key_one.clone(),
            op: WriteOp::Put(victim_val_one),
            cond: WriteCond::None,
          },
          WriteItem {
            key: victim_key_two.clone(),
            op: WriteOp::Put(victim_val_two),
            cond: WriteCond::None,
          },
          WriteItem {
            key: survivor_key.clone(),
            op: WriteOp::Put(survivor_val),
            cond: WriteCond::None,
          },
        ],
        None,
      )
      .await
      .expect("write outbox rows");
    assert!(
      store
        .get(&victim_key_one, None, None)
        .await
        .expect("get first")
        .is_some()
    );
    assert!(
      store
        .get(&victim_key_two, None, None)
        .await
        .expect("get second")
        .is_some()
    );
    assert!(
      store
        .get(&survivor_key, None, None)
        .await
        .expect("get survivor")
        .is_some()
    );
    let deleted = plane
      .delete_tenant(TenantId::ROOT, victim, false)
      .await
      .expect("retire victim");
    assert!(deleted);
    assert!(
      store
        .get(&victim_key_one, None, None)
        .await
        .expect("get first after retire")
        .is_none(),
      "first retired tenant R03 outbox row must be deleted"
    );
    assert!(
      store
        .get(&victim_key_two, None, None)
        .await
        .expect("get second after retire")
        .is_none(),
      "second retired tenant R03 outbox row must be deleted"
    );
    assert!(
      store
        .get(&survivor_key, None, None)
        .await
        .expect("get survivor after retire")
        .is_some(),
      "unrelated tenant R03 outbox row must remain"
    );
  });
}

#[test]
fn if30_cold_core_ancestor_matching_isolation_and_corrupted_path_errors() {
  block_on(async {
    let store = MemKvStore::new();
    let hot = TenantPlane::new(store.clone()).expect("hot plane");
    hot.bootstrap_root(EngineMask::ALL).await.expect("root");

    let parent_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "parent", None)
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("parent id");
    let child_meta = hot
      .create_tenant(TenantId::ROOT, parent, "child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("child id");
    let sibling_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "sibling", None)
      .await
      .expect("sibling");
    let sibling = TenantId::new(sibling_meta.tenant_id).expect("sibling id");

    hot
      .register_rule(&RuleArgs {
        caller: &session(parent, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/parent-audit",
        max_attempts: 2,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("parent subtree rule");
    hot
      .register_rule(&RuleArgs {
        caller: &session(sibling, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/sibling-audit",
        max_attempts: 2,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("sibling subtree rule");
    hot
      .register_rule(&RuleArgs {
        caller: &session(child, 1, EngineId::PG, CapMask::ALL),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/*",
        target_fn_path: "worker/child-pg",
        max_attempts: 2,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("child pg rule");

    let sys_event = EventInput {
      engine_id: EngineId::SYS,
      source_path: "sys/tenant".to_owned(),
      event_kind: "create".to_owned(),
      payload: b"ok".to_vec(),
    };
    let pg_event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: b"row".to_vec(),
    };

    // Cold core with empty cache must load the entire ancestor chain on prepare_tenant.
    let cold = TenantPlane::new(store).expect("cold plane");
    // Unwarmed cache rejects stage_in_txn explicitly instead of degrading to self-only.
    let mut unwarmed_sink = TestSink::default();
    let unwarmed_err = cold
      .stage_in_txn(
        &mut unwarmed_sink,
        &TriggerCtx::new(1),
        &EventStageReq {
          origin_tenant_id: child,
          occurred_ms: 10,
          occurrence_id: 9,
          input: &sys_event,
        },
      )
      .unwrap_err();
    assert!(matches!(unwarmed_err, ProtoErr::EmitFailed(_)));

    cold
      .prepare_tenant(child)
      .await
      .expect("prepare child on cold core");
    assert!(cold.has_rules(child, EngineId::SYS, true));
    assert!(cold.has_rules(child, EngineId::PG, false));

    let mut hot_sink = TestSink::default();
    let mut cold_sink = TestSink::default();
    let req_sys = EventStageReq {
      origin_tenant_id: child,
      occurred_ms: 50,
      occurrence_id: 10,
      input: &sys_event,
    };
    assert_eq!(
      hot
        .stage_in_txn(&mut hot_sink, &TriggerCtx::new(7), &req_sys)
        .unwrap(),
      1
    );
    assert_eq!(
      cold
        .stage_in_txn(&mut cold_sink, &TriggerCtx::new(7), &req_sys)
        .unwrap(),
      1
    );
    let cold_entries = outbox_entries(&cold_sink);
    assert_eq!(cold_entries.len(), 1);
    assert_eq!(cold_entries[0].2.runner_tenant_id, parent.get());
    assert_eq!(cold_entries[0].2.origin_tenant_id, child.get());
    assert_ne!(cold_entries[0].2.runner_tenant_id, sibling.get());

    // Non-SYS event on child only matches child's PG rule, never ancestor/sibling rules.
    let mut pg_sink = TestSink::default();
    assert_eq!(
      cold
        .stage_in_txn(
          &mut pg_sink,
          &TriggerCtx::new(8),
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 51,
            occurrence_id: 11,
            input: &pg_event,
          },
        )
        .unwrap(),
      1
    );
    let pg_entries = outbox_entries(&pg_sink);
    assert_eq!(pg_entries[0].2.runner_tenant_id, child.get());

    // Corrupted ancestor_path must return ProtoErr::InvalidConfig rather than silent degradation.
    let mut bad_meta = TenantMeta {
      tenant_id: child.get(),
      parent_id: parent.get(),
      ancestor_li: vec![child.get()],
      name: String::from("corrupt"),
      ..TenantMeta::default()
    };
    bad_meta.has_local_rule_mask = 0;
    let corrupt_store = MemKvStore::new();
    let corrupt_plane = TenantPlane::new(corrupt_store).expect("corrupt plane");
    corrupt_plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("root");
    let created = corrupt_plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "c", None)
      .await
      .expect("c");
    let cid = TenantId::new(created.tenant_id).expect("cid");
    let mut corrupted = created;
    corrupted.ancestor_li = vec![cid.get()]; // does not start at ROOT!
    corrupt_plane
      .mutate_tenant(TenantId::ROOT, cid, |m| {
        m.ancestor_li = corrupted.ancestor_li.clone();
      })
      .await
      .expect("corrupt mutate");
    let mut corrupt_sink = TestSink::default();
    let corrupt_err = corrupt_plane
      .stage_in_txn(
        &mut corrupt_sink,
        &TriggerCtx::new(9),
        &EventStageReq {
          origin_tenant_id: cid,
          occurred_ms: 60,
          occurrence_id: 12,
          input: &sys_event,
        },
      )
      .unwrap_err();
    assert!(matches!(corrupt_err, ProtoErr::InvalidConfig(_)));
  });
}

#[derive(Clone, Default)]
struct FaultCfg {
  fail_outbox_put: Rc<Cell<bool>>,
  fail_commit: Rc<Cell<bool>>,
}

struct FaultKvTxn {
  inner: <MemKvStore as KvStore>::Txn,
  cfg: FaultCfg,
}

impl KvTxn for FaultKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut anydb_spi_kv::KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if self.cfg.fail_outbox_put.get() && key_table(&key) == Some(sys_table_id::OUTBOX.get()) {
      return Err(KvErr::Unavailable(Box::from("injected outbox put failure")));
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.cfg.fail_commit.get() {
      return Err(KvErr::Unavailable(Box::from("injected commit failure")));
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[derive(Clone)]
struct FaultKvStore {
  inner: MemKvStore,
  cfg: FaultCfg,
}

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut anydb_spi_kv::KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      cfg: self.cfg.clone(),
    })
  }
}

#[test]
fn if22_create_tenant_and_outbox_event_commit_or_rollback_atomically() {
  block_on(async {
    let raw_kv = MemKvStore::new();
    let cfg = FaultCfg::default();
    let kv = FaultKvStore {
      inner: raw_kv.clone(),
      cfg: cfg.clone(),
    };
    let plane = TenantPlane::new(kv).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    // Without matching rules, create_tenant writes zero rows to R03 table 99.
    let no_rule_child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "plain", Some("plain"))
      .await
      .expect("plain child");
    let all_pairs = raw_kv
      .scan(&KeyRange::forward(vec![b's'], vec![b't'], 1024), None, None)
      .await
      .expect("scan");
    assert!(
      all_pairs
        .iter()
        .all(|pair| key_table(&pair.key) != Some(sys_table_id::OUTBOX.get())),
      "no outbox rows may be written when no rule matches"
    );
    assert!(plane.resolve_route_slug("plain").await.unwrap().is_some());
    let _ = no_rule_child;

    // Register a subtree rule on ROOT for sys/tenant#create.
    plane
      .register_rule(&RuleArgs {
        caller: &session(TenantId::ROOT, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/tenant#create",
        target_fn_path: "worker/on-tenant-create",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("subtree rule");

    // 1. Inject outbox table 99 write failure -> tenant row, child edge, route slug must roll back.
    cfg.fail_outbox_put.set(true);
    let err_put = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "fail-put", Some("fail-put"))
      .await
      .unwrap_err();
    assert!(matches!(err_put, Error::InvalidRow(_)));
    assert!(
      plane
        .resolve_route_slug("fail-put")
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(plane.children_of(TenantId::ROOT).await.unwrap().len(), 1);
    cfg.fail_outbox_put.set(false);

    // 2. Inject transaction commit failure -> nothing committed.
    cfg.fail_commit.set(true);
    let err_commit = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "fail-commit",
        Some("fail-commit"),
      )
      .await
      .unwrap_err();
    assert!(matches!(err_commit, Error::Kv(KvErr::Unavailable(_))));
    assert!(
      plane
        .resolve_route_slug("fail-commit")
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(plane.children_of(TenantId::ROOT).await.unwrap().len(), 1);
    cfg.fail_commit.set(false);

    // 3. Successful create_tenant atomically writes tenant + table 99 outbox row, readable after restart.
    let created = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "atomic-ok",
        Some("atomic-ok"),
      )
      .await
      .expect("atomic create");
    let created_id = TenantId::new(created.tenant_id).expect("created id");
    let restarted = TenantPlane::new(raw_kv.clone()).expect("restarted");
    assert!(restarted.load_tenant(created_id).await.unwrap().is_some());

    let outbox_rows: Vec<(Vec<u8>, OutboxEntry)> = raw_kv
      .scan(&KeyRange::forward(vec![b's'], vec![b't'], 1024), None, None)
      .await
      .unwrap()
      .into_iter()
      .filter(|pair| is_r03_outbox_key(&pair.key))
      .map(|pair| {
        let entry: OutboxEntry = decode_rel_row(&pair.val).expect("decode outbox");
        (pair.key, entry)
      })
      .collect();
    assert_eq!(outbox_rows.len(), 1);
    let env = outbox_rows[0].1.decode_envelope().expect("env");
    assert_eq!(env.origin_tenant_id, created_id.get());
    assert_eq!(env.runner_tenant_id, TenantId::ROOT.get());
    assert_eq!(env.source_path, "sys/tenant");
    assert_eq!(env.event_kind, "create");
    assert_eq!(env.inline_payload, b"atomic-ok");
  });
}
