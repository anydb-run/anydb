//! Regression tests for `TenantPlane` pending disconnect-grace tracking, deadline calculation,
//! and idle enqueue wakeups (`RV19_03`).

use core::{
  future::Future,
  hint::spin_loop,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_mock_kv::MemKvStore;
use anydb_spi_tenant::{
  AuthSession, CapMask, ConnLeaseReq, CredentialMode, CredentialPayload, EngineAdapterSpi,
  EngineAuthSpi, EngineHub, EngineLoginReq, LeaseRenewSpi, ProvisionReq, ProvisionRes, RetireReq,
  TenantDestroySpi, TenantErr, TenantResult, TriggerCtx,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, PrincipalId, ResourceId, TenantId};
use anydb_tenant::{ResourceArgs, TenantPlane};
use hio_exec::CoreContext;
use hio_sync::AbortSource;

fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

async fn setup_user(
  plane: &TenantPlane<MemKvStore>,
  org: &str,
) -> (TenantId, <TenantPlane<MemKvStore> as EngineAuthSpi>::Lookup) {
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, org, Some(org))
    .await
    .expect("create tenant");
  let tid = TenantId::new(meta.tenant_id).expect("tenant id");
  let session = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("admin principal"),
    engine_id: EngineId::PG,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let user = plane
    .create_principal(&session, "alice", CapMask::ALL)
    .await
    .expect("create principal");
  plane
    .bind_credential(&session, user.principal_id, EngineId::PG, 1, b"pw")
    .await
    .expect("bind credential");

  let abort_src = AbortSource::new();
  let abort = abort_src.token();
  let lookup = plane
    .resolve_auth(
      &EngineLoginReq {
        engine_id: EngineId::PG,
        principal_name: "alice",
        database_name: "db",
        tenant_hint: Some(org),
        sni_host: None,
        is_tls: false,
        default_tenant: None,
      },
      None,
      &abort,
    )
    .await
    .expect("resolve auth");
  (tid, lookup)
}

#[test]
fn tenant_plane_tracks_pending_grace_deadline_retire_and_enqueue_wakeup() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    plane.set_grace_ms(5_000);
    plane.set_lease_clock_ms(Some(1_000));

    let (tid1, lookup1) = setup_user(&plane, "grace-a").await;
    let (_tid2, lookup2) = setup_user(&plane, "grace-b").await;

    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    let l1 = plane
      .acquire_conn_lease(&lookup1, None, &abort)
      .await
      .expect("acquire 1");
    let l2 = plane
      .acquire_conn_lease(&lookup2, None, &abort)
      .await
      .expect("acquire 2");
    assert_eq!(plane.lease_cnt(), 2);
    assert_eq!(plane.pending_grace_cnt(), 0);
    assert_eq!(plane.next_grace_delay(), None);

    // Park a waiter on `wait_grace_enqueued` before any disconnect enters grace.
    let mut cx = Context::from_waker(Waker::noop());
    let mut wait_fut = pin!(plane.wait_grace_enqueued());
    assert!(matches!(wait_fut.as_mut().poll(&mut cx), Poll::Pending));

    // Releasing l1 at t=1_000 schedules grace expiry at t=6_000 and wakes the waiter immediately.
    plane.release_conn_lease(l1).await.expect("release 1");
    assert!(matches!(wait_fut.as_mut().poll(&mut cx), Poll::Ready(())));
    assert_eq!(plane.pending_grace_cnt(), 1);
    assert_eq!(plane.lease_cnt(), 2);
    assert_eq!(plane.next_grace_delay(), Some(Duration::from_millis(5_000)));

    // Releasing l2 at t=2_000 before registering a waiter stores a permit so it is not lost.
    plane.set_lease_clock_ms(Some(2_000));
    plane.release_conn_lease(l2).await.expect("release 2");
    let mut stored_wait = pin!(plane.wait_grace_enqueued());
    assert!(matches!(
      stored_wait.as_mut().poll(&mut cx),
      Poll::Ready(())
    ));
    assert_eq!(plane.pending_grace_cnt(), 2);
    assert_eq!(plane.next_grace_delay(), Some(Duration::from_millis(4_000)));

    // Retiring tid1 removes its grace entry; `next_grace_delay` skips the stale heap item -> 5_000ms for l2.
    assert!(
      plane
        .delete_tenant(TenantId::ROOT, tid1, false)
        .await
        .expect("retire tid1")
    );
    assert_eq!(plane.pending_grace_cnt(), 1);
    assert_eq!(plane.lease_cnt(), 1);
    assert_eq!(plane.next_grace_delay(), Some(Duration::from_millis(5_000)));

    // Advance to t=7_000 and flush; remaining slice drains to zero.
    plane.set_lease_clock_ms(Some(7_000));
    assert_eq!(plane.flush_grace(None, &abort).await.expect("flush"), 1);
    assert_eq!(plane.pending_grace_cnt(), 0);
    assert_eq!(plane.lease_cnt(), 0);
    assert_eq!(plane.next_grace_delay(), None);
  }));
}

#[test]
fn gv8_36_lease_ttl_grace_and_retire_deadline_use_monotonic_clock() {
  let ctx = CoreContext::with_now_ns(10_000_000_000);
  let _guard = ctx.enter();

  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    plane.set_lease_ttl_ms(1_000);
    plane.set_grace_ms(500);

    // Wall-clock jumps (forward and backward) must not alter the monotonic lease clock.
    plane.set_clock_ms(Some(9_999_999_999));
    assert_eq!(plane.lease_now_ms(), 0);

    let (tid, lookup) = setup_user(&plane, "mono-org").await;
    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    let lease = plane
      .acquire_conn_lease(&lookup, None, &abort)
      .await
      .expect("acquire");
    assert_eq!(plane.lease_cnt(), 1);

    // Jump wall clock backward by orders of magnitude; active lease still renews before monotonic TTL.
    plane.set_clock_ms(Some(1));
    ctx.advance_time(10_500_000_000);
    assert_eq!(plane.lease_now_ms(), 500);
    assert_eq!(
      plane.renew_li(Some(DeadlineMs::new(499)), &abort).await,
      Err(TenantErr::Timeout)
    );
    assert_eq!(
      plane
        .renew_li(Some(DeadlineMs::new(600)), &abort)
        .await
        .expect("renew"),
      1
    );

    // Release into disconnect grace at mono=500 -> grace expires at mono=1_000.
    plane.release_conn_lease(lease).await.expect("release");
    plane.set_clock_ms(Some(9_999_999_999));
    assert_eq!(
      plane
        .flush_grace(Some(DeadlineMs::new(600)), &abort)
        .await
        .expect("before grace"),
      0
    );

    // Advance monotonic clock past grace expiry even with wall clock rewound to 0.
    plane.set_clock_ms(Some(0));
    ctx.advance_time(11_000_000_000);
    assert_eq!(plane.lease_now_ms(), 1_000);
    assert_eq!(
      plane.flush_grace(Some(DeadlineMs::new(999)), &abort).await,
      Err(TenantErr::Timeout)
    );
    assert_eq!(
      plane
        .flush_grace(Some(DeadlineMs::new(1_100)), &abort)
        .await
        .expect("grace expired"),
      1
    );
    assert_eq!(plane.lease_cnt(), 0);

    // Retire deadlines also follow the monotonic clock rather than wall-clock jumps.
    // At mono=1_000, a forward wall-clock jump to 9_999_999_999 must not trigger a false timeout,
    // while a monotonic deadline below 1_000 must still fail closed even when wall clock rewinds.
    plane.set_clock_ms(Some(0));
    assert_eq!(
      plane
        .prepare_tenant_destroy(tid, Some(DeadlineMs::new(999)))
        .await,
      Err(TenantErr::Timeout)
    );
    plane.set_clock_ms(Some(9_999_999_999));
    let valid_dl = Some(DeadlineMs::new(1_500));
    let token = plane
      .prepare_tenant_destroy(tid, valid_dl)
      .await
      .expect("prepare within monotonic deadline despite forward wall jump");
    plane.set_clock_ms(Some(0));
    ctx.advance_time(11_600_000_000);
    assert_eq!(plane.lease_now_ms(), 1_600);
    assert_eq!(
      plane
        .finish_tenant_destroy_with_hub(&EngineHub::empty(), tid, token, valid_dl)
        .await,
      Err(TenantErr::Timeout)
    );
    plane
      .finish_tenant_destroy_with_hub(
        &EngineHub::empty(),
        tid,
        token,
        Some(DeadlineMs::new(2_000)),
      )
      .await
      .expect("finish within monotonic deadline despite backward wall jump");
  }));
}

struct NoopS3Adapter;

impl EngineAdapterSpi for NoopS3Adapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(_name: &str) -> TenantResult<()> {
    Ok(())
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

#[test]
fn gv11_09_all_deadline_paths_follow_monotonic_clock_across_ntp_jumps() {
  let ctx = CoreContext::with_now_ns(20_000_000_000);
  let _guard = ctx.enter();

  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let plane = TenantPlane::new(store).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let (tid, lookup) = setup_user(&plane, "ntp-org").await;

    let hub = EngineHub::new(NoopS3Adapter);
    let admin = AuthSession {
      tenant_id: tid,
      principal_id: PrincipalId::new(1).expect("admin principal"),
      engine_id: EngineId::S3,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let res = plane
      .provision_resource(
        &hub,
        &ResourceArgs {
          caller: &admin,
          namespace: "ns",
          engine_id: EngineId::S3,
          name: "bucket",
          config: b"{}",
          password: None,
        },
      )
      .await
      .expect("provision resource");
    let res_id = ResourceId::new(res.resource_id).expect("resource id");
    let principal_id = PrincipalId::new(lookup.principal.principal_id).expect("principal id");

    let abort_src = AbortSource::new();
    let abort = abort_src.token();
    let login_req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: "alice",
      database_name: "db",
      tenant_hint: Some("ntp-org"),
      sni_host: None,
      is_tls: false,
      default_tenant: None,
    };
    let lease_req = ConnLeaseReq {
      engine_id: EngineId::PG,
      tenant_id: tid,
      principal_id,
    };

    // Advance monotonic clock to 1_000ms while jumping wall clock far forward;
    // deadlines at 1_500ms must succeed across auth, lease, CDC req, and retire paths.
    ctx.advance_time(21_000_000_000);
    plane.confirm_cdc_sync();
    assert_eq!(plane.lease_now_ms(), 1_000);
    plane.set_clock_ms(Some(9_999_999_999));

    let valid_dl = Some(DeadlineMs::new(1_500));
    let resolved = plane
      .resolve_auth(&login_req, valid_dl, &abort)
      .await
      .expect("resolve_auth immune to forward NTP jump");
    let lease1 = plane
      .acquire_conn_lease(&resolved, valid_dl, &abort)
      .await
      .expect("acquire_conn_lease immune to forward NTP jump");
    plane.release_conn_lease(lease1).await.expect("release 1");

    let lease2 = plane
      .acquire_conn_lease_with_req(lease_req, valid_dl, &abort, || true)
      .await
      .expect("acquire_conn_lease_with_req immune to forward NTP jump");
    plane.release_conn_lease(lease2).await.expect("release 2");

    let allowed = plane
      .authorize(&admin, res_id, CapMask::ALL, valid_dl, &abort)
      .await
      .expect("authorize immune to forward NTP jump");
    assert!(!allowed);

    // Jump wall clock backward to 0 and advance monotonic clock to 1_501ms:
    // expired deadlines at 1_500ms must fail closed with Timeout everywhere.
    plane.set_clock_ms(Some(0));
    ctx.advance_time(21_501_000_000);
    plane.confirm_cdc_sync();
    assert_eq!(plane.lease_now_ms(), 1_501);
    assert_eq!(
      plane.resolve_auth(&login_req, valid_dl, &abort).await,
      Err(TenantErr::Timeout)
    );
    assert_eq!(
      plane.acquire_conn_lease(&resolved, valid_dl, &abort).await,
      Err(TenantErr::Timeout)
    );
    assert_eq!(
      plane
        .acquire_conn_lease_with_req(lease_req, valid_dl, &abort, || true)
        .await,
      Err(TenantErr::Timeout)
    );
    assert_eq!(
      plane
        .authorize(&admin, res_id, CapMask::ALL, valid_dl, &abort)
        .await,
      Err(TenantErr::Timeout)
    );

    // Verify prepare + finish (including retire_leaf_resources with active S3 resource) follow
    // monotonic deadlines across both forward and backward wall-clock jumps.
    plane.set_clock_ms(Some(9_999_999_999));
    let retire_tok = plane
      .prepare_tenant_destroy(tid, Some(DeadlineMs::new(2_000)))
      .await
      .expect("prepare within monotonic deadline despite forward NTP jump");

    plane.set_clock_ms(Some(0));
    ctx.advance_time(22_001_000_000);
    assert_eq!(plane.lease_now_ms(), 2_001);
    assert_eq!(
      plane
        .finish_tenant_destroy_with_hub(&hub, tid, retire_tok, Some(DeadlineMs::new(2_000)))
        .await,
      Err(TenantErr::Timeout)
    );

    plane.set_clock_ms(Some(9_999_999_999));
    plane
      .finish_tenant_destroy_with_hub(&hub, tid, retire_tok, Some(DeadlineMs::new(2_500)))
      .await
      .expect("finish with resource retirement within monotonic deadline");
  }));
}
