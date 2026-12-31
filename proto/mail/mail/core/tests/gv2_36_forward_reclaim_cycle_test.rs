//! GV2_36 regression tests for old opt-out token invalidation, admin_bypass gating,
//! streaming bounded forward token reclamation, and concurrent route-cycle TOCTOU elimination.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  sync::atomic::{AtomicBool, Ordering},
  task::{Context, Poll, Waker},
};
use std::{sync::Arc, task::Wake};

use anydb_mail_core::{
  ACTION_FORWARD, DkimKeyring, Error, FWD_DEST_REVOKED, FWD_DEST_VERIFIED, FWD_TOKEN_CONFIRM,
  FWD_TOKEN_OPTOUT, MailPlane, ROUTE_EXACT, RouteRuleReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

const TEST_OPTOUT_TOKEN_TTL_MS: u64 = 365 * 24 * 3600 * 1000;
const TEST_OPTOUT_COOLDOWN_MS: u64 = 30 * 24 * 3600 * 1000;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

struct FlagWake(AtomicBool);

impl Wake for FlagWake {
  fn wake(self: Arc<Self>) {
    self.0.store(true, Ordering::Release);
  }
}

fn block_on_pair<A: Future, B: Future>(a: A, b: B, kv: &MemKvStore) -> (A::Output, B::Output) {
  let mut fa = pin!(a);
  let mut fb = pin!(b);
  let wake_a = Arc::new(FlagWake(AtomicBool::new(true)));
  let wake_b = Arc::new(FlagWake(AtomicBool::new(true)));
  let waker_a = Waker::from(wake_a.clone());
  let waker_b = Waker::from(wake_b.clone());
  let mut cx_a = Context::from_waker(&waker_a);
  let mut cx_b = Context::from_waker(&waker_b);
  let mut out_a = None;
  let mut out_b = None;
  while out_a.is_none() || out_b.is_none() {
    if out_a.is_none() {
      kv.grant_yield_call();
      if let Poll::Ready(val) = fa.as_mut().poll(&mut cx_a) {
        out_a = Some(val);
      }
    }
    if out_b.is_none() {
      kv.grant_yield_call();
      if let Poll::Ready(val) = fb.as_mut().poll(&mut cx_b) {
        out_b = Some(val);
      }
    }
    spin_loop();
  }
  (
    out_a.expect("future A must complete"),
    out_b.expect("future B must complete"),
  )
}

fn new_plane() -> (MemKvStore, MailPlane<MemKvStore, MemObjStore>) {
  let kv = MemKvStore::new();
  let plane = MailPlane::new(kv.clone(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x71_u8; 32]));
  (kv, plane)
}

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

#[test]
fn gv2_36_resend_and_readd_invalidate_previous_optout_tokens_and_gate_admin_bypass() {
  block_on(Box::pin(async {
    let (_, plane) = new_plane();
    let tenant = tid(301);
    let ts = 10_000_u64;

    // 1. Direct allow_forward_dest with admin_bypass=true requires ROOT.
    assert!(matches!(
      plane
        .allow_forward_dest(tenant, "bypass@ext.example", true, ts)
        .await,
      Err(Error::PermissionDenied)
    ));
    let by_op = plane
      .allow_forward_dest_by_operator(TenantId::ROOT, true, tenant, "bypass@ext.example", ts)
      .await
      .expect("operator bypass succeeds");
    assert!(by_op.admin_bypass);

    // 2. Resend invalidates previous opt-out token, while current opt-out works even post-confirm.
    let (_, _confirm1, optout1) = plane
      .add_forward_dest(tenant, "rotate@ext.example", ts)
      .await
      .expect("initial add");
    let (_, confirm2, optout2) = plane
      .resend_forward_verify(tenant, "rotate@ext.example", ts + 200_000)
      .await
      .expect("resend");
    assert!(
      plane
        .lookup_forward_token(&optout1, ts + 201_000)
        .await
        .expect("lookup old optout")
        .is_none()
    );
    assert!(matches!(
      plane
        .consume_forward_token(&optout1, FWD_TOKEN_OPTOUT, "198.51.100.1", ts + 201_000)
        .await,
      Err(Error::PermissionDenied)
    ));

    let verified = plane
      .consume_forward_token(&confirm2, FWD_TOKEN_CONFIRM, "198.51.100.2", ts + 202_000)
      .await
      .expect("confirm latest");
    assert_eq!(verified.verify_state, FWD_DEST_VERIFIED);

    let opted_out = plane
      .consume_forward_token(&optout2, FWD_TOKEN_OPTOUT, "198.51.100.2", ts + 203_000)
      .await
      .expect("current optout works post-confirm");
    assert_eq!(opted_out.verify_state, FWD_DEST_REVOKED);

    // 3. After cooldown expires, re-adding invalidates the prior opt-out token too.
    let readd_ts = ts + 203_000 + TEST_OPTOUT_COOLDOWN_MS + 1_000;
    let (_, _confirm3, optout3) = plane
      .add_forward_dest(tenant, "rotate@ext.example", readd_ts)
      .await
      .expect("readd after cooldown");
    assert!(matches!(
      plane
        .consume_forward_token(&optout2, FWD_TOKEN_OPTOUT, "198.51.100.3", readd_ts + 10)
        .await,
      Err(Error::PermissionDenied)
    ));
    let revoked_again = plane
      .consume_forward_token(&optout3, FWD_TOKEN_OPTOUT, "198.51.100.3", readd_ts + 20)
      .await
      .expect("latest optout succeeds");
    assert_eq!(revoked_again.verify_state, FWD_DEST_REVOKED);
  }));
}

#[test]
fn gv2_36_reclaim_expired_forward_tokens_streams_at_most_limit_per_pass() {
  block_on(Box::pin(async {
    let (kv, plane) = new_plane();
    let ts = 50_000_u64;
    // 25 destinations create 50 token rows (25 confirm + 25 opt-out).
    for idx in 0..25_u64 {
      let tenant = tid(400 + idx);
      let dest = format!("target{idx}@ext.example");
      plane
        .add_forward_dest(tenant, &dest, ts)
        .await
        .expect("add dest");
    }

    let sweep_ts = ts + TEST_OPTOUT_TOKEN_TTL_MS + 1_000;
    let before_scans = kv.scan_limit_li().len();
    let removed = plane
      .reclaim_expired_forward_tokens(10, sweep_ts)
      .await
      .expect("reclaim limit 10");
    assert_eq!(removed, 10);

    let new_limits = &kv.scan_limit_li()[before_scans..];
    assert!(!new_limits.is_empty());
    assert!(
      new_limits.iter().all(|&lim| lim <= 10),
      "expected paged KV scan limit <= 10, got {new_limits:?}"
    );

    let mut total = removed;
    for _ in 0..4 {
      total += plane
        .reclaim_expired_forward_tokens(10, sweep_ts)
        .await
        .expect("reclaim next 10");
    }
    assert_eq!(total, 50);
    assert_eq!(
      plane
        .reclaim_expired_forward_tokens(10, sweep_ts)
        .await
        .expect("reclaim empty"),
      0
    );
  }));
}

#[test]
fn gv2_36_concurrent_cross_cycle_route_rule_writes_reject_at_least_one() {
  block_on(Box::pin(async {
    let (kv, plane) = new_plane();
    let t1 = tid(501);
    let t2 = tid(502);

    let (dom1, _) = plane
      .create_domain(t1, "alpha.example", 0, 1, 10)
      .await
      .expect("dom1");
    plane
      .verify_domain(t1, dom1.domain_id, 11)
      .await
      .expect("verify dom1");
    let (dom2, _) = plane
      .create_domain(t2, "beta.example", 0, 1, 12)
      .await
      .expect("dom2");
    plane
      .verify_domain(t2, dom2.domain_id, 13)
      .await
      .expect("verify dom2");

    plane
      .allow_forward_dest(t1, "u@beta.example", false, 14)
      .await
      .expect("allow alpha->beta");
    plane
      .allow_forward_dest(t2, "u@alpha.example", false, 15)
      .await
      .expect("allow beta->alpha");

    kv.set_yield_each_call(true);
    let req_ab = RouteRuleReq {
      tenant_id: t1,
      domain_id: dom1.domain_id,
      priority: 1,
      match_kind: ROUTE_EXACT,
      match_pattern: "u",
      action: ACTION_FORWARD,
      action_target: "u@beta.example",
      stop_on_match: true,
    };
    let req_ba = RouteRuleReq {
      tenant_id: t2,
      domain_id: dom2.domain_id,
      priority: 1,
      match_kind: ROUTE_EXACT,
      match_pattern: "u",
      action: ACTION_FORWARD,
      action_target: "u@alpha.example",
      stop_on_match: true,
    };

    let (res_ab, res_ba) = block_on_pair(
      plane.create_route_rule(&req_ab),
      plane.create_route_rule(&req_ba),
      &kv,
    );
    kv.set_yield_each_call(false);

    match (res_ab, res_ba) {
      (Ok(_), Err(Error::LoopDepthExceeded)) | (Err(Error::LoopDepthExceeded), Ok(_)) => {}
      (lhs, rhs) => {
        panic!("expected exactly one commit and one LoopDepthExceeded, got ({lhs:?}, {rhs:?})")
      }
    }
  }));
}
