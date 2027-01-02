//! EM1_11 Layer 2 static forwarding-cycle DFS tests for `create_route_rule`.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  ACTION_FORWARD, ACTION_MAILBOX, DkimKeyring, Error, MailPlane, ROUTE_CATCH_ALL, ROUTE_EXACT,
  ROUTE_PLUS_PREFIX, RouteRuleReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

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

fn new_plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]))
}

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

async fn setup_verified_domain(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tenant_id: TenantId,
  name: &str,
  now_ms: u64,
) -> u64 {
  let (dom, _) = plane
    .create_domain(tenant_id, name, 0, 1, now_ms)
    .await
    .expect("create domain");
  plane
    .verify_domain(tenant_id, dom.domain_id, now_ms + 1)
    .await
    .expect("verify domain");
  dom.domain_id
}

#[test]
fn em1_11_direct_self_loops_rejected_across_exact_plus_and_catchall() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let t1 = tid(10);
    for target in [
      "a@alpha.example",
      "a+tag@alpha.example",
      "other@alpha.example",
    ] {
      plane
        .allow_forward_dest(t1, target, false, 15)
        .await
        .expect("allow dest before domain registration");
    }
    let dom1 = setup_verified_domain(&plane, t1, "alpha.example", 10).await;

    let exact_loop = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t1,
        domain_id: dom1,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "a",
        action: ACTION_FORWARD,
        action_target: "a@alpha.example",
        stop_on_match: true,
      })
      .await;
    assert!(matches!(exact_loop, Err(Error::LoopDepthExceeded)));

    let plus_loop = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t1,
        domain_id: dom1,
        priority: 2,
        match_kind: ROUTE_PLUS_PREFIX,
        match_pattern: "a",
        action: ACTION_FORWARD,
        action_target: "a+tag@alpha.example",
        stop_on_match: true,
      })
      .await;
    assert!(matches!(plus_loop, Err(Error::LoopDepthExceeded)));

    let catch_all_loop = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t1,
        domain_id: dom1,
        priority: 99,
        match_kind: ROUTE_CATCH_ALL,
        match_pattern: "*",
        action: ACTION_FORWARD,
        action_target: "other@alpha.example",
        stop_on_match: true,
      })
      .await;
    assert!(matches!(catch_all_loop, Err(Error::LoopDepthExceeded)));

    // Forwarding inside the same domain to a distinct non-looping mailbox rule succeeds.
    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t1,
        domain_id: dom1,
        priority: 5,
        match_kind: ROUTE_EXACT,
        match_pattern: "other",
        action: ACTION_MAILBOX,
        action_target: "1",
        stop_on_match: true,
      })
      .await
      .expect("mailbox rule");
    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t1,
        domain_id: dom1,
        priority: 6,
        match_kind: ROUTE_EXACT,
        match_pattern: "alias",
        action: ACTION_FORWARD,
        action_target: "other@alpha.example",
        stop_on_match: true,
      })
      .await
      .expect("acyclic intra-domain alias");
  }));
}

#[test]
fn em1_11_multi_hop_and_depth_limit_forwarding_cycles_rejected() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let t1 = tid(20);
    let t2 = tid(21);
    let t3 = tid(22);

    plane
      .allow_forward_dest(t1, "u@b.example", false, 31)
      .await
      .expect("allow b");
    plane
      .allow_forward_dest(t2, "u@c.example", false, 32)
      .await
      .expect("allow c");
    plane
      .allow_forward_dest(t3, "u@a.example", false, 33)
      .await
      .expect("allow a");

    let dom_a = setup_verified_domain(&plane, t1, "a.example", 10).await;
    let dom_b = setup_verified_domain(&plane, t2, "b.example", 20).await;
    let dom_c = setup_verified_domain(&plane, t3, "c.example", 30).await;

    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t1,
        domain_id: dom_a,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "u",
        action: ACTION_FORWARD,
        action_target: "u@b.example",
        stop_on_match: true,
      })
      .await
      .expect("a -> b");
    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t2,
        domain_id: dom_b,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "u",
        action: ACTION_FORWARD,
        action_target: "u@c.example",
        stop_on_match: true,
      })
      .await
      .expect("b -> c");

    // Closing A -> B -> C -> A must fail with LoopDepthExceeded.
    let close_cycle = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: t3,
        domain_id: dom_c,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "u",
        action: ACTION_FORWARD,
        action_target: "u@a.example",
        stop_on_match: true,
      })
      .await;
    assert!(matches!(close_cycle, Err(Error::LoopDepthExceeded)));

    // Forwarding deeper than MAX_ROUTE_CYCLE_DEPTH (8) across managed domains is rejected.
    plane
      .allow_forward_dest(t1, "end@external.example", false, 200)
      .await
      .expect("allow chain end");
    for idx in 2..=9_usize {
      plane
        .allow_forward_dest(t1, &format!("u@hop{idx}.example"), false, 200 + idx as u64)
        .await
        .expect("allow chain hop");
    }
    let mut prev_target = String::from("end@external.example");
    for idx in (1..=9_usize).rev() {
      let name = format!("hop{idx}.example");
      let dom_id = setup_verified_domain(&plane, t1, &name, 100 + idx as u64 * 2).await;
      let res = plane
        .create_route_rule(&RouteRuleReq {
          tenant_id: t1,
          domain_id: dom_id,
          priority: 1,
          match_kind: ROUTE_EXACT,
          match_pattern: "u",
          action: ACTION_FORWARD,
          action_target: &prev_target,
          stop_on_match: true,
        })
        .await;
      if idx == 1 {
        assert!(
          matches!(res, Err(Error::LoopDepthExceeded)),
          "9-hop managed chain must hit depth limit 8: {res:?}"
        );
      } else {
        res.expect("chain within depth 8 allowed");
      }
      prev_target = format!("u@{name}");
    }
  }));
}
