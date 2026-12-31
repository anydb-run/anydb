//! GV2_36 regression tests for loop-guard dedup granularity across multi-target fan-out.

use core::{
  future::Future,
  hint::spin_loop,
  net::{IpAddr, Ipv6Addr, SocketAddr},
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{ACTION_FORWARD, DkimKeyring, MailPlane, ROUTE_EXACT, RouteRuleReq};
use anydb_mail_server::{
  Error, InboundTxReq, MailRouteCtx, MailServer, MailServerConfig, RouteAction,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};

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

#[derive(Clone, Copy, Default)]
struct NoopEmitter;

impl EventEmitSpi for NoopEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    false
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    _req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    Ok(0)
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x77)),
    2525,
  )
}

async fn setup_fanout_server() -> (
  TenantId,
  u64,
  MailServer<MemKvStore, MemObjStore, NoopEmitter>,
) {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x66_u8; 32]));
  let tenant_id = TenantId::new(236).expect("tenant");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await
    .expect("domain");
  plane
    .verify_domain(tenant_id, domain.domain_id, 2)
    .await
    .expect("verify");
  let warmup = plane
    .dkim_begin_rotation(tenant_id, domain.domain_id, 3)
    .await
    .expect("rotate");
  plane
    .dkim_promote(tenant_id, domain.domain_id, warmup.slot, 4)
    .await
    .expect("promote");
  let server = MailServer::try_with_parts(plane, MailServerConfig::default(), NoopEmitter)
    .expect("server")
    .with_bucket_resource_id(1);
  (tenant_id, domain.domain_id, server)
}

#[test]
fn gv2_36_single_recipient_forwards_to_three_verified_targets_without_false_loop_error() {
  block_on(Box::pin(async {
    let (tenant_id, domain_id, server) = setup_fanout_server().await;
    let targets = [
      "t1@remote.example",
      "t2@remote.example",
      "t3@remote.example",
    ];
    let mut rcpt_li = Vec::with_capacity(targets.len());
    for (idx, target) in targets.iter().enumerate() {
      server
        .plane()
        .allow_forward_dest(tenant_id, target, false, 10 + idx as u64)
        .await
        .expect("allow forward target");
      let rule = server
        .plane()
        .create_route_rule(&RouteRuleReq {
          tenant_id,
          domain_id,
          priority: (idx + 1) as u32,
          match_kind: ROUTE_EXACT,
          match_pattern: "group",
          action: ACTION_FORWARD,
          action_target: target,
          stop_on_match: idx + 1 == targets.len(),
        })
        .await
        .expect("create rule");
      rcpt_li.push((
        "group@example.com".to_owned(),
        MailRouteCtx {
          tenant_id,
          domain_id,
          domain_norm: "example.com".to_owned(),
          local_norm: "group".to_owned(),
          recipient: "group@example.com".to_owned(),
          action: RouteAction::Forward {
            target: (*target).to_owned(),
            rule_id: rule.rule_id,
          },
        },
      ));
    }

    let raw_eml =
      b"From: <orig@sender.example>\r\nSubject: fanout\r\nMessage-ID: <fan1@sender.example>\r\n\r\nhello all";
    let mut tx = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.sender.example",
      sender: "orig@sender.example",
      rcpt_li,
      tls_used: true,
    });
    server.append_chunk(&mut tx, raw_eml).expect("chunk");
    server
      .commit_tx_at(tx, 1_700_000_000_000)
      .await
      .expect("three distinct forward targets for one recipient must all succeed");

    let outbox_li = server
      .plane()
      .list_outbox(tenant_id)
      .await
      .expect("list outbox");
    assert_eq!(outbox_li.len(), 3);
    for target in targets {
      assert!(
        outbox_li
          .iter()
          .any(|row| String::from_utf8_lossy(&row.rcpt_to_raw).contains(target)),
        "missing outbox entry for target {target}"
      );
    }

    // Same (recipient, target, msg_fp) still triggers LoopDepthExceeded on the 3rd attempt in 60s.
    let same_target_ctx = MailRouteCtx {
      tenant_id,
      domain_id,
      domain_norm: "example.com".to_owned(),
      local_norm: "group".to_owned(),
      recipient: "group@example.com".to_owned(),
      action: RouteAction::Forward {
        target: targets[0].to_owned(),
        rule_id: 1,
      },
    };
    let mut tx_second = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.sender.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("group@example.com".to_owned(), same_target_ctx.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_second, raw_eml).expect("chunk");
    server
      .commit_tx_at(tx_second, 1_700_000_010_000)
      .await
      .expect("second repeat to same target still allowed");

    let mut tx_third = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.sender.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("group@example.com".to_owned(), same_target_ctx)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_third, raw_eml).expect("chunk");
    let err = server
      .commit_tx_at(tx_third, 1_700_000_020_000)
      .await
      .expect_err("third repeat to same target within window must hit LoopDepthExceeded");
    assert!(matches!(err, Error::LoopDepthExceeded));
  }));
}
