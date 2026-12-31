//! EM1_11 integration tests: four-layer forwarding loop guard (`Delivered-To`,
//! keyed BLAKE3 `X-AnyDB-Loop`, `Received` cap, `S3Fifo` breaker, RFC 3834, zero bounce storm).

use core::{
  future::Future,
  hint::spin_loop,
  net::{IpAddr, Ipv6Addr, SocketAddr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, rc::Rc};

use anydb_mail_core::{
  ACTION_FORWARD, ACTION_MAILBOX, ACTION_WORKER, CreateAccountReq, DkimKeyring, MailPlane,
  RouteRuleReq,
};
use anydb_mail_server::{
  Error, InboundEmailAction, InboundEmailEvent, InboundTxReq, InboundWorkerSpi, MailServer,
  MailServerConfig, RouteOutcome, WorkerErr, should_suppress_auto_reply,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_smtp::SmtpDeliverSpi as _;
use mail_auth_core::{ArcChainStatus, verify_arc};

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

#[derive(Clone)]
struct ActionWorker {
  action: Rc<RefCell<InboundEmailAction>>,
}

impl ActionWorker {
  fn new(action: InboundEmailAction) -> Self {
    Self {
      action: Rc::new(RefCell::new(action)),
    }
  }
}

impl InboundWorkerSpi for ActionWorker {
  async fn handle_inbound_email(
    &self,
    _target: &str,
    _event: &InboundEmailEvent,
    _raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    Ok(Some(self.action.borrow().clone()))
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x77)),
    2525,
  )
}

struct LoopHarness {
  tenant_id: TenantId,
  domain_id: u64,
  account_id: u64,
  dkim_selector: String,
  dkim_txt: String,
  plane: MailPlane<MemKvStore, MemObjStore>,
}

async fn setup_loop_harness() -> LoopHarness {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x55_u8; 32]));
  let tenant_id = TenantId::new(20).expect("tenant");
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
  let mats = anydb_mail_server::dkim_material_for(&plane, "example.com")
    .await
    .expect("dkim");
  let mat = &mats[0];
  let dkim_txt = mat.key.dkim_txt_value().expect("dkim txt");
  let dkim_selector = mat.selector.clone();

  let account = plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"pass-1234",
      principal_id: Some(10),
      storage_quota_byte: 4 * 1024 * 1024,
      now_ms: 5,
    })
    .await
    .expect("alice");
  plane
    .create_route_rule(&RouteRuleReq {
      tenant_id,
      domain_id: domain.domain_id,
      priority: 1,
      match_kind: 0,
      match_pattern: "alice",
      action: ACTION_MAILBOX,
      action_target: &account.account_id.to_string(),
      stop_on_match: true,
    })
    .await
    .expect("alice rule");

  plane
    .allow_forward_dest(tenant_id, "ext@remote.example", false, 6)
    .await
    .expect("allow ext");
  plane
    .create_route_rule(&RouteRuleReq {
      tenant_id,
      domain_id: domain.domain_id,
      priority: 2,
      match_kind: 0,
      match_pattern: "fwd",
      action: ACTION_FORWARD,
      action_target: "ext@remote.example",
      stop_on_match: true,
    })
    .await
    .expect("fwd rule");

  LoopHarness {
    tenant_id,
    domain_id: domain.domain_id,
    account_id: account.account_id,
    dkim_selector,
    dkim_txt,
    plane,
  }
}

fn strip_header_lines(raw: &[u8], remove_name: &[u8]) -> Vec<u8> {
  let text = String::from_utf8_lossy(raw);
  let mut out = String::with_capacity(raw.len());
  let mut in_headers = true;
  for line in text.split_inclusive("\r\n") {
    if in_headers {
      if line == "\r\n" {
        in_headers = false;
        out.push_str(line);
        continue;
      }
      if let Some((name, _)) = line.split_once(':')
        && name.trim().as_bytes().eq_ignore_ascii_case(remove_name)
      {
        continue;
      }
    }
    out.push_str(line);
  }
  out.into_bytes()
}

macro_rules! accept_route {
  ($srv:expr, $rcpt:expr, $ts:expr) => {
    match $srv.route_recipient($rcpt, $ts).await.expect("route") {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("unexpected route: {other:?}"),
    }
  };
}

macro_rules! send_tx {
  ($srv:expr, $helo:expr, $sender:expr, $rcpt:expr, $route:expr, $raw:expr, $ts:expr) => {{
    let mut tx = $srv.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: $helo,
      sender: $sender,
      rcpt_li: vec![($rcpt.to_owned(), $route)],
      tls_used: true,
    });
    $srv.append_chunk(&mut tx, $raw).expect("chunk");
    $srv.commit_tx_at(tx, $ts).await
  }};
}

#[test]
fn em1_11_loop_guard_blocks_delivered_to_and_signed_x_anydb_loop() {
  block_on(Box::pin(async {
    let h = setup_loop_harness().await;
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)
      .expect("server")
      .with_bucket_resource_id(1);

    let route = accept_route!(server, "fwd@example.com", 100);
    let orig_msg = b"From: <orig@sender.example>\r\nSubject: loop\r\nMessage-ID: <m1@sender.example>\r\n\r\nhello";
    let outbox_id = send_tx!(
      server,
      "mx.sender.example",
      "orig@sender.example",
      "fwd@example.com",
      route.clone(),
      orig_msg,
      1_700_000_000_000
    )
    .expect("first forward")
    .parse::<u64>()
    .expect("id");

    let fwd_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, outbox_id)
      .await
      .expect("fwd raw");
    let fwd_text = String::from_utf8_lossy(&fwd_raw);
    assert!(fwd_text.contains("Delivered-To: fwd@example.com\r\n"));
    assert!(fwd_text.contains("X-AnyDB-Loop: v1; hop=1; rcpt="));
    assert!(fwd_text.contains("Received: from mx.sender.example by mail.localhost with ESMTP;"));
    let arc_status = verify_arc(&fwd_raw, |dom, sel| {
      if dom.eq_ignore_ascii_case("example.com") && sel.eq_ignore_ascii_case(&h.dkim_selector) {
        Ok(h.dkim_txt.clone())
      } else {
        Err(mail_auth_core::Error::InvalidPublicKey)
      }
    })
    .expect("arc");
    assert_eq!(arc_status, ArcChainStatus::Pass);

    let obj_before = server
      .plane()
      .obj()
      .list_page(&ListPageReq::prefix("", 100))
      .await
      .expect("list")
      .item_li
      .len();

    // 1. Round-trip with both `Delivered-To` and `X-AnyDB-Loop` fails with 550 5.4.6 & zero writes.
    let err = send_tx!(
      server,
      "mx.remote.example",
      "SRS0=abcd=ZZ=sender.example=orig@example.com",
      "fwd@example.com",
      route.clone(),
      &fwd_raw,
      1_700_000_001_000
    )
    .expect_err("loop must fail");
    assert!(matches!(err, Error::LoopDepthExceeded));
    let (code, smtp_msg) = server.map_deliver_err(&err);
    assert_eq!(code, 550);
    assert!(smtp_msg.starts_with("5.4.6 "));

    // 2. Stripping `Delivered-To` still triggers signed `X-AnyDB-Loop` protection.
    let without_delivered_to = strip_header_lines(&fwd_raw, b"delivered-to");
    let err_sig = send_tx!(
      server,
      "mx.remote.example",
      "orig@sender.example",
      "fwd@example.com",
      route,
      &without_delivered_to,
      1_700_000_002_000
    )
    .expect_err("signed header must stop loop");
    assert!(matches!(err_sig, Error::LoopDepthExceeded));

    let obj_after = server
      .plane()
      .obj()
      .list_page(&ListPageReq::prefix("", 100))
      .await
      .expect("list")
      .item_li
      .len();
    assert_eq!(obj_before, obj_after);
  }));
}

#[test]
fn em1_11_forged_headers_mailbox_isolation_and_max_internal_hops() {
  block_on(Box::pin(async {
    let h = setup_loop_harness().await;
    h.plane
      .allow_forward_dest(h.tenant_id, "ext2@remote.example", false, 10)
      .await
      .expect("allow ext2");
    h.plane
      .allow_forward_dest(h.tenant_id, "ext3@remote.example", false, 10)
      .await
      .expect("allow ext3");
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 3,
        match_kind: 0,
        match_pattern: "hop2",
        action: ACTION_FORWARD,
        action_target: "ext2@remote.example",
        stop_on_match: true,
      })
      .await
      .expect("hop2");
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 4,
        match_kind: 0,
        match_pattern: "hop3",
        action: ACTION_FORWARD,
        action_target: "ext3@remote.example",
        stop_on_match: true,
      })
      .await
      .expect("hop3");

    let cfg = MailServerConfig {
      max_internal_forward_hops: 2,
      ..MailServerConfig::default()
    };
    let server = MailServer::try_with_parts(h.plane, cfg, NoopEmitter)
      .expect("server")
      .with_bucket_resource_id(1);

    // 1. Forged `Delivered-To` does NOT block local `RouteAction::Mailbox`.
    let alice_route = accept_route!(server, "alice@example.com", 100);
    let forged_mbox_msg = b"Delivered-To: alice@example.com\r\n\
      X-AnyDB-Loop: v1; hop=99; rcpt=0000000000000000; rule=1; sig=deadbeefdeadbeefdeadbeef\r\n\
      From: <orig@sender.example>\r\nSubject: local\r\n\r\nhi";
    let msg_id = send_tx!(
      server,
      "mx.orig.example",
      "orig@sender.example",
      "alice@example.com",
      alice_route,
      forged_mbox_msg,
      1_700_000_010_000
    )
    .expect("mailbox ignores Delivered-To")
    .parse::<u64>()
    .expect("msg id");
    assert!(
      server
        .plane()
        .get_message(h.tenant_id, h.account_id, msg_id)
        .await
        .expect("get")
        .is_some()
    );

    // 2. Forged `X-AnyDB-Loop` is ignored; legitimate chain hits `max_internal_forward_hops = 2`.
    let fwd_route = accept_route!(server, "fwd@example.com", 101);
    let forged_fwd_msg =
      b"X-AnyDB-Loop: v1; hop=99; rcpt=0000000000000000; rule=1; sig=000000000000000000000000\r\n\
      From: <orig@sender.example>\r\nSubject: hop1\r\n\r\nbody";
    let hop1_id = send_tx!(
      server,
      "mx.orig.example",
      "orig@sender.example",
      "fwd@example.com",
      fwd_route,
      forged_fwd_msg,
      1_700_000_011_000
    )
    .expect("forged signature ignored")
    .parse::<u64>()
    .expect("hop1 id");
    let hop1_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, hop1_id)
      .await
      .expect("hop1 raw");
    assert!(String::from_utf8_lossy(&hop1_raw).contains("X-AnyDB-Loop: v1; hop=1;"));

    let hop2_route = accept_route!(server, "hop2@example.com", 102);
    let hop2_id = send_tx!(
      server,
      "mx.relay.example",
      "orig@sender.example",
      "hop2@example.com",
      hop2_route,
      &hop1_raw,
      1_700_000_012_000
    )
    .expect("hop 2 permitted")
    .parse::<u64>()
    .expect("hop2 id");
    let hop2_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, hop2_id)
      .await
      .expect("hop2 raw");

    let hop3_route = accept_route!(server, "hop3@example.com", 103);
    let err_hop3 = send_tx!(
      server,
      "mx.relay2.example",
      "orig@sender.example",
      "hop3@example.com",
      hop3_route,
      &hop2_raw,
      1_700_000_013_000
    )
    .expect_err("hop 3 must fail");
    assert!(matches!(err_hop3, Error::LoopDepthExceeded));
  }));
}

#[test]
fn em1_11_received_cap_s3fifo_breaker_and_rfc3834_suppression() {
  block_on(Box::pin(async {
    let h = setup_loop_harness().await;
    let cfg = MailServerConfig {
      max_received_hops: 3,
      loop_dedup_ttl_ms: 600_000,
      ..MailServerConfig::default()
    };
    let server = MailServer::try_with_parts(h.plane, cfg, NoopEmitter)
      .expect("server")
      .with_bucket_resource_id(1);

    let fwd_route = accept_route!(server, "fwd@example.com", 100);

    // 1. Received count > max_received_hops (3) -> Error::LoopDepthExceeded (550 5.4.6).
    let too_many_received = b"Received: from h4\r\nReceived: from h3\r\nReceived: from h2\r\n\
      Received: from h1\r\nFrom: <orig@sender.example>\r\nSubject: rec\r\n\r\nbody";
    assert!(matches!(
      send_tx!(
        server,
        "mx.orig.example",
        "orig@sender.example",
        "fwd@example.com",
        fwd_route.clone(),
        too_many_received,
        1_700_000_020_000
      ),
      Err(Error::LoopDepthExceeded)
    ));

    // 2. Stripped-header replay trips S3Fifo breaker on the 3rd attempt within 600s.
    let raw_replay =
      b"Message-ID: <same-id@sender.example>\r\nFrom: <orig@sender.example>\r\nSubject: r\r\n\r\nhi";
    for idx in 0..2 {
      send_tx!(
        server,
        "mx.orig.example",
        "orig@sender.example",
        "fwd@example.com",
        fwd_route.clone(),
        raw_replay,
        1_700_000_030_000 + idx * 1_000
      )
      .expect("first two permitted");
    }
    assert!(matches!(
      send_tx!(
        server,
        "mx.orig.example",
        "orig@sender.example",
        "fwd@example.com",
        fwd_route,
        raw_replay,
        1_700_000_032_000
      ),
      Err(Error::LoopDepthExceeded)
    ));

    // 3. RFC 3834 auto-reply suppression check.
    assert!(should_suppress_auto_reply(
      "",
      b"From: <a@b.example>\r\n\r\nhi"
    ));
    assert!(should_suppress_auto_reply(
      "<>",
      b"From: <a@b.example>\r\n\r\nhi"
    ));
    assert!(should_suppress_auto_reply(
      "user@example.com",
      b"Auto-Submitted: auto-replied\r\n\r\nhi"
    ));
    assert!(should_suppress_auto_reply(
      "user@example.com",
      b"X-Auto-Response-Suppress: OOF, All\r\n\r\nhi"
    ));
    assert!(should_suppress_auto_reply(
      "user@example.com",
      b"Precedence: bulk\r\n\r\nhi"
    ));
    assert!(!should_suppress_auto_reply(
      "user@example.com",
      b"Auto-Submitted: no\r\nFrom: <user@example.com>\r\n\r\nhi"
    ));
  }));
}

#[test]
fn em1_11_config_defaults_tighten_received_hops_and_loop_limits() {
  let cfg = MailServerConfig::default();
  assert_eq!(cfg.max_received_hops, 25);
  assert_eq!(cfg.max_internal_forward_hops, 3);
  assert_eq!(cfg.loop_dedup_ttl_ms, 600_000);
}

#[test]
fn em1_11_worker_forward_writes_trace_headers_and_blocks_round_trip() {
  block_on(Box::pin(async {
    let h = setup_loop_harness().await;
    h.plane
      .allow_forward_dest(h.tenant_id, "wfwd@remote.example", false, 10)
      .await
      .expect("allow worker dest");
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 3,
        match_kind: 0,
        match_pattern: "hook",
        action: ACTION_WORKER,
        action_target: "on_hook",
        stop_on_match: true,
      })
      .await
      .expect("worker rule");

    let worker = ActionWorker::new(InboundEmailAction::Forward {
      to: Box::from("wfwd@remote.example"),
      header_li: Vec::new(),
    });
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker);

    let route = accept_route!(server, "hook@example.com", 100);
    let raw =
      b"From: <orig@sender.example>\r\nSubject: worker fwd\r\nMessage-ID: <wf1@sender.example>\r\n\r\nhi";
    let outbox_id = send_tx!(
      server,
      "mx.orig.example",
      "orig@sender.example",
      "hook@example.com",
      route.clone(),
      raw,
      1_700_000_100_000
    )
    .expect("worker forward")
    .parse::<u64>()
    .expect("outbox id");
    let fwd_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, outbox_id)
      .await
      .expect("read fwd raw");
    let fwd_text = String::from_utf8_lossy(&fwd_raw);
    assert!(fwd_text.contains("Delivered-To: hook@example.com\r\n"));
    assert!(fwd_text.contains("X-AnyDB-Loop: v1; hop=1; rcpt="));
    assert!(fwd_text.contains("Received: from mx.orig.example by mail.localhost with ESMTP;"));

    let obj_before = server
      .plane()
      .obj()
      .list_page(&ListPageReq::prefix("", 100))
      .await
      .expect("list")
      .item_li
      .len();
    let err = send_tx!(
      server,
      "mx.remote.example",
      "orig@sender.example",
      "hook@example.com",
      route,
      &fwd_raw,
      1_700_000_101_000
    )
    .expect_err("worker forward loop must fail");
    assert!(matches!(err, Error::LoopDepthExceeded));
    let (code, smtp_msg) = server.map_deliver_err(&err);
    assert_eq!(code, 550);
    assert!(smtp_msg.starts_with("5.4.6 "));
    let obj_after = server
      .plane()
      .obj()
      .list_page(&ListPageReq::prefix("", 100))
      .await
      .expect("list")
      .item_li
      .len();
    assert_eq!(obj_before, obj_after);
  }));
}

#[test]
fn em1_11_worker_reply_guards_and_forced_auto_submitted_headers() {
  block_on(Box::pin(async {
    let h = setup_loop_harness().await;
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 3,
        match_kind: 0,
        match_pattern: "hook",
        action: ACTION_WORKER,
        action_target: "on_hook",
        stop_on_match: true,
      })
      .await
      .expect("worker rule");

    let reply_body = b"From: <hook@example.com>\r\nTo: <orig@sender.example>\r\nSubject: Re: hi\r\nAuto-Submitted: no\r\nPrecedence: first-class\r\n\r\nok\r\n".to_vec();
    let worker = ActionWorker::new(InboundEmailAction::Reply { body: reply_body });
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker);

    let route = accept_route!(server, "hook@example.com", 100);

    let suppressed = [
      (
        "",
        b"From: <orig@sender.example>\r\nSubject: null sender\r\n\r\nhi".as_slice(),
      ),
      (
        "orig@sender.example",
        b"Auto-Submitted: auto-replied\r\nFrom: <orig@sender.example>\r\n\r\nhi".as_slice(),
      ),
      (
        "orig@sender.example",
        b"X-Auto-Response-Suppress: All\r\nFrom: <orig@sender.example>\r\n\r\nhi".as_slice(),
      ),
    ];
    for (idx, (sender, raw)) in suppressed.into_iter().enumerate() {
      let res = send_tx!(
        server,
        "mx.orig.example",
        sender,
        "hook@example.com",
        route.clone(),
        raw,
        1_700_000_110_000 + idx as u64
      )
      .expect("suppressed auto-reply still accepts inbound");
      assert_eq!(res, "0", "suppressed case {idx} must not emit a reply");
    }
    assert!(
      server
        .plane()
        .obj()
        .list_page(&ListPageReq::prefix("", 100))
        .await
        .expect("list")
        .item_li
        .is_empty()
    );

    let normal =
      b"From: <orig@sender.example>\r\nSubject: human\r\nMessage-ID: <m1@sender.example>\r\n\r\nhi";
    let outbox_id = send_tx!(
      server,
      "mx.orig.example",
      "orig@sender.example",
      "hook@example.com",
      route,
      normal,
      1_700_000_120_000
    )
    .expect("reply ok")
    .parse::<u64>()
    .expect("outbox id");
    let reply_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, outbox_id)
      .await
      .expect("reply raw");
    let reply_text = String::from_utf8_lossy(&reply_raw);
    assert!(reply_text.contains("Auto-Submitted: auto-replied\r\n"));
    assert!(reply_text.contains("Precedence: bulk\r\n"));
    let lower = reply_text.to_ascii_lowercase();
    assert!(!lower.contains("auto-submitted: no"));
    assert!(!lower.contains("precedence: first-class"));
  }));
}
