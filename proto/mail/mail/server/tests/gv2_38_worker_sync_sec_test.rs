//! GV2_38 security regression tests for synchronous SMTP `DATA` worker execution:
//! 1. No busy-spin polling when no `hio_exec` clock domain is entered.
//! 2. 100% rejection of reserved forward headers (`From`, `Sender`, `Message-ID`,
//!    `Auto-Submitted`, `Precedence`, `X-Auto-Response-Suppress`, etc.). `Reply` allows
//!    same-domain `From` plus `Auto-Submitted`/`Precedence` overwrite but rejects other
//!    reserved headers, cross-domain or duplicate `From`.
//! 3. Unverified forward destinations never consume `S3Fifo` loop dedup quota.
//! 4. `Reply` enforces domain `send_enabled`, `max_msg_byte`, daily send quota, and
//!    forcibly overrides `Auto-Submitted: auto-replied`.

use core::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  hint::spin_loop,
  net::{IpAddr, Ipv6Addr, SocketAddr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{rc::Rc, time::Instant};

use anydb_mail_core::{
  ACTION_WORKER, DkimKeyring, Error as MailCoreErr, MailDomainRecord, MailPlane,
  QUOTA_SCOPE_DOMAIN, RouteRuleReq, forward_object_key,
};
use anydb_mail_server::{
  Error, HeaderItem, InboundEmailAction, InboundEmailEvent, InboundTxReq, InboundWorkerSpi,
  LOOP_DEDUP_MAX_FORWARDS_IN_WINDOW, MailEventPayload, MailServer, MailServerConfig, RouteOutcome,
  WorkerErr,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use hio_smtp::SmtpDeliverSpi as _;

fn block_on_counted<F: Future>(fut: F) -> (F::Output, usize) {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  let mut polls = 0usize;
  loop {
    polls += 1;
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return (out, polls);
    }
    spin_loop();
  }
}

fn block_on<F: Future>(fut: F) -> F::Output {
  block_on_counted(fut).0
}

type EvEntry = (String, String, u64);

#[derive(Clone, Default)]
struct EvLog(Rc<RefCell<Vec<EvEntry>>>);

impl EventEmitSpi for EvLog {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    _ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let _payload = MailEventPayload::decode(req.input.payload).expect("decode payload");
    self.0.borrow_mut().push((
      req.input.source_path.to_owned(),
      req.input.event_kind.to_owned(),
      req.occurrence_id,
    ));
    Ok(1)
  }
}

#[derive(Clone)]
enum WorkerMode {
  Hang { poll_cnt: Rc<Cell<usize>> },
  Verdict(StdResult<Option<InboundEmailAction>, WorkerErr>),
}

#[derive(Clone)]
struct SecWorker {
  mode: Rc<RefCell<WorkerMode>>,
}

impl SecWorker {
  fn new(mode: WorkerMode) -> Self {
    Self {
      mode: Rc::new(RefCell::new(mode)),
    }
  }

  fn set_mode(&self, mode: WorkerMode) {
    *self.mode.borrow_mut() = mode;
  }
}

impl InboundWorkerSpi for SecWorker {
  async fn handle_inbound_email(
    &self,
    _target: &str,
    _event: &InboundEmailEvent,
    _raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    let mode = self.mode.borrow().clone();
    match mode {
      WorkerMode::Hang { poll_cnt } => {
        poll_fn(|_cx| {
          poll_cnt.set(poll_cnt.get().saturating_add(1));
          Poll::Pending
        })
        .await
      }
      WorkerMode::Verdict(res) => res,
    }
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x42)),
    2525,
  )
}

async fn setup_domain(max_quota: u32) -> (TenantId, u64, MailPlane<MemKvStore, MemObjStore>) {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x55_u8; 32]));
  let tenant_id = TenantId::new(38).expect("tenant");
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await
    .expect("pool");
  let (mut domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await
    .expect("domain");
  domain.daily_send_quota = max_quota;
  update_domain_row(&plane, tenant_id, &domain).await;
  plane
    .verify_domain(tenant_id, domain.domain_id, 2)
    .await
    .expect("verify");
  plane
    .create_route_rule(&RouteRuleReq {
      tenant_id,
      domain_id: domain.domain_id,
      priority: 1,
      match_kind: 0,
      match_pattern: "hook",
      action: ACTION_WORKER,
      action_target: "on_mail",
      stop_on_match: true,
    })
    .await
    .expect("worker rule");
  (tenant_id, domain.domain_id, plane)
}

async fn update_domain_row(
  plane: &MailPlane<MemKvStore, MemObjStore>,
  tid: TenantId,
  dom: &MailDomainRecord,
) {
  let mut txn = plane
    .rel()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      MailDomainRecord::TABLE,
    )
    .await
    .expect("begin dom");
  MailDomainRecord::put(&mut txn, dom).await.expect("put dom");
  txn.commit().await.expect("commit dom");
}

#[test]
fn gv2_38_no_clock_domain_timeout_does_not_spin() {
  let poll_cnt = Rc::new(Cell::new(0usize));
  let worker = SecWorker::new(WorkerMode::Hang {
    poll_cnt: Rc::clone(&poll_cnt),
  });
  let (server, route) = block_on(async {
    let (_, _, plane) = setup_domain(100).await;
    let server = MailServer::try_with_parts(plane, MailServerConfig::default(), EvLog::default())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker)
      .with_worker_timeout_ms(60_000);
    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    (server, route)
  });

  let raw = b"From: <orig@sender.example>\r\nSubject: timeout\r\n\r\nhi";
  let mut tx = server.begin_inbound_tx(InboundTxReq {
    peer: peer_v6(),
    helo: "mx.orig.example",
    sender: "orig@sender.example",
    rcpt_li: vec![("hook@example.com".to_owned(), route)],
    tls_used: true,
  });
  server.append_chunk(&mut tx, raw).expect("chunk");

  // Running outside hio_exec clock domain must fail immediately without spinning for 60s.
  let started = Instant::now();
  let (res, outer_polls) = block_on_counted(server.commit_tx_at(tx, 1_700_000_000_000));
  let elapsed = started.elapsed();

  let err = res.expect_err("pending worker without clock domain must timeout");
  assert!(matches!(err, Error::TempError(_)));
  let (code, _) = server.map_deliver_err(&err);
  assert_eq!(code, 451);
  assert_eq!(poll_cnt.get(), 1, "worker future must be polled once only");
  assert_eq!(outer_polls, 1, "must not busy-spin via wake_by_ref");
  assert!(
    elapsed.as_secs() < 5,
    "timeout without clock domain took too long: {elapsed:?}"
  );
}

#[test]
fn gv2_38_reserved_forward_headers_rejected_and_unverified_does_not_consume_s3fifo() {
  block_on(async {
    let (tenant_id, _, plane) = setup_domain(100).await;
    plane
      .allow_forward_dest(tenant_id, "verified@remote.example", false, 10)
      .await
      .expect("allow verified");
    let worker = SecWorker::new(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Forward {
      to: Box::from("verified@remote.example"),
      header_li: Vec::new(),
    }))));
    let server = MailServer::try_with_parts(plane, MailServerConfig::default(), EvLog::default())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone());

    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    let raw = b"From: <orig@sender.example>\r\nSubject: fwd\r\nMessage-ID: <gv238-1@sender.example>\r\n\r\nhi";

    // 1. Every reserved forwarding header must be 100% rejected.
    for reserved in [
      "From",
      "from",
      "Sender",
      "Message-ID",
      "Auto-Submitted",
      "Precedence",
      "X-Auto-Response-Suppress",
      "Delivered-To",
      "X-AnyDB-Loop",
      "Received",
      "Authentication-Results",
      "DKIM-Signature",
      "ARC-Seal",
      "Return-Path",
      "Bcc",
      "x-anydb-envelope-bcc",
      "x-anydb-raw-mime",
    ] {
      worker.set_mode(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Forward {
        to: Box::from("verified@remote.example"),
        header_li: vec![HeaderItem::new(reserved, "spoofed")],
      }))));
      let mut tx = server.begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.orig.example",
        sender: "orig@sender.example",
        rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
        tls_used: true,
      });
      server.append_chunk(&mut tx, raw).expect("chunk");
      let err = server
        .commit_tx_at(tx, 1_700_000_000_100)
        .await
        .expect_err("reserved forward header must fail");
      assert!(
        matches!(err, Error::Config(_)),
        "expected Error::Config for reserved header {reserved}, got {err:?}"
      );
    }

    // 2. Repeated unverified destinations must not consume S3Fifo dedup quota.
    worker.set_mode(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Forward {
      to: Box::from("unverified@attacker.example"),
      header_li: Vec::new(),
    }))));
    for idx in 0..(usize::from(LOOP_DEDUP_MAX_FORWARDS_IN_WINDOW) + 2) {
      let mut tx = server.begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.orig.example",
        sender: "orig@sender.example",
        rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
        tls_used: true,
      });
      server.append_chunk(&mut tx, raw).expect("chunk");
      let err = server
        .commit_tx_at(tx, 1_700_000_001_000 + idx as u64)
        .await
        .expect_err("unverified target must fail");
      assert!(
        matches!(err, Error::PermissionDenied),
        "expected PermissionDenied at attempt {idx}, got {err:?}"
      );
    }

    // 3. Subsequent legitimate forward still gets its full S3Fifo window budget.
    worker.set_mode(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Forward {
      to: Box::from("verified@remote.example"),
      header_li: vec![HeaderItem::new("X-Worker-Note", "clean")],
    }))));
    for idx in 0..usize::from(LOOP_DEDUP_MAX_FORWARDS_IN_WINDOW) {
      let mut tx = server.begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.orig.example",
        sender: "orig@sender.example",
        rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
        tls_used: true,
      });
      server.append_chunk(&mut tx, raw).expect("chunk");
      server
        .commit_tx_at(tx, 1_700_000_002_000 + idx as u64)
        .await
        .expect("verified forward within S3Fifo window must succeed");
    }

    // Next attempt hits the S3Fifo breaker cleanly.
    let mut tx_over = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_over, raw).expect("chunk");
    let err_over = server
      .commit_tx_at(tx_over, 1_700_000_003_000)
      .await
      .expect_err("exceeding window must hit LoopDepthExceeded");
    assert!(matches!(err_over, Error::LoopDepthExceeded));
  });
}

#[test]
fn gv2_38_worker_reply_enforces_send_enabled_size_quota_and_auto_submitted() {
  block_on(async {
    let (tenant_id, domain_id, plane) = setup_domain(1).await;
    let cfg = MailServerConfig {
      max_msg_byte: 512,
      ..MailServerConfig::default()
    };
    let worker = SecWorker::new(WorkerMode::Verdict(Ok(None)));
    let server = MailServer::try_with_parts(plane, cfg, EvLog::default())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone());
    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    let orig =
      b"From: <orig@sender.example>\r\nSubject: hi\r\nMessage-ID: <m1@s.example>\r\n\r\nhi";

    // 1. Oversized reply_body (> max_msg_byte = 512) must fail with TooLarge and zero ObjStore writes.
    let huge_reply = vec![b'A'; 600];
    worker.set_mode(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Reply {
      body: huge_reply,
    }))));
    let mut tx_big = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_big, orig).expect("chunk");
    let err_big = server
      .commit_tx_at(tx_big, 1_700_000_000_000)
      .await
      .expect_err("oversized reply must fail");
    assert!(matches!(err_big, Error::TooLarge));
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

    // 2. Spoofed `Auto-Submitted: no` is forcibly overwritten with `Auto-Submitted: auto-replied`,
    //    and daily send quota (limit = 1) is deducted atomically with the outbox row.
    let spoofed_reply = b"From: <hook@example.com>\r\nTo: <orig@sender.example>\r\nAuto-Submitted: no\r\nSubject: Re: hi\r\n\r\nok\r\n".to_vec();
    worker.set_mode(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Reply {
      body: spoofed_reply.clone(),
    }))));
    let mut tx_ok = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_ok, orig).expect("chunk");
    let outbox_id = server
      .commit_tx_at(tx_ok, 1_700_000_001_000)
      .await
      .expect("first reply succeeds")
      .parse::<u64>()
      .expect("outbox id");
    let reply_raw = server
      .plane()
      .read_outbox_raw(tenant_id, outbox_id)
      .await
      .expect("read reply");
    let reply_text = String::from_utf8_lossy(&reply_raw);
    assert!(reply_text.contains("Auto-Submitted: auto-replied\r\n"));
    assert!(
      !reply_text
        .to_ascii_lowercase()
        .contains("auto-submitted: no")
    );
    assert!(reply_text.contains("Precedence: bulk\r\n"));

    let quota_row = server
      .plane()
      .daily_quota_record(tenant_id, QUOTA_SCOPE_DOMAIN, domain_id, 1_700_000_001_000)
      .await
      .expect("quota read");
    assert_eq!(quota_row.sent_cnt, 1);

    // 3. Second reply hits domain daily_send_quota == 1 with zero extra ObjStore writes.
    let mut tx_quota = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_quota, orig).expect("chunk");
    let err_quota = server
      .commit_tx_at(tx_quota, 1_700_000_002_000)
      .await
      .expect_err("quota exhausted must fail");
    assert!(matches!(err_quota, Error::Mail(MailCoreErr::QuotaExceeded)));
    assert_eq!(
      server
        .plane()
        .obj()
        .list_page(&ListPageReq::prefix("", 100))
        .await
        .expect("list")
        .item_li
        .len(),
      1
    );

    // 4. Disabling `user_send_enabled` rejects Reply with PermissionDenied.
    let mut dom = server
      .plane()
      .get_domain(tenant_id, domain_id)
      .await
      .expect("get dom")
      .expect("dom exists");
    dom.daily_send_quota = 100;
    dom.user_send_enabled = false;
    update_domain_row(server.plane(), tenant_id, &dom).await;
    let mut tx_disabled = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_disabled, orig).expect("chunk");
    let err_disabled = server
      .commit_tx_at(tx_disabled, 1_700_000_003_000)
      .await
      .expect_err("disabled send must reject Reply");
    assert!(matches!(err_disabled, Error::PermissionDenied));
  });
}

#[test]
fn gv2_38_worker_reply_rejects_reserved_headers_and_bare_line_or_nul() {
  block_on(async {
    let (tenant_id, domain_id, plane) = setup_domain(100).await;
    let worker = SecWorker::new(WorkerMode::Verdict(Ok(None)));
    let server = MailServer::try_with_parts(plane, MailServerConfig::default(), EvLog::default())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone());
    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    let orig =
      b"From: <orig@sender.example>\r\nSubject: hi\r\nMessage-ID: <m1@s.example>\r\n\r\nhi";
    let bad_payloads: Vec<Vec<u8>> = vec![
      b"From: <admin@victim.example>\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"From: <hook@example.com>\r\nFrom: <admin@victim.example>\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"From: <hook@example.com>, <admin@victim.example>\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"From: <not-a-mailbox>\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"Sender: <admin@victim.example>\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"Bcc: <leak@victim.example>\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"X-AnyDB-Loop: v1; hop=1\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"Delivered-To: hook@example.com\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"DKIM-Signature: v=1; a=rsa-sha256\r\nTo: <orig@sender.example>\r\n\r\nx".to_vec(),
      b"To: <orig@sender.example>\nSubject: Re: hi\r\n\r\nx".to_vec(),
      b"To: <orig@sender.example>\rSubject: Re: hi\r\n\r\nx".to_vec(),
      b"To: <orig@sender.example>\r\nSubject: Re: hi\r\n\r\nx\0".to_vec(),
    ];
    for (idx, payload) in bad_payloads.into_iter().enumerate() {
      worker.set_mode(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Reply {
        body: payload,
      }))));
      let mut tx = server.begin_inbound_tx(InboundTxReq {
        peer: peer_v6(),
        helo: "mx.orig.example",
        sender: "orig@sender.example",
        rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
        tls_used: true,
      });
      server.append_chunk(&mut tx, orig).expect("chunk");
      let err = server
        .commit_tx_at(tx, 1_700_000_010_000 + idx as u64)
        .await
        .expect_err("malicious reply payload must be rejected");
      assert!(
        matches!(err, Error::Config(_)),
        "case {idx} expected Config rejection, got {err:?}"
      );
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
    assert!(
      server
        .plane()
        .list_outbox(tenant_id)
        .await
        .expect("outbox")
        .is_empty()
    );
    let quota_row = server
      .plane()
      .daily_quota_record(tenant_id, QUOTA_SCOPE_DOMAIN, domain_id, 1_700_000_010_000)
      .await
      .expect("quota read");
    assert_eq!(quota_row.sent_cnt, 0);
    assert_eq!(quota_row.sent_byte, 0);
  });
}

#[test]
fn gv2_38_worker_reply_obj_put_failure_leaves_zero_quota_delta() {
  block_on(async {
    let (tenant_id, domain_id, plane) = setup_domain(100).await;
    let worker = SecWorker::new(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Reply {
      body: b"To: <orig@sender.example>\r\nSubject: Re: hi\r\n\r\nok\r\n".to_vec(),
    }))));
    let server = MailServer::try_with_parts(plane, MailServerConfig::default(), EvLog::default())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker);
    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    let orig =
      b"From: <orig@sender.example>\r\nSubject: hi\r\nMessage-ID: <m1@s.example>\r\n\r\nhi";
    let clash_key = ObjKey::parse(&forward_object_key(tenant_id.get(), 1)).expect("clash key");
    server
      .plane()
      .obj()
      .put(&clash_key, b"occupied", PutCond::if_absent())
      .await
      .expect("seed clash object");
    let mut tx = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx, orig).expect("chunk");
    let err = server
      .commit_tx_at(tx, 1_700_000_100_000)
      .await
      .expect_err("object put conflict must fail reply");
    assert!(matches!(err, Error::Obj(_)));
    let quota_row = server
      .plane()
      .daily_quota_record(tenant_id, QUOTA_SCOPE_DOMAIN, domain_id, 1_700_000_100_000)
      .await
      .expect("quota read");
    assert_eq!(quota_row.sent_cnt, 0);
    assert_eq!(quota_row.sent_byte, 0);
    assert!(
      server
        .plane()
        .list_outbox(tenant_id)
        .await
        .expect("outbox")
        .is_empty()
    );
    assert_eq!(
      server
        .plane()
        .obj()
        .list_page(&ListPageReq::prefix("", 100))
        .await
        .expect("list")
        .item_li
        .len(),
      1
    );
  });
}

#[test]
fn gv2_38_worker_reply_txn_failure_leaves_zero_quota_delta_and_no_orphan_obj() {
  block_on(async {
    let (tenant_id, domain_id, plane) = setup_domain(1).await;
    let worker = SecWorker::new(WorkerMode::Verdict(Ok(Some(InboundEmailAction::Reply {
      body: b"To: <orig@sender.example>\r\nSubject: Re: hi\r\n\r\nok\r\n".to_vec(),
    }))));
    let server = MailServer::try_with_parts(plane, MailServerConfig::default(), EvLog::default())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker);
    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    let orig =
      b"From: <orig@sender.example>\r\nSubject: hi\r\nMessage-ID: <m1@s.example>\r\n\r\nhi";
    let mut tx_ok = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_ok, orig).expect("chunk");
    server
      .commit_tx_at(tx_ok, 1_700_000_200_000)
      .await
      .expect("first reply succeeds");
    let before = server
      .plane()
      .daily_quota_record(tenant_id, QUOTA_SCOPE_DOMAIN, domain_id, 1_700_000_200_000)
      .await
      .expect("quota before");
    assert_eq!(before.sent_cnt, 1);
    let mut tx_fail = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_fail, orig).expect("chunk");
    let err = server
      .commit_tx_at(tx_fail, 1_700_000_201_000)
      .await
      .expect_err("quota exhausted must roll back reply outbox");
    assert!(matches!(err, Error::Mail(MailCoreErr::QuotaExceeded)));
    let after = server
      .plane()
      .daily_quota_record(tenant_id, QUOTA_SCOPE_DOMAIN, domain_id, 1_700_000_201_000)
      .await
      .expect("quota after");
    assert_eq!(after.sent_cnt, before.sent_cnt);
    assert_eq!(after.sent_byte, before.sent_byte);
    assert_eq!(
      server
        .plane()
        .list_outbox(tenant_id)
        .await
        .expect("outbox")
        .len(),
      1
    );
    assert_eq!(
      server
        .plane()
        .obj()
        .list_page(&ListPageReq::prefix("", 100))
        .await
        .expect("list")
        .item_li
        .len(),
      1
    );
  });
}
