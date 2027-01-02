//! EM1_05 Part 2 integration tests: synchronous SMTP `DATA` worker interception
//! (`Reject`, `Forward`, `Reply`, `Store`, `Accept`/`None`, and timeout `451`).

use core::{
  future::{Future, poll_fn},
  hint::spin_loop,
  net::{IpAddr, Ipv6Addr, SocketAddr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, rc::Rc};

use anydb_mail_core::{
  ACTION_WORKER, CreateAccountReq, DkimKeyring, MailPlane, RouteRuleReq, worker_object_key,
};
use anydb_mail_server::{
  Error, HeaderItem, InboundEmailAction, InboundEmailEvent, InboundTxReq, InboundWorkerSpi,
  MailEventPayload, MailServer, MailServerConfig, RouteOutcome, WorkerErr,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_smtp::SmtpDeliverSpi as _;
use mail_auth_core::{ArcChainStatus, Error as MailAuthErr, verify_arc};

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

type EvEntry = (String, String, u64, u8, MailEventPayload);

#[derive(Clone, Default)]
struct EvLog(Rc<RefCell<Vec<EvEntry>>>);

impl EventEmitSpi for EvLog {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    true
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    _sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    let payload = MailEventPayload::decode(req.input.payload).expect("decode payload");
    self.0.borrow_mut().push((
      req.input.source_path.to_owned(),
      req.input.event_kind.to_owned(),
      req.occurrence_id,
      ctx.hop_depth,
      payload,
    ));
    Ok(1)
  }
}

#[derive(Clone)]
enum MockWorkerMode {
  Hang,
  Verdict(StdResult<Option<InboundEmailAction>, WorkerErr>),
}

type WorkerCall = (String, InboundEmailEvent, Vec<u8>);

#[derive(Clone)]
struct MockSyncWorker {
  mode: Rc<RefCell<MockWorkerMode>>,
  seen: Rc<RefCell<Vec<WorkerCall>>>,
}

impl MockSyncWorker {
  fn new(mode: MockWorkerMode) -> Self {
    Self {
      mode: Rc::new(RefCell::new(mode)),
      seen: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn set_mode(&self, mode: MockWorkerMode) {
    *self.mode.borrow_mut() = mode;
  }
}

impl InboundWorkerSpi for MockSyncWorker {
  async fn handle_inbound_email(
    &self,
    target: &str,
    event: &InboundEmailEvent,
    raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    self
      .seen
      .borrow_mut()
      .push((target.to_owned(), event.clone(), raw_eml.to_vec()));
    let mode = self.mode.borrow().clone();
    match mode {
      MockWorkerMode::Hang => poll_fn(|_cx| Poll::Pending).await,
      MockWorkerMode::Verdict(res) => res,
    }
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x88)),
    2525,
  )
}

struct WorkerHarness {
  tenant_id: TenantId,
  domain_id: u64,
  alice_id: u64,
  dkim_selector: String,
  dkim_txt: String,
  plane: MailPlane<MemKvStore, MemObjStore>,
}

async fn setup_worker_harness() -> WorkerHarness {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x66_u8; 32]));
  let tenant_id = TenantId::new(30).expect("tenant");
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

  let alice = plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"alice-pw",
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
      match_pattern: "hook",
      action: ACTION_WORKER,
      action_target: "on_mail",
      stop_on_match: true,
    })
    .await
    .expect("worker rule");

  WorkerHarness {
    tenant_id,
    domain_id: domain.domain_id,
    alice_id: alice.account_id,
    dkim_selector,
    dkim_txt,
    plane,
  }
}

#[test]
fn em1_05_worker_reject_550_zero_objstore_writes_and_timeout_451() {
  block_on(Box::pin(async {
    let h = setup_worker_harness().await;
    let worker = MockSyncWorker::new(MockWorkerMode::Verdict(Ok(Some(
      InboundEmailAction::Reject {
        reason: Box::from("spam denied by script"),
      },
    ))));
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), EvLog::default())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone())
      .with_worker_timeout_ms(10);

    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    let mut tx = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "spammer@bad.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    let raw = b"From: <spammer@bad.example>\r\nSubject: spam\r\n\r\nbuy now";
    server.append_chunk(&mut tx, raw).expect("chunk");
    let err = server
      .commit_tx_at(tx, 1_700_000_000_000)
      .await
      .expect_err("reject must fail");
    assert!(matches!(err, Error::WorkerRejected { .. }));
    let (code, msg) = server.map_deliver_err(&err);
    assert_eq!(code, 550);
    assert_eq!(msg, "5.7.1 spam denied by script");

    // Zero persistence in ObjStore on worker Reject.
    let objs = server
      .plane()
      .obj()
      .list_page(&ListPageReq::prefix("", 100))
      .await
      .expect("list");
    assert!(objs.item_li.is_empty());

    // Timeout returns 451 temporary error with zero ObjStore writes.
    worker.set_mode(MockWorkerMode::Hang);
    let mut tx_to = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "user@orig.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_to, raw).expect("chunk");
    let err_to = server
      .commit_tx_at(tx_to, 1_700_000_001_000)
      .await
      .expect_err("timeout must fail");
    assert!(matches!(err_to, Error::TempError(_)));
    let (code_to, _) = server.map_deliver_err(&err_to);
    assert_eq!(code_to, 451);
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
  }));
}

#[test]
fn em1_05_worker_forward_srs_arc_headers_and_loop_guard() {
  block_on(Box::pin(async {
    let h = setup_worker_harness().await;
    let worker = MockSyncWorker::new(MockWorkerMode::Verdict(Ok(Some(
      InboundEmailAction::Forward {
        to: Box::from("unverified@remote.example"),
        header_li: vec![HeaderItem::new("X-Worker-Tag", "sync-pass")],
      },
    ))));
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), EvLog::default())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone());

    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };
    let raw =
      b"From: <orig@sender.example>\r\nSubject: fwd\r\nMessage-ID: <wf1@sender.example>\r\n\r\nhi";

    // 1. Unverified destination fails closed with PermissionDenied.
    let mut tx_unverified = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_unverified, raw).expect("chunk");
    assert!(matches!(
      server.commit_tx_at(tx_unverified, 1_700_000_000_000).await,
      Err(Error::PermissionDenied)
    ));

    // 2. Verify destination & reject reserved loop header spoofing.
    server
      .plane()
      .allow_forward_dest(h.tenant_id, "verified@remote.example", false, 10)
      .await
      .expect("allow dest");
    worker.set_mode(MockWorkerMode::Verdict(Ok(Some(
      InboundEmailAction::Forward {
        to: Box::from("verified@remote.example"),
        header_li: vec![HeaderItem::new("X-AnyDB-Loop", "spoof")],
      },
    ))));
    let mut tx_bad_hdr = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_bad_hdr, raw).expect("chunk");
    assert!(matches!(
      server.commit_tx_at(tx_bad_hdr, 1_700_000_000_100).await,
      Err(Error::Config(_))
    ));

    // 3. Valid forward produces SRS sender, custom header, EM1_11 headers, and ARC seal.
    worker.set_mode(MockWorkerMode::Verdict(Ok(Some(
      InboundEmailAction::Forward {
        to: Box::from("verified@remote.example"),
        header_li: vec![HeaderItem::new("X-Worker-Tag", "sync-pass")],
      },
    ))));
    let mut tx_ok = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_ok, raw).expect("chunk");
    let outbox_id = server
      .commit_tx_at(tx_ok, 1_700_000_001_000)
      .await
      .expect("forward ok")
      .parse::<u64>()
      .expect("outbox id");
    let outbox = server
      .plane()
      .get_outbox(h.tenant_id, outbox_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(outbox.domain_id, h.domain_id);
    assert!(outbox.envelope_from.starts_with("SRS0="));
    assert_eq!(outbox.hop_depth, 1);

    let fwd_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, outbox_id)
      .await
      .expect("read fwd");
    let fwd_text = String::from_utf8_lossy(&fwd_raw);
    assert!(fwd_text.contains("X-Worker-Tag: sync-pass\r\n"));
    assert!(fwd_text.contains("Delivered-To: hook@example.com\r\n"));
    assert!(fwd_text.contains("X-AnyDB-Loop: v1; hop=1;"));
    let arc = verify_arc(&fwd_raw, |dom, sel| {
      if dom.eq_ignore_ascii_case("example.com") && sel.eq_ignore_ascii_case(&h.dkim_selector) {
        Ok(h.dkim_txt.clone())
      } else {
        Err(MailAuthErr::InvalidPublicKey)
      }
    })
    .expect("arc");
    assert_eq!(arc, ArcChainStatus::Pass);

    // 4. Loop back to worker -> `can_be_forwarded == false` AND `Forward` hits LoopDepthExceeded.
    let mut tx_loop = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.remote.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_loop, &fwd_raw).expect("chunk");
    let err_loop = server
      .commit_tx_at(tx_loop, 1_700_000_002_000)
      .await
      .expect_err("loop blocked");
    assert!(matches!(err_loop, Error::LoopDepthExceeded));
    let seen = worker.seen.borrow();
    let last_event = &seen.last().expect("seen").1;
    assert!(!last_event.can_be_forwarded);
  }));
}

#[test]
fn em1_05_worker_reply_threading_rfc3834_store_and_async_accept() {
  block_on(Box::pin(async {
    let h = setup_worker_harness().await;
    let ev_log = EvLog::default();
    let reply_body = b"From: <hook@example.com>\r\nTo: <orig@sender.example>\r\nSubject: Re: hello\r\n\r\nGot it\r\n".to_vec();
    let worker = MockSyncWorker::new(MockWorkerMode::Verdict(Ok(Some(
      InboundEmailAction::Reply { body: reply_body },
    ))));
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), ev_log.clone())
      .expect("server")
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone());

    let route = match server
      .route_recipient("hook@example.com", 100)
      .await
      .expect("r")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("{other:?}"),
    };

    // 1. Reply inserts missing `In-Reply-To`, `References`, `Auto-Submitted`, and `Precedence`.
    let orig = b"From: <orig@sender.example>\r\nSubject: hello\r\n\
      Message-ID: <msg-42@sender.example>\r\nReferences: <root-1@sender.example>\r\n\r\nhi";
    let mut tx_reply = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_reply, orig).expect("chunk");
    let reply_outbox_id = server
      .commit_tx_at(tx_reply, 1_700_000_000_000)
      .await
      .expect("reply ok")
      .parse::<u64>()
      .expect("outbox id");
    let reply_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, reply_outbox_id)
      .await
      .expect("reply raw");
    let reply_text = String::from_utf8_lossy(&reply_raw);
    assert!(reply_text.contains("In-Reply-To: <msg-42@sender.example>\r\n"));
    assert!(reply_text.contains("References: <root-1@sender.example> <msg-42@sender.example>\r\n"));
    assert!(reply_text.contains("Auto-Submitted: auto-replied\r\n"));
    assert!(reply_text.contains("Precedence: bulk\r\n"));

    // 2. RFC 3834 suppresses auto-reply when sender is automated or null reverse-path.
    let auto_orig =
      b"Auto-Submitted: auto-generated\r\nFrom: <bot@sender.example>\r\nSubject: x\r\n\r\nauto";
    let mut tx_suppressed = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "bot@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(&mut tx_suppressed, auto_orig)
      .expect("chunk");
    let suppressed_res = server
      .commit_tx_at(tx_suppressed, 1_700_000_001_000)
      .await
      .expect("inbound succeeds cleanly");
    assert_eq!(suppressed_res, "0");

    // 3. `Store` delivers into local account mailbox (`alice`).
    worker.set_mode(MockWorkerMode::Verdict(Ok(Some(
      InboundEmailAction::Store {
        mailbox: Some(Box::from("alice")),
      },
    ))));
    let mut tx_store = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server.append_chunk(&mut tx_store, orig).expect("chunk");
    let stored_id = server
      .commit_tx_at(tx_store, 1_700_000_002_000)
      .await
      .expect("store ok")
      .parse::<u64>()
      .expect("msg id");
    let stored = server
      .plane()
      .get_message(h.tenant_id, h.alice_id, stored_id)
      .await
      .expect("get msg")
      .expect("stored message exists");
    assert_eq!(stored.domain_id, h.domain_id);

    // 4. `Accept` / `None` preserves legacy async `worker_object_key` + `"receive"` event.
    worker.set_mode(MockWorkerMode::Verdict(Ok(Some(
      InboundEmailAction::Accept,
    ))));
    let mut tx_accept = server.begin_inbound_tx(InboundTxReq {
      peer: peer_v6(),
      helo: "mx.orig.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("hook@example.com".to_owned(), route)],
      tls_used: true,
    });
    server.append_chunk(&mut tx_accept, orig).expect("chunk");
    let worker_msg_id = server
      .commit_tx_at(tx_accept, 1_700_000_003_000)
      .await
      .expect("accept ok")
      .parse::<u64>()
      .expect("worker msg id");
    let wk = ObjKey::parse(&worker_object_key(h.tenant_id.get(), worker_msg_id)).expect("wk");
    assert!(server.plane().obj().get(&wk).await.is_ok());
    assert!(ev_log.0.borrow().iter().any(|(path, kind, occ, ..)| {
      path == "mail/example.com/hook/on_mail" && kind == "receive" && *occ == worker_msg_id
    }));
  }));
}
