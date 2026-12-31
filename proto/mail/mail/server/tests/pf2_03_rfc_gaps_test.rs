//! Regression tests for PF2_03 RFC gaps:
//! 1. RFC 3834 `List-Unsubscribe` auto-reply suppression (case-insensitive & folded);
//! 2. RFC 9228 `Delivered-To` `+tag` sub-address stripping for cross-tag loop matching.

use core::{
  error::Error as StdError,
  future::Future,
  hint::spin_loop,
  net::{IpAddr, Ipv6Addr, SocketAddr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, rc::Rc};

use anydb_mail_core::{
  ACTION_FORWARD, ACTION_WORKER, DkimKeyring, MailPlane, ROUTE_EXACT, ROUTE_PLUS_PREFIX,
  RouteRuleReq,
};
use anydb_mail_server::{
  Error, InboundEmailAction, InboundEmailEvent, InboundTxReq, InboundWorkerSpi, LocalAuthVerifier,
  MailRouteCtx, MailServer, MailServerConfig, NoopMailUsageSink, RouteOutcome, WorkerErr,
  parse_delivered_to_set, should_suppress_auto_reply,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_smtp::SmtpDeliverSpi as _;
use smtp_codec::should_suppress_auto_reply as codec_should_suppress_auto_reply;

type TestResult = StdResult<(), Box<dyn StdError>>;
type TestServer<W> =
  MailServer<MemKvStore, MemObjStore, NoopEmitter, LocalAuthVerifier, NoopMailUsageSink, W>;

const BASE_MS: u64 = 1_700_000_000_000;
const SENDER: &str = "orig@sender.example";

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
struct CaptureWorker {
  action: Rc<RefCell<InboundEmailAction>>,
  last_can_forward: Rc<RefCell<Option<bool>>>,
}

impl CaptureWorker {
  fn new(action: InboundEmailAction) -> Self {
    Self {
      action: Rc::new(RefCell::new(action)),
      last_can_forward: Rc::new(RefCell::new(None)),
    }
  }

  fn last_can_forward(&self) -> Option<bool> {
    *self.last_can_forward.borrow()
  }
}

impl InboundWorkerSpi for CaptureWorker {
  async fn handle_inbound_email(
    &self,
    _target: &str,
    event: &InboundEmailEvent,
    _raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    *self.last_can_forward.borrow_mut() = Some(event.can_be_forwarded);
    Ok(Some(self.action.borrow().clone()))
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x204)),
    2525,
  )
}

fn msg_with_hdr(hdr: &str) -> Vec<u8> {
  format!("{hdr}\r\nFrom: <{SENDER}>\r\n\r\nhi").into_bytes()
}

struct Harness {
  tenant_id: TenantId,
  domain_id: u64,
  plane: MailPlane<MemKvStore, MemObjStore>,
}

async fn setup_harness() -> StdResult<Harness, Box<dyn StdError>> {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]));
  let tenant_id = TenantId::new(204).ok_or("non-zero tenant id")?;
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await?;
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await?;
  plane.verify_domain(tenant_id, domain.domain_id, 2).await?;
  let warmup = plane
    .dkim_begin_rotation(tenant_id, domain.domain_id, 3)
    .await?;
  plane
    .dkim_promote(tenant_id, domain.domain_id, warmup.slot, 4)
    .await?;
  Ok(Harness {
    tenant_id,
    domain_id: domain.domain_id,
    plane,
  })
}

async fn add_forward_rule(
  h: &Harness,
  priority: u32,
  match_kind: u8,
  pattern: &str,
  target: &str,
) -> TestResult {
  h.plane
    .allow_forward_dest(h.tenant_id, target, false, 10 + u64::from(priority))
    .await?;
  h.plane
    .create_route_rule(&RouteRuleReq {
      tenant_id: h.tenant_id,
      domain_id: h.domain_id,
      priority,
      match_kind,
      match_pattern: pattern,
      action: ACTION_FORWARD,
      action_target: target,
      stop_on_match: true,
    })
    .await?;
  Ok(())
}

async fn add_worker_rule(
  h: &Harness,
  priority: u32,
  match_kind: u8,
  pattern: &str,
  target: &str,
) -> TestResult {
  h.plane
    .create_route_rule(&RouteRuleReq {
      tenant_id: h.tenant_id,
      domain_id: h.domain_id,
      priority,
      match_kind,
      match_pattern: pattern,
      action: ACTION_WORKER,
      action_target: target,
      stop_on_match: true,
    })
    .await?;
  Ok(())
}

async fn accept_route<W: InboundWorkerSpi>(
  server: &TestServer<W>,
  recipient: &str,
  now_ms: u64,
) -> StdResult<MailRouteCtx, Box<dyn StdError>> {
  match server.route_recipient(recipient, now_ms).await? {
    RouteOutcome::Accept(ctx) => Ok(ctx),
    other => Err(format!("unexpected route outcome for {recipient}: {other:?}").into()),
  }
}

async fn send_at<W: InboundWorkerSpi>(
  server: &TestServer<W>,
  sender: &str,
  rcpt: (&str, MailRouteCtx),
  raw: &[u8],
  now_ms: u64,
) -> StdResult<String, Error> {
  let mut tx = server.begin_inbound_tx(InboundTxReq {
    peer: peer_v6(),
    helo: "mx.sender.example",
    sender,
    rcpt_li: vec![(rcpt.0.to_owned(), rcpt.1)],
    tls_used: true,
  });
  server.append_chunk(&mut tx, raw)?;
  server.commit_tx_at(tx, now_ms).await
}

async fn counts<W: InboundWorkerSpi>(
  server: &TestServer<W>,
  tenant_id: TenantId,
) -> StdResult<(usize, usize), Box<dyn StdError>> {
  let obj = server
    .plane()
    .obj()
    .list_page(&ListPageReq::prefix("", 100))
    .await?
    .item_li
    .len();
  let outbox = server.plane().list_outbox(tenant_id).await?.len();
  Ok((obj, outbox))
}

fn assert_loop_550<W: InboundWorkerSpi>(
  server: &TestServer<W>,
  res: StdResult<String, Error>,
  label: &str,
) -> TestResult {
  let Err(err) = res else {
    return Err(format!("{label}: expected Error::LoopDepthExceeded, got {res:?}").into());
  };
  if !matches!(err, Error::LoopDepthExceeded) {
    return Err(format!("{label}: expected Error::LoopDepthExceeded, got {err:?}").into());
  }
  let (code, smtp_msg) = server.map_deliver_err(&err);
  assert_eq!(code, 550, "{label}: expected SMTP 550");
  assert!(smtp_msg.starts_with("5.4.6 "), "{label}: got {smtp_msg}");
  Ok(())
}

#[test]
fn pf2_03_gap1_list_unsubscribe_suppresses_auto_reply() -> TestResult {
  let suppress_cases = [
    ("mailto", "List-Unsubscribe: <mailto:unsub@sender.example>"),
    ("lowercase", "list-unsubscribe: <https://sender.example/u>"),
    ("uppercase", "LIST-UNSUBSCRIBE: <https://sender.example/u>"),
    (
      "folded single",
      "List-Unsubscribe:\r\n\t<mailto:unsub@sender.example>",
    ),
    (
      "folded multi",
      "lIsT-uNsUbScRiBe:\r\n <https://sender.example/u>,\r\n\t<mailto:unsub@sender.example>",
    ),
  ];
  for (label, hdr) in suppress_cases {
    let raw = msg_with_hdr(hdr);
    assert!(
      should_suppress_auto_reply(SENDER, &raw),
      "suppress raw: {label}"
    );
  }
  assert!(codec_should_suppress_auto_reply(
    SENDER,
    &[("List-Unsubscribe", "<mailto:unsub@sender.example>")],
  ));

  let allow_cases = [
    ("empty", "List-Unsubscribe: "),
    ("folded ws", "List-Unsubscribe:\r\n   \t "),
  ];
  for (label, hdr) in allow_cases {
    let raw = msg_with_hdr(hdr);
    assert!(
      !should_suppress_auto_reply(SENDER, &raw),
      "allow raw: {label}"
    );
  }
  assert!(!codec_should_suppress_auto_reply(
    SENDER,
    &[("list-unsubscribe", " \t ")],
  ));

  block_on(Box::pin(async {
    let h = setup_harness().await?;
    add_worker_rule(&h, 1, ROUTE_EXACT, "hook", "on_hook").await?;

    let reply_body = b"From: <hook@example.com>\r\n\
      To: <orig@sender.example>\r\n\
      Subject: Re: news\r\n\r\n\
      auto\r\n"
      .to_vec();
    let worker = CaptureWorker::new(InboundEmailAction::Reply { body: reply_body });
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_worker_handler(worker);
    let rcpt = (
      "hook@example.com",
      accept_route(&server, "hook@example.com", BASE_MS).await?,
    );

    for (idx, (label, hdr)) in suppress_cases.into_iter().enumerate() {
      let raw = msg_with_hdr(hdr);
      let res = send_at(&server, SENDER, rcpt.clone(), &raw, BASE_MS + idx as u64).await?;
      assert_eq!(res, "0", "{label}: List-Unsubscribe must suppress reply");
    }
    assert_eq!(counts(&server, h.tenant_id).await?, (0, 0));

    let control = msg_with_hdr("List-Unsubscribe: \r\nMessage-ID: <unsub-empty@sender.example>");
    let outbox_id = send_at(&server, SENDER, rcpt, &control, BASE_MS + 50)
      .await?
      .parse::<u64>()?;
    let reply_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, outbox_id)
      .await?;
    let reply_text = String::from_utf8_lossy(&reply_raw);
    assert!(reply_text.contains("Auto-Submitted: auto-replied\r\n"));
    assert!(reply_text.contains("Precedence: bulk\r\n"));
    Ok(())
  }))
}

#[test]
fn pf2_03_gap2_delivered_to_strips_plus_tag_for_cross_tag_blocking() -> TestResult {
  let parsed = parse_delivered_to_set(
    b"Delivered-To: TEAM+Billing@EXAMPLE.COM\r\n\
      Delivered-To: \"Team\" <team+a+b@example.com.>\r\n\
      Delivered-To:\r\n\tteam+@example.com\r\n\
      Delivered-To: +leading@example.com\r\n\
      Delivered-To: \"quoted+tag\"@example.com\r\n\
      From: <orig@sender.example>\r\n\r\nhi",
  );
  assert!(parsed.contains("team@example.com"));
  assert!(parsed.contains("+leading@example.com"));
  assert!(parsed.contains("\"quoted+tag\"@example.com"));
  assert!(!parsed.contains("team+billing@example.com"));
  assert_eq!(parsed.len(), 3);

  block_on(Box::pin(async {
    let h = setup_harness().await?;
    add_forward_rule(&h, 1, ROUTE_PLUS_PREFIX, "team", "teamext@remote.example").await?;
    add_forward_rule(&h, 2, ROUTE_EXACT, "team2", "team2ext@remote.example").await?;
    add_worker_rule(&h, 3, ROUTE_PLUS_PREFIX, "whook", "on_whook").await?;

    let worker = CaptureWorker::new(InboundEmailAction::Forward {
      to: Box::from("ext@remote.example"),
      header_li: Vec::new(),
    });
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone());

    let team_base = (
      "team@example.com",
      accept_route(&server, "team@example.com", BASE_MS).await?,
    );
    let team_billing = (
      "team+billing@example.com",
      accept_route(&server, "team+billing@example.com", BASE_MS).await?,
    );
    let team2 = (
      "team2@example.com",
      accept_route(&server, "team2@example.com", BASE_MS).await?,
    );
    let whook_sub = (
      "whook+sub@example.com",
      accept_route(&server, "whook+sub@example.com", BASE_MS).await?,
    );

    // Distinct base local part (`team2`) is not blocked by `Delivered-To: team@example.com`.
    let allowed = msg_with_hdr("Delivered-To: team@example.com\r\nMessage-ID: <cross-ok@x>");
    let _ = send_at(&server, SENDER, team2, &allowed, BASE_MS + 1).await?;

    let before = counts(&server, h.tenant_id).await?;
    let blocked = [
      (
        "base blocks plus-tag",
        team_billing.clone(),
        "Delivered-To: team@example.com",
      ),
      (
        "plus-tag blocks other plus-tag",
        team_billing.clone(),
        "Delivered-To: TEAM+sales@EXAMPLE.COM",
      ),
      (
        "plus-tag blocks base",
        team_base,
        "Delivered-To: team+sales@example.com",
      ),
      (
        "display name folded plus-tag",
        team_billing.clone(),
        "Delivered-To:\r\n\t\"Team\" <TEAM+ops@EXAMPLE.COM.>",
      ),
      (
        "target cross-tag match",
        team_billing,
        "Delivered-To: teamext+alt@remote.example",
      ),
    ];
    for (idx, (label, rcpt, hdr)) in blocked.into_iter().enumerate() {
      let raw = msg_with_hdr(hdr);
      let res = send_at(&server, SENDER, rcpt, &raw, BASE_MS + 10 + idx as u64).await;
      assert_loop_550(&server, res, label)?;
    }

    let worker_raw = msg_with_hdr("Delivered-To: whook@example.com");
    let worker_res = send_at(&server, SENDER, whook_sub, &worker_raw, BASE_MS + 30).await;
    assert_eq!(worker.last_can_forward(), Some(false));
    assert_loop_550(&server, worker_res, "worker cross-tag delivered-to")?;
    assert_eq!(counts(&server, h.tenant_id).await?, before);
    Ok(())
  }))
}
