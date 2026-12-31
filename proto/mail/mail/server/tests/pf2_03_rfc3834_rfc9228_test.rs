//! PF2_03 end-to-end tests for RFC 3834 auto-reply suppression and RFC 9228
//! `Delivered-To` / internal hop-limit / dedup-window forwarding loop guards.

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
  DEFAULT_LOOP_DEDUP_TTL_MS, DEFAULT_MAX_INTERNAL_FORWARD_HOPS, Error, InboundEmailAction,
  InboundEmailEvent, InboundTxReq, InboundWorkerSpi, LOOP_DEDUP_MAX_FORWARDS_IN_WINDOW,
  LocalAuthVerifier, MailRouteCtx, MailServer, MailServerConfig, NoopMailUsageSink, RouteOutcome,
  WorkerErr, parse_delivered_to_set, should_suppress_auto_reply,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_smtp::SmtpDeliverSpi as _;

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
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x203)),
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
  let tenant_id = TenantId::new(203).ok_or("non-zero tenant id")?;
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

async fn add_worker_rule(h: &Harness, priority: u32, pattern: &str, target: &str) -> TestResult {
  h.plane
    .create_route_rule(&RouteRuleReq {
      tenant_id: h.tenant_id,
      domain_id: h.domain_id,
      priority,
      match_kind: ROUTE_EXACT,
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
fn pf2_03_rfc3834_auto_reply_suppression_helper_matrix() {
  for null_sender in ["", "<>", " <> "] {
    let raw = msg_with_hdr("Subject: null");
    assert!(
      should_suppress_auto_reply(null_sender, &raw),
      "null sender {null_sender:?}"
    );
  }

  let suppress_hdrs = [
    ("auto-generated", "Auto-Submitted: auto-generated"),
    ("auto-replied", "Auto-Submitted: auto-replied"),
    ("auto-notified", "Auto-Submitted: auto-notified"),
    ("auto-gen upper", "Auto-Submitted: AUTO-GENERATED"),
    (
      "auto-gen param",
      "Auto-Submitted: auto-generated; owner-email=\"ops@sender.example\"",
    ),
    (
      "auto-notified param",
      "Auto-Submitted: auto-notified; source=monitor",
    ),
    (
      "auto-gen folded",
      "Auto-Submitted:\r\n auto-generated; owner-email=\"ops@sender.example\"",
    ),
    (
      "auto-replied folded param",
      "Auto-Submitted: auto-replied\r\n\t; reason=oof",
    ),
    ("precedence bulk", "Precedence: bulk"),
    ("precedence list", "Precedence: List"),
    ("precedence junk folded", "Precedence:\r\n\tjunk "),
    ("list-id", "List-Id: <team.sender.example>"),
    (
      "list-id folded",
      "List-Id:\r\n \"Announcements\" <news.sender.example>",
    ),
    ("return-path null", "Return-Path: <>"),
    ("return-path folded", "Return-Path:\r\n\t< >"),
    ("x-auto-resp all", "X-Auto-Response-Suppress: DR; All"),
  ];
  for (label, hdr) in suppress_hdrs {
    let raw = msg_with_hdr(hdr);
    assert!(
      should_suppress_auto_reply(SENDER, &raw),
      "suppress: {label}"
    );
  }

  let allow_hdrs = [
    ("auto-submitted no", "Auto-Submitted: no"),
    ("auto-submitted no param", "Auto-Submitted: no; mode=human"),
    ("auto-submitted no folded", "Auto-Submitted:\r\n no"),
    ("auto-submitted empty", "Auto-Submitted: "),
    ("precedence first-class", "Precedence: first-class"),
    ("list-id empty", "List-Id: "),
    (
      "return-path non-empty",
      "Return-Path: <user@sender.example>",
    ),
    ("x-auto-resp partial", "X-Auto-Response-Suppress: DR, RN"),
  ];
  for (label, hdr) in allow_hdrs {
    let raw = msg_with_hdr(hdr);
    assert!(!should_suppress_auto_reply(SENDER, &raw), "allow: {label}");
  }
}

#[test]
fn pf2_03_rfc3834_worker_reply_end_to_end_suppression_and_header_forcing() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    add_worker_rule(&h, 1, "hook", "on_hook").await?;

    let reply_body = b"From: <hook@example.com>\r\n\
      To: <orig@sender.example>\r\n\
      Subject: Re: status\r\n\
      Auto-Submitted: no\r\n\
      Precedence: first-class\r\n\r\n\
      acknowledged\r\n"
      .to_vec();
    let worker = CaptureWorker::new(InboundEmailAction::Reply { body: reply_body });
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_worker_handler(worker);
    let route = accept_route(&server, "hook@example.com", BASE_MS).await?;
    let rcpt = ("hook@example.com", route.clone());

    for (idx, sender) in ["", "<>"].into_iter().enumerate() {
      let raw = msg_with_hdr("Subject: null-sender");
      let res = send_at(&server, sender, rcpt.clone(), &raw, BASE_MS + idx as u64).await?;
      assert_eq!(res, "0", "null sender {sender:?} must suppress reply");
    }

    let hdr_cases = [
      (
        "auto-gen param",
        "Auto-Submitted: auto-generated; owner=\"bot@sender.example\"",
      ),
      ("auto-replied", "Auto-Submitted: auto-replied"),
      (
        "auto-notified param",
        "Auto-Submitted: auto-notified; src=alert",
      ),
      (
        "auto-gen folded",
        "Auto-Submitted:\r\n auto-generated\r\n\t; ref=123",
      ),
      ("precedence bulk", "Precedence: bulk"),
      ("precedence list", "Precedence: list"),
      ("precedence junk", "Precedence: junk"),
      ("list-id", "List-Id: <announce.sender.example>"),
      ("return-path null", "Return-Path: <>"),
      ("return-path folded", "Return-Path:\r\n <>"),
      ("x-auto-resp all", "X-Auto-Response-Suppress: OOF, All"),
    ];
    for (idx, (label, hdr)) in hdr_cases.into_iter().enumerate() {
      let raw = msg_with_hdr(hdr);
      let ts = BASE_MS + 10 + idx as u64;
      let res = send_at(&server, SENDER, rcpt.clone(), &raw, ts).await?;
      assert_eq!(res, "0", "{label}: suppressed message must not reply");
    }
    assert_eq!(counts(&server, h.tenant_id).await?, (0, 0));

    // Control message with `Auto-Submitted: no` and non-bulk headers still emits a reply
    // with `Auto-Submitted: auto-replied` and `Precedence: bulk` forced by the server.
    let human_msg = b"Auto-Submitted: no; mode=interactive\r\n\
      Precedence: first-class\r\n\
      Return-Path: <orig@sender.example>\r\n\
      From: <orig@sender.example>\r\n\
      Message-ID: <human-1@sender.example>\r\n\
      Subject: question\r\n\r\n\
      hello";
    let outbox_id = send_at(&server, SENDER, rcpt, human_msg, BASE_MS + 100)
      .await?
      .parse::<u64>()?;
    assert_eq!(counts(&server, h.tenant_id).await?.1, 1);

    let reply_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, outbox_id)
      .await?;
    let reply_text = String::from_utf8_lossy(&reply_raw);
    assert!(reply_text.contains("Auto-Submitted: auto-replied\r\n"));
    assert!(reply_text.contains("Precedence: bulk\r\n"));
    let lower = reply_text.to_ascii_lowercase();
    assert!(!lower.contains("auto-submitted: no"));
    assert!(!lower.contains("precedence: first-class"));
    Ok(())
  }))
}

#[test]
fn pf2_03_rfc9228_delivered_to_case_folding_and_exact_plus_tag() -> TestResult {
  let parsed = parse_delivered_to_set(
    b"Delivered-To: \"Loop\" <FWD@EXAMPLE.COM.>\r\n\
      Delivered-To:\r\n\tOther@Relay.Example\r\n\
      Delivered-To: TEAM+Billing@EXAMPLE.COM\r\n\
      From: <orig@sender.example>\r\n\r\nhi",
  );
  assert!(parsed.contains("fwd@example.com"));
  assert!(parsed.contains("other@relay.example"));
  assert!(parsed.contains("team@example.com"));
  assert_eq!(parsed.len(), 3);

  block_on(Box::pin(async {
    let h = setup_harness().await?;
    add_forward_rule(&h, 1, ROUTE_EXACT, "fwd", "ext@remote.example").await?;
    add_forward_rule(&h, 2, ROUTE_PLUS_PREFIX, "team", "teamext@remote.example").await?;
    add_worker_rule(&h, 3, "hook", "on_hook").await?;

    let worker = CaptureWorker::new(InboundEmailAction::Forward {
      to: Box::from("ext@remote.example"),
      header_li: Vec::new(),
    });
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone());

    let fwd_r = (
      "fwd@example.com",
      accept_route(&server, "fwd@example.com", BASE_MS).await?,
    );
    let team_r = (
      "team+billing@example.com",
      accept_route(&server, "team+billing@example.com", BASE_MS).await?,
    );
    let hook_r = (
      "hook@example.com",
      accept_route(&server, "hook@example.com", BASE_MS).await?,
    );

    let unrelated = msg_with_hdr("Delivered-To: other@elsewhere.example\r\nMessage-ID: <dt-ok@x>");
    let _ = send_at(&server, SENDER, fwd_r.clone(), &unrelated, BASE_MS + 1).await?;

    let team_msg = msg_with_hdr("Message-ID: <dt-team@x>");
    let team_id = send_at(&server, SENDER, team_r.clone(), &team_msg, BASE_MS + 2)
      .await?
      .parse::<u64>()?;
    let team_fwd = server.plane().read_outbox_raw(h.tenant_id, team_id).await?;
    assert!(
      String::from_utf8_lossy(&team_fwd).contains("Delivered-To: team+billing@example.com\r\n")
    );

    let before = counts(&server, h.tenant_id).await?;
    let blocked = [
      (
        "uppercase rcpt",
        fwd_r.clone(),
        "Delivered-To: FWD@EXAMPLE.COM",
      ),
      (
        "display name and root dot",
        fwd_r.clone(),
        "Delivered-To: \"Loop\" <fwd@example.com.>",
      ),
      (
        "folded header",
        fwd_r.clone(),
        "Delivered-To:\r\n\tFwd@Example.COM",
      ),
      (
        "multi-header chain",
        fwd_r.clone(),
        "Delivered-To: a@one.example\r\nDelivered-To: b@two.example\r\nDelivered-To: fwd@example.com",
      ),
      (
        "target uppercase",
        fwd_r,
        "Delivered-To: EXT@REMOTE.EXAMPLE",
      ),
      (
        "exact plus-tag uppercase",
        team_r,
        "Delivered-To: TEAM+BILLING@EXAMPLE.COM",
      ),
    ];
    for (idx, (label, rcpt, hdr)) in blocked.into_iter().enumerate() {
      let raw = msg_with_hdr(hdr);
      let res = send_at(&server, SENDER, rcpt, &raw, BASE_MS + 10 + idx as u64).await;
      assert_loop_550(&server, res, label)?;
    }

    let worker_raw = msg_with_hdr("Delivered-To:\r\n HOOK@EXAMPLE.COM");
    let worker_res = send_at(&server, SENDER, hook_r, &worker_raw, BASE_MS + 30).await;
    assert_eq!(worker.last_can_forward(), Some(false));
    assert_loop_550(&server, worker_res, "worker delivered-to match")?;
    assert_eq!(counts(&server, h.tenant_id).await?, before);
    Ok(())
  }))
}

#[test]
fn pf2_03_max_internal_forward_hops_default_clamped_and_reloaded() -> TestResult {
  block_on(Box::pin(async {
    assert_eq!(DEFAULT_MAX_INTERNAL_FORWARD_HOPS, 3);
    let h = setup_harness().await?;
    for idx in 1..=4_u32 {
      let pat = format!("h{idx}");
      let dst = format!("ext{idx}@remote.example");
      add_forward_rule(&h, idx, ROUTE_EXACT, &pat, &dst).await?;
    }

    // Configure 0 hops; LoopGuard clamps minimum internal hops to 1.
    let cfg_zero = MailServerConfig {
      max_internal_forward_hops: 0,
      ..MailServerConfig::default()
    };
    let mut server =
      MailServer::try_with_parts(h.plane, cfg_zero, NoopEmitter)?.with_bucket_resource_id(1);
    let r1 = (
      "h1@example.com",
      accept_route(&server, "h1@example.com", BASE_MS).await?,
    );
    let r2 = (
      "h2@example.com",
      accept_route(&server, "h2@example.com", BASE_MS).await?,
    );
    let r3 = (
      "h3@example.com",
      accept_route(&server, "h3@example.com", BASE_MS).await?,
    );
    let r4 = (
      "h4@example.com",
      accept_route(&server, "h4@example.com", BASE_MS).await?,
    );

    let seed = msg_with_hdr("Message-ID: <hops-1@sender.example>");
    let h1_id = send_at(&server, SENDER, r1, &seed, BASE_MS + 1)
      .await?
      .parse::<u64>()?;
    let h1_raw = server.plane().read_outbox_raw(h.tenant_id, h1_id).await?;
    assert!(String::from_utf8_lossy(&h1_raw).contains("X-AnyDB-Loop: v1; hop=1;"));

    let after_h1 = counts(&server, h.tenant_id).await?;
    let blocked_h2 = send_at(&server, SENDER, r2.clone(), &h1_raw, BASE_MS + 2).await;
    assert_loop_550(&server, blocked_h2, "clamped max_internal_forward_hops=1")?;
    assert_eq!(counts(&server, h.tenant_id).await?, after_h1);

    // Reload to default cap (3): hops 1 -> 2 -> 3 succeed, hop 4 fails.
    server.reload_config(MailServerConfig::default())?;
    let h2_id = send_at(&server, SENDER, r2, &h1_raw, BASE_MS + 3)
      .await?
      .parse::<u64>()?;
    let h2_raw = server.plane().read_outbox_raw(h.tenant_id, h2_id).await?;
    assert!(String::from_utf8_lossy(&h2_raw).contains("X-AnyDB-Loop: v1; hop=2;"));

    let h3_id = send_at(&server, SENDER, r3, &h2_raw, BASE_MS + 4)
      .await?
      .parse::<u64>()?;
    let h3_raw = server.plane().read_outbox_raw(h.tenant_id, h3_id).await?;
    assert!(String::from_utf8_lossy(&h3_raw).contains("X-AnyDB-Loop: v1; hop=3;"));

    let after_h3 = counts(&server, h.tenant_id).await?;
    let blocked_h4 = send_at(&server, SENDER, r4.clone(), &h3_raw, BASE_MS + 5).await;
    assert_loop_550(&server, blocked_h4, "default max_internal_forward_hops=3")?;
    assert_eq!(counts(&server, h.tenant_id).await?, after_h3);

    // Lowering cap via reload to 2 blocks hop 2 -> next hop immediately even for a fresh recipient.
    let cfg_two = MailServerConfig {
      max_internal_forward_hops: 2,
      ..MailServerConfig::default()
    };
    server.reload_config(cfg_two)?;
    let blocked_reload = send_at(&server, SENDER, r4, &h2_raw, BASE_MS + 6).await;
    assert_loop_550(&server, blocked_reload, "reloaded cap=2")?;
    assert_eq!(counts(&server, h.tenant_id).await?, after_h3);
    Ok(())
  }))
}

#[test]
fn pf2_03_loop_dedup_ttl_window_boundary_and_body_fingerprint() -> TestResult {
  block_on(Box::pin(async {
    assert_eq!(DEFAULT_LOOP_DEDUP_TTL_MS, 600_000);
    assert_eq!(LOOP_DEDUP_MAX_FORWARDS_IN_WINDOW, 2);

    let h = setup_harness().await?;
    add_forward_rule(&h, 1, ROUTE_EXACT, "fwd1", "ext1@remote.example").await?;
    add_forward_rule(&h, 2, ROUTE_EXACT, "fwd2", "ext1@remote.example").await?;

    let ttl_ms = 5_000_u64;
    let cfg = MailServerConfig {
      loop_dedup_ttl_ms: ttl_ms,
      ..MailServerConfig::default()
    };
    let server = MailServer::try_with_parts(h.plane, cfg, NoopEmitter)?.with_bucket_resource_id(1);
    let r1 = (
      "fwd1@example.com",
      accept_route(&server, "fwd1@example.com", BASE_MS).await?,
    );
    let r2 = (
      "fwd2@example.com",
      accept_route(&server, "fwd2@example.com", BASE_MS).await?,
    );

    let msg_a = msg_with_hdr("Message-ID: <ttl-a@sender.example>");
    let msg_b = msg_with_hdr("Message-ID: <ttl-b@sender.example>");
    let t0 = BASE_MS + 1_000;

    let _ = send_at(&server, SENDER, r1.clone(), &msg_a, t0).await?;
    let _ = send_at(&server, SENDER, r1.clone(), &msg_a, t0 + 1_000).await?;
    let at_edge = send_at(&server, SENDER, r1.clone(), &msg_a, t0 + ttl_ms).await;
    assert_loop_550(&server, at_edge, "exact ttl boundary blocked")?;

    // Distinct Message-ID and distinct recipient use independent dedup keys.
    let _ = send_at(&server, SENDER, r1.clone(), &msg_b, t0 + 2_000).await?;
    let _ = send_at(&server, SENDER, r2, &msg_a, t0 + 2_000).await?;

    // One millisecond past TTL resets the window.
    let _ = send_at(&server, SENDER, r1.clone(), &msg_a, t0 + ttl_ms + 1).await?;
    let _ = send_at(&server, SENDER, r1.clone(), &msg_a, t0 + ttl_ms + 500).await?;
    let third_new = send_at(&server, SENDER, r1.clone(), &msg_a, t0 + ttl_ms + 1_000).await;
    assert_loop_550(&server, third_new, "third attempt in reset window")?;

    // Messages without Message-ID fall back to body BLAKE3 fingerprint.
    let body_1 = b"From: <orig@sender.example>\r\nSubject: no-mid\r\n\r\nsame-body";
    let body_2 = b"From: <orig@sender.example>\r\nSubject: no-mid\r\n\r\nother-body";
    let tb = BASE_MS + 20_000;
    let _ = send_at(&server, SENDER, r1.clone(), body_1, tb).await?;
    let _ = send_at(&server, SENDER, r1.clone(), body_1, tb + 500).await?;
    let body_blk = send_at(&server, SENDER, r1.clone(), body_1, tb + 1_000).await;
    assert_loop_550(&server, body_blk, "body fingerprint dedup blocked")?;
    let _ = send_at(&server, SENDER, r1.clone(), body_2, tb + 1_500).await?;
    let _ = send_at(&server, SENDER, r1, body_1, tb + ttl_ms + 1).await?;
    Ok(())
  }))
}
