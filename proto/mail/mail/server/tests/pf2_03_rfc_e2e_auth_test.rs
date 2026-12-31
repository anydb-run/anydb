//! PF2_03 offline SMTP end-to-end tests covering:
//! 1. RFC 5322 folded headers (including RFC 2047 word and folded multipart boundary)
//!    surviving chunked SMTP ingest verbatim;
//! 2. RFC 9228 `Delivered-To` normalization on forward, worker-forward, and local mailbox
//!    delivery (local mailbox delivery preserves incoming folded/mixed-case/subaddress
//!    `Delivered-To` without blocking while prepending its own normalized header);
//! 3. RFC 7208 SPF, RFC 6376 DKIM (`l=` body limit, revoked key), RFC 7489 DMARC
//!    (relaxed SPF alignment, `sp=quarantine`), and RFC 8617 ARC (`pass` and `fail`)
//!    `Authentication-Results` emission and spoofed header stripping on inbound delivery.

use core::{
  cell::Cell,
  error::Error as StdError,
  future::Future,
  hint::spin_loop,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mail_core::{
  ACTION_FORWARD, ACTION_WORKER, CreateAccountReq, DkimKeyring, MailPlane, MessageRecord,
  ROUTE_PLUS_PREFIX, RouteRuleReq,
};
use anydb_mail_server::{
  AUTH_MASK_ARC_PASS, AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AUTH_MASK_SPF_PASS, AuthDnsErr,
  AuthDnsSpi, DnsAuthVerifier, Error, FLAG_DMARC_QUARANTINE, FOLDER_JUNK_QUARANTINE,
  InboundAuthSpi, InboundEmailAction, InboundEmailEvent, InboundTxReq, InboundWorkerSpi,
  MailRouteCtx, MailServer, MailServerConfig, NoopMailUsageSink, RouteOutcome, WorkerErr,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_smtp::SmtpDeliverSpi as _;
use mail_auth_core::{
  ArcChainStatus, ArcSealer, AuthResEntry, AuthResMethod, AuthResStatus, DkimCanon, DkimKey,
  DkimSigner, ed25519_from_seed,
};

type TestResult = StdResult<(), Box<dyn StdError>>;
type TestServer<V, W> = MailServer<MemKvStore, MemObjStore, NoopEmitter, V, NoopMailUsageSink, W>;

const BASE_MS: u64 = 1_700_000_000_000;
const AUTH_HOST: &str = "mx.pf2.example";
const SENDER: &str = "bounce@sender.example";
const PEER_V6_ADDR: Ipv6Addr = Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x205);
const PEER_V4_ADDR: Ipv4Addr = Ipv4Addr::new(198, 51, 100, 25);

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
struct ForwardWorker {
  target: Box<str>,
  last_can_forward: Rc<Cell<Option<bool>>>,
}

impl ForwardWorker {
  fn new(target: &str) -> Self {
    Self {
      target: Box::from(target),
      last_can_forward: Rc::new(Cell::new(None)),
    }
  }

  fn last_can_forward(&self) -> Option<bool> {
    self.last_can_forward.get()
  }
}

impl InboundWorkerSpi for ForwardWorker {
  async fn handle_inbound_email(
    &self,
    _target: &str,
    event: &InboundEmailEvent,
    _raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    self.last_can_forward.set(Some(event.can_be_forwarded));
    Ok(Some(InboundEmailAction::Forward {
      to: self.target.clone(),
      header_li: Vec::new(),
    }))
  }
}

#[derive(Clone, Default)]
struct DnsCounters {
  txt: Rc<Cell<usize>>,
  a: Rc<Cell<usize>>,
  aaaa: Rc<Cell<usize>>,
  mx: Rc<Cell<usize>>,
}

#[derive(Clone, Default)]
struct MockDns {
  txt: Vec<(String, String)>,
  a: Vec<(String, Ipv4Addr)>,
  aaaa: Vec<(String, Ipv6Addr)>,
  mx: Vec<(String, String)>,
  hits: DnsCounters,
}

fn lookup_match<T: Clone>(
  hits: &Cell<usize>,
  rows: &[(String, T)],
  name: &str,
) -> StdResult<Vec<T>, AuthDnsErr> {
  hits.set(hits.get() + 1);
  let q = name.trim_end_matches('.').to_ascii_lowercase();
  let out: Vec<T> = rows
    .iter()
    .filter(|(k, _)| k.eq_ignore_ascii_case(&q))
    .map(|(_, v)| v.clone())
    .collect();
  if out.is_empty() {
    Err(AuthDnsErr::NotFound)
  } else {
    Ok(out)
  }
}

impl AuthDnsSpi for MockDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    lookup_match(&self.hits.txt, &self.txt, name)
  }

  async fn lookup_a(&self, name: &str) -> StdResult<Vec<Ipv4Addr>, AuthDnsErr> {
    lookup_match(&self.hits.a, &self.a, name)
  }

  async fn lookup_aaaa(&self, name: &str) -> StdResult<Vec<Ipv6Addr>, AuthDnsErr> {
    lookup_match(&self.hits.aaaa, &self.aaaa, name)
  }

  async fn lookup_mx(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    lookup_match(&self.hits.mx, &self.mx, name)
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(PEER_V6_ADDR), 2525)
}

fn peer_v4() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(PEER_V4_ADDR), 2525)
}

struct Harness {
  tenant_id: TenantId,
  domain_id: u64,
  alice_id: u64,
  plane: MailPlane<MemKvStore, MemObjStore>,
}

async fn setup_harness() -> StdResult<Harness, Box<dyn StdError>> {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]));
  let tenant_id = TenantId::new(205).ok_or("non-zero tenant id")?;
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
  let alice = plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"alice-pass",
      principal_id: None,
      storage_quota_byte: 4 * 1024 * 1024,
      now_ms: 5,
    })
    .await?;
  Ok(Harness {
    tenant_id,
    domain_id: domain.domain_id,
    alice_id: alice.account_id,
    plane,
  })
}

fn server_cfg() -> MailServerConfig {
  MailServerConfig {
    hostname: AUTH_HOST.to_owned(),
    ..MailServerConfig::default()
  }
}

async fn accept_route<V: InboundAuthSpi, W: InboundWorkerSpi>(
  server: &TestServer<V, W>,
  recipient: &str,
  now_ms: u64,
) -> StdResult<MailRouteCtx, Box<dyn StdError>> {
  match server.route_recipient(recipient, now_ms).await? {
    RouteOutcome::Accept(ctx) => Ok(ctx),
    other => Err(format!("unexpected route outcome for {recipient}: {other:?}").into()),
  }
}

async fn deliver_chunked<V: InboundAuthSpi, W: InboundWorkerSpi>(
  server: &TestServer<V, W>,
  env: (SocketAddr, &str, &str),
  rcpt: (&str, MailRouteCtx),
  raw: &[u8],
  chunk_len: usize,
  now_ms: u64,
) -> StdResult<String, Error> {
  let mut tx = server.begin_inbound_tx(InboundTxReq {
    peer: env.0,
    helo: env.1,
    sender: env.2,
    rcpt_li: vec![(rcpt.0.to_owned(), rcpt.1)],
    tls_used: true,
  });
  for chunk in raw.chunks(chunk_len.max(1)) {
    server.append_chunk(&mut tx, chunk)?;
  }
  server.commit_tx_at(tx, now_ms).await
}

async fn send_mbox<V: InboundAuthSpi, W: InboundWorkerSpi>(
  server: &TestServer<V, W>,
  ids: (TenantId, u64),
  env: (SocketAddr, &str, &str),
  route: MailRouteCtx,
  raw: &[u8],
  now_ms: u64,
) -> StdResult<(u64, MessageRecord, String), Box<dyn StdError>> {
  let msg_id = deliver_chunked(server, env, ("alice@example.com", route), raw, 64, now_ms)
    .await?
    .parse::<u64>()?;
  let rec = server
    .plane()
    .get_message(ids.0, ids.1, msg_id)
    .await?
    .ok_or("missing stored message")?;
  let raw_str = String::from_utf8(
    server
      .plane()
      .read_message_raw(ids.0, ids.1, msg_id)
      .await?,
  )?;
  Ok((msg_id, rec, raw_str))
}

fn replace_top_headers(raw: &[u8], drop_names: &[&[u8]], prepend: &[u8]) -> Vec<u8> {
  let Some(sep_pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") else {
    return raw.to_vec();
  };
  let (hdr_block, rest) = raw.split_at(sep_pos);
  let mut out = Vec::with_capacity(prepend.len() + raw.len());
  out.extend_from_slice(prepend);
  let mut dropping = false;
  let mut start = 0usize;
  while start < hdr_block.len() {
    let rel_end = hdr_block[start..]
      .windows(2)
      .position(|w| w == b"\r\n")
      .map_or(hdr_block.len() - start, |off| off + 2);
    let line = &hdr_block[start..start + rel_end];
    start += rel_end;
    if !matches!(line.first().copied(), Some(b' ' | b'\t')) {
      let name = line
        .iter()
        .position(|&b| b == b':')
        .map_or(&[][..], |idx| &line[..idx]);
      dropping = drop_names.iter().any(|d| name.eq_ignore_ascii_case(d));
    }
    if !dropping {
      out.extend_from_slice(line);
    }
  }
  out.extend_from_slice(rest);
  out
}

fn assert_loop_550<V: InboundAuthSpi, W: InboundWorkerSpi>(
  server: &TestServer<V, W>,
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
fn pf2_03_rfc5322_folded_headers_survive_chunked_smtp_ingest() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    let server = MailServer::try_with_parts(h.plane, server_cfg(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_verifier(DnsAuthVerifier::new(MockDns::default()));
    let route = accept_route(&server, "alice@example.com", BASE_MS).await?;

    let raw = b"From: \"Alice\r\n Sender\" <alice@sender.example>\r\n\
To: \"Bob\"\r\n\t<alice@example.com>\r\n\
Subject: Folded\r\n\tline\r\n =?UTF-8?B?aGVsbG8=?=\r\n\
Message-ID:\r\n <fold-1@sender.example>\r\n\
In-Reply-To:\r\n <r1@sender.example>\r\n\
References: <r1@sender.example>\r\n\t<r2@sender.example>\r\n\
X-Custom-Fold: one\r\n two\r\n\tthree\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/mixed;\r\n\tboundary=\"pf2-fold-b\"\r\n\
\r\n\
--pf2-fold-b\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
\r\n\
hello body\r\n\
--pf2-fold-b\r\n\
Content-Type: text/plain; name=\"report.txt\"\r\n\
Content-Disposition: attachment; filename=\"report.txt\"\r\n\
\r\n\
ok-data\r\n\
--pf2-fold-b--\r\n";

    // Feed 7-byte chunks so CRLF+SP and CRLF+TAB fold boundaries split across chunks.
    let env = (peer_v6(), "mx.sender.example", SENDER);
    let msg_id = deliver_chunked(
      &server,
      env,
      ("alice@example.com", route),
      raw,
      7,
      BASE_MS + 1,
    )
    .await?
    .parse::<u64>()?;
    let record = server
      .plane()
      .get_message(h.tenant_id, h.alice_id, msg_id)
      .await?
      .ok_or("missing stored message")?;
    let stored = String::from_utf8(
      server
        .plane()
        .read_message_raw(h.tenant_id, h.alice_id, msg_id)
        .await?,
    )?;
    assert_eq!(record.subject, "Folded line hello");
    assert_eq!(record.rfc_message_id, "<fold-1@sender.example>");
    assert_eq!(record.attachment_cnt, 1);
    assert_eq!(
      server
        .plane()
        .read_attachment(h.tenant_id, h.alice_id, msg_id, 0)
        .await?,
      b"ok-data"
    );
    assert!(stored.starts_with(&format!(
      "Delivered-To: alice@example.com\r\nAuthentication-Results: {AUTH_HOST};"
    )));
    for expected in [
      "From: \"Alice\r\n Sender\" <alice@sender.example>\r\n",
      "To: \"Bob\"\r\n\t<alice@example.com>\r\n",
      "Subject: Folded\r\n\tline\r\n =?UTF-8?B?aGVsbG8=?=\r\n",
      "Message-ID:\r\n <fold-1@sender.example>\r\n",
      "In-Reply-To:\r\n <r1@sender.example>\r\n",
      "References: <r1@sender.example>\r\n\t<r2@sender.example>\r\n",
      "X-Custom-Fold: one\r\n two\r\n\tthree\r\n",
      "Content-Type: multipart/mixed;\r\n\tboundary=\"pf2-fold-b\"\r\n",
    ] {
      assert!(
        stored.contains(expected),
        "missing folded line: {expected:?}"
      );
    }
    Ok(())
  }))
}

#[test]
fn pf2_03_rfc9228_forward_normalizes_delivered_to_and_mailbox_preserves_incoming() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    for (idx, target) in ["teamext@remote.example", "whookext@remote.example"]
      .into_iter()
      .enumerate()
    {
      h.plane
        .allow_forward_dest(h.tenant_id, target, false, 10 + idx as u64)
        .await?;
    }
    for (priority, pat, action, target) in [
      (1, "team", ACTION_FORWARD, "teamext@remote.example"),
      (2, "whook", ACTION_WORKER, "on_whook"),
    ] {
      h.plane
        .create_route_rule(&RouteRuleReq {
          tenant_id: h.tenant_id,
          domain_id: h.domain_id,
          priority,
          match_kind: ROUTE_PLUS_PREFIX,
          match_pattern: pat,
          action,
          action_target: target,
          stop_on_match: true,
        })
        .await?;
    }

    let worker = ForwardWorker::new("whookext@remote.example");
    let ids = (h.tenant_id, h.alice_id);
    let server = MailServer::try_with_parts(h.plane, server_cfg(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_worker_handler(worker.clone());

    // Local mailbox delivery ignores incoming `Delivered-To` for loop blocking and preserves
    // folded/mixed-case/subaddress headers verbatim while prepending its own normalized header.
    let env = (peer_v6(), "mx.sender.example", SENDER);
    let alice_r = accept_route(&server, "alice@example.com", BASE_MS).await?;
    let mbox_raw = b"Delivered-To:\r\n\tAlice+Tag@EXAMPLE.COM\r\n\
From: <bounce@sender.example>\r\nSubject: local\r\n\r\nhi";
    let (_, _, mbox_stored) = send_mbox(&server, ids, env, alice_r, mbox_raw, BASE_MS + 1).await?;
    assert!(mbox_stored.starts_with(&format!(
      "Delivered-To: alice@example.com\r\nAuthentication-Results: {AUTH_HOST};"
    )));
    assert!(mbox_stored.contains("Delivered-To:\r\n\tAlice+Tag@EXAMPLE.COM\r\n"));

    // Forward hop with mixed-case `+tag` recipient emits lowercase normalized `Delivered-To`.
    let team_r = accept_route(&server, "Team+Tag@EXAMPLE.COM", BASE_MS).await?;
    let msg = b"From: <bounce@sender.example>\r\nMessage-ID: <dt-e2e@x>\r\n\r\nhi";
    let team_rcpt = ("Team+Tag@EXAMPLE.COM", team_r.clone());
    let team_id = deliver_chunked(&server, env, team_rcpt, msg, 64, BASE_MS + 2)
      .await?
      .parse::<u64>()?;
    let fwd_raw = server.plane().read_outbox_raw(h.tenant_id, team_id).await?;
    let fwd_text = String::from_utf8(fwd_raw.clone())?;
    assert!(fwd_text.contains("Delivered-To: team+tag@example.com\r\n"));
    assert!(fwd_text.contains("X-AnyDB-Loop: v1; hop=1;"));

    let team_loop = replace_top_headers(
      &fwd_raw,
      &[b"delivered-to", b"x-anydb-loop"],
      b"Delivered-To:\r\n\tTEAM+Other@EXAMPLE.COM\r\n",
    );
    let team_rcpt2 = ("Team+Tag@EXAMPLE.COM", team_r);
    let res = deliver_chunked(&server, env, team_rcpt2, &team_loop, 64, BASE_MS + 3).await;
    assert_loop_550(&server, res, "folded mixed-case cross-tag delivered-to")?;

    // Worker forward with mixed-case `+tag` recipient also emits normalized `Delivered-To`.
    let whook_r = accept_route(&server, "Whook+Sub@EXAMPLE.COM", BASE_MS).await?;
    let w_msg = b"From: <bounce@sender.example>\r\nMessage-ID: <dt-w@x>\r\n\r\nhi";
    let w_rcpt = ("Whook+Sub@EXAMPLE.COM", whook_r.clone());
    let whook_id = deliver_chunked(&server, env, w_rcpt, w_msg, 64, BASE_MS + 4)
      .await?
      .parse::<u64>()?;
    assert_eq!(worker.last_can_forward(), Some(true));
    let whook_raw = server
      .plane()
      .read_outbox_raw(h.tenant_id, whook_id)
      .await?;
    assert!(String::from_utf8(whook_raw)?.contains("Delivered-To: whook+sub@example.com\r\n"));

    let whook_loop = replace_top_headers(
      &fwd_raw,
      &[b"delivered-to", b"x-anydb-loop"],
      b"Delivered-To:\r\n\tWHOOK+Alt@EXAMPLE.COM\r\n",
    );
    let w_rcpt2 = ("Whook+Sub@EXAMPLE.COM", whook_r);
    let blocked = deliver_chunked(&server, env, w_rcpt2, &whook_loop, 64, BASE_MS + 5).await;
    assert_eq!(worker.last_can_forward(), Some(false));
    assert_loop_550(&server, blocked, "worker folded cross-tag delivered-to")?;
    Ok(())
  }))
}

#[test]
fn pf2_03_auth_results_spf_dkim_arc_dmarc_all_pass_and_spoof_strip() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    let dkim_key = DkimKey::Ed25519(ed25519_from_seed(&[0x51_u8; 32]));
    let dkim_signer = DkimSigner::new("sender.example", "ed2026", dkim_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let dkim_txt = dkim_signer.dkim_txt_value()?;

    let arc_key = DkimKey::Ed25519(ed25519_from_seed(&[0x52_u8; 32]));
    let arc_txt = arc_key.dkim_txt_value()?;
    let arc_sealer = ArcSealer::new("relay.example", "arc1", arc_key);

    let unsigned =
      b"Authentication-Results: MX.PF2.EXAMPLE;\r\n\tspf=pass; dkim=pass; dmarc=pass; arc=pass\r\n\
Authentication-Results: other.example; spf=pass\r\n\
From: Sender <bounce@sender.example>\r\n\
To: Alice <alice@example.com>\r\n\
Subject: all-pass\r\n\
Message-ID: <allpass@sender.example>\r\n\
\r\nall auth mechanisms pass\r\n";
    let mut dkim_msg = format!("{}\r\n", dkim_signer.sign(unsigned)?).into_bytes();
    dkim_msg.extend_from_slice(unsigned);
    let arc_set = arc_sealer.seal(
      &dkim_msg,
      "mx.relay.example",
      &[AuthResEntry::new(AuthResMethod::Spf, AuthResStatus::Pass)],
      ArcChainStatus::None,
    )?;
    let full_msg = arc_set.prepend_to(&dkim_msg);

    let dns = MockDns {
      txt: vec![
        (
          "sender.example".to_owned(),
          "v=spf1 include:inc.sender.example -all".to_owned(),
        ),
        ("inc.sender.example".to_owned(), "v=spf1 mx -all".to_owned()),
        ("ed2026._domainkey.sender.example".to_owned(), dkim_txt),
        ("arc1._domainkey.relay.example".to_owned(), arc_txt),
        (
          "_dmarc.sender.example".to_owned(),
          "v=DMARC1; p=reject; adkim=s; aspf=s".to_owned(),
        ),
      ],
      a: Vec::new(),
      aaaa: vec![("mx1.sender.example".to_owned(), PEER_V6_ADDR)],
      mx: vec![(
        "inc.sender.example".to_owned(),
        "mx1.sender.example".to_owned(),
      )],
      hits: DnsCounters::default(),
    };
    let hits = dns.hits.clone();
    let ids = (h.tenant_id, h.alice_id);
    let server = MailServer::try_with_parts(h.plane, server_cfg(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_verifier(DnsAuthVerifier::new(dns));
    let route = accept_route(&server, "alice@example.com", BASE_MS).await?;
    let env = (peer_v6(), "mx.relay.example", SENDER);
    let (_, record, stored) = send_mbox(&server, ids, env, route, &full_msg, BASE_MS + 1).await?;

    let want = AUTH_MASK_SPF_PASS | AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS | AUTH_MASK_ARC_PASS;
    assert_eq!(record.auth_result_mask & want, want);
    assert!(hits.txt.get() > 0 && hits.mx.get() > 0 && hits.aaaa.get() > 0);
    assert!(stored.starts_with(&format!(
      "Delivered-To: alice@example.com\r\nAuthentication-Results: {AUTH_HOST};"
    )));
    for clause in [
      "spf=pass smtp.mailfrom=\"bounce@sender.example\"",
      "dkim=pass header.d=sender.example header.s=ed2026",
      "arc=pass",
      "dmarc=pass header.from=sender.example",
      "Authentication-Results: other.example; spf=pass\r\n",
    ] {
      assert!(stored.contains(clause), "missing clause: {clause:?}");
    }
    assert_eq!(
      stored
        .to_ascii_lowercase()
        .matches("authentication-results: mx.pf2.example")
        .count(),
      1
    );
    Ok(())
  }))
}

#[test]
fn pf2_03_auth_results_helo_spf_dmarc_sp_dkim_l_revoked_and_arc_fail() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    let lim_key = DkimKey::Ed25519(ed25519_from_seed(&[0x61_u8; 32]));
    let lim_signer = DkimSigner::new("lim.example", "l1", lim_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed)
      .with_body_limit(10);
    let lim_txt = lim_signer.dkim_txt_value()?;
    let arc_key = DkimKey::Ed25519(ed25519_from_seed(&[0x62_u8; 32]));
    let arc_txt = arc_key.dkim_txt_value()?;
    let arc_sealer = ArcSealer::new("badarc.example", "a1", arc_key);

    let dns = MockDns {
      txt: vec![
        (
          "helo.sender.example".to_owned(),
          "v=spf1 ip6:2001:db8::/64 -all".to_owned(),
        ),
        ("mail.org.example".to_owned(), "v=spf1 a -all".to_owned()),
        (
          "_dmarc.org.example".to_owned(),
          "v=DMARC1; p=reject; aspf=r; adkim=s".to_owned(),
        ),
        ("sub.strict.example".to_owned(), "v=spf1 -all".to_owned()),
        (
          "_dmarc.strict.example".to_owned(),
          "v=DMARC1; p=none; sp=quarantine".to_owned(),
        ),
        ("l1._domainkey.lim.example".to_owned(), lim_txt),
        (
          "rev._domainkey.lim.example".to_owned(),
          "v=DKIM1; k=ed25519; p=".to_owned(),
        ),
        ("a1._domainkey.badarc.example".to_owned(), arc_txt),
      ],
      a: vec![("mail.org.example".to_owned(), PEER_V4_ADDR)],
      aaaa: Vec::new(),
      mx: Vec::new(),
      hits: DnsCounters::default(),
    };
    let hits = dns.hits.clone();
    let ids = (h.tenant_id, h.alice_id);
    let server = MailServer::try_with_parts(h.plane, server_cfg(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_verifier(DnsAuthVerifier::new(dns));
    let route = accept_route(&server, "alice@example.com", BASE_MS).await?;

    // 1. Null sender falls back to HELO SPF and emits `smtp.helo=` + `arc=none`.
    let helo_env = (peer_v6(), "helo.sender.example", "");
    let helo_raw = b"From: <postmaster@helo.sender.example>\r\nSubject: null\r\n\r\nhi";
    let (_, rec, raw) =
      send_mbox(&server, ids, helo_env, route.clone(), helo_raw, BASE_MS + 1).await?;
    assert_ne!(rec.auth_result_mask & AUTH_MASK_SPF_PASS, 0);
    assert!(raw.contains("spf=pass smtp.helo=helo.sender.example"));
    assert!(raw.contains("arc=none"));

    // 2. Relaxed SPF alignment (`mail.org.example` -> `org.example`) passes DMARC via A lookup.
    let org_env = (peer_v4(), "mail.org.example", "bounce@mail.org.example");
    let org_raw = b"From: <u@org.example>\r\nSubject: aligned\r\n\r\nhi";
    let (_, rec, raw) =
      send_mbox(&server, ids, org_env, route.clone(), org_raw, BASE_MS + 2).await?;
    assert_eq!(
      rec.auth_result_mask & (AUTH_MASK_SPF_PASS | AUTH_MASK_DMARC_PASS),
      AUTH_MASK_SPF_PASS | AUTH_MASK_DMARC_PASS
    );
    assert!(hits.a.get() > 0);
    assert!(raw.contains("dmarc=pass header.from=org.example"));

    // 3. Subdomain inherits org-domain `sp=quarantine` with `spf=fail` and lands in Junk.
    let sub_env = (peer_v6(), "mx.sub.strict.example", "u@sub.strict.example");
    let sub_raw = b"From: <u@sub.strict.example>\r\nSubject: sub\r\n\r\nhi";
    let (_, rec, raw) =
      send_mbox(&server, ids, sub_env, route.clone(), sub_raw, BASE_MS + 3).await?;
    assert_eq!(rec.folder_id, FOLDER_JUNK_QUARANTINE);
    assert_eq!(rec.flag_mask & FLAG_DMARC_QUARANTINE, FLAG_DMARC_QUARANTINE);
    assert!(raw.contains("spf=fail"));
    assert!(raw.contains("dmarc=fail reason=\"p=quarantine\" header.from=sub.strict.example"));

    // 4. DKIM `l=10` passes when matching exact body length, and fails when body is truncated/extended or shorter.
    let lim_env = (peer_v6(), "mx.lim.example", "u@lim.example");
    let base_ok = b"From: <u@lim.example>\r\nSubject: lim\r\n\r\nhello body";
    let hdr_ok = lim_signer.sign(base_ok)?;
    let mut exact_len = format!("{hdr_ok}\r\n").into_bytes();
    exact_len.extend_from_slice(base_ok);
    let (_, rec, _) = send_mbox(
      &server,
      ids,
      lim_env,
      route.clone(),
      &exact_len,
      BASE_MS + 4,
    )
    .await?;
    assert_ne!(rec.auth_result_mask & AUTH_MASK_DKIM_PASS, 0);

    let mut extended = exact_len;
    extended.extend_from_slice(b"\r\nfooter\r\n");
    let (_, rec, raw) =
      send_mbox(&server, ids, lim_env, route.clone(), &extended, BASE_MS + 5).await?;
    assert_eq!(rec.auth_result_mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(raw.contains("dkim=fail"));

    let mut short_body = format!("{hdr_ok}\r\n").into_bytes();
    short_body.extend_from_slice(b"From: <u@lim.example>\r\nSubject: lim\r\n\r\nshort");
    let (_, rec, raw) = send_mbox(
      &server,
      ids,
      lim_env,
      route.clone(),
      &short_body,
      BASE_MS + 6,
    )
    .await?;
    assert_eq!(rec.auth_result_mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(raw.contains("dkim=fail"));

    // 5. Revoked DKIM key (`p=` empty) reports `dkim=fail` and never sets pass bit.
    let rev_signer = DkimSigner::new(
      "lim.example",
      "rev",
      DkimKey::Ed25519(ed25519_from_seed(&[0x63_u8; 32])),
    );
    let rev_body = b"From: <u@lim.example>\r\nSubject: rev\r\n\r\nhi";
    let mut rev_msg = format!("{}\r\n", rev_signer.sign(rev_body)?).into_bytes();
    rev_msg.extend_from_slice(rev_body);
    let (_, rec, raw) =
      send_mbox(&server, ids, lim_env, route.clone(), &rev_msg, BASE_MS + 6).await?;
    assert_eq!(rec.auth_result_mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(raw.contains("dkim=fail"));
    assert!(raw.contains("header.s=rev"));

    // 6. Tampered ARC chain clears `AUTH_MASK_ARC_PASS` and emits `arc=fail`.
    let arc_env = (peer_v6(), "mx.badarc.example", "u@badarc.example");
    let arc_base = b"From: <u@badarc.example>\r\nSubject: arc\r\n\r\nbody\r\n";
    let arc_set = arc_sealer.seal(
      arc_base,
      "mx.badarc.example",
      &[AuthResEntry::new(AuthResMethod::Spf, AuthResStatus::Pass)],
      ArcChainStatus::None,
    )?;
    let tampered_arc = String::from_utf8(arc_set.prepend_to(arc_base))?
      .replacen("spf=pass", "spf=fail", 1)
      .into_bytes();
    let (_, rec, raw) = send_mbox(&server, ids, arc_env, route, &tampered_arc, BASE_MS + 7).await?;
    assert_eq!(rec.auth_result_mask & AUTH_MASK_ARC_PASS, 0);
    assert!(raw.contains("arc=fail"));
    Ok(())
  }))
}
