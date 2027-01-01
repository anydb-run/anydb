//! Integration regression tests for mail security and RFC compliance hardening:
//! 1. DMARC `p=quarantine` blocking external `Forward` and `Worker` (`Accept`/`Forward`/`Reply`)
//!    routes without leaking to third parties;
//! 2. DKIM `l=` body truncation rejection by default in `DnsAuthVerifier::new` and `t=y`
//!    testing-mode key blocking (`AUTH_MASK_DKIM_PASS` and DMARC alignment);
//! 3. Multi-address / malformed `From:` header fail-closed rejection without silent prefix drop;
//! 4. Invalid local DMARC record syntax halting without parent-domain fallback.

use core::{
  cell::{Cell, RefCell},
  error::Error as StdError,
  future::Future,
  hint::spin_loop,
  net::{IpAddr, Ipv6Addr, SocketAddr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{net::Ipv4Addr, rc::Rc};

use anydb_mail_core::{
  ACTION_FORWARD, ACTION_WORKER, CreateAccountReq, DkimKeyring, MailPlane, ROUTE_EXACT,
  RouteRuleReq,
};
use anydb_mail_server::{
  AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AuthDnsErr, AuthDnsSpi, DmarcPolicyAction,
  DnsAuthVerifier, Error, FLAG_DMARC_QUARANTINE, FOLDER_JUNK_QUARANTINE, InboundAuthInput,
  InboundAuthSpi, InboundEmailAction, InboundEmailEvent, InboundTxReq, InboundWorkerSpi,
  MailEventPayload, MailRouteCtx, MailServer, MailServerConfig, NoopMailUsageSink, RouteOutcome,
  SubmitTxReq, WorkerErr,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use mail_auth_core::{
  AuthResMethod, AuthResStatus, DkimCanon, DkimKey, DkimSigner, DmarcEvalOutcome,
  Error as MailAuthErr, ed25519_from_seed,
};

type TestResult = StdResult<(), Box<dyn StdError>>;
type TestServer<V, W> = MailServer<MemKvStore, MemObjStore, EvLog, V, NoopMailUsageSink, W>;

const BASE_SEC: u64 = 1_700_000_000;
const BASE_MS: u64 = BASE_SEC * 1_000;
const PEER_V6: Ipv6Addr = Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x209);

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

#[derive(Clone, Default)]
struct EvLog(Rc<RefCell<Vec<(String, String, u64)>>>);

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
    let _ = MailEventPayload::decode(req.input.payload).expect("decode payload");
    self.0.borrow_mut().push((
      req.input.source_path.to_owned(),
      req.input.event_kind.to_owned(),
      req.occurrence_id,
    ));
    Ok(1)
  }
}

#[derive(Clone, Default)]
struct MockDns {
  txt: Vec<(String, String)>,
  queries: Rc<RefCell<Vec<String>>>,
}

impl AuthDnsSpi for MockDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    let q = name.trim_end_matches('.').to_ascii_lowercase();
    self.queries.borrow_mut().push(q.clone());
    let out: Vec<String> = self
      .txt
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

  async fn lookup_a(&self, _name: &str) -> StdResult<Vec<Ipv4Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_aaaa(&self, _name: &str) -> StdResult<Vec<Ipv6Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_mx(&self, _name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }
}

#[derive(Clone)]
struct VerdictWorker {
  action: Rc<RefCell<Option<InboundEmailAction>>>,
  last_can_forward: Rc<Cell<Option<bool>>>,
}

impl VerdictWorker {
  fn new(action: Option<InboundEmailAction>) -> Self {
    Self {
      action: Rc::new(RefCell::new(action)),
      last_can_forward: Rc::new(Cell::new(None)),
    }
  }

  fn set_action(&self, action: Option<InboundEmailAction>) {
    *self.action.borrow_mut() = action;
  }
}

impl InboundWorkerSpi for VerdictWorker {
  async fn handle_inbound_email(
    &self,
    _target: &str,
    event: &InboundEmailEvent,
    _raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    self.last_can_forward.set(Some(event.can_be_forwarded));
    Ok(self.action.borrow().clone())
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(PEER_V6), 2525)
}

struct Harness {
  tenant_id: TenantId,
  domain_id: u64,
  alice_id: u64,
  plane: MailPlane<MemKvStore, MemObjStore>,
}

async fn setup_harness() -> StdResult<Harness, Box<dyn StdError>> {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x44_u8; 32]));
  let tenant_id = TenantId::new(209).ok_or("non-zero tenant id")?;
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

async fn send_inbound<V: InboundAuthSpi, W: InboundWorkerSpi>(
  server: &TestServer<V, W>,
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

#[test]
fn dmarc_quarantine_blocks_external_forward_and_worker_accept_forward_reply() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    h.plane
      .allow_forward_dest(h.tenant_id, "list@example.test", false, 10)
      .await?;
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwdonly",
        action: ACTION_FORWARD,
        action_target: "list@example.test",
        stop_on_match: true,
      })
      .await?;
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 2,
        match_kind: ROUTE_EXACT,
        match_pattern: "alice",
        action: ACTION_FORWARD,
        action_target: "list@example.test",
        stop_on_match: true,
      })
      .await?;
    h.plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        priority: 3,
        match_kind: ROUTE_EXACT,
        match_pattern: "hook",
        action: ACTION_WORKER,
        action_target: "on_mail",
        stop_on_match: true,
      })
      .await?;

    let dns = MockDns {
      txt: vec![(
        "_dmarc.victim.example".to_owned(),
        "v=DMARC1; p=quarantine".to_owned(),
      )],
      queries: Rc::new(RefCell::new(Vec::new())),
    };
    let ev_log = EvLog::default();
    let worker = VerdictWorker::new(Some(InboundEmailAction::Accept));
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), ev_log.clone())?
      .with_bucket_resource_id(1)
      .with_verifier(DnsAuthVerifier::new(dns))
      .with_worker_handler(worker.clone());

    let spoofed = b"From: CEO <ceo@victim.example>\r\nSubject: wire transfer\r\n\r\nplease pay\r\n";

    // 1. Forward-only route (no local mailbox): rejected, zero outbox / zero external forward.
    let fwd_route = accept_route(&server, "fwdonly@example.com", BASE_MS).await?;
    let res_fwd = send_inbound(
      &server,
      "spoof@attacker.example",
      ("fwdonly@example.com", fwd_route),
      spoofed,
      BASE_MS + 1,
    )
    .await;
    assert!(matches!(res_fwd, Err(Error::DmarcRejected)));
    assert!(server.plane().list_outbox(h.tenant_id).await?.is_empty());
    assert!(
      server
        .plane()
        .obj()
        .list_page(&ListPageReq::prefix("", 100))
        .await?
        .item_li
        .is_empty()
    );

    // 2. Forward route sharing local mailbox `alice`: quarantined into Junk, zero external forward.
    let alice_fwd_route = accept_route(&server, "alice@example.com", BASE_MS).await?;
    let q_msg_id = send_inbound(
      &server,
      "spoof@attacker.example",
      ("alice@example.com", alice_fwd_route),
      spoofed,
      BASE_MS + 2,
    )
    .await?
    .parse::<u64>()?;
    let q_row = server
      .plane()
      .get_message(h.tenant_id, h.alice_id, q_msg_id)
      .await?
      .ok_or("missing quarantined alice message")?;
    assert_eq!(q_row.folder_id, FOLDER_JUNK_QUARANTINE);
    assert_eq!(
      q_row.flag_mask & FLAG_DMARC_QUARANTINE,
      FLAG_DMARC_QUARANTINE
    );
    assert!(server.plane().list_outbox(h.tenant_id).await?.is_empty());

    // 3. Worker Accept / None without local mailbox: rejected, zero worker objects / events.
    let hook_route = accept_route(&server, "hook@example.com", BASE_MS).await?;
    for (idx, verdict) in [None, Some(InboundEmailAction::Accept)]
      .into_iter()
      .enumerate()
    {
      worker.set_action(verdict);
      let res = send_inbound(
        &server,
        "spoof@attacker.example",
        ("hook@example.com", hook_route.clone()),
        spoofed,
        BASE_MS + 10 + idx as u64,
      )
      .await;
      assert!(matches!(res, Err(Error::DmarcRejected)));
      assert!(!worker.last_can_forward.get().unwrap_or(true));
    }
    assert!(
      !ev_log
        .0
        .borrow()
        .iter()
        .any(|(path, ..)| path.contains("/hook/"))
    );

    // 4. Worker Forward: sees `can_be_forwarded == false` and is rejected, zero outbox.
    worker.set_action(Some(InboundEmailAction::Forward {
      to: Box::from("list@example.test"),
      header_li: Vec::new(),
    }));
    let res_w_fwd = send_inbound(
      &server,
      "spoof@attacker.example",
      ("hook@example.com", hook_route.clone()),
      spoofed,
      BASE_MS + 20,
    )
    .await;
    assert!(matches!(res_w_fwd, Err(Error::DmarcRejected)));
    assert!(!worker.last_can_forward.get().unwrap_or(true));
    assert!(server.plane().list_outbox(h.tenant_id).await?.is_empty());

    // 5. Worker Reply: blocked from generating outbound backscatter.
    worker.set_action(Some(InboundEmailAction::Reply {
      body:
        b"From: <hook@example.com>\r\nTo: <spoof@attacker.example>\r\nSubject: Re: x\r\n\r\nhi\r\n"
          .to_vec(),
    }));
    let res_w_reply = send_inbound(
      &server,
      "spoof@attacker.example",
      ("hook@example.com", hook_route.clone()),
      spoofed,
      BASE_MS + 21,
    )
    .await;
    assert!(matches!(res_w_reply, Err(Error::DmarcRejected)));
    assert!(server.plane().list_outbox(h.tenant_id).await?.is_empty());

    // 6. Worker Store into local mailbox `alice`: quarantined into Junk (`FOLDER_JUNK_QUARANTINE`).
    worker.set_action(Some(InboundEmailAction::Store {
      mailbox: Some(Box::from("alice")),
    }));
    let store_id = send_inbound(
      &server,
      "spoof@attacker.example",
      ("hook@example.com", hook_route.clone()),
      spoofed,
      BASE_MS + 22,
    )
    .await?
    .parse::<u64>()?;
    let stored = server
      .plane()
      .get_message(h.tenant_id, h.alice_id, store_id)
      .await?
      .ok_or("missing stored quarantine message")?;
    assert_eq!(stored.folder_id, FOLDER_JUNK_QUARANTINE);
    assert_eq!(
      stored.flag_mask & FLAG_DMARC_QUARANTINE,
      FLAG_DMARC_QUARANTINE
    );

    // 7. Worker Accept on a route that shares local mailbox `hook` quarantines into Junk without worker dispatch.
    let hook_acct = server
      .plane()
      .create_account(&CreateAccountReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        local_part: "hook",
        password: b"hook-pass",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 30,
      })
      .await?;
    worker.set_action(Some(InboundEmailAction::Accept));
    let hook_q_id = send_inbound(
      &server,
      "spoof@attacker.example",
      ("hook@example.com", hook_route),
      spoofed,
      BASE_MS + 23,
    )
    .await?
    .parse::<u64>()?;
    let hook_row = server
      .plane()
      .get_message(h.tenant_id, hook_acct.account_id, hook_q_id)
      .await?
      .ok_or("missing hook quarantined message")?;
    assert_eq!(hook_row.folder_id, FOLDER_JUNK_QUARANTINE);
    assert_eq!(
      hook_row.flag_mask & FLAG_DMARC_QUARANTINE,
      FLAG_DMARC_QUARANTINE
    );
    assert!(
      !ev_log
        .0
        .borrow()
        .iter()
        .any(|(path, ..)| path.contains("/on_mail"))
    );
    Ok(())
  }))
}

#[test]
fn dkim_testing_flag_t_y_and_body_truncation_blocked_in_production() -> TestResult {
  block_on(Box::pin(async {
    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x7a_u8; 32]));
    let signer = DkimSigner::new("testmode.example", "t1", ed_key.clone())
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let txt = signer.dkim_txt_value()?;
    let unsigned = b"From: <u@testmode.example>\r\nSubject: t=y\r\n\r\nhello\r\n";
    let hdr = signer.sign(unsigned)?;
    let mut signed = format!("{hdr}\r\n").into_bytes();
    signed.extend_from_slice(unsigned);

    let dns = MockDns {
      txt: vec![
        (
          "t1._domainkey.testmode.example".to_owned(),
          format!("{txt}; t=y"),
        ),
        (
          "_dmarc.testmode.example".to_owned(),
          "v=DMARC1; p=reject".to_owned(),
        ),
      ],
      queries: Rc::new(RefCell::new(Vec::new())),
    };
    let verifier = DnsAuthVerifier::new(dns);
    let rep = verifier
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.testmode.example",
          sender: "other@unrelated.example",
          raw_eml: &signed,
        },
        BASE_SEC,
      )
      .await;
    assert_eq!(rep.mask & AUTH_MASK_DKIM_PASS, 0);
    assert_eq!(rep.mask & AUTH_MASK_DMARC_PASS, 0);
    assert!(rep.dkim_passed_domains.is_empty());
    assert_eq!(rep.dmarc_action, DmarcPolicyAction::Reject);
    assert!(rep.entries.iter().any(|entry| {
      entry.method == AuthResMethod::Dkim
        && entry.result == AuthResStatus::Policy
        && entry.reason.as_deref() == Some("DKIM key in testing mode (t=y)")
    }));

    // Verify `l=` body truncation is rejected by default `DnsAuthVerifier::new`.
    let trunc_signer = DkimSigner::new("truncprod.example", "l1", ed_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed)
      .with_body_limit(5);
    let trunc_txt = trunc_signer.dkim_txt_value()?;
    let trunc_base = b"From: <u@truncprod.example>\r\nSubject: l\r\n\r\nhello";
    let trunc_hdr = trunc_signer.sign(trunc_base)?;
    let mut trunc_msg = format!("{trunc_hdr}\r\n").into_bytes();
    trunc_msg.extend_from_slice(trunc_base);
    trunc_msg.extend_from_slice(b" injected tail");
    let trunc_dns = MockDns {
      txt: vec![
        ("l1._domainkey.truncprod.example".to_owned(), trunc_txt),
        (
          "_dmarc.truncprod.example".to_owned(),
          "v=DMARC1; p=reject".to_owned(),
        ),
      ],
      queries: Rc::new(RefCell::new(Vec::new())),
    };
    let rep_trunc = DnsAuthVerifier::new(trunc_dns)
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.truncprod.example",
          sender: "other@unrelated.example",
          raw_eml: &trunc_msg,
        },
        BASE_SEC,
      )
      .await;
    assert_eq!(rep_trunc.mask & AUTH_MASK_DKIM_PASS, 0);
    assert_eq!(rep_trunc.dmarc_action, DmarcPolicyAction::Reject);
    Ok(())
  }))
}

#[test]
fn malformed_multi_from_and_invalid_local_dmarc_never_bypass() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    let dns = MockDns {
      txt: vec![
        (
          "_dmarc.sender.example".to_owned(),
          "v=DMARC1; p=none".to_owned(),
        ),
        (
          "_dmarc.sub.dmarcerr.example".to_owned(),
          "v=DMARC1; p=bogus".to_owned(),
        ),
        (
          "_dmarc.dmarcerr.example".to_owned(),
          "v=DMARC1; p=reject".to_owned(),
        ),
      ],
      queries: Rc::new(RefCell::new(Vec::new())),
    };
    let queries = Rc::clone(&dns.queries);
    let verifier = DnsAuthVerifier::new(dns);

    let malformed_headers = [
      "From: <evil@attacker.example> <good@sender.example>\r\nSubject: m1\r\n\r\nhi\r\n",
      "From: evil@attacker.example <good@sender.example>\r\nSubject: m2\r\n\r\nhi\r\n",
      "From: bad@evil@attacker.example, <good@sender.example>\r\nSubject: m3\r\n\r\nhi\r\n",
      "From: <good@sender.example> trailing@evil.example\r\nSubject: m4\r\n\r\nhi\r\n",
      "From: <<good@sender.example>>\r\nSubject: m5\r\n\r\nhi\r\n",
      "From: \"unclosed <good@sender.example>\r\nSubject: m6\r\n\r\nhi\r\n",
      "From: , <good@sender.example>\r\nSubject: m7\r\n\r\nhi\r\n",
      "From: <good@sender.example>, \r\nSubject: m8\r\n\r\nhi\r\n",
    ];
    for raw in malformed_headers {
      let rep = verifier
        .verify_report_at(
          &InboundAuthInput {
            peer: peer_v6(),
            helo: "mx.sender.example",
            sender: "good@sender.example",
            raw_eml: raw.as_bytes(),
          },
          BASE_SEC,
        )
        .await;
      assert_eq!(
        rep.dmarc_action,
        DmarcPolicyAction::Reject,
        "failed for {raw}"
      );
      assert!(rep.entries.iter().any(|entry| {
        entry.method == AuthResMethod::Dmarc
          && entry.result == AuthResStatus::PermError
          && entry.reason.as_deref() == Some("multiple or malformed From headers")
      }));
    }

    // Valid quoted comma in display-name remains accepted.
    let valid_quoted = b"From: \"Alice, Bob\" <good@sender.example>\r\nSubject: ok\r\n\r\nhi\r\n";
    let rep_valid = verifier
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.sender.example",
          sender: "good@sender.example",
          raw_eml: valid_quoted,
        },
        BASE_SEC,
      )
      .await;
    assert_eq!(rep_valid.dmarc_action, DmarcPolicyAction::None);
    assert!(rep_valid.entries.iter().any(|entry| {
      entry.method == AuthResMethod::Dmarc
        && entry.result == AuthResStatus::Fail
        && entry.reason.as_deref() == Some("p=none")
    }));

    // Invalid local DMARC record does NOT fall back to parent `_dmarc.dmarcerr.example`.
    queries.borrow_mut().clear();
    let dmarc_err_msg = b"From: <u@sub.dmarcerr.example>\r\nSubject: err\r\n\r\nhi\r\n";
    let rep_err = verifier
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.dmarcerr.example",
          sender: "u@sub.dmarcerr.example",
          raw_eml: dmarc_err_msg,
        },
        BASE_SEC,
      )
      .await;
    assert_eq!(
      rep_err.dmarc_outcome,
      Some(DmarcEvalOutcome::InvalidRecord(
        MailAuthErr::DmarcInvalidValue
      ))
    );
    assert_eq!(rep_err.dmarc_action, DmarcPolicyAction::None);
    assert!(rep_err.entries.iter().any(|entry| {
      entry.method == AuthResMethod::Dmarc && entry.result == AuthResStatus::PermError
    }));
    assert!(
      !queries
        .borrow()
        .iter()
        .any(|q| q == "_dmarc.dmarcerr.example"),
      "must not fall back to parent DMARC record on local parse error"
    );

    // Submission also rejects malformed From prefix bypasses and mixed multi-From (`commit_submit`).
    let server =
      MailServer::try_with_parts(h.plane, MailServerConfig::default(), EvLog::default())?
        .with_bucket_resource_id(1);
    let principal = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await?
      .ok_or("missing principal")?;
    let bad_submit_cases: [&[u8]; 6] = [
      b"From: <evil@victim.example> <alice@example.com>\r\nSubject: s1\r\n\r\nhi\r\n",
      b"From: bad@evil@victim.example, <alice@example.com>\r\nSubject: s2\r\n\r\nhi\r\n",
      b"From: evil@victim.example <alice@example.com>\r\nSubject: s3\r\n\r\nhi\r\n",
      b"From: \"CEO\" <ceo@victim.example> (comment)\r\nFrom: alice@example.com\r\nSubject: s4\r\n\r\nhi\r\n",
      b"From: <ceo@victim.example>\r\nFrom: <alice@example.com>\r\nSubject: s5\r\n\r\nhi\r\n",
      b"From: \xff\xfe <ceo@victim.example>\r\nFrom: alice@example.com\r\nSubject: s6\r\n\r\nhi\r\n",
    ];
    for (idx, bad_submit_raw) in bad_submit_cases.into_iter().enumerate() {
      let mut tx = server.begin_submit_tx(SubmitTxReq {
        peer: peer_v6(),
        helo: "client.example",
        sender: "alice@example.com",
        rcpt_li: vec!["dest@remote.example".to_owned()],
        principal: principal.clone(),
        tls_used: true,
      });
      server.append_chunk(&mut tx, bad_submit_raw)?;
      assert!(
        matches!(
          server.commit_tx_at(tx, BASE_MS + 50 + idx as u64).await,
          Err(Error::PermissionDenied)
        ),
        "expected PermissionDenied for bad submit case {idx}"
      );
    }
    assert!(server.plane().list_outbox(h.tenant_id).await?.is_empty());
    Ok(())
  }))
}
