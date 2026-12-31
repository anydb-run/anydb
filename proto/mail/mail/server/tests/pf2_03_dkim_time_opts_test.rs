//! PF2_03 regression tests for DKIM timestamp (`t=`/`x=`) enforcement and
//! `DnsAuthVerifier::with_dkim_opts` (`reject_body_truncation`, `min_rsa_bits`).

use core::{
  error::Error as StdError,
  future::Future,
  hint::spin_loop,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  pin::pin,
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{CreateAccountReq, DkimKeyring, MailPlane};
use anydb_mail_server::{
  AUTH_MASK_DKIM_PASS, AuthDnsErr, AuthDnsSpi, AuthReport, DmarcPolicyAction, DnsAuthVerifier,
  Error, InboundAuthInput, InboundAuthSpi, InboundTxReq, MailRouteCtx, MailServer,
  MailServerConfig, NoopInboundWorkerSpi, NoopMailUsageSink, RouteOutcome,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{EngineId, TenantId};
use hio_smtp::SmtpDeliverSpi as _;
use mail_auth_core::{
  AuthResMethod, AuthResStatus, DkimCanon, DkimKey, DkimSigner, DkimVerifyOpts, RsaKeyPair,
  ed25519_from_seed,
};

type TestResult = StdResult<(), Box<dyn StdError>>;
type TestServer<V> =
  MailServer<MemKvStore, MemObjStore, NoopEmitter, V, NoopMailUsageSink, NoopInboundWorkerSpi>;

const BASE_SEC: u64 = 1_700_000_000;
const BASE_MS: u64 = BASE_SEC * 1_000;
const PEER_V6: Ipv6Addr = Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x206);
const EXPIRED_REASON: &str = "DKIM signature expired or invalid timestamp window";
const TRUNC_REASON: &str = "DKIM body length limit invalid or truncated";
const WEAK_RSA_REASON: &str = "weak RSA modulus below minimum bit length";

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

#[derive(Clone, Default)]
struct MockDns {
  txt: Vec<(String, String)>,
}

impl AuthDnsSpi for MockDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    let q = name.trim_end_matches('.').to_ascii_lowercase();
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

fn peer_v6() -> SocketAddr {
  SocketAddr::new(IpAddr::V6(PEER_V6), 2525)
}

struct Harness {
  tenant_id: TenantId,
  alice_id: u64,
  plane: MailPlane<MemKvStore, MemObjStore>,
}

async fn setup_harness() -> StdResult<Harness, Box<dyn StdError>> {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]));
  let tenant_id = TenantId::new(206).ok_or("non-zero tenant id")?;
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await?;
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await?;
  plane.verify_domain(tenant_id, domain.domain_id, 2).await?;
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
    alice_id: alice.account_id,
    plane,
  })
}

async fn accept_route<V: InboundAuthSpi>(
  server: &TestServer<V>,
  recipient: &str,
  now_ms: u64,
) -> StdResult<MailRouteCtx, Box<dyn StdError>> {
  match server.route_recipient(recipient, now_ms).await? {
    RouteOutcome::Accept(ctx) => Ok(ctx),
    other => Err(format!("unexpected route outcome for {recipient}: {other:?}").into()),
  }
}

async fn deliver_inbound<V: InboundAuthSpi>(
  server: &TestServer<V>,
  ids: (TenantId, u64),
  sender: &str,
  route: MailRouteCtx,
  raw: &[u8],
  now_ms: u64,
) -> StdResult<(u16, String), Box<dyn StdError>> {
  let mut tx = server.begin_inbound_tx(InboundTxReq {
    peer: peer_v6(),
    helo: "mx.sender.example",
    sender,
    rcpt_li: vec![("alice@example.com".to_owned(), route)],
    tls_used: true,
  });
  server.append_chunk(&mut tx, raw)?;
  let msg_id = server.commit_tx_at(tx, now_ms).await?.parse::<u64>()?;
  let rec = server
    .plane()
    .get_message(ids.0, ids.1, msg_id)
    .await?
    .ok_or("missing stored message")?;
  let stored = String::from_utf8(
    server
      .plane()
      .read_message_raw(ids.0, ids.1, msg_id)
      .await?,
  )?;
  Ok((rec.auth_result_mask, stored))
}

fn sign_msg(signer: &DkimSigner, unsigned: &[u8]) -> StdResult<Vec<u8>, Box<dyn StdError>> {
  let hdr = signer.sign(unsigned)?;
  let mut msg = format!("{hdr}\r\n").into_bytes();
  msg.extend_from_slice(unsigned);
  Ok(msg)
}

fn assert_dkim_fail_reason(report: &AuthReport, expected_reason: &str) -> TestResult {
  if (report.mask & AUTH_MASK_DKIM_PASS) != 0 {
    return Err(format!("expected DKIM fail, got pass mask: {report:?}").into());
  }
  if !report.dkim_passed_domains.is_empty() {
    return Err(format!("expected no passed DKIM domains: {report:?}").into());
  }
  let matched = report.entries.iter().any(|entry| {
    entry.method == AuthResMethod::Dkim
      && entry.result == AuthResStatus::Fail
      && entry.reason.as_deref() == Some(expected_reason)
  });
  if !matched {
    return Err(
      format!(
        "expected dkim=fail with reason {expected_reason:?}, got {:?}",
        report.entries
      )
      .into(),
    );
  }
  Ok(())
}

fn b64_encode(input: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
  for chunk in input.chunks(3) {
    let b0 = chunk[0];
    let b1 = chunk.get(1).copied().unwrap_or(0);
    let b2 = chunk.get(2).copied().unwrap_or(0);
    let n = (u32::from(b0) << 16) | (u32::from(b1) << 8) | u32::from(b2);
    out.push(char::from(TABLE[((n >> 18) & 0x3f) as usize]));
    out.push(char::from(TABLE[((n >> 12) & 0x3f) as usize]));
    out.push(if chunk.len() > 1 {
      char::from(TABLE[((n >> 6) & 0x3f) as usize])
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      char::from(TABLE[(n & 0x3f) as usize])
    } else {
      '='
    });
  }
  out
}

fn rsa_1024_spki_der() -> Vec<u8> {
  let mut der = Vec::with_capacity(162);
  der.extend_from_slice(&[
    0x30, 0x81, 0x9f, 0x30, 0x0d, 0x06, 0x09, 0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x01, 0x01,
    0x05, 0x00, 0x03, 0x81, 0x8d, 0x00, 0x30, 0x81, 0x89, 0x02, 0x81, 0x81, 0x00,
  ]);
  let mut n = [0xa5_u8; 128];
  n[0] |= 0x80;
  n[127] |= 0x01;
  der.extend_from_slice(&n);
  der.extend_from_slice(&[0x02, 0x03, 0x01, 0x00, 0x01]);
  der
}

fn extract_bh_tag(dkim_hdr: &str) -> StdResult<&str, Box<dyn StdError>> {
  for part in dkim_hdr.split(';') {
    let trimmed = part.trim();
    if let Some(val) = trimmed.strip_prefix("bh=") {
      return Ok(val.trim());
    }
  }
  Err("missing bh= tag".into())
}

#[test]
fn pf2_03_inbound_rejects_expired_x_and_future_t_at_runtime_sec() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x71_u8; 32]));
    let signer = DkimSigner::new("sender.example", "ed1", ed_key.clone())
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed)
      .with_timestamp(BASE_SEC)
      .with_expire(BASE_SEC + 600);
    let dkim_txt = signer.dkim_txt_value()?;
    let unsigned = b"From: Sender <u@sender.example>\r\nSubject: time window\r\n\r\nbody\r\n";
    let signed_msg = sign_msg(&signer, unsigned)?;

    let dns = MockDns {
      txt: vec![
        ("ed1._domainkey.sender.example".to_owned(), dkim_txt),
        (
          "_dmarc.sender.example".to_owned(),
          "v=DMARC1; p=none".to_owned(),
        ),
      ],
    };
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_verifier(DnsAuthVerifier::new(dns.clone()));
    let route = accept_route(&server, "alice@example.com", BASE_MS).await?;
    let ids = (h.tenant_id, h.alice_id);

    // 1. Inside [t=, x=] window passes DKIM.
    let (mask, stored) = deliver_inbound(
      &server,
      ids,
      "u@sender.example",
      route.clone(),
      &signed_msg,
      (BASE_SEC + 100) * 1_000,
    )
    .await?;
    assert_ne!(mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(stored.contains("dkim=pass"));

    // 2. Past x= expiration fails DKIM even with default `DnsAuthVerifier::new`.
    let (mask, stored) = deliver_inbound(
      &server,
      ids,
      "u@sender.example",
      route.clone(),
      &signed_msg,
      (BASE_SEC + 601) * 1_000,
    )
    .await?;
    assert_eq!(mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(stored.contains("dkim=fail"));
    assert!(stored.contains(EXPIRED_REASON));

    // 3. Future t= beyond default 300s clock skew fails DKIM.
    let (mask, stored) = deliver_inbound(
      &server,
      ids,
      "u@sender.example",
      route.clone(),
      &signed_msg,
      (BASE_SEC - 301) * 1_000,
    )
    .await?;
    assert_eq!(mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(stored.contains("dkim=fail"));
    assert!(stored.contains(EXPIRED_REASON));

    // 4. Future t= within 300s clock skew still passes DKIM.
    let (mask, stored) = deliver_inbound(
      &server,
      ids,
      "u@sender.example",
      route,
      &signed_msg,
      (BASE_SEC - 200) * 1_000,
    )
    .await?;
    assert_ne!(mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(stored.contains("dkim=pass"));

    // 5. Direct `DnsAuthVerifier::new(dns).verify_report` uses runtime Unix seconds.
    let verifier = DnsAuthVerifier::new(dns);
    let old_expired_msg = sign_msg(
      &DkimSigner::new("sender.example", "ed1", ed_key.clone())
        .with_timestamp(1_000_000_000)
        .with_expire(1_000_000_600),
      unsigned,
    )?;
    let rep_old = verifier
      .verify_report(&InboundAuthInput {
        peer: peer_v6(),
        helo: "mx.sender.example",
        sender: "u@sender.example",
        raw_eml: &old_expired_msg,
      })
      .await;
    assert_dkim_fail_reason(&rep_old, EXPIRED_REASON)?;

    let far_future_msg = sign_msg(
      &DkimSigner::new("sender.example", "ed1", ed_key)
        .with_timestamp(4_000_000_000)
        .with_expire(4_000_000_600),
      unsigned,
    )?;
    let rep_future = verifier
      .verify_report(&InboundAuthInput {
        peer: peer_v6(),
        helo: "mx.sender.example",
        sender: "u@sender.example",
        raw_eml: &far_future_msg,
      })
      .await;
    assert_dkim_fail_reason(&rep_future, EXPIRED_REASON)?;
    Ok(())
  }))
}

#[test]
fn pf2_03_with_dkim_opts_reject_body_truncation_enforced() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x72_u8; 32]));
    let trunc_signer = DkimSigner::new("trunc.example", "l1", ed_key.clone())
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed)
      .with_body_limit(10);
    let full_signer = DkimSigner::new("trunc.example", "l1", ed_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let dkim_txt = trunc_signer.dkim_txt_value()?;

    let base_msg = b"From: Sender <u@trunc.example>\r\nSubject: trunc\r\n\r\nhello body";
    let mut trunc_msg = sign_msg(&trunc_signer, base_msg)?;
    trunc_msg.extend_from_slice(b"\r\nattacker appended footer\r\n");
    let full_msg = sign_msg(&full_signer, base_msg)?;

    let dns = MockDns {
      txt: vec![
        ("l1._domainkey.trunc.example".to_owned(), dkim_txt),
        (
          "_dmarc.trunc.example".to_owned(),
          "v=DMARC1; p=none".to_owned(),
        ),
      ],
    };

    // Default `DnsAuthVerifier::new` enables `reject_body_truncation = true` to reject `l=10 < body.len()`.
    let default_verifier = DnsAuthVerifier::new(dns.clone());
    let rep_default = default_verifier
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.trunc.example",
          sender: "u@trunc.example",
          raw_eml: &trunc_msg,
        },
        BASE_SEC,
      )
      .await;
    assert_dkim_fail_reason(&rep_default, TRUNC_REASON)?;

    // Explicit `with_dkim_opts` with `reject_body_truncation = false` permits valid `l=` prefix.
    let permissive_verifier = DnsAuthVerifier::new(dns.clone()).with_dkim_opts(DkimVerifyOpts {
      reject_body_truncation: false,
      ..DkimVerifyOpts::default()
    });
    let rep_permissive = permissive_verifier
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.trunc.example",
          sender: "u@trunc.example",
          raw_eml: &trunc_msg,
        },
        BASE_SEC,
      )
      .await;
    assert_ne!(rep_permissive.mask & AUTH_MASK_DKIM_PASS, 0);

    // End-to-end inbound delivery enforces `reject_body_truncation = true` while passing full-body signatures.
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_verifier(DnsAuthVerifier::new(dns));
    let route = accept_route(&server, "alice@example.com", BASE_MS).await?;
    let ids = (h.tenant_id, h.alice_id);

    let (mask, stored) = deliver_inbound(
      &server,
      ids,
      "u@trunc.example",
      route.clone(),
      &trunc_msg,
      BASE_MS,
    )
    .await?;
    assert_eq!(mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(stored.contains("dkim=fail"));
    assert!(stored.contains(TRUNC_REASON));

    let (mask, stored) = deliver_inbound(
      &server,
      ids,
      "u@trunc.example",
      route,
      &full_msg,
      BASE_MS + 1_000,
    )
    .await?;
    assert_ne!(mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(stored.contains("dkim=pass"));
    Ok(())
  }))
}

#[test]
fn pf2_03_with_dkim_opts_min_rsa_bits_enforced() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    let rsa_2048 = DkimKey::Rsa(RsaKeyPair::from_seed([0x24_u8; 32])?);
    let signer_2048 = DkimSigner::new("rsa.example", "r2048", rsa_2048)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let txt_2048 = signer_2048.dkim_txt_value()?;
    let unsigned = b"From: Sender <u@rsa.example>\r\nSubject: rsa bits\r\n\r\nhello rsa\r\n";
    let msg_2048 = sign_msg(&signer_2048, unsigned)?;

    let signed_2048 = signer_2048.sign(unsigned)?;
    let bh = extract_bh_tag(&signed_2048)?;
    let weak_1024_txt = format!("v=DKIM1; k=rsa; p={}", b64_encode(&rsa_1024_spki_der()));
    let dummy_sig = b64_encode(&[0_u8; 128]);
    let mut msg_1024 = format!(
      "DKIM-Signature: v=1; a=rsa-sha256; c=relaxed/relaxed; d=rsa1024.example; s=r1024; h=from; bh={bh}; b={dummy_sig}\r\n"
    )
    .into_bytes();
    msg_1024.extend_from_slice(unsigned);

    let dns = MockDns {
      txt: vec![
        ("r2048._domainkey.rsa.example".to_owned(), txt_2048),
        (
          "_dmarc.rsa.example".to_owned(),
          "v=DMARC1; p=none".to_owned(),
        ),
        ("r1024._domainkey.rsa1024.example".to_owned(), weak_1024_txt),
        (
          "_dmarc.rsa1024.example".to_owned(),
          "v=DMARC1; p=none".to_owned(),
        ),
      ],
    };

    // 1. RSA-2048 passes with `min_rsa_bits = 2048` through inbound MailServer delivery.
    let verifier_2048 = DnsAuthVerifier::new(dns.clone()).with_dkim_opts(DkimVerifyOpts {
      min_rsa_bits: 2048,
      ..DkimVerifyOpts::default()
    });
    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_verifier(verifier_2048);
    let route = accept_route(&server, "alice@example.com", BASE_MS).await?;
    let (mask, stored) = deliver_inbound(
      &server,
      (h.tenant_id, h.alice_id),
      "u@rsa.example",
      route,
      &msg_2048,
      BASE_MS,
    )
    .await?;
    assert_ne!(mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(stored.contains("dkim=pass"));

    // 2. 1024-bit RSA key is rejected with WeakKey when `min_rsa_bits = 2048`.
    let verifier_2048_direct = DnsAuthVerifier::new(dns.clone()).with_dkim_opts(DkimVerifyOpts {
      min_rsa_bits: 2048,
      ..DkimVerifyOpts::default()
    });
    let rep_1024_at_2048 = verifier_2048_direct
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.rsa1024.example",
          sender: "u@rsa1024.example",
          raw_eml: &msg_1024,
        },
        BASE_SEC,
      )
      .await;
    assert_dkim_fail_reason(&rep_1024_at_2048, WEAK_RSA_REASON)?;

    // 3. Raising `min_rsa_bits = 4096` rejects the valid RSA-2048 signature with WeakKey.
    let verifier_4096 = DnsAuthVerifier::new(dns).with_dkim_opts(DkimVerifyOpts {
      min_rsa_bits: 4096,
      ..DkimVerifyOpts::default()
    });
    let rep_2048_at_4096 = verifier_4096
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.rsa.example",
          sender: "u@rsa.example",
          raw_eml: &msg_2048,
        },
        BASE_SEC,
      )
      .await;
    assert_dkim_fail_reason(&rep_2048_at_4096, WEAK_RSA_REASON)?;
    Ok(())
  }))
}

async fn try_deliver_inbound<V: InboundAuthSpi>(
  server: &TestServer<V>,
  sender: &str,
  route: MailRouteCtx,
  raw: &[u8],
  now_ms: u64,
) -> StdResult<String, Error> {
  let mut tx = server.begin_inbound_tx(InboundTxReq {
    peer: peer_v6(),
    helo: "mx.sender.example",
    sender,
    rcpt_li: vec![("alice@example.com".to_owned(), route)],
    tls_used: true,
  });
  server.append_chunk(&mut tx, raw)?;
  server.commit_tx_at(tx, now_ms).await
}

fn assert_dmarc_reject_550<V: InboundAuthSpi>(
  server: &TestServer<V>,
  res: StdResult<String, Error>,
  label: &str,
) -> TestResult {
  let Err(err) = res else {
    return Err(format!("{label}: expected Error::DmarcRejected, got {res:?}").into());
  };
  if !matches!(err, Error::DmarcRejected) {
    return Err(format!("{label}: expected Error::DmarcRejected, got {err:?}").into());
  }
  let (code, smtp_msg) = server.map_deliver_err(&err);
  assert_eq!(code, 550, "{label}: expected SMTP 550");
  assert!(smtp_msg.starts_with("5.7.1 "), "{label}: got {smtp_msg}");
  Ok(())
}

#[test]
fn pf2_03_inbound_rejects_duplicate_from_headers_end_to_end() -> TestResult {
  block_on(Box::pin(async {
    let h = setup_harness().await?;
    let ed_key = DkimKey::Ed25519(ed25519_from_seed(&[0x73_u8; 32]));
    let signer = DkimSigner::new("sender.example", "ed1", ed_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let dkim_txt = signer.dkim_txt_value()?;
    let unsigned = b"From: Sender <u@sender.example>\r\nSubject: dup from\r\n\r\nhello\r\n";
    let dkim_hdr = signer.sign(unsigned)?;
    let valid_msg = sign_msg(&signer, unsigned)?;

    // Use `p=none` to verify duplicate/multi-address `From:` fails closed regardless of policy.
    let dns = MockDns {
      txt: vec![
        ("ed1._domainkey.sender.example".to_owned(), dkim_txt),
        (
          "_dmarc.sender.example".to_owned(),
          "v=DMARC1; p=none".to_owned(),
        ),
      ],
    };
    let verifier = DnsAuthVerifier::new(dns);

    let mut prepended_from = b"From: Attacker <evil@attacker.example>\r\n".to_vec();
    prepended_from.extend_from_slice(&valid_msg);

    let rep_prepended = verifier
      .verify_report_at(
        &InboundAuthInput {
          peer: peer_v6(),
          helo: "mx.sender.example",
          sender: "u@sender.example",
          raw_eml: &prepended_from,
        },
        BASE_SEC,
      )
      .await;
    assert_eq!(rep_prepended.mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(
      rep_prepended.entries.iter().any(|entry| {
        entry.method == AuthResMethod::Dkim && entry.result == AuthResStatus::Fail
      })
    );
    assert_eq!(rep_prepended.dmarc_action, DmarcPolicyAction::Reject);
    assert!(rep_prepended.entries.iter().any(|entry| {
      entry.method == AuthResMethod::Dmarc
        && entry.result == AuthResStatus::PermError
        && entry.reason.as_deref() == Some("multiple or malformed From headers")
    }));

    let appended_from = format!(
      "{dkim_hdr}\r\nFrom: Sender <u@sender.example>\r\nfrom: Attacker <evil@attacker.example>\r\nSubject: dup from\r\n\r\nhello\r\n"
    )
    .into_bytes();
    let same_domain_dup =
      b"From: Sender <u@sender.example>\r\nFrom: Other <other@sender.example>\r\nSubject: dup\r\n\r\nhi\r\n";
    let multi_addr_from =
      b"From: Sender <u@sender.example>, Attacker <evil@attacker.example>\r\nSubject: multi\r\n\r\nhi\r\n";

    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), NoopEmitter)?
      .with_bucket_resource_id(1)
      .with_verifier(verifier);
    let route = accept_route(&server, "alice@example.com", BASE_MS).await?;

    for (idx, (label, raw)) in [
      ("prepended duplicate From", prepended_from.as_slice()),
      ("appended duplicate From", appended_from.as_slice()),
      ("same-domain duplicate From", same_domain_dup.as_slice()),
      ("multi-address From", multi_addr_from.as_slice()),
    ]
    .into_iter()
    .enumerate()
    {
      let res = try_deliver_inbound(
        &server,
        "u@sender.example",
        route.clone(),
        raw,
        BASE_MS + idx as u64,
      )
      .await;
      assert_dmarc_reject_550(&server, res, label)?;
    }
    assert!(
      server
        .plane()
        .obj()
        .list_page(&ListPageReq::prefix("", 100))
        .await?
        .item_li
        .is_empty()
    );

    // Control message with a single valid `From:` delivers cleanly.
    let (mask, stored) = deliver_inbound(
      &server,
      (h.tenant_id, h.alice_id),
      "u@sender.example",
      route,
      &valid_msg,
      BASE_MS + 100,
    )
    .await?;
    assert_ne!(mask & AUTH_MASK_DKIM_PASS, 0);
    assert!(stored.contains("dkim=pass"));
    Ok(())
  }))
}
