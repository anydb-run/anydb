//! Integration tests for the SMTP mail service.

use core::{
  future::{Future, poll_fn},
  hint::spin_loop,
  net::{Ipv4Addr, Ipv6Addr},
  result::Result as StdResult,
  task::{Context, Poll, Waker},
};
use std::{
  cell::RefCell,
  net::{IpAddr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{DkimKeyring, MAIL_SCHEMA_LI, MailPlane, OUTBOX_PENDING, VERIFY_VERIFIED};
use anydb_mail_server::{
  AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AUTH_MASK_SPF_PASS, AuthDnsErr, AuthDnsSpi, AuthState,
  DnsAuthVerifier, Error, InboundAuthSpi, InboundTxReq, MailServer, MailServerConfig,
  MailServerModule, SubmitTxReq, build_srs_codec, parse_server_config,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::KvStore;
use anydb_spi_proto::{
  EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult, ServerModule,
};
use anydb_spi_rel::{RelScan, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::{TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TableId, TenantId};

mod support;
use mail_auth_core::{DkimCanon, DkimKey, DkimSigner, RsaKeyPair};
use support::TestNoopEmitter;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn tenant() -> TenantId {
  TenantId::new(2).expect("tenant")
}

fn plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x33_u8; 32]))
}

fn raw_message(subject: &str) -> Vec<u8> {
  let mut out = format!(
    "From: Sender <sender@example.com>\r\nTo: User <user@example.com>\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nDKIM-Signature: v=1; a=rsa-sha256; c=relaxed/relaxed; d=example.com; s=s1; h=from:to:subject; bh=AAAA; b=AAAA\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n"
  )
  .into_bytes();
  out.extend_from_slice(b"hello body");
  out
}

fn raw_submit_message(from_addr: &str, subject: &str) -> Vec<u8> {
  format!(
    "From: User <{from_addr}>\r\nTo: Dest <dest@other.example>\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\nhello body"
  )
  .into_bytes()
}

struct TestDns {
  txt_li: Vec<(String, String)>,
}

impl AuthDnsSpi for TestDns {
  async fn lookup_txt(&self, name: &str) -> StdResult<Vec<String>, AuthDnsErr> {
    let q = name.trim_end_matches('.').to_ascii_lowercase();
    let matches: Vec<String> = self
      .txt_li
      .iter()
      .filter(|(k, _)| k.to_ascii_lowercase() == q)
      .map(|(_, v)| v.clone())
      .collect();
    if matches.is_empty() {
      Err(AuthDnsErr::NotFound)
    } else {
      Ok(matches)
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

#[derive(Debug, Clone, PartialEq, Eq)]
struct StagedEvent {
  path: String,
  kind: String,
  occurrence_id: u64,
  trace_id: u64,
  occurred_ms: u64,
  key: Vec<u8>,
}

#[derive(Clone, Default)]
struct RecordingEmitter {
  staged: Rc<RefCell<Vec<StagedEvent>>>,
  enabled: Rc<RefCell<bool>>,
  fail: Rc<RefCell<bool>>,
  rules: Rc<RefCell<Vec<String>>>,
}

impl RecordingEmitter {
  fn new() -> Self {
    let value = Self::default();
    *value.enabled.borrow_mut() = true;
    value
  }

  fn with_rules(pattern_li: &[&str]) -> Self {
    let value = Self::new();
    *value.rules.borrow_mut() = pattern_li.iter().map(|s| (*s).to_owned()).collect();
    value
  }

  fn staged(&self) -> Vec<StagedEvent> {
    self.staged.borrow().clone()
  }

  fn set_fail(&self, fail: bool) {
    *self.fail.borrow_mut() = fail;
  }
}

fn rule_matches(pattern: &str, source_path: &str, event_kind: &str) -> bool {
  let (path_pat, kind_pat) = match pattern.split_once('#') {
    Some((path, kind)) => (path, Some(kind)),
    None => (pattern, None),
  };
  if let Some(kind) = kind_pat
    && kind != "*"
    && !kind.eq_ignore_ascii_case(event_kind)
  {
    return false;
  }
  if path_pat == "*" || path_pat == source_path {
    return true;
  }
  match path_pat.strip_suffix('*') {
    Some(prefix) => source_path.starts_with(prefix),
    None => false,
  }
}

impl EventEmitSpi for RecordingEmitter {
  fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
    *self.enabled.borrow()
  }

  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> ProtoResult<usize> {
    if *self.fail.borrow() {
      return Err(ProtoErr::EmitFailed(Box::from("boom")));
    }
    let rules = self.rules.borrow();
    let mut matched = 0usize;
    let patterns: Vec<&str> = if rules.is_empty() {
      vec!["*"]
    } else {
      rules.iter().map(String::as_str).collect()
    };
    for (idx, pat) in patterns.iter().enumerate() {
      if !rule_matches(pat, &req.input.source_path, &req.input.event_kind) {
        continue;
      }
      let mut hbuf = Vec::new();
      hbuf.extend_from_slice(&(idx as u64).to_be_bytes());
      hbuf.extend_from_slice(&req.occurred_ms.to_be_bytes());
      hbuf.extend_from_slice(&req.occurrence_id.to_be_bytes());
      hbuf.extend_from_slice(&ctx.trace_id.to_be_bytes());
      hbuf.extend_from_slice(req.input.source_path.as_bytes());
      hbuf.push(0);
      hbuf.extend_from_slice(req.input.event_kind.as_bytes());
      let event_id = ihash::hash64(&hbuf).max(1);
      let key = format!("test/event/{}/{}/{}", idx, req.occurred_ms, event_id).into_bytes();
      let mut value = req.input.payload.clone();
      value.extend_from_slice(&ctx.trace_id.to_be_bytes());
      value.push(ctx.hop_depth);
      sink.put(key.clone(), value)?;
      self.staged.borrow_mut().push(StagedEvent {
        path: req.input.source_path.clone(),
        kind: req.input.event_kind.clone(),
        occurrence_id: req.occurrence_id,
        trace_id: ctx.trace_id,
        occurred_ms: req.occurred_ms,
        key,
      });
      matched += 1;
    }
    Ok(matched)
  }
}

struct Setup {
  plane: MailPlane<MemKvStore, MemObjStore>,
  tenant_id: TenantId,
  domain_id: u64,
  account_id: u64,
}

async fn setup(plane: MailPlane<MemKvStore, MemObjStore>) -> Setup {
  let tenant_id = tenant();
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
  let account = plane
    .create_account(&anydb_mail_core::CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "user",
      password: b"secret-pass",
      principal_id: Some(7),
      storage_quota_byte: 1024 * 1024,
      now_ms: 3,
    })
    .await
    .expect("account");
  Setup {
    plane,
    tenant_id,
    domain_id: domain.domain_id,
    account_id: account.account_id,
  }
}

fn test_addr() -> SocketAddr {
  SocketAddr::from(([127, 0, 0, 1], 2525))
}

async fn count_table<S: anydb_spi_kv::KvStore + Clone, O: anydb_spi_obj::ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  table: TableId,
) -> usize {
  let txn = plane
    .rel()
    .begin(tenant_id, DatabaseId::new(1), SchemaId::new(1), table)
    .await
    .expect("begin");
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut scan = txn
    .scan(table, &RowRange::all_in_shard(shard, usize::MAX))
    .await
    .expect("scan");
  let mut batch = RowBatch::new();
  let mut count = 0;
  loop {
    let n = scan.next_batch(&mut batch, 256).await.expect("next_batch");
    if n == 0 {
      break;
    }
    count += n;
  }
  count
}

#[test]
fn config_parse_and_reload() {
  assert_eq!(
    MailServerModule.static_schema_li().len(),
    MAIL_SCHEMA_LI.len()
  );
  let cfg = parse_server_config(
    "hostname: mail.example.com\nports:\n  - 25\n  - 587\nmax_msg_byte: 4096\noutbound_concurrency: 8\n",
  )
  .expect("parse");
  assert_eq!(cfg.hostname, "mail.example.com");
  assert_eq!(cfg.port_li, vec![25, 587]);
  assert_eq!(cfg.max_msg_byte, 4096);
  assert_eq!(cfg.outbound_concurrency, 8);
  assert!(matches!(
    parse_server_config("max_msg_byte: nope\n"),
    Err(Error::Config(_))
  ));

  block_on(async {
    let plane = plane();
    let mut server =
      MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let updated = MailServerConfig {
      hostname: "mx2.example.com".to_owned(),
      max_msg_byte: 1024,
      ..MailServerConfig::default()
    };
    server.reload_config(updated.clone()).expect("reload");
    assert_eq!(server.cfg().hostname, "mx2.example.com");
    assert_eq!(server.cfg().max_msg_byte, 1024);
  });
}

#[test]
fn auth_cache_hit_cdc_invalidation_and_gate_block() {
  block_on(async {
    assert_eq!(AuthState::scratch_byte(), 4 * 1024 * 1024);
    let setup = setup(plane()).await;
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let first = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    assert_eq!(first.account_id, setup.account_id);
    assert_eq!(first.principal_id, Some(7));
    let stats = server.auth_stats();
    assert_eq!(stats.cache_miss_cnt, 1);
    assert_eq!(stats.kdf_cnt, 1);
    let second = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    assert_eq!(second.account_id, setup.account_id);
    let stats = server.auth_stats();
    assert_eq!(stats.cache_hit_cnt, 1);
    assert_eq!(stats.kdf_cnt, 1);
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"wrong-pass")
        .await
        .expect("auth")
        .is_none()
    );

    server
      .plane()
      .set_account_password(setup.tenant_id, setup.account_id, b"new-pass", 10)
      .await
      .expect("change password");
    server.invalidate_account(setup.tenant_id, setup.account_id);
    assert_eq!(server.auth_stats().invalidate_cnt, 1);
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"secret-pass")
        .await
        .expect("old password")
        .is_none()
    );
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"new-pass")
        .await
        .expect("new password")
        .is_some()
    );

    let mut check = server
      .plane()
      .get_domain_check(setup.tenant_id, setup.domain_id)
      .await
      .expect("check")
      .expect("check exists");
    assert_eq!(check.verify_state, VERIFY_VERIFIED);
    check.send_gate_ok = false;
    server
      .plane()
      .put_check(setup.tenant_id, &check)
      .await
      .expect("gate off");
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"new-pass")
        .await
        .expect("gated auth")
        .is_none()
    );
  });
}

#[test]
fn inbound_route_rules_delivery_events_and_auth_mask() {
  block_on(async {
    let setup = setup(plane()).await;
    let emitter = RecordingEmitter::new();
    let rsa_key = DkimKey::Rsa(RsaKeyPair::from_seed([0x24u8; 32]).expect("rsa"));
    let signer = DkimSigner::new("remote.example", "s1", rsa_key)
      .with_canon(DkimCanon::Relaxed, DkimCanon::Relaxed);
    let dkim_txt = signer.dkim_txt_value().expect("dkim txt");
    let unsigned = b"From: Sender <sender@remote.example>\r\nTo: User <user@example.com>\r\nSubject: hello\r\nMessage-ID: <hello@remote.example>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\nhello body";
    let dkim_hdr = signer.sign(unsigned).expect("sign rsa");
    let mut signed_msg = format!("{dkim_hdr}\r\n").into_bytes();
    signed_msg.extend_from_slice(unsigned);

    let verifier = DnsAuthVerifier::new(TestDns {
      txt_li: vec![
        (
          "remote.example".to_owned(),
          "v=spf1 ip4:127.0.0.0/8 -all".to_owned(),
        ),
        ("s1._domainkey.remote.example".to_owned(), dkim_txt),
        (
          "_dmarc.remote.example".to_owned(),
          "v=DMARC1; p=reject; adkim=s; aspf=s".to_owned(),
        ),
      ],
    });
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), emitter.clone())
        .expect("valid test mail server")
        .with_verifier(verifier)
        .with_bucket_resource_id(9);
    let route = match server
      .route_recipient("user@example.com", 100)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected accept, got {other:?}"),
    };
    assert!(matches!(
      route.action,
      anydb_mail_server::RouteAction::Mailbox { account_id } if account_id == setup.account_id
    ));

    // LocalAuthVerifier stub must NEVER pass forged `bh=AAAA` signatures.
    let stub_mask = anydb_mail_server::LocalAuthVerifier
      .verify(
        test_addr(),
        "mx.remote.example",
        "sender@remote.example",
        &raw_message("hello"),
      )
      .await;
    assert_eq!(stub_mask, 0);

    let mut tx = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route)],
      tls_used: true,
    });
    server
      .append_chunk(&mut tx, &signed_msg)
      .expect("write chunk");
    let message_id = server
      .commit_tx(tx)
      .await
      .expect("commit")
      .parse::<u64>()
      .expect("message id");
    let record = server
      .plane()
      .get_message(setup.tenant_id, setup.account_id, message_id)
      .await
      .expect("get message")
      .expect("message exists");
    assert_eq!(record.subject, "hello");
    assert_eq!(
      record.auth_result_mask & (AUTH_MASK_SPF_PASS | AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS),
      AUTH_MASK_SPF_PASS | AUTH_MASK_DKIM_PASS | AUTH_MASK_DMARC_PASS
    );
    let stored_raw = server
      .plane()
      .read_message_raw(setup.tenant_id, setup.account_id, message_id)
      .await
      .expect("read stored raw");
    let stored_text = String::from_utf8(stored_raw).expect("utf8");
    assert!(stored_text.starts_with("Authentication-Results: mail.localhost;"));
    assert!(stored_text.contains("dkim=pass"));
    assert!(stored_text.contains("dmarc=pass"));
    assert!(record.raw_blob_ref().expect("blob").size_byte > 0);
    let staged = emitter.staged();
    assert_eq!(staged.len(), 1);
    assert_eq!(staged[0].path, "mail/example.com/user");
    assert_eq!(staged[0].kind, "receive");
    assert_eq!(staged[0].occurrence_id, message_id);
    assert!(
      server
        .plane()
        .store()
        .get(&staged[0].key, None, None)
        .await
        .expect("event row")
        .is_some()
    );

    server
      .plane()
      .create_route_rule(&anydb_mail_core::RouteRuleReq {
        tenant_id: setup.tenant_id,
        domain_id: setup.domain_id,
        priority: 1,
        match_kind: 0,
        match_pattern: "reject",
        action: anydb_mail_core::ACTION_REJECT,
        action_target: "blocked",
        stop_on_match: true,
      })
      .await
      .expect("reject rule");
    assert!(matches!(
      server
        .route_recipient("reject@example.com", 101)
        .await
        .expect("route"),
      anydb_mail_server::RouteOutcome::PermFail { code: 550, .. }
    ));
    server
      .plane()
      .create_route_rule(&anydb_mail_core::RouteRuleReq {
        tenant_id: setup.tenant_id,
        domain_id: setup.domain_id,
        priority: 2,
        match_kind: 0,
        match_pattern: "fwd",
        action: anydb_mail_core::ACTION_FORWARD,
        action_target: "dest@other.example",
        stop_on_match: true,
      })
      .await
      .expect("forward rule");
    let forward_route = match server
      .route_recipient("fwd@example.com", 102)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected forward accept, got {other:?}"),
    };
    let mut fwd_tx = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), forward_route)],
      tls_used: true,
    });
    server
      .append_chunk(&mut fwd_tx, &raw_message("forwarded"))
      .expect("write");
    let outbox_id = server.commit_tx(fwd_tx).await.expect("forward commit");
    assert!(!outbox_id.is_empty());
    let outbox = server
      .plane()
      .get_outbox(setup.tenant_id, outbox_id.parse::<u64>().expect("id"))
      .await
      .expect("get outbox")
      .expect("outbox exists");
    assert_eq!(outbox.state, OUTBOX_PENDING);
    assert_eq!(
      outbox.rcpt_to_li().expect("rcpt"),
      vec!["dest@other.example".to_owned()]
    );

    emitter.set_fail(true);
    let route2 = match server
      .route_recipient("user@example.com", 103)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected accept, got {other:?}"),
    };
    let before_event_cnt = emitter.staged().len();
    let mut rollback_tx = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route2)],
      tls_used: true,
    });
    server
      .append_chunk(&mut rollback_tx, &raw_message("will-rollback"))
      .expect("write");
    assert!(matches!(
      server.commit_tx(rollback_tx).await,
      Err(Error::Proto(_))
    ));
    assert_eq!(emitter.staged().len(), before_event_cnt);
    assert_eq!(
      count_table(server.plane(), setup.tenant_id, sys_table_id::MAIL_MESSAGE).await,
      1
    );
  });
}

#[test]
fn submit_delivery_gate_and_outbox_events() {
  block_on(async {
    let setup = setup(plane()).await;
    let emitter = RecordingEmitter::new();
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), emitter.clone())
        .expect("valid test mail server")
        .with_bucket_resource_id(11);
    let principal = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    server.check_send_gate(&principal).await.expect("gate open");

    let mut tx = server.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "client.example",
      sender: "user@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx,
        &raw_submit_message("user@example.com", "submitted"),
      )
      .expect("write");
    let outbox_id = server.commit_tx(tx).await.expect("submit commit");
    let outbox = server
      .plane()
      .get_outbox(setup.tenant_id, outbox_id.parse::<u64>().expect("id"))
      .await
      .expect("outbox")
      .expect("outbox exists");
    assert_eq!(outbox.rcpt_domain, "other.example");
    assert_eq!(outbox.account_id, Some(setup.account_id));
    assert_eq!(outbox.hop_depth, 1);
    let staged = emitter.staged();
    assert!(staged.iter().any(|ev| {
      ev.path == "mail/example.com/user"
        && ev.kind == "send"
        && ev.occurrence_id == outbox.outbox_id
    }));

    let mut check = server
      .plane()
      .get_domain_check(setup.tenant_id, setup.domain_id)
      .await
      .expect("check")
      .expect("check exists");
    check.send_gate_ok = false;
    server
      .plane()
      .put_check(setup.tenant_id, &check)
      .await
      .expect("gate close");
    assert!(matches!(
      server.check_send_gate(&principal).await,
      Err(Error::PermissionDenied)
    ));
    assert!(
      server
        .authenticate("mail.example.com", "user@example.com", b"secret-pass")
        .await
        .expect("auth")
        .is_none()
    );
    let meta = hio_smtp::SubmitMeta {
      peer: test_addr(),
      ehlo: "client.example".to_owned(),
      principal: principal.clone(),
      sender: "user@example.com".to_owned(),
      rcpt_li: vec!["dest@other.example".to_owned()],
      tls_used: true,
    };
    assert!(matches!(
      hio_smtp::SmtpDeliverSpi::begin_submit(&server, &meta).await,
      Err(Error::PermissionDenied)
    ));
  });
}

#[test]
fn fcqrdns_helo_and_dkim_key_adapter() {
  block_on(async {
    let setup = setup(plane()).await;
    let cfg = anydb_mail_route::MailIpConfig {
      host_name: "c-us-01".to_owned(),
      weight: 100,
      warmup_started_ms: None,
      pool_li: vec!["default".to_owned()],
      ipv4_li: vec![[198, 51, 100, 10]],
      ipv6_prefix_li: vec![anydb_mail_route::Ipv6PrefixCfg {
        prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1],
        prefix_len: 64,
        iface: "eth0".to_owned(),
        ip6_arpa_delegated: true,
        enable_ndppd: false,
      }],
    };
    anydb_mail_route::apply_ip_config(&setup.plane, TenantId::ROOT, 1, &cfg, 10)
      .await
      .expect("apply ip");
    anydb_mail_route::complete_recovery(&setup.plane, TenantId::ROOT, 1, true, true, 11)
      .await
      .expect("online");
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let lease = server
      .plane()
      .allocate_v6_lease(
        setup.tenant_id,
        setup.domain_id,
        1,
        v6pool::Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]),
        12,
      )
      .await
      .expect("lease");
    let ip = IpAddr::V6(Ipv6Addr::from(lease.ipv6_addr_arr().expect("ipv6 arr")));
    let helo = server.outbound_helo_host(ip, "example.com");
    assert!(helo.starts_with("v6-"));
    let decoded = v6pool::decode_fcrdns(&helo, "example.com").expect("decode");
    assert_eq!(decoded.1, lease.iid);
    assert_eq!(server.picker().pick_cnt(), 0);

    server
      .plane()
      .dkim_begin_rotation(setup.tenant_id, setup.domain_id, 20)
      .await
      .expect("begin rotation");
    server
      .plane()
      .dkim_promote(setup.tenant_id, setup.domain_id, 0, 21)
      .await
      .expect("promote");
    let keys = server.outbound_dkim_key("example.com").await.expect("dkim");
    assert_eq!(keys.len(), 1);
    let key = &keys[0];
    assert_eq!(key.selector, "s1");
    assert_eq!(key.domain, "example.com");
  });
}

#[test]
fn source_picker_selects_healthy_v6_adapter() {
  block_on(async {
    let setup = setup(plane()).await;
    let cfg = anydb_mail_route::MailIpConfig {
      host_name: "c-us-01".to_owned(),
      weight: 100,
      warmup_started_ms: None,
      pool_li: vec!["default".to_owned()],
      ipv4_li: vec![[198, 51, 100, 10]],
      ipv6_prefix_li: vec![anydb_mail_route::Ipv6PrefixCfg {
        prefix: [0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1],
        prefix_len: 64,
        iface: "eth0".to_owned(),
        ip6_arpa_delegated: true,
        enable_ndppd: false,
      }],
    };
    anydb_mail_route::apply_ip_config(&setup.plane, TenantId::ROOT, 1, &cfg, 10)
      .await
      .expect("apply");
    anydb_mail_route::complete_recovery(&setup.plane, TenantId::ROOT, 1, true, true, 11)
      .await
      .expect("online");
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), TestNoopEmitter)
        .expect("valid test mail server");
    let target = SocketAddr::from(([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0x99], 25));
    let ctx = hio_conn::DialContext {
      target_host: "mx.remote.example",
      target_addr: target,
      sender_domain: "example.com",
      attempt: 0,
    };
    let picked = hio_conn::SourceIpPickerSpi::pick_source(server.picker(), &ctx)
      .await
      .expect("pick");
    assert!(picked.is_some_and(|ip| ip.is_ipv6()));
    assert_eq!(server.picker().pick_cnt(), 1);
    hio_conn::SourceIpPickerSpi::report_outcome(
      server.picker(),
      &ctx,
      picked,
      hio_conn::DialOutcome::Connected,
    )
    .await;
    assert_eq!(server.picker().outcome_cnt(), 1);
  });
}

#[test]
fn rv45_03_invalid_srs_secret_returns_explicit_error_without_silent_fallback() {
  let bad_cfg = MailServerConfig {
    srs_secret: Some([0u8; 32]),
    ..MailServerConfig::default()
  };
  let boot_key = [0x42_u8; 32];
  assert!(matches!(
    build_srs_codec(&bad_cfg, &boot_key),
    Err(Error::Config(_))
  ));
  assert!(matches!(
    build_srs_codec(&MailServerConfig::default(), &[0u8; 32]),
    Err(Error::Config(_))
  ));
  assert!(matches!(
    MailServer::try_with_parts(plane(), bad_cfg.clone(), TestNoopEmitter),
    Err(Error::Config(_))
  ));

  let mut server =
    MailServer::try_with_parts(plane(), MailServerConfig::default(), TestNoopEmitter)
      .expect("valid test mail server");
  let before = server
    .srs_codec()
    .expect("valid default srs")
    .forward("alice@origin.example", "fwd.example", 1_700_000_000)
    .expect("rewrite before");
  assert!(matches!(
    server.reload_config(bad_cfg),
    Err(Error::Config(_))
  ));
  assert_eq!(
    server
      .srs_codec()
      .expect("srs intact")
      .reverse(&before, 1_700_000_000, 21)
      .expect("reverse"),
    Some("alice@origin.example".to_owned())
  );
}

#[test]
fn if73_forward_outbox_and_trigger_commit_atomically_or_both_absent() {
  use core::cell::Cell;

  use anydb_spi_obj::{
    ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
  };
  use anydb_spi_type::Epoch;

  #[derive(Clone)]
  struct YieldOnceObjStore {
    inner: MemObjStore,
    yield_next_put: Rc<Cell<bool>>,
  }

  impl ObjStore for YieldOnceObjStore {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      if self.yield_next_put.replace(false) {
        let mut yielded = false;
        poll_fn(|cx| {
          if !yielded {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
          } else {
            Poll::Ready(())
          }
        })
        .await;
      }
      self.inner.put(key, data, cond).await
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      self.inner.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.inner.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
      self.inner.delete(key).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.inner.list_page(req).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }
  }

  #[derive(Clone)]
  struct EpochBumpEmitter {
    inner: RecordingEmitter,
    kv: MemKvStore,
    bump_to: Rc<Cell<Option<u64>>>,
  }

  impl EventEmitSpi for EpochBumpEmitter {
    fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool {
      self.inner.has_rules(tenant_id, engine_id, is_sys)
    }

    fn stage_in_txn<S: EventTxnSink>(
      &self,
      sink: &mut S,
      ctx: &TriggerCtx,
      req: &EventStageReq<'_>,
    ) -> ProtoResult<usize> {
      let n = self.inner.stage_in_txn(sink, ctx, req)?;
      if let Some(next_epoch) = self.bump_to.take() {
        self.kv.set_epoch(next_epoch);
      }
      Ok(n)
    }
  }

  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let yield_next_put = Rc::new(Cell::new(false));
    let plane_obj = YieldOnceObjStore {
      inner: obj.clone(),
      yield_next_put: Rc::clone(&yield_next_put),
    };
    let mail_plane = MailPlane::new(kv.clone(), plane_obj.clone()).expect("plane");
    let tenant_id = tenant();
    let pool = mail_plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = mail_plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    mail_plane
      .verify_domain(tenant_id, domain.domain_id, 2)
      .await
      .expect("verify");
    mail_plane
      .create_route_rule(&anydb_mail_core::RouteRuleReq {
        tenant_id,
        domain_id: domain.domain_id,
        priority: 1,
        match_kind: 0,
        match_pattern: "fwd",
        action: anydb_mail_core::ACTION_FORWARD,
        action_target: "dest@other.example",
        stop_on_match: true,
      })
      .await
      .expect("forward rule");

    let recording = RecordingEmitter::new();
    let bump_to = Rc::new(Cell::new(None));
    let emitter = EpochBumpEmitter {
      inner: recording.clone(),
      kv: kv.clone(),
      bump_to: Rc::clone(&bump_to),
    };
    let server = MailServer::try_with_parts(mail_plane, MailServerConfig::default(), emitter)
      .expect("valid test mail server")
      .with_bucket_resource_id(9);

    let forward_route = match server
      .route_recipient("fwd@example.com", 10)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected accept, got {other:?}"),
    };

    // 1. Failure while staging trigger record leaves neither mail_outbox nor trigger row.
    recording.set_fail(true);
    let mut tx_stage_fail = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), forward_route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(&mut tx_stage_fail, &raw_message("fwd-stage-fail"))
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(tx_stage_fail).await,
      Err(Error::Proto(_))
    ));
    let reopened = MailPlane::new(kv.clone(), obj.clone()).expect("reopen");
    assert!(
      reopened
        .list_outbox(tenant_id)
        .await
        .expect("list")
        .is_empty()
    );
    assert!(
      kv.scan(
        &anydb_spi_kv::KeyRange::forward(b"test/event/".to_vec(), b"test/event0".to_vec(), 100),
        None,
        None,
      )
      .await
      .expect("scan")
      .is_empty()
    );

    // 2a. Cancelling forward Future before commit leaves neither mail_outbox nor trigger row.
    recording.set_fail(false);
    yield_next_put.set(true);
    let mut tx_cancel = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), forward_route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(&mut tx_cancel, &raw_message("fwd-cancel"))
      .expect("chunk");
    {
      let mut fut = core::pin::pin!(server.commit_tx(tx_cancel));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert!(
      reopened
        .list_outbox(tenant_id)
        .await
        .expect("list")
        .is_empty()
    );
    assert!(
      kv.scan(
        &anydb_spi_kv::KeyRange::forward(b"test/event/".to_vec(), b"test/event0".to_vec(), 100),
        None,
        None,
      )
      .await
      .expect("scan")
      .is_empty()
    );

    // 2b. Epoch fence failure right before single-txn commit leaves neither row visible.
    bump_to.set(Some(2));
    let mut tx_commit_fail = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), forward_route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(&mut tx_commit_fail, &raw_message("fwd-commit-fail"))
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(tx_commit_fail).await,
      Err(Error::Mail(_))
    ));
    assert!(
      reopened
        .list_outbox(tenant_id)
        .await
        .expect("list")
        .is_empty()
    );
    assert!(
      kv.scan(
        &anydb_spi_kv::KeyRange::forward(b"test/event/".to_vec(), b"test/event0".to_vec(), 100),
        None,
        None,
      )
      .await
      .expect("scan")
      .is_empty()
    );

    // 3. Committed forward persists both mail_outbox and trigger row atomically (visible on reopen).
    let before_staged_len = recording.staged().len();
    let mut tx_ok = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), forward_route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(&mut tx_ok, &raw_message("fwd-ok"))
      .expect("chunk");
    let ok_outbox_id = server
      .commit_tx(tx_ok)
      .await
      .expect("commit ok")
      .parse::<u64>()
      .expect("outbox id");
    let outbox_li = reopened.list_outbox(tenant_id).await.expect("list");
    assert_eq!(outbox_li.len(), 1);
    let staged_after = recording.staged();
    assert_eq!(staged_after.len(), before_staged_len + 1);
    let expected_event = staged_after.last().expect("staged event");
    assert_eq!(expected_event.path, "mail/other.example/dest@other.example");
    assert_eq!(expected_event.kind, "send");
    assert_eq!(expected_event.occurrence_id, ok_outbox_id);
    assert!(
      kv.get(&expected_event.key, None, None)
        .await
        .expect("get event")
        .is_some()
    );

    // 4. Without matching rules, only mail_outbox is visible.
    let noop_server = MailServer::try_with_parts(
      reopened.clone(),
      MailServerConfig::default(),
      TestNoopEmitter,
    )
    .expect("valid test mail server")
    .with_bucket_resource_id(9);
    let mut tx_noop = noop_server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("fwd@example.com".to_owned(), forward_route)],
      tls_used: true,
    });
    noop_server
      .append_chunk(&mut tx_noop, &raw_message("fwd-noop"))
      .expect("chunk");
    let _noop_id = noop_server.commit_tx(tx_noop).await.expect("noop commit");
    assert_eq!(
      reopened.list_outbox(tenant_id).await.expect("list").len(),
      2
    );
    assert_eq!(recording.staged().len(), staged_after.len());
  });
}

fn raw_message_with_attachment(subject: &str) -> Vec<u8> {
  format!(
    "From: Sender <sender@example.com>\r\n\
To: User <user@example.com>\r\n\
Subject: {subject}\r\n\
Message-ID: <{subject}@example.com>\r\n\
DKIM-Signature: v=1; a=rsa-sha256; c=relaxed/relaxed; d=example.com; s=s1; h=from:to:subject; bh=AAAA; b=AAAA\r\n\
MIME-Version: 1.0\r\n\
Content-Type: multipart/mixed; boundary=\"bnd\"\r\n\
\r\n\
--bnd\r\n\
Content-Type: text/plain; charset=utf-8\r\n\
\r\n\
hello body\r\n\
--bnd\r\n\
Content-Type: application/octet-stream; name=\"a.bin\"\r\n\
Content-Disposition: attachment; filename=\"a.bin\"\r\n\
\r\n\
ATT-BYTES-012345\r\n\
--bnd--\r\n"
  )
  .into_bytes()
}

#[test]
fn if113_inbound_attachment_and_outbound_submit_single_txn_atomicity() {
  use core::cell::Cell;

  use anydb_mail_core::{OutboxRecord, schema_to_table_meta};
  use anydb_spi_kv::KeyRange;
  use anydb_spi_obj::{
    ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
  };
  use anydb_spi_rel::StaticTable;
  use anydb_spi_type::{ColId, Epoch, IndexId};

  #[derive(Clone)]
  struct YieldOnceObjStore {
    inner: MemObjStore,
    yield_next_put: Rc<Cell<bool>>,
  }

  impl ObjStore for YieldOnceObjStore {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      if self.yield_next_put.replace(false) {
        let mut yielded = false;
        poll_fn(|cx| {
          if !yielded {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
          } else {
            Poll::Ready(())
          }
        })
        .await;
      }
      self.inner.put(key, data, cond).await
    }

    async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
      self.inner.get(key).await
    }

    async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
      self.inner.range_read(key, range).await
    }

    async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
      self.inner.head(key).await
    }

    async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
      self.inner.delete(key).await
    }

    async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
      self.inner.list_page(req).await
    }

    async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
      self.inner.fence_epoch(scope, epoch).await
    }
  }

  #[derive(Clone)]
  struct EpochBumpEmitter {
    inner: RecordingEmitter,
    kv: MemKvStore,
    bump_to: Rc<Cell<Option<u64>>>,
  }

  impl EventEmitSpi for EpochBumpEmitter {
    fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool {
      self.inner.has_rules(tenant_id, engine_id, is_sys)
    }

    fn stage_in_txn<S: EventTxnSink>(
      &self,
      sink: &mut S,
      ctx: &TriggerCtx,
      req: &EventStageReq<'_>,
    ) -> ProtoResult<usize> {
      let n = self.inner.stage_in_txn(sink, ctx, req)?;
      if let Some(next_epoch) = self.bump_to.take() {
        self.kv.set_epoch(next_epoch);
      }
      Ok(n)
    }
  }

  async fn event_row_cnt(kv: &MemKvStore) -> usize {
    kv.scan(
      &KeyRange::forward(b"test/event/".to_vec(), b"test/event0".to_vec(), 1000),
      None,
      None,
    )
    .await
    .expect("scan")
    .len()
  }

  block_on(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let yield_next_put = Rc::new(Cell::new(false));
    let plane_obj = YieldOnceObjStore {
      inner: obj.clone(),
      yield_next_put: Rc::clone(&yield_next_put),
    };
    let mail_plane = MailPlane::new(kv.clone(), plane_obj).expect("plane");
    let tenant_id = tenant();
    let pool = mail_plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (domain, _) = mail_plane
      .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    mail_plane
      .verify_domain(tenant_id, domain.domain_id, 2)
      .await
      .expect("verify");
    let account = mail_plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id,
        domain_id: domain.domain_id,
        local_part: "user",
        password: b"secret-pass",
        principal_id: Some(7),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");

    let recording = RecordingEmitter::with_rules(&[
      "mail/example.com/user#receive",
      "mail/example.com/user#send",
    ]);
    let bump_to = Rc::new(Cell::new(None));
    let emitter = EpochBumpEmitter {
      inner: recording.clone(),
      kv: kv.clone(),
      bump_to: Rc::clone(&bump_to),
    };
    let server = MailServer::try_with_parts(mail_plane, MailServerConfig::default(), emitter)
      .expect("valid test mail server")
      .with_bucket_resource_id(9);
    let principal = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    let route = match server
      .route_recipient("user@example.com", 10)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected accept, got {other:?}"),
    };

    // Outbound submit fault 1: fail outbox write (via unique constraint on tenant_id after 1 seed row)
    // -> message, outbox, account, event all absent/unchanged.
    let mut bad_outbox_meta = schema_to_table_meta(&OutboxRecord::SCHEMA);
    bad_outbox_meta.index_li.push(
      anydb_spi_rel::IndexMeta::new(
        IndexId::new(2),
        "idx_fail_unique_tenant",
        vec![ColId::new(2)],
      )
      .with_unique(true),
    );
    server.plane().rel().register_table(bad_outbox_meta);
    let _seed_outbox = server
      .plane()
      .create_outbox(&anydb_mail_core::OutboxReq {
        tenant_id,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "seed@example.com",
        rcpt_domain: "other.example",
        rcpt_to_li: &["seed@other.example".to_owned()],
        raw_blob_ref: anydb_mail_core::ObjBlobRef::default(),
        trace_id: 1,
        hop_depth: 0,
        now_ms: 1,
      })
      .await
      .expect("seed outbox");

    let mut sub_fail_outbox = server.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "c.example",
      sender: "user@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut sub_fail_outbox,
        &raw_submit_message("user@example.com", "sub-outbox-fail"),
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(sub_fail_outbox).await,
      Err(Error::Mail(_))
    ));
    server
      .plane()
      .rel()
      .register_table(schema_to_table_meta(&OutboxRecord::SCHEMA));
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_MESSAGE).await,
      0
    );
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_OUTBOX).await,
      1
    );
    assert_eq!(event_row_cnt(&kv).await, 0);
    let acct0 = server
      .plane()
      .get_account(tenant_id, account.account_id)
      .await
      .expect("acct")
      .expect("exists");
    assert_eq!(acct0.storage_used_byte, 0);
    assert_eq!(
      server
        .plane()
        .get_folder(tenant_id, account.account_id, anydb_mail_core::FOLDER_INBOX)
        .await
        .expect("inbox")
        .expect("exists")
        .next_uid,
      1
    );

    // Outbound submit fault 2: event stage fail -> all absent.
    recording.set_fail(true);
    let mut sub_fail_ev = server.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "c.example",
      sender: "user@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut sub_fail_ev,
        &raw_submit_message("user@example.com", "sub-ev-fail"),
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(sub_fail_ev).await,
      Err(Error::Proto(_))
    ));
    recording.set_fail(false);
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_MESSAGE).await,
      0
    );
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_OUTBOX).await,
      1
    );
    assert_eq!(event_row_cnt(&kv).await, 0);
    assert_eq!(
      server
        .plane()
        .get_folder(tenant_id, account.account_id, anydb_mail_core::FOLDER_SENT)
        .await
        .expect("sent")
        .expect("exists")
        .next_uid,
      1
    );

    // Inbound with attachment fault 1: event stage fail -> message, attachment, account, event all absent.
    recording.set_fail(true);
    let mut in_fail_ev = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(&mut in_fail_ev, &raw_message_with_attachment("in-ev-fail"))
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(in_fail_ev).await,
      Err(Error::Proto(_))
    ));
    recording.set_fail(false);
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_MESSAGE).await,
      0
    );
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_ATTACHMENT).await,
      0
    );
    assert_eq!(event_row_cnt(&kv).await, 0);

    // Inbound with attachment fault 2: cancel before commit -> all absent.
    yield_next_put.set(true);
    let mut in_cancel = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(&mut in_cancel, &raw_message_with_attachment("in-cancel"))
      .expect("chunk");
    {
      let mut fut = core::pin::pin!(server.commit_tx(in_cancel));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    }
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_MESSAGE).await,
      0
    );
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_ATTACHMENT).await,
      0
    );
    assert_eq!(event_row_cnt(&kv).await, 0);

    // Outbound submit fault 3: commit failure via epoch bump right before commit -> all absent.
    bump_to.set(Some(2));
    let mut sub_commit_fail = server.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "c.example",
      sender: "user@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut sub_commit_fail,
        &raw_submit_message("user@example.com", "sub-commit-fail"),
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(sub_commit_fail).await,
      Err(Error::Mail(_))
    ));
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_MESSAGE).await,
      0
    );
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_OUTBOX).await,
      1
    );
    assert_eq!(event_row_cnt(&kv).await, 0);

    // Inbound with attachment commit failure via epoch bump -> message, attachment, account, event all absent.
    bump_to.set(Some(3));
    let mut in_commit_fail = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(
        &mut in_commit_fail,
        &raw_message_with_attachment("in-commit-fail"),
      )
      .expect("chunk");
    assert!(matches!(
      server.commit_tx(in_commit_fail).await,
      Err(Error::Mail(_))
    ));
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_MESSAGE).await,
      0
    );
    assert_eq!(
      count_table(server.plane(), tenant_id, sys_table_id::MAIL_ATTACHMENT).await,
      0
    );
    assert_eq!(event_row_cnt(&kv).await, 0);

    // Fault 4: committed inbound with attachment & outbound submit with lost ack -> all persisted on reopen!
    let mut in_ok = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route.clone())],
      tls_used: true,
    });
    server
      .append_chunk(&mut in_ok, &raw_message_with_attachment("in-ok"))
      .expect("chunk");
    let _lost_in_ack = server.commit_tx(in_ok).await.expect("inbound ok");

    let mut sub_ok = server.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "c.example",
      sender: "user@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal: principal.clone(),
      tls_used: true,
    });
    server
      .append_chunk(
        &mut sub_ok,
        &raw_submit_message("user@example.com", "sub-ok"),
      )
      .expect("chunk");
    let _lost_sub_ack = server.commit_tx(sub_ok).await.expect("submit ok");

    let reopened = MailPlane::new(kv.clone(), obj).expect("reopen");
    assert_eq!(
      count_table(&reopened, tenant_id, sys_table_id::MAIL_MESSAGE).await,
      2
    );
    assert_eq!(
      count_table(&reopened, tenant_id, sys_table_id::MAIL_ATTACHMENT).await,
      1
    );
    assert_eq!(
      count_table(&reopened, tenant_id, sys_table_id::MAIL_OUTBOX).await,
      2
    );
    assert_eq!(event_row_cnt(&kv).await, 2);
    let acct_reopened = reopened
      .get_account(tenant_id, account.account_id)
      .await
      .expect("acct")
      .expect("exists");
    assert!(acct_reopened.storage_used_byte > 0);
    assert_eq!(
      reopened
        .get_folder(tenant_id, account.account_id, anydb_mail_core::FOLDER_INBOX)
        .await
        .expect("inbox")
        .expect("exists")
        .next_uid,
      2
    );
    assert_eq!(
      reopened
        .get_folder(tenant_id, account.account_id, anydb_mail_core::FOLDER_SENT)
        .await
        .expect("sent")
        .expect("exists")
        .next_uid,
      2
    );

    // Without matching rules (`TestNoopEmitter`), inbound with attachment & outbound submit succeed.
    let noop_server = MailServer::try_with_parts(
      reopened.clone(),
      MailServerConfig::default(),
      TestNoopEmitter,
    )
    .expect("valid test mail server")
    .with_bucket_resource_id(9);
    let mut in_noop = noop_server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route)],
      tls_used: true,
    });
    noop_server
      .append_chunk(&mut in_noop, &raw_message_with_attachment("in-noop"))
      .expect("chunk");
    let _ = noop_server.commit_tx(in_noop).await.expect("noop inbound");
    let mut sub_noop = noop_server.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "c.example",
      sender: "user@example.com",
      rcpt_li: vec!["dest@other.example".to_owned()],
      principal,
      tls_used: true,
    });
    noop_server
      .append_chunk(
        &mut sub_noop,
        &raw_submit_message("user@example.com", "sub-noop"),
      )
      .expect("chunk");
    let _ = noop_server.commit_tx(sub_noop).await.expect("noop submit");
    assert_eq!(
      count_table(&reopened, tenant_id, sys_table_id::MAIL_MESSAGE).await,
      4
    );
    assert_eq!(
      count_table(&reopened, tenant_id, sys_table_id::MAIL_ATTACHMENT).await,
      2
    );
    assert_eq!(
      count_table(&reopened, tenant_id, sys_table_id::MAIL_OUTBOX).await,
      3
    );
    assert_eq!(event_row_cnt(&kv).await, 2);
  });
}

#[test]
fn if115_multi_recipient_submit_preserves_distinct_events_and_exact_mail_rules() {
  block_on(async {
    let setup = setup(plane()).await;
    let emitter = RecordingEmitter::with_rules(&[
      "mail/example.com/user#receive",
      "mail/example.com/user#send",
      "mail/*",
    ]);
    let server =
      MailServer::try_with_parts(setup.plane, MailServerConfig::default(), emitter.clone())
        .expect("valid test mail server")
        .with_bucket_resource_id(11);
    let principal = server
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");

    let mut tx = server.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "client.example",
      sender: "user@example.com",
      rcpt_li: vec![
        "r1@other.example".to_owned(),
        "r2@another.example".to_owned(),
      ],
      principal,
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx,
        &raw_submit_message("user@example.com", "multi-rcpt"),
      )
      .expect("chunk");
    let frozen_ms = 1_700_000_000_123;
    let _ = server
      .commit_tx_at(tx, frozen_ms)
      .await
      .expect("multi submit");

    let outbox_li = server
      .plane()
      .list_outbox(setup.tenant_id)
      .await
      .expect("list outbox");
    assert_eq!(outbox_li.len(), 2);

    let staged = emitter.staged();
    // 2 recipients * (exact #send rule + mail/* wildcard rule) = 4 staged events; 0 #receive matches.
    assert_eq!(staged.len(), 4);
    assert!(
      staged
        .iter()
        .all(|ev| ev.path == "mail/example.com/user" && ev.kind == "send")
    );
    assert!(staged.iter().all(|ev| ev.occurred_ms == frozen_ms));
    assert_eq!(staged[0].trace_id, staged[2].trace_id);

    let exact_send_events: Vec<&StagedEvent> = staged
      .iter()
      .filter(|ev| ev.key.starts_with(b"test/event/1/"))
      .collect();
    assert_eq!(exact_send_events.len(), 2);
    assert_ne!(
      exact_send_events[0].occurrence_id,
      exact_send_events[1].occurrence_id
    );
    assert_ne!(exact_send_events[0].key, exact_send_events[1].key);
    for ev in exact_send_events {
      assert!(
        server
          .plane()
          .store()
          .get(&ev.key, None, None)
          .await
          .expect("get")
          .is_some()
      );
    }
  });
}
