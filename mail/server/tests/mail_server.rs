//! Integration tests for the SMTP mail service.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::{
  cell::RefCell,
  net::{IpAddr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{MAIL_SCHEMA_LI, MailPlane, OUTBOX_PENDING, VERIFY_VERIFIED};
use anydb_mail_server::{
  AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AuthState, InboundAuthSpi, InboundTxReq, MailServer,
  MailServerConfig, MailServerModule, NoopEventEmitter, SubmitTxReq, parse_server_config,
  route_recipient_for_test,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_kv::KvStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult, ServerModule};
use anydb_spi_rel::{RelScan, RelTxn, RowBatch, RowRange, ShardKey};
use anydb_spi_tenant::{TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TableId, TenantId};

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
  MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane")
}

fn raw_message(subject: &str) -> Vec<u8> {
  let mut out = format!(
    "From: Sender <sender@example.com>\r\nTo: User <user@example.com>\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nDKIM-Signature: v=1; a=rsa-sha256; c=relaxed/relaxed; d=example.com; s=s1; h=from:to:subject; bh=AAAA; b=AAAA\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n"
  )
  .into_bytes();
  out.extend_from_slice(b"hello body");
  out
}

type StagedEvent = (String, String);

#[derive(Clone, Default)]
struct RecordingEmitter {
  staged: Rc<RefCell<Vec<StagedEvent>>>,
  enabled: Rc<RefCell<bool>>,
  fail: Rc<RefCell<bool>>,
}

impl RecordingEmitter {
  fn new() -> Self {
    let value = Self::default();
    *value.enabled.borrow_mut() = true;
    value
  }

  fn staged(&self) -> Vec<(String, String)> {
    self.staged.borrow().clone()
  }

  fn set_fail(&self, fail: bool) {
    *self.fail.borrow_mut() = fail;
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
    let mut staged = self.staged.borrow_mut();
    staged.push((req.input.source_path.clone(), req.input.event_kind.clone()));
    let key = format!("test/event/{}", staged.len()).into_bytes();
    let mut value = req.input.payload.clone();
    value.extend_from_slice(&ctx.trace_id.to_be_bytes());
    value.push(ctx.hop_depth);
    sink.put(key, value)?;
    Ok(1)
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
  assert_eq!(MailServerModule.static_schema_li().len(), MAIL_SCHEMA_LI.len());
  let cfg = parse_server_config(
    "hostname: mail.example.com\nports:\n  - 25\n  - 587\nmax_msg_byte: 4096\noutbound_concurrency: 8\n",
  )
  .expect("parse");
  assert_eq!(cfg.hostname, "mail.example.com");
  assert_eq!(cfg.port_li, vec![25, 587]);
  assert_eq!(cfg.max_msg_byte, 4096);
  assert_eq!(cfg.outbound_concurrency, 8);
  assert!(parse_server_config("max_msg_byte: nope\n").is_err());

  block_on(async {
    let plane = plane();
    let mut server = MailServer::new(plane, MailServerConfig::default());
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
    let server = MailServer::new(setup.plane, MailServerConfig::default());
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
    let server = MailServer::new(setup.plane, MailServerConfig::default())
      .with_emitter(emitter.clone())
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
    assert!(route_recipient_for_test(&server, "user@example.com", 100).await);

    let tx = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route)],
      tls_used: true,
    });
    let mask = anydb_mail_server::LocalAuthVerifier
      .verify(
        test_addr(),
        "mx.remote.example",
        "sender@remote.example",
        &raw_message("hello"),
      )
      .await;
    assert_eq!(mask & AUTH_MASK_DKIM_PASS, AUTH_MASK_DKIM_PASS);
    assert_eq!(mask & AUTH_MASK_DMARC_PASS, AUTH_MASK_DMARC_PASS);
    let mut tx = tx;
    server
      .append_chunk(&mut tx, &raw_message("hello"))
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
      record.auth_result_mask & AUTH_MASK_DKIM_PASS,
      AUTH_MASK_DKIM_PASS
    );
    assert!(record.raw_blob_ref().expect("blob").size_byte > 0);
    let staged = emitter.staged();
    assert_eq!(staged.len(), 1);
    assert_eq!(staged[0].0, "mail/example.com/user#receive");
    assert_eq!(staged[0].1, "receive");
    assert!(
      server
        .plane()
        .store()
        .get(b"test/event/1", None, None)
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
    assert!(server.commit_tx(rollback_tx).await.is_err());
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
    let server = MailServer::new(setup.plane, MailServerConfig::default())
      .with_emitter(emitter.clone())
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
      .append_chunk(&mut tx, &raw_message("submitted"))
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
    assert!(
      staged
        .iter()
        .any(|(path, kind)| path == "mail/example.com/user#send" && kind == "send")
    );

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
    assert!(server.check_send_gate(&principal).await.is_err());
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
    assert!(
      hio_smtp::SmtpDeliverSpi::begin_submit(&server, &meta)
        .await
        .is_err()
    );
  });
}

#[test]
fn fcqrdns_helo_and_dkim_key_adapter() {
  block_on(async {
    let setup = setup(plane()).await;
    let cfg = anydb_mail_route::MailIpConfig {
      host_name: "c-us-01".to_owned(),
      weight: 100,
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
    let server = MailServer::new(setup.plane, MailServerConfig::default());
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
    let key = server
      .outbound_dkim_key("example.com")
      .await
      .expect("dkim")
      .expect("active key");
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
    let server = MailServer::new(setup.plane, MailServerConfig::default());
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
fn noop_emitter_stages_nothing() {
  block_on(async {
    let emitter = NoopEventEmitter;
    assert!(!emitter.has_rules(TenantId::ROOT, EngineId::MAIL, false));
  });
}
