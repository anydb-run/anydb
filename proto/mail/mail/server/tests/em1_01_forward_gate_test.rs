//! EM1_01 integration tests: dual send/recv gates, forward destination verification,
//! and recv-only platform-domain SRS + ARC sealing fallback.

use core::{
  future::Future,
  hint::spin_loop,
  net::SocketAddr,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  ACTION_FORWARD, BIND_MODE_BOTH, BIND_MODE_RECV_ONLY, BIND_MODE_SEND_ONLY, CreateAccountReq,
  CreateDomainReq, DkimKeyring, Error as MailCoreErr, FWD_DEST_PENDING, FWD_DEST_REVOKED,
  FWD_DEST_VERIFIED, MailPlane, ROUTE_EXACT, RouteRuleRecord, RouteRuleReq, SCOPE_PLATFORM_DEFAULT,
  SCOPE_TENANT_GLOBAL, VERIFY_SUSPENDED,
};
use anydb_mail_server::{
  Error, InboundTxReq, MailServer, MailServerConfig, RouteAction, RouteOutcome,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};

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
  fn has_rules(
    &self,
    _tenant_id: TenantId,
    _engine_id: anydb_spi_type::EngineId,
    _is_sys: bool,
  ) -> bool {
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

fn new_plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x42_u8; 32]))
}

fn peer_addr() -> SocketAddr {
  SocketAddr::from(([127, 0, 0, 1], 2525))
}

#[test]
fn em1_01_forward_destination_verification_and_revocation_enforced() {
  block_on(Box::pin(async {
    let plane = new_plane();
    let tid = TenantId::new(10).expect("tid");
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "route.example", 0, 1, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");

    // 1. Unverified destination cannot be used to create an ACTION_FORWARD rule.
    let err_rule = plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "unverified@gmail.com",
        stop_on_match: true,
      })
      .await;
    assert!(matches!(err_rule, Err(MailCoreErr::PermissionDenied)));

    // 2. Register pending destination -> still rejected before token confirmation.
    let (pending, token, _optout_token) = plane
      .add_forward_dest(tid, "Verified+Tag@GoogleGroups.COM.", 10)
      .await
      .expect("add dest");
    assert_eq!(pending.dest_norm, "verified+tag@googlegroups.com");
    assert_eq!(pending.verify_state, FWD_DEST_PENDING);
    assert!(
      !plane
        .is_forward_dest_allowed(tid, "verified+tag@googlegroups.com")
        .await
        .expect("check")
    );
    assert!(matches!(
      plane
        .verify_forward_dest_with_ip(
          tid,
          "verified+tag@googlegroups.com",
          b"wrong-token",
          "203.0.113.10",
          11,
        )
        .await,
      Err(MailCoreErr::PermissionDenied)
    ));
    assert!(matches!(
      plane
        .verify_forward_dest_with_ip(tid, "missing@googlegroups.com", &token, "203.0.113.10", 11)
        .await,
      Err(MailCoreErr::NotFound)
    ));

    // Confirm with valid token -> FWD_DEST_VERIFIED allows rule creation & routing.
    let verified = plane
      .verify_forward_dest_with_ip(
        tid,
        "verified+tag@googlegroups.com",
        &token,
        "203.0.113.10",
        12,
      )
      .await
      .expect("verify dest");
    assert_eq!(verified.verify_state, FWD_DEST_VERIFIED);
    assert_eq!(verified.verified_ip, "203.0.113.10");
    assert!(matches!(
      plane
        .verify_forward_dest_with_ip(
          tid,
          "verified+tag@googlegroups.com",
          &token,
          "203.0.113.10",
          13,
        )
        .await,
      Err(MailCoreErr::PermissionDenied)
    ));

    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "group",
        action: ACTION_FORWARD,
        action_target: "Verified+Tag@GoogleGroups.COM",
        stop_on_match: true,
      })
      .await
      .expect("verified forward rule");

    // Also seed a legacy/direct rule pointing to an unverified address to confirm route & dispatch reject.
    {
      let mut txn = plane
        .rel()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          RouteRuleRecord::TABLE,
        )
        .await
        .expect("begin rule");
      RouteRuleRecord::put(
        &mut txn,
        &RouteRuleRecord {
          domain_id: dom.domain_id,
          priority: 2,
          rule_id: 999,
          tenant_id: tid.get(),
          match_kind: ROUTE_EXACT,
          match_pattern: "bypassed".to_owned(),
          action: ACTION_FORWARD,
          action_target: "rogue@external.example".to_owned(),
          stop_on_match: true,
          enabled: true,
        },
      )
      .await
      .expect("put direct rule");
      txn.commit().await.expect("commit direct rule");
    }

    let srv = MailServer::try_with_parts(plane.clone(), MailServerConfig::default(), NoopEmitter)
      .expect("srv")
      .with_bucket_resource_id(1);

    // Unverified direct rule rejected at route_recipient.
    assert!(matches!(
      srv
        .route_recipient("bypassed@route.example", 20)
        .await
        .expect("route bypassed"),
      RouteOutcome::PermFail { code: 550, ref msg } if msg.starts_with("5.7.1")
    ));

    // Admin bypass unlocks the destination cleanly.
    plane
      .allow_forward_dest_by_operator(TenantId::ROOT, true, tid, "rogue@external.example", 21)
      .await
      .expect("admin bypass");
    assert!(matches!(
      srv
        .route_recipient("bypassed@route.example", 22)
        .await
        .expect("route bypassed ok"),
      RouteOutcome::Accept(_)
    ));

    // Verified rule succeeds at route_recipient, then revoking blocks both route_recipient and commit_tx_at.
    let route_ctx = match srv
      .route_recipient("group@route.example", 25)
      .await
      .expect("route group")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected Accept, got {other:?}"),
    };
    let revoked = plane
      .revoke_forward_dest(tid, "verified+tag@googlegroups.com", 26)
      .await
      .expect("revoke");
    assert_eq!(revoked.verify_state, FWD_DEST_REVOKED);
    assert!(matches!(
      srv
        .route_recipient("group@route.example", 27)
        .await
        .expect("route revoked"),
      RouteOutcome::PermFail { code: 550, ref msg } if msg.starts_with("5.7.1")
    ));

    // Even a pre-routed MailRouteCtx fails at dispatch_forward if destination was revoked before DATA commit.
    let mut tx = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_addr(),
      helo: "mx.sender.example",
      sender: "orig@sender.example",
      rcpt_li: vec![("group@route.example".to_owned(), route_ctx)],
      tls_used: true,
    });
    srv
      .append_chunk(&mut tx, b"From: o@s.example\r\nSubject: x\r\n\r\nhi")
      .expect("chunk");
    assert!(matches!(
      srv.commit_tx_at(tx, 28).await,
      Err(Error::PermissionDenied)
    ));
  }));
}

#[test]
fn em1_01_recv_only_forward_falls_back_to_platform_base_srs_and_arc_and_send_recv_isolate() {
  block_on(Box::pin(async {
    let plane = new_plane();
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");

    // 1. Provision verified platform fallback domain (`relay.anydb.run`) with active DKIM key.
    let platform_base = plane
      .create_cname_base(
        TenantId::ROOT,
        "relay.anydb.run",
        SCOPE_PLATFORM_DEFAULT,
        false,
        1,
      )
      .await
      .expect("platform base");
    plane
      .set_cname_base_verified(TenantId::ROOT, platform_base.base_id, true, 2)
      .await
      .expect("verify platform base");
    let (platform_dom, _) = plane
      .create_domain(
        TenantId::ROOT,
        "relay.anydb.run",
        platform_base.base_id,
        1,
        3,
      )
      .await
      .expect("platform domain");
    plane
      .verify_domain(TenantId::ROOT, platform_dom.domain_id, 4)
      .await
      .expect("verify platform dom");
    plane
      .dkim_rotate_immediate(TenantId::ROOT, platform_dom.domain_id, 5)
      .await
      .expect("platform dkim");

    // 2. Provision tenant recv-only domain (`cust-recv.example`) with NO own DKIM keys
    //    and `default_forward_base_id = platform_base.base_id`.
    let tid = TenantId::new(22).expect("tid");
    let (recv_dom, _) = plane
      .create_domain_with_mode(&CreateDomainReq {
        tenant_id: tid,
        raw_domain: "cust-recv.example",
        cname_base_id: platform_base.base_id,
        ipv4_pool_id: 1,
        bind_mode: BIND_MODE_RECV_ONLY,
        default_forward_base_id: platform_base.base_id,
        now_ms: 10,
      })
      .await
      .expect("recv-only dom");
    assert_eq!(recv_dom.bind_mode, BIND_MODE_RECV_ONLY);
    assert!(recv_dom.user_recv_enabled);
    assert!(!recv_dom.user_send_enabled);
    plane
      .verify_domain(tid, recv_dom.domain_id, 11)
      .await
      .expect("verify recv-only");

    let recv_acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: recv_dom.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: Some(1),
        storage_quota_byte: 1024 * 1024,
        now_ms: 12,
      })
      .await
      .expect("acct");
    plane
      .allow_forward_dest(tid, "idever@googlegroups.com", false, 13)
      .await
      .expect("verify fwd dest");
    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: tid,
        domain_id: recv_dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "list",
        action: ACTION_FORWARD,
        action_target: "idever@googlegroups.com",
        stop_on_match: true,
      })
      .await
      .expect("fwd rule");

    let srv = MailServer::try_with_parts(plane.clone(), MailServerConfig::default(), NoopEmitter)
      .expect("srv")
      .with_bucket_resource_id(1);

    // Recv-only domain blocks auth/submit while accepting inbound forward.
    assert!(
      srv
        .authenticate("mail.cust-recv.example", "alice@cust-recv.example", b"pw")
        .await
        .expect("auth")
        .is_none()
    );
    let _ = recv_acct;
    let route_ctx = match srv
      .route_recipient("list@cust-recv.example", 20)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected Accept, got {other:?}"),
    };
    let mut tx = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_addr(),
      helo: "mx.orig.example",
      sender: "sender@orig.example",
      rcpt_li: vec![("list@cust-recv.example".to_owned(), route_ctx)],
      tls_used: true,
    });
    srv
      .append_chunk(
        &mut tx,
        b"From: Sender <sender@orig.example>\r\nSubject: fallback\r\n\r\nhello",
      )
      .expect("chunk");
    let outbox_id = srv
      .commit_tx_at(tx, 1_700_000_000_000)
      .await
      .expect("commit")
      .parse::<u64>()
      .expect("outbox id");
    let outbox = plane
      .get_outbox(tid, outbox_id)
      .await
      .expect("get outbox")
      .expect("exists");

    // SRS rewritten onto platform domain `relay.anydb.run` and reversible via `route_recipient`.
    assert!(outbox.envelope_from.starts_with("SRS0="));
    assert!(outbox.envelope_from.ends_with("@relay.anydb.run"));
    assert_eq!(
      srv
        .route_recipient(&outbox.envelope_from, 1_700_000_000_000)
        .await
        .expect("srs reverse"),
      RouteOutcome::Accept(anydb_mail_server::MailRouteCtx {
        tenant_id: TenantId::ROOT,
        domain_id: platform_dom.domain_id,
        domain_norm: "relay.anydb.run".to_owned(),
        local_norm: outbox
          .envelope_from
          .split('@')
          .next()
          .expect("local")
          .to_ascii_lowercase(),
        recipient: outbox.envelope_from.to_ascii_lowercase(),
        action: RouteAction::Forward {
          target: "sender@orig.example".to_owned(),
          rule_id: 0,
        },
      })
    );

    // Raw forwarded payload carries ARC headers signed by platform fallback domain `relay.anydb.run`.
    let raw_fwd = String::from_utf8(
      plane
        .read_outbox_raw(tid, outbox_id)
        .await
        .expect("read fwd"),
    )
    .expect("utf8");
    assert!(raw_fwd.contains("ARC-Seal:"));
    assert!(raw_fwd.contains("ARC-Message-Signature:"));
    assert!(raw_fwd.contains("d=relay.anydb.run;"));

    // 3. Send-only domain (`send-only.example`) allows auth + send gate while rejecting inbound route.
    let (send_dom, _) = plane
      .create_domain_with_mode(&CreateDomainReq {
        tenant_id: tid,
        raw_domain: "send-only.example",
        cname_base_id: 0,
        ipv4_pool_id: 1,
        bind_mode: BIND_MODE_SEND_ONLY,
        default_forward_base_id: 0,
        now_ms: 30,
      })
      .await
      .expect("send-only dom");
    plane
      .verify_domain(tid, send_dom.domain_id, 31)
      .await
      .expect("verify send-only");
    let send_acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: send_dom.domain_id,
        local_part: "mailer",
        password: b"pw",
        principal_id: Some(2),
        storage_quota_byte: 1024 * 1024,
        now_ms: 32,
      })
      .await
      .expect("send acct");
    assert!(matches!(
      srv
        .route_recipient("mailer@send-only.example", 33)
        .await
        .expect("send-only route"),
      RouteOutcome::PermFail { code: 550, .. }
    ));
    let principal = srv
      .authenticate("mail.send-only.example", "mailer@send-only.example", b"pw")
      .await
      .expect("auth")
      .expect("send-only auth succeeds");
    srv.check_send_gate(&principal).await.expect("send gate ok");

    // 4. Dual-open domain (`both.example`): suspending send gate preserves inbound; suspending recv gate preserves send.
    let (both_dom, _) = plane
      .create_domain_with_mode(&CreateDomainReq {
        tenant_id: tid,
        raw_domain: "both.example",
        cname_base_id: 0,
        ipv4_pool_id: 1,
        bind_mode: BIND_MODE_BOTH,
        default_forward_base_id: 0,
        now_ms: 40,
      })
      .await
      .expect("both dom");
    plane
      .verify_domain(tid, both_dom.domain_id, 41)
      .await
      .expect("verify both");
    let both_acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: both_dom.domain_id,
        local_part: "user",
        password: b"pw",
        principal_id: Some(3),
        storage_quota_byte: 1024 * 1024,
        now_ms: 42,
      })
      .await
      .expect("both acct");
    plane
      .add_mailbox_route(tid, both_dom.domain_id, 1, "user", both_acct.account_id)
      .await
      .expect("mailbox rule");

    let mut chk = plane
      .get_domain_check(tid, both_dom.domain_id)
      .await
      .expect("chk")
      .expect("exists");
    chk.send_verify_state = VERIFY_SUSPENDED;
    chk.send_gate_ok = false;
    plane.put_check(tid, &chk).await.expect("suspend send");
    assert!(
      srv
        .authenticate("mail.both.example", "user@both.example", b"pw")
        .await
        .expect("auth")
        .is_none()
    );
    assert!(matches!(
      srv
        .route_recipient("user@both.example", 45)
        .await
        .expect("inbound still open"),
      RouteOutcome::Accept(_)
    ));

    chk.send_verify_state = anydb_mail_core::VERIFY_VERIFIED;
    chk.send_gate_ok = true;
    chk.recv_verify_state = VERIFY_SUSPENDED;
    chk.recv_gate_ok = false;
    plane.put_check(tid, &chk).await.expect("suspend recv");
    assert!(matches!(
      srv
        .route_recipient("user@both.example", 46)
        .await
        .expect("inbound closed"),
      RouteOutcome::PermFail { code: 550, .. }
    ));
    let both_principal = srv
      .authenticate("mail.both.example", "user@both.example", b"pw")
      .await
      .expect("auth")
      .expect("send still open");
    srv
      .check_send_gate(&both_principal)
      .await
      .expect("send gate still ok");
    let _ = send_acct;
  }));
}

#[test]
fn em1_01_fallback_rejects_non_platform_root_base_and_cross_tenant_hijack() {
  block_on(Box::pin(async {
    let plane = new_plane();
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");

    // 1. ROOT non-platform SCOPE_TENANT_GLOBAL base must NOT be borrowable by non-root tenant.
    let root_priv_base = plane
      .create_cname_base(
        TenantId::ROOT,
        "root-private.example",
        SCOPE_TENANT_GLOBAL,
        false,
        1,
      )
      .await
      .expect("root priv base");
    plane
      .set_cname_base_verified(TenantId::ROOT, root_priv_base.base_id, true, 2)
      .await
      .expect("verify root priv base");
    let attacker = TenantId::new(33).expect("attacker");
    assert_eq!(
      plane
        .resolve_forward_base_domain(attacker, root_priv_base.base_id)
        .await
        .expect("resolve non-platform"),
      None
    );

    // 2. Victim tenant owns `victim-relay.example`; attacker forging same-named verified base
    //    in attacker's own shard must be rejected with PermissionDenied during forward dispatch.
    let victim = TenantId::new(44).expect("victim");
    let (victim_dom, _) = plane
      .create_domain(victim, "victim-relay.example", 0, 1, 3)
      .await
      .expect("victim dom");
    plane
      .verify_domain(victim, victim_dom.domain_id, 4)
      .await
      .expect("verify victim");
    plane
      .dkim_rotate_immediate(victim, victim_dom.domain_id, 5)
      .await
      .expect("victim dkim");

    let forged_base = plane
      .create_cname_base(
        attacker,
        "victim-relay.example",
        SCOPE_TENANT_GLOBAL,
        false,
        6,
      )
      .await
      .expect("forged base");
    plane
      .set_cname_base_verified(attacker, forged_base.base_id, true, 7)
      .await
      .expect("verify forged base");

    let (atk_dom, _) = plane
      .create_domain_with_mode(&CreateDomainReq {
        tenant_id: attacker,
        raw_domain: "attacker-recv.example",
        cname_base_id: 0,
        ipv4_pool_id: 1,
        bind_mode: BIND_MODE_RECV_ONLY,
        default_forward_base_id: forged_base.base_id,
        now_ms: 8,
      })
      .await
      .expect("atk dom");
    plane
      .verify_domain(attacker, atk_dom.domain_id, 9)
      .await
      .expect("verify atk");
    plane
      .allow_forward_dest(attacker, "dest@outside.example", false, 10)
      .await
      .expect("allow dest");
    plane
      .create_route_rule(&RouteRuleReq {
        tenant_id: attacker,
        domain_id: atk_dom.domain_id,
        priority: 1,
        match_kind: ROUTE_EXACT,
        match_pattern: "fwd",
        action: ACTION_FORWARD,
        action_target: "dest@outside.example",
        stop_on_match: true,
      })
      .await
      .expect("atk rule");

    let srv = MailServer::try_with_parts(plane, MailServerConfig::default(), NoopEmitter)
      .expect("srv")
      .with_bucket_resource_id(1);
    let route_ctx = match srv
      .route_recipient("fwd@attacker-recv.example", 11)
      .await
      .expect("route")
    {
      RouteOutcome::Accept(ctx) => ctx,
      other => panic!("expected Accept, got {other:?}"),
    };
    let mut tx = srv.begin_inbound_tx(InboundTxReq {
      peer: peer_addr(),
      helo: "mx.orig.example",
      sender: "s@orig.example",
      rcpt_li: vec![("fwd@attacker-recv.example".to_owned(), route_ctx)],
      tls_used: true,
    });
    srv
      .append_chunk(&mut tx, b"From: s@orig.example\r\nSubject: x\r\n\r\nhi")
      .expect("chunk");
    assert!(matches!(
      srv.commit_tx_at(tx, 12).await,
      Err(Error::PermissionDenied)
    ));
  }));
}
