use core::pin::pin;

use anydb_spi_kv::KeyRange;

use super::*;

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
    DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
    RangeSpec,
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

    async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
      self.inner.delete(key, cond).await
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

  block_on(Box::pin(async {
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
      .allow_forward_dest(tenant_id, "dest@other.example", false, 2)
      .await
      .expect("allow dest");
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
        &KeyRange::forward(b"test/event/".to_vec(), b"test/event0".to_vec(), 100),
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
      let mut fut = pin!(server.commit_tx(tx_cancel));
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
        &KeyRange::forward(b"test/event/".to_vec(), b"test/event0".to_vec(), 100),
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
        &KeyRange::forward(b"test/event/".to_vec(), b"test/event0".to_vec(), 100),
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
    let event_row = kv
      .get(&expected_event.key, None, None)
      .await
      .expect("get event")
      .expect("persisted event row");
    assert_staged_event_value(&event_row, expected_event);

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
  }));
}

#[test]
fn srs_secret_config_parsing_and_validation() {
  use core::array;

  use anydb_mail_server::build_loop_secret;

  let expected: [u8; 32] = array::from_fn(|i| u8::try_from(i + 1).unwrap_or(1));
  let lower_hex: String = expected.iter().map(|b| format!("{b:02x}")).collect();
  let mixed_hex: String = expected
    .iter()
    .enumerate()
    .map(|(i, b)| {
      if i % 2 == 0 {
        format!("{b:02X}")
      } else {
        format!("{b:02x}")
      }
    })
    .collect();

  // Omitted and empty/whitespace values resolve to None.
  for raw in [
    "hostname: mx.example\n",
    "hostname: mx.example\nsrs_secret:\n",
    "hostname: mx.example\nsrs_secret:    \n",
  ] {
    let cfg = parse_server_config(raw).expect("empty srs_secret should be accepted");
    assert_eq!(cfg.srs_secret, None);
  }

  // Valid lowercase 64-char hex decodes and feeds both SRS and loop-guard key builders.
  let cfg_lower = parse_server_config(&format!("hostname: mx.example\nsrs_secret: {lower_hex}\n"))
    .expect("valid lowercase srs_secret");
  assert_eq!(cfg_lower.srs_secret, Some(expected));
  let srs = build_srs_codec(&cfg_lower, &[0u8; 32]).expect("srs codec from config");
  let rewritten = srs
    .forward("alice@origin.example", "fwd.example", 1_700_000_000)
    .expect("rewrite");
  assert_eq!(
    srs.reverse(&rewritten, 1_700_000_000, 21).expect("reverse"),
    Some("alice@origin.example".to_owned())
  );
  assert!(build_loop_secret(&cfg_lower, &[0u8; 32]).is_ok());

  // Valid mixed-case 64-char hex with surrounding whitespace decodes identically.
  let cfg_mixed = parse_server_config(&format!(
    "hostname: mx.example\nsrs_secret:   {mixed_hex}  \n"
  ))
  .expect("valid mixed-case srs_secret");
  assert_eq!(cfg_mixed.srs_secret, Some(expected));

  // Reject wrong lengths, non-hex characters, and prefixed strings.
  let long_hex = format!("{lower_hex}aa");
  let bad_char_hex = format!("{}g", &lower_hex[..63]);
  let prefix_64 = format!("0x{}", &lower_hex[..62]);
  let prefix_66 = format!("0x{lower_hex}");
  let invalid_li = [
    &lower_hex[..62],
    &lower_hex[..63],
    long_hex.as_str(),
    bad_char_hex.as_str(),
    prefix_64.as_str(),
    prefix_66.as_str(),
    "not-hex",
  ];
  for bad in invalid_li {
    assert!(
      matches!(
        parse_server_config(&format!("hostname: mx.example\nsrs_secret: {bad}\n")),
        Err(Error::Config(_))
      ),
      "expected invalid srs_secret rejection for {bad}"
    );
  }

  // Reject all-zero 32-byte key explicitly.
  let zero_hex = "0".repeat(64);
  assert!(matches!(
    parse_server_config(&format!("hostname: mx.example\nsrs_secret: {zero_hex}\n")),
    Err(Error::Config("srs_secret must not be all-zero"))
  ));

  // Unknown fields remain rejected by deny_unknown_fields.
  assert!(matches!(
    parse_server_config(&format!(
      "hostname: mx.example\nsrs_secret_extra: {lower_hex}\n"
    )),
    Err(Error::Config(_))
  ));
}

#[test]
fn r3l10_01_missing_or_zero_bucket_resource_id_fails_closed() {
  assert!(matches!(
    parse_server_config("hostname: mx.example\nbucket_resource_id: 0\n"),
    Err(Error::Config(_))
  ));
  let parsed = parse_server_config("hostname: mx.example\nbucket_resource_id: 42\n")
    .expect("valid non-zero bucket_resource_id");
  assert_eq!(parsed.bucket_resource_id, Some(42));

  let zero_cfg = MailServerConfig {
    bucket_resource_id: Some(0),
    ..MailServerConfig::default()
  };
  assert!(matches!(
    MailServer::try_with_parts(plane(), zero_cfg, TestNoopEmitter),
    Err(Error::Config(_))
  ));

  block_on(Box::pin(async {
    let s = setup(plane()).await;
    let server = MailServer::try_with_parts(s.plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("construct without delivery");
    assert_eq!(server.bucket_resource_id(), None);
    let route = match server
      .route_recipient("user@example.com", 10)
      .await
      .expect("route")
    {
      anydb_mail_server::RouteOutcome::Accept(ctx) => ctx,
      other => panic!("unexpected {other:?}"),
    };
    let mut tx = server.begin_inbound_tx(InboundTxReq {
      peer: test_addr(),
      helo: "mx.remote.example",
      sender: "sender@remote.example",
      rcpt_li: vec![("user@example.com".to_owned(), route)],
      tls_used: true,
    });
    server
      .append_chunk(&mut tx, &raw_message("missing-bucket"))
      .expect("chunk");
    assert!(matches!(server.commit_tx(tx).await, Err(Error::Config(_))));
    assert!(
      server
        .plane()
        .get_message(s.tenant_id, s.account_id, 1)
        .await
        .expect("get")
        .is_none(),
      "missing bucket_resource_id must not persist bucket_resource_id: 0"
    );
  }));
}
