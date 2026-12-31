use core::pin::pin;

use anydb_spi_rel::IndexMeta;

use super::*;

#[test]
fn if113_inbound_attachment_and_outbound_submit_single_txn_atomicity() {
  use core::cell::Cell;

  use anydb_mail_core::OutboxRecord;
  use anydb_spi_kv::KeyRange;
  use anydb_spi_obj::{
    DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
    RangeSpec,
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

  block_on(Box::pin(async {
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
    let mut bad_outbox_meta = OutboxRecord::SCHEMA
      .to_table_meta()
      .with_db_schema(DatabaseId::new(1), SchemaId::new(1));
    bad_outbox_meta.index_li.push(
      IndexMeta::new(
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
    server.plane().rel().register_table(
      OutboxRecord::SCHEMA
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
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
      let mut fut = pin!(server.commit_tx(in_cancel));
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
  }));
}

#[test]
fn if115_multi_recipient_submit_preserves_distinct_events_and_exact_mail_rules() {
  block_on(Box::pin(async {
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
      let event_row = server
        .plane()
        .store()
        .get(&ev.key, None, None)
        .await
        .expect("get")
        .expect("persisted send event");
      assert_staged_event_value(&event_row, ev);
    }
  }));
}

#[test]
fn zq1_06_no_rule_skips_staging_and_path_miss_stages_zero_events() {
  block_on(Box::pin(async {
    // 1. When has_rules is false, submit completes while skipping stage_in_txn completely.
    let setup_off = setup(plane()).await;
    let emitter_off = RecordingEmitter::default();
    let server_off = MailServer::try_with_parts(
      setup_off.plane,
      MailServerConfig::default(),
      emitter_off.clone(),
    )
    .expect("valid test mail server")
    .with_bucket_resource_id(11);
    let p_off = server_off
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    let mut tx_off = server_off.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "client.example",
      sender: "user@example.com",
      rcpt_li: vec![
        "r1@other.example".to_owned(),
        "r2@another.example".to_owned(),
      ],
      principal: p_off,
      tls_used: true,
    });
    server_off
      .append_chunk(
        &mut tx_off,
        &raw_submit_message("user@example.com", "no-rule"),
      )
      .expect("chunk");
    let _ = server_off
      .commit_tx_at(tx_off, 1_700_000_001_000)
      .await
      .expect("submit without rules");
    assert_eq!(emitter_off.stage_calls(), 0);
    assert!(emitter_off.staged().is_empty());

    // 2. When has_rules is true but the rule path misses, submit persists outboxes and stages 0 events.
    let setup_miss = setup(plane()).await;
    let emitter_miss = RecordingEmitter::with_rules(&["mail/other.example/*#send"]);
    let server_miss = MailServer::try_with_parts(
      setup_miss.plane,
      MailServerConfig::default(),
      emitter_miss.clone(),
    )
    .expect("valid test mail server")
    .with_bucket_resource_id(11);
    let p_miss = server_miss
      .authenticate("mail.example.com", "user@example.com", b"secret-pass")
      .await
      .expect("auth")
      .expect("principal");
    let mut tx_miss = server_miss.begin_submit_tx(SubmitTxReq {
      peer: test_addr(),
      helo: "client.example",
      sender: "user@example.com",
      rcpt_li: vec!["r1@other.example".to_owned()],
      principal: p_miss,
      tls_used: true,
    });
    server_miss
      .append_chunk(
        &mut tx_miss,
        &raw_submit_message("user@example.com", "path-miss"),
      )
      .expect("chunk");
    let _ = server_miss
      .commit_tx_at(tx_miss, 1_700_000_002_000)
      .await
      .expect("submit with rule miss");
    assert_eq!(emitter_miss.stage_calls(), 1);
    assert!(emitter_miss.staged().is_empty());
  }));
}
