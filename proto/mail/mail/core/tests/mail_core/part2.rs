use anydb_spi_kv::KvStore;

use super::*;

#[test]
fn cname_base_dns_read_and_email_binding_work() {
  #[derive(Debug, Clone, RelTable)]
  #[rel_table(
    id = 17,
    name = "dns_record",
    shard_by = "tenant_id",
    pk = "record_id",
    cdc = "row"
  )]
  struct TestDnsRecordRow {
    record_id: u64,
    tenant_id: u64,
    zone_id: u64,
    owner_norm: String,
    rtype: u16,
    ttl: u32,
    rdata_wire: Vec<u8>,
    created_ms: u64,
    updated_ms: u64,
  }
  const DNS_RECORD_SCHEMA: TableSchema = TestDnsRecordRow::SCHEMA;

  block_on(Box::pin(async {
    use anydb_spi_tenant::TenantErr;

    assert_eq!(EngineId::MAIL.get(), 9);
    assert_eq!(
      <MailEngineAdapter as EngineAdapterSpi>::validate_resource_name("mail.example"),
      Ok(())
    );
    assert!(matches!(
      <MailEngineAdapter as EngineAdapterSpi>::validate_resource_name("bad_name"),
      Err(TenantErr::InvalidResourceName(_))
    ));
    assert!(matches!(
      <MailEngineAdapter as EngineAdapterSpi>::parse_config(b""),
      Err(TenantErr::InvalidConfig(_))
    ));
    assert_eq!(
      <MailEngineAdapter as EngineAdapterSpi>::parse_config(b"v1"),
      Ok(b"v1".to_vec())
    );
    let hub = EngineHub::new(MailEngineAdapter);
    assert!(hub.is_registered(EngineId::MAIL));

    let p = plane();
    let t_root = tenant(1);
    let t2 = tenant(2);

    assert!(matches!(
      p.create_cname_base(t2, "platform.cname", SCOPE_PLATFORM_DEFAULT, false, 1)
        .await,
      Err(Error::PermissionDenied)
    ));
    let base = p
      .create_cname_base(
        t_root,
        "cname.example.com",
        SCOPE_PLATFORM_DEFAULT,
        true,
        10,
      )
      .await
      .expect("cname base");
    assert!(!base.ns_verified);
    let verified_base = p
      .set_cname_base_verified(t_root, base.base_id, true, 11)
      .await
      .expect("verify base");
    assert!(verified_base.ns_verified);
    let tenant_base = p
      .create_cname_base(t2, "mail-cname.tenant2.com", SCOPE_TENANT_GLOBAL, false, 12)
      .await
      .expect("tenant cname base");
    assert_eq!(
      p.cname_base_by_name(t2, "mail-cname.tenant2.com")
        .await
        .expect("lookup")
        .expect("exists")
        .base_id,
      tenant_base.base_id
    );
    assert!(
      p.delete_cname_base(t2, tenant_base.base_id)
        .await
        .expect("delete base")
    );

    p.rel().register_static_table(&DNS_RECORD_SCHEMA);
    p.rel().register_table(
      DNS_RECORD_SCHEMA
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
    let cols = DnsRecordCols::from_catalog(p.rel()).expect("dns cols");
    let mut txn = p
      .rel()
      .begin(
        t2,
        DatabaseId::new(1),
        SchemaId::new(1),
        sys_table_id::DNS_RECORD,
      )
      .await
      .expect("begin dns");
    let handle = Handle::from_i64(55);
    let shard = ShardKey::from_u64(t2.get());
    let kv_key = static_row_aad_key(
      sys_table_id::DNS_RECORD,
      shard.as_slice(),
      handle.as_slice(),
    )
    .expect("dns aad key");
    let mut val = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
    let mut b = RowBuilder::new_with_aad(&mut val, aad);
    b.start_row(7);
    b.push_col(cols.record_id, Datum::Uint8(55)).expect("col");
    b.push_col(cols.tenant_id, Datum::Uint8(t2.get()))
      .expect("col");
    b.push_col(cols.zone_id, Datum::Uint8(10)).expect("col");
    b.push_col(cols.owner_norm, Datum::Text("_spf.example.com"))
      .expect("col");
    b.push_col(cols.rtype, Datum::Uint2(16)).expect("col");
    b.push_col(cols.ttl, Datum::Uint4(300)).expect("col");
    b.push_col(cols.rdata_wire, Datum::Bytea(b"v=spf1 -all"))
      .expect("col");
    txn
      .put(
        sys_table_id::DNS_RECORD,
        &shard,
        RowBytes::new(handle.as_slice(), &val),
        PutMode::Insert,
      )
      .await
      .expect("insert dns");
    txn.commit().await.expect("commit dns");

    let recs = read_dns_records_for_owner(p.rel(), &cols, t2, "_spf.example.com", Some(16))
      .await
      .expect("read dns");
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].rdata_wire, b"v=spf1 -all");

    let pool = p
      .create_ip_pool(t_root, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = p
      .create_domain(t2, "example.com", base.base_id, pool.pool_id, 2)
      .await
      .expect("domain");
    p.verify_domain(t2, dom.domain_id, 3)
      .await
      .expect("verify domain");
    let inner = MailEmailBinding::new(p.clone(), t2, 42);
    let account_id = inner
      .create_account(t2, "bot@example.com")
      .await
      .expect("create account");
    assert!(account_id > 0);
    let spec = EmailBindingSpec {
      binding: "MAIL".into(),
      allow_domain_li: vec!["example.com".into()],
      max_send_per_call: 2,
    };
    let adapter = EmailHostAdapter::new(inner, p.store().clone(), t2, vec![spec]).with_max_depth(3);
    let res = adapter
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@example.com".into(),
          to: "rcpt@other.com".into(),
          subject: "hello".into(),
          body: b"body bytes".to_vec(),
          header_li: Vec::new(),
        },
        TriggerCtx::new(9),
      )
      .await
      .expect("send");
    assert_eq!(res.accepted, 1);
    assert_eq!(adapter.sent_count("MAIL"), 1);

    // The adapter persists the loop diagnostic with the executor wall clock, so
    // outside a hio runtime it refuses the send instead of inventing a time.
    let mut loop_ctx = TriggerCtx::new(99);
    loop_ctx.hop_depth = 3;
    let err = adapter
      .send_email(
        "MAIL",
        OutboundEmailReq {
          from: "bot@example.com".into(),
          to: "rcpt@other.com".into(),
          subject: "loop".into(),
          body: b"loop".to_vec(),
          header_li: Vec::new(),
        },
        loop_ctx,
      )
      .await;
    assert!(matches!(err, Err(WorkerErr::InvalidState(_))));
    let _ = TriggerErrorRecord::TABLE;

    // IF74: Both MailEmailBinding and EmailHostAdapter enforce tenant & allowlist on create_account.
    use core::cell::Cell;
    use std::rc::Rc;
    struct CountingEmailBackend {
      calls: Rc<Cell<usize>>,
    }
    impl EmailBinding for CountingEmailBackend {
      async fn send_email(
        &self,
        _binding: &str,
        _req: OutboundEmailReq,
        _ctx: TriggerCtx,
      ) -> anydb_spi_worker::WorkerResult<anydb_spi_worker::OutboundEmailRes> {
        Err(WorkerErr::EmailDenied(Box::from("unused")))
      }
      async fn read_email_raw(
        &self,
        _blob: &anydb_spi_worker::EmailBlobRef,
        _offset: u64,
        _len: usize,
      ) -> anydb_spi_worker::WorkerResult<Vec<u8>> {
        Err(WorkerErr::EmailDenied(Box::from("unused")))
      }
      async fn create_account(
        &self,
        _tenant_id: TenantId,
        _address: &str,
      ) -> anydb_spi_worker::WorkerResult<u64> {
        let next = self.calls.get().saturating_add(1);
        self.calls.set(next);
        Ok(900 + next as u64)
      }
    }

    let other_tenant = TenantId::new(99).expect("other");
    let inner2 = MailEmailBinding::new(p.clone(), t2, 42);
    assert!(matches!(
      inner2.create_account(other_tenant, "x@example.com").await,
      Err(WorkerErr::EmailDenied(_))
    ));

    let calls = Rc::new(Cell::new(0));
    let counting = CountingEmailBackend {
      calls: Rc::clone(&calls),
    };
    let host_adapter = EmailHostAdapter::new(
      counting,
      p.store().clone(),
      t2,
      vec![EmailBindingSpec {
        binding: "MAIL".into(),
        allow_domain_li: vec!["example.com".into()],
        max_send_per_call: 2,
      }],
    );
    assert!(matches!(
      host_adapter
        .create_account(other_tenant, "bot2@example.com")
        .await,
      Err(WorkerErr::EmailDenied(_))
    ));
    assert!(matches!(
      host_adapter.create_account(t2, "bot2@evil.com").await,
      Err(WorkerErr::EmailDenied(_))
    ));
    assert_eq!(calls.get(), 0);
    let created = host_adapter
      .create_account(t2, "bot2@example.com")
      .await
      .expect("allowed create_account");
    assert_eq!(created, 901);
    assert_eq!(calls.get(), 1);
  }));
}

#[test]
fn if113_concurrent_quota_uid_atomic_delete_and_narrow_attachment_scan() {
  use core::{cell::Cell, future::poll_fn};
  use std::rc::Rc;

  use anydb_mail_core::{AccountRecord, AttachmentRecord, OutboundMessageInput};
  use anydb_spi_kv::{KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp};
  use anydb_spi_obj::{
    DeleteCond, ListPage, ListPageReq, ObjData, ObjMeta, ObjResult, PutCond, RangeSpec,
  };
  use anydb_spi_rel::{RelKey, RelRow, RelTable};
  use anydb_spi_type::Epoch;

  #[derive(Clone)]
  struct SyncObjStore {
    inner: MemObjStore,
    barrier_cnt: Rc<Cell<usize>>,
  }

  impl ObjStore for SyncObjStore {
    async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
      let meta = self.inner.put(key, data, cond).await?;
      let rem = self.barrier_cnt.get();
      if rem > 0 {
        self.barrier_cnt.set(rem - 1);
        let barrier = Rc::clone(&self.barrier_cnt);
        poll_fn(move |cx| {
          if barrier.get() == 0 {
            Poll::Ready(())
          } else {
            cx.waker().wake_by_ref();
            Poll::Pending
          }
        })
        .await;
      }
      Ok(meta)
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

  async fn join2<A, B, F1: Future<Output = A>, F2: Future<Output = B>>(f1: F1, f2: F2) -> (A, B) {
    let mut f1 = Box::pin(f1);
    let mut f2 = Box::pin(f2);
    let mut r1: Option<A> = None;
    let mut r2: Option<B> = None;
    poll_fn(move |cx| {
      if r1.is_none()
        && let Poll::Ready(v) = f1.as_mut().poll(cx)
      {
        r1 = Some(v);
      }
      if r2.is_none()
        && let Poll::Ready(v) = f2.as_mut().poll(cx)
      {
        r2 = Some(v);
      }
      if r1.is_some() && r2.is_some() {
        Poll::Ready((r1.take().expect("r1"), r2.take().expect("r2")))
      } else {
        Poll::Pending
      }
    })
    .await
  }

  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let barrier_cnt = Rc::new(Cell::new(0));
    let obj = SyncObjStore {
      inner: MemObjStore::new(),
      barrier_cnt: Rc::clone(&barrier_cnt),
    };
    let plane = MailPlane::new(kv.clone(), obj).expect("plane");
    let tid = tenant(1);
    let (domain, _) = plane
      .create_domain(tid, "concurrent.example", 1, 1, 1)
      .await
      .expect("domain");

    // 1. Concurrent inbound with quota enough for only 1 message -> at most 1 succeeds.
    let raw1 = raw_mail("m1", b"body-one");
    let raw2 = raw_mail("m2", b"body-two");
    let one_quota = raw1.len().max(raw2.len()) as u64 + 10;
    let acct_tight = plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "tight",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: one_quota,
        now_ms: 1,
      })
      .await
      .expect("tight account");
    let rcpt = vec!["tight@concurrent.example".to_owned()];
    let in1 = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "s@remote.example",
      envelope_to_li: &rcpt,
      rfc_message_id: "<m1@remote>",
      subject: "m1",
      snippet: "b1",
      auth_result_mask: 0,
      raw_eml: &raw1,
      now_ms: 10,
    };
    let in2 = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "s@remote.example",
      envelope_to_li: &rcpt,
      rfc_message_id: "<m2@remote>",
      subject: "m2",
      snippet: "b2",
      auth_result_mask: 0,
      raw_eml: &raw2,
      now_ms: 10,
    };
    barrier_cnt.set(2);
    let (res1, res2) = join2(
      plane.store_inbound_message(tid, acct_tight.account_id, &in1, &[]),
      plane.store_inbound_message(tid, acct_tight.account_id, &in2, &[]),
    )
    .await;
    let (winner, loser) = match (res1, res2) {
      (Ok(w), Err(e)) | (Err(e), Ok(w)) => (w, e),
      other => panic!("expected exactly one winner and one QuotaExceeded, got {other:?}"),
    };
    assert!(matches!(loser, Error::QuotaExceeded));
    let acct_after_tight = plane
      .get_account(tid, acct_tight.account_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(acct_after_tight.storage_used_byte, winner.storage_size_byte);
    assert_eq!(
      plane
        .get_folder(tid, acct_tight.account_id, FOLDER_INBOX)
        .await
        .expect("inbox")
        .expect("exists")
        .next_uid,
      2
    );

    // 2. Concurrent outbound when quota is sufficient -> distinct UIDs and exact sum usage.
    let acct_wide = plane
      .create_account(&anydb_mail_core::CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "wide",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 1024 * 1024,
        now_ms: 2,
      })
      .await
      .expect("wide account");
    let out1_req = OutboundMessageInput {
      envelope_from: "wide@concurrent.example",
      envelope_to_li: &rcpt,
      rcpt_domain: "concurrent.example",
      raw_eml: &raw1,
      rfc_message_id: Some("<o1@c>"),
      subject: Some("o1"),
      bucket_resource_id: 1,
      trace_id: 11,
      hop_depth: 1,
      now_ms: 20,
    };
    let out2_req = OutboundMessageInput {
      envelope_from: "wide@concurrent.example",
      envelope_to_li: &rcpt,
      rcpt_domain: "concurrent.example",
      raw_eml: &raw2,
      rfc_message_id: Some("<o2@c>"),
      subject: Some("o2"),
      bucket_resource_id: 1,
      trace_id: 12,
      hop_depth: 1,
      now_ms: 20,
    };
    barrier_cnt.set(2);
    let (o_res1, o_res2) = join2(
      plane.store_outbound_message(tid, acct_wide.account_id, &out1_req),
      plane.store_outbound_message(tid, acct_wide.account_id, &out2_req),
    )
    .await;
    let (m1, _) = o_res1.expect("outbound 1");
    let (m2, _) = o_res2.expect("outbound 2");
    assert_ne!(m1.mailbox_uid, m2.mailbox_uid);
    assert_eq!(m1.mailbox_uid.min(m2.mailbox_uid), 1);
    assert_eq!(m1.mailbox_uid.max(m2.mailbox_uid), 2);
    let acct_after_wide = plane
      .get_account(tid, acct_wide.account_id)
      .await
      .expect("get")
      .expect("exists");
    assert_eq!(
      acct_after_wide.storage_used_byte,
      (raw1.len() + raw2.len()) as u64
    );
    assert_eq!(
      plane
        .get_folder(tid, acct_wide.account_id, FOLDER_SENT)
        .await
        .expect("sent")
        .expect("exists")
        .next_uid,
      3
    );

    // 3. Delete commit failure preserves message + quota; retry deducts once; attachment scan is narrow.
    let att_data1 = vec![0x11u8; 512];
    let att_data2 = vec![0x22u8; 768];
    let msg_a = plane
      .store_inbound_message(
        tid,
        acct_wide.account_id,
        &in1,
        &[AttachmentInput {
          file_name: "a1.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &att_data1,
        }],
      )
      .await
      .expect("msg_a");
    let msg_b = plane
      .store_inbound_message(
        tid,
        acct_wide.account_id,
        &in2,
        &[AttachmentInput {
          file_name: "a2.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &att_data2,
        }],
      )
      .await
      .expect("msg_b");
    let before_del_used = plane
      .get_account(tid, acct_wide.account_id)
      .await
      .expect("get")
      .expect("exists")
      .storage_used_byte;

    // Lock AccountRecord key in another txn so delete_message commit fails with KeyLocked.
    let acct_table = plane
      .rel()
      .table_handle(AccountRecord::TABLE)
      .expect("acct table");
    let acct_pk = acct_after_wide.key();
    let acct_kv_key = acct_table
      .row_key(&acct_pk.shard_key(), &acct_pk.to_handle())
      .expect("acct kv key")
      .into_vec();
    let mut lock_txn = KvStore::begin(&kv, None).await.expect("begin");
    lock_txn
      .lock_keys(
        &[acct_kv_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .expect("lock acct");
    assert!(matches!(
      plane
        .delete_message(tid, acct_wide.account_id, msg_a.message_id)
        .await,
      Err(Error::Kv(_) | Error::Rel(_))
    ));
    lock_txn.rollback().await.expect("unlock");
    let surviving_msg = plane
      .get_message(tid, acct_wide.account_id, msg_a.message_id)
      .await
      .expect("get")
      .expect("msg_a must survive locked delete");
    assert_eq!(surviving_msg.message_id, msg_a.message_id);
    assert_eq!(surviving_msg.storage_size_byte, msg_a.storage_size_byte);
    assert_eq!(
      plane
        .get_account(tid, acct_wide.account_id)
        .await
        .expect("get")
        .expect("exists")
        .storage_used_byte,
      before_del_used
    );

    // Corrupt msg_b's attachment row bytes temporarily; deleting msg_a must NOT scan msg_b's row.
    let att_b = plane
      .get_attachment(tid, acct_wide.account_id, msg_b.message_id, 0)
      .await
      .expect("get att_b")
      .expect("att_b exists");
    let att_table = plane
      .rel()
      .table_handle(AttachmentRecord::TABLE)
      .expect("att table");
    let att_b_pk = att_b.key();
    let att_b_kv_key = att_table
      .row_key(&att_b_pk.shard_key(), &att_b_pk.to_handle())
      .expect("att_b kv key")
      .into_vec();
    let orig_att_b_raw = KvStore::get(&kv, &att_b_kv_key, None, None)
      .await
      .expect("get raw")
      .expect("raw exists");
    let fence = KvStore::shard_fence(&kv, &att_b_kv_key).expect("fence");
    KvStore::write_batch(
      &kv,
      &[fence],
      &[WriteItem {
        key: att_b_kv_key.clone(),
        op: WriteOp::Put(b"corrupt-other-msg".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("corrupt att_b");

    assert!(
      plane
        .delete_message(tid, acct_wide.account_id, msg_a.message_id)
        .await
        .expect("retry delete must succeed without touching msg_b attachment")
    );
    assert!(
      !plane
        .delete_message(tid, acct_wide.account_id, msg_a.message_id)
        .await
        .expect("second delete is no-op")
    );
    assert_eq!(
      plane
        .get_account(tid, acct_wide.account_id)
        .await
        .expect("get")
        .expect("exists")
        .storage_used_byte,
      before_del_used - msg_a.storage_size_byte
    );

    // Restore att_b and verify msg_b's attachment is intact.
    KvStore::write_batch(
      &kv,
      &[fence],
      &[WriteItem {
        key: att_b_kv_key,
        op: WriteOp::Put(orig_att_b_raw),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("restore att_b");
    let intact_att = plane
      .get_attachment(tid, acct_wide.account_id, msg_b.message_id, 0)
      .await
      .expect("other attachment")
      .expect("msg_b attachment must remain intact");
    assert_eq!(intact_att.file_name, "a2.bin");
    assert_eq!(intact_att.size_byte, att_data2.len() as u64);
  }));
}

#[test]
fn gv10_36_create_cname_base_rejects_unknown_scope_values() {
  block_on(Box::pin(async {
    let p = plane();
    let t_root = tenant(1);
    for invalid_scope in [3_u8, 4, 128, u8::MAX] {
      assert!(
        matches!(
          p.create_cname_base(t_root, "bad-scope.example", invalid_scope, false, 1)
            .await,
          Err(Error::InvalidArgument(_))
        ),
        "unknown scope {invalid_scope} must fail closed"
      );
      assert!(
        p.cname_base_by_name(t_root, "bad-scope.example")
          .await
          .expect("lookup")
          .is_none()
      );
    }
  }));
}
