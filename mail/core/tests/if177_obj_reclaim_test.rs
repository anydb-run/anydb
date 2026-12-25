//! Integration tests for crash-safe mail object reclamation (`IF177`).

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  hint::spin_loop,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mail_core::{
  AttachmentInput, CreateAccountReq, Error, InboundMessageInput, MailEmailBinding, MailPlane,
  OUTBOX_DELIVERED, ObjBlobRef, OutboundMessageInput, ReclaimReport, attachment_object_key,
  blob_ref, placement_for_size, raw_object_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::{OUTBOX_SCHEMA, OutboxEntry, OutboxEnvelope};
use anydb_spi_kv::{KeyRange, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_rel::{PutMode, RelKey, RelRow, RelStaticTable, RelTxn, RowBytes};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DatabaseId, EngineId, Epoch, SchemaId, TenantId};
use anydb_spi_worker::{EmailBinding, EmailBlobRef};
use anydb_store::KvRelEngine;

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

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn raw_mail(subject: &str, body: &[u8]) -> Vec<u8> {
  let mut out = format!(
    "From: sender@example.com\r\nTo: user@example.com\r\nSubject: {subject}\r\nMessage-ID: <{subject}@example.com>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain\r\n\r\n"
  )
  .into_bytes();
  out.extend_from_slice(body);
  out
}

#[derive(Clone, Default)]
struct FaultObjCtrl {
  put_cnt: Cell<usize>,
  fail_put_at: Cell<Option<usize>>,
  pause_on_put_at: Cell<Option<usize>>,
}

#[derive(Clone)]
struct FaultObjStore {
  inner: MemObjStore,
  ctrl: Rc<FaultObjCtrl>,
}

impl FaultObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      ctrl: Rc::new(FaultObjCtrl::default()),
    }
  }
}

impl ObjStore for FaultObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let call_idx = self.ctrl.put_cnt.get() + 1;
    self.ctrl.put_cnt.set(call_idx);
    if self.ctrl.fail_put_at.get() == Some(call_idx) {
      return Err(ObjErr::Backend(Box::from("injected object put failure")));
    }
    let meta = self.inner.put(key, data, cond).await?;
    poll_fn(|_cx| {
      if self.ctrl.pause_on_put_at.get() == Some(call_idx) {
        Poll::Pending
      } else {
        Poll::Ready(())
      }
    })
    .await;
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

#[derive(Debug, Clone, icode::Encode, icode::Decode)]
struct MailEventPayloadMirror {
  message_id: u64,
  outbox_id: u64,
  account_id: u64,
  raw_blob_ref: ObjBlobRef,
  total_size_byte: u64,
  trace_id: u64,
  hop_depth: u8,
}

async fn count_tenant_objects(obj: &MemObjStore, tenant_id: TenantId) -> usize {
  obj
    .list_page(&ListPageReq {
      prefix: Box::from(format!("mail/{}/", tenant_id.get())),
      start_after: None,
      limit: 1024,
    })
    .await
    .expect("list objects")
    .item_li
    .len()
}

async fn count_msg_objects(
  obj: &MemObjStore,
  tenant_id: TenantId,
  account_id: u64,
  msg_id: u64,
) -> usize {
  obj
    .list_page(&ListPageReq {
      prefix: Box::from(format!("mail/{}/{account_id}/{msg_id}/", tenant_id.get())),
      start_after: None,
      limit: 128,
    })
    .await
    .expect("list message objects")
    .item_li
    .len()
}

fn reclaim_prefix_for(tenant_id: TenantId) -> Vec<u8> {
  let mut out = Vec::with_capacity(19);
  out.push(b's');
  out.push(8);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&sys_table_id::MAIL_MESSAGE.get().to_be_bytes());
  out.push(b'g');
  out
}

#[test]
fn if177_reclaim_covers_body_only_second_attachment_fail_cancel_and_lost_ack_restart() {
  block_on(async {
    let tid = tenant(1);
    let kv = MemKvStore::new();
    let raw_obj = MemObjStore::new();
    let fault_obj = FaultObjStore::new(raw_obj.clone());

    let plane = MailPlane::new(kv.clone(), fault_obj.clone()).expect("plane");
    let (domain, _) = plane
      .create_domain(tid, "reclaim.example", 1, 1, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 2,
      })
      .await
      .expect("account");

    let rcpt_li = vec!["alice@reclaim.example".to_owned()];

    // Seed an unrelated committed message that must never be touched by reclamation.
    let other_raw = raw_mail("other", b"keep-me");
    let other_att = vec![0x42u8; 256];
    let other_msg = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@remote.example",
          envelope_to_li: &rcpt_li,
          rfc_message_id: "<other@remote>",
          subject: "other",
          snippet: "keep-me",
          auth_result_mask: 0,
          raw_eml: &other_raw,
          now_ms: 10,
        },
        &[AttachmentInput {
          file_name: "keep.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &other_att,
        }],
      )
      .await
      .expect("store other message");
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 2);

    // Case 1: Crash/restart right after writing raw.eml (before attachment put / catalog commit).
    let raw_1 = raw_mail("case1-body-only", b"body-1");
    let att_1a = vec![0x11u8; 128];
    let att_1b = vec![0x22u8; 128];
    fault_obj.ctrl.put_cnt.set(0);
    fault_obj.ctrl.pause_on_put_at.set(Some(1));
    let in_1 = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "s@remote.example",
      envelope_to_li: &rcpt_li,
      rfc_message_id: "<c1@remote>",
      subject: "case1",
      snippet: "body-1",
      auth_result_mask: 0,
      raw_eml: &raw_1,
      now_ms: 20,
    };
    let att_li_1 = [
      AttachmentInput {
        file_name: "a.bin",
        content_type_code: 3,
        content_type_raw: None,
        disposition: 2,
        data: &att_1a,
      },
      AttachmentInput {
        file_name: "b.bin",
        content_type_code: 3,
        content_type_raw: None,
        disposition: 2,
        data: &att_1b,
      },
    ];
    {
      let mut fut =
        core::pin::pin!(plane.store_inbound_message(tid, acct.account_id, &in_1, &att_li_1));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(Pin::as_mut(&mut fut).poll(&mut cx), Poll::Pending));
    }
    fault_obj.ctrl.pause_on_put_at.set(None);
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 3);

    // Simulate process restart and run reclamation.
    let restarted_1 = MailPlane::new(kv.clone(), raw_obj.clone()).expect("restart 1");
    let rep_1 = restarted_1
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim 1");
    assert_eq!(rep_1.deleted_obj_cnt, 1);
    assert_eq!(rep_1.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 2);

    // Case 2: Second attachment put fails after raw.eml and first attachment succeeded.
    fault_obj.ctrl.put_cnt.set(0);
    fault_obj.ctrl.fail_put_at.set(Some(3));
    let err_2 = plane
      .store_inbound_message(tid, acct.account_id, &in_1, &att_li_1)
      .await
      .expect_err("second attachment must fail");
    assert!(matches!(err_2, Error::Obj(_)));
    fault_obj.ctrl.fail_put_at.set(None);
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 4);

    let restarted_2 = MailPlane::new(kv.clone(), raw_obj.clone()).expect("restart 2");
    let rep_2 = restarted_2
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim 2");
    assert_eq!(rep_2.deleted_obj_cnt, 2);
    assert_eq!(rep_2.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 2);

    // Case 3: Catalog stage/commit cancelled before commit (inbound & outbound).
    let paused_stage = Rc::new(Cell::new(false));
    let paused_chk = Rc::clone(&paused_stage);
    let _cancel_res = plane
      .store_inbound_message_with(tid, acct.account_id, &in_1, &att_li_1, |_, _| {
        paused_chk.set(true);
        Err::<(), Error>(Error::Conflict)
      })
      .await
      .expect_err("cancelled catalog stage must fail");
    assert!(paused_stage.get());
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 5);

    let out_req = OutboundMessageInput {
      envelope_from: "alice@reclaim.example",
      envelope_to_li: &rcpt_li,
      rcpt_domain: "reclaim.example",
      raw_eml: &raw_1,
      rfc_message_id: Some("<out-cancel@reclaim>"),
      subject: Some("out-cancel"),
      bucket_resource_id: 1,
      trace_id: 77,
      hop_depth: 1,
      now_ms: 30,
    };
    let _out_cancel = plane
      .store_outbound_message_with(tid, acct.account_id, &out_req, |_, _, _| {
        Err::<(), Error>(Error::Conflict)
      })
      .await
      .expect_err("cancelled outbound stage must fail");
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 6);

    let restarted_3 = MailPlane::new(kv.clone(), raw_obj.clone()).expect("restart 3");
    let rep_3 = restarted_3
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim 3");
    assert_eq!(rep_3.deleted_obj_cnt, 4);
    assert_eq!(rep_3.resolved_entry_cnt, 2);
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 2);

    // Case 4: Catalog commit succeeds on KV, but post-commit ack/cleanup is interrupted before queue removal.
    let raw_ack = raw_mail("lost-ack", b"committed-body");
    let att_ack = vec![0x77u8; 64];
    let in_ack = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "s@remote.example",
      envelope_to_li: &rcpt_li,
      rfc_message_id: "<ack@remote>",
      subject: "lost-ack",
      snippet: "committed-body",
      auth_result_mask: 0,
      raw_eml: &raw_ack,
      now_ms: 40,
    };
    let att_li_ack = [AttachmentInput {
      file_name: "ack.bin",
      content_type_code: 3,
      content_type_raw: None,
      disposition: 2,
      data: &att_ack,
    }];
    // Pause after writing attachment so we can lock the pending-publish queue key across commit.
    fault_obj.ctrl.put_cnt.set(0);
    fault_obj.ctrl.pause_on_put_at.set(Some(2));
    let mut fut_ack =
      Box::pin(plane.store_inbound_message(tid, acct.account_id, &in_ack, &att_li_ack));
    let mut cx_ack = Context::from_waker(Waker::noop());
    assert!(matches!(fut_ack.as_mut().poll(&mut cx_ack), Poll::Pending));
    fault_obj.ctrl.pause_on_put_at.set(None);

    let g_prefix = reclaim_prefix_for(tid);
    let g_end = ordkey::prefix_end(&g_prefix).expect("end");
    let g_pairs = kv
      .scan(
        &KeyRange::forward(g_prefix.clone(), g_end.clone(), 16),
        None,
        None,
      )
      .await
      .expect("scan reclaim");
    assert_eq!(g_pairs.len(), 1);
    let pending_key = g_pairs[0].key.clone();

    let mut lock_txn = kv.begin(None).await.expect("begin lock");
    lock_txn
      .lock_keys(
        &[pending_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
      .expect("lock pending_key");

    // Drive store_inbound_message to completion: catalog commits, while post-commit queue delete sees lock conflict.
    let committed_msg = fut_ack.await.expect("catalog commit succeeds");
    lock_txn.rollback().await.expect("release lock");

    // Queue entry still exists on disk alongside committed MessageRecord (simulating lost ack / crash before cleanup).
    assert_eq!(
      kv.scan(
        &KeyRange::forward(g_prefix.clone(), g_end.clone(), 16),
        None,
        None
      )
      .await
      .expect("scan reclaim")
      .len(),
      1
    );
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 4);

    // Restart and reclaim: MUST preserve the committed message & attachment and only clear the queue entry.
    let restarted_4 = MailPlane::new(kv.clone(), raw_obj.clone()).expect("restart 4");
    let rep_4 = restarted_4
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim after lost ack");
    assert_eq!(rep_4.deleted_obj_cnt, 0);
    assert_eq!(rep_4.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 4);
    assert!(
      kv.scan(&KeyRange::forward(g_prefix, g_end, 16), None, None)
        .await
        .expect("scan empty")
        .is_empty()
    );

    assert_eq!(
      restarted_4
        .read_message_raw(tid, acct.account_id, committed_msg.message_id)
        .await
        .expect("read committed lost-ack raw"),
      raw_ack
    );
    assert_eq!(
      restarted_4
        .read_attachment(tid, acct.account_id, committed_msg.message_id, 0)
        .await
        .expect("read committed lost-ack att"),
      att_ack
    );
    assert_eq!(
      restarted_4
        .read_message_raw(tid, acct.account_id, other_msg.message_id)
        .await
        .expect("read other raw"),
      other_raw
    );
    assert_eq!(
      restarted_4
        .read_attachment(tid, acct.account_id, other_msg.message_id, 0)
        .await
        .expect("read other att"),
      other_att
    );
    assert_eq!(
      restarted_4
        .reclaim_unreferenced_objects(tid)
        .await
        .expect("repeat reclaim"),
      ReclaimReport::default()
    );
  });
}

#[test]
fn if177_deleted_message_keeps_raw_until_outbox_and_event_refs_release() {
  block_on(async {
    let tid = tenant(7);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("plane");
    let (domain, _) = plane
      .create_domain(tid, "ref.example", 1, 1, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "bob",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 2,
      })
      .await
      .expect("account");

    let rcpt_li = vec!["bob@ref.example".to_owned()];

    // Seed an unrelated message with an attachment to verify selective reclamation.
    let keep_raw = raw_mail("keep", b"keep-body");
    let keep_att = vec![0x99u8; 256];
    let keep_msg = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@remote.example",
          envelope_to_li: &rcpt_li,
          rfc_message_id: "<keep@remote>",
          subject: "keep",
          snippet: "keep",
          auth_result_mask: 0,
          raw_eml: &keep_raw,
          now_ms: 5,
        },
        &[AttachmentInput {
          file_name: "k.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &keep_att,
        }],
      )
      .await
      .expect("store keep msg");

    // Store an outbound message AND stage a trigger event row (Table 99 OUTBOX) referencing it.
    let out_raw = raw_mail("outbound-ref", b"important-outbound-payload");
    let (out_msg, mut outbox) = plane
      .store_outbound_message(
        tid,
        acct.account_id,
        &OutboundMessageInput {
          envelope_from: "bob@ref.example",
          envelope_to_li: &rcpt_li,
          rcpt_domain: "ref.example",
          raw_eml: &out_raw,
          rfc_message_id: Some("<outref@ref>"),
          subject: Some("outbound-ref"),
          bucket_resource_id: 1,
          trace_id: 55,
          hop_depth: 1,
          now_ms: 10,
        },
      )
      .await
      .expect("store outbound");

    let rel = KvRelEngine::new(kv.clone());
    rel.register_static_table(&OUTBOX_SCHEMA);
    rel.register_table(anydb_mail_core::schema_to_table_meta(&OUTBOX_SCHEMA));
    let out_key_text = raw_object_key(tid.get(), acct.account_id, out_msg.message_id);
    let out_blob_ref = blob_ref(
      1,
      &out_key_text,
      &out_raw,
      placement_for_size(out_raw.len()),
    );
    let ev_payload = MailEventPayloadMirror {
      message_id: out_msg.message_id,
      outbox_id: outbox.outbox_id,
      account_id: acct.account_id,
      raw_blob_ref: out_blob_ref,
      total_size_byte: out_raw.len() as u64,
      trace_id: 55,
      hop_depth: 1,
    };
    let ev_entry = OutboxEntry {
      next_attempt_ms: 10,
      event_id: 9001,
      tenant_id: tid.get(),
      rule_id: 1,
      hop_depth: 1,
      attempt: 1,
      payload: Vec::new(),
      truncated: false,
      enqueued_ms: 10,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&OutboxEnvelope {
      origin_tenant_id: tid.get(),
      runner_tenant_id: tid.get(),
      engine_id: EngineId::MAIL.get(),
      source_path: String::from("mail/ref.example/bob"),
      event_kind: String::from("send"),
      commit_ts: 10,
      trace_id: 55,
      inline_payload: icode::encode(&ev_payload),
      locator: Vec::new(),
      target_module: String::from("ops"),
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: 3,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });
    {
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          sys_table_id::OUTBOX,
        )
        .await
        .expect("begin outbox");
      let key = ev_entry.key();
      let mut enc = Vec::new();
      let mut builder = anydb_spi_rel::RowBuilder::new(&mut enc);
      ev_entry.encode(&mut builder).expect("encode outbox");
      txn
        .put(
          sys_table_id::OUTBOX,
          &key.shard_key(),
          RowBytes::new(key.to_handle().as_slice(), &enc),
          PutMode::Insert,
        )
        .await
        .expect("put event");
      txn.commit().await.expect("commit event");
    }

    // Store and delete an inbound message with an attachment (no outbox/event refs).
    let del_raw = raw_mail("del-att", b"delete-with-att");
    let del_att = vec![0x55u8; 128];
    let del_msg = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@remote.example",
          envelope_to_li: &rcpt_li,
          rfc_message_id: "<del@remote>",
          subject: "del-att",
          snippet: "del",
          auth_result_mask: 0,
          raw_eml: &del_raw,
          now_ms: 15,
        },
        &[AttachmentInput {
          file_name: "d.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &del_att,
        }],
      )
      .await
      .expect("store del_msg");
    assert!(
      plane
        .delete_message(tid, acct.account_id, del_msg.message_id)
        .await
        .expect("delete del_msg")
    );
    assert_eq!(
      count_msg_objects(&obj, tid, acct.account_id, del_msg.message_id).await,
      2
    );
    let rep_del = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim del_msg");
    assert_eq!(rep_del.deleted_obj_cnt, 2);
    assert_eq!(
      count_msg_objects(&obj, tid, acct.account_id, del_msg.message_id).await,
      0
    );
    assert!(matches!(
      obj
        .head(
          &ObjKey::parse(&attachment_object_key(
            tid.get(),
            acct.account_id,
            del_msg.message_id,
            0
          ))
          .expect("k")
        )
        .await,
      Err(ObjErr::NotFound)
    ));

    // Delete out_msg while BOTH mail_outbox and Table 99 event reference its raw body.
    assert!(
      plane
        .delete_message(tid, acct.account_id, out_msg.message_id)
        .await
        .expect("delete out_msg")
    );
    let rep_while_both = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim 1");
    assert_eq!(rep_while_both.deleted_obj_cnt, 0);
    assert_eq!(rep_while_both.deferred_entry_cnt, 1);

    let email_binding = MailEmailBinding::new(plane.clone(), tid, 1);
    let worker_blob = EmailBlobRef {
      tenant_id: tid,
      account_id: acct.account_id,
      message_id: out_msg.message_id,
      object_key: Box::from(out_key_text.as_str()),
      len: out_raw.len() as u64,
    };
    assert_eq!(
      plane
        .read_outbox_raw(tid, outbox.outbox_id)
        .await
        .expect("read via outbox"),
      out_raw
    );
    assert_eq!(
      email_binding
        .read_email_raw(&worker_blob, 0, out_raw.len())
        .await
        .expect("read via email binding while outbox+event exist"),
      out_raw
    );

    // Complete mail_outbox, leaving ONLY the Table 99 trigger event reference.
    outbox.state = OUTBOX_DELIVERED;
    plane
      .put_outbox(tid, &outbox)
      .await
      .expect("mark outbox delivered");
    let rep_while_event = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim 2");
    assert_eq!(rep_while_event.deleted_obj_cnt, 0);
    assert_eq!(rep_while_event.deferred_entry_cnt, 1);
    assert_eq!(
      email_binding
        .read_email_raw(&worker_blob, 0, out_raw.len())
        .await
        .expect("read via email binding while event remains"),
      out_raw
    );

    // Release the final event reference by removing the Table 99 outbox row.
    {
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          sys_table_id::OUTBOX,
        )
        .await
        .expect("begin remove event");
      OutboxEntry::remove(&mut txn, &ev_entry.key())
        .await
        .expect("remove event");
      txn.commit().await.expect("commit remove event");
    }

    let rep_final = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim final");
    assert_eq!(rep_final.deleted_obj_cnt, 1);
    assert_eq!(rep_final.resolved_entry_cnt, 1);
    assert_eq!(
      count_msg_objects(&obj, tid, acct.account_id, out_msg.message_id).await,
      0
    );
    assert!(matches!(
      email_binding
        .read_email_raw(&worker_blob, 0, out_raw.len())
        .await,
      Err(anydb_spi_worker::WorkerErr::Db(_))
    ));

    // Repeated reclamation must not delete other mail objects.
    assert_eq!(
      plane
        .reclaim_unreferenced_objects(tid)
        .await
        .expect("repeat"),
      ReclaimReport::default()
    );
    assert_eq!(
      plane
        .read_message_raw(tid, acct.account_id, keep_msg.message_id)
        .await
        .expect("keep raw intact"),
      keep_raw
    );
    assert_eq!(
      plane
        .read_attachment(tid, acct.account_id, keep_msg.message_id, 0)
        .await
        .expect("keep att intact"),
      keep_att
    );
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);
  });
}

#[test]
fn ml18_forward_and_worker_unique_object_keys_reclaim_and_raw_reads() {
  block_on(async {
    use anydb_mail_core::{OutboxReq, forward_object_key, worker_object_key};

    let tid = tenant(42);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("plane");
    let (domain, _) = plane
      .create_domain(tid, "fwd.example", 1, 1, 1)
      .await
      .expect("domain");
    let rel = KvRelEngine::new(kv.clone());
    rel.register_static_table(&OUTBOX_SCHEMA);
    rel.register_table(anydb_mail_core::schema_to_table_meta(&OUTBOX_SCHEMA));

    // 1. Two distinct forward tasks produce distinct unique object keys (even for identical bytes).
    let raw_a = raw_mail("fwd-a", b"shared-payload");
    let raw_b = raw_mail("fwd-b", b"shared-payload");
    let outbox_a_id = plane.alloc_id("mail_outbox_id").await.expect("id a");
    let outbox_b_id = plane.alloc_id("mail_outbox_id").await.expect("id b");
    let key_a_text = forward_object_key(tid.get(), outbox_a_id);
    let key_b_text = forward_object_key(tid.get(), outbox_b_id);
    assert_ne!(key_a_text, key_b_text);

    let key_a = ObjKey::parse(&key_a_text).expect("key a");
    let key_b = ObjKey::parse(&key_b_text).expect("key b");
    obj
      .put(&key_a, &raw_a, PutCond::if_absent())
      .await
      .expect("put fwd a");
    obj
      .put(&key_b, &raw_b, PutCond::if_absent())
      .await
      .expect("put fwd b");

    let rcpt = vec!["dest@remote.example".to_owned()];
    let mut outbox_a = plane
      .create_outbox(&OutboxReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "bounce@fwd.example",
        rcpt_domain: "remote.example",
        rcpt_to_li: &rcpt,
        raw_blob_ref: blob_ref(1, &key_a_text, &raw_a, placement_for_size(raw_a.len())),
        trace_id: 10,
        hop_depth: 1,
        now_ms: 10,
      })
      .await
      .expect("create outbox a");
    // Ensure outbox record matches allocated outbox_a_id or store explicit forward outbox with key_a.
    outbox_a.raw_blob_raw = icode::encode(&blob_ref(
      1,
      &key_a_text,
      &raw_a,
      placement_for_size(raw_a.len()),
    ));
    plane
      .put_outbox(tid, &outbox_a)
      .await
      .expect("put outbox a");

    // Register forward reclaim keyed by `outbox_a.outbox_id`: overwrite key_a to `outbox_a.outbox_id`
    // if `create_outbox` allocated a fresh id, and verify `read_outbox_raw` + deferred reclaim.
    let fwd_id = outbox_a.outbox_id;
    let fwd_key_text = forward_object_key(tid.get(), fwd_id);
    let fwd_key = ObjKey::parse(&fwd_key_text).expect("fwd key");
    obj
      .put(&fwd_key, &raw_a, PutCond::if_absent())
      .await
      .expect("put canonical fwd key");
    outbox_a.raw_blob_raw = icode::encode(&blob_ref(
      1,
      &fwd_key_text,
      &raw_a,
      placement_for_size(raw_a.len()),
    ));
    plane
      .put_outbox(tid, &outbox_a)
      .await
      .expect("update outbox a");
    plane
      .register_forward_reclaim(tid, fwd_id, 20)
      .await
      .expect("register forward reclaim");

    assert_eq!(
      plane
        .read_outbox_raw(tid, fwd_id)
        .await
        .expect("read fwd raw"),
      raw_a
    );
    let rep_fwd_pending = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim while pending");
    assert_eq!(rep_fwd_pending.deleted_obj_cnt, 0);
    assert_eq!(rep_fwd_pending.deferred_entry_cnt, 1);

    // Once outbox completes, forward object is deleted while unrelated forward object stays intact.
    outbox_a.state = OUTBOX_DELIVERED;
    plane
      .put_outbox(tid, &outbox_a)
      .await
      .expect("complete outbox a");
    let rep_fwd_done = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim after delivered");
    assert_eq!(rep_fwd_done.deleted_obj_cnt, 1);
    assert!(matches!(obj.get(&fwd_key).await, Err(ObjErr::NotFound)));
    assert_eq!(obj.get(&key_b).await.expect("key_b untouched").data, raw_b);

    // 2. Worker action body (`account_id = 0`) uses worker_object_key, read_referenced_raw,
    //    defers while Table 99 event references it, and reclaims cleanly afterward.
    let worker_msg_id = plane.alloc_id("mail_message_id").await.expect("worker id");
    let worker_raw = raw_mail("worker", b"worker-body-bytes");
    let worker_key_text = worker_object_key(tid.get(), worker_msg_id);
    let worker_key = ObjKey::parse(&worker_key_text).expect("worker key");
    obj
      .put(&worker_key, &worker_raw, PutCond::if_absent())
      .await
      .expect("put worker body");

    let worker_blob_ref = blob_ref(
      1,
      &worker_key_text,
      &worker_raw,
      placement_for_size(worker_raw.len()),
    );
    let worker_ev_payload = MailEventPayloadMirror {
      message_id: worker_msg_id,
      outbox_id: 0,
      account_id: 0,
      raw_blob_ref: worker_blob_ref,
      total_size_byte: worker_raw.len() as u64,
      trace_id: 77,
      hop_depth: 1,
    };
    let worker_ev = OutboxEntry {
      next_attempt_ms: 10,
      event_id: 9901,
      tenant_id: tid.get(),
      rule_id: 1,
      hop_depth: 1,
      attempt: 1,
      payload: Vec::new(),
      truncated: false,
      enqueued_ms: 10,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&OutboxEnvelope {
      origin_tenant_id: tid.get(),
      runner_tenant_id: tid.get(),
      engine_id: EngineId::MAIL.get(),
      source_path: String::from("mail/fwd.example"),
      event_kind: String::from("inbound"),
      commit_ts: 10,
      trace_id: 77,
      inline_payload: icode::encode(&worker_ev_payload),
      locator: Vec::new(),
      target_module: String::from("ops"),
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: 3,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });
    {
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          sys_table_id::OUTBOX,
        )
        .await
        .expect("begin worker ev");
      let key = worker_ev.key();
      let mut enc = Vec::new();
      let mut builder = anydb_spi_rel::RowBuilder::new(&mut enc);
      worker_ev.encode(&mut builder).expect("encode worker ev");
      txn
        .put(
          sys_table_id::OUTBOX,
          &key.shard_key(),
          RowBytes::new(key.to_handle().as_slice(), &enc),
          PutMode::Insert,
        )
        .await
        .expect("put worker ev");
      txn.commit().await.expect("commit worker ev");
    }

    plane
      .register_worker_reclaim(tid, worker_msg_id, 30)
      .await
      .expect("register worker reclaim");
    assert_eq!(
      plane
        .read_referenced_raw(tid, 0, worker_msg_id)
        .await
        .expect("read worker raw"),
      worker_raw
    );

    let rep_worker_held = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim worker while event held");
    assert_eq!(rep_worker_held.deleted_obj_cnt, 0);
    assert_eq!(rep_worker_held.deferred_entry_cnt, 1);

    // Release Table 99 event -> worker object reclaimed.
    {
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          sys_table_id::OUTBOX,
        )
        .await
        .expect("begin remove worker ev");
      OutboxEntry::remove(&mut txn, &worker_ev.key())
        .await
        .expect("remove worker ev");
      txn.commit().await.expect("commit remove worker ev");
    }
    let rep_worker_done = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim worker after event release");
    assert_eq!(rep_worker_done.deleted_obj_cnt, 1);
    assert!(matches!(obj.get(&worker_key).await, Err(ObjErr::NotFound)));
  });
}
