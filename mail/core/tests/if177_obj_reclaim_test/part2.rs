use super::*;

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
