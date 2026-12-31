use anydb_spi_kv::WriteOp;

use super::*;

#[test]
fn if177_dual_instance_publish_protection_and_takeover_fence() {
  block_on(Box::pin(async {
    let tid = tenant(101);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let fault_kv = FaultKvStore::new(kv.clone());
    let fault_obj = FaultObjStore::new(obj.clone());

    let plane_a = MailPlane::new(fault_kv.clone(), fault_obj.clone()).expect("plane_a");
    let plane_b = MailPlane::new(kv.clone(), obj.clone()).expect("plane_b");

    let (domain, _) = plane_a
      .create_domain(tid, "dual.example", 1, 1, 1)
      .await
      .expect("domain");
    let acct = plane_a
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "carol",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("account");
    let rcpt_li = vec!["carol@dual.example".to_owned()];

    // 1. Instance A writes raw.eml and pauses before attachments/commit; Instance B runs reclaim.
    let raw_1 = raw_mail("dual-ok", b"dual-body-1");
    let att_1 = vec![0x33u8; 96];
    let in_1 = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "s@remote.example",
      envelope_to_li: &rcpt_li,
      rfc_message_id: "<dual-1@remote>",
      subject: "dual-ok",
      snippet: "dual-body-1",
      auth_result_mask: 0,
      raw_eml: &raw_1,
      now_ms: 10,
    };
    let att_li_1 = [AttachmentInput {
      file_name: "f1.bin",
      content_type_code: 3,
      content_type_raw: None,
      disposition: 2,
      data: &att_1,
    }];

    fault_obj.ctrl.put_cnt.set(0);
    fault_obj.ctrl.pause_on_put_at.set(Some(1));
    let mut fut_1 = Box::pin(plane_a.store_inbound_message(tid, acct.account_id, &in_1, &att_li_1));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut_1.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(count_tenant_objects(&obj, tid).await, 1);

    // Instance B cannot see Instance A's memory, yet must defer via shared persistent guard + lock.
    let rep_b1 = plane_b
      .reclaim_unreferenced_objects_limited(tid, 16)
      .await
      .expect("reclaim b1");
    assert_eq!(rep_b1.deleted_obj_cnt, 0);
    assert_eq!(rep_b1.deferred_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&obj, tid).await, 1);

    // Resume Instance A: commit succeeds with zero missing objects visible from Instance B.
    fault_obj.ctrl.pause_on_put_at.set(None);
    let msg_1 = fut_1.await.expect("msg_1 publish succeeds");
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);
    assert_eq!(
      plane_b
        .read_message_raw(tid, acct.account_id, msg_1.message_id)
        .await
        .expect("b reads msg_1 raw"),
      raw_1
    );
    assert_eq!(
      plane_b
        .read_attachment(tid, acct.account_id, msg_1.message_id, 0)
        .await
        .expect("b reads msg_1 att"),
      att_1
    );
    assert_eq!(
      plane_b
        .reclaim_unreferenced_objects_limited(tid, 16)
        .await
        .expect("repeat b1"),
      ReclaimReport::default()
    );
    let used_after_1 = plane_b
      .get_account(tid, acct.account_id)
      .await
      .expect("get acct")
      .expect("acct")
      .storage_used_byte;

    // 2. Instance A pauses after raw.eml; Instance B takes over & revokes expired pending publish.
    let raw_2 = raw_mail("dual-revoked", b"dual-body-2");
    let att_2 = vec![0x44u8; 64];
    let in_2 = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "s@remote.example",
      envelope_to_li: &rcpt_li,
      rfc_message_id: "<dual-2@remote>",
      subject: "dual-revoked",
      snippet: "dual-body-2",
      auth_result_mask: 0,
      raw_eml: &raw_2,
      now_ms: 20,
    };
    let att_li_2 = [AttachmentInput {
      file_name: "f2.bin",
      content_type_code: 3,
      content_type_raw: None,
      disposition: 2,
      data: &att_2,
    }];
    fault_obj.ctrl.put_cnt.set(0);
    fault_obj.ctrl.pause_on_put_at.set(Some(1));
    let mut fut_2 = Box::pin(plane_a.store_inbound_message(tid, acct.account_id, &in_2, &att_li_2));
    assert!(matches!(fut_2.as_mut().poll(&mut cx), Poll::Pending));
    assert_eq!(count_tenant_objects(&obj, tid).await, 3);

    let future_ms = current_ms().saturating_add(120_000);
    let rep_b2 = plane_b
      .reclaim_unreferenced_objects_limited_at(tid, 16, future_ms)
      .await
      .expect("takeover revoke");
    assert_eq!(rep_b2.deleted_obj_cnt, 1);
    assert_eq!(rep_b2.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);

    // Stale publisher resumes: MUST fail to commit and leave zero orphan objects or quota changes.
    fault_obj.ctrl.pause_on_put_at.set(None);
    let stale_err = fut_2
      .await
      .expect_err("revoked stale publisher must fail to commit");
    assert!(matches!(stale_err, Error::Conflict));
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);
    assert_eq!(
      plane_b
        .get_account(tid, acct.account_id)
        .await
        .expect("get acct")
        .expect("acct")
        .storage_used_byte,
      used_after_1
    );

    // 3. Race right before txn.commit(): Instance B revokes while Instance A is inside commit().
    fault_kv
      .ctrl
      .commit_fault
      .set(Some(CommitFault::PausePublishCommit));
    fault_kv.ctrl.paused_commit.set(false);
    let mut fut_3 = Box::pin(plane_a.store_inbound_message(tid, acct.account_id, &in_2, &att_li_2));
    assert!(matches!(fut_3.as_mut().poll(&mut cx), Poll::Pending));
    assert!(fault_kv.ctrl.paused_commit.get());
    assert_eq!(count_tenant_objects(&obj, tid).await, 4);

    let future_ms_2 = current_ms().saturating_add(120_000);
    let rep_b3 = plane_b
      .reclaim_unreferenced_objects_limited_at(tid, 16, future_ms_2)
      .await
      .expect("revoke during commit race");
    assert_eq!(rep_b3.deleted_obj_cnt, 2);
    assert_eq!(rep_b3.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);

    fault_kv.ctrl.paused_commit.set(false);
    let race_err = fut_3
      .await
      .expect_err("concurrently revoked publish commit must fail");
    assert!(matches!(race_err, Error::Conflict));
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);

    // 4. Outbound path shares the same cross-instance protection and revocation fence.
    let out_raw = raw_mail("dual-out", b"outbound-dual");
    let out_req = OutboundMessageInput {
      envelope_from: "carol@dual.example",
      envelope_to_li: &rcpt_li,
      rcpt_domain: "dual.example",
      raw_eml: &out_raw,
      rfc_message_id: Some("<dual-out@dual>"),
      subject: Some("dual-out"),
      bucket_resource_id: 1,
      trace_id: 88,
      hop_depth: 1,
      now_ms: 30,
    };
    fault_obj.ctrl.put_cnt.set(0);
    fault_obj.ctrl.pause_on_put_at.set(Some(1));
    let mut fut_out = Box::pin(plane_a.store_outbound_message(tid, acct.account_id, &out_req));
    assert!(matches!(fut_out.as_mut().poll(&mut cx), Poll::Pending));
    let rep_out_defer = plane_b
      .reclaim_unreferenced_objects_limited(tid, 16)
      .await
      .expect("defer outbound");
    assert_eq!(rep_out_defer.deleted_obj_cnt, 0);
    assert_eq!(rep_out_defer.deferred_entry_cnt, 1);
    fault_obj.ctrl.pause_on_put_at.set(None);
    let (out_msg, _) = fut_out.await.expect("outbound publish succeeds");
    assert_eq!(
      plane_b
        .read_message_raw(tid, acct.account_id, out_msg.message_id)
        .await
        .expect("b reads outbound raw"),
      out_raw
    );
  }));
}

#[test]
fn if177_fail_closed_decode_errors_preserve_objects() {
  block_on(Box::pin(async {
    let tid = tenant(102);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("plane");

    let (domain, _) = plane
      .create_domain(tid, "corrupt.example", 1, 1, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "dan",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("account");
    let rcpt_li = vec!["dan@corrupt.example".to_owned()];

    let raw = raw_mail("corrupt-ref", b"must-not-delete");
    let att = vec![0x5Au8; 64];
    let msg = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@remote.example",
          envelope_to_li: &rcpt_li,
          rfc_message_id: "<corrupt@remote>",
          subject: "corrupt-ref",
          snippet: "must-not-delete",
          auth_result_mask: 0,
          raw_eml: &raw,
          now_ms: 10,
        },
        &[AttachmentInput {
          file_name: "safe.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &att,
        }],
      )
      .await
      .expect("store msg");
    assert!(
      plane
        .delete_message(tid, acct.account_id, msg.message_id)
        .await
        .expect("delete msg")
    );
    assert_eq!(
      count_msg_objects(&obj, tid, acct.account_id, msg.message_id).await,
      2
    );

    // 1. Corrupt Table 99 OutboxEntry row bytes -> error, zero objects deleted.
    let mut bad_ev_key = Vec::with_capacity(35);
    bad_ev_key.push(b's');
    bad_ev_key.push(8);
    bad_ev_key.extend_from_slice(&tid.get().to_be_bytes());
    bad_ev_key.extend_from_slice(&sys_table_id::OUTBOX.get().to_be_bytes());
    bad_ev_key.push(b'r');
    bad_ev_key.extend_from_slice(&10u64.to_be_bytes());
    bad_ev_key.extend_from_slice(&5001u64.to_be_bytes());
    let fence = kv.shard_fence(&bad_ev_key).expect("fence");
    kv.write_batch(
      &[fence],
      &[anydb_spi_kv::WriteItem {
        key: bad_ev_key.clone(),
        op: WriteOp::Put(vec![0xFF, 0x00, 0x13]),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("put corrupt table 99 row");
    assert!(
      plane
        .reclaim_unreferenced_objects_limited(tid, 16)
        .await
        .is_err()
    );
    assert_eq!(
      count_msg_objects(&obj, tid, acct.account_id, msg.message_id).await,
      2
    );

    // 2. Corrupt OutboxEnvelope inside Table 99 row -> error, zero objects deleted.
    let rel = KvRelEngine::new(kv.clone());
    rel.register_static_table(&OUTBOX_SCHEMA);
    rel.register_table(
      OUTBOX_SCHEMA
        .to_table_meta()
        .with_db_schema(DatabaseId::new(1), SchemaId::new(1)),
    );
    let bad_env_entry = OutboxEntry {
      next_attempt_ms: 10,
      event_id: 5002,
      tenant_id: tid.get(),
      rule_id: 1,
      hop_depth: 1,
      attempt: 1,
      payload: b"OBX\x01corrupt-envelope".to_vec(),
      truncated: false,
      enqueued_ms: 10,
      claim_owner: 0,
      claim_gen: 0,
    };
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
      kv.write_batch(
        &[fence],
        &[anydb_spi_kv::WriteItem {
          key: bad_ev_key.clone(),
          op: WriteOp::Delete,
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("delete raw bad row");
      OutboxEntry::put(&mut txn, &bad_env_entry)
        .await
        .expect("put bad env");
      txn.commit().await.expect("commit bad env");
    }
    assert!(matches!(
      plane.reclaim_unreferenced_objects_limited(tid, 16).await,
      Err(Error::InvalidRow(_))
    ));
    assert_eq!(
      count_msg_objects(&obj, tid, acct.account_id, msg.message_id).await,
      2
    );

    // Remove Table 99 corrupt entry; now insert corrupt MailOutbox raw_blob_raw -> error, zero deleted.
    {
      let mut txn = rel
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          sys_table_id::OUTBOX,
        )
        .await
        .expect("begin remove");
      OutboxEntry::remove(&mut txn, &bad_env_entry.key())
        .await
        .expect("remove bad env");
      txn.commit().await.expect("commit remove");
    }
    let mut ob = plane
      .create_outbox(&anydb_mail_core::OutboxReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        account_id: Some(acct.account_id),
        message_id: msg.message_id,
        envelope_from: "dan@corrupt.example",
        rcpt_domain: "remote.example",
        rcpt_to_li: &rcpt_li,
        raw_blob_ref: ObjBlobRef::default(),
        trace_id: 1,
        hop_depth: 1,
        now_ms: 20,
      })
      .await
      .expect("create outbox");
    ob.raw_blob_raw = vec![0xFF, 0xFE, 0x01];
    plane.put_outbox(tid, &ob).await.expect("corrupt outbox");
    assert!(matches!(
      plane.reclaim_unreferenced_objects_limited(tid, 16).await,
      Err(Error::InvalidRow(_))
    ));
    assert_eq!(
      count_msg_objects(&obj, tid, acct.account_id, msg.message_id).await,
      2
    );

    // Once outbox completes, reclaim cleans both objects cleanly.
    ob.state = OUTBOX_DELIVERED;
    plane.put_outbox(tid, &ob).await.expect("deliver outbox");
    let rep_ok = plane
      .reclaim_unreferenced_objects_limited(tid, 16)
      .await
      .expect("reclaim after fix");
    assert_eq!(rep_ok.deleted_obj_cnt, 2);
    assert_eq!(rep_ok.resolved_entry_cnt, 1);
    assert_eq!(
      count_msg_objects(&obj, tid, acct.account_id, msg.message_id).await,
      0
    );
  }));
}

#[test]
fn if177_paged_reclaim_advances_past_referenced_first_batch() {
  block_on(Box::pin(async {
    let tid = tenant(103);
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let plane = MailPlane::new(kv, obj.clone()).expect("plane");

    let (domain, _) = plane
      .create_domain(tid, "paged.example", 1, 1, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "eve",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("account");
    let rcpt_li = vec!["eve@paged.example".to_owned()];

    // First 2 deleted messages keep active OutboxRecord references; next 3 have unreferenced bodies + attachments.
    let mut held_outbox_li = Vec::new();
    for idx in 0..2 {
      let raw = raw_mail(&format!("held-{idx}"), b"held-body");
      let (msg, ob) = plane
        .store_outbound_message(
          tid,
          acct.account_id,
          &OutboundMessageInput {
            envelope_from: "eve@paged.example",
            envelope_to_li: &rcpt_li,
            rcpt_domain: "paged.example",
            raw_eml: &raw,
            rfc_message_id: None,
            subject: None,
            bucket_resource_id: 1,
            trace_id: 10 + idx,
            hop_depth: 1,
            now_ms: 10 + idx,
          },
        )
        .await
        .expect("store held outbound");
      assert!(
        plane
          .delete_message(tid, acct.account_id, msg.message_id)
          .await
          .expect("delete held msg")
      );
      held_outbox_li.push(ob);
    }

    for idx in 0..3 {
      let raw = raw_mail(&format!("orphan-{idx}"), b"orphan-body");
      let att = vec![0x61u8; 32];
      let msg = plane
        .store_inbound_message(
          tid,
          acct.account_id,
          &InboundMessageInput {
            bucket_resource_id: 1,
            envelope_from: "s@remote.example",
            envelope_to_li: &rcpt_li,
            rfc_message_id: &format!("<orphan-{idx}@remote>"),
            subject: "orphan",
            snippet: "orphan",
            auth_result_mask: 0,
            raw_eml: &raw,
            now_ms: 20 + idx,
          },
          &[AttachmentInput {
            file_name: "p.bin",
            content_type_code: 3,
            content_type_raw: None,
            disposition: 2,
            data: &att,
          }],
        )
        .await
        .expect("store orphan inbound");
      assert!(
        plane
          .delete_message(tid, acct.account_id, msg.message_id)
          .await
          .expect("delete orphan msg")
      );
    }
    assert_eq!(count_tenant_objects(&obj, tid).await, 8);

    // Pass 1 (limit=2): first batch is completely referenced -> 0 deleted, 2 deferred.
    let rep_1 = plane
      .reclaim_unreferenced_objects_limited(tid, 2)
      .await
      .expect("pass 1");
    assert_eq!(rep_1.deleted_obj_cnt, 0);
    assert_eq!(rep_1.deferred_entry_cnt, 2);
    assert_eq!(count_tenant_objects(&obj, tid).await, 8);

    // Pass 2 (limit=2): MUST advance past referenced first batch and reclaim orphan 0 & 1.
    let rep_2 = plane
      .reclaim_unreferenced_objects_limited(tid, 2)
      .await
      .expect("pass 2");
    assert_eq!(rep_2.deleted_obj_cnt, 4);
    assert_eq!(rep_2.resolved_entry_cnt, 2);
    assert_eq!(count_tenant_objects(&obj, tid).await, 4);

    // Pass 3 (limit=2): advances to orphan 2 (reclaimed) and wraps cleanly.
    let rep_3 = plane
      .reclaim_unreferenced_objects_limited(tid, 2)
      .await
      .expect("pass 3");
    assert_eq!(rep_3.deleted_obj_cnt, 2);
    assert_eq!(rep_3.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&obj, tid).await, 2);

    // Release active references on first batch -> subsequent passes clear remaining objects with zero orphans.
    for mut ob in held_outbox_li {
      ob.state = OUTBOX_DELIVERED;
      plane.put_outbox(tid, &ob).await.expect("deliver held ob");
    }
    let mut cleared_after_release = 0usize;
    for _ in 0..2 {
      let rep = plane
        .reclaim_unreferenced_objects_limited(tid, 2)
        .await
        .expect("reclaim released batch");
      cleared_after_release += rep.deleted_obj_cnt;
    }
    assert_eq!(cleared_after_release, 2);
    assert_eq!(count_tenant_objects(&obj, tid).await, 0);

    // Repeated execution yields zero delta.
    assert_eq!(
      plane
        .reclaim_unreferenced_objects_limited(tid, 2)
        .await
        .expect("repeat limited"),
      ReclaimReport::default()
    );
  }));
}

async fn reclaim_entry_cnt(kv: &MemKvStore, g_prefix: &[u8], g_end: &[u8]) -> usize {
  kv.scan(
    &KeyRange::forward(g_prefix.to_vec(), g_end.to_vec(), 16),
    None,
    None,
  )
  .await
  .expect("scan reclaim entries")
  .len()
}

fn raw_key(tenant_id: u64, account_id: u64, message_id: u64) -> ObjKey {
  let text = raw_object_key(tenant_id, account_id, message_id);
  ObjKey::parse(&text).expect("raw key")
}

fn part_key(tenant_id: u64, account_id: u64, message_id: u64, part_idx: u16) -> ObjKey {
  let text = attachment_object_key(tenant_id, account_id, message_id, part_idx);
  ObjKey::parse(&text).expect("part key")
}

#[test]
fn if177_drive_disconnect_delete_failure_preserves_reclaim_entry_and_retries() {
  block_on(Box::pin(async {
    let tid = tenant(104);
    let kv = MemKvStore::new();
    let raw_obj = MemObjStore::new();
    let fault_obj = FaultObjStore::new(raw_obj.clone());
    let plane = MailPlane::new(kv.clone(), fault_obj.clone()).expect("plane");

    let (domain, _) = plane
      .create_domain(tid, "disconnect.example", 1, 1, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: domain.domain_id,
        local_part: "frank",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 10 * 1024 * 1024,
        now_ms: 1,
      })
      .await
      .expect("account");
    let rcpt_li = vec!["frank@disconnect.example".to_owned()];

    // Live message with one attachment must survive every reclaim failure path.
    let live_raw = raw_mail("live-keep", b"live-body");
    let live_att = vec![0x71u8; 48];
    let live_msg = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@remote.example",
          envelope_to_li: &rcpt_li,
          rfc_message_id: "<live@remote>",
          subject: "live-keep",
          snippet: "live-body",
          auth_result_mask: 0,
          raw_eml: &live_raw,
          now_ms: 10,
        },
        &[AttachmentInput {
          file_name: "live.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &live_att,
        }],
      )
      .await
      .expect("store live msg");

    // Deleted message with two attachments leaves raw plus both parts queued.
    let dead_raw = raw_mail("dead-reclaim", b"dead-body");
    let dead_att_a = vec![0x81u8; 40];
    let dead_att_b = vec![0x92u8; 56];
    let dead_msg = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@remote.example",
          envelope_to_li: &rcpt_li,
          rfc_message_id: "<dead@remote>",
          subject: "dead-reclaim",
          snippet: "dead-body",
          auth_result_mask: 0,
          raw_eml: &dead_raw,
          now_ms: 20,
        },
        &[
          AttachmentInput {
            file_name: "a.bin",
            content_type_code: 3,
            content_type_raw: None,
            disposition: 2,
            data: &dead_att_a,
          },
          AttachmentInput {
            file_name: "b.bin",
            content_type_code: 3,
            content_type_raw: None,
            disposition: 2,
            data: &dead_att_b,
          },
        ],
      )
      .await
      .expect("store dead msg");
    assert!(
      plane
        .delete_message(tid, acct.account_id, dead_msg.message_id)
        .await
        .expect("delete dead msg")
    );
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 5);

    let dead_raw_key = raw_key(tid.get(), acct.account_id, dead_msg.message_id);
    let dead_part_0_key = part_key(tid.get(), acct.account_id, dead_msg.message_id, 0);
    let dead_part_1_key = part_key(tid.get(), acct.account_id, dead_msg.message_id, 1);
    let live_raw_key = raw_key(tid.get(), acct.account_id, live_msg.message_id);
    let live_att_key = part_key(tid.get(), acct.account_id, live_msg.message_id, 0);

    let g_prefix = reclaim_prefix_for(tid);
    let g_end = ordkey::prefix_end(&g_prefix).expect("end");
    assert_eq!(reclaim_entry_cnt(&kv, &g_prefix, &g_end).await, 1);

    // Pass 1: drive disconnect right after the first attachment delete succeeded.
    fault_obj.ctrl.delete_cnt.set(0);
    fault_obj.ctrl.fail_delete_at.set(Some(2));
    let err = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect_err("injected object delete failure must surface");
    assert!(matches!(err, Error::Obj(_)));
    assert_eq!(fault_obj.ctrl.delete_cnt.get(), 2);
    assert!(raw_obj.head(&dead_part_0_key).await.is_err());
    assert!(raw_obj.head(&dead_part_1_key).await.is_ok());
    assert!(raw_obj.head(&dead_raw_key).await.is_ok());
    assert_eq!(
      count_msg_objects(&raw_obj, tid, acct.account_id, dead_msg.message_id).await,
      2
    );
    assert_eq!(reclaim_entry_cnt(&kv, &g_prefix, &g_end).await, 1);
    assert!(raw_obj.head(&live_raw_key).await.is_ok());
    assert!(raw_obj.head(&live_att_key).await.is_ok());
    let live_row = plane
      .get_message(tid, acct.account_id, live_msg.message_id)
      .await
      .expect("get live msg")
      .expect("live msg row");
    assert_eq!(live_row.message_id, live_msg.message_id);
    assert!(
      plane
        .get_message(tid, acct.account_id, dead_msg.message_id)
        .await
        .expect("get dead msg")
        .is_none()
    );

    // Pass 2: retry drains the remaining objects and clears the queue entry.
    fault_obj.ctrl.fail_delete_at.set(None);
    fault_obj.ctrl.delete_cnt.set(0);
    let rep_retry = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("retry reclaim");
    assert_eq!(rep_retry.deleted_obj_cnt, 2);
    assert_eq!(rep_retry.resolved_entry_cnt, 1);
    assert_eq!(fault_obj.ctrl.delete_cnt.get(), 3);
    assert!(raw_obj.head(&dead_part_0_key).await.is_err());
    assert!(raw_obj.head(&dead_part_1_key).await.is_err());
    assert!(raw_obj.head(&dead_raw_key).await.is_err());
    assert_eq!(
      count_msg_objects(&raw_obj, tid, acct.account_id, dead_msg.message_id).await,
      0
    );
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 2);
    assert_eq!(reclaim_entry_cnt(&kv, &g_prefix, &g_end).await, 0);
    assert!(raw_obj.head(&live_raw_key).await.is_ok());
    assert!(raw_obj.head(&live_att_key).await.is_ok());
    assert_eq!(
      plane
        .read_message_raw(tid, acct.account_id, live_msg.message_id)
        .await
        .expect("read live raw"),
      live_raw
    );
    assert_eq!(
      plane
        .read_attachment(tid, acct.account_id, live_msg.message_id, 0)
        .await
        .expect("read live att"),
      live_att
    );
    let live_row_again = plane
      .get_message(tid, acct.account_id, live_msg.message_id)
      .await
      .expect("get live msg again")
      .expect("live msg row again");
    assert_eq!(live_row_again.message_id, live_msg.message_id);

    // Pass 3: fully converged, nothing left to reclaim.
    let rep_repeat = plane
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("repeat reclaim");
    assert_eq!(rep_repeat.deleted_obj_cnt, 0);
    assert_eq!(rep_repeat.resolved_entry_cnt, 0);
  }));
}
