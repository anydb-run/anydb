use core::pin::pin;

use super::*;

#[test]
fn if177_reclaim_covers_body_only_second_attachment_fail_cancel_and_lost_ack_restart() {
  block_on(Box::pin(async {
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
      let mut fut = pin!(plane.store_inbound_message(tid, acct.account_id, &in_1, &att_li_1));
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

    // Case 4: Catalog commit succeeds on KV, but commit ack is lost (`KvErr::Undetermined`).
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
    let fault_kv = FaultKvStore::new(kv.clone());
    fault_kv
      .ctrl
      .commit_fault
      .set(Some(CommitFault::LostCommitted));
    let plane_ack = MailPlane::new(fault_kv.clone(), raw_obj.clone()).expect("plane_ack");
    let captured_id = Cell::new(0u64);
    let ack_err = plane_ack
      .store_inbound_message_with(tid, acct.account_id, &in_ack, &att_li_ack, |_, rec| {
        captured_id.set(rec.message_id);
        Ok::<(), Error>(())
      })
      .await
      .expect_err("lost commit ack surfaces KvErr::Undetermined");
    assert!(matches!(ack_err, Error::Kv(KvErr::Undetermined)));
    let committed_msg_id = captured_id.get();
    assert!(committed_msg_id > 0);

    // Queue entry (`RECLAIM_KIND_PUBLISHED`) still exists on disk alongside committed MessageRecord.
    let g_prefix = reclaim_prefix_for(tid);
    let g_end = ordkey::prefix_end(&g_prefix).expect("end");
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
      kv.scan(
        &KeyRange::forward(g_prefix.clone(), g_end.clone(), 16),
        None,
        None
      )
      .await
      .expect("scan empty")
      .is_empty()
    );

    assert_eq!(
      restarted_4
        .read_message_raw(tid, acct.account_id, committed_msg_id)
        .await
        .expect("read committed lost-ack raw"),
      raw_ack
    );
    assert_eq!(
      restarted_4
        .read_attachment(tid, acct.account_id, committed_msg_id, 0)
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

    // Case 5: Undetermined commit that actually rolled back must clean up on restart without deleting committed rows.
    fault_kv
      .ctrl
      .commit_fault
      .set(Some(CommitFault::LostRolledBack));
    let rb_err = plane_ack
      .store_inbound_message(tid, acct.account_id, &in_ack, &att_li_ack)
      .await
      .expect_err("lost rollback surfaces KvErr::Undetermined");
    assert!(matches!(rb_err, Error::Kv(KvErr::Undetermined)));
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 6);

    let restarted_5 = MailPlane::new(kv.clone(), raw_obj.clone()).expect("restart 5");
    let rep_5 = restarted_5
      .reclaim_unreferenced_objects(tid)
      .await
      .expect("reclaim after undetermined rollback");
    assert_eq!(rep_5.deleted_obj_cnt, 2);
    assert_eq!(rep_5.resolved_entry_cnt, 1);
    assert_eq!(count_tenant_objects(&raw_obj, tid).await, 4);
    assert!(
      kv.scan(&KeyRange::forward(g_prefix, g_end, 16), None, None)
        .await
        .expect("scan empty after rollback reclaim")
        .is_empty()
    );
    assert_eq!(
      restarted_5
        .reclaim_unreferenced_objects(tid)
        .await
        .expect("repeat reclaim after rollback"),
      ReclaimReport::default()
    );
  }));
}
