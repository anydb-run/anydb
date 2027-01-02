use core::{slice::from_ref, time::Duration};

use anydb_mail_core::{
  AttachmentInput, InboundMessageInput, MailEventPayload, MailPlane, OUTBOX_DELIVERED, ObjBlobRef,
  OutboundMessageInput, OutboxReq, attachment_object_key, blob_ref, placement_for_size,
  raw_object_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::{OutboxEntry, OutboxEnvelope};
use anydb_spi_type::EngineId;
use anydb_srv::service::spawn_mail_listeners;
use hio::Runtime;

use super::{
  fault_kv::{FaultKvStore, wait_pass_after},
  support::*,
  table99::{delete_table99_entry, put_table99_entry},
};

#[test]
fn if177_mail_service_defers_delete_until_outbox_and_event_refs_release() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let raw_obj = MemObjStore::new();
    let (pause_obj, ctrl) = PauseObjStore::new(raw_obj.clone());
    let (tid, acct_id) = setup_mailbox(&kv, &pause_obj, "defer-refs.example").await;
    let plane = MailPlane::new(kv.clone(), pause_obj.clone()).expect("mail plane");
    let to_li = vec![String::from("alice@defer-refs.example")];

    let live_msg = plane
      .store_inbound_message(
        tid,
        acct_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "sender@defer-refs.example",
          envelope_to_li: &to_li,
          rfc_message_id: "<keep-live@defer-refs.example>",
          subject: "keep-live",
          snippet: "keep-live",
          auth_result_mask: 0,
          raw_eml: SAMPLE_RAW_EML,
          now_ms: 10,
        },
        &[],
      )
      .await
      .expect("store live message");
    let live_raw_key = raw_object_key(tid.get(), acct_id, live_msg.message_id);
    assert_present(&raw_obj, &live_raw_key, "live raw").await;

    let (out_msg, mut outbox) = plane
      .store_outbound_message(
        tid,
        acct_id,
        &OutboundMessageInput {
          envelope_from: "alice@defer-refs.example",
          envelope_to_li: &to_li,
          rcpt_domain: "defer-refs.example",
          raw_eml: SAMPLE_RAW_EML,
          rfc_message_id: Some("<out-ref@defer-refs.example>"),
          subject: Some("out-ref"),
          bucket_resource_id: 1,
          trace_id: 55,
          hop_depth: 1,
          now_ms: 20,
        },
      )
      .await
      .expect("store outbound message");
    let out_key = raw_object_key(tid.get(), acct_id, out_msg.message_id);
    let out_blob_ref = blob_ref(
      1,
      &out_key,
      SAMPLE_RAW_EML,
      placement_for_size(SAMPLE_RAW_EML.len()),
    );
    let ev_payload = MailEventPayload {
      message_id: out_msg.message_id,
      outbox_id: outbox.outbox_id,
      account_id: acct_id,
      raw_blob_ref: out_blob_ref,
      total_size_byte: SAMPLE_RAW_EML.len() as u64,
      trace_id: 55,
      hop_depth: 1,
      auth_result_mask: 0,
      arc_status: 0,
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
      runner_tenant_id: tid.get(),
      engine_id: EngineId::MAIL.get(),
      source_path: String::from("mail/defer-refs.example"),
      event_kind: String::from("send"),
      trace_id: 55,
      inline_payload: ev_payload.encode().expect("encode event payload"),
      locator: Vec::new(),
      target_module: String::from("ops"),
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: 3,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });
    let ev_key = put_table99_entry(&kv, &ev_entry).await;
    assert!(
      plane
        .delete_message(tid, acct_id, out_msg.message_id)
        .await
        .expect("delete outbound message")
    );
    assert_present(&raw_obj, &out_key, "deleted outbound raw").await;
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 1);

    let svc_kv = FaultKvStore::new(kv.clone());
    let stop = Shutdown::new();
    let port = free_mail_port();
    let handle_li = spawn_mail_listeners(
      svc_kv.clone(),
      pause_obj.clone(),
      &stop,
      mail_cfg_for_port("defer-refs.example", port),
      mail_keyring(),
    )
    .expect("spawn mail service");

    // Both active outbox and table 99 event references must defer background deletion.
    let pass_base = svc_kv.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_kv.ctrl,
      pass_base.saturating_add(2),
      Duration::from_secs(10),
      "service passes with outbox and event refs",
    )
    .await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      0,
      "deleted message with active references must not be deleted"
    );
    assert_present(&raw_obj, &out_key, "outbound raw with both refs").await;
    assert_present(&raw_obj, &live_raw_key, "live raw during defer").await;
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 1);

    // Release the outbox reference while the table 99 event reference remains.
    outbox.state = OUTBOX_DELIVERED;
    plane
      .put_outbox(tid, &outbox)
      .await
      .expect("mark outbox delivered");
    let pass_event = svc_kv.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_kv.ctrl,
      pass_event.saturating_add(2),
      Duration::from_secs(10),
      "service passes with event ref",
    )
    .await;
    assert_eq!(ctrl.delete_call_cnt.get(), 0);
    assert_present(&raw_obj, &out_key, "outbound raw with event ref").await;

    // Release the final table 99 event reference; the loop must clear it within two passes.
    let pass_before_release = svc_kv.ctrl.pass_cnt.get();
    delete_table99_entry(&kv, &ev_key).await;
    wait_all_missing(&raw_obj, from_ref(&out_key), Duration::from_secs(10)).await;
    let passes_used = svc_kv
      .ctrl
      .pass_cnt
      .get()
      .saturating_sub(pass_before_release);
    assert!(
      passes_used <= 2,
      "reclaim must converge within two background passes, observed {passes_used}"
    );
    wait_reclaim_empty(&kv, tid, Duration::from_secs(5)).await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      1,
      "unreferenced raw body must be deleted exactly once"
    );
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 0);

    // Repeated execution must produce zero additional deletes.
    let pass_after = svc_kv.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_kv.ctrl,
      pass_after.saturating_add(2),
      Duration::from_secs(10),
      "service passes after ref release",
    )
    .await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      1,
      "repeated passes must not delete again"
    );
    assert_present(&raw_obj, &live_raw_key, "live raw after cleanup").await;

    stop.trigger();
    for handle in handle_li {
      handle
        .await
        .expect("join mail listener")
        .expect("mail listener shutdown ok");
    }
  }));
}

#[test]
fn if177_mail_service_background_reclaim_fails_closed_on_corrupt_refs() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let raw_obj = MemObjStore::new();
    let (pause_obj, ctrl) = PauseObjStore::new(raw_obj.clone());
    let (tid, acct_id) = setup_mailbox(&kv, &pause_obj, "corrupt-ref.example").await;
    let plane = MailPlane::new(kv.clone(), pause_obj.clone()).expect("mail plane");
    let to_li = vec![String::from("alice@corrupt-ref.example")];
    let account = plane
      .get_account(tid, acct_id)
      .await
      .expect("get account")
      .expect("account");

    let live_msg = plane
      .store_inbound_message(
        tid,
        acct_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "sender@corrupt-ref.example",
          envelope_to_li: &to_li,
          rfc_message_id: "<live@corrupt-ref.example>",
          subject: "live",
          snippet: "live",
          auth_result_mask: 0,
          raw_eml: SAMPLE_RAW_EML,
          now_ms: 10,
        },
        &[],
      )
      .await
      .expect("store live message");
    let live_raw_key = raw_object_key(tid.get(), acct_id, live_msg.message_id);

    let del_att_one = b"corrupt-ref-att-one".to_vec();
    let del_one = plane
      .store_inbound_message(
        tid,
        acct_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "sender@corrupt-ref.example",
          envelope_to_li: &to_li,
          rfc_message_id: "<corrupt-one@corrupt-ref.example>",
          subject: "corrupt-one",
          snippet: "corrupt-one",
          auth_result_mask: 0,
          raw_eml: SAMPLE_RAW_EML,
          now_ms: 20,
        },
        &[AttachmentInput {
          file_name: "one.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &del_att_one,
        }],
      )
      .await
      .expect("store first deleted message");
    let del_one_raw_key = raw_object_key(tid.get(), acct_id, del_one.message_id);
    let del_one_att_key = attachment_object_key(tid.get(), acct_id, del_one.message_id, 0);
    assert!(
      plane
        .delete_message(tid, acct_id, del_one.message_id)
        .await
        .expect("delete first message")
    );
    assert_present(&raw_obj, &del_one_raw_key, "first deleted raw").await;
    assert_present(&raw_obj, &del_one_att_key, "first deleted attachment").await;

    // Inject a corrupt OutboxRecord raw blob reference; reclamation must fail closed.
    let mut bad_outbox = plane
      .create_outbox(&OutboxReq {
        tenant_id: tid,
        domain_id: account.domain_id,
        account_id: Some(acct_id),
        message_id: del_one.message_id,
        envelope_from: "alice@corrupt-ref.example",
        rcpt_domain: "remote.example",
        rcpt_to_li: &to_li,
        raw_blob_ref: ObjBlobRef::default(),
        trace_id: 1,
        hop_depth: 1,
        now_ms: 30,
      })
      .await
      .expect("create outbox");
    bad_outbox.raw_blob_raw = vec![0xFF, 0xFE, 0x01];
    plane
      .put_outbox(tid, &bad_outbox)
      .await
      .expect("put corrupt outbox");

    let svc_kv = FaultKvStore::new(kv.clone());
    let stop = Shutdown::new();
    let port = free_mail_port();
    let handle_li = spawn_mail_listeners(
      svc_kv.clone(),
      pause_obj.clone(),
      &stop,
      mail_cfg_for_port("corrupt-ref.example", port),
      mail_keyring(),
    )
    .expect("spawn mail service");

    let pass_corrupt_outbox = svc_kv.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_kv.ctrl,
      pass_corrupt_outbox.saturating_add(2),
      Duration::from_secs(10),
      "service passes with corrupt outbox",
    )
    .await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      0,
      "corrupt OutboxRecord must block all deletions"
    );
    assert_present(
      &raw_obj,
      &del_one_raw_key,
      "first deleted raw while corrupt",
    )
    .await;
    assert_present(
      &raw_obj,
      &del_one_att_key,
      "first deleted attachment while corrupt",
    )
    .await;
    assert_present(&raw_obj, &live_raw_key, "live raw while corrupt outbox").await;
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 1);

    // Repair the OutboxRecord reference; background loop must finish cleanup automatically.
    bad_outbox.state = OUTBOX_DELIVERED;
    bad_outbox.raw_blob_raw = Vec::new();
    plane
      .put_outbox(tid, &bad_outbox)
      .await
      .expect("repair outbox");
    wait_all_missing(
      &raw_obj,
      &[del_one_raw_key.clone(), del_one_att_key.clone()],
      Duration::from_secs(10),
    )
    .await;
    wait_reclaim_empty(&kv, tid, Duration::from_secs(5)).await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      2,
      "repaired outbox must allow exactly raw and attachment deletion"
    );
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 0);

    // Inject a corrupt table 99 event payload; reclamation must fail closed again.
    let del_att_two = b"corrupt-ref-att-two".to_vec();
    let del_two = plane
      .store_inbound_message(
        tid,
        acct_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "sender@corrupt-ref.example",
          envelope_to_li: &to_li,
          rfc_message_id: "<corrupt-two@corrupt-ref.example>",
          subject: "corrupt-two",
          snippet: "corrupt-two",
          auth_result_mask: 0,
          raw_eml: SAMPLE_RAW_EML,
          now_ms: 40,
        },
        &[AttachmentInput {
          file_name: "two.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &del_att_two,
        }],
      )
      .await
      .expect("store second deleted message");
    let del_two_raw_key = raw_object_key(tid.get(), acct_id, del_two.message_id);
    let del_two_att_key = attachment_object_key(tid.get(), acct_id, del_two.message_id, 0);
    let bad_event = OutboxEntry {
      next_attempt_ms: 40,
      event_id: 7001,
      tenant_id: tid.get(),
      rule_id: 1,
      hop_depth: 1,
      attempt: 1,
      payload: Vec::new(),
      truncated: false,
      enqueued_ms: 40,
      claim_owner: 0,
      claim_gen: 0,
    }
    .with_envelope(&OutboxEnvelope {
      runner_tenant_id: tid.get(),
      engine_id: EngineId::MAIL.get(),
      source_path: String::from("mail/corrupt-ref.example"),
      event_kind: String::from("send"),
      trace_id: 1,
      inline_payload: b"MLEP\x01\xFF".to_vec(),
      locator: Vec::new(),
      target_module: String::from("ops"),
      target_sub_path: String::from("/"),
      target_version: None,
      max_depth: 3,
      max_attempts: 3,
      base_backoff_ms: 100,
      is_alert_rule: false,
    });
    let bad_event_key = put_table99_entry(&kv, &bad_event).await;
    assert!(
      plane
        .delete_message(tid, acct_id, del_two.message_id)
        .await
        .expect("delete second message")
    );

    let pass_corrupt_event = svc_kv.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_kv.ctrl,
      pass_corrupt_event.saturating_add(2),
      Duration::from_secs(10),
      "service passes with corrupt table 99 payload",
    )
    .await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      2,
      "corrupt table 99 payload must block all deletions"
    );
    assert_present(
      &raw_obj,
      &del_two_raw_key,
      "second deleted raw while corrupt",
    )
    .await;
    assert_present(
      &raw_obj,
      &del_two_att_key,
      "second deleted attachment while corrupt",
    )
    .await;
    assert_present(&raw_obj, &live_raw_key, "live raw while corrupt event").await;
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 1);

    // Remove the corrupt event row; background loop must complete cleanup automatically.
    delete_table99_entry(&kv, &bad_event_key).await;
    wait_all_missing(
      &raw_obj,
      &[del_two_raw_key.clone(), del_two_att_key.clone()],
      Duration::from_secs(10),
    )
    .await;
    wait_reclaim_empty(&kv, tid, Duration::from_secs(5)).await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      4,
      "repaired event reference must allow exactly raw and attachment deletion"
    );
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 0);
    assert_present(&raw_obj, &live_raw_key, "live raw after recovery").await;

    let pass_after = svc_kv.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_kv.ctrl,
      pass_after.saturating_add(2),
      Duration::from_secs(10),
      "service passes after corrupt recovery",
    )
    .await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      4,
      "repeated passes must not delete again"
    );

    stop.trigger();
    for handle in handle_li {
      handle
        .await
        .expect("join mail listener")
        .expect("mail listener shutdown ok");
    }
  }));
}
