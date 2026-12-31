use core::{cell::Cell, time::Duration};

use anydb_mail_core::{
  AttachmentInput, Error, InboundMessageInput, MailPlane, attachment_object_key, raw_object_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_kv::KvErr;
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_srv::service::spawn_mail_listeners;
use hio::{Runtime, spawn_local};

use super::{
  fault_kv::{CommitFault, FaultKvStore, wait_pass_after},
  support::*,
};

#[test]
fn if177_dual_service_instances_keep_inflight_publish_objects() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let raw_obj = MemObjStore::new();
    let (pause_obj, ctrl) = PauseObjStore::new(raw_obj.clone());
    let (tid, acct_id) = setup_mailbox(&kv, &pause_obj, "dual-service.example").await;
    let plane = MailPlane::new(kv.clone(), pause_obj.clone()).expect("mail plane");
    let svc_a_kv = FaultKvStore::new(kv.clone());
    let svc_b_kv = FaultKvStore::new(kv.clone());
    svc_a_kv
      .ctrl
      .commit_fault
      .set(Some(CommitFault::PausePublishCommit));
    svc_a_kv.ctrl.hold_commit.set(true);

    let stop_a = Shutdown::new();
    let port_a = free_mail_port();
    let handle_li_a = spawn_mail_listeners(
      svc_a_kv.clone(),
      pause_obj.clone(),
      &stop_a,
      mail_cfg_for_port("dual-a.example", port_a),
      mail_keyring(),
    )
    .expect("spawn service A");
    let stop_b = Shutdown::new();
    let port_b = free_mail_port();
    let handle_li_b = spawn_mail_listeners(
      svc_b_kv.clone(),
      pause_obj.clone(),
      &stop_b,
      mail_cfg_for_port("dual-b.example", port_b),
      mail_keyring(),
    )
    .expect("spawn service B");

    // Pause service A after the raw body object is written but before the catalog transaction commits.
    let before_put_cnt = ctrl.put_keys.borrow().len();
    let deliver_task = spawn_local(async move {
      run_smtp_delivery_on_bg_thread(port_a, "alice@dual-service.example", "dual-inflight").await
    });
    wait_flag(
      &svc_a_kv.ctrl.paused_commit,
      &svc_a_kv.ctrl.pause_commit_hit,
      Duration::from_secs(10),
      "service A publish commit pause",
    )
    .await;
    let staged_keys = ctrl.put_keys.borrow()[before_put_cnt..].to_vec();
    assert_eq!(
      staged_keys.len(),
      1,
      "service A must stage only the raw body before catalog commit"
    );
    assert!(
      staged_keys[0].ends_with("/raw.eml"),
      "unexpected staged key {}",
      staged_keys[0]
    );
    assert_present(&raw_obj, &staged_keys[0], "service A staged raw").await;
    assert_eq!(
      reclaim_entry_cnt(&kv, tid).await,
      1,
      "uncommitted publish must keep its reclaim guard entry"
    );

    // Service B's background reclaim loop must defer while service A still owns the publish.
    let pass_base = svc_b_kv.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_b_kv.ctrl,
      pass_base.saturating_add(2),
      Duration::from_secs(10),
      "service B reclaim passes",
    )
    .await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      0,
      "service B must not delete in-flight publish objects"
    );
    assert_present(
      &raw_obj,
      &staged_keys[0],
      "staged raw after service B scans",
    )
    .await;
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 1);

    // Resume service A and verify the publishing catalog commits with zero missing objects.
    svc_a_kv.ctrl.hold_commit.set(false);
    svc_a_kv.ctrl.resume_commit.notify_one();
    let resp = deliver_task
      .await
      .expect("join smtp delivery task")
      .expect("service A smtp delivery");
    assert!(resp.starts_with("250 "), "unexpected smtp response {resp}");
    let published_keys = ctrl.put_keys.borrow()[before_put_cnt..].to_vec();
    assert_eq!(published_keys.len(), 1, "expected one published raw body");
    let msg_id = published_keys[0]
      .split('/')
      .nth(3)
      .and_then(|part| part.parse::<u64>().ok())
      .expect("message id from raw key");
    assert!(
      plane
        .get_message(tid, acct_id, msg_id)
        .await
        .expect("get published message")
        .is_some(),
      "published message catalog row must exist"
    );
    let stored_raw = plane
      .read_message_raw(tid, acct_id, msg_id)
      .await
      .expect("read published raw body");
    assert!(!stored_raw.is_empty());
    let listed = raw_obj
      .list_page(&ListPageReq::prefix(&format!("mail/{}/", tid.get()), 128))
      .await
      .expect("list tenant objects");
    assert_eq!(
      listed.item_li.len(),
      published_keys.len(),
      "published object set must exactly match staged keys"
    );
    for key_str in &published_keys {
      assert_present(&raw_obj, key_str, "published object").await;
    }
    assert_eq!(
      reclaim_entry_cnt(&kv, tid).await,
      0,
      "committed publish must resolve its reclaim guard entry"
    );

    let pass_after = svc_b_kv.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_b_kv.ctrl,
      pass_after.saturating_add(2),
      Duration::from_secs(10),
      "post-publish service B passes",
    )
    .await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      0,
      "published objects must stay intact after rescan"
    );
    assert_present(
      &raw_obj,
      &staged_keys[0],
      "published raw after service B rescan",
    )
    .await;

    stop_a.trigger();
    stop_b.trigger();
    for handle in handle_li_a {
      handle
        .await
        .expect("join service A")
        .expect("service A shutdown ok");
    }
    for handle in handle_li_b {
      handle
        .await
        .expect("join service B")
        .expect("service B shutdown ok");
    }
  }));
}

#[test]
fn if177_mail_service_background_reclaim_converges_undetermined_commits() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let raw_obj = MemObjStore::new();
    let (pause_obj, ctrl) = PauseObjStore::new(raw_obj.clone());
    let (tid, acct_id) = setup_mailbox(&kv, &pause_obj, "undetermined.example").await;
    let plane = MailPlane::new(kv.clone(), pause_obj.clone()).expect("mail plane");
    let fault_kv = FaultKvStore::new(kv.clone());
    let fault_plane = MailPlane::new(fault_kv.clone(), pause_obj.clone()).expect("fault plane");
    let to_li = vec![String::from("alice@undetermined.example")];

    // Lost commit ack where the catalog transaction actually committed.
    let committed_att = b"committed-ack-att".to_vec();
    let committed_input = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "sender@undetermined.example",
      envelope_to_li: &to_li,
      rfc_message_id: "<committed-ack@undetermined.example>",
      subject: "committed-ack",
      snippet: "committed-ack",
      auth_result_mask: 0,
      raw_eml: SAMPLE_RAW_EML,
      now_ms: 100,
    };
    let committed_att_li = [AttachmentInput {
      file_name: "ack.bin",
      content_type_code: 3,
      content_type_raw: None,
      disposition: 2,
      data: &committed_att,
    }];
    fault_kv
      .ctrl
      .commit_fault
      .set(Some(CommitFault::LostCommitted));
    let committed_id = Cell::new(0_u64);
    let committed_err = fault_plane
      .store_inbound_message_with(
        tid,
        acct_id,
        &committed_input,
        &committed_att_li,
        |_, rec| {
          committed_id.set(rec.message_id);
          Ok::<(), Error>(())
        },
      )
      .await
      .expect_err("lost committed ack must surface KvErr::Undetermined");
    assert!(matches!(committed_err, Error::Kv(KvErr::Undetermined)));
    let committed_id = committed_id.get();
    assert!(committed_id > 0);
    let committed_raw_key = raw_object_key(tid.get(), acct_id, committed_id);
    let committed_att_key = attachment_object_key(tid.get(), acct_id, committed_id, 0);
    assert_present(&raw_obj, &committed_raw_key, "committed raw").await;
    assert_present(&raw_obj, &committed_att_key, "committed attachment").await;
    assert_eq!(reclaim_entry_cnt(&kv, tid).await, 1);

    // Restart mail service on the same storage; background reclaim must resolve the guard only.
    let stop_first = Shutdown::new();
    let port_first = free_mail_port();
    let svc_kv_first = FaultKvStore::new(kv.clone());
    let handle_li_first = spawn_mail_listeners(
      svc_kv_first.clone(),
      pause_obj.clone(),
      &stop_first,
      mail_cfg_for_port("undetermined-1.example", port_first),
      mail_keyring(),
    )
    .expect("spawn first restarted service");
    wait_reclaim_empty(&kv, tid, Duration::from_secs(5)).await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      0,
      "committed lost-ack message must not lose objects"
    );
    assert_present(&raw_obj, &committed_raw_key, "committed raw after restart").await;
    assert_present(
      &raw_obj,
      &committed_att_key,
      "committed attachment after restart",
    )
    .await;
    assert_eq!(
      plane
        .read_message_raw(tid, acct_id, committed_id)
        .await
        .expect("read committed raw"),
      SAMPLE_RAW_EML
    );
    assert_eq!(
      plane
        .read_attachment(tid, acct_id, committed_id, 0)
        .await
        .expect("read committed attachment"),
      committed_att
    );
    stop_first.trigger();
    for handle in handle_li_first {
      handle
        .await
        .expect("join first restarted listener")
        .expect("first restarted shutdown ok");
    }

    // Lost commit ack where the catalog transaction actually rolled back.
    let rolled_att = b"rolled-back-att".to_vec();
    let rolled_input = InboundMessageInput {
      bucket_resource_id: 1,
      envelope_from: "sender@undetermined.example",
      envelope_to_li: &to_li,
      rfc_message_id: "<rolled-back@undetermined.example>",
      subject: "rolled-back",
      snippet: "rolled-back",
      auth_result_mask: 0,
      raw_eml: SAMPLE_RAW_EML,
      now_ms: 200,
    };
    let rolled_att_li = [AttachmentInput {
      file_name: "rolled.bin",
      content_type_code: 3,
      content_type_raw: None,
      disposition: 2,
      data: &rolled_att,
    }];
    fault_kv
      .ctrl
      .commit_fault
      .set(Some(CommitFault::LostRolledBack));
    let rolled_id = Cell::new(0_u64);
    let rolled_err = fault_plane
      .store_inbound_message_with(tid, acct_id, &rolled_input, &rolled_att_li, |_, rec| {
        rolled_id.set(rec.message_id);
        Ok::<(), Error>(())
      })
      .await
      .expect_err("lost rolled-back ack must surface KvErr::Undetermined");
    assert!(matches!(rolled_err, Error::Kv(KvErr::Undetermined)));
    let rolled_id = rolled_id.get();
    assert!(rolled_id > 0);
    let rolled_raw_key = raw_object_key(tid.get(), acct_id, rolled_id);
    let rolled_att_key = attachment_object_key(tid.get(), acct_id, rolled_id, 0);
    assert_present(&raw_obj, &rolled_raw_key, "rolled-back raw").await;
    assert_present(&raw_obj, &rolled_att_key, "rolled-back attachment").await;
    assert!(
      plane
        .get_message(tid, acct_id, rolled_id)
        .await
        .expect("get rolled-back message")
        .is_none()
    );

    let stop_second = Shutdown::new();
    let port_second = free_mail_port();
    let svc_kv_second = FaultKvStore::new(kv.clone());
    let handle_li_second = spawn_mail_listeners(
      svc_kv_second.clone(),
      pause_obj.clone(),
      &stop_second,
      mail_cfg_for_port("undetermined-2.example", port_second),
      mail_keyring(),
    )
    .expect("spawn second restarted service");
    wait_all_missing(
      &raw_obj,
      &[rolled_raw_key.clone(), rolled_att_key.clone()],
      Duration::from_secs(10),
    )
    .await;
    wait_reclaim_empty(&kv, tid, Duration::from_secs(5)).await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      2,
      "only the rolled-back raw body and attachment may be deleted"
    );
    assert_present(
      &raw_obj,
      &committed_raw_key,
      "committed raw after rollback cleanup",
    )
    .await;
    assert_present(
      &raw_obj,
      &committed_att_key,
      "committed attachment after rollback cleanup",
    )
    .await;
    assert_eq!(
      plane
        .read_message_raw(tid, acct_id, committed_id)
        .await
        .expect("read committed raw after cleanup"),
      SAMPLE_RAW_EML
    );
    assert_eq!(
      plane
        .read_attachment(tid, acct_id, committed_id, 0)
        .await
        .expect("read committed attachment after cleanup"),
      committed_att
    );

    let pass_base = svc_kv_second.ctrl.pass_cnt.get();
    wait_pass_after(
      &svc_kv_second.ctrl,
      pass_base.saturating_add(2),
      Duration::from_secs(5),
      "post-cleanup restarted passes",
    )
    .await;
    assert_eq!(
      ctrl.delete_call_cnt.get(),
      2,
      "repeated background passes must not delete again"
    );

    stop_second.trigger();
    for handle in handle_li_second {
      handle
        .await
        .expect("join second restarted listener")
        .expect("second restarted shutdown ok");
    }
  }));
}
