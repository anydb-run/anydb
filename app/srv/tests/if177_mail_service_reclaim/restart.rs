use core::{pin::pin, time::Duration};
use std::net::{IpAddr, Ipv6Addr, SocketAddr};

use anydb_mail_core::{
  AttachmentInput, InboundMessageInput, MailPlane, attachment_object_key, raw_object_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_srv::service::{MailPortOpt, spawn_mail_listener_for_role, spawn_mail_listeners};
use hio::{Either, Runtime, select, spawn_local};
use hio_exec::sleep;
use hio_smtp::ServerRole;
use sd_reload::DrainGate;

use super::support::*;

#[test]
fn if177_mail_service_reclaims_batches_across_restart_and_cancels_on_shutdown() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let raw_obj = MemObjStore::new();
    let (pause_obj, ctrl) = PauseObjStore::new(raw_obj.clone());
    let (tid, acct_id) = setup_mailbox(&kv, &pause_obj, "reclaim.example").await;
    let plane = MailPlane::new(kv.clone(), pause_obj.clone()).expect("mail plane");
    let to_li = vec![String::from("alice@reclaim.example")];

    // Stage 80 deleted messages (160 objects) so reclaiming crosses the 64-entry batch limit.
    let mut reclaim_expect_keys = Vec::with_capacity(162);
    for idx in 0_u64..80 {
      let att_bytes = format!("deleted-att-{idx}").into_bytes();
      let att_li = [AttachmentInput {
        file_name: "del.bin",
        content_type_code: 3,
        content_type_raw: None,
        disposition: 2,
        data: &att_bytes,
      }];
      let msg = plane
        .store_inbound_message(
          tid,
          acct_id,
          &InboundMessageInput {
            bucket_resource_id: 1,
            envelope_from: "sender@reclaim.example",
            envelope_to_li: &to_li,
            rfc_message_id: &format!("<del-{idx}@reclaim.example>"),
            subject: "deleted",
            snippet: "deleted",
            auth_result_mask: 0,
            raw_eml: SAMPLE_RAW_EML,
            now_ms: 100 + idx,
          },
          &att_li,
        )
        .await
        .expect("store deleted message");
      reclaim_expect_keys.push(raw_object_key(tid.get(), acct_id, msg.message_id));
      reclaim_expect_keys.push(attachment_object_key(tid.get(), acct_id, msg.message_id, 0));
      let deleted = plane
        .delete_message(tid, acct_id, msg.message_id)
        .await
        .expect("delete message");
      assert!(deleted);
    }

    // Keep one live published message intact throughout every reclamation pass.
    let live_att = b"keep-live-payload".to_vec();
    let live_msg = plane
      .store_inbound_message(
        tid,
        acct_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "sender@reclaim.example",
          envelope_to_li: &to_li,
          rfc_message_id: "<live@reclaim.example>",
          subject: "live",
          snippet: "live",
          auth_result_mask: 0,
          raw_eml: SAMPLE_RAW_EML,
          now_ms: 1_000,
        },
        &[AttachmentInput {
          file_name: "keep.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: &live_att,
        }],
      )
      .await
      .expect("store live message");
    let live_raw_key = raw_object_key(tid.get(), acct_id, live_msg.message_id);
    let live_att_key = attachment_object_key(tid.get(), acct_id, live_msg.message_id, 0);

    // Inject a partial multi-attachment failure leaving orphan raw + part/0 objects with an old lease.
    let before_orphan_puts = ctrl.put_keys.borrow().len();
    *ctrl.fail_put_substr.borrow_mut() = Some(String::from("/part/1"));
    let orphan_err = plane
      .store_inbound_message(
        tid,
        acct_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "sender@reclaim.example",
          envelope_to_li: &to_li,
          rfc_message_id: "<orphan@reclaim.example>",
          subject: "orphan",
          snippet: "orphan",
          auth_result_mask: 0,
          raw_eml: SAMPLE_RAW_EML,
          now_ms: 1_000,
        },
        &[
          AttachmentInput {
            file_name: "p0.bin",
            content_type_code: 3,
            content_type_raw: None,
            disposition: 2,
            data: b"orphan-part0",
          },
          AttachmentInput {
            file_name: "p1.bin",
            content_type_code: 3,
            content_type_raw: None,
            disposition: 2,
            data: b"orphan-part1",
          },
        ],
      )
      .await;
    *ctrl.fail_put_substr.borrow_mut() = None;
    assert!(
      orphan_err.is_err(),
      "injected /part/1 failure should abort store"
    );
    let orphan_keys = ctrl.put_keys.borrow()[before_orphan_puts..].to_vec();
    assert_eq!(
      orphan_keys.len(),
      2,
      "failed publish must stage raw and /part/0"
    );
    reclaim_expect_keys.extend(orphan_keys);

    // Hold one active in-flight publish mid-flight so its staged raw object stays protected.
    let before_inflight_puts = ctrl.put_keys.borrow().len();
    *ctrl.pause_put_substr.borrow_mut() = Some(String::from("/part/0"));
    ctrl.hold_put.set(true);
    let inflight_plane = MailPlane::new(kv.clone(), pause_obj.clone()).expect("inflight plane");
    let inflight_to = to_li.clone();
    let inflight_task = spawn_local(async move {
      inflight_plane
        .store_inbound_message(
          tid,
          acct_id,
          &InboundMessageInput {
            bucket_resource_id: 1,
            envelope_from: "sender@reclaim.example",
            envelope_to_li: &inflight_to,
            rfc_message_id: "<inflight@reclaim.example>",
            subject: "inflight",
            snippet: "inflight",
            auth_result_mask: 0,
            raw_eml: SAMPLE_RAW_EML,
            now_ms: unix_now_ms(),
          },
          &[AttachmentInput {
            file_name: "active.bin",
            content_type_code: 3,
            content_type_raw: None,
            disposition: 2,
            data: b"active-inflight-part",
          }],
        )
        .await
    });
    wait_flag(
      &ctrl.paused_on_put,
      &ctrl.pause_put_hit,
      Duration::from_secs(2),
      "in-flight attachment put pause",
    )
    .await;
    let inflight_raw_key = ctrl.put_keys.borrow()[before_inflight_puts].clone();
    assert!(
      inflight_raw_key.ends_with("/raw.eml"),
      "unexpected staged raw key {inflight_raw_key}"
    );
    assert_present(&raw_obj, &inflight_raw_key, "in-flight raw").await;

    // Pause during the second reclaim batch (after 130 object deletes > 64 * 2).
    ctrl.pause_delete_after.set(Some(130));
    let stop_first = Shutdown::new();
    let port_first = free_mail_port();
    let handle_li_first = spawn_mail_listeners(
      kv.clone(),
      pause_obj.clone(),
      &stop_first,
      mail_cfg_for_port("reclaim-1.example", port_first),
      mail_keyring(),
    )
    .expect("spawn first mail listeners");

    wait_flag(
      &ctrl.paused_on_delete,
      &ctrl.pause_delete_hit,
      Duration::from_secs(5),
      "batch-2 delete pause",
    )
    .await;
    assert_eq!(ctrl.delete_cnt.get(), 130);
    assert_present(&raw_obj, &live_raw_key, "live raw").await;
    assert_present(&raw_obj, &live_att_key, "live attachment").await;
    assert_present(&raw_obj, &inflight_raw_key, "in-flight raw during sweep").await;

    // Trigger Shutdown while batch-2 delete is blocked; loop cancellation must return promptly.
    stop_first.trigger();
    let mut stop_deadline = pin!(sleep(Duration::from_secs(2)));
    for handle in handle_li_first {
      let mut join_fut = pin!(handle);
      match select(&mut stop_deadline, &mut join_fut).await {
        Either::Left(()) => panic!("shutdown hung with paused reclaim pass"),
        Either::Right(res) => {
          res
            .expect("join first listener")
            .expect("listener shutdown ok");
        }
      }
    }

    // Complete the in-flight publish after shutdown and verify its objects remain intact.
    *ctrl.pause_put_substr.borrow_mut() = None;
    ctrl.hold_put.set(false);
    ctrl.resume_put.notify_one();
    let inflight_msg = inflight_task
      .await
      .expect("join inflight task")
      .expect("inflight publish commit");
    let inflight_att_key = attachment_object_key(tid.get(), acct_id, inflight_msg.message_id, 0);
    assert_present(&raw_obj, &inflight_raw_key, "committed inflight raw").await;
    assert_present(&raw_obj, &inflight_att_key, "committed inflight att").await;

    // Restart mail service on the same KV/Obj stores; it must resume from cursor and finish all 162 deletes.
    ctrl.pause_delete_after.set(None);
    let stop_second = Shutdown::new();
    let port_second = free_mail_port();
    let handle_li_second = spawn_mail_listeners(
      kv.clone(),
      pause_obj,
      &stop_second,
      mail_cfg_for_port("reclaim-2.example", port_second),
      mail_keyring(),
    )
    .expect("spawn restarted mail listeners");

    wait_all_missing(&raw_obj, &reclaim_expect_keys, Duration::from_secs(5)).await;
    assert_present(&raw_obj, &live_raw_key, "live raw after restart").await;
    assert_present(&raw_obj, &live_att_key, "live attachment after restart").await;
    assert_present(&raw_obj, &inflight_raw_key, "inflight raw after restart").await;
    assert_present(&raw_obj, &inflight_att_key, "inflight att after restart").await;
    assert!(
      plane
        .get_message(tid, acct_id, live_msg.message_id)
        .await
        .expect("get live")
        .is_some()
    );
    assert!(
      plane
        .get_message(tid, acct_id, inflight_msg.message_id)
        .await
        .expect("get inflight")
        .is_some()
    );

    stop_second.trigger();
    for handle in handle_li_second {
      handle
        .await
        .expect("join restarted listener")
        .expect("restarted shutdown ok");
    }
  }));
}

#[test]
fn if177_single_role_listener_reclaims_and_stops_on_drain_and_shutdown() {
  Runtime::new().expect("rt").block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let (tid, acct_id) = setup_mailbox(&kv, &obj, "role-reclaim.example").await;
    let plane = MailPlane::new(kv.clone(), obj.clone()).expect("mail plane");
    let to_li = vec![String::from("alice@role-reclaim.example")];

    let del_msg = plane
      .store_inbound_message(
        tid,
        acct_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "sender@role-reclaim.example",
          envelope_to_li: &to_li,
          rfc_message_id: "<role-del@role-reclaim.example>",
          subject: "del",
          snippet: "del",
          auth_result_mask: 0,
          raw_eml: SAMPLE_RAW_EML,
          now_ms: 200,
        },
        &[AttachmentInput {
          file_name: "d.bin",
          content_type_code: 3,
          content_type_raw: None,
          disposition: 2,
          data: b"role-del-att",
        }],
      )
      .await
      .expect("store role deleted");
    assert!(
      plane
        .delete_message(tid, acct_id, del_msg.message_id)
        .await
        .expect("delete role msg")
    );

    let live_msg = plane
      .store_inbound_message(
        tid,
        acct_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "sender@role-reclaim.example",
          envelope_to_li: &to_li,
          rfc_message_id: "<role-live@role-reclaim.example>",
          subject: "live",
          snippet: "live",
          auth_result_mask: 0,
          raw_eml: SAMPLE_RAW_EML,
          now_ms: 201,
        },
        &[],
      )
      .await
      .expect("store role live");

    let stop = Shutdown::new();
    let gate = DrainGate::new();
    let port = free_mail_port();
    let cfg = mail_cfg_for_port("role-reclaim.example", port);
    let keyring = mail_keyring();
    let addr = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port);
    let handle = spawn_mail_listener_for_role(
      kv,
      obj.clone(),
      &stop,
      MailPortOpt {
        mail_cfg: &cfg,
        addr,
        role: ServerRole::Inbound25,
        gate: Some(gate.clone()),
        dkim_keyring: &keyring,
      },
    )
    .expect("spawn single role listener");

    let deleted_keys = vec![
      raw_object_key(tid.get(), acct_id, del_msg.message_id),
      attachment_object_key(tid.get(), acct_id, del_msg.message_id, 0),
    ];
    wait_all_missing(&obj, &deleted_keys, Duration::from_secs(5)).await;
    assert_present(
      &obj,
      &raw_object_key(tid.get(), acct_id, live_msg.message_id),
      "role live raw",
    )
    .await;

    gate.begin_drain();
    stop.trigger();
    handle
      .await
      .expect("join single role listener")
      .expect("single role shutdown ok");
  }));
}
