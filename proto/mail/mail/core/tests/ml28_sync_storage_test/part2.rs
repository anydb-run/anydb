use super::*;

#[test]
fn ml28_email_threading_by_message_id_in_reply_to_references_and_subject_base() {
  assert_eq!(
    normalize_subject_base("Re: [AnyDB] Fwd: Re[2]:   Quarterly   Report "),
    "Quarterly Report"
  );

  let hdrs = parse_thread_headers(
    b"From: a@example.com\r\nMessage-ID: <Reply2@Example.COM>\r\nIn-Reply-To: <Root@Example.COM>\r\nReferences: <Root@Example.COM>\r\n\t<Other@Example.COM>\r\nDate: Wed, 25 Dec 2024 12:30:00 +0000\r\n\r\nhi",
    "",
    "",
    999,
  );
  assert_eq!(hdrs.message_id_norm, "reply2@example.com");
  assert_eq!(hdrs.in_reply_to_norm, "root@example.com");
  assert_eq!(
    hdrs.references_li,
    vec!["root@example.com", "other@example.com"]
  );
  assert_eq!(hdrs.sent_at_ms, 1_735_129_800_000);

  // Invalid calendar dates (such as Feb 31 in 2026) are rejected by `civil_date` and fall back to internal date.
  assert_eq!(
    civil_date::parse_rfc2822_ms("31 Feb 2026 00:00:00 +0000"),
    None
  );
  let invalid_date_hdrs = parse_thread_headers(
    b"From: a@example.com\r\nDate: 31 Feb 2026 00:00:00 +0000\r\n\r\nhi",
    "",
    "",
    999,
  );
  assert_eq!(invalid_date_hdrs.sent_at_ms, 999);

  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tid = tenant(9);
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "thread.example", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "carol",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("account");
    let rcpts = vec!["carol@thread.example".to_owned()];

    let root_raw = b"From: s@ext.example\r\nSubject: Re: Design Spec\r\nMessage-ID: <msg-1@ext.example>\r\nDate: Wed, 25 Dec 2024 10:00:00 +0000\r\n\r\nfirst";
    let reply_raw = b"From: t@ext.example\r\nSubject: Re: [Team] Design Spec\r\nMessage-ID: <msg-2@ext.example>\r\nIn-Reply-To: <msg-1@ext.example>\r\nDate: Wed, 25 Dec 2024 10:05:00 +0000\r\n\r\nsecond";
    let grand_raw = b"From: s@ext.example\r\nSubject: Fwd: Design Spec\r\nMessage-ID: <msg-3@ext.example>\r\nReferences: <msg-1@ext.example> <msg-2@ext.example>\r\n\r\nthird";
    let unrelated_raw = b"From: u@ext.example\r\nSubject: Separate\r\nMessage-ID: <other-99@ext.example>\r\n\r\nunrelated";

    let m1 = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@ext.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<msg-1@ext.example>",
          subject: "Re: Design Spec",
          snippet: "first",
          auth_result_mask: 0,
          raw_eml: root_raw,
          now_ms: 100,
        },
        &[],
      )
      .await
      .expect("m1");
    let m2 = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "t@ext.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<msg-2@ext.example>",
          subject: "Re: [Team] Design Spec",
          snippet: "second",
          auth_result_mask: 0,
          raw_eml: reply_raw,
          now_ms: 200,
        },
        &[],
      )
      .await
      .expect("m2");
    let m3 = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@ext.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<msg-3@ext.example>",
          subject: "Fwd: Design Spec",
          snippet: "third",
          auth_result_mask: 0,
          raw_eml: grand_raw,
          now_ms: 300,
        },
        &[],
      )
      .await
      .expect("m3");
    let m4 = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "u@ext.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<other-99@ext.example>",
          subject: "Separate",
          snippet: "unrelated",
          auth_result_mask: 0,
          raw_eml: unrelated_raw,
          now_ms: 400,
        },
        &[],
      )
      .await
      .expect("m4");

    assert_eq!(m1.thread_id, m1.message_id);
    assert_eq!(m2.thread_id, m1.thread_id);
    assert_eq!(m3.thread_id, m1.thread_id);
    assert_ne!(m4.thread_id, m1.thread_id);

    let meta3 = plane
      .get_message_meta(tid, acct.account_id, m3.message_id)
      .await
      .expect("meta3")
      .expect("exists");
    assert_eq!(meta3.subject_base, "Design Spec");
    assert_eq!(meta3.thread_id, m1.thread_id);
    assert_eq!(
      meta3.references_li().expect("refs"),
      vec!["msg-1@ext.example", "msg-2@ext.example"]
    );
    assert!(!meta3.envelope_compact.is_empty());
    assert!(!meta3.bodystructure_compact.is_empty());

    let anchors = plane
      .list_thread_anchors(tid, acct.account_id, m1.thread_id)
      .await
      .expect("anchors");
    assert_eq!(anchors.len(), 3);
  }));
}

#[test]
fn rv58_04_folder_cycle_guard_sync_modseq_thread_merge_and_bounded_isolation() {
  use anydb_mail_core::{MESSAGE_BOUNCED, raw_object_key};
  use anydb_spi_obj::{ObjKey, ObjStore, PutCond};

  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tid = tenant(11);
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "rv58.example", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    let acct1 = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "acct1",
        password: b"pw1",
        principal_id: None,
        storage_quota_byte: 8 * 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("acct1");
    let acct2 = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "acct2",
        password: b"pw2",
        principal_id: None,
        storage_quota_byte: 8 * 1024 * 1024,
        now_ms: 11,
      })
      .await
      .expect("acct2");

    // 1. Folder cycle rejection (`A -> B -> C`, reparenting A under C fails) + highest_mod_seq sync.
    let fa = plane
      .create_folder(&CreateFolderReq {
        tenant_id: tid,
        account_id: acct1.account_id,
        parent_id: 0,
        name: "A",
        special_use_mask: SPECIAL_USE_NONE,
        subscribed: true,
        now_ms: 20,
      })
      .await
      .expect("fa");
    let fb = plane
      .create_folder(&CreateFolderReq {
        tenant_id: tid,
        account_id: acct1.account_id,
        parent_id: fa.folder_id,
        name: "B",
        special_use_mask: SPECIAL_USE_NONE,
        subscribed: true,
        now_ms: 21,
      })
      .await
      .expect("fb");
    let fc = plane
      .create_folder(&CreateFolderReq {
        tenant_id: tid,
        account_id: acct1.account_id,
        parent_id: fb.folder_id,
        name: "C",
        special_use_mask: SPECIAL_USE_NONE,
        subscribed: true,
        now_ms: 22,
      })
      .await
      .expect("fc");
    assert!(matches!(
      plane
        .rename_folder(&RenameFolderReq {
          tenant_id: tid,
          account_id: acct1.account_id,
          folder_id: fa.folder_id,
          new_parent_id: fc.folder_id,
          new_name: "A",
          now_ms: 23,
        })
        .await,
      Err(Error::InvalidArgument(_))
    ));
    let sub_fc = plane
      .set_folder_subscribed(tid, acct1.account_id, fc.folder_id, false, 24)
      .await
      .expect("sub");
    let sync_sub = plane
      .get_sync_state(tid, acct1.account_id)
      .await
      .expect("sync")
      .expect("exists");
    assert_eq!(sub_fc.highest_mod_seq, sync_sub.mailbox_state_mod_seq);
    assert!(sub_fc.highest_mod_seq > fc.highest_mod_seq);

    let renamed_fc = plane
      .rename_folder(&RenameFolderReq {
        tenant_id: tid,
        account_id: acct1.account_id,
        folder_id: fc.folder_id,
        new_parent_id: fb.folder_id,
        new_name: "C2",
        now_ms: 25,
      })
      .await
      .expect("rename");
    let sync_ren = plane
      .get_sync_state(tid, acct1.account_id)
      .await
      .expect("sync")
      .expect("exists");
    assert_eq!(renamed_fc.highest_mod_seq, sync_ren.mailbox_state_mod_seq);
    assert!(renamed_fc.highest_mod_seq > sub_fc.highest_mod_seq);

    // Same-tenant account 2 creates folder & keyword; account 1 lists/deletes stay isolated.
    let _a2_folder = plane
      .create_folder(&CreateFolderReq {
        tenant_id: tid,
        account_id: acct2.account_id,
        parent_id: 0,
        name: "Acct2Only",
        special_use_mask: SPECIAL_USE_NONE,
        subscribed: true,
        now_ms: 26,
      })
      .await
      .expect("a2 folder");
    let _ = plane
      .get_or_create_keyword_slot(tid, acct2.account_id, "$OtherAcct", 27)
      .await
      .expect("a2 kw");
    let acct1_folders = plane
      .list_folders(tid, acct1.account_id)
      .await
      .expect("list1");
    assert!(
      acct1_folders
        .iter()
        .all(|f| f.account_id == acct1.account_id)
    );
    assert!(!acct1_folders.iter().any(|f| f.name == "Acct2Only"));
    assert!(
      plane
        .list_keywords(tid, acct1.account_id)
        .await
        .expect("kw1")
        .is_empty()
    );
    assert!(
      plane
        .delete_folder(tid, acct1.account_id, fc.folder_id, 28)
        .await
        .expect("del c")
    );
    assert!(
      plane
        .delete_folder(tid, acct1.account_id, fb.folder_id, 29)
        .await
        .expect("del b")
    );
    assert!(
      plane
        .delete_folder(tid, acct1.account_id, fa.folder_id, 30)
        .await
        .expect("del a")
    );

    // 2. Thread merge converges ALL anchors, MessageRecords, and MailMessageMetaRecords + sync mod_seq.
    let rcpts = vec!["acct1@rv58.example".to_owned()];
    let raw_t1_a = b"From: a@ex\r\nMessage-ID: <t1a@ex>\r\nSubject: T1\r\n\r\na";
    let raw_t1_b =
      b"From: a@ex\r\nMessage-ID: <t1b@ex>\r\nIn-Reply-To: <t1a@ex>\r\nSubject: Re: T1\r\n\r\nb";
    let raw_t2_a = b"From: b@ex\r\nMessage-ID: <t2a@ex>\r\nSubject: T2\r\n\r\nc";
    let raw_t2_b =
      b"From: b@ex\r\nMessage-ID: <t2b@ex>\r\nIn-Reply-To: <t2a@ex>\r\nSubject: Re: T2\r\n\r\nd";
    let raw_merge = b"From: m@ex\r\nMessage-ID: <merge@ex>\r\nReferences: <t1b@ex> <t2b@ex>\r\nSubject: Merged\r\n\r\ne";

    let mut msgs = Vec::new();
    for (idx, (mid, raw)) in [
      ("<t1a@ex>", raw_t1_a.as_slice()),
      ("<t1b@ex>", raw_t1_b.as_slice()),
      ("<t2a@ex>", raw_t2_a.as_slice()),
      ("<t2b@ex>", raw_t2_b.as_slice()),
      ("<merge@ex>", raw_merge.as_slice()),
    ]
    .into_iter()
    .enumerate()
    {
      let m = plane
        .store_inbound_message(
          tid,
          acct1.account_id,
          &InboundMessageInput {
            bucket_resource_id: 1,
            envelope_from: "s@ex",
            envelope_to_li: &rcpts,
            rfc_message_id: mid,
            subject: "Sub",
            snippet: "body",
            auth_result_mask: 0,
            raw_eml: raw,
            now_ms: 100 + idx as u64,
          },
          &[],
        )
        .await
        .expect("store thread msg");
      msgs.push(m);
    }
    let expected_tid = msgs[0].thread_id.min(msgs[2].thread_id);
    for m in &msgs {
      let fresh = plane
        .get_message(tid, acct1.account_id, m.message_id)
        .await
        .expect("get msg")
        .expect("exists");
      let meta = plane
        .get_message_meta(tid, acct1.account_id, m.message_id)
        .await
        .expect("get meta")
        .expect("exists");
      assert_eq!(fresh.thread_id, expected_tid);
      assert_eq!(meta.thread_id, expected_tid);
    }
    let anchors = plane
      .list_thread_anchors(tid, acct1.account_id, expected_tid)
      .await
      .expect("anchors");
    assert_eq!(anchors.len(), 5);
    assert!(
      plane
        .list_thread_anchors(tid, acct1.account_id, msgs[2].thread_id)
        .await
        .expect("old anchors")
        .is_empty()
    );

    // 3. mark_message_bounced bumps MessageRecord.mod_seq, folder.highest_mod_seq, and sync.email_state_mod_seq.
    let pre_bounce_sync = plane
      .get_sync_state(tid, acct1.account_id)
      .await
      .expect("sync")
      .expect("exists");
    let bounced = plane
      .mark_message_bounced(tid, acct1.account_id, msgs[0].message_id, 200)
      .await
      .expect("bounce")
      .expect("msg");
    assert_eq!(bounced.state, MESSAGE_BOUNCED);
    assert!(bounced.mod_seq > pre_bounce_sync.last_mod_seq);
    let post_bounce_sync = plane
      .get_sync_state(tid, acct1.account_id)
      .await
      .expect("sync")
      .expect("exists");
    let post_inbox = plane
      .get_folder(tid, acct1.account_id, FOLDER_INBOX)
      .await
      .expect("inbox")
      .expect("exists");
    assert_eq!(post_bounce_sync.email_state_mod_seq, bounced.mod_seq);
    assert!(post_inbox.highest_mod_seq >= bounced.mod_seq);

    // 4. Bounded multi-batch prune_vanished_before (> 256 tombstones) + index-backed pagination.
    let mut del_ids = Vec::new();
    let baseline = post_bounce_sync.last_mod_seq;
    for idx in 0..300_u64 {
      let raw = b"From: b@ex\r\nSubject: bulk\r\n\r\nhi";
      let m = plane
        .store_inbound_message(
          tid,
          acct1.account_id,
          &InboundMessageInput {
            bucket_resource_id: 1,
            envelope_from: "b@ex",
            envelope_to_li: &rcpts,
            rfc_message_id: &format!("<bulk-{idx}@ex>"),
            subject: "bulk",
            snippet: "hi",
            auth_result_mask: 0,
            raw_eml: raw,
            now_ms: 300 + idx,
          },
          &[],
        )
        .await
        .expect("bulk");
      del_ids.push(m.message_id);
    }
    for id in &del_ids {
      assert!(
        plane
          .delete_message(tid, acct1.account_id, *id)
          .await
          .expect("del")
      );
    }
    let page = plane
      .query_vanished_since_limited(tid, acct1.account_id, Some(FOLDER_INBOX), baseline, 50)
      .await
      .expect("paged vanished");
    assert_eq!(page.item_li.len(), 50);
    let mid_seq = page.item_li[49].mod_seq;
    let pruned = plane
      .prune_vanished_before(tid, acct1.account_id, mid_seq, 900)
      .await
      .expect("prune");
    assert_eq!(pruned, 50);
    let full_after = plane
      .query_vanished_since_limited(tid, acct1.account_id, Some(FOLDER_INBOX), 0, 500)
      .await
      .expect("remaining");
    assert_eq!(full_after.item_li.len(), 250);

    // 5. read_referenced_raw propagates Error::InvalidRow on corrupted raw blob hash rather than masking it.
    let key = ObjKey::parse(&raw_object_key(
      tid.get(),
      acct1.account_id,
      msgs[1].message_id,
    ))
    .expect("key");
    plane
      .obj()
      .put(&key, b"corrupted-payload", PutCond::overwrite())
      .await
      .expect("corrupt obj");
    assert!(matches!(
      plane
        .read_referenced_raw(tid, acct1.account_id, msgs[1].message_id)
        .await,
      Err(Error::InvalidRow(_))
    ));
  }));
}

#[test]
fn ml28_folded_references_header_threads_through_shared_mime_stream_parser() {
  // Folded References must expand to the same chain shape as the single-line form.
  let folded_raw = b"From: s@ext.example\r\nSubject: Re: Folded Design\r\nMessage-ID: <msg-3@ext.example>\r\nReferences: <msg-1@ext.example>\r\n\t<msg-2@ext.example>\r\n <msg-4@ext.example>\r\nDate: Wed, 25 Dec 2024 10:10:00 +0000\r\n\r\nfolded";
  let single_raw = b"From: s@ext.example\r\nSubject: Re: Folded Design\r\nMessage-ID: <msg-3@ext.example>\r\nReferences: <msg-1@ext.example> <msg-2@ext.example> <msg-4@ext.example>\r\nDate: Wed, 25 Dec 2024 10:10:00 +0000\r\n\r\nfolded";

  let folded_hdr = parse_thread_headers(folded_raw, "", "", 999);
  let single_hdr = parse_thread_headers(single_raw, "", "", 999);
  assert_eq!(folded_hdr, single_hdr);
  assert_eq!(folded_hdr.message_id_norm, "msg-3@ext.example");
  assert_eq!(
    folded_hdr.references_li,
    vec![
      "msg-1@ext.example",
      "msg-2@ext.example",
      "msg-4@ext.example"
    ]
  );
  assert_eq!(folded_hdr.sent_at_ms, 1_735_121_400_000);

  let res: Result<(), Error> = block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new())?;
    let tid = tenant(13);
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await?;
    let (dom, _) = plane
      .create_domain(tid, "fold.example", 1, pool.pool_id, 1)
      .await?;
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "dave",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 10,
      })
      .await?;
    let rcpts = vec!["dave@fold.example".to_owned()];

    let root_raw = b"From: s@ext.example\r\nSubject: Folded Design\r\nMessage-ID: <msg-1@ext.example>\r\nDate: Wed, 25 Dec 2024 10:00:00 +0000\r\n\r\nroot";
    let root = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "s@ext.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<msg-1@ext.example>",
          subject: "Folded Design",
          snippet: "root",
          auth_result_mask: 0,
          raw_eml: root_raw,
          now_ms: 100,
        },
        &[],
      )
      .await?;

    // Inbound delivery reuses ParsedMail.references, so the folded child joins the root thread.
    let child = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "t@ext.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<msg-3@ext.example>",
          subject: "Re: Folded Design",
          snippet: "folded",
          auth_result_mask: 0,
          raw_eml: folded_raw,
          now_ms: 200,
        },
        &[],
      )
      .await?;
    assert_eq!(child.thread_id, root.thread_id);

    let Some(meta) = plane
      .get_message_meta(tid, acct.account_id, child.message_id)
      .await?
    else {
      return Err(Error::NotFound);
    };
    assert_eq!(meta.thread_id, root.thread_id);
    assert_eq!(
      meta.references_li()?,
      vec![
        "msg-1@ext.example",
        "msg-2@ext.example",
        "msg-4@ext.example"
      ]
    );
    Ok(())
  }));
  assert!(res.is_ok(), "folded references flow failed: {:?}", res);
}
