//! Integration tests for ML28: per-folder UIDVALIDITY/UIDNEXT, monotonic mod_seq/create_seq,
//! VANISHED tombstones + pruning, RFC822.SIZE vs storage quota accounting, custom keyword dict,
//! extended message metadata, and RFC 5256 / header-reference email threading.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  AttachmentInput, BLOB_KIND_MAILBOX, CreateAccountReq, CreateFolderReq, Error, FOLDER_ARCHIVE,
  FOLDER_DRAFTS, FOLDER_INBOX, FOLDER_JUNK, FOLDER_SENT, FOLDER_TRASH, INITIAL_MOD_SEQ_FLOOR,
  InboundMessageInput, MAX_CUSTOM_KEYWORDS, MSG_FLAG_FLAGGED, MSG_FLAG_SEEN, MailPlane,
  MoveMessageReq, ParsedInboundReq, RenameFolderReq, SPECIAL_USE_ARCHIVE, SPECIAL_USE_NONE,
  SetMessageFlagsReq, SetMessageKeywordReq, normalize_subject_base, parse_mail_raw,
  parse_thread_headers,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;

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

#[test]
fn ml28_folder_crud_independent_uid_validity_and_rfc822_size_vs_quota() {
  block_on(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tid = tenant(7);
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "ml28.example", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "alice",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 100,
      })
      .await
      .expect("account");

    // 1. Account creation provisions all 6 system folders with independent non-zero UIDVALIDITY.
    let folders = plane
      .list_folders(tid, acct.account_id)
      .await
      .expect("list folders");
    let ids: Vec<u32> = folders.iter().map(|f| f.folder_id).collect();
    assert_eq!(
      ids,
      vec![
        FOLDER_INBOX,
        FOLDER_SENT,
        FOLDER_DRAFTS,
        FOLDER_JUNK,
        FOLDER_TRASH,
        FOLDER_ARCHIVE,
      ]
    );
    let mut validities: Vec<u32> = folders.iter().map(|f| f.uid_validity).collect();
    validities.sort_unstable();
    validities.dedup();
    assert_eq!(validities.len(), 6);
    assert!(validities.iter().all(|&v| v > 0));
    assert!(folders.iter().all(|f| f.next_uid == 1 && f.subscribed));

    let sync0 = plane
      .get_sync_state(tid, acct.account_id)
      .await
      .expect("sync")
      .expect("init");
    assert_eq!(sync0.last_mod_seq, INITIAL_MOD_SEQ_FLOOR);

    // 2. Custom folder CRUD, subscription toggle, rename, system-folder protection, recreate UIDVALIDITY bump.
    let work = plane
      .create_folder(&CreateFolderReq {
        tenant_id: tid,
        account_id: acct.account_id,
        parent_id: 0,
        name: "Projects",
        special_use_mask: SPECIAL_USE_NONE,
        subscribed: false,
        now_ms: 110,
      })
      .await
      .expect("create Projects");
    assert_eq!(work.name_norm, "projects");
    assert!(!work.subscribed);
    assert!(work.uid_validity >= 100);
    assert_eq!(work.next_uid, 1);

    assert!(matches!(
      plane
        .create_folder(&CreateFolderReq {
          tenant_id: tid,
          account_id: acct.account_id,
          parent_id: 0,
          name: "projects",
          special_use_mask: SPECIAL_USE_NONE,
          subscribed: true,
          now_ms: 111,
        })
        .await,
      Err(Error::Conflict)
    ));
    assert!(matches!(
      plane
        .rename_folder(&RenameFolderReq {
          tenant_id: tid,
          account_id: acct.account_id,
          folder_id: FOLDER_INBOX,
          new_parent_id: 0,
          new_name: "MyInbox",
          now_ms: 112,
        })
        .await,
      Err(Error::InvalidArgument(_))
    ));
    assert!(matches!(
      plane
        .delete_folder(tid, acct.account_id, FOLDER_TRASH, 113)
        .await,
      Err(Error::InvalidArgument(_))
    ));

    let renamed = plane
      .rename_folder(&RenameFolderReq {
        tenant_id: tid,
        account_id: acct.account_id,
        folder_id: work.folder_id,
        new_parent_id: FOLDER_ARCHIVE,
        new_name: "Work 2026",
        now_ms: 114,
      })
      .await
      .expect("rename");
    assert_eq!(renamed.parent_id, FOLDER_ARCHIVE);
    assert_eq!(
      plane
        .folder_by_name(tid, acct.account_id, FOLDER_ARCHIVE, "work 2026")
        .await
        .expect("lookup")
        .expect("exists")
        .folder_id,
      work.folder_id
    );
    let subbed = plane
      .set_folder_subscribed(tid, acct.account_id, work.folder_id, true, 115)
      .await
      .expect("subscribe");
    assert!(subbed.subscribed);

    // 3. Deliver inbound message with attachment -> RFC822.SIZE (`raw_size_byte`) excludes attachment bytes,
    //    while `storage_size_byte` and `account.storage_used_byte` include both.
    let raw = b"From: a@ext.example\r\nSubject: Att\r\nDate: Wed, 25 Dec 2024 07:00:00 +0000\r\n\r\nhi";
    let att_bytes = vec![0xAA_u8; 512];
    let rcpts = vec!["alice@ml28.example".to_owned()];
    let msg_in = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "a@ext.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<att1@ext.example>",
          subject: "Att",
          snippet: "hi",
          auth_result_mask: 0,
          raw_eml: raw,
          now_ms: 200,
        },
        &[AttachmentInput {
          file_name: "f.bin",
          content_type_code: 3,
          content_type_raw: Some("application/octet-stream"),
          disposition: 2,
          data: &att_bytes,
        }],
      )
      .await
      .expect("store inbound");
    assert_eq!(msg_in.folder_id, FOLDER_INBOX);
    assert_eq!(msg_in.mailbox_uid, 1);
    assert_eq!(msg_in.raw_size_byte, raw.len() as u64);
    assert_eq!(msg_in.storage_size_byte, (raw.len() + att_bytes.len()) as u64);
    assert_eq!(msg_in.blob_kind, BLOB_KIND_MAILBOX);
    assert_eq!(msg_in.internal_date_ms, 200);
    assert!(msg_in.mod_seq > INITIAL_MOD_SEQ_FLOOR);
    assert_eq!(msg_in.create_seq, msg_in.mod_seq);

    // 4. Direct delivery into custom folder increments ONLY custom folder's next_uid independently of Inbox.
    let raw_p = b"From: b@ext.example\r\nSubject: Proj\r\n\r\nbody";
    let parsed_p = parse_mail_raw(raw_p).expect("parse");
    let msg_work = plane
      .store_inbound_message_parsed_with(
        tid,
        acct.account_id,
        &ParsedInboundReq::inbox(
          &InboundMessageInput {
            bucket_resource_id: 1,
            envelope_from: "b@ext.example",
            envelope_to_li: &rcpts,
            rfc_message_id: "<proj@ext.example>",
            subject: "Proj",
            snippet: "body",
            auth_result_mask: 0,
            raw_eml: raw_p,
            now_ms: 210,
          },
          &parsed_p,
          &[],
        )
        .with_folder(work.folder_id),
        |_, _| Ok::<(), Error>(()),
      )
      .await
      .expect("store in work");
    assert_eq!(msg_work.folder_id, work.folder_id);
    assert_eq!(msg_work.uid_validity, work.uid_validity);
    assert_eq!(msg_work.mailbox_uid, 1);

    // Non-empty folder cannot be deleted.
    assert!(matches!(
      plane
        .delete_folder(tid, acct.account_id, work.folder_id, 215)
        .await,
      Err(Error::Conflict)
    ));
    // Delete folder after moving message out, then recreate with same name -> strictly larger UIDVALIDITY.
    let _moved = plane
      .move_message(&MoveMessageReq {
        tenant_id: tid,
        account_id: acct.account_id,
        message_id: msg_work.message_id,
        target_folder_id: FOLDER_ARCHIVE,
        now_ms: 220,
      })
      .await
      .expect("move out");
    assert_eq!(
      plane
        .get_folder(tid, acct.account_id, FOLDER_ARCHIVE)
        .await
        .expect("arch")
        .expect("exists")
        .special_use_mask,
      SPECIAL_USE_ARCHIVE
    );
    assert!(
      plane
        .delete_folder(tid, acct.account_id, work.folder_id, 225)
        .await
        .expect("delete empty")
    );
    let recreated = plane
      .create_folder(&CreateFolderReq {
        tenant_id: tid,
        account_id: acct.account_id,
        parent_id: FOLDER_ARCHIVE,
        name: "Work 2026",
        special_use_mask: SPECIAL_USE_NONE,
        subscribed: true,
        now_ms: 230,
      })
      .await
      .expect("recreate");
    assert!(recreated.uid_validity > work.uid_validity);
  });
}

#[test]
fn ml28_mod_seq_vanished_prune_and_keywords() {
  block_on(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let tid = tenant(8);
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "sync.example", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "bob",
        password: b"pw",
        principal_id: None,
        storage_quota_byte: 4 * 1024 * 1024,
        now_ms: 10,
      })
      .await
      .expect("account");

    let rcpts = vec!["bob@sync.example".to_owned()];
    let raw1 = b"From: x@y.example\r\nSubject: S1\r\n\r\nm1";
    let raw2 = b"From: x@y.example\r\nSubject: S2\r\n\r\nm2";
    let m1 = plane
      .store_inbound_message(
        tid,
        acct.account_id,
        &InboundMessageInput {
          bucket_resource_id: 1,
          envelope_from: "x@y.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<m1@y.example>",
          subject: "S1",
          snippet: "m1",
          auth_result_mask: 0,
          raw_eml: raw1,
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
          envelope_from: "x@y.example",
          envelope_to_li: &rcpts,
          rfc_message_id: "<m2@y.example>",
          subject: "S2",
          snippet: "m2",
          auth_result_mask: 0,
          raw_eml: raw2,
          now_ms: 101,
        },
        &[],
      )
      .await
      .expect("m2");
    assert!(m1.mod_seq >= 2);
    assert!(m2.mod_seq > m1.mod_seq);
    let baseline_mod_seq = m2.mod_seq;

    // 1. Flag toggle + keyword slot allocation strictly advance mod_seq while preserving create_seq,
    //    and maintain Inbox.unread_cnt accurately.
    let flagged = plane
      .set_message_flags(&SetMessageFlagsReq {
        tenant_id: tid,
        account_id: acct.account_id,
        message_id: m1.message_id,
        flag_mask: MSG_FLAG_SEEN | MSG_FLAG_FLAGGED,
        keyword_mask: 0,
        now_ms: 110,
      })
      .await
      .expect("flag m1");
    assert!(flagged.mod_seq > baseline_mod_seq);
    assert_eq!(flagged.create_seq, m1.create_seq);
    let inbox_after_seen = plane
      .get_folder(tid, acct.account_id, FOLDER_INBOX)
      .await
      .expect("inbox")
      .expect("exists");
    assert_eq!(inbox_after_seen.total_cnt, 2);
    assert_eq!(inbox_after_seen.unread_cnt, 1);

    let kw_mod = plane
      .set_message_keyword(&SetMessageKeywordReq {
        tenant_id: tid,
        account_id: acct.account_id,
        message_id: m1.message_id,
        keyword: "$Important",
        enabled: true,
        now_ms: 115,
      })
      .await
      .expect("set keyword");
    assert_eq!(kw_mod.keyword_mask, 1);
    assert!(kw_mod.mod_seq > flagged.mod_seq);
    let dict = plane
      .get_keyword_by_name(tid, acct.account_id, "$important")
      .await
      .expect("lookup")
      .expect("exists");
    assert_eq!(dict.slot, 0);

    // Exhaust remaining 63 keyword slots cleanly and verify the 65th fails with QuotaExceeded.
    for slot in 1..MAX_CUSTOM_KEYWORDS {
      let rec = plane
        .get_or_create_keyword_slot(tid, acct.account_id, &format!("tag{slot}"), 116)
        .await
        .expect("slot");
      assert_eq!(usize::from(rec.slot), slot);
    }
    assert!(matches!(
      plane
        .get_or_create_keyword_slot(tid, acct.account_id, "overflow", 117)
        .await,
      Err(Error::QuotaExceeded)
    ));

    // 2. Move m1 from Inbox -> Trash records VANISHED tombstone on Inbox (`uid = 1`) and assigns uid = 1 on Trash.
    let moved = plane
      .move_message(&MoveMessageReq {
        tenant_id: tid,
        account_id: acct.account_id,
        message_id: m1.message_id,
        target_folder_id: FOLDER_TRASH,
        now_ms: 120,
      })
      .await
      .expect("move m1");
    assert_eq!(moved.folder_id, FOLDER_TRASH);
    assert_eq!(moved.mailbox_uid, 1);
    assert!(moved.mod_seq > kw_mod.mod_seq);

    // 3. Delete m2 permanently from Inbox (`uid = 2`) -> VANISHED since baseline returns exact [uid=1, uid=2].
    assert!(
      plane
        .delete_message(tid, acct.account_id, m2.message_id)
        .await
        .expect("delete m2")
    );
    let inbox_vanished = plane
      .query_vanished_since(tid, acct.account_id, Some(FOLDER_INBOX), baseline_mod_seq)
      .await
      .expect("vanished inbox");
    assert!(!inbox_vanished.history_truncated);
    let uid_li: Vec<u64> = inbox_vanished
      .item_li
      .iter()
      .map(|v| v.mailbox_uid)
      .collect();
    assert_eq!(uid_li, vec![1, 2]);
    let seq_move = inbox_vanished.item_li[0].mod_seq;
    let seq_del = inbox_vanished.item_li[1].mod_seq;
    assert!(seq_del > seq_move);

    // 4. Prune up to `seq_move`: query from `baseline_mod_seq` marks `history_truncated = true`,
    //    while query from `seq_move` still yields exact `seq_del` without truncation!
    let pruned = plane
      .prune_vanished_before(tid, acct.account_id, seq_move, 130)
      .await
      .expect("prune");
    assert_eq!(pruned, 1);
    let stale_q = plane
      .query_vanished_since(tid, acct.account_id, Some(FOLDER_INBOX), baseline_mod_seq)
      .await
      .expect("stale");
    assert!(stale_q.history_truncated);
    let delta_q = plane
      .query_vanished_since(tid, acct.account_id, Some(FOLDER_INBOX), seq_move)
      .await
      .expect("delta");
    assert!(!delta_q.history_truncated);
    assert_eq!(delta_q.item_li.len(), 1);
    assert_eq!(delta_q.item_li[0].message_id, m2.message_id);
  });
}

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

  block_on(async {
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
  });
}
