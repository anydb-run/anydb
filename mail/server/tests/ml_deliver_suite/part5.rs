use super::*;

#[test]
fn rv58_02_empty_results_fail_partial_bounce_preserves_state_and_dsn_ignores_quota() {
  use anydb_mail_core::{MESSAGE_QUEUED, MailDomainRecord};
  use anydb_spi_obj::ObjKey;
  use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};

  block_on(async {
    let h = setup_domain_and_user().await;
    // Cap domain daily_send_quota to 1 so normal submission fills the quota to 100%.
    {
      let mut txn = h
        .plane
        .rel()
        .begin(
          h.tenant_id,
          anydb_spi_type::DatabaseId::new(1),
          anydb_spi_type::SchemaId::new(1),
          MailDomainRecord::TABLE,
        )
        .await
        .expect("begin dom");
      let dom_probe = MailDomainRecord {
        tenant_id: h.tenant_id.get(),
        domain_id: h.domain_id,
        ..Default::default()
      };
      let mut dom = MailDomainRecord::get(&txn, &dom_probe.key())
        .await
        .expect("get dom")
        .expect("exists");
      dom.daily_send_quota = 1;
      MailDomainRecord::put(&mut txn, &dom)
        .await
        .expect("put dom");
      txn.commit().await.expect("commit dom");
    }

    let server = MailServer::try_with_parts(h.plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("valid test mail server")
      .with_bucket_resource_id(1);
    let alice = server
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("alice");

    // 1. Submit 1 message to two recipients -> wait: quota=1 limits domain daily quota to 1 send;
    // reset quota=2, submit 2-recipient message, then drop quota=1 so domain quota is exhausted.
    let mut tx = server.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec![
        "ok@remote.example".to_owned(),
        "bad@remote.example".to_owned(),
      ],
      principal: alice,
      tls_used: true,
    });
    server
      .append_chunk(
        &mut tx,
        b"From: Alice <alice@example.com>\r\nSubject: rv58-02\r\n\r\nhi",
      )
      .expect("chunk");
    {
      let mut txn = server
        .plane()
        .rel()
        .begin(
          h.tenant_id,
          anydb_spi_type::DatabaseId::new(1),
          anydb_spi_type::SchemaId::new(1),
          MailDomainRecord::TABLE,
        )
        .await
        .expect("begin dom2");
      let dom_probe = MailDomainRecord {
        tenant_id: h.tenant_id.get(),
        domain_id: h.domain_id,
        ..Default::default()
      };
      let mut dom = MailDomainRecord::get(&txn, &dom_probe.key())
        .await
        .expect("get dom2")
        .expect("exists");
      dom.daily_send_quota = 2;
      MailDomainRecord::put(&mut txn, &dom)
        .await
        .expect("put dom2");
      txn.commit().await.expect("commit dom2");
    }
    let outbox_id = server
      .commit_tx_at(tx, 10_000)
      .await
      .expect("submit")
      .parse::<u64>()
      .expect("id");
    let ob = server
      .plane()
      .get_outbox(h.tenant_id, outbox_id)
      .await
      .expect("ob")
      .expect("exists");
    let msg_before = server
      .plane()
      .get_message(h.tenant_id, h.account_id, ob.message_id)
      .await
      .expect("msg")
      .expect("exists");
    assert_eq!(msg_before.state, MESSAGE_QUEUED);

    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: ob.shard_bucket,
      host_id: 1,
      lease_ms: 500,
      max_retry: 2,
      base_backoff_ms: 10,
      max_backoff_ms: 50,
    });
    sched.notify_due(10_000);
    let tick1 = server
      .tick_outbox_and_bounce(&mut sched, h.tenant_id, 10_000)
      .await
      .expect("claim");
    assert_eq!(tick1.claimed.len(), 1);

    // A) Empty results slice MUST fail and leave outbox leased (not fake 250 Delivered).
    assert!(matches!(
      server
        .complete_outbox_send_results(
          &mut sched,
          &OutboxSendResultsReq {
            tenant_id: h.tenant_id,
            leased: &tick1.claimed[0],
            results: &[],
            orig_headers: None,
            now_ms: 10_005,
          },
        )
        .await,
      Err(Error::Config(_))
    ));
    let ob_after_empty = server
      .plane()
      .get_outbox(h.tenant_id, outbox_id)
      .await
      .expect("ob")
      .expect("exists");
    assert_ne!(ob_after_empty.state, OUTBOX_DELIVERED);

    // B) Partial failure (one TempFail + one 550 PermFail) MUST NOT mark originating MessageRecord as MESSAGE_BOUNCED.
    let partial = server
      .complete_outbox_send_results(
        &mut sched,
        &OutboxSendResultsReq {
          tenant_id: h.tenant_id,
          leased: &tick1.claimed[0],
          results: &[
            hio_smtp::RcptSendResult {
              rcpt: "ok@remote.example".to_owned(),
              outcome: hio_smtp::SendOutcome::TempFail {
                mx_host: "mx.remote.example".to_owned(),
                src_ip: None,
                code: 451,
                msg: "try later".to_owned(),
                stage: hio_smtp::FailStage::RcptTo,
              },
            },
            hio_smtp::RcptSendResult {
              rcpt: "bad@remote.example".to_owned(),
              outcome: hio_smtp::SendOutcome::PermFail {
                mx_host: "mx.remote.example".to_owned(),
                src_ip: None,
                code: 550,
                msg: "5.1.1 User unknown".to_owned(),
              },
            },
          ],
          orig_headers: None,
          now_ms: 10_010,
        },
      )
      .await
      .expect("partial");
    assert_eq!(partial.outbox.state, OUTBOX_PENDING);
    let partial_dsn = partial.dsn.as_ref().expect("partial dsn");
    assert_eq!(partial_dsn.suppressed_cnt, 1);
    let partial_dsn_text =
      String::from_utf8(partial_dsn.dsn_raw.clone().expect("partial dsn raw")).expect("utf8");
    assert!(partial_dsn_text.contains("bad@remote.example"));
    assert!(partial_dsn_text.contains("Status: 5.1.1"));
    let msg_after_partial = server
      .plane()
      .get_message(h.tenant_id, h.account_id, ob.message_id)
      .await
      .expect("msg")
      .expect("exists");
    assert_eq!(msg_after_partial.state, MESSAGE_QUEUED);

    // C) Exhausted domain quota does NOT block Null Reverse-Path DSN outbox creation on full failure,
    //    AND full failure updates MessageRecord.mod_seq + folder.highest_mod_seq + mail_sync_state atomically!
    let pre_sync = server
      .plane()
      .get_sync_state(h.tenant_id, h.account_id)
      .await
      .expect("sync")
      .expect("exists");
    let fwd_raw = b"From: rem@remote.example\r\nSubject: x\r\n\r\nhi";
    let fwd_ob = server
      .plane()
      .create_outbox(&anydb_mail_core::OutboxReq {
        tenant_id: h.tenant_id,
        domain_id: h.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "rem@remote.example",
        rcpt_domain: "dest.example",
        rcpt_to_li: &["dest@dest.example".to_owned()],
        raw_blob_ref: anydb_mail_core::blob_ref(
          1,
          "k",
          fwd_raw,
          anydb_mail_core::Placement::Inline,
        ),
        trace_id: 77,
        hop_depth: 1,
        now_ms: 10_020,
      })
      .await;
    // Domain quota=2 is already consumed by the 2-recipient submit above; another normal outbox is rejected!
    assert!(matches!(fwd_ob, Err(anydb_mail_core::Error::QuotaExceeded)));

    // Yet terminal full bounce of `ob` emits a remote Null Reverse-Path DSN & bumps mod_seq cleanly.
    let mut remote_ob = ob.clone();
    remote_ob.envelope_from = "ext-sender@external.example".to_owned();
    remote_ob.state = OUTBOX_FAILED;
    let full_dsn = server
      .handle_outbox_failure(&OutboxFailNotice {
        tenant_id: h.tenant_id,
        outbox: &remote_ob,
        smtp_code: Some(550),
        enhanced_code: Some("5.1.1"),
        diagnostic: "5.1.1 User unknown",
        orig_headers: Some(b"Subject: rv58-02\r\n"),
        now_ms: 10_030,
      })
      .await
      .expect("dsn bypasses exhausted quota");
    let dsn_out_id = full_dsn.dsn_outbox_id.expect("remote dsn outbox");
    let dsn_ob = server
      .plane()
      .get_outbox(h.tenant_id, dsn_out_id)
      .await
      .expect("get dsn outbox")
      .expect("dsn outbox exists");
    assert_eq!(dsn_ob.envelope_from, "");
    assert_eq!(
      dsn_ob.rcpt_to_li().expect("rcpt"),
      vec!["ext-sender@external.example".to_owned()]
    );

    let msg_bounced = server
      .plane()
      .get_message(h.tenant_id, h.account_id, ob.message_id)
      .await
      .expect("msg")
      .expect("exists");
    assert_eq!(msg_bounced.state, MESSAGE_BOUNCED);
    assert!(msg_bounced.mod_seq > pre_sync.last_mod_seq);
    let post_sync = server
      .plane()
      .get_sync_state(h.tenant_id, h.account_id)
      .await
      .expect("sync")
      .expect("exists");
    assert!(post_sync.email_state_mod_seq >= msg_bounced.mod_seq);
    let sent_folder = server
      .plane()
      .get_folder(h.tenant_id, h.account_id, anydb_mail_core::FOLDER_SENT)
      .await
      .expect("sent")
      .expect("exists");
    assert!(sent_folder.highest_mod_seq >= msg_bounced.mod_seq);

    // D) Corrupted raw object hash on complete_outbox_attempt surfaces Error instead of swallowing!
    let raw_key = ObjKey::parse(&anydb_mail_core::raw_object_key(
      h.tenant_id.get(),
      h.account_id,
      ob.message_id,
    ))
    .expect("key");
    server
      .plane()
      .obj()
      .put(
        &raw_key,
        b"tampered-bytes",
        anydb_spi_obj::PutCond::overwrite(),
      )
      .await
      .expect("tamper");
    let retry_at = partial.outbox.next_attempt_ms;
    sched.notify_due(retry_at);
    let tick2 = server
      .tick_outbox_and_bounce(&mut sched, h.tenant_id, retry_at)
      .await
      .expect("claim 2");
    assert_eq!(tick2.claimed.len(), 1);
    assert!(matches!(
      server
        .complete_outbox_attempt(
          &mut sched,
          &OutboxAttemptCompleteReq {
            tenant_id: h.tenant_id,
            leased: &tick2.claimed[0],
            outcome: AttemptOutcome::Permanent,
            smtp_code: Some(550),
            enhanced_code: Some("5.1.1"),
            diagnostic: "permanent fail",
            err_code: 550,
            mx_host: Some("mx.remote.example"),
            src_ip: None,
            orig_headers: None,
            now_ms: retry_at + 5,
          },
        )
        .await,
      Err(Error::Mail(anydb_mail_core::Error::InvalidRow(_)))
    ));
  });
}
