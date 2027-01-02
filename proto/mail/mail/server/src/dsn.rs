//! RFC 3464 Delivery Status Notification (`DSN`) generator and bounce handler (`ML25`, `ML26`).

use core::fmt::Write as _;

use anydb_mail_core::{
  Error as MailCoreErr, ForwardDestBounceReq, InboundMessageInput, MAX_MAIL_HOP_DEPTH,
  MailAllocCategory, MailBlobCoord, MailPlane, OutboxRecord, OutboxReq, SUPPRESS_HARD_BOUNCE,
  SuppressRecipientReq, coord_blob_ref, forward_object_key, placement_for_size,
};
use anydb_mail_route::{BounceAction, BounceClass, classify_bounce};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore, PutCond};
use anydb_spi_type::TenantId;
use smtp_codec::split_mailbox_norm;

use crate::{
  error::{Error, Result},
  route::{RouteAction, RouteOutcome, evaluate_route},
  util::{format_rfc2822_utc, lookup_global_domain, sanitize_header_value},
};

/// Input parameters for RFC 3464 DSN message synthesis.
#[derive(Debug, Clone)]
pub struct DsnBuildReq<'a> {
  /// Reporting MTA host name (`cfg.hostname`).
  pub reporting_mta: &'a str,
  /// Original envelope sender receiving the bounce report.
  pub orig_sender: &'a str,
  /// Failed recipient address list.
  pub failed_rcpt_li: &'a [String],
  /// SMTP numeric reply code (`550`, `554`, etc.) when available.
  pub smtp_code: Option<u16>,
  /// Optional RFC 3463 enhanced status code (`"5.1.1"`, etc.).
  pub enhanced_code: Option<&'a str>,
  /// Remote MTA host name when known.
  pub remote_mta: &'a str,
  /// Diagnostic reply string from remote MTA or local queue.
  pub diagnostic: &'a str,
  /// Optional headers or snippet of the original message.
  pub orig_headers: Option<&'a [u8]>,
  /// Deterministic boundary seed (for example `outbox_id`).
  pub dsn_id: u64,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

/// Terminal outbox failure metadata processed into bounce state, suppression and DSN dispatch.
#[derive(Debug, Clone)]
pub struct OutboxFailureReq<'a> {
  /// Originating tenant identifier.
  pub tenant_id: TenantId,
  /// Permanently failed outbox record (`OUTBOX_FAILED`).
  pub outbox: &'a OutboxRecord,
  /// SMTP numeric reply code when received.
  pub smtp_code: Option<u16>,
  /// Optional RFC 3463 enhanced status code.
  pub enhanced_code: Option<&'a str>,
  /// Diagnostic reply string.
  pub diagnostic: &'a str,
  /// Optional original message headers attached as `text/rfc822-headers`.
  pub orig_headers: Option<&'a [u8]>,
  /// Reporting MTA hostname (`cfg.hostname`).
  pub reporting_mta: &'a str,
  /// Object bucket resource identifier for raw DSN storage.
  pub bucket_resource_id: u64,
  /// Failure timestamp in milliseconds.
  pub now_ms: u64,
  /// Whether to transition the originating `MessageRecord.state` to `MESSAGE_BOUNCED`.
  pub mark_message_bounced: bool,
}

/// Result of processing a permanently failed outbox entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DsnOutcome {
  /// Classified bounce category.
  pub bounce_class: BounceClass,
  /// Whether one or more failed recipients were added to `mail_suppression`.
  pub suppressed_cnt: usize,
  /// Generated RFC 3464 raw bytes when a non-empty sender warranted a DSN.
  pub dsn_raw: Option<Vec<u8>>,
  /// Stored mailbox `message_id` when delivered to a local mailbox.
  pub local_message_id: Option<u64>,
  /// Queued outbound `outbox_id` when dispatched to a remote sender.
  pub dsn_outbox_id: Option<u64>,
}

/// Builds a strictly CRLF-formatted RFC 3464 `multipart/report; report-type=delivery-status` message.
#[must_use]
pub fn build_rfc3464_dsn(req: &DsnBuildReq<'_>) -> Vec<u8> {
  let mta = sanitize_header_value(req.reporting_mta);
  let mta = if mta.is_empty() {
    "mail.localhost".to_owned()
  } else {
    mta
  };
  let orig_sender = sanitize_header_value(req.orig_sender);
  let remote_mta = sanitize_header_value(req.remote_mta);
  let diag = sanitize_header_value(req.diagnostic);
  let date_str = format_rfc2822_utc(req.now_ms);
  let boundary = format!("anydb-dsn-{}-{}", req.dsn_id, req.now_ms);

  let verdict = classify_bounce(req.smtp_code, req.enhanced_code, req.diagnostic);
  let status_str = if let Some((c, s, d)) = verdict.enhanced {
    format!("{c}.{s}.{d}")
  } else if req.smtp_code.is_some_and(|code| code >= 500) {
    String::from("5.0.0")
  } else {
    String::from("4.0.0")
  };

  let mut out = String::with_capacity(1024);
  let _ = write!(
    out,
    "From: Mail Delivery Subsystem <MAILER-DAEMON@{mta}>\r\n\
     To: <{orig_sender}>\r\n\
     Subject: Undelivered Mail Returned to Sender\r\n\
     Date: {date_str}\r\n\
     Message-ID: <dsn-{}-{}@{mta}>\r\n\
     Auto-Submitted: auto-replied\r\n\
     Precedence: bulk\r\n\
     MIME-Version: 1.0\r\n\
     Content-Type: multipart/report; report-type=delivery-status; boundary=\"{boundary}\"\r\n\
     \r\n",
    req.dsn_id, req.now_ms
  );

  // Part 1: Human-readable notice.
  let _ = write!(
    out,
    "--{boundary}\r\n\
     Content-Type: text/plain; charset=utf-8\r\n\
     Content-Transfer-Encoding: 8bit\r\n\
     \r\n\
     This is the mail system at host {mta}.\r\n\
     Your message could not be delivered to one or more recipients.\r\n\
     \r\n\
     Status: {status_str}\r\n\
     Diagnostic: {diag}\r\n\
     \r\n"
  );

  // Part 2: Machine-readable RFC 3464 `message/delivery-status`.
  let _ = write!(
    out,
    "--{boundary}\r\n\
     Content-Type: message/delivery-status\r\n\
     \r\n\
     Reporting-MTA: dns; {mta}\r\n\
     Arrival-Date: {date_str}\r\n\
     \r\n"
  );
  for rcpt in req.failed_rcpt_li {
    let rcpt_clean = sanitize_header_value(rcpt);
    let _ = write!(
      out,
      "Final-Recipient: rfc822; {rcpt_clean}\r\n\
       Action: failed\r\n\
       Status: {status_str}\r\n"
    );
    if !remote_mta.is_empty() {
      let _ = write!(out, "Remote-MTA: dns; {remote_mta}\r\n");
    }
    if !diag.is_empty() {
      let _ = write!(out, "Diagnostic-Code: smtp; {diag}\r\n");
    }
    out.push_str("\r\n");
  }

  let mut bytes = out.into_bytes();

  // Part 3: Optional original message headers.
  if let Some(hdrs) = req.orig_headers
    && !hdrs.is_empty()
  {
    let part3_hdr = format!("--{boundary}\r\nContent-Type: text/rfc822-headers\r\n\r\n");
    bytes.extend_from_slice(part3_hdr.as_bytes());
    bytes.extend_from_slice(hdrs);
    if !hdrs.ends_with(b"\r\n") {
      bytes.extend_from_slice(b"\r\n");
    }
  }

  bytes.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());
  bytes
}

/// Processes a permanent outbox failure:
/// 1. Suppresses `InvalidRecipient` addresses (`ML26`).
/// 2. Transitions the originating `MessageRecord.state` to `MESSAGE_BOUNCED` (`ML25`).
/// 3. Emits an RFC 3464 DSN with Null Reverse-Path `""`, suppressing double-bounce
///    whenever the original `envelope_from` is empty (`<>`).
pub async fn process_outbox_failure<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &OutboxFailureReq<'_>,
) -> Result<DsnOutcome> {
  if req.bucket_resource_id == 0 {
    return Err(Error::Config("mail bucket_resource_id must be non-zero"));
  }
  let verdict = classify_bounce(req.smtp_code, req.enhanced_code, req.diagnostic);
  let rcpt_li = req.outbox.rcpt_to_li()?;

  // 1. Suppress hard-bounced recipients and circuit-break matching forwarding destinations.
  let mut suppressed_cnt = 0usize;
  if verdict.class == BounceClass::InvalidRecipient {
    let acct = req.outbox.account_id.unwrap_or(0);
    for rcpt in &rcpt_li {
      plane
        .suppress_recipient(&SuppressRecipientReq {
          tenant_id: req.tenant_id,
          account_id: acct,
          rcpt,
          reason: SUPPRESS_HARD_BOUNCE,
          detail: req.diagnostic,
          now_ms: req.now_ms,
        })
        .await?;
      suppressed_cnt += 1;
    }
  }
  let is_5xx_hard_bounce = verdict.class == BounceClass::InvalidRecipient
    || (verdict.permanent && matches!(verdict.action, BounceAction::PermanentBounce));
  if is_5xx_hard_bounce {
    for rcpt in &rcpt_li {
      match plane
        .mark_forward_dest_bounced_with_suppress(&ForwardDestBounceReq {
          tenant_id: req.tenant_id,
          raw_dest: rcpt,
          is_complaint: false,
          suppress_recipient: verdict.class == BounceClass::InvalidRecipient,
          detail: req.diagnostic,
          now_ms: req.now_ms,
        })
        .await
      {
        Ok(_) | Err(MailCoreErr::NotFound | MailCoreErr::InvalidArgument(_)) => {}
        Err(err) => return Err(err.into()),
      }
    }
  }

  // 2. Mark originating MessageRecord as permanently bounced ONLY on full-message failure (`RV58_02`).
  if req.mark_message_bounced
    && let Some(account_id) = req.outbox.account_id
    && req.outbox.message_id > 0
  {
    plane
      .mark_message_bounced(req.tenant_id, account_id, req.outbox.message_id, req.now_ms)
      .await?;
  }

  // 3. Enforce RFC 5321 double-bounce suppression: never send a DSN to Null Reverse-Path `<>`.
  let orig_sender = req
    .outbox
    .envelope_from
    .trim()
    .trim_start_matches('<')
    .trim_end_matches('>')
    .trim();
  if orig_sender.is_empty() {
    return Ok(DsnOutcome {
      bounce_class: verdict.class,
      suppressed_cnt,
      dsn_raw: None,
      local_message_id: None,
      dsn_outbox_id: None,
    });
  }

  let Some((_, sender_domain)) = split_mailbox_norm(orig_sender) else {
    return Ok(DsnOutcome {
      bounce_class: verdict.class,
      suppressed_cnt,
      dsn_raw: None,
      local_message_id: None,
      dsn_outbox_id: None,
    });
  };

  let dsn_raw = build_rfc3464_dsn(&DsnBuildReq {
    reporting_mta: req.reporting_mta,
    orig_sender,
    failed_rcpt_li: &rcpt_li,
    smtp_code: req.smtp_code,
    enhanced_code: req.enhanced_code,
    remote_mta: &req.outbox.last_mx_host,
    diagnostic: req.diagnostic,
    orig_headers: req.orig_headers,
    dsn_id: req.outbox.outbox_id,
    now_ms: req.now_ms,
  });

  // Deliver to local mailbox directly if the original sender owns a local account;
  // otherwise queue outbound outbox with Null Reverse-Path (`envelope_from = ""`).
  if let Some((owner_tenant, owner_domain_id)) = lookup_global_domain(plane, &sender_domain).await?
    && let RouteOutcome::Accept(ctx) = evaluate_route(
      plane,
      owner_tenant,
      owner_domain_id,
      orig_sender,
      req.now_ms,
    )
    .await?
    && let RouteAction::Mailbox { account_id } = ctx.action
  {
    let subject = "Undelivered Mail Returned to Sender";
    let msg_id_hdr = format!(
      "<dsn-{}-{}@{}>",
      req.outbox.outbox_id, req.now_ms, req.reporting_mta
    );
    let rcpt_vec = vec![orig_sender.to_owned()];
    let stored = plane
      .store_inbound_message_with(
        owner_tenant,
        account_id,
        &InboundMessageInput {
          bucket_resource_id: req.bucket_resource_id,
          envelope_from: "",
          envelope_to_li: &rcpt_vec,
          rfc_message_id: &msg_id_hdr,
          subject,
          snippet: req.diagnostic,
          auth_result_mask: 0,
          raw_eml: &dsn_raw,
          now_ms: req.now_ms,
        },
        &[],
        |_, _| Ok::<(), Error>(()),
      )
      .await?;
    return Ok(DsnOutcome {
      bounce_class: verdict.class,
      suppressed_cnt,
      dsn_raw: Some(dsn_raw),
      local_message_id: Some(stored.message_id),
      dsn_outbox_id: None,
    });
  }

  let next_hop = req.outbox.hop_depth.saturating_add(1);
  if next_hop >= MAX_MAIL_HOP_DEPTH {
    // Double-bounce suppression: OUTBOX_FAILED has already committed, so drop external DSN
    // emission at max hop depth and return Ok to prevent terminal retry loops.
    return Ok(DsnOutcome {
      bounce_class: verdict.class,
      suppressed_cnt,
      dsn_raw: None,
      local_message_id: None,
      dsn_outbox_id: None,
    });
  }
  let outbox_id = plane.alloc_id(MailAllocCategory::Outbox).await?;
  let canon_key_text = forward_object_key(req.tenant_id.get(), outbox_id);
  let canon_key = ObjKey::parse(&canon_key_text)?;
  let _ = plane
    .obj()
    .put(&canon_key, &dsn_raw, PutCond::if_absent())
    .await?;
  let canon_blob_ref = coord_blob_ref(
    req.bucket_resource_id,
    MailBlobCoord::Forward {
      tenant_id: req.tenant_id.get(),
      outbox_id,
    },
    &dsn_raw,
    placement_for_size(dsn_raw.len()),
  );
  let rcpt_vec = vec![orig_sender.to_owned()];
  let outbox = match plane
    .create_system_outbox_with_id(
      outbox_id,
      &OutboxReq {
        tenant_id: req.tenant_id,
        domain_id: req.outbox.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "",
        rcpt_domain: &sender_domain,
        rcpt_to_li: &rcpt_vec,
        raw_blob_ref: canon_blob_ref,
        trace_id: req.outbox.trace_id,
        hop_depth: next_hop,
        now_ms: req.now_ms,
      },
      |writer, row| {
        MailPlane::<S, O>::stage_forward_reclaim_in_writer(
          writer,
          req.tenant_id,
          row.outbox_id,
          req.now_ms,
        )?;
        Ok::<(), Error>(())
      },
    )
    .await
  {
    Ok(row) => row,
    Err(err) => {
      let _ = plane.obj().delete(&canon_key, DeleteCond::any()).await;
      return Err(err);
    }
  };

  Ok(DsnOutcome {
    bounce_class: verdict.class,
    suppressed_cnt,
    dsn_raw: Some(dsn_raw),
    local_message_id: None,
    dsn_outbox_id: Some(outbox.outbox_id),
  })
}
