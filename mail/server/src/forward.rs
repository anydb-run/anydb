//! Forward (`SRS` + `ARC`), Worker object staging (`ML18`/`ML19`/`ML21`) and batched Submit persistence (`ML13`).

use anydb_mail_core::{
  MAX_MAIL_HOP_DEPTH, MailAllocCategory, MailPlane, OutboxRecord, OutboxReq, blob_ref,
  forward_object_key, placement_for_size, worker_object_key,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore, PutCond};
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_rel::RelRow;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
#[cfg(feature = "send")]
use mail_auth_core::ArcSealer;
use mail_auth_core::SrsCodec;
use smtp_codec::split_mailbox_norm;

#[cfg(feature = "send")]
use crate::outbound::dkim_material_for;
use crate::{
  authcheck::AuthReport,
  error::{Error, Result},
  events::{MailEventPayload, MailEventStage, encode_arc_status, stage_mail_event_in_txn},
};

/// Inbound `RouteAction::Forward` execution parameters.
pub(crate) struct ForwardDispatchReq<'a> {
  pub tenant_id: TenantId,
  pub domain_id: u64,
  pub forwarder_domain: &'a str,
  pub sender: &'a str,
  pub target: &'a str,
  pub raw_eml: &'a [u8],
  pub auth_report: &'a AuthReport,
  pub hostname: &'a str,
  pub bucket_resource_id: u64,
  pub hop_depth: u8,
  pub now_ms: u64,
  pub srs: Option<&'a SrsCodec>,
}

/// Inbound `RouteAction::Worker` execution parameters.
pub(crate) struct WorkerDispatchReq<'a> {
  pub tenant_id: TenantId,
  pub domain_norm: &'a str,
  pub local_norm: &'a str,
  pub target: &'a str,
  pub raw_eml: &'a [u8],
  pub auth_report: &'a AuthReport,
  pub trace_id: u64,
  pub bucket_resource_id: u64,
  pub hop_depth: u8,
  pub now_ms: u64,
}

/// Queues one forwarded email (`ML18`, `ML19`, `ML21`, `RV38_03`):
/// - Rewrites non-empty external `MAIL FROM` via `SrsCodec`.
/// - Prepends RFC 8617 ARC set when domain holds an active DKIM key.
/// - Allocates `outbox_id` once, uploads payload once to `forward_object_key` (`if_absent`),
///   then atomically creates `OutboxRecord` (`create_outbox_with_id`) + `stage_forward_reclaim_in_writer`
///   + `"send"` trigger row referencing the already-durable object.
pub(crate) async fn dispatch_forward<S, O, E>(
  plane: &MailPlane<S, O>,
  emitter: &E,
  req: &ForwardDispatchReq<'_>,
) -> Result<OutboxRecord>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
{
  if req.bucket_resource_id == 0 {
    return Err(Error::Config("mail bucket_resource_id must be non-zero"));
  }
  let next_hop = req.hop_depth.saturating_add(1);
  if next_hop >= MAX_MAIL_HOP_DEPTH {
    return Err(Error::LoopDepthExceeded);
  }
  let Some((_, target_domain)) = split_mailbox_norm(req.target) else {
    return Err(Error::Config("invalid forward target"));
  };
  if plane
    .is_recipient_suppressed(req.tenant_id, 0, req.target)
    .await?
  {
    return Err(Error::Suppressed);
  }

  let rewritten_sender =
    rewrite_forward_sender(req.srs, req.sender, req.forwarder_domain, req.now_ms)?;
  let sealed_raw = maybe_seal_arc(plane, req).await?;
  let payload_bytes = sealed_raw.as_deref().unwrap_or(req.raw_eml);

  let outbox_id = plane.alloc_id(MailAllocCategory::Outbox).await?;
  let canon_key_text = forward_object_key(req.tenant_id.get(), outbox_id);
  let canon_key = ObjKey::parse(&canon_key_text)?;
  let _ = plane
    .obj()
    .put(&canon_key, payload_bytes, PutCond::if_absent())
    .await?;
  let canon_blob_ref = blob_ref(
    req.bucket_resource_id,
    &canon_key_text,
    payload_bytes,
    placement_for_size(payload_bytes.len()),
  );

  let target_li = vec![req.target.to_owned()];
  let trace_id = ihash::hash64(payload_bytes);
  let path = format!("mail/{target_domain}/{}", req.target);

  match plane
    .create_outbox_with_id(
      outbox_id,
      &OutboxReq {
        tenant_id: req.tenant_id,
        domain_id: req.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: &rewritten_sender,
        rcpt_domain: &target_domain,
        rcpt_to_li: &target_li,
        raw_blob_ref: canon_blob_ref,
        trace_id,
        hop_depth: next_hop,
        now_ms: req.now_ms,
      },
      |writer, outbox| {
        MailPlane::<S, O>::stage_forward_reclaim_in_writer(
          writer,
          req.tenant_id,
          outbox.outbox_id,
          req.now_ms,
        )?;
        let payload = MailEventPayload {
          message_id: 0,
          outbox_id: outbox.outbox_id,
          account_id: 0,
          raw_blob_ref: canon_blob_ref,
          total_size_byte: payload_bytes.len() as u64,
          trace_id: outbox.trace_id,
          hop_depth: outbox.hop_depth,
          auth_result_mask: req.auth_report.mask,
          arc_status: encode_arc_status(req.auth_report.arc_status, req.auth_report.arc_temp_err),
        };
        let ctx = TriggerCtx {
          trace_id: outbox.trace_id,
          hop_depth: outbox.hop_depth,
        };
        let stage = MailEventStage {
          tenant_id: req.tenant_id,
          path: path.clone(),
          kind: "send",
          occurrence_id: outbox.outbox_id,
          payload: &payload,
          ctx: &ctx,
          commit_ts: req.now_ms,
        };
        stage_mail_event_in_txn(emitter, writer, &stage)?;
        Ok::<(), Error>(())
      },
    )
    .await
  {
    Ok(outbox) => Ok(outbox),
    Err(err) => {
      let _ = plane.obj().delete(&canon_key, DeleteCond::any()).await;
      Err(err)
    }
  }
}

fn rewrite_forward_sender(
  srs: Option<&SrsCodec>,
  sender: &str,
  forwarder_domain: &str,
  now_ms: u64,
) -> Result<String> {
  let clean = sender.trim().trim_start_matches('<').trim_end_matches('>');
  if clean.is_empty() {
    return Ok(String::new());
  }
  if let Some((_, dom)) = split_mailbox_norm(clean)
    && dom == forwarder_domain
  {
    return Ok(clean.to_owned());
  }
  let Some(codec) = srs else {
    return Ok(clean.to_owned());
  };
  codec
    .forward(clean, forwarder_domain, now_ms / 1_000)
    .map_err(|_| Error::Config("SRS sender rewrite failed"))
}

#[cfg(feature = "send")]
async fn maybe_seal_arc<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &ForwardDispatchReq<'_>,
) -> Result<Option<Vec<u8>>> {
  let Some(mat) = dkim_material_for(plane, req.forwarder_domain)
    .await?
    .into_iter()
    .next()
  else {
    return Ok(None);
  };
  let sealer =
    ArcSealer::new(&mat.domain, &mat.selector, mat.key).with_timestamp(req.now_ms / 1_000);
  let set = sealer
    .seal(
      req.raw_eml,
      req.hostname,
      &req.auth_report.entries,
      req.auth_report.arc_status,
    )
    .map_err(|_| Error::Config("ARC signing failed"))?;
  Ok(Some(set.prepend_to(req.raw_eml)))
}

#[cfg(not(feature = "send"))]
async fn maybe_seal_arc<S: KvStore + Clone, O: ObjStore>(
  _plane: &MailPlane<S, O>,
  _req: &ForwardDispatchReq<'_>,
) -> Result<Option<Vec<u8>>> {
  Ok(None)
}

/// Persists Worker email body at `worker_object_key` and stages reclaim + `"receive"` event (`ML18`/`ML19`).
pub(crate) async fn dispatch_worker<S, O, E>(
  plane: &MailPlane<S, O>,
  emitter: &E,
  req: &WorkerDispatchReq<'_>,
) -> Result<u64>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
{
  if req.bucket_resource_id == 0 {
    return Err(Error::Config("mail bucket_resource_id must be non-zero"));
  }
  let next_hop = req.hop_depth.saturating_add(1);
  if next_hop >= MAX_MAIL_HOP_DEPTH {
    return Err(Error::LoopDepthExceeded);
  }
  let message_id = plane.alloc_id(MailAllocCategory::Message).await?;
  let key_text = worker_object_key(req.tenant_id.get(), message_id);
  let obj_key = ObjKey::parse(&key_text)?;
  let _ = plane
    .obj()
    .put(&obj_key, req.raw_eml, PutCond::if_absent())
    .await?;
  let raw_blob_ref = blob_ref(
    req.bucket_resource_id,
    &key_text,
    req.raw_eml,
    placement_for_size(req.raw_eml.len()),
  );
  let payload = MailEventPayload {
    message_id,
    outbox_id: 0,
    account_id: 0,
    raw_blob_ref,
    total_size_byte: req.raw_eml.len() as u64,
    trace_id: req.trace_id,
    hop_depth: next_hop,
    auth_result_mask: req.auth_report.mask,
    arc_status: encode_arc_status(req.auth_report.arc_status, req.auth_report.arc_temp_err),
  };
  let path = format!("mail/{}/{}/{}", req.domain_norm, req.local_norm, req.target);
  let ctx = TriggerCtx {
    trace_id: req.trace_id,
    hop_depth: next_hop,
  };

  let res = plane
    .with_raw_txn(req.tenant_id, OutboxRecord::TABLE, |writer| {
      MailPlane::<S, O>::stage_worker_reclaim_in_writer(
        writer,
        req.tenant_id,
        message_id,
        req.now_ms,
      )?;
      let stage = MailEventStage {
        tenant_id: req.tenant_id,
        path: path.clone(),
        kind: "receive",
        occurrence_id: message_id,
        payload: &payload,
        ctx: &ctx,
        commit_ts: req.now_ms,
      };
      stage_mail_event_in_txn(emitter, writer, &stage)?;
      Ok::<(), Error>(())
    })
    .await;

  if let Err(err) = res {
    let _ = plane.obj().delete(&obj_key, DeleteCond::any()).await;
    return Err(err);
  }
  Ok(message_id)
}

/// Request parameters for extra domain groups sharing a primary submission blob.
pub(crate) struct SharedSubmitOutboxReq<'a> {
  pub tenant_id: TenantId,
  pub domain_id: u64,
  pub account_id: u64,
  pub message_id: u64,
  pub envelope_from: &'a str,
  pub rcpt_domain: &'a str,
  pub rcpt_li: &'a [String],
  pub raw_blob_ref: anydb_mail_core::ObjBlobRef,
  pub total_size_byte: u64,
  pub trace_id: u64,
  pub hop_depth: u8,
  pub now_ms: u64,
  pub event_path: &'a str,
}

/// Persists an additional target-domain `OutboxRecord` reusing `message_id` and `raw_blob_ref`
/// inside a single atomic `create_outbox_with_id` transaction covering quotas and event staging (`RV38_03`).
pub(crate) async fn queue_shared_submit_outbox<S, O, E>(
  plane: &MailPlane<S, O>,
  emitter: &E,
  req: &SharedSubmitOutboxReq<'_>,
) -> Result<OutboxRecord>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
{
  let outbox_id = plane.alloc_id(MailAllocCategory::Outbox).await?;
  plane
    .create_outbox_with_id(
      outbox_id,
      &OutboxReq {
        tenant_id: req.tenant_id,
        domain_id: req.domain_id,
        account_id: Some(req.account_id),
        message_id: req.message_id,
        envelope_from: req.envelope_from,
        rcpt_domain: req.rcpt_domain,
        rcpt_to_li: req.rcpt_li,
        raw_blob_ref: req.raw_blob_ref,
        trace_id: req.trace_id,
        hop_depth: req.hop_depth,
        now_ms: req.now_ms,
      },
      |writer, outbox| {
        let payload = MailEventPayload {
          message_id: req.message_id,
          outbox_id: outbox.outbox_id,
          account_id: req.account_id,
          raw_blob_ref: req.raw_blob_ref,
          total_size_byte: req.total_size_byte,
          trace_id: req.trace_id,
          hop_depth: outbox.hop_depth,
          auth_result_mask: 0,
          arc_status: 0,
        };
        let ctx = TriggerCtx {
          trace_id: req.trace_id,
          hop_depth: outbox.hop_depth,
        };
        let stage = MailEventStage {
          tenant_id: req.tenant_id,
          path: req.event_path.to_owned(),
          kind: "send",
          occurrence_id: outbox.outbox_id,
          payload: &payload,
          ctx: &ctx,
          commit_ts: req.now_ms,
        };
        stage_mail_event_in_txn(emitter, writer, &stage)?;
        Ok::<(), Error>(())
      },
    )
    .await
}
