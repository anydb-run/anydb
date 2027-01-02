//! Forward (`SRS` + `ARC`), Worker object staging (`ML18`/`ML19`/`ML21`) and batched Submit persistence (`ML13`).

use anydb_mail_core::{
  MAX_MAIL_HOP_DEPTH, MailAllocCategory, MailBlobCoord, MailDomainRecord, MailPlane,
  MailQuotaGroupMemberRecord, MailQuotaGroupMemberRecordKey, OutboxRecord, OutboxReq,
  QUOTA_MEMBER_ACCOUNT, QUOTA_MEMBER_DOMAIN, QUOTA_MEMBER_TENANT, SCOPE_PLATFORM_DEFAULT,
  coord_blob_ref, forward_object_key, placement_for_size, worker_object_key,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore, PutCond};
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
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
  loop_guard::{ForwardLoopHeaderReq, prepend_forward_loop_headers},
  usage::{MailUsagePoint, MailUsageSink, make_usage_delta},
  util::{lookup_global_domain, new_trace_id},
};

pub(crate) struct MailUsageEmitReq {
  pub tenant_id: TenantId,
  pub domain_id: u64,
  pub account_id: Option<u64>,
  pub quota_group_id: u64,
  pub point: MailUsagePoint,
  pub msg_cnt: u64,
  pub byte_len: u64,
  pub now_ms: u64,
}

async fn member_group_in_txn<T: RelTxn>(
  txn: &T,
  tenant_id: TenantId,
  member_kind: u8,
  member_id: u64,
) -> Result<Option<u64>> {
  if member_id == 0 {
    return Ok(None);
  }
  let key = MailQuotaGroupMemberRecordKey {
    tenant_id: tenant_id.get(),
    member_kind,
    member_id,
  };
  Ok(
    MailQuotaGroupMemberRecord::get(txn, &key)
      .await?
      .map(|rec| rec.group_id)
      .filter(|&id| id > 0),
  )
}

/// Resolves the effective mail quota group id in a single snapshot transaction (`0` if none).
pub async fn resolve_quota_group_id<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  account_id: Option<u64>,
) -> Result<u64> {
  let txn = plane
    .rel()
    .begin(
      tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      MailQuotaGroupMemberRecord::TABLE,
    )
    .await?;
  let res: Result<u64> = async {
    if let Some(aid) = account_id
      && let Some(gid) = member_group_in_txn(&txn, tenant_id, QUOTA_MEMBER_ACCOUNT, aid).await?
    {
      return Ok(gid);
    }
    if domain_id > 0 {
      if let Some(gid) =
        member_group_in_txn(&txn, tenant_id, QUOTA_MEMBER_DOMAIN, domain_id).await?
      {
        return Ok(gid);
      }
      let probe = MailDomainRecord {
        domain_id,
        tenant_id: tenant_id.get(),
        ..MailDomainRecord::default()
      };
      if let Some(domain) = MailDomainRecord::get(&txn, &probe.key()).await?
        && domain.quota_group_id > 0
      {
        return Ok(domain.quota_group_id);
      }
    }
    Ok(
      member_group_in_txn(&txn, tenant_id, QUOTA_MEMBER_TENANT, tenant_id.get())
        .await?
        .unwrap_or(0),
    )
  }
  .await;
  let _ = txn.rollback().await;
  res
}

#[inline]
pub(crate) fn emit_resolved_usage_point<U: MailUsageSink>(usage: &U, req: MailUsageEmitReq) {
  let mut delta = make_usage_delta(
    req.point,
    req.tenant_id,
    req.domain_id,
    req.quota_group_id,
    req.byte_len,
    req.now_ms,
  );
  delta.msg_cnt = req.msg_cnt;
  usage.record(delta);
}

#[inline]
pub(crate) fn record_mail_usage_point<U: MailUsageSink>(usage: &U, req: MailUsageEmitReq) {
  emit_resolved_usage_point(usage, req);
}

/// Inbound `RouteAction::Forward` execution parameters.
pub(crate) struct ForwardDispatchReq<'a> {
  pub tenant_id: TenantId,
  pub domain_id: u64,
  pub forwarder_domain: &'a str,
  pub sender: &'a str,
  pub target: &'a str,
  pub verify_dest: bool,
  pub raw_eml: &'a [u8],
  pub loop_hdr: Option<ForwardLoopHeaderReq<'a>>,
  pub auth_report: &'a AuthReport,
  #[cfg(feature = "send")]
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
///   then atomically deducts forward quotas and creates `OutboxRecord` (`create_forward_outbox_with_quota_and_id`)
///   + `stage_forward_reclaim_in_writer` + `"send"` trigger row referencing the already-durable object.
pub(crate) async fn dispatch_forward<S, O, E, U>(
  plane: &MailPlane<S, O>,
  emitter: &E,
  usage: &U,
  req: &ForwardDispatchReq<'_>,
) -> Result<OutboxRecord>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  U: MailUsageSink,
{
  let quota_group_id = resolve_quota_group_id(plane, req.tenant_id, req.domain_id, None).await?;
  dispatch_forward_with_quota(plane, emitter, usage, req, quota_group_id).await
}

/// Queues one forwarded email with a pre-resolved `quota_group_id` to avoid extra KV lookups.
pub(crate) async fn dispatch_forward_with_quota<S, O, E, U>(
  plane: &MailPlane<S, O>,
  emitter: &E,
  usage: &U,
  req: &ForwardDispatchReq<'_>,
  quota_group_id: u64,
) -> Result<OutboxRecord>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  U: MailUsageSink,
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
  if req.verify_dest
    && !plane
      .is_forward_dest_allowed(req.tenant_id, req.target)
      .await?
  {
    return Err(Error::PermissionDenied);
  }
  if plane
    .is_recipient_suppressed(req.tenant_id, 0, req.target)
    .await?
  {
    return Err(Error::Suppressed);
  }

  let loop_prepped = req
    .loop_hdr
    .as_ref()
    .map(|hdr| prepend_forward_loop_headers(req.raw_eml, hdr));
  let forward_base = loop_prepped.as_deref().unwrap_or(req.raw_eml);
  let (srs_domain, sealed_raw) =
    seal_and_resolve_forward_identity(plane, req, forward_base).await?;
  let rewritten_sender = rewrite_forward_sender(req.srs, req.sender, &srs_domain, req.now_ms)?;
  let payload_bytes = sealed_raw.as_deref().unwrap_or(forward_base);

  let outbox_id = plane.alloc_id(MailAllocCategory::Outbox).await?;
  let canon_key_text = forward_object_key(req.tenant_id.get(), outbox_id);
  let canon_key = ObjKey::parse(&canon_key_text)?;
  let _ = plane
    .obj()
    .put(&canon_key, payload_bytes, PutCond::if_absent())
    .await?;
  let canon_blob_ref = coord_blob_ref(
    req.bucket_resource_id,
    MailBlobCoord::Forward {
      tenant_id: req.tenant_id.get(),
      outbox_id,
    },
    payload_bytes,
    placement_for_size(payload_bytes.len()),
  );

  let target_li = vec![req.target.to_owned()];
  let trace_id = new_trace_id()?;
  let path = emitter
    .has_rules(req.tenant_id, EngineId::MAIL, false)
    .then(|| format!("mail/{target_domain}/{}", req.target));

  match plane
    .create_forward_outbox_with_quota_and_id(
      outbox_id,
      1,
      payload_bytes.len() as u64,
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
        if let Some(ref path) = path {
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
            path,
            kind: "send",
            occurrence_id: outbox.outbox_id,
            payload: &payload,
            ctx: &ctx,
            commit_ts: req.now_ms,
          };
          stage_mail_event_in_txn(emitter, writer, &stage)?;
        }
        Ok::<(), Error>(())
      },
    )
    .await
  {
    Ok(outbox) => {
      record_mail_usage_point(
        usage,
        MailUsageEmitReq {
          tenant_id: req.tenant_id,
          domain_id: req.domain_id,
          account_id: None,
          quota_group_id,
          point: MailUsagePoint::ForwardSuccess,
          msg_cnt: 1,
          byte_len: payload_bytes.len() as u64,
          now_ms: req.now_ms,
        },
      );
      Ok(outbox)
    }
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

async fn resolve_fallback_forward_domain<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &ForwardDispatchReq<'_>,
) -> Result<Option<String>> {
  let Some(domain) = plane.get_domain(req.tenant_id, req.domain_id).await? else {
    return Ok(None);
  };
  let Some(fallback_dom) = plane
    .resolve_forward_base_domain(req.tenant_id, domain.default_forward_base_id)
    .await?
  else {
    return Ok(None);
  };
  let Some((owner_tid, _)) = lookup_global_domain(plane, &fallback_dom).await? else {
    return Ok(None);
  };
  if owner_tid == req.tenant_id {
    return Ok(Some(fallback_dom));
  }
  if owner_tid.is_root()
    && plane
      .cname_base_by_name(TenantId::ROOT, &fallback_dom)
      .await?
      .is_some_and(|base| base.ns_verified && base.scope == SCOPE_PLATFORM_DEFAULT)
  {
    return Ok(Some(fallback_dom));
  }
  Err(Error::PermissionDenied)
}

#[cfg(feature = "send")]
async fn seal_and_resolve_forward_identity<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &ForwardDispatchReq<'_>,
  raw_eml: &[u8],
) -> Result<(String, Option<Vec<u8>>)> {
  let (srs_domain, mat_opt) = if let Some(own) = dkim_material_for(plane, req.forwarder_domain)
    .await?
    .into_iter()
    .next()
  {
    (req.forwarder_domain.to_owned(), Some(own))
  } else if let Some(fallback_dom) = resolve_fallback_forward_domain(plane, req).await? {
    let fallback_mat = dkim_material_for(plane, &fallback_dom)
      .await?
      .into_iter()
      .next();
    (fallback_dom, fallback_mat)
  } else {
    (req.forwarder_domain.to_owned(), None)
  };
  let Some(mat) = mat_opt else {
    return Ok((srs_domain, None));
  };
  let sealer =
    ArcSealer::new(&mat.domain, &mat.selector, mat.key).with_timestamp(req.now_ms / 1_000);
  let set = sealer
    .seal(
      raw_eml,
      req.hostname,
      &req.auth_report.entries,
      req.auth_report.arc_status,
    )
    .map_err(|_| Error::Config("ARC signing failed"))?;
  Ok((srs_domain, Some(set.prepend_to(raw_eml))))
}

#[cfg(not(feature = "send"))]
async fn seal_and_resolve_forward_identity<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  req: &ForwardDispatchReq<'_>,
  _raw_eml: &[u8],
) -> Result<(String, Option<Vec<u8>>)> {
  let srs_domain = resolve_fallback_forward_domain(plane, req)
    .await?
    .unwrap_or_else(|| req.forwarder_domain.to_owned());
  Ok((srs_domain, None))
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
  let raw_blob_ref = coord_blob_ref(
    req.bucket_resource_id,
    MailBlobCoord::Worker {
      tenant_id: req.tenant_id.get(),
      message_id,
    },
    req.raw_eml,
    placement_for_size(req.raw_eml.len()),
  );
  let path = emitter
    .has_rules(req.tenant_id, EngineId::MAIL, false)
    .then(|| format!("mail/{}/{}/{}", req.domain_norm, req.local_norm, req.target));

  let res = plane
    .with_raw_txn(req.tenant_id, OutboxRecord::TABLE, |writer| {
      MailPlane::<S, O>::stage_worker_reclaim_in_writer(
        writer,
        req.tenant_id,
        message_id,
        req.now_ms,
      )?;
      if let Some(ref path) = path {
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
        let ctx = TriggerCtx {
          trace_id: req.trace_id,
          hop_depth: next_hop,
        };
        let stage = MailEventStage {
          tenant_id: req.tenant_id,
          path,
          kind: "receive",
          occurrence_id: message_id,
          payload: &payload,
          ctx: &ctx,
          commit_ts: req.now_ms,
        };
        stage_mail_event_in_txn(emitter, writer, &stage)?;
      }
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
  pub event_path: Option<&'a str>,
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
        // Guard staging with the filtered path so an empty source_path is never staged
        // if has_rules toggles across an .await point.
        if let Some(event_path) = req.event_path.filter(|path| !path.is_empty())
          && emitter.has_rules(req.tenant_id, EngineId::MAIL, false)
        {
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
            path: event_path,
            kind: "send",
            occurrence_id: outbox.outbox_id,
            payload: &payload,
            ctx: &ctx,
            commit_ts: req.now_ms,
          };
          stage_mail_event_in_txn(emitter, writer, &stage)?;
        }
        Ok::<(), Error>(())
      },
    )
    .await
}
