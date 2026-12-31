//! Control-plane `sys/tenant#quota_exceeded` event staging after sealed usage folding.

use core::{result::Result as CoreResult, time::Duration};
use std::io;

use anydb_base::{Error as BaseError, TimeoutBudget};
use anydb_spi_kv::{CdcSource, KvStore, KvTxn, ShardFence};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{EventInputRef, TriggerCtx};
use anydb_spi_type::{EngineId, TenantId};
use anydb_tenant::{Error as TenantError, TenantPlane};
use anydb_usage::{Error as UsageError, QuotaGateStatus, TenantQuotaPolicy};
use hio_exec::timeout;
use hio_sync::{AbortSource, AbortToken};

struct KvTxnEventSink<'a, B: KvStore> {
  kv: &'a B,
  txn: &'a mut B::Txn,
  fences: Vec<ShardFence>,
  staged: usize,
}

impl<B: KvStore> EventTxnSink for KvTxnEventSink<'_, B> {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    let fence = self
      .kv
      .shard_fence(&key)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
    if !self
      .fences
      .iter()
      .any(|existing| existing.shard == fence.shard)
    {
      self.fences.push(fence);
    }
    self
      .txn
      .put(key, value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
    self.staged = self.staged.saturating_add(1);
    Ok(())
  }
}

fn tenant_err_to_usage(err: TenantError) -> UsageError {
  match err {
    TenantError::Kv(kv) => UsageError::Kv(kv),
    TenantError::Rel(rel) => UsageError::Rel(rel),
    TenantError::Conflict => UsageError::Base(BaseError::Conflict),
    other => UsageError::Base(BaseError::Io(io::Error::other(other.to_string()))),
  }
}

fn proto_err_to_usage(err: ProtoErr) -> UsageError {
  UsageError::Base(BaseError::Io(io::Error::other(err.to_string())))
}

/// Execution parameters for [`emit_quota_exceeded_events_prepared`].
pub(super) struct QuotaEmitCtx<'a> {
  pub(super) occurred_ms: u64,
  pub(super) cdc_synced: bool,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
}

/// Stages `sys/tenant#quota_exceeded` outbox rows in real KV transactions for
/// every newly tripped tenant in `status_li`.
pub(super) async fn emit_quota_exceeded_events_prepared<B: KvStore + Clone + 'static>(
  kv: &B,
  plane: &TenantPlane<B>,
  status_li: &[QuotaGateStatus],
  ctx: QuotaEmitCtx<'_>,
) -> CoreResult<usize, UsageError> {
  let QuotaEmitCtx {
    occurred_ms,
    cdc_synced,
    budget,
    abort,
  } = ctx;
  if abort.is_aborted() {
    return Err(UsageError::Canceled);
  }
  let _ = budget
    .effective_deadline_checked()
    .map_err(UsageError::Base)?;
  let mut emitted = 0usize;
  for status in status_li {
    if !(status.gate_updated && status.exceeded) {
      continue;
    }
    let Some(tenant_id) = TenantId::new(status.tenant_id.get()) else {
      continue;
    };
    if !cdc_synced
      || plane.cached_tenant(tenant_id).is_none()
      || plane.cached_gate_if_present(tenant_id).is_none()
    {
      match plane.prepare_tenant(tenant_id).await {
        Ok(()) => {}
        Err(TenantError::NotFound) => continue,
        Err(err) => return Err(tenant_err_to_usage(err)),
      }
    }
    if !plane.has_rules(tenant_id, EngineId::SYS, true) {
      continue;
    }
    let payload = format!(
      "{{\"tenant_id\":{},\"total_bytes\":{},\"hard_byte_limit\":{}}}",
      status.tenant_id.get(),
      status.total_bytes,
      status.hard_byte_limit
    );
    let req = EventStageReq {
      origin_tenant_id: tenant_id,
      occurred_ms,
      occurrence_id: status.tenant_id.get(),
      input: EventInputRef {
        engine_id: EngineId::SYS,
        source_path: "sys/tenant",
        event_kind: "quota_exceeded",
        payload: payload.as_bytes(),
      },
    };
    let mut prepared = false;
    loop {
      if abort.is_aborted() {
        return Err(UsageError::Canceled);
      }
      let deadline = budget
        .effective_deadline_checked()
        .map_err(UsageError::Base)?;
      let mut txn = kv.begin(deadline).await.map_err(UsageError::Kv)?;
      let (stage_res, staged, fences) = {
        let mut sink = KvTxnEventSink {
          kv,
          txn: &mut txn,
          fences: Vec::new(),
          staged: 0,
        };
        let res = plane.stage_in_txn(&mut sink, &TriggerCtx::new(0), &req);
        (res, sink.staged, sink.fences)
      };
      match stage_res {
        Ok(_) if staged == 0 => {
          txn.rollback().await.map_err(UsageError::Kv)?;
          break;
        }
        Ok(_) => {
          txn
            .commit(&fences, deadline)
            .await
            .map_err(UsageError::Kv)?;
          emitted = emitted.saturating_add(staged);
          break;
        }
        Err(ProtoErr::EmitFailed(_)) if !prepared => {
          let _ = txn.rollback().await;
          prepared = true;
          match plane.prepare_tenant(tenant_id).await {
            Ok(()) => {}
            Err(TenantError::NotFound) => break,
            Err(err) => return Err(tenant_err_to_usage(err)),
          }
          if !plane.has_rules(tenant_id, EngineId::SYS, true) {
            break;
          }
        }
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(proto_err_to_usage(err));
        }
      }
    }
  }
  Ok(emitted)
}

/// Syncs `plane` CDC gate state and stages `sys/tenant#quota_exceeded` outbox
/// rows for every newly tripped tenant in `status_li`.
///
/// # Errors
///
/// Returns storage, tenant-plane, timeout, or cancellation failures.
pub async fn emit_quota_exceeded_events<B: KvStore + CdcSource + Clone + 'static>(
  kv: &B,
  plane: &TenantPlane<B>,
  status_li: &[QuotaGateStatus],
  occurred_ms: u64,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<usize, UsageError> {
  if abort.is_aborted() {
    return Err(UsageError::Canceled);
  }
  let _ = budget
    .effective_deadline_checked()
    .map_err(UsageError::Base)?;
  let _ = plane.sync_gate_cdc().await.map_err(tenant_err_to_usage)?;
  emit_quota_exceeded_events_prepared(
    kv,
    plane,
    status_li,
    QuotaEmitCtx {
      occurred_ms,
      cdc_synced: true,
      budget,
      abort,
    },
  )
  .await
}

/// Folds sealed PG and S3 usage rows, evaluates `policy_li`, syncs tenant CDC
/// gates into `plane`, and stages `sys/tenant#quota_exceeded` outbox events.
///
/// # Errors
///
/// Returns folded usage, quota gate updates, or a storage/tenant/usage failure.
pub async fn fold_s3_sealed_hours_with_plane<B: KvStore + CdcSource + Clone + 'static>(
  kv: &B,
  plane: &TenantPlane<B>,
  now_ms: u64,
  policy_li: &[TenantQuotaPolicy],
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> CoreResult<(usize, Vec<QuotaGateStatus>), UsageError> {
  let (removed, status_li) =
    super::fold_s3_sealed_hours_once(kv, now_ms, policy_li, budget, abort).await?;
  let emitted = emit_quota_exceeded_events(kv, plane, &status_li, now_ms, budget, abort).await?;
  if emitted > 0 {
    log::debug!("s3 usage staged {emitted} sys/tenant#quota_exceeded outbox event(s)");
  }
  Ok((removed, status_li))
}

pub(super) async fn emit_quota_events_timeout<B: KvStore + Clone + 'static>(
  kv: &B,
  plane: &TenantPlane<B>,
  status_li: &[QuotaGateStatus],
  now: u64,
  step_timeout: Duration,
) {
  let budget = super::s3_usage_step_budget(step_timeout);
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  match timeout(
    step_timeout,
    emit_quota_exceeded_events_prepared(
      kv,
      plane,
      status_li,
      QuotaEmitCtx {
        occurred_ms: now,
        cdc_synced: false,
        budget,
        abort: &abort_tok,
      },
    ),
  )
  .await
  {
    Ok(Ok(emitted)) => {
      if emitted > 0 {
        log::debug!("s3 usage collector staged {emitted} quota_exceeded outbox event(s)");
      }
    }
    Ok(Err(err)) => log::warn!("s3 usage quota_exceeded event emit failed: {err}"),
    Err(_) => log::warn!("s3 usage quota_exceeded event emit timed out after {step_timeout:?}"),
  }
}
