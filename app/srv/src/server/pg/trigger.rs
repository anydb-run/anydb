//! Production `TriggerBridge` reusing the shared tenant-plane trigger core.

use std::rc::Rc;

use anydb_base::now_ms;
use anydb_pg_engine::{
  TriggerBridge, TriggerEmitReq, TriggerFut, TriggerReplayReq, TriggerResult, TriggerRuleSetReq,
  TriggerSqlErr,
};
use anydb_rel_sys::TriggerRuleRecord;
use anydb_spi_kv::{KvStore, KvTxn, ShardFence, push_unique_fence};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{AuthSession, CapMask, EventInputRef, TenantErr, TriggerCtx};
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
use anydb_tenant::{Error as TenantError, TenantPlane};
use ihash::hash64;
use serde::Serialize;

/// Event sink staging outbox and loop-error rows into one KV transaction.
struct KvTxnEventSink<'a, B: KvStore> {
  kv: &'a B,
  txn: &'a mut B::Txn,
  fence_li: Vec<ShardFence>,
  put_cnt: usize,
}

impl<B: KvStore> EventTxnSink for KvTxnEventSink<'_, B> {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    push_unique_fence(self.kv, &mut self.fence_li, &key)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
    self
      .txn
      .put(key, value)
      .map_err(|err| ProtoErr::EmitFailed(err.to_string().into()))?;
    self.put_cnt = self.put_cnt.saturating_add(1);
    Ok(())
  }
}

#[derive(Serialize)]
struct TriggerEmitSqlResp<'a> {
  ok: bool,
  tenant_id: u64,
  staged: usize,
  source_path: &'a str,
  event_kind: &'a str,
}

#[derive(Serialize)]
struct TriggerReplaySqlResp {
  ok: bool,
  tenant_id: u64,
  error_id: u64,
  event_id: u64,
}

#[derive(Serialize)]
struct TriggerRuleSetSqlResp {
  ok: bool,
  tenant_id: u64,
  rule_id: u64,
}

#[derive(Serialize)]
struct TriggerRuleRmSqlResp {
  ok: bool,
  tenant_id: u64,
  rule_id: u64,
  removed: bool,
}

/// `!Send` bridge over one core's `TenantPlane`.
pub(crate) struct TenantTriggerBridge<B: KvStore + Clone + 'static> {
  plane: Rc<TenantPlane<B>>,
}

impl<B: KvStore + Clone + 'static> TenantTriggerBridge<B> {
  fn new(plane: Rc<TenantPlane<B>>) -> Self {
    Self { plane }
  }

  async fn emit_inner(&self, req: TriggerEmitReq<'_>) -> TriggerResult<String> {
    let tenant = req.tenant_id;
    self
      .plane
      .prepare_tenant(tenant)
      .await
      .map_err(map_tenant_err)?;
    let is_sys = req.engine_id == EngineId::SYS;
    if !self.plane.has_rules(tenant, req.engine_id, is_sys) {
      return serialize_emit(&req, 0);
    }
    let occurred_ms = now_ms().max(1);
    let occurrence_id = occurrence_id_for(&req, occurred_ms);
    let trigger_ctx = if req.trigger_ctx.trace_id == 0 {
      TriggerCtx {
        trace_id: occurrence_id,
        hop_depth: req.trigger_ctx.hop_depth,
      }
    } else {
      req.trigger_ctx
    };
    let stage_req = EventStageReq {
      origin_tenant_id: tenant,
      occurred_ms,
      occurrence_id,
      input: EventInputRef {
        engine_id: req.engine_id,
        source_path: req.source_path,
        event_kind: req.event_kind,
        payload: req.payload,
      },
    };
    let store = self.plane.store();
    let mut txn = store
      .begin(None)
      .await
      .map_err(|err| TriggerSqlErr::new("XX000", err.to_string()))?;
    let (stage_res, put_cnt, fence_li) = {
      let mut sink = KvTxnEventSink {
        kv: store,
        txn: &mut txn,
        fence_li: Vec::new(),
        put_cnt: 0,
      };
      let res = self.plane.stage_in_txn(&mut sink, &trigger_ctx, &stage_req);
      (res, sink.put_cnt, sink.fence_li)
    };
    match stage_res {
      Ok(staged) => {
        if put_cnt == 0 {
          let _ = txn.rollback().await;
        } else {
          txn
            .commit(&fence_li, None)
            .await
            .map_err(|err| TriggerSqlErr::new("XX000", err.to_string()))?;
        }
        serialize_emit(&req, staged)
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(TriggerSqlErr::new("XX000", err.to_string()))
      }
    }
  }

  async fn set_rule_inner(
    &self,
    tenant_id: TenantId,
    req: TriggerRuleSetReq<'_>,
  ) -> TriggerResult<String> {
    let record = TriggerRuleRecord {
      rule_id: req.rule_id,
      tenant_id: tenant_id.get(),
      scope: req.scope,
      engine_mask: req.engine_mask,
      source_prefix: req.source_prefix.to_owned(),
      event_mask: req.event_mask,
      target_path: req.target_path.to_owned(),
      max_depth: req.max_depth,
      timeout_ms: req.timeout_ms,
      max_attempts: req.max_attempts,
      base_backoff_ms: req.base_backoff_ms,
      enabled: req.enabled,
      created_ms: 0,
      is_alert_rule: req.is_alert_rule,
    };
    let saved = self
      .plane
      .upsert_rule(tenant_id, &record)
      .await
      .map_err(map_tenant_err)?;
    let resp = TriggerRuleSetSqlResp {
      ok: true,
      tenant_id: tenant_id.get(),
      rule_id: saved.rule_id,
    };
    sonic_rs::to_string(&resp).map_err(|err| TriggerSqlErr::new("XX000", err.to_string()))
  }

  async fn rm_rule_inner(&self, tenant_id: TenantId, rule_id: u64) -> TriggerResult<String> {
    let removed = self
      .plane
      .remove_rule(tenant_id, rule_id)
      .await
      .map_err(map_tenant_err)?;
    let resp = TriggerRuleRmSqlResp {
      ok: true,
      tenant_id: tenant_id.get(),
      rule_id,
      removed,
    };
    sonic_rs::to_string(&resp).map_err(|err| TriggerSqlErr::new("XX000", err.to_string()))
  }

  async fn replay_inner(&self, req: TriggerReplayReq) -> TriggerResult<String> {
    let caller = AuthSession {
      tenant_id: req.tenant_id,
      principal_id: req.caller_principal_id,
      engine_id: EngineId::SYS,
      cap_mask: CapMask::ALL,
      trigger_ctx: TriggerCtx::new(0),
      is_system: true,
    };
    let event_id = self
      .plane
      .replay_trigger_error(&caller, req.error_id, None)
      .await
      .map_err(map_tenant_err)?;
    let resp = TriggerReplaySqlResp {
      ok: true,
      tenant_id: req.tenant_id.get(),
      error_id: req.error_id,
      event_id,
    };
    sonic_rs::to_string(&resp).map_err(|err| TriggerSqlErr::new("XX000", err.to_string()))
  }
}

impl<B: KvStore + Clone + 'static> TriggerBridge for TenantTriggerBridge<B> {
  fn emit_event<'a>(&'a self, req: TriggerEmitReq<'a>) -> TriggerFut<'a> {
    Box::pin(async move { self.emit_inner(req).await })
  }

  fn replay_error<'a>(&'a self, req: TriggerReplayReq) -> TriggerFut<'a> {
    Box::pin(async move { self.replay_inner(req).await })
  }

  fn set_rule<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: TriggerRuleSetReq<'a>,
  ) -> TriggerFut<'a> {
    Box::pin(async move { self.set_rule_inner(tenant_id, req).await })
  }

  fn rm_rule<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    rule_id: u64,
  ) -> TriggerFut<'a> {
    Box::pin(async move { self.rm_rule_inner(tenant_id, rule_id).await })
  }
}

/// Wraps one core's tenant control plane into the engine-facing trigger bridge.
#[must_use]
pub(crate) fn trigger_bridge<B: KvStore + Clone + 'static>(
  plane: Rc<TenantPlane<B>>,
) -> Rc<dyn TriggerBridge> {
  Rc::new(TenantTriggerBridge::new(plane))
}

fn serialize_emit(req: &TriggerEmitReq<'_>, staged: usize) -> TriggerResult<String> {
  let resp = TriggerEmitSqlResp {
    ok: true,
    tenant_id: req.tenant_id.get(),
    staged,
    source_path: req.source_path,
    event_kind: req.event_kind,
  };
  sonic_rs::to_string(&resp).map_err(|err| TriggerSqlErr::new("XX000", err.to_string()))
}

fn occurrence_id_for(req: &TriggerEmitReq<'_>, occurred_ms: u64) -> u64 {
  let mut buf = Vec::with_capacity(25 + req.source_path.len() + req.event_kind.len());
  buf.extend_from_slice(&req.tenant_id.get().to_be_bytes());
  buf.extend_from_slice(&req.trigger_ctx.trace_id.to_be_bytes());
  buf.push(req.trigger_ctx.hop_depth);
  buf.extend_from_slice(&occurred_ms.to_be_bytes());
  buf.extend_from_slice(req.source_path.as_bytes());
  buf.push(0);
  buf.extend_from_slice(req.event_kind.as_bytes());
  hash64(&buf).max(1)
}

fn map_tenant_err(err: TenantError) -> TriggerSqlErr {
  let sqlstate = match &err {
    TenantError::PermissionDenied | TenantError::GateBlocked | TenantError::NotFound => "42501",
    TenantError::InvalidRow(_) => "23514",
    TenantError::Spi(inner) => match inner {
      TenantErr::PermissionDenied | TenantErr::GateBlocked | TenantErr::NotFound => "42501",
      _ => "XX000",
    },
    TenantError::Conflict => "22023",
    TenantError::Unsupported(_) => "0A000",
    TenantError::Kv(_) | TenantError::Rel(_) => "XX000",
  };
  TriggerSqlErr::new(sqlstate, err.to_string())
}
