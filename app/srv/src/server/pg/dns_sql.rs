//! Production `DnsControlBridge` reusing the shared authoritative DNS core.

use std::rc::Rc;

use anydb_base::now_ms;
use anydb_dns_core::{DnsPlane, Error as DnsError, RecordUpsertReq};
use anydb_pg_engine::{
  DnsControlBridge, DnsControlFut, DnsControlResult, DnsControlSqlErr, DnsRecordRmReq,
  DnsRecordSetReq, DnsZoneRmReq, DnsZoneSetReq, EngineCtx,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{PrincipalId, TenantId};
use serde::Serialize;

#[derive(Serialize)]
struct DnsZoneSetSqlResp<'a> {
  ok: bool,
  tenant_id: u64,
  zone_id: u64,
  zone_name: &'a str,
}

#[derive(Serialize)]
struct DnsZoneRmSqlResp<'a> {
  ok: bool,
  tenant_id: u64,
  zone_id: u64,
  zone_name: &'a str,
  removed: bool,
}

#[derive(Serialize)]
struct DnsRecordSetSqlResp {
  ok: bool,
  tenant_id: u64,
  record_id: u64,
  zone_id: u64,
}

#[derive(Serialize)]
struct DnsRecordRmSqlResp {
  ok: bool,
  tenant_id: u64,
  record_id: u64,
  removed: bool,
}

/// `!Send` bridge over one core's authoritative DNS plane.
struct TenantDnsBridge<B: KvStore + Clone + 'static> {
  plane: Rc<DnsPlane<B>>,
}

impl<B: KvStore + Clone + 'static> DnsControlBridge for TenantDnsBridge<B> {
  fn zone_set<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsZoneSetReq<'a>,
  ) -> DnsControlFut<'a> {
    Box::pin(async move {
      let zone = self
        .plane
        .upsert_zone(
          tenant_id,
          req.zone_id,
          req.zone_name,
          req.zone_kind,
          now_ms(),
        )
        .await
        .map_err(map_dns_err)?;
      let resp = DnsZoneSetSqlResp {
        ok: true,
        tenant_id: tenant_id.get(),
        zone_id: zone.zone_id,
        zone_name: zone.zone_norm.as_str(),
      };
      serialize_resp(&resp)
    })
  }

  fn zone_rm<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsZoneRmReq<'a>,
  ) -> DnsControlFut<'a> {
    Box::pin(async move {
      let removed_id = self
        .plane
        .delete_zone_checked(tenant_id, req.zone_id, req.zone_name)
        .await
        .map_err(map_dns_err)?;
      let (zone_id, removed) = match removed_id {
        Some(id) => (id, true),
        None => (req.zone_id, false),
      };
      let resp = DnsZoneRmSqlResp {
        ok: true,
        tenant_id: tenant_id.get(),
        zone_id,
        zone_name: req.zone_name,
        removed,
      };
      serialize_resp(&resp)
    })
  }

  fn record_set<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsRecordSetReq<'a>,
  ) -> DnsControlFut<'a> {
    Box::pin(async move {
      let record = self
        .plane
        .upsert_record(
          tenant_id,
          &RecordUpsertReq {
            record_id: req.record_id,
            zone_id: req.zone_id,
            owner_name: req.owner_name,
            rtype: req.rtype,
            ttl: req.ttl,
            rdata_wire: req.rdata_wire,
            now_ms: now_ms(),
          },
        )
        .await
        .map_err(map_dns_err)?;
      let resp = DnsRecordSetSqlResp {
        ok: true,
        tenant_id: tenant_id.get(),
        record_id: record.record_id,
        zone_id: record.zone_id,
      };
      serialize_resp(&resp)
    })
  }

  fn record_rm<'a>(
    &'a self,
    tenant_id: TenantId,
    _caller_principal_id: PrincipalId,
    req: DnsRecordRmReq,
  ) -> DnsControlFut<'a> {
    Box::pin(async move {
      let removed = self
        .plane
        .delete_record(tenant_id, req.record_id)
        .await
        .map_err(map_dns_err)?;
      let resp = DnsRecordRmSqlResp {
        ok: true,
        tenant_id: tenant_id.get(),
        record_id: req.record_id,
        removed,
      };
      serialize_resp(&resp)
    })
  }
}

/// Mounts the production DNS control bridge on `engine`, logging failures without aborting boot.
pub(super) fn mount_dns_bridge<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
) {
  let plane = match DnsPlane::new(engine.backend.clone()) {
    Ok(plane) => plane,
    Err(err) => {
      log::warn!("failed to mount dns control bridge: {err}");
      return;
    }
  };
  engine.set_dns_bridge(Some(Rc::new(TenantDnsBridge {
    plane: Rc::new(plane),
  })));
}

fn serialize_resp<T: Serialize>(resp: &T) -> DnsControlResult<String> {
  sonic_rs::to_string(resp).map_err(|err| DnsControlSqlErr::new("XX000", err.to_string()))
}

fn map_dns_err(err: DnsError) -> DnsControlSqlErr {
  let sqlstate = match &err {
    DnsError::PermissionDenied => "42501",
    DnsError::Conflict => "23505",
    DnsError::InvalidRow(_) | DnsError::InvalidArgument(_) | DnsError::NotFound => "23514",
    _ => "XX000",
  };
  DnsControlSqlErr::new(sqlstate, err.to_string())
}
