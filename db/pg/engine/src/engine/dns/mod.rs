//! Cooperative `anydb.dns_*` control-plane plugin backend driven on `SqlTxn`.

mod plugin;

use core::{cell::RefCell, fmt, future::Future, pin::Pin, result::Result as CoreResult};
use std::rc::Rc;

use anydb_plugin_core::PluginRegistry;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{DatabaseId, PrincipalId, TenantId};
use anydb_store::KvRelEngine;
pub(crate) use plugin::{DnsControlPlugin, dns_func_arg_names};

use super::{
  control_gate::tenant_admin_allowed, mail::active_eval_key, session_replay::SessionReplayMap,
};
use crate::{Error, Result, engine::EngineCtx};

/// Boxed future returned by [`DnsControlBridge`] DNS operations.
pub type DnsControlFut<'a> = Pin<Box<dyn Future<Output = DnsControlResult<String>> + 'a>>;

/// Shared, replaceable DNS control bridge slot.
type DnsControlBridgeSlot = Rc<RefCell<Option<Rc<dyn DnsControlBridge>>>>;

/// Structured diagnostic error returned by cooperative `anydb.dns_*` operations.
#[derive(Debug, Clone)]
pub struct DnsControlSqlErr {
  /// PostgreSQL SQLSTATE reported to the caller.
  pub sqlstate: &'static str,
  /// Secret-free diagnostic message.
  pub message: Box<str>,
}

impl DnsControlSqlErr {
  /// Builds one structured DNS control-plane diagnostic.
  pub fn new(sqlstate: &'static str, message: impl Into<Box<str>>) -> Self {
    Self {
      sqlstate,
      message: message.into(),
    }
  }

  fn async_pending() -> Self {
    Self::new("XXS01", "dns control operation staged for refill")
  }

  fn denied() -> Self {
    Self::new(
      "42501",
      "permission denied: CAP_TENANT_ADMIN required for dns operations",
    )
  }

  fn unavailable() -> Self {
    Self::new(
      "0A000",
      "dns operations are unavailable: DNS control bridge is not mounted",
    )
  }
}

/// Result of one cooperative `anydb.dns_*` operation.
pub type DnsControlResult<T> = CoreResult<T, DnsControlSqlErr>;

/// Owned request emitted by `anydb.dns_zone_set`.
pub struct DnsZoneSetReq<'a> {
  /// Existing zone identifier, or `0` to allocate or upsert by name.
  pub zone_id: u64,
  /// Requested zone name, normalized by the bridge before persistence.
  pub zone_name: &'a str,
  /// Zone kind (`0` = tenant, `1` = system).
  pub zone_kind: u8,
}

/// Owned request emitted by `anydb.dns_zone_rm`.
pub struct DnsZoneRmReq<'a> {
  /// Zone identifier, or `0` when addressed by `zone_name`.
  pub zone_id: u64,
  /// Zone name when addressed by name instead of identifier.
  pub zone_name: &'a str,
}

/// Owned request emitted by `anydb.dns_record_set`.
pub struct DnsRecordSetReq<'a> {
  /// Existing record identifier, or `0` to allocate or upsert.
  pub record_id: u64,
  /// Owning zone identifier inside the caller tenant.
  pub zone_id: u64,
  /// Record owner name, normalized by the bridge before persistence.
  pub owner_name: &'a str,
  /// Numeric DNS record type.
  pub rtype: u16,
  /// Record time to live in seconds.
  pub ttl: u32,
  /// RFC 1035 wire-format RDATA bytes.
  pub rdata_wire: &'a [u8],
}

/// Owned request emitted by `anydb.dns_record_rm`.
pub struct DnsRecordRmReq {
  /// Record identifier inside the caller tenant.
  pub record_id: u64,
}

/// Lightweight `!Send` bridge from `anydb.dns_*` SQL functions to the shared
/// authoritative DNS control-plane core.
///
/// Every implementation must enforce tenant isolation, validate rows through
/// the DNS domain validators and serialize only secret-free metadata.
pub trait DnsControlBridge {
  /// Inserts or updates one authoritative zone for the caller tenant.
  fn zone_set<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    req: DnsZoneSetReq<'a>,
  ) -> DnsControlFut<'a>;
  /// Removes one authoritative zone for the caller tenant.
  fn zone_rm<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    req: DnsZoneRmReq<'a>,
  ) -> DnsControlFut<'a>;
  /// Inserts or updates one resource record inside the caller tenant's zone.
  fn record_set<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    req: DnsRecordSetReq<'a>,
  ) -> DnsControlFut<'a>;
  /// Removes one resource record from the caller tenant's zone.
  fn record_rm<'a>(
    &'a self,
    tenant_id: TenantId,
    caller_principal_id: PrincipalId,
    req: DnsRecordRmReq,
  ) -> DnsControlFut<'a>;
}

/// One staged DNS control-plane operation.
pub(crate) enum DnsControlOp {
  ZoneSet {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    zone_id: u64,
    zone_name: String,
    zone_kind: u8,
  },
  ZoneRm {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    zone_id: u64,
    zone_name: String,
  },
  RecordSet {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    record_id: u64,
    zone_id: u64,
    owner_name: String,
    rtype: u16,
    ttl: u32,
    rdata_wire: Vec<u8>,
  },
  RecordRm {
    tenant_id: TenantId,
    db_id: DatabaseId,
    caller_principal_id: PrincipalId,
    record_id: u64,
  },
}

impl fmt::Debug for DnsControlOp {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::ZoneSet {
        tenant_id,
        caller_principal_id,
        zone_id,
        zone_name,
        zone_kind,
        ..
      } => f
        .debug_struct("ZoneSet")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("zone_id", zone_id)
        .field("zone_name", zone_name)
        .field("zone_kind", zone_kind)
        .finish_non_exhaustive(),
      Self::ZoneRm {
        tenant_id,
        caller_principal_id,
        zone_id,
        zone_name,
        ..
      } => f
        .debug_struct("ZoneRm")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("zone_id", zone_id)
        .field("zone_name", zone_name)
        .finish_non_exhaustive(),
      Self::RecordSet {
        tenant_id,
        caller_principal_id,
        record_id,
        zone_id,
        owner_name,
        rtype,
        ttl,
        ..
      } => f
        .debug_struct("RecordSet")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("record_id", record_id)
        .field("zone_id", zone_id)
        .field("owner_name", owner_name)
        .field("rtype", rtype)
        .field("ttl", ttl)
        .finish_non_exhaustive(),
      Self::RecordRm {
        tenant_id,
        caller_principal_id,
        record_id,
        ..
      } => f
        .debug_struct("RecordRm")
        .field("tenant_id", tenant_id)
        .field("caller_principal_id", caller_principal_id)
        .field("record_id", record_id)
        .finish_non_exhaustive(),
    }
  }
}

impl DnsControlOp {
  fn caller(&self) -> (TenantId, DatabaseId, PrincipalId) {
    match self {
      Self::ZoneSet {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      }
      | Self::ZoneRm {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      }
      | Self::RecordSet {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      }
      | Self::RecordRm {
        tenant_id,
        db_id,
        caller_principal_id,
        ..
      } => (*tenant_id, *db_id, *caller_principal_id),
    }
  }
}

/// Cooperative evaluation hooks bridging [`super::SequenceEvalGuard`] and [`EngineDns`].
pub(crate) trait DnsControlEvalHooks {
  fn begin_eval(&self, key: u64);
  fn finish_eval(&self, key: u64);
}

/// Per-core synchronous backend of the built-in `anydb_dns` control-plane plugin.
pub(crate) struct EngineDns<B: KvStore> {
  rel_catalog: KvRelEngine<B>,
  states: SessionReplayMap<DnsControlOp, DnsControlResult<String>>,
  bridge: DnsControlBridgeSlot,
}

impl<B: KvStore + Clone + 'static> Clone for EngineDns<B> {
  fn clone(&self) -> Self {
    Self {
      rel_catalog: self.rel_catalog.clone(),
      states: self.states.clone(),
      bridge: Rc::clone(&self.bridge),
    }
  }
}

impl<B: KvStore + Clone + 'static> EngineDns<B> {
  /// Builds a per-core DNS control backend over the static relational catalog.
  pub(crate) fn new(rel_catalog: KvRelEngine<B>) -> Self {
    Self {
      rel_catalog,
      states: SessionReplayMap::new(),
      bridge: Rc::new(RefCell::new(None)),
    }
  }

  /// Mounts or clears the bridge used by `anydb.dns_*`.
  pub(crate) fn set_bridge(&self, bridge: Option<Rc<dyn DnsControlBridge>>) {
    *self.bridge.borrow_mut() = bridge;
  }

  /// Starts a retryable evaluation frame for `key`.
  pub(crate) fn begin_eval(&self, key: u64) {
    self.states.begin_eval(key);
  }

  /// Rewinds the replay cursor for `key` to the start of the active frame.
  pub(crate) fn reset_eval_cursor(&self, key: u64) {
    self.states.reset_eval_cursor(key);
  }

  /// Current replay cursor for `key`, or `0` when no session entry exists.
  pub(crate) fn cursor(&self, key: u64) -> usize {
    self.states.cursor(key)
  }

  /// Advances the replay cursor for `key` by `delta` slots.
  pub(crate) fn advance_cursor(&self, key: u64, delta: usize) {
    self.states.advance_cursor(key, delta);
  }

  /// Drops uncommitted replies from the active evaluation frame and rewinds the cursor.
  pub(crate) fn rollback_eval_cursor(&self, key: u64) {
    self.states.rollback_eval_cursor(key);
  }

  /// Ends the current evaluation frame for `key` and clears idle state.
  pub(crate) fn finish_eval(&self, key: u64) {
    self.states.finish_eval(key);
  }

  /// Drops all retained state for session `key`.
  pub(crate) fn clear_session(&self, key: u64) {
    self.states.clear_session(key);
  }

  /// Executes all staged DNS operations for `key` against the mounted bridge.
  pub(crate) async fn refill_pending(&self, key: u64) {
    self
      .states
      .refill_bridge(key, &self.bridge, |op, bridge| self.eval_op(op, bridge))
      .await;
  }

  async fn eval_op(
    &self,
    op: DnsControlOp,
    bridge: Option<Rc<dyn DnsControlBridge>>,
  ) -> DnsControlResult<String> {
    let (tenant_id, db_id, caller) = op.caller();
    self.require_tenant_admin(tenant_id, db_id, caller).await?;
    let Some(bridge) = bridge else {
      return Err(DnsControlSqlErr::unavailable());
    };
    match op {
      DnsControlOp::ZoneSet {
        tenant_id,
        caller_principal_id,
        zone_id,
        zone_name,
        zone_kind,
        ..
      } => {
        bridge
          .zone_set(
            tenant_id,
            caller_principal_id,
            DnsZoneSetReq {
              zone_id,
              zone_name: &zone_name,
              zone_kind,
            },
          )
          .await
      }
      DnsControlOp::ZoneRm {
        tenant_id,
        caller_principal_id,
        zone_id,
        zone_name,
        ..
      } => {
        bridge
          .zone_rm(
            tenant_id,
            caller_principal_id,
            DnsZoneRmReq {
              zone_id,
              zone_name: &zone_name,
            },
          )
          .await
      }
      DnsControlOp::RecordSet {
        tenant_id,
        caller_principal_id,
        record_id,
        zone_id,
        owner_name,
        rtype,
        ttl,
        rdata_wire,
        ..
      } => {
        bridge
          .record_set(
            tenant_id,
            caller_principal_id,
            DnsRecordSetReq {
              record_id,
              zone_id,
              owner_name: &owner_name,
              rtype,
              ttl,
              rdata_wire: &rdata_wire,
            },
          )
          .await
      }
      DnsControlOp::RecordRm {
        tenant_id,
        caller_principal_id,
        record_id,
        ..
      } => {
        bridge
          .record_rm(tenant_id, caller_principal_id, DnsRecordRmReq { record_id })
          .await
      }
    }
  }

  async fn require_tenant_admin(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    principal_id: PrincipalId,
  ) -> DnsControlResult<()> {
    match tenant_admin_allowed(&self.rel_catalog, tenant_id, db_id, principal_id).await {
      Ok(true) => Ok(()),
      Ok(false) => Err(DnsControlSqlErr::denied()),
      Err(err) => Err(DnsControlSqlErr::new("XX000", err)),
    }
  }

  /// Replays or stages one DNS operation in the active session frame.
  pub(crate) fn stage_or_replay(&self, op: DnsControlOp) -> DnsControlResult<String> {
    let key = active_eval_key();
    if key == 0 {
      return Err(DnsControlSqlErr::new(
        "XX000",
        "anydb.dns_* invoked outside an active session scope",
      ));
    }
    self
      .states
      .replay_or_stage_with(key, op, |op, _| op, Clone::clone)
      .unwrap_or_else(|| Err(DnsControlSqlErr::async_pending()))
  }
}

impl<B: KvStore + Clone + 'static> DnsControlEvalHooks for EngineDns<B> {
  fn begin_eval(&self, key: u64) {
    Self::begin_eval(self, key);
  }

  fn finish_eval(&self, key: u64) {
    Self::finish_eval(self, key);
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Mounts or clears the per-core bridge used by `anydb.dns_*`.
  pub fn set_dns_bridge(&self, bridge: Option<Rc<dyn DnsControlBridge>>) {
    self.dns.set_bridge(bridge);
  }
}

/// Registers and preinstalls the built-in `anydb_dns` extension in `reg`.
pub(crate) fn register_plugin<B: KvStore + Clone + 'static>(
  reg: &mut PluginRegistry,
  dns: &EngineDns<B>,
) -> Result<()> {
  reg.register_builtin(DnsControlPlugin::from_backend(dns.clone()));
  reg
    .install_preinstalled("anydb_dns")
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  Ok(())
}
