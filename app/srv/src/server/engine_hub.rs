//! Compile-time multi-engine [`EngineHub`] assembly and shard-takeover resource recovery (`IF110`).

#[cfg(feature = "role-kv")]
use core::cell::OnceCell;
#[cfg(feature = "role-kv")]
use std::rc::Rc;

#[cfg(feature = "role-kv")]
use anydb_kv_txn::scan_shard_mvcc_page;
#[cfg(feature = "role-kv")]
use anydb_net::Shutdown;
#[cfg(feature = "role-kv")]
use anydb_spi_tenant::EngineChain;
#[cfg(any(feature = "role-sql", feature = "dns", feature = "mail_send"))]
use anydb_spi_tenant::EngineLink;
use anydb_spi_tenant::{EngineEnd, EngineHub};
#[cfg(feature = "role-kv")]
use anydb_spi_tenant::{TenantErr as SpiTenantErr, sys_table_id};
#[cfg(feature = "role-kv")]
use anydb_spi_type::{ShardId, TenantId};
#[cfg(feature = "role-kv")]
use anydb_tenant::{Error as TenantErr, TenantPlane};
#[cfg(feature = "role-kv")]
use hio::{Either, select};
#[cfg(feature = "role-kv")]
use hio_sync::{AbortToken, Notify};
#[cfg(feature = "role-kv")]
use hlc_clock::HlcTs;

#[cfg(feature = "role-kv")]
use super::{
  kv_adapter::{NodeKvBackend, RemoteKvStore},
  node_kv_dispatch::NodeShardMgr,
};

type Hub0 = EngineEnd;

#[cfg(feature = "role-sql")]
type Hub1 = EngineLink<anydb_pg_engine::PgEngineAdapter, Hub0>;
#[cfg(not(feature = "role-sql"))]
type Hub1 = Hub0;

#[cfg(feature = "dns")]
type Hub2 = EngineLink<anydb_dns_core::DnsEngineAdapter, Hub1>;
#[cfg(not(feature = "dns"))]
type Hub2 = Hub1;

#[cfg(feature = "mail_send")]
type Hub3 = EngineLink<anydb_mail_core::MailEngineAdapter, Hub2>;
#[cfg(not(feature = "mail_send"))]
type Hub3 = Hub2;

/// Static compile-time engine chain assembling all enabled protocol adapters (`role-sql`, `dns`, `mail_send`).
pub type NodeEngineChain = Hub3;

/// Concrete per-node static [`EngineHub`] carrying zero dynamic dispatch.
pub type NodeEngineHub = EngineHub<NodeEngineChain>;

/// Builds the node-wide static [`EngineHub`] from compile-time enabled engine adapters.
#[must_use]
pub fn node_engine_hub() -> NodeEngineHub {
  let hub = EngineHub::empty();
  #[cfg(feature = "role-sql")]
  let hub = hub.with(anydb_pg_engine::PgEngineAdapter);
  #[cfg(feature = "dns")]
  let hub = hub.with(anydb_dns_core::DnsEngineAdapter);
  #[cfg(feature = "mail_send")]
  let hub = hub.with(anydb_mail_core::MailEngineAdapter);
  hub
}

#[cfg(feature = "role-kv")]
const SHARD_TENANT_SCAN_BATCH: usize = 64;

#[cfg(feature = "role-kv")]
fn colocated_tenant_prefix(tenant_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(10);
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tenant_id.to_be_bytes());
  key
}

#[cfg(feature = "role-kv")]
fn colocated_resource_row_prefix(tenant_id: u64) -> Vec<u8> {
  let mut key = Vec::with_capacity(19);
  key.push(b's');
  key.push(8);
  key.extend_from_slice(&tenant_id.to_be_bytes());
  key.extend_from_slice(&sys_table_id::RESOURCE.get().to_be_bytes());
  key.push(b'r');
  key
}

#[cfg(feature = "role-kv")]
fn next_scan_cursor(last_key: &[u8]) -> Option<Vec<u8>> {
  if last_key.len() >= 19 && last_key[0] == b's' && last_key[1] == 8 {
    let tid_raw = u64::from_be_bytes(last_key[2..10].try_into().ok()?);
    let table_id = u64::from_be_bytes(last_key[10..18].try_into().ok()?);
    let res_table = sys_table_id::RESOURCE.get();
    if table_id < res_table || (table_id == res_table && last_key[18] < b'r') {
      return Some(colocated_resource_row_prefix(tid_raw));
    }
    return tid_raw.checked_add(1).map(colocated_tenant_prefix);
  }
  let mut next = last_key.to_vec();
  next.push(0);
  Some(next)
}

/// Inputs driving bounded per-shard interrupted-resource recovery on the lease-holding core (`IF110`).
#[cfg(feature = "role-kv")]
pub struct ShardRecoveryArgs {
  /// Shard identifier owned by this core.
  pub shard_id: u64,
  /// Worker core index holding `shard_id`.
  pub core_idx: usize,
  /// Local shard manager holding the live `LsmEngine` for `shard_id`.
  pub mgr: NodeShardMgr,
  /// Deferred per-core routing KV store populated once cluster routing is ready.
  pub kv_cell: Rc<OnceCell<RemoteKvStore>>,
  /// Notifier signaled when `kv_cell` is populated.
  pub kv_ready: Rc<Notify>,
  /// Daemon shutdown handle.
  pub stop: Shutdown,
  /// Per-shard abort token tripped on drain, lease loss, or shutdown.
  pub abort: AbortToken,
}

/// Waits for `kv_cell` and runs bounded shard-local interrupted resource recovery (`IF110`).
#[cfg(feature = "role-kv")]
pub async fn recover_shard_resources(args: ShardRecoveryArgs) {
  let hub = node_engine_hub();
  recover_shard_resources_with_hub(args, &hub).await;
}

/// Runs bounded shard-local interrupted resource recovery against an explicit [`EngineHub`] (`IF110`).
#[cfg(feature = "role-kv")]
pub async fn recover_shard_resources_with_hub<H: EngineChain>(
  args: ShardRecoveryArgs,
  hub: &EngineHub<H>,
) {
  let ShardRecoveryArgs {
    shard_id,
    core_idx,
    mgr,
    kv_cell,
    kv_ready,
    stop,
    abort,
  } = args;
  while kv_cell.get().is_none() {
    if stop.hit() || abort.is_aborted() {
      return;
    }
    match select(stop.wait(), select(abort.aborted(), kv_ready.notified())).await {
      Either::Right(Either::Right(())) => {
        if kv_cell.get().is_some() {
          kv_ready.notify_one();
        }
      }
      _ => return,
    }
  }
  let Some(store) = kv_cell.get().cloned() else {
    return;
  };
  let plane = match TenantPlane::new(NodeKvBackend::remote(store)) {
    Ok(p) => p,
    Err(err) => {
      log::warn!("shard {shard_id} core {core_idx} failed to init TenantPlane for recovery: {err}");
      return;
    }
  };
  let resource_table = sys_table_id::RESOURCE.get();
  let shard = ShardId::new(shard_id);
  let mut cur_key = vec![b's'];
  let mut last_tid_seen = None::<TenantId>;

  loop {
    if stop.hit() || abort.is_aborted() {
      return;
    }
    let Ok(engine) = mgr.engine_live(shard) else {
      return;
    };
    let (pairs, has_more) = match scan_shard_mvcc_page(
      &engine,
      &cur_key,
      b"t",
      HlcTs::new(u64::MAX, u32::MAX),
      false,
      SHARD_TENANT_SCAN_BATCH,
    )
    .await
    {
      Ok(res) => res,
      Err(err) => {
        log::warn!("shard {shard_id} core {core_idx} resource scan failed: {err}");
        return;
      }
    };
    if pairs.is_empty() {
      return;
    }

    let mut tid_li = Vec::new();
    for (key, _) in &pairs {
      if key.len() >= 19 && key[0] == b's' && key[1] == 8 && key[18] == b'r' {
        let Ok(tid_bytes) = <[u8; 8]>::try_from(&key[2..10]) else {
          continue;
        };
        let Ok(tbl_bytes) = <[u8; 8]>::try_from(&key[10..18]) else {
          continue;
        };
        if u64::from_be_bytes(tbl_bytes) != resource_table {
          continue;
        }
        if let Some(tid) = TenantId::new(u64::from_be_bytes(tid_bytes))
          && last_tid_seen != Some(tid)
        {
          last_tid_seen = Some(tid);
          tid_li.push(tid);
        }
      }
    }

    for tid in tid_li {
      if stop.hit() || abort.is_aborted() || mgr.engine_live(shard).is_err() {
        return;
      }
      match plane.recover_resources_with_abort(hub, tid, &abort).await {
        Ok(recovered) if recovered > 0 => {
          log::info!(
            "shard {shard_id} core {core_idx} recovered {recovered} interrupted resource(s) for tenant {tid}"
          );
        }
        Ok(_) => {}
        Err(TenantErr::Spi(SpiTenantErr::Cancelled)) => return,
        Err(TenantErr::Spi(SpiTenantErr::EngineNotRegistered)) => {
          log::warn!(
            "shard {shard_id} core {core_idx} deferred resource recovery for tenant {tid}: engine adapter not registered in node hub"
          );
        }
        Err(err) => {
          log::warn!(
            "shard {shard_id} core {core_idx} resource recovery for tenant {tid} failed: {err}"
          );
        }
      }
    }

    if !has_more {
      return;
    }
    let Some(next) = pairs.last().and_then(|(k, _)| next_scan_cursor(k)) else {
      return;
    };
    if next.as_slice() >= b"t".as_slice() {
      return;
    }
    cur_key = next;
  }
}
