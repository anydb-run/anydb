//! Compile-time multi-engine [`EngineHub`] assembly and shard-takeover resource recovery (`IF110`).

#[cfg(feature = "role-sql")]
use core::result::Result as CoreResult;
#[cfg(feature = "role-kv")]
use core::{cell::OnceCell, time::Duration};
#[cfg(feature = "role-kv")]
use std::rc::Rc;

#[cfg(feature = "role-kv")]
use anydb_kv_txn::scan_shard_mvcc_page;
#[cfg(feature = "role-kv")]
use anydb_net::Shutdown;
#[cfg(feature = "role-sql")]
use anydb_rel_sys::TenantChildRow;
#[cfg(feature = "role-sql")]
use anydb_spi_kv::KvStore;
#[cfg(any(feature = "role-kv", feature = "role-sql"))]
use anydb_spi_rel::RelErr;
#[cfg(feature = "role-kv")]
use anydb_spi_rel::{
  RelResult, colocated_row_prefix, decode_kv_key, match_row_key, next_shard_prefix,
  rel_colocated_domain_range, shard_prefix_of,
};
#[cfg(feature = "role-sql")]
use anydb_spi_rel::{RelRow, RelScan, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at};
#[cfg(any(feature = "role-kv", feature = "role-sql"))]
use anydb_spi_tenant::EngineChain;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "dns",
  feature = "mail_send",
  feature = "role-s3"
))]
use anydb_spi_tenant::EngineLink;
#[cfg(any(feature = "role-kv", feature = "role-sql"))]
use anydb_spi_tenant::TenantErr as SpiTenantErr;
#[cfg(feature = "role-kv")]
use anydb_spi_tenant::sys_table_id;
use anydb_spi_tenant::{EngineEnd, EngineHub};
#[cfg(feature = "role-kv")]
use anydb_spi_type::ShardId;
#[cfg(any(feature = "role-kv", feature = "role-sql"))]
use anydb_spi_type::TenantId;
#[cfg(feature = "role-sql")]
use anydb_spi_type::{DatabaseId, RowScratch, SchemaId};
#[cfg(feature = "role-sql")]
use anydb_tenant::RESOURCE_RECOVERY_PAGE_LIMIT;
#[cfg(any(feature = "role-kv", feature = "role-sql"))]
use anydb_tenant::{Error as TenantErr, TenantPlane};
#[cfg(feature = "role-kv")]
use hio_ctrl::ExpBackoff;
#[cfg(feature = "role-kv")]
use hio_exec::cold_stack;
#[cfg(feature = "role-kv")]
use hio_exec::{Either, select, sleep};
#[cfg(feature = "role-kv")]
use hio_sync::{AbortToken, Notify};
#[cfg(feature = "role-kv")]
use hlc_clock::HlcTs;

#[cfg(feature = "role-kv")]
use super::kv_adapter::NodeKvBackend;
#[cfg(feature = "role-kv")]
use super::{kv_adapter::RemoteKvStore, node_kv_dispatch::NodeShardMgr};

#[cfg(any(feature = "role-kv", feature = "role-s3"))]
type Hub0 = EngineLink<anydb_spi_obj::S3BucketAdapter, EngineEnd>;
#[cfg(not(any(feature = "role-kv", feature = "role-s3")))]
type Hub0 = EngineEnd;

#[cfg(feature = "dns")]
type Hub1 = EngineLink<anydb_dns_core::DnsEngineAdapter, Hub0>;
#[cfg(not(feature = "dns"))]
type Hub1 = Hub0;

#[cfg(feature = "mail_send")]
type Hub2 = EngineLink<anydb_mail_core::MailEngineAdapter, Hub1>;
#[cfg(not(feature = "mail_send"))]
type Hub2 = Hub1;

/// Static compile-time engine chain shared by protocol services (`S3`, `DNS`, `MAIL`).
pub type ServiceEngineChain = anydb_spi_tenant::EngineLink<anydb_spi_tenant::ValkeyAdapter, Hub2>;

/// Static [`EngineHub`] registering compiled service-plane engine adapters.
pub type ServiceEngineHub = EngineHub<ServiceEngineChain>;

/// Builds the compile-time service hub with compiled service adapters.
#[must_use]
pub fn service_engine_hub() -> ServiceEngineHub {
  let hub = EngineHub::empty();
  // Storage-only KV owners must finish S3 bucket retirements without an HTTP gateway.
  #[cfg(any(feature = "role-kv", feature = "role-s3"))]
  let hub = hub.with(anydb_spi_obj::S3BucketAdapter);
  #[cfg(feature = "dns")]
  let hub = hub.with(anydb_dns_core::DnsEngineAdapter);
  #[cfg(feature = "mail_send")]
  let hub = hub.with(anydb_mail_core::MailEngineAdapter);
  hub.with(anydb_spi_tenant::ValkeyAdapter)
}

#[cfg(feature = "role-sql")]
type Hub3 = EngineLink<anydb_pg_engine::PgEngineAdapter, ServiceEngineChain>;
#[cfg(not(feature = "role-sql"))]
type Hub3 = ServiceEngineChain;

/// Static compile-time engine chain for the local protocols and shard recovery.
pub type NodeEngineChain = Hub3;

/// Concrete per-node static [`EngineHub`] carrying zero dynamic dispatch.
pub type NodeEngineHub = EngineHub<NodeEngineChain>;

/// Builds the node-wide static [`EngineHub`] from compile-time enabled engine adapters.
#[must_use]
pub fn node_engine_hub() -> NodeEngineHub {
  let hub = service_engine_hub();
  #[cfg(feature = "role-sql")]
  let hub = hub.with(anydb_pg_engine::PgEngineAdapter);
  hub
}

#[cfg(feature = "role-kv")]
const SHARD_TENANT_SCAN_BATCH: usize = 64;

#[cfg(feature = "role-kv")]
fn next_scan_cursor(last_key: &[u8]) -> RelResult<Vec<u8>> {
  let shard_prefix = shard_prefix_of(last_key)
    .ok_or_else(|| RelErr::Internal(Box::from("colocated key missing valid shard prefix")))?;
  let shard = shard_prefix
    .get(2..)
    .ok_or_else(|| RelErr::Internal(Box::from("colocated shard prefix truncated")))?;
  let Some(decoded) = decode_kv_key(last_key)? else {
    let mut next = last_key.to_vec();
    next.push(0);
    return Ok(next);
  };
  let resource_table = sys_table_id::RESOURCE;
  let table = decoded.table();
  if table < resource_table || (table == resource_table && !decoded.is_row()) {
    colocated_row_prefix(shard, resource_table)
  } else {
    // Skip the remaining resource rows and trailing tables of this shard instead of advancing one byte at a time.
    next_shard_prefix(shard)
  }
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

#[cfg(feature = "role-kv")]
const SHARD_DEFER_RETRY_MIN: Duration = Duration::from_millis(200);
#[cfg(feature = "role-kv")]
const SHARD_DEFER_RETRY_MAX: Duration = Duration::from_secs(5);

/// Outcome of one shard-local interrupted resource recovery pass (`IF110`).
#[cfg(feature = "role-kv")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShardRecoveryStatus {
  /// All incomplete resources visible to this hub converged without deferral.
  Complete,
  /// At least one incomplete resource stayed unsettled: its engine adapter is unregistered on
  /// this hub, or a transient scan or retire failure needs another bounded retry.
  Deferred,
  /// Recovery stopped early because the shard was drained, fenced, aborted, or shutting down.
  Interrupted,
}

/// Waits for `kv_cell` and retries shard-local recovery until settled or interrupted (`IF110`).
#[cfg(feature = "role-kv")]
pub async fn recover_shard_resources(args: ShardRecoveryArgs) -> ShardRecoveryStatus {
  let hub = node_engine_hub();
  let mut backoff = ExpBackoff::from_duration(SHARD_DEFER_RETRY_MIN, SHARD_DEFER_RETRY_MAX).state();
  let mut logged_defer = false;
  loop {
    let status = recover_shard_pass(&args, &hub).await;
    if status != ShardRecoveryStatus::Deferred {
      return status;
    }
    if !logged_defer {
      logged_defer = true;
      log::info!(
        "shard {} core {} deferred unsettled recovery to the capable control plane; retrying boundedly until settled",
        args.shard_id,
        args.core_idx
      );
    }
    let delay = backoff.next_equal_jitter();
    match select(args.stop.wait(), select(args.abort.aborted(), sleep(delay))).await {
      Either::Right(Either::Right(())) => continue,
      _ => return ShardRecoveryStatus::Interrupted,
    }
  }
}

/// Runs one bounded shard-local interrupted resource recovery pass against `hub` (`IF110`).
#[cfg(feature = "role-kv")]
pub async fn recover_shard_resources_with_hub<H: EngineChain>(
  args: ShardRecoveryArgs,
  hub: &EngineHub<H>,
) -> ShardRecoveryStatus {
  recover_shard_pass(&args, hub).await
}

#[cfg(feature = "role-kv")]
async fn recover_shard_pass<H: EngineChain>(
  args: &ShardRecoveryArgs,
  hub: &EngineHub<H>,
) -> ShardRecoveryStatus {
  let ShardRecoveryArgs {
    shard_id,
    core_idx,
    mgr,
    kv_cell,
    kv_ready,
    stop,
    abort,
  } = args;
  let shard_id = *shard_id;
  let core_idx = *core_idx;
  while kv_cell.get().is_none() {
    if stop.hit() || abort.is_aborted() {
      return ShardRecoveryStatus::Interrupted;
    }
    match select(stop.wait(), select(abort.aborted(), kv_ready.notified())).await {
      Either::Right(Either::Right(())) => {
        if kv_cell.get().is_some() {
          kv_ready.notify_one();
        }
      }
      _ => return ShardRecoveryStatus::Interrupted,
    }
  }
  let Some(store) = kv_cell.get().cloned() else {
    return ShardRecoveryStatus::Interrupted;
  };
  let plane = match TenantPlane::new(NodeKvBackend::remote(store)) {
    Ok(p) => p,
    Err(err) => {
      log::warn!("shard {shard_id} core {core_idx} failed to init TenantPlane for recovery: {err}");
      return ShardRecoveryStatus::Deferred;
    }
  };
  let resource_table = sys_table_id::RESOURCE;
  let shard = ShardId::new(shard_id);
  let (mut cur_key, end) = rel_colocated_domain_range();
  let mut last_tid_seen = None::<TenantId>;
  let mut unsettled = false;

  loop {
    if stop.hit() || abort.is_aborted() {
      return ShardRecoveryStatus::Interrupted;
    }
    let Ok(engine) = mgr.engine_live(shard) else {
      return ShardRecoveryStatus::Interrupted;
    };
    let (pairs, has_more) = match scan_shard_mvcc_page(
      &engine,
      &cur_key,
      end.as_slice(),
      HlcTs::new(u64::MAX, u32::MAX),
      false,
      SHARD_TENANT_SCAN_BATCH,
    )
    .await
    {
      Ok(res) => res,
      Err(err) => {
        log::warn!("shard {shard_id} core {core_idx} resource scan failed: {err}");
        return ShardRecoveryStatus::Deferred;
      }
    };
    if pairs.is_empty() {
      return if unsettled {
        ShardRecoveryStatus::Deferred
      } else {
        ShardRecoveryStatus::Complete
      };
    }

    let mut tid_li = Vec::new();
    for (key, _) in &pairs {
      let Some((shard, _handle)) = match_row_key(key.as_slice(), resource_table) else {
        continue;
      };
      let Ok(tid_bytes) = <[u8; 8]>::try_from(shard) else {
        continue;
      };
      if let Some(tid) = TenantId::new(u64::from_be_bytes(tid_bytes))
        && last_tid_seen != Some(tid)
      {
        last_tid_seen = Some(tid);
        tid_li.push(tid);
      }
    }

    for tid in tid_li {
      if stop.hit() || abort.is_aborted() || mgr.engine_live(shard).is_err() {
        return ShardRecoveryStatus::Interrupted;
      }
      // Bound the recovery frame without moving the abort token to a separate task.
      match cold_stack(plane.recover_resources_with_abort(hub, tid, abort)).await {
        Ok((recovered, deferred)) => {
          unsettled |= deferred;
          if recovered > 0 {
            log::info!(
              "shard {shard_id} core {core_idx} recovered {recovered} interrupted resource(s) for tenant {tid}"
            );
          }
        }
        Err(TenantErr::Spi(SpiTenantErr::Cancelled)) => return ShardRecoveryStatus::Interrupted,
        Err(err) => {
          // Retry transient failures instead of warning once and abandoning the shard.
          unsettled = true;
          log::warn!(
            "shard {shard_id} core {core_idx} resource recovery for tenant {tid} failed: {err}"
          );
        }
      }
    }

    if !has_more {
      return if unsettled {
        ShardRecoveryStatus::Deferred
      } else {
        ShardRecoveryStatus::Complete
      };
    }
    let Some((last_key, _)) = pairs.last() else {
      return if unsettled {
        ShardRecoveryStatus::Deferred
      } else {
        ShardRecoveryStatus::Complete
      };
    };
    let next = match next_scan_cursor(last_key) {
      Ok(next) => next,
      Err(err) => {
        log::warn!("shard {shard_id} core {core_idx} resource scan cursor failed: {err}");
        return ShardRecoveryStatus::Deferred;
      }
    };
    if next.as_slice() >= end.as_slice() {
      return if unsettled {
        ShardRecoveryStatus::Deferred
      } else {
        ShardRecoveryStatus::Complete
      };
    }
    cur_key = next;
  }
}

/// Bounded cursor walking the existing `tenant_child` hierarchy for control-plane recovery (`IF110`).
#[cfg(feature = "role-sql")]
#[derive(Debug, Default)]
pub struct ControlPlaneResourceCursor {
  root_checked: bool,
  frames: Vec<(TenantId, Vec<u8>)>,
  pending_recover: Vec<TenantId>,
}

#[cfg(feature = "role-sql")]
async fn recover_tenant_resources_bounded<B, H, F>(
  plane: &TenantPlane<B>,
  hub: &EngineHub<H>,
  tid: TenantId,
  should_stop: &mut F,
) -> Option<(usize, bool)>
where
  B: KvStore + Clone + 'static,
  H: EngineChain,
  F: FnMut() -> bool,
{
  if should_stop() {
    return None;
  }
  match plane
    .recover_resources_report_until(hub, tid, should_stop)
    .await
  {
    Ok((recovered, deferred)) => Some((recovered, deferred)),
    Err(TenantErr::Spi(SpiTenantErr::Cancelled)) => None,
    Err(err) => {
      log::warn!("control-plane resource recovery for tenant {tid} failed: {err}");
      Some((0, true))
    }
  }
}

/// Terminal status of one bounded control-plane resource recovery pass.
#[cfg(feature = "role-sql")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlPlaneRecoveryStatus {
  /// The entire tenant tree sweep completed.
  Completed,
  /// The pass exhausted `tenant_budget` normally and should resume promptly.
  BudgetExhausted,
  /// The pass paused because `should_stop` fired.
  Stopped,
  /// The pass paused after a tenant-table scan error and should back off.
  ScanError,
}

/// Summary returned by [`recover_control_plane_resources_pass`].
#[cfg(feature = "role-sql")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlPlaneRecoveryPass {
  /// Number of interrupted resource rows retired during this pass.
  pub recovered: usize,
  /// Whether any visited tenant left deferred rows for a later sweep.
  pub has_deferred: bool,
  /// Reason this bounded pass returned.
  pub status: ControlPlaneRecoveryStatus,
}

#[cfg(feature = "role-sql")]
impl ControlPlaneRecoveryPass {
  /// Returns whether the whole tenant tree sweep finished.
  #[inline]
  pub const fn completed(self) -> bool {
    matches!(self.status, ControlPlaneRecoveryStatus::Completed)
  }

  /// Returns whether the pass stopped solely because its tenant budget filled.
  #[inline]
  pub const fn budget_exhausted(self) -> bool {
    matches!(self.status, ControlPlaneRecoveryStatus::BudgetExhausted)
  }
}

/// Scans at most `tenant_budget` tenants in `RESOURCE_RECOVERY_PAGE_LIMIT` pages to recover
/// incomplete cross-engine resources deferred by storage-only owners (`IF110`).
///
/// A tenant with unsettled rows (unregistered engine adapter or transient failure) still
/// contributes its retired count to `recovered` while `has_deferred` marks that another
/// sweep must resume it.
#[cfg(feature = "role-sql")]
pub async fn recover_control_plane_resources_pass<B, H, F>(
  plane: &TenantPlane<B>,
  hub: &EngineHub<H>,
  cursor: &mut ControlPlaneResourceCursor,
  tenant_budget: usize,
  mut should_stop: F,
) -> ControlPlaneRecoveryPass
where
  B: KvStore + Clone + 'static,
  H: EngineChain,
  F: FnMut() -> bool,
{
  let mut recovered = 0_usize;
  let mut has_deferred = false;
  let finish = |recovered, has_deferred, status| ControlPlaneRecoveryPass {
    recovered,
    has_deferred,
    status,
  };
  if !cursor.root_checked {
    let Some((cnt, def)) =
      recover_tenant_resources_bounded(plane, hub, TenantId::ROOT, &mut should_stop).await
    else {
      return finish(recovered, has_deferred, ControlPlaneRecoveryStatus::Stopped);
    };
    recovered = recovered.saturating_add(cnt);
    has_deferred |= def;
    cursor.root_checked = true;
    cursor.frames.push((TenantId::ROOT, Vec::new()));
  }

  let mut remaining = tenant_budget.max(1);
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  loop {
    while let Some(tid) = cursor.pending_recover.pop() {
      if should_stop() {
        cursor.pending_recover.push(tid);
        return finish(recovered, has_deferred, ControlPlaneRecoveryStatus::Stopped);
      }
      let Some((cnt, def)) =
        recover_tenant_resources_bounded(plane, hub, tid, &mut should_stop).await
      else {
        cursor.pending_recover.push(tid);
        return finish(recovered, has_deferred, ControlPlaneRecoveryStatus::Stopped);
      };
      recovered = recovered.saturating_add(cnt);
      has_deferred |= def;
      cursor.frames.push((tid, Vec::new()));
      remaining = remaining.saturating_sub(1);
      if remaining == 0 {
        return finish(
          recovered,
          has_deferred,
          ControlPlaneRecoveryStatus::BudgetExhausted,
        );
      }
    }

    let Some((parent, start)) = cursor.frames.pop() else {
      *cursor = ControlPlaneResourceCursor::default();
      return finish(
        recovered,
        has_deferred,
        ControlPlaneRecoveryStatus::Completed,
      );
    };
    if should_stop() {
      cursor.frames.push((parent, start));
      return finish(recovered, has_deferred, ControlPlaneRecoveryStatus::Stopped);
    }

    let txn = match plane
      .rel()
      .begin(
        parent,
        DatabaseId::new(0),
        SchemaId::new(0),
        TenantChildRow::TABLE,
      )
      .await
    {
      Ok(txn) => txn,
      Err(err) => {
        log::warn!("control-plane tenant scan begin failed for parent {parent}: {err}");
        cursor.frames.push((parent, start));
        return finish(
          recovered,
          has_deferred,
          ControlPlaneRecoveryStatus::ScanError,
        );
      }
    };
    let shard = ShardKey::from_u64(parent.get());
    let range = RowRange::forward(
      shard,
      start.as_slice(),
      Vec::new(),
      RESOURCE_RECOVERY_PAGE_LIMIT,
    );
    let mut page_li = Vec::new();
    let mut last_handle: Option<Vec<u8>> = None;
    let mut page_cnt = 0_usize;
    let scan_res: CoreResult<(), RelErr> = async {
      let mut scan = txn.scan(TenantChildRow::TABLE, &range).await?;
      while page_cnt < RESOURCE_RECOVERY_PAGE_LIMIT
        && scan
          .next_batch(&mut batch, RESOURCE_RECOVERY_PAGE_LIMIT - page_cnt)
          .await?
          > 0
      {
        for raw in batch.iter() {
          page_cnt = page_cnt.saturating_add(1);
          last_handle = Some(raw.handle.to_vec());
          scratch.clear();
          let row = decode_static_row_at::<TenantChildRow>(
            TenantChildRow::TABLE,
            raw.shard,
            raw.handle,
            raw.val,
            &mut scratch,
          )?;
          if let Some(child_id) = TenantId::new(row.child_id) {
            page_li.push(child_id);
          }
        }
      }
      Ok(())
    }
    .await;
    let _ = txn.rollback().await;
    if let Err(err) = scan_res {
      log::warn!("control-plane tenant scan failed for parent {parent}: {err}");
      cursor.frames.push((parent, start));
      return finish(
        recovered,
        has_deferred,
        ControlPlaneRecoveryStatus::ScanError,
      );
    }
    if page_cnt == RESOURCE_RECOVERY_PAGE_LIMIT
      && let Some(mut next_start) = last_handle
    {
      next_start.push(0);
      cursor.frames.push((parent, next_start));
    }
    page_li.reverse();
    cursor.pending_recover = page_li;
  }
}
