//! Infra core node-lease publish tracking and report draining.

use core::future::pending;

use anydb_cdc::WatchRouter;

use super::*;
use crate::instance::topology::PlatWake;

/// Last published node-lease stamp tracked by the Infra core.
pub(super) struct LeasePublishStamp {
  pub(super) ms: u64,
  pub(super) ver: u64,
  pub(super) oldest: u64,
}

type PublishWaiter = (TimeoutBudget, OneshotTx<Result<SnapshotPublishAck>>);

/// Borrowed Infra-core handles drained while the Infra core waits for boot readiness.
pub(super) struct BootReportDrain<'a, B, P>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
{
  /// Boot readiness signal gating the Infra core.
  pub(super) boot: &'a BootReadySignal,
  /// Shutdown receiver of the Infra core.
  pub(super) stop: &'a StopRx,
  /// Completion notices sent by exiting SQL workers.
  pub(super) done_mux: &'a mut DoneMux,
  /// Worker-to-Infra report ring.
  pub(super) report_rx: &'a mut CoreReportRx,
  /// Engine context owned by the Infra core.
  pub(super) engine: &'a EngineCtx<B, P>,
  /// Node coordinator applying worker reports.
  pub(super) coordinator: &'a RefCell<NodeCoordinator>,
  /// Watch router updated by org cache interest reports.
  pub(super) watch: &'a mut WatchRouter<PlatWake>,
  /// Last published node-lease stamp tracked by the Infra core.
  pub(super) lease_stamp: &'a mut LeasePublishStamp,
  /// Count of SQL workers that already reported completion.
  pub(super) done_cnt: &'a mut usize,
  /// Total number of SQL worker cores.
  pub(super) worker_cnt: usize,
}

/// Waits for boot readiness while keeping worker reports acknowledged.
///
/// SQL workers register org cache interest before the Infra core leaves the
/// boot gate, because the catalog seed runs before the worker boot relay. The
/// report ring therefore stays drained while gated; otherwise the ordered
/// `OrgCacheInterestSync` acknowledgement is never sent, startup stalls on the
/// pending oneshot, and the waiter observes a closed channel once the node
/// stops and the receiver drops.
pub(super) async fn wait_boot_gate<B, P>(drain: BootReportDrain<'_, B, P>) -> bool
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
{
  let mut report_open = true;
  loop {
    if drain.stop.is_closed() || drain.boot.cancel_rx.is_closed() {
      return true;
    }
    if drain.boot.ready_rx.is_closed() {
      return false;
    }
    drain_report_li(
      drain.report_rx,
      drain.engine,
      drain.coordinator,
      &mut *drain.watch,
      &mut *drain.lease_stamp,
      None,
    )
    .await;
    let report_next = async {
      if report_open {
        drain.report_rx.recv().await
      } else {
        pending().await
      }
    };
    let event = select(
      select(
        drain.stop.recv(),
        select(drain.boot.ready_rx.recv(), drain.boot.cancel_rx.recv()),
      ),
      select(drain.done_mux.recv_async(), report_next),
    )
    .await;
    match event {
      Either::Left(Either::Left(_)) => return true,
      Either::Left(Either::Right(Either::Left(_))) => {
        return drain.stop.is_closed() || drain.boot.cancel_rx.is_closed();
      }
      Either::Left(Either::Right(Either::Right(_))) => return true,
      Either::Right(Either::Left(Ok(()))) => {
        *drain.done_cnt = drain.done_cnt.saturating_add(1);
        if *drain.done_cnt >= drain.worker_cnt {
          return true;
        }
      }
      Either::Right(Either::Left(Err(_))) => return true,
      Either::Right(Either::Right(Ok(report))) => {
        drain_report_li(
          drain.report_rx,
          drain.engine,
          drain.coordinator,
          &mut *drain.watch,
          &mut *drain.lease_stamp,
          Some(report),
        )
        .await;
      }
      Either::Right(Either::Right(Err(_))) => report_open = false,
    }
  }
}

/// Drains queued reports and group-commits pending `PublishSnapshot` waiters.
pub(super) async fn drain_report_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  report_rx: &CoreReportRx,
  engine: &EngineCtx<B, P>,
  coordinator: &RefCell<NodeCoordinator>,
  watch: &mut WatchRouter<PlatWake>,
  lease_stamp: &mut LeasePublishStamp,
  initial: Option<CoreReport>,
) {
  let mut publish_li: Vec<PublishWaiter> = Vec::new();
  let mut pending_report = initial;
  while let Some(report) = pending_report.take().or_else(|| report_rx.try_recv().ok()) {
    match report {
      CoreReport::PublishSnapshot {
        core_idx,
        min_ts,
        budget,
        ack_tx,
      } => {
        coordinator.borrow_mut().set_snapshot_min(core_idx, min_ts);
        publish_li.push((budget, ack_tx));
      }
      CoreReport::OrgCacheInterest {
        core_idx,
        org_id,
        active,
      } => {
        coordinator
          .borrow_mut()
          .set_org_interest(core_idx, org_id, active);
        watch.set_org_interest(core_idx, org_id, active);
      }
      CoreReport::OrgCacheInterestSync { ack_tx } => {
        let _ = ack_tx.send(());
      }
      other => coordinator.borrow_mut().apply_report(other),
    }
  }
  coordinator.borrow_mut().flush_summaries();
  if publish_li.is_empty() {
    return;
  }
  let mut budget = publish_li[0].0;
  for &(next, _) in &publish_li[1..] {
    if next.effective_deadline().is_none()
      || matches!((budget.effective_deadline(), next.effective_deadline()), (Some(c), Some(n)) if n > c)
    {
      budget = next;
    }
  }
  match engine.publish_node_lease_returning(budget).await {
    Ok((lease, generation)) => {
      lease_stamp.ms = unix_now_ms();
      lease_stamp.ver = engine.node_applied_control_ts();
      lease_stamp.oldest = engine.oldest_active_start_ts();
      let lease_pair = lease.map(|l| (l, engine.lease.tso_wall_offset_ms.get()));
      let summary = {
        let mut coord = coordinator.borrow_mut();
        coord.record_generation(generation);
        coord.record_lease(lease_pair);
        coord.flush_summaries();
        coord.summary()
      };
      let ack = SnapshotPublishAck {
        summary,
        lease,
        generation,
      };
      for (_, ack_tx) in publish_li {
        let _ = ack_tx.send(Ok(ack));
      }
    }
    Err(err) => {
      let msg = err.to_string();
      for (_, ack_tx) in publish_li {
        let _ = ack_tx.send(Err(Error::runtime(msg.clone())));
      }
    }
  }
}
