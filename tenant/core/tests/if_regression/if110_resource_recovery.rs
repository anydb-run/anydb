//! Regression tests for IF110 bounded paginated resource recovery and cancellation.

use core::{
  cell::{Cell, RefCell},
  future::{Future, pending},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, Error as SpiError, ProvisionReq,
  ProvisionRes, Result as SpiResult, RetireReq, sys_table_id,
};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{
  Error, RESOURCE_ACTIVE, RESOURCE_PROVISIONING, RESOURCE_RECOVERY_PAGE_LIMIT, ResourceArgs,
  TenantPlane,
};
use hio_sync::AbortSource;

use crate::helpers::{HookEngineAdapter, HookKvStore, block_on, session};

#[derive(Clone)]
struct PagingProbeAdapter {
  inner: HookEngineAdapter,
  kv: HookKvStore,
  first_retire_scanned_rows: Rc<Cell<Option<usize>>>,
  retired_order: Rc<RefCell<Vec<u64>>>,
}

impl EngineAdapterSpi for PagingProbeAdapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "probe_s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    <HookEngineAdapter as EngineAdapterSpi>::validate_resource_name(name)
  }

  fn parse_config(raw: &[u8]) -> SpiResult<Vec<u8>> {
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> SpiResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    self.inner.provision(req).await
  }

  async fn retire(&self, req: &RetireReq) -> SpiResult<()> {
    if self.first_retire_scanned_rows.get().is_none() {
      self
        .first_retire_scanned_rows
        .set(Some(self.kv.state.resource_rows_scanned.get()));
    }
    self.retired_order.borrow_mut().push(req.resource_id.get());
    self.inner.retire(req).await
  }
}

#[test]
fn if110_recover_resources_paginates_exclusively_with_bounded_queue() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if110-paged", None)
      .await
      .expect("t");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    plane.prepare_tenant(tid).await.expect("prep");

    let inner_adapter = HookEngineAdapter::default();
    let probe = PagingProbeAdapter {
      inner: inner_adapter.clone(),
      kv: kv.clone(),
      first_retire_scanned_rows: Rc::new(Cell::new(None)),
      retired_order: Rc::new(RefCell::new(Vec::new())),
    };
    let hub = EngineHub::new(probe.clone());
    let sess = session(tid, 1, EngineId::S3);

    // Seed > 3 pages (4 * page_limit) of mixed published (ACTIVE) and incomplete (PROVISIONING) resources.
    let total_rows = RESOURCE_RECOVERY_PAGE_LIMIT * 3 + 20;
    let mut expected_active_cnt = 0usize;
    let mut expected_pending_cnt = 0usize;
    for i in 0..total_rows {
      let name = format!("res-{i:04}");
      if i % 7 == 0 {
        kv.state
          .fail_commit_once_on_table
          .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
        // Also pause cleanup retire by failing first retire -> leaves RESOURCE_RETIRING in KV and instance in adapter.
        inner_adapter.fail_next_retire(1);
        let err = plane
          .provision_resource(
            &hub,
            &ResourceArgs {
              caller: &sess,
              namespace: "ns",
              engine_id: EngineId::S3,
              name: &name,
              config: b"cfg",
              password: None,
            },
          )
          .await
          .expect_err("leave pending resource");
        assert!(matches!(err, Error::Spi(SpiError::Backend(_))));
        expected_pending_cnt += 1;
      } else {
        let _ = plane
          .provision_resource(
            &hub,
            &ResourceArgs {
              caller: &sess,
              namespace: "ns",
              engine_id: EngineId::S3,
              name: &name,
              config: b"cfg",
              password: None,
            },
          )
          .await
          .expect("active res");
        expected_active_cnt += 1;
      }
    }
    assert!(expected_pending_cnt > 10);

    // Reset counters and run cold recovery.
    kv.state.reset_counters();
    probe.first_retire_scanned_rows.set(None);
    probe.retired_order.borrow_mut().clear();

    let cold = TenantPlane::new(kv.clone()).expect("cold");
    let recovered = cold.recover_resources(&hub, tid).await.expect("recover");
    assert_eq!(recovered, expected_pending_cnt);

    // First retire happened before scanning more than 1 page, and no scan exceeded 1 page.
    let before_first = probe
      .first_retire_scanned_rows
      .get()
      .expect("retire was invoked");
    assert!(
      before_first <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "scanned {before_first} rows before first retire, expected <= {RESOURCE_RECOVERY_PAGE_LIMIT}"
    );
    assert!(
      kv.state.max_resource_scan_limit.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "scan limit {} exceeded page limit {RESOURCE_RECOVERY_PAGE_LIMIT}",
      kv.state.max_resource_scan_limit.get()
    );
    assert!(
      kv.state.max_resource_scan_rows.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "peak rows per page {} exceeded page limit {RESOURCE_RECOVERY_PAGE_LIMIT}",
      kv.state.max_resource_scan_rows.get()
    );
    assert!(kv.state.resource_scan_cnt.get() >= 4, "must span > 3 pages");

    // Zero published resources were retired, and second recovery is a no-op.
    assert_eq!(
      inner_adapter.resource_cnt(),
      expected_active_cnt,
      "retire_calls={}, retired_order_len={}",
      inner_adapter.retire_calls(),
      probe.retired_order.borrow().len()
    );
    let active_cnt = cold
      .resources_of(tid)
      .await
      .expect("active")
      .into_iter()
      .filter(|r| r.state == RESOURCE_ACTIVE)
      .count();
    assert_eq!(active_cnt, expected_active_cnt);
    assert_eq!(
      cold.recover_resources(&hub, tid).await.expect("idempotent"),
      0
    );
    let _ = RESOURCE_PROVISIONING;
  });
}

#[derive(Clone)]
struct CancelProbeAdapter {
  inner: HookEngineAdapter,
  suspend_next_retire: Rc<Cell<bool>>,
  retire_suspended: Rc<Cell<bool>>,
}

impl EngineAdapterSpi for CancelProbeAdapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "cancel_probe_s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> SpiResult<()> {
    <HookEngineAdapter as EngineAdapterSpi>::validate_resource_name(name)
  }

  fn parse_config(raw: &[u8]) -> SpiResult<Vec<u8>> {
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> SpiResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> SpiResult<ProvisionRes> {
    self.inner.provision(req).await
  }

  async fn retire(&self, req: &RetireReq) -> SpiResult<()> {
    if self.suspend_next_retire.replace(false) {
      self.retire_suspended.set(true);
      pending::<()>().await;
    }
    self.inner.retire(req).await
  }
}

#[test]
fn if110_recover_resources_stops_on_abort_or_handoff_and_resumes_idempotently() {
  block_on(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if110-cancel", None)
      .await
      .expect("t");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    plane.prepare_tenant(tid).await.expect("prep");

    let inner = HookEngineAdapter::default();
    let adapter = CancelProbeAdapter {
      inner: inner.clone(),
      suspend_next_retire: Rc::new(Cell::new(false)),
      retire_suspended: Rc::new(Cell::new(false)),
    };
    let hub = EngineHub::new(adapter.clone());
    let sess = session(tid, 1, EngineId::S3);

    let total_rows = RESOURCE_RECOVERY_PAGE_LIMIT * 2 + 12;
    let mut active_cnt = 0usize;
    let mut pending_cnt = 0usize;
    for i in 0..total_rows {
      let name = format!("cres-{i:04}");
      if i % 8 == 0 {
        kv.state
          .fail_commit_once_on_table
          .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
        inner.fail_next_retire(1);
        let err = plane
          .provision_resource(
            &hub,
            &ResourceArgs {
              caller: &sess,
              namespace: "ns",
              engine_id: EngineId::S3,
              name: &name,
              config: b"cfg",
              password: None,
            },
          )
          .await
          .expect_err("leave pending resource");
        assert!(matches!(err, Error::Spi(SpiError::Backend(_))));
        pending_cnt += 1;
      } else {
        let _ = plane
          .provision_resource(
            &hub,
            &ResourceArgs {
              caller: &sess,
              namespace: "ns",
              engine_id: EngineId::S3,
              name: &name,
              config: b"cfg",
              password: None,
            },
          )
          .await
          .expect("active res");
        active_cnt += 1;
      }
    }
    assert!(pending_cnt >= 10);

    // 1. Pre-aborted token cancels immediately with zero scans and zero retire calls.
    kv.state.reset_counters();
    let pre_retires = inner.retire_calls();
    let pre_abort = AbortSource::new();
    pre_abort.abort();
    let pre_tok = pre_abort.token();
    let err_pre = plane
      .recover_resources_with_abort(&hub, tid, &pre_tok)
      .await
      .expect_err("pre-aborted token must cancel");
    assert!(matches!(err_pre, Error::Spi(SpiError::Cancelled)));
    assert_eq!(kv.state.resource_scan_cnt.get(), 0);
    assert_eq!(inner.retire_calls(), pre_retires);

    // 2. Handoff predicate stops mid-page after retiring exactly 1 incomplete resource.
    let base_retires = inner.retire_calls();
    let mut stop_after_one = false;
    let err_handoff = plane
      .recover_resources_until(&hub, tid, || {
        if stop_after_one {
          return true;
        }
        if inner.retire_calls() > base_retires {
          stop_after_one = true;
          return true;
        }
        false
      })
      .await
      .expect_err("handoff predicate must stop recovery");
    assert!(matches!(err_handoff, Error::Spi(SpiError::Cancelled)));
    assert_eq!(inner.retire_calls() - base_retires, 1);
    assert!(kv.state.resource_scan_cnt.get() <= 1);

    // 3. In-flight abort wakes pending cleanup immediately without claiming further items.
    adapter.suspend_next_retire.set(true);
    let live_abort = AbortSource::new();
    let live_tok = live_abort.token();
    let mut fut = pin!(plane.recover_resources_with_abort(&hub, tid, &live_tok));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(adapter.retire_suspended.get());

    live_abort.abort();
    let err_live = fut.await.expect_err("in-flight abort must cancel");
    assert!(matches!(err_live, Error::Spi(SpiError::Cancelled)));

    // 4. Subsequent shard owner resumes cleanly, cleans remaining (pending_cnt - 1) items,
    // preserves all active resources, and is idempotent on replay.
    let new_owner = TenantPlane::new(kv.clone()).expect("new owner");
    let remaining = new_owner
      .recover_resources(&hub, tid)
      .await
      .expect("resume");
    assert_eq!(remaining, pending_cnt - 1);
    assert_eq!(inner.resource_cnt(), active_cnt);
    assert_eq!(
      new_owner
        .recover_resources(&hub, tid)
        .await
        .expect("replay"),
      0
    );
  });
}
