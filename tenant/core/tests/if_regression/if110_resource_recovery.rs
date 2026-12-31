//! Regression tests for IF110 bounded paginated resource recovery and cancellation.

use core::{
  cell::{Cell, RefCell},
  future::{Future, pending},
  task::{Context, Poll, Waker},
};
use std::rc::Rc;

use anydb_mock_tenant::MockEngineAdapter;
use anydb_spi_tenant::{
  CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineHub, ProvisionReq,
  ProvisionRes, RetireReq, TenantErr, TenantResult, sys_table_id,
};
use anydb_spi_type::{EngineId, EngineMask, TenantId};
use anydb_tenant::{
  Error, RESOURCE_ACTIVE, RESOURCE_PROVISIONING, RESOURCE_RECOVERY_PAGE_LIMIT, RESOURCE_RETIRED,
  ResourceArgs, TenantPlane,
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

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    <HookEngineAdapter as EngineAdapterSpi>::validate_resource_name(name)
  }

  fn parse_config(raw: &[u8]) -> TenantResult<Vec<u8>> {
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    self.inner.provision(req).await
  }

  async fn retire(&self, req: &RetireReq) -> TenantResult<()> {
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
  block_on(Box::pin(async {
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
        assert!(matches!(err, Error::Spi(TenantErr::Backend(_))));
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
    let listed = cold.resources_of(tid).await.expect("active");
    assert_eq!(listed.len(), expected_active_cnt);
    assert!(listed.iter().all(|r| r.state == RESOURCE_ACTIVE));
    assert_eq!(
      cold.recover_resources(&hub, tid).await.expect("idempotent"),
      0
    );
    let _ = RESOURCE_PROVISIONING;
  }));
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

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    <HookEngineAdapter as EngineAdapterSpi>::validate_resource_name(name)
  }

  fn parse_config(raw: &[u8]) -> TenantResult<Vec<u8>> {
    Ok(raw.to_vec())
  }

  fn encode_credential(kind: u8, raw: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, raw.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    self.inner.provision(req).await
  }

  async fn retire(&self, req: &RetireReq) -> TenantResult<()> {
    if self.suspend_next_retire.replace(false) {
      self.retire_suspended.set(true);
      pending::<()>().await;
    }
    self.inner.retire(req).await
  }
}

#[test]
fn if110_recover_resources_stops_on_abort_or_handoff_and_resumes_idempotently() {
  block_on(Box::pin(async {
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
        assert!(matches!(err, Error::Spi(TenantErr::Backend(_))));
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
    assert!(matches!(err_pre, Error::Spi(TenantErr::Cancelled)));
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
    assert!(matches!(err_handoff, Error::Spi(TenantErr::Cancelled)));
    assert_eq!(inner.retire_calls() - base_retires, 1);
    assert!(kv.state.resource_scan_cnt.get() <= 1);

    // 3. In-flight abort wakes pending cleanup immediately without claiming further items.
    adapter.suspend_next_retire.set(true);
    let live_abort = AbortSource::new();
    let live_tok = live_abort.token();
    let mut fut = Box::pin(plane.recover_resources_with_abort(&hub, tid, &live_tok));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
    assert!(adapter.retire_suspended.get());

    live_abort.abort();
    let err_live = fut.await.expect_err("in-flight abort must cancel");
    assert!(matches!(err_live, Error::Spi(TenantErr::Cancelled)));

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
  }));
}

#[test]
fn resources_of_and_get_resource_exclude_retired_and_unfinished_across_pages() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let t_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if110-retired-filter", None)
      .await
      .expect("t");
    let tid = TenantId::new(t_meta.tenant_id).expect("tid");
    plane.prepare_tenant(tid).await.expect("prep");

    let adapter = HookEngineAdapter::default();
    let hub = EngineHub::new(adapter.clone());
    let sess = session(tid, 1, EngineId::S3);

    let total = RESOURCE_RECOVERY_PAGE_LIMIT + 12;
    let mut active_ids = Vec::new();
    let mut explicit_retired_id = None;
    let mut recovered_retired_id = None;
    let mut retiring_id = None;
    for idx in 0..total {
      let name = format!("res-filter-{idx:04}");
      if idx == 1 {
        // Interrupted provisioning left in RESOURCE_RETIRING; recover_resources moves it to RESOURCE_RETIRED.
        kv.state
          .fail_commit_once_on_table
          .set(Some(sys_table_id::GLOBAL_ROUTE.get()));
        adapter.fail_next_retire(1);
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
          .expect_err("leave pending");
        assert!(matches!(err, Error::Spi(TenantErr::Backend(_))));
        let pending = plane
          .pending_retire_resources_of(tid)
          .await
          .expect("pending");
        assert_eq!(pending.len(), 1);
        recovered_retired_id = Some(pending[0].resource_id);
        assert_eq!(
          plane.recover_resources(&hub, tid).await.expect("recover"),
          1
        );
      } else {
        let rec = plane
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
          .expect("provision active");
        if idx == 0 {
          let retired = plane
            .retire_resource(&hub, &sess, rec.resource_id, false)
            .await
            .expect("retire explicit");
          assert_eq!(retired.state, RESOURCE_RETIRED);
          explicit_retired_id = Some(rec.resource_id);
        } else if idx == 2 {
          adapter.fail_next_retire(1);
          let err = plane
            .retire_resource(&hub, &sess, rec.resource_id, false)
            .await
            .expect_err("leave retiring");
          assert!(matches!(err, Error::Spi(TenantErr::Backend(_))));
          retiring_id = Some(rec.resource_id);
        } else {
          active_ids.push(rec.resource_id);
        }
      }
    }

    kv.state.reset_counters();
    let listed = plane.resources_of(tid).await.expect("resources_of");
    let listed_ids: Vec<u64> = listed.iter().map(|r| r.resource_id).collect();
    // `provision_resource` allocates sharded `SysIdAllocator` ids while
    // `resources_of` scans in ascending `resource_id` primary-key order.
    active_ids.sort_unstable();
    assert_eq!(listed_ids, active_ids);
    assert!(listed.iter().all(|r| r.state == RESOURCE_ACTIVE));
    assert!(
      kv.state.max_scan_limit.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "resources_of used unbounded scan limit {}",
      kv.state.max_scan_limit.get()
    );
    assert!(kv.state.resource_scan_cnt.get() >= 2);

    assert!(
      plane
        .get_resource(tid, explicit_retired_id.expect("retired id"))
        .await
        .expect("get retired")
        .is_none()
    );
    assert!(
      plane
        .get_resource(tid, recovered_retired_id.expect("recovered retired id"))
        .await
        .expect("get recovered retired")
        .is_none()
    );
    assert!(
      plane
        .get_resource(tid, retiring_id.expect("retiring id"))
        .await
        .expect("get retiring")
        .is_none()
    );
    assert_eq!(
      plane
        .get_resource(tid, active_ids[0])
        .await
        .expect("get active")
        .map(|r| (r.resource_id, r.state)),
      Some((active_ids[0], RESOURCE_ACTIVE))
    );
  }));
}

#[test]
fn children_of_and_disable_principal_paginate_without_unbounded_scan() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");
    let parent_meta = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "if110-parent", None)
      .await
      .expect("parent");
    let parent_tid = TenantId::new(parent_meta.tenant_id).expect("tid");
    plane.prepare_tenant(parent_tid).await.expect("prep");

    let child_total = RESOURCE_RECOVERY_PAGE_LIMIT + 10;
    let mut expected_children = Vec::with_capacity(child_total);
    for idx in 0..child_total {
      let child = plane
        .create_tenant(TenantId::ROOT, parent_tid, &format!("child-{idx:04}"), None)
        .await
        .expect("create child");
      expected_children.push(TenantId::new(child.tenant_id).expect("child tid"));
    }

    kv.state.reset_counters();
    let listed_children = plane.children_of(parent_tid).await.expect("children_of");
    assert_eq!(listed_children, expected_children);
    assert!(kv.state.child_scan_cnt.get() >= 2);
    assert!(
      kv.state.max_scan_limit.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "children_of used unbounded scan limit {}",
      kv.state.max_scan_limit.get()
    );

    let root_admin = session(parent_tid, 1, EngineId::S3);
    let first_admin = plane
      .create_principal(&root_admin, "admin-one", CapMask::ALL)
      .await
      .expect("admin one");
    for idx in 0..RESOURCE_RECOVERY_PAGE_LIMIT {
      let _ = plane
        .create_principal(&root_admin, &format!("member-{idx:04}"), CapMask::EMPTY)
        .await
        .expect("member");
    }
    let second_admin = plane
      .create_principal(&root_admin, "admin-two", CapMask::ALL)
      .await
      .expect("admin two");

    // `create_tenant` creates no PrincipalRow #1; `first_admin` is on page 1 and `second_admin` is on page 2.
    let second_sess = session(parent_tid, second_admin.principal_id, EngineId::S3);

    kv.state.reset_counters();
    let disabled = plane
      .disable_principal(&second_sess, first_admin.principal_id)
      .await
      .expect("disable first admin with second admin on page 2");
    assert!(!disabled.enabled);
    assert!(
      kv.state.max_scan_limit.get() <= RESOURCE_RECOVERY_PAGE_LIMIT,
      "disable_principal used unbounded scan limit {}",
      kv.state.max_scan_limit.get()
    );

    let last_err = plane
      .disable_principal(&second_sess, second_admin.principal_id)
      .await
      .expect_err("cannot disable last remaining admin");
    assert!(matches!(last_err, Error::PermissionDenied));
  }));
}

#[test]
fn if110_missing_engine_defers_only_its_own_resources() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).unwrap();
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    let tenant = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "mixed-recovery", None)
      .await
      .unwrap();
    let tid = TenantId::new(tenant.tenant_id).unwrap();
    plane.prepare_tenant(tid).await.unwrap();
    let pg = MockEngineAdapter::<{ EngineId::PG.get() }>::new();
    let s3 = MockEngineAdapter::<{ EngineId::S3.get() }>::new();
    let full = EngineHub::new(pg.clone()).with(s3.clone());
    pg.fail_next_retire();
    s3.fail_next_retire();
    for (engine_id, name) in [(EngineId::PG, "pg-first"), (EngineId::S3, "s3-second")] {
      let caller = session(tid, 1, engine_id);
      let resource = plane
        .provision_resource(
          &full,
          &ResourceArgs {
            caller: &caller,
            namespace: "ns",
            engine_id,
            name,
            config: b"",
            password: None,
          },
        )
        .await
        .unwrap();
      assert!(matches!(
        plane
          .retire_resource(&full, &caller, resource.resource_id, false)
          .await,
        Err(Error::Spi(TenantErr::Backend(_)))
      ));
    }
    let cold = TenantPlane::new(kv).unwrap();
    let partial = EngineHub::new(s3.clone());
    assert!(matches!(
      cold.recover_resources(&partial, tid).await,
      Err(Error::Spi(TenantErr::EngineNotRegistered))
    ));
    assert_eq!(pg.provisioned_cnt(), 1);
    assert_eq!(s3.provisioned_cnt(), 0);
    assert_eq!(
      cold.pending_retire_resources_of(tid).await.unwrap().len(),
      1
    );
    assert_eq!(cold.recover_resources(&full, tid).await.unwrap(), 1);
    assert_eq!(cold.recover_resources(&full, tid).await.unwrap(), 0);
    assert_eq!(s3.retired_li().len(), 1);
    assert_eq!(pg.retired_li().len(), 1);
  }));
}

#[test]
fn if110_partial_recovery_reports_progress_while_deferring_unregistered_engine() {
  block_on(Box::pin(async {
    let kv = HookKvStore::new();
    let plane = TenantPlane::new(kv.clone()).unwrap();
    plane.bootstrap_root(EngineMask::ALL).await.unwrap();
    let tenant = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "mixed-progress", None)
      .await
      .unwrap();
    let tid = TenantId::new(tenant.tenant_id).unwrap();
    plane.prepare_tenant(tid).await.unwrap();
    let pg = MockEngineAdapter::<{ EngineId::PG.get() }>::new();
    let s3 = MockEngineAdapter::<{ EngineId::S3.get() }>::new();
    let full = EngineHub::new(pg.clone()).with(s3.clone());
    pg.fail_next_retire();
    s3.fail_next_retire();
    for (engine_id, name) in [
      (EngineId::PG, "pg-deferred"),
      (EngineId::S3, "s3-recovered"),
    ] {
      let caller = session(tid, 1, engine_id);
      let resource = plane
        .provision_resource(
          &full,
          &ResourceArgs {
            caller: &caller,
            namespace: "ns",
            engine_id,
            name,
            config: b"",
            password: None,
          },
        )
        .await
        .unwrap();
      assert!(matches!(
        plane
          .retire_resource(&full, &caller, resource.resource_id, false)
          .await,
        Err(Error::Spi(TenantErr::Backend(_)))
      ));
    }
    let cold = TenantPlane::new(kv).unwrap();
    let partial = EngineHub::new(s3.clone());
    // The storage-only hub retires its own row and reports the PG row as still deferred.
    assert_eq!(
      cold
        .recover_resources_report_until(&partial, tid, || false)
        .await
        .unwrap(),
      (1, true)
    );
    assert_eq!(
      cold
        .recover_resources_report_until(&partial, tid, || false)
        .await
        .unwrap(),
      (0, true)
    );
    // The capable control plane resumes the deferred row without repeating finished rows.
    assert_eq!(cold.recover_resources(&full, tid).await.unwrap(), 1);
    assert_eq!(cold.recover_resources(&full, tid).await.unwrap(), 0);
    assert_eq!(s3.retired_li().len(), 1);
    assert_eq!(pg.retired_li().len(), 1);
    assert!(
      cold
        .pending_retire_resources_of(tid)
        .await
        .unwrap()
        .is_empty()
    );
  }));
}
