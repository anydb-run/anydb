//! Regression tests for heartbeat-bound connection leases (`r18c1`).

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
  time::Duration,
};

use anydb_base::{EngineKind, LeaseOwnerId, NodeId, OrgId, TimeoutBudget};
use anydb_catalog::{Catalog, NodeLease, node_lease_key};
use anydb_engine_spi::EngineAuthSpi;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  ConnLeaseScope, ConnLeaseSlice, ConnLeaseStore, Error as OrgError, LEASE_TTL_MS, LeaseReq,
  OrgPlane, OrgSnapshot, TiKvOrgStore, conn_lease_key, worker_node_id,
};
use hio::{MockRuntime, time::sleep};
use hio_sync::AbortSource;
use ihash::HashMap;

use crate::support::{
  NoopLoader,
  login::{auth_snapshot, login_req},
};

type TestResult = Result<(), Box<dyn error::Error>>;
type SliceMap = HashMap<(ConnLeaseScope, NodeId), ConnLeaseSlice>;

/// Builds one org snapshot with a unique id, name and finite org cap.
fn org_snapshot(id: u64, max_conn: u32) -> OrgSnapshot {
  let mut snap = auth_snapshot(max_conn, 0, -1);
  let org_id = OrgId::new(id);
  snap.meta.org_id = org_id;
  snap.meta.name = format!("org_{id}").into();
  for alloc in &mut snap.allocation_li {
    alloc.org_id = org_id;
  }
  for role in &mut snap.role_li {
    role.org_id = org_id;
  }
  for acl in &mut snap.acl_li {
    acl.org_id = org_id;
  }
  for binding in &mut snap.binding_li {
    binding.org_id = org_id;
  }
  snap
}

/// Counting store tracking every lease RPC and concurrent release peak.
#[derive(Default)]
struct CountingStore {
  now_ms: Cell<u64>,
  now_cnt: Cell<usize>,
  reserve_cnt: Cell<usize>,
  renew_cnt: Cell<usize>,
  release_cnt: Cell<usize>,
  in_flight_release: Cell<usize>,
  peak_release: Cell<usize>,
  release_delay_ms: Cell<u64>,
  fail_scope: RefCell<Option<ConnLeaseScope>>,
  slice_map: RefCell<SliceMap>,
}

impl CountingStore {
  fn reset_cnt(&self) {
    self.now_cnt.set(0);
    self.reserve_cnt.set(0);
    self.renew_cnt.set(0);
    self.release_cnt.set(0);
  }
}

/// Local handle implementing [`ConnLeaseStore`] over a shared [`CountingStore`].
#[derive(Clone)]
struct CountingHandle(Rc<CountingStore>);

impl ConnLeaseStore for CountingHandle {
  async fn now_ms(&self) -> Result<u64, OrgError> {
    self.0.now_cnt.set(self.0.now_cnt.get().saturating_add(1));
    Ok(self.0.now_ms.get())
  }

  async fn reserve_slice(
    &self,
    req: LeaseReq,
    _budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>, OrgError> {
    self
      .0
      .reserve_cnt
      .set(self.0.reserve_cnt.get().saturating_add(1));
    if self.0.fail_scope.borrow().as_ref() == Some(&req.scope) {
      return Err(OrgError::LeaseLost);
    }
    let slice = ConnLeaseSlice {
      scope: req.scope,
      node_id: req.node_id,
      owner_id: req.owner_id,
      granted: req.max_granted.min(req.global_cap).max(req.min_granted),
      expires_at_ms: if req.ttl_ms == u64::MAX {
        u64::MAX
      } else {
        self.0.now_ms.get().saturating_add(req.ttl_ms)
      },
    };
    self
      .0
      .slice_map
      .borrow_mut()
      .insert((req.scope, req.node_id), slice);
    Ok(Some(slice))
  }

  async fn renew_slice(
    &self,
    slice: &ConnLeaseSlice,
    ttl_ms: u64,
    _budget: TimeoutBudget,
  ) -> Result<ConnLeaseSlice, OrgError> {
    self
      .0
      .renew_cnt
      .set(self.0.renew_cnt.get().saturating_add(1));
    if self.0.fail_scope.borrow().as_ref() == Some(&slice.scope)
      || !slice.is_live(self.0.now_ms.get())
    {
      return Err(OrgError::LeaseLost);
    }
    let renewed = ConnLeaseSlice {
      expires_at_ms: if ttl_ms == u64::MAX {
        u64::MAX
      } else {
        self.0.now_ms.get().saturating_add(ttl_ms)
      },
      ..*slice
    };
    self
      .0
      .slice_map
      .borrow_mut()
      .insert((slice.scope, slice.node_id), renewed);
    Ok(renewed)
  }

  async fn release_slice(
    &self,
    slice: &ConnLeaseSlice,
    _budget: TimeoutBudget,
  ) -> Result<(), OrgError> {
    let active = self.0.in_flight_release.get().saturating_add(1);
    self.0.in_flight_release.set(active);
    if active > self.0.peak_release.get() {
      self.0.peak_release.set(active);
    }
    let delay_ms = self.0.release_delay_ms.get();
    if delay_ms > 0 {
      sleep(Duration::from_millis(delay_ms)).await;
    }
    self
      .0
      .in_flight_release
      .set(self.0.in_flight_release.get().saturating_sub(1));
    self
      .0
      .release_cnt
      .set(self.0.release_cnt.get().saturating_add(1));
    if self.0.fail_scope.borrow().as_ref() == Some(&slice.scope) {
      return Err(OrgError::CorruptValue);
    }
    self
      .0
      .slice_map
      .borrow_mut()
      .remove(&(slice.scope, slice.node_id));
    Ok(())
  }

  async fn sweep_expired_slice(
    &self,
    _scope: ConnLeaseScope,
    _budget: TimeoutBudget,
  ) -> Result<u32, OrgError> {
    Ok(0)
  }
}

#[test]
fn steady_state_idle_connections_issue_zero_periodic_lease_rpcs() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = Rc::new(CountingStore::default());
    let node_id = NodeId::new(1).expect("non-zero");
    let plane = OrgPlane::with_store(
      128,
      NoopLoader,
      CountingHandle(Rc::clone(&store)),
      node_id,
      LeaseOwnerId::default(),
    )?;
    let abort = AbortSource::new();
    let token = abort.token();
    let mut lease_li = Vec::new();
    for id in 1..=64_u64 {
      plane.install_snapshot(org_snapshot(id, 4));
      let role_name = format!("app@org_{id}");
      let req = login_req(EngineKind::Pg, &role_name, "1");
      let lookup = plane
        .resolve_auth(&req, TimeoutBudget::empty(), &token)
        .await?;
      let lease = plane
        .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
        .await?;
      lease_li.push(lease);
    }
    assert_eq!(plane.active_lease_cnt(), 64);
    assert_eq!(plane.pending_grace_cnt(), 0);

    // Advance well past multiple legacy TTLs and run reconciliation.
    store.reset_cnt();
    for step in 1..=5_u64 {
      store.now_ms.set(LEASE_TTL_MS * step * 10);
      let renewed = plane
        .renew_active_lease_li(TimeoutBudget::empty(), &token)
        .await?;
      assert_eq!(renewed, 0);
    }
    assert_eq!(
      store.now_cnt.get(),
      0,
      "no TSO read for heartbeat-bound slices"
    );
    assert_eq!(store.reserve_cnt.get(), 0, "no reserve RPC in steady state");
    assert_eq!(store.renew_cnt.get(), 0, "no renew RPC in steady state");
    assert_eq!(store.release_cnt.get(), 0, "no release RPC in steady state");

    for lease in lease_li {
      plane.release_conn_lease(lease).await?;
    }
    assert_eq!(plane.pending_grace_cnt(), 64);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn evicted_orgs_beyond_1024_keep_cap_without_lease_lost_cascade() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    const ORG_CNT: u64 = 1_200;
    let store = Rc::new(CountingStore::default());
    let node_id = NodeId::new(1).expect("non-zero");
    // Cache is deliberately much smaller than the active org count so almost
    // every org is evicted before reconciliation runs.
    let plane = OrgPlane::with_store(
      64,
      NoopLoader,
      CountingHandle(Rc::clone(&store)),
      node_id,
      LeaseOwnerId::default(),
    )?;
    let abort = AbortSource::new();
    let token = abort.token();
    for id in 1..=ORG_CNT {
      plane.install_snapshot(org_snapshot(id, 4));
      let role_name = format!("app@org_{id}");
      let req = login_req(EngineKind::Pg, &role_name, "1");
      let lookup = plane
        .resolve_auth(&req, TimeoutBudget::empty(), &token)
        .await?;
      let _lease = plane
        .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
        .await?;
      // Inject a finite expired slice to force the re-reserve path that used
      // to fail with `LeaseLost` when `OrgCache` evicted the snapshot.
      let scope = ConnLeaseScope::Org {
        org_id: OrgId::new(id),
      };
      plane.install_conn_slice(ConnLeaseSlice {
        scope,
        node_id,
        owner_id: LeaseOwnerId::default(),
        granted: 2,
        expires_at_ms: 1,
      });
    }
    assert!(plane.cached_org_cnt() <= 64);
    assert_eq!(plane.active_lease_cnt(), ORG_CNT as usize);

    store.now_ms.set(100);
    // Isolate one failing org; all other 1,199 evicted orgs must still renew.
    let failed_scope = ConnLeaseScope::Org {
      org_id: OrgId::new(1),
    };
    *store.fail_scope.borrow_mut() = Some(failed_scope);
    store.reset_cnt();
    let res = plane
      .renew_active_lease_li(TimeoutBudget::empty(), &token)
      .await;
    assert!(matches!(res, Err(OrgError::LeaseLost)));
    assert_eq!(
      store.reserve_cnt.get(),
      ORG_CNT as usize,
      "one failing org must never abort the remaining evicted scopes"
    );
    for id in 2..=ORG_CNT {
      let scope = ConnLeaseScope::Org {
        org_id: OrgId::new(id),
      };
      let slice = plane.lease_slice(scope).expect("re-fenced slice");
      assert_eq!(
        slice.expires_at_ms,
        u64::MAX,
        "re-reserved slice must upgrade to heartbeat-bound liveness"
      );
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn stop_releases_with_bounded_concurrency_and_isolates_errors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    const SCOPE_CNT: u64 = 96;
    let store = Rc::new(CountingStore::default());
    store.release_delay_ms.set(10);
    let node_id = NodeId::new(1).expect("non-zero");
    let plane = OrgPlane::with_store(
      128,
      NoopLoader,
      CountingHandle(Rc::clone(&store)),
      node_id,
      LeaseOwnerId::default(),
    )?;
    for id in 1..=SCOPE_CNT {
      let scope = ConnLeaseScope::Org {
        org_id: OrgId::new(id),
      };
      plane.install_conn_slice(ConnLeaseSlice {
        scope,
        node_id,
        owner_id: LeaseOwnerId::default(),
        granted: 2,
        expires_at_ms: u64::MAX,
      });
    }
    let bad_scope = ConnLeaseScope::Org {
      org_id: OrgId::new(1),
    };
    *store.fail_scope.borrow_mut() = Some(bad_scope);
    let abort = AbortSource::new();
    let res = plane.stop(TimeoutBudget::empty(), &abort.token()).await;
    assert!(res.is_err());
    assert_eq!(store.release_cnt.get(), SCOPE_CNT as usize);
    assert!(
      store.peak_release.get() > 1 && store.peak_release.get() <= 32,
      "release concurrency must stay bounded in (1, 32], got {}",
      store.peak_release.get()
    );
    assert!(plane.lease_slice(bad_scope).is_some());
    assert!(
      plane
        .lease_slice(ConnLeaseScope::Org {
          org_id: OrgId::new(2),
        })
        .is_none()
    );
    // Remaining slot count drops to just the failed scope.
    assert_eq!(plane.resident_scope_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn heartbeat_bound_slice_rejects_expired_node_and_reclaims_on_crash() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster.clone(), codec.clone()))?;
    let store = TiKvOrgStore::new(MockTiKvClient::new(cluster, codec));
    let scope = ConnLeaseScope::Org {
      org_id: OrgId::new(7),
    };
    let host_a = 5_u32;
    let host_b = 6_u32;
    let node_a = worker_node_id(host_a, 0).expect("non-zero");
    let node_b = worker_node_id(host_b, 0).expect("non-zero");
    let owner_a = LeaseOwnerId::new([1; 16]);
    let owner_b = LeaseOwnerId::new([2; 16]);

    // Live node leases for A and B.
    for host in [host_a, host_b] {
      let lease_node = NodeId::new(u64::from(host)).expect("non-zero");
      catalog
        .put_raw(
          &node_lease_key(u64::from(host)),
          &NodeLease {
            node_id: lease_node,
            owner_id: owner_a,
            expire_ts_ms: u64::MAX,
            applied_control_ts: 0,
            oldest_active_start_ts: 0,
          }
          .encode(),
          TimeoutBudget::empty(),
        )
        .await?;
    }

    let req_a = LeaseReq {
      scope,
      node_id: node_a,
      owner_id: owner_a,
      min_granted: 1,
      max_granted: 4,
      ttl_ms: u64::MAX,
      global_cap: 4,
    };
    let slice_a = store
      .reserve_slice(req_a, TimeoutBudget::empty())
      .await?
      .expect("live node must obtain heartbeat-bound slice");
    assert_eq!(slice_a.expires_at_ms, u64::MAX);

    // Expire node A's heartbeat; node A can no longer reserve, and node B
    // immediately reclaims node A's quota even though slice_a has MAX expiry.
    catalog
      .put_raw(
        &node_lease_key(u64::from(host_a)),
        &NodeLease {
          node_id: NodeId::new(u64::from(host_a)).expect("non-zero"),
          owner_id: owner_a,
          expire_ts_ms: 0,
          applied_control_ts: 0,
          oldest_active_start_ts: 0,
        }
        .encode(),
        TimeoutBudget::empty(),
      )
      .await?;
    assert!(matches!(
      store.reserve_slice(req_a, TimeoutBudget::empty()).await,
      Err(OrgError::LeaseLost)
    ));
    let slice_b = store
      .reserve_slice(
        LeaseReq {
          scope,
          node_id: node_b,
          owner_id: owner_b,
          min_granted: 1,
          max_granted: 4,
          ttl_ms: u64::MAX,
          global_cap: 4,
        },
        TimeoutBudget::empty(),
      )
      .await?
      .expect("node B must reclaim expired host A's slice");
    assert_eq!(slice_b.granted, 4);
    assert!(
      catalog
        .get_raw(&conn_lease_key(scope, node_a), TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn relay_routes_slice_reserve_and_release_to_node_pool() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = Rc::new(CountingStore::default());
    let node_id = NodeId::new(9).expect("non-zero");
    let plane = OrgPlane::with_store(
      8,
      NoopLoader,
      CountingHandle(Rc::clone(&store)),
      node_id,
      LeaseOwnerId::default(),
    )?;
    plane.set_disconnect_grace_ms(0);
    plane.set_lease_node_id(NodeId::new(42).expect("non-zero"));
    assert_eq!(plane.lease_node_id().get(), 42);

    let relayed_reserve = Rc::new(Cell::new(0_usize));
    let relayed_release = Rc::new(Cell::new(0_usize));
    let rr = Rc::clone(&relayed_reserve);
    let rl = Rc::clone(&relayed_release);
    plane.set_lease_relay(
      move |req, _budget| {
        let rr = Rc::clone(&rr);
        Box::pin(async move {
          rr.set(rr.get().saturating_add(1));
          Ok(Some(ConnLeaseSlice {
            scope: req.scope,
            node_id: req.node_id,
            owner_id: req.owner_id,
            granted: 4,
            expires_at_ms: u64::MAX,
          }))
        })
      },
      move |_slice, _budget| {
        let rl = Rc::clone(&rl);
        Box::pin(async move {
          rl.set(rl.get().saturating_add(1));
          Ok(())
        })
      },
    );

    plane.install_snapshot(org_snapshot(7, 4));
    let abort = AbortSource::new();
    let token = abort.token();
    let req = login_req(EngineKind::Pg, "app@org_7", "1");
    let lookup = plane
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await?;
    let lease = plane
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &token)
      .await?;
    plane.release_conn_lease(lease).await?;

    assert_eq!(relayed_reserve.get(), 1);
    assert_eq!(relayed_release.get(), 1);
    assert_eq!(store.reserve_cnt.get(), 0);
    assert_eq!(store.release_cnt.get(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
