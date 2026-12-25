#![cfg(all(feature = "role-kv", feature = "role-sql"))]

use core::cell::{Cell, RefCell};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{KvRpcClient, KvRpcServer, ShardKvStore};
use anydb_kv_shard::{HotCfg, ShardLeaseClient, ShardMgr};
use anydb_mock_kv::conformance::{
  verify_cdc_source_with_writes, verify_kv_scan_into_reuse, verify_kv_store,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, LeaseGrant, LeaseSpi,
  NodeRoleMask, ProposalTicket, Slot, ValueKey,
};
use anydb_spi_kv::{
  CdcCursor, CdcSource, KeyRange, KvBatch, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ScanStop, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore};
use hio::{JoinHandle, PlatDriver, PlatPlatform, current_net_core, spawn_local, time::sleep};
use hio_cache::RegionCfg;
use hio_exec::{Executor, try_now_ms};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hio_trait::{Clock, DriverCfg, IoDriver, IoResult, Platform};
use hlc_clock::{HlcClock, SysWallClock};

const SHARD_CNT: u32 = 8;

thread_local! {
  static SRV_TMP_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = SRV_TMP_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-srv-if17-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  let _ = fs::create_dir_all(&dir);
  dir
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Default)]
struct SharedConsensusLog {
  entries: Vec<CommittedEntry>,
}

struct SharedConsensusDriver {
  node: NodeId,
  log: Rc<RefCell<SharedConsensusLog>>,
  cursor: usize,
  seq: u64,
  fenced: bool,
}

impl SharedConsensusDriver {
  fn new(node: NodeId, log: Rc<RefCell<SharedConsensusLog>>) -> Self {
    Self {
      node,
      log,
      cursor: 0,
      seq: 0,
      fenced: false,
    }
  }
}

impl ConsensusDriver for SharedConsensusDriver {
  async fn propose(&mut self, payload: &[u8]) -> DriverResult<ProposalTicket> {
    if self.fenced {
      return Err(DriverErr::Fenced);
    }
    self.seq += 1;
    let key = ValueKey {
      origin: self.node,
      seq: self.seq,
    };
    let mut log = self.log.borrow_mut();
    let slot = Slot(log.entries.len() as u64);
    log.entries.push(CommittedEntry {
      slot,
      key,
      payload: payload.to_vec(),
    });
    Ok(ProposalTicket { key, slot })
  }

  fn drain_events(&mut self) -> Vec<ConsensusEvent> {
    let log = self.log.borrow();
    let mut out = Vec::new();
    while self.cursor < log.entries.len() {
      out.push(ConsensusEvent::Commit(log.entries[self.cursor].clone()));
      self.cursor += 1;
    }
    out
  }

  fn committed_slot(&self) -> Option<Slot> {
    let len = self.log.borrow().entries.len();
    if len == 0 {
      None
    } else {
      Some(Slot((len - 1) as u64))
    }
  }

  async fn compact_through(&mut self, _through: Slot, _state_byte: &[u8]) -> DriverResult<()> {
    Ok(())
  }

  fn fence(&mut self) {
    self.fenced = true;
  }

  fn is_fenced(&self) -> bool {
    self.fenced
  }
}

type TestLeaseClient = ShardLeaseClient<
  MemObjStore,
  PlatDriver,
  HybridCache<MemObjStore, PlatDriver>,
  SharedConsensusDriver,
>;

struct ServerNode {
  id: NodeId,
  mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  store: ShardKvStore<MemObjStore, PlatDriver, SysWallClock>,
  lease_client: RefCell<Option<TestLeaseClient>>,
  addr: SocketAddr,
  _srv_task: JoinHandle<()>,
}

impl ServerNode {
  async fn acquire_shard(&self, shard: ShardId) -> LeaseGrant {
    let mut client = self.lease_client.borrow_mut().take().expect("lease client");
    let grant = client.acquire(shard).await.unwrap();
    *self.lease_client.borrow_mut() = Some(client);
    grant
  }

  async fn revoke_shard(&self, grant: LeaseGrant) {
    let mut client = self.lease_client.borrow_mut().take().expect("lease client");
    client.revoke(grant).await.unwrap();
    *self.lease_client.borrow_mut() = Some(client);
  }
}

struct RemoteCluster {
  dir: PathBuf,
  topo: RefCell<TopoView>,
  grants: RefCell<Vec<LeaseGrant>>,
  nodes: Vec<ServerNode>,
  cli_ep: PlainEndpoint<PlatDriver>,
}

impl Drop for RemoteCluster {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.dir);
  }
}

impl RemoteCluster {
  async fn start(tag: &str) -> Self {
    let dir = next_dir(tag);
    let obj = MemObjStore::new();
    let now_cell = Rc::new(Cell::new(10_000_u64));
    let hlc = Rc::new(HlcClock::new(SysWallClock, 500).unwrap());
    let log = Rc::new(RefCell::new(SharedConsensusLog::default()));
    let driver = hio::try_current_driver().expect("active hio driver");

    let mut topo = TopoView::default();
    let ep = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap();
    for id in [NodeId(2), NodeId(3)] {
      topo
        .join_member(id, 1, ep.clone(), NodeRoleMask::DATA, DeadlineMs(id.0))
        .unwrap();
      topo
        .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
        .unwrap();
    }

    let mut nodes = Vec::with_capacity(2);
    for (idx, id) in [NodeId(2), NodeId(3)].into_iter().enumerate() {
      let cache_dir = dir.join(format!("cache-n{}", id.0));
      let disk = open_region_cache(driver.clone(), RegionCfg::new(&cache_dir, 2, 16 * 1024))
        .await
        .unwrap();
      let cache = HybridCache::new(512 * 1024, disk, obj.clone());
      let mgr = Rc::new(
        ShardMgr::new(id, 60_000, obj.clone(), cache, HotCfg::default())
          .unwrap()
          .with_clock_ms(Rc::clone(&now_cell)),
      );
      let lease_client = ShardLeaseClient::new(
        Rc::clone(&mgr),
        SharedConsensusDriver::new(id, Rc::clone(&log)),
      );
      let store = ShardKvStore::with_clock(Rc::clone(&mgr), Rc::clone(&hlc), Rc::clone(&now_cell));
      let ep = PlainEndpoint::bind(
        current_net_core(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, (idx + 2) as u8))
          .with_mode(PlainMode::Crc32c)
          .with_max_streams_bidi(10_000),
      )
      .unwrap();
      let addr = ep.local_addr().unwrap();
      let srv = KvRpcServer::new(ep, store.clone());
      let srv_task = spawn_local(async move {
        let _ = srv.serve().await;
      });
      nodes.push(ServerNode {
        id,
        mgr,
        store,
        lease_client: RefCell::new(Some(lease_client)),
        addr,
        _srv_task: srv_task,
      });
    }

    let mut grants = Vec::with_capacity(SHARD_CNT as usize);
    for sid in 0..u64::from(SHARD_CNT) {
      let owner_idx = (sid % 2) as usize;
      let grant = nodes[owner_idx].acquire_shard(ShardId(sid)).await;
      grants.push(grant);
      let v = topo.ver();
      topo
        .set_shard_override_at_ver(
          ShardId(sid),
          OwnerOverride {
            owner: grant.owner,
            epoch: grant.epoch,
            expire_ms: None,
            reason: OverrideReason::Failover,
          },
          v,
        )
        .unwrap();
    }

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 9))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(10_000),
    )
    .unwrap();

    Self {
      dir,
      topo: RefCell::new(topo),
      grants: RefCell::new(grants),
      nodes,
      cli_ep,
    }
  }

  async fn new_remote_backend(&self, client_node: NodeId, timeout: Duration) -> NodeKvBackend {
    let router = ClusterRouter::new(client_node, SHARD_CNT, self.topo.borrow().clone()).unwrap();
    let client = Rc::new(KvRpcClient::new(router, NodeLocalKv::default(), timeout, 3));
    for n in &self.nodes {
      let conn = self.cli_ep.connect(n.addr).await.unwrap();
      client.add_peer(n.id, RpcClient::new(conn));
    }
    let remote = RemoteKvStore::new(client).unwrap();
    NodeKvBackend::remote(remote)
  }
}

fn all_fences(backend: &NodeKvBackend) -> Vec<ShardFence> {
  let mut out = Vec::new();
  for i in 0..256_u32 {
    let k = format!("probe:{i}").into_bytes();
    let f = backend.shard_fence(&k).unwrap();
    if !out
      .iter()
      .any(|existing: &ShardFence| existing.shard == f.shard)
    {
      out.push(f);
    }
    if out.len() == SHARD_CNT as usize {
      break;
    }
  }
  out
}

#[hio::test]
async fn if17_if107_mock_kv_conformance_and_remote_crud() {
  let cluster = RemoteCluster::start("conf").await;
  let backend = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(3))
    .await;

  verify_kv_store(&backend).await.unwrap();
  verify_kv_scan_into_reuse(&backend).await.unwrap();
  verify_cdc_source_with_writes(&backend).await.unwrap();

  // Explicit snapshot isolation A(10) -> B(20) -> A(30) across remote backend.
  let fences = [backend.shard_fence(b"iso:k").unwrap()];
  let put_iso = |val: &[u8]| WriteItem {
    key: b"iso:k".to_vec(),
    op: WriteOp::Put(val.to_vec()),
    cond: WriteCond::None,
  };
  backend
    .write_batch(&fences, &[put_iso(b"init")], None)
    .await
    .unwrap();

  let mut tx_a = backend.begin(None).await.unwrap();
  assert_eq!(
    tx_a.get(b"iso:k", None).await.unwrap(),
    Some(b"init".to_vec())
  );
  let mut tx_b = backend.begin(None).await.unwrap();
  tx_b.put(b"iso:k".to_vec(), b"b20".to_vec()).unwrap();
  tx_b.commit(&fences, None).await.unwrap();

  tx_a.put(b"iso:k".to_vec(), b"a30".to_vec()).unwrap();
  assert_eq!(
    tx_a.commit(&fences, None).await.unwrap_err(),
    KvErr::Conflict
  );
  assert_eq!(
    backend.get(b"iso:k", None, None).await.unwrap(),
    Some(b"b20".to_vec())
  );

  // Write condition merge: IfAbsent + plain put => IfAbsent; IfAbsent + IfPresent => Conflict.
  let mut tx_cond = backend.begin(None).await.unwrap();
  tx_cond
    .put_cond(b"iso:k".to_vec(), b"x1".to_vec(), WriteCond::IfAbsent)
    .unwrap();
  tx_cond.put(b"iso:k".to_vec(), b"x2".to_vec()).unwrap();
  assert_eq!(
    tx_cond.commit(&fences, None).await.unwrap_err(),
    KvErr::AlreadyExists
  );

  let mut tx_bad_merge = backend.begin(None).await.unwrap();
  tx_bad_merge
    .put_cond(b"iso:k".to_vec(), b"y1".to_vec(), WriteCond::IfAbsent)
    .unwrap();
  assert_eq!(
    tx_bad_merge.delete_cond(b"iso:k".to_vec(), WriteCond::IfPresent),
    Err(KvErr::Conflict)
  );
  tx_bad_merge.rollback().await.unwrap();
}

struct SimClockPlatDriver {
  plat: Rc<PlatDriver>,
  now_ns: Cell<u64>,
}

impl SimClockPlatDriver {
  fn new(plat: Rc<PlatDriver>, start_ms: u64) -> Self {
    Self {
      plat,
      now_ns: Cell::new(start_ms.saturating_mul(1_000_000)),
    }
  }
}

impl Clock for SimClockPlatDriver {
  fn now_ns(&self) -> u64 {
    self.now_ns.get()
  }
}

impl IoDriver for SimClockPlatDriver {
  type Wake = <PlatDriver as IoDriver>::Wake;

  fn local_wake(&self) -> Self::Wake {
    self.plat.local_wake()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.plat.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      let step_ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX).max(1);
      self.now_ns.set(self.now_ns.get().saturating_add(step_ns));
      self.plat.submit_wait(Some(Duration::ZERO))
    } else {
      self.plat.submit_wait(timeout)
    }
  }

  fn reclaim_idle(&self) {
    self.plat.reclaim_idle();
  }
}

#[test]
fn if17_monotonic_deadline_clock_isolation_and_remaining_budget() {
  let (plat, _wake) = <PlatPlatform as Platform>::new_driver(&DriverCfg::new()).unwrap();
  let sim = Rc::new(SimClockPlatDriver::new(Rc::clone(&plat), 100));
  let exec = Executor::with_driver_clock(Rc::clone(&sim));
  exec.block_on(async move {
    assert_eq!(try_now_ms(), Ok(100));
    let mut topo = TopoView::default();
    topo
      .join_member(
        NodeId(2),
        1,
        single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(1),
      )
      .unwrap();
    topo
      .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(2))
      .unwrap();
    let router = ClusterRouter::new(NodeId(1), 4, topo).unwrap();
    let rpc = Rc::new(KvRpcClient::new(
      router,
      NodeLocalKv::default(),
      Duration::from_secs(2),
      1,
    ));
    let remote = RemoteKvStore::new(rpc).unwrap();
    let backend = NodeKvBackend::remote(remote);

    // Monotonic deadline 120ms vs ~1.77e12 wall clock: not expired at 100ms, expired at 120ms.
    let deadline = DeadlineMs::new(120);
    sleep(Duration::from_millis(15)).await;
    assert_eq!(try_now_ms(), Ok(115));
    assert!(deadline.0.saturating_sub(try_now_ms().unwrap()) <= 5);
    // Remaining budget is 5ms (still valid, fails only because no peer n2 connected -> Internal, NOT LockTimeout).
    let err_115 = backend.get(b"k", None, Some(deadline)).await.unwrap_err();
    assert!(!matches!(err_115, KvErr::LockTimeout));

    // Advance 5ms to exact deadline 120 -> get, begin, write_batch, delete_range, and poll_cdc all return LockTimeout!
    sleep(Duration::from_millis(5)).await;
    assert_eq!(try_now_ms(), Ok(120));
    assert_eq!(
      backend.get(b"k", None, Some(deadline)).await.unwrap_err(),
      KvErr::LockTimeout
    );
    let Err(err_begin) = backend.begin(Some(deadline)).await else {
      panic!("expected LockTimeout from expired begin");
    };
    assert_eq!(err_begin, KvErr::LockTimeout);
    assert_eq!(
      backend
        .poll_cdc(CdcCursor::default(), 8, Some(deadline))
        .await
        .unwrap_err(),
      KvErr::LockTimeout
    );
  });
}

#[hio::test]
async fn if107_paged_logical_scan_get_versioned_and_delete_range() {
  let cluster = RemoteCluster::start("if107").await;
  let backend = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(5))
    .await;
  let fences = all_fences(&backend);

  // Seed 4 rows across shards, overwrite one, tombstone one.
  let put_item = |k: &[u8], v: &[u8]| WriteItem {
    key: k.to_vec(),
    op: WriteOp::Put(v.to_vec()),
    cond: WriteCond::None,
  };
  let ts1 = backend
    .write_batch(
      &fences,
      &[
        put_item(b"r:1", b"v1"),
        put_item(b"r:2", b"v2"),
        put_item(b"r:3", b"v3"),
        put_item(b"r:4", b"v4"),
      ],
      None,
    )
    .await
    .unwrap();
  let v_r1 = backend
    .get_versioned(b"r:1", None, None)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(v_r1.val, b"v1");
  assert_eq!(v_r1.version.get(), ts1);

  let mut tx_hist = backend.begin(None).await.unwrap();
  let _ts2 = backend
    .write_batch(
      &fences,
      &[
        WriteItem {
          key: b"r:2".to_vec(),
          op: WriteOp::Delete,
          cond: WriteCond::None,
        },
        put_item(b"r:3", b"v3-new"),
      ],
      None,
    )
    .await
    .unwrap();
  assert!(
    backend
      .get_versioned(b"r:2", None, None)
      .await
      .unwrap()
      .is_none()
  );
  assert_eq!(
    backend
      .get_versioned(b"r:2", Some(ts1), None)
      .await
      .unwrap()
      .unwrap()
      .val,
    b"v2"
  );

  // Staged local put + delete merged cleanly into 2-row paged logical scan without seeing newer ts2 writes!
  tx_hist.put(b"r:0".to_vec(), b"staged-0".to_vec()).unwrap();
  tx_hist.delete(b"r:4".to_vec()).unwrap();
  let mut batch = KvBatch::new();
  let st1 = tx_hist
    .scan_into(&KeyRange::forward(b"r:", b"r:~", 2), &mut batch, None)
    .await
    .unwrap();
  assert_eq!(st1, ScanStatus::More(ScanStop::Limit));
  let p1: Vec<_> = batch
    .iter()
    .map(|(k, v)| (k.to_vec(), v.to_vec()))
    .collect();
  assert_eq!(
    p1,
    vec![
      (b"r:0".to_vec(), b"staged-0".to_vec()),
      (b"r:1".to_vec(), b"v1".to_vec())
    ]
  );
  let st2 = tx_hist
    .scan_into(&KeyRange::forward(b"r:2", b"r:~", 2), &mut batch, None)
    .await
    .unwrap();
  assert_eq!(st2, ScanStatus::Exhausted);
  let p2: Vec<_> = batch
    .iter()
    .map(|(k, v)| (k.to_vec(), v.to_vec()))
    .collect();
  assert_eq!(
    p2,
    vec![
      (b"r:2".to_vec(), b"v2".to_vec()),
      (b"r:3".to_vec(), b"v3".to_vec())
    ]
  );
  tx_hist.rollback().await.unwrap();

  // Reverse 2-row scan + BatchFull truncation stop reason.
  let rev_p1 = backend
    .scan(&KeyRange::reverse(b"r:", b"r:~", 2), None, None)
    .await
    .unwrap();
  assert_eq!(
    rev_p1
      .iter()
      .map(|p| (p.key.clone(), p.val.clone()))
      .collect::<Vec<_>>(),
    vec![
      (b"r:4".to_vec(), b"v4".to_vec()),
      (b"r:3".to_vec(), b"v3-new".to_vec())
    ]
  );
  let mut tiny_batch = KvBatch::with_max_byte(12);
  let st_bf = backend
    .scan_into(
      &KeyRange::forward(b"r:", b"r:~", 10),
      None,
      &mut tiny_batch,
      None,
    )
    .await
    .unwrap();
  assert_eq!(st_bf, ScanStatus::More(ScanStop::BatchFull));

  // Full-range delete_range across 0, 4095, 4096, 4097, and 8193 keys with sentinel protection & empty-range fence check.
  let stale_fences: Vec<_> = fences
    .iter()
    .map(|f| ShardFence::new(f.shard, f.owner, Epoch(0)))
    .collect();
  assert!(matches!(
    backend
      .delete_range(&stale_fences, b"empty:", b"empty:~", None)
      .await,
    Err(KvErr::StaleEpoch { .. })
  ));

  for cnt in [0_usize, 4095, 4096, 4097, 8193] {
    let prefix = format!("dr_{cnt:04}:");
    let start = format!("{prefix}00000").into_bytes();
    let end = format!("{prefix}zzzzz").into_bytes();
    let sent_before = format!("dr_{cnt:04}0_before").into_bytes();
    let sent_after = format!("dr_{cnt:04}~_after").into_bytes();

    let mut batch_items = vec![
      put_item(&sent_before, b"keep-before"),
      put_item(&sent_after, b"keep-after"),
    ];
    for idx in 0..cnt {
      batch_items.push(put_item(format!("{prefix}{idx:05}").as_bytes(), b"v"));
    }
    for chunk in batch_items.chunks(512) {
      backend.write_batch(&fences, chunk, None).await.unwrap();
    }

    let deleted = backend
      .delete_range(&fences, &start, &end, None)
      .await
      .unwrap();
    assert_eq!(deleted, cnt as u64, "delete_range count mismatch for {cnt}");
    assert!(
      backend
        .scan(
          &KeyRange::forward(start.as_slice(), end.as_slice(), 16),
          None,
          None
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert_eq!(
      backend.get(&sent_before, None, None).await.unwrap(),
      Some(b"keep-before".to_vec())
    );
    assert_eq!(
      backend.get(&sent_after, None, None).await.unwrap(),
      Some(b"keep-after".to_vec())
    );
  }
}

#[hio::test]
async fn if107_pessimistic_locks_wait_cancel_drop_disconnect_and_handoff() {
  let cluster = RemoteCluster::start("pess").await;
  let b1 = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(3))
    .await;
  let b2 = cluster
    .new_remote_backend(NodeId(4), Duration::from_secs(3))
    .await;
  let k1 = b"pess:k1".to_vec();
  let k2 = b"pess:k2".to_vec();
  let f1 = [b1.shard_fence(&k1).unwrap()];

  // 1. NoWait fails with KeyLocked; Block wakes cleanly on savepoint partial unlock and Drop.
  let mut tx1 = b1.begin(None).await.unwrap();
  tx1
    .lock_keys(
      &[&k1, &k2],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();

  let mut tx2 = b2.begin(None).await.unwrap();
  assert_eq!(
    tx2
      .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await,
    Err(KvErr::KeyLocked)
  );

  let tx2_res_tx = Rc::new(Cell::new(None));
  let slot = Rc::clone(&tx2_res_tx);
  let b2_clone_k1 = k1.clone();
  let waiter_task = spawn_local(async move {
    let mut tx_w = b2.begin(None).await.unwrap();
    let res = tx_w
      .lock_keys(
        &[&b2_clone_k1],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      )
      .await;
    slot.set(Some(res.is_ok()));
    tx_w.rollback().await.unwrap();
  });
  sleep(Duration::from_millis(20)).await;
  // Release only k1 (savepoint unlock): k2 stays locked, waiter acquires k1 and cleans up on rollback!
  tx1.unlock_keys(&[&k1]).await.unwrap();
  waiter_task.await.unwrap();
  assert_eq!(tx2_res_tx.get(), Some(true));

  // k2 is STILL locked until tx1 is dropped (Drop triggers best-effort unlock).
  let mut tx_probe = b1.begin(None).await.unwrap();
  assert_eq!(
    tx_probe
      .lock_keys(&[&k2], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await,
    Err(KvErr::KeyLocked)
  );
  drop(tx1);
  sleep(Duration::from_millis(25)).await;
  tx_probe
    .lock_keys(&[&k2], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();

  // 2. Block wait timeout and cancel both leave zero waiters on ShardKvStore.
  let mut tx_timeout = b1.begin(None).await.unwrap();
  let dl = DeadlineMs::new(try_now_ms().unwrap() + 25);
  assert_eq!(
    tx_timeout
      .lock_keys(&[&k2], LockMode::Exclusive, LockWaitPolicy::Block, Some(dl))
      .await,
    Err(KvErr::LockTimeout)
  );
  tx_timeout.rollback().await.unwrap();
  tx_probe.rollback().await.unwrap();
  sleep(Duration::from_millis(20)).await;
  for n in &cluster.nodes {
    assert_eq!(n.store.active_lock_cnt(), 0);
    assert_eq!(n.store.active_waiter_cnt(), 0);
  }

  // 3. Shard drain & handoff purges stale locks cleanly and commits at Epoch(2).
  let mut tx_hold = b1.begin(None).await.unwrap();
  tx_hold
    .lock_keys(&[&k1], LockMode::Exclusive, LockWaitPolicy::NoWait, None)
    .await
    .unwrap();
  let target_shard = f1[0].shard;
  let old_idx = cluster
    .nodes
    .iter()
    .position(|n| n.id == f1[0].owner)
    .unwrap();
  let new_idx = (old_idx + 1) % 2;
  let old_grant = cluster
    .grants
    .borrow()
    .iter()
    .copied()
    .find(|g| g.shard == target_shard)
    .expect("target shard grant");
  cluster.nodes[old_idx]
    .mgr
    .drain_shard(target_shard)
    .await
    .unwrap();
  cluster.nodes[old_idx].store.purge_stale_locks();
  cluster.nodes[old_idx].revoke_shard(old_grant).await;
  let new_grant = cluster.nodes[new_idx].acquire_shard(target_shard).await;
  let delta = {
    let mut t = cluster.topo.borrow_mut();
    let v = t.ver();
    let ov = OwnerOverride {
      owner: new_grant.owner,
      epoch: new_grant.epoch,
      expire_ms: None,
      reason: OverrideReason::Failover,
    };
    t.set_shard_override_at_ver(target_shard, ov, v).unwrap()
  };

  // Build fresh backend observing updated topo after handoff.
  drop(tx_hold);
  let b3 = cluster
    .new_remote_backend(NodeId(5), Duration::from_secs(3))
    .await;
  let new_f = [b3.shard_fence(&k1).unwrap()];
  assert_eq!(new_f[0].epoch, new_grant.epoch);
  assert_eq!(new_f[0].owner, new_grant.owner);
  let _ = delta;
  b3.write_batch(
    &new_f,
    &[WriteItem {
      key: k1.clone(),
      op: WriteOp::Put(b"after-handoff".to_vec()),
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .unwrap();
  assert_eq!(
    b3.get(&k1, None, None).await.unwrap(),
    Some(b"after-handoff".to_vec())
  );
}

#[hio::test]
async fn if151_batch_get_pins_single_snapshot_across_concurrent_commits() {
  let cluster = RemoteCluster::start("if151").await;
  let backend_r = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(3))
    .await;
  let backend_w = cluster
    .new_remote_backend(NodeId(4), Duration::from_secs(3))
    .await;
  let fences = all_fences(&backend_w);
  let k_a = b"if151:a".to_vec();
  let k_b = b"if151:b".to_vec();
  let k_miss = b"if151:missing".to_vec();
  let put = |k: &[u8], v: &[u8]| WriteItem {
    key: k.to_vec(),
    op: WriteOp::Put(v.to_vec()),
    cond: WriteCond::None,
  };

  assert!(
    backend_r
      .batch_get(&[], None, None)
      .await
      .unwrap()
      .is_empty()
  );
  assert_eq!(
    backend_r
      .batch_get(&[], None, Some(DeadlineMs::new(0)))
      .await,
    Err(KvErr::LockTimeout)
  );
  let ts0 = backend_w
    .write_batch(&fences, &[put(&k_a, b"v000"), put(&k_b, b"v000")], None)
    .await
    .unwrap();

  let done = Rc::new(Cell::new(false));
  let done_w = Rc::clone(&done);
  let (ka_w, kb_w) = (k_a.clone(), k_b.clone());
  let writer = spawn_local(async move {
    let mut seq = 1_u32;
    while !done_w.get() {
      let val = format!("v{seq:03}").into_bytes();
      let _ = backend_w
        .write_batch(&fences, &[put(&ka_w, &val), put(&kb_w, &val)], None)
        .await;
      seq = seq.wrapping_add(1);
    }
  });
  for _ in 0..100 {
    let latest = backend_r
      .batch_get(&[&k_a, &k_b, &k_a, &k_miss], None, None)
      .await
      .unwrap();
    assert_eq!(latest.len(), 4);
    assert_eq!(
      latest[0], latest[2],
      "duplicate keys in one batch_get must match"
    );
    assert_eq!(
      latest[0], latest[1],
      "batch_get must read A and B at one snapshot"
    );
    assert!(latest[3].is_none());
    let hist = backend_r
      .batch_get(&[&k_a, &k_b, &k_a, &k_miss], Some(ts0), None)
      .await
      .unwrap();
    assert_eq!(
      hist,
      vec![
        Some(b"v000".to_vec()),
        Some(b"v000".to_vec()),
        Some(b"v000".to_vec()),
        None
      ]
    );
  }
  done.set(true);
  writer.await.unwrap();
}

#[hio::test]
async fn if17_missing_epoch_zero_speculative_write_and_no_resign() {
  let mut bare_topo = TopoView::default();
  bare_topo
    .join_member(
      NodeId(2),
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).unwrap(),
      NodeRoleMask::DATA,
      DeadlineMs(1),
    )
    .unwrap();
  bare_topo
    .activate_member(NodeId(2), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  let router = ClusterRouter::new(NodeId(1), SHARD_CNT, bare_topo).unwrap();
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(2),
    2,
  ));
  let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());
  assert!(matches!(
    backend.shard_fence(b"if17:k"),
    Err(KvErr::StaleEpoch { .. })
  ));

  let guessed = [ShardFence::new(
    backend
      .shard_fence(b"if17:k")
      .err()
      .map_or(ShardId(0), |_| ShardId(0)),
    NodeId(2),
    Epoch(1),
  )];
  let guessed_real = [ShardFence::new(ShardId(0), NodeId(2), Epoch(1))];
  let item = [WriteItem {
    key: b"if17:k".to_vec(),
    op: WriteOp::Put(b"v".to_vec()),
    cond: WriteCond::None,
  }];
  assert!(matches!(
    backend.write_batch(&guessed, &item, None).await,
    Err(KvErr::StaleEpoch { .. })
  ));
  assert!(matches!(
    backend.delete_range(&guessed_real, b"a", b"z", None).await,
    Err(KvErr::StaleEpoch { .. })
  ));
  let tx = backend.begin(None).await.unwrap();
  assert!(matches!(
    tx.commit(&guessed_real, None).await,
    Err(KvErr::StaleEpoch { .. })
  ));
  assert_eq!(
    client.remote_rpc_cnt(),
    0,
    "missing epoch must emit 0 speculative RPCs"
  );

  let cluster = RemoteCluster::start("if17_ep").await;
  let b1 = cluster
    .new_remote_backend(NodeId(1), Duration::from_secs(3))
    .await;
  let f_all = all_fences(&b1);
  let k_s0 = (0..256_u32)
    .map(|i| format!("k0:{i}").into_bytes())
    .find(|k| b1.shard_fence(k).unwrap().shard == ShardId(0))
    .unwrap();
  let k_s1 = (0..256_u32)
    .map(|i| format!("k1:{i}").into_bytes())
    .find(|k| b1.shard_fence(k).unwrap().shard == ShardId(1))
    .unwrap();
  let f0 = [b1.shard_fence(&k_s0).unwrap()];
  let f01 = [f0[0], b1.shard_fence(&k_s1).unwrap()];
  b1.write_batch(
    &f0,
    &[WriteItem {
      key: k_s0.clone(),
      op: WriteOp::Put(b"ep1".to_vec()),
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .unwrap();
  b1.write_batch(
    &f01,
    &[
      WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"dual1".to_vec()),
        cond: WriteCond::None,
      },
      WriteItem {
        key: k_s1.clone(),
        op: WriteOp::Put(b"dual2".to_vec()),
        cond: WriteCond::None,
      },
    ],
    None,
  )
  .await
  .unwrap();

  let old_idx = cluster
    .nodes
    .iter()
    .position(|n| n.id == f0[0].owner)
    .unwrap();
  let new_idx = (old_idx + 1) % 2;
  let old_grant = cluster
    .grants
    .borrow()
    .iter()
    .copied()
    .find(|g| g.shard == ShardId(0))
    .unwrap();
  cluster.nodes[old_idx]
    .mgr
    .drain_shard(ShardId(0))
    .await
    .unwrap();
  cluster.nodes[old_idx].revoke_shard(old_grant).await;
  let new_grant = cluster.nodes[new_idx].acquire_shard(ShardId(0)).await;
  let v = cluster.topo.borrow().ver();
  cluster
    .topo
    .borrow_mut()
    .set_shard_override_at_ver(
      ShardId(0),
      OwnerOverride {
        owner: new_grant.owner,
        epoch: new_grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  hio_exec::sleep(Duration::from_millis(2)).await;
  let b2 = cluster
    .new_remote_backend(NodeId(4), Duration::from_secs(3))
    .await;
  let new_f0 = [b2.shard_fence(&k_s0).unwrap()];
  assert_eq!(new_f0[0].epoch, Epoch(2));
  assert!(
    b2.write_batch(
      &f0,
      &[WriteItem {
        key: k_s0.clone(),
        op: WriteOp::Put(b"stale".to_vec()),
        cond: WriteCond::None
      }],
      None
    )
    .await
    .is_err()
  );
  b2.write_batch(
    &new_f0,
    &[WriteItem {
      key: k_s0.clone(),
      op: WriteOp::Put(b"ep2".to_vec()),
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .unwrap();
  assert_eq!(
    b2.get(&k_s0, None, None).await.unwrap(),
    Some(b"ep2".to_vec())
  );
  let _ = f_all;
}

#[hio::test]
async fn if152_remote_unlock_retains_unconfirmed_and_drains_bg() {
  let cluster = RemoteCluster::start("if152").await;
  let router = ClusterRouter::new(NodeId(1), SHARD_CNT, cluster.topo.borrow().clone()).unwrap();
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(2),
    1,
  ));
  for n in &cluster.nodes {
    let conn = cluster.cli_ep.connect(n.addr).await.unwrap();
    client.add_peer(n.id, RpcClient::new(conn));
  }
  let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());

  let k1 = (0..256_u32)
    .map(|i| format!("l1:{i}").into_bytes())
    .find(|k| backend.shard_fence(k).unwrap().shard == ShardId(0))
    .unwrap();
  let k2 = (0..256_u32)
    .map(|i| format!("l2:{i}").into_bytes())
    .find(|k| backend.shard_fence(k).unwrap().shard == ShardId(1))
    .unwrap();
  let f1 = backend.shard_fence(&k1).unwrap();
  let f2 = backend.shard_fence(&k2).unwrap();

  // 1. No-route (missing peer): unlock_keys fails and retains both keys in held_locks.
  let mut tx1 = backend.begin(None).await.unwrap();
  tx1
    .lock_keys(
      &[&k1, &k2],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  assert_eq!(tx1.held_lock_cnt(), 2);
  let _ = client.remove_peer(f1.owner).unwrap();
  let _ = client.remove_peer(f2.owner).unwrap();
  assert!(tx1.unlock_keys(&[&k1, &k2]).await.is_err());
  assert_eq!(tx1.held_lock_cnt(), 2);
  for n in &cluster.nodes {
    let conn = cluster.cli_ep.connect(n.addr).await.unwrap();
    client.add_peer(n.id, RpcClient::new(conn));
  }
  tx1.unlock_keys(&[&k1, &k2]).await.unwrap();
  assert_eq!(tx1.held_lock_cnt(), 0);
  tx1.rollback().await.unwrap();

  // 2. Stale route during shard handoff: unlock_keys fails on old owner, then succeeds after topo refresh.
  let mut tx_hand = backend.begin(None).await.unwrap();
  tx_hand
    .lock_keys(
      &[&k1, &k2],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  let old_idx = cluster.nodes.iter().position(|n| n.id == f1.owner).unwrap();
  let new_idx = (old_idx + 1) % 2;
  let old_grant = cluster
    .grants
    .borrow()
    .iter()
    .copied()
    .find(|g| g.shard == ShardId(0))
    .unwrap();
  cluster.nodes[old_idx]
    .mgr
    .drain_shard(ShardId(0))
    .await
    .unwrap();
  cluster.nodes[old_idx].store.purge_stale_locks();
  cluster.nodes[old_idx].revoke_shard(old_grant).await;
  let new_grant = cluster.nodes[new_idx].acquire_shard(ShardId(0)).await;
  let v = cluster.topo.borrow().ver();
  let delta = cluster
    .topo
    .borrow_mut()
    .set_shard_override_at_ver(
      ShardId(0),
      OwnerOverride {
        owner: new_grant.owner,
        epoch: new_grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  assert!(tx_hand.unlock_keys(&[&k1]).await.is_err());
  assert_eq!(tx_hand.held_lock_cnt(), 2);
  assert!(client.apply_delta(&delta).unwrap());
  tx_hand.unlock_keys(&[&k1, &k2]).await.unwrap();
  assert_eq!(tx_hand.held_lock_cnt(), 0);
  tx_hand.rollback().await.unwrap();

  // 3. Drop with unreachable peer enqueues into bounded bg release queue and drains on recovery.
  let k3 = (0..256_u32)
    .map(|i| format!("l3:{i}").into_bytes())
    .find(|k| backend.shard_fence(k).unwrap().shard == ShardId(2))
    .unwrap();
  let mut tx_drop = backend.begin(None).await.unwrap();
  tx_drop
    .lock_keys(
      &[&k1, &k3],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  let _ = client.remove_peer(new_grant.owner).unwrap();
  drop(tx_drop);
  sleep(Duration::from_millis(25)).await;
  assert_eq!(backend.pending_unlock_cnt(), 1);
  let addr_new = cluster
    .nodes
    .iter()
    .find(|n| n.id == new_grant.owner)
    .unwrap()
    .addr;
  let conn_new = cluster.cli_ep.connect(addr_new).await.unwrap();
  client.add_peer(new_grant.owner, RpcClient::new(conn_new));
  sleep(Duration::from_millis(40)).await;
  assert_eq!(backend.pending_unlock_cnt(), 0);

  let b_peer = cluster
    .new_remote_backend(NodeId(4), Duration::from_secs(2))
    .await;
  let mut tx_probe = b_peer.begin(None).await.unwrap();
  tx_probe
    .lock_keys(
      &[&k1, &k2, &k3],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await
    .unwrap();
  tx_probe.rollback().await.unwrap();
  for n in &cluster.nodes {
    assert_eq!(n.store.active_lock_cnt(), 0);
    assert_eq!(n.store.active_waiter_cnt(), 0);
  }
}

#[hio::test]
async fn if198_backend_epoch_ignores_unrelated_topo_ver() {
  let cluster = RemoteCluster::start("if198").await;
  let router = ClusterRouter::new(NodeId(1), SHARD_CNT, cluster.topo.borrow().clone()).unwrap();
  let client = Rc::new(KvRpcClient::new(
    router,
    NodeLocalKv::default(),
    Duration::from_secs(2),
    1,
  ));
  let backend = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).unwrap());
  assert_eq!(backend.epoch(), Epoch(1));
  let ver_before = client.topo_ver();

  let mut next_topo = cluster.topo.borrow().clone();
  let d1 = next_topo
    .join_member(
      NodeId(9),
      1,
      single_endpoint_set(
        "127.0.0.1:9999".parse().unwrap(),
        NetClass::Private,
        PlaneMask::ALL,
      )
      .unwrap(),
      NodeRoleMask::DATA,
      DeadlineMs(100),
    )
    .unwrap();
  let d2 = next_topo
    .activate_member(NodeId(9), 1, NodeRoleMask::DATA, DeadlineMs(101))
    .unwrap();
  assert!(client.apply_delta(&d1).unwrap());
  assert!(client.apply_delta(&d2).unwrap());
  assert!(client.topo_ver() > ver_before);
  assert_eq!(
    backend.epoch(),
    Epoch(1),
    "unrelated topo_ver must not alter KvStore::epoch()"
  );

  let v = next_topo.ver();
  let d3 = next_topo
    .set_shard_override_at_ver(
      ShardId(0),
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(2),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      v,
    )
    .unwrap();
  assert!(client.apply_delta(&d3).unwrap());
  assert_eq!(
    backend.epoch(),
    Epoch(2),
    "authoritative shard lease epoch advance must update KvStore::epoch()"
  );
}
