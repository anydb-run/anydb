#![cfg(feature = "role-kv")]
#![recursion_limit = "256"]

use core::{
  cell::{Cell, RefCell},
  fmt::Debug,
};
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
use anydb_kv_rpc::{KvCoverageMember, KvRpcClient, KvRpcServer, ShardKvStore};
use anydb_kv_shard::{
  CoverageMember, CoverageRoster, HotCfg, MemberSafeReport, ShardLeaseClient, ShardMgr,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{
  CommittedEntry, ConsensusDriver, ConsensusEvent, DriverErr, DriverResult, LeaseGrant, LeaseSpi,
  NodeRoleMask, ProposalTicket, Slot, ValueKey,
};
use anydb_spi_kv::{KeyRange, KvBatch, KvErr, KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local, time::sleep, try_current_driver};
use hio_cache::RegionCfg;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hlc_clock::HlcTs;

const SHARD: ShardId = ShardId(0);
const SHARD_CNT: u32 = 1;
const SRV_NODE: NodeId = NodeId(2);
const CLI_NODE: NodeId = NodeId(1);

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn next_dir(tag: &str) -> PathBuf {
  let seq = DIR_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-ul1-25-app-{tag}-{}-{nonce}-{seq}",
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
      incarnation: 1,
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
    (len > 0).then(|| Slot((len - 1) as u64))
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

struct LeaseEnv {
  dir: PathBuf,
  mgr: Rc<ShardMgr<MemObjStore, PlatDriver>>,
  grant: LeaseGrant,
  cli_ep: PlainEndpoint<PlatDriver>,
  srv_addr: SocketAddr,
  topo: TopoView,
  srv_task: Option<JoinHandle<()>>,
}

impl Drop for LeaseEnv {
  fn drop(&mut self) {
    if let Some(task) = self.srv_task.take() {
      task.abort();
    }
    let _ = fs::remove_dir_all(&self.dir);
  }
}

impl LeaseEnv {
  async fn start(tag: &str) -> Self {
    let dir = next_dir(tag);
    let obj = MemObjStore::new();
    let log = Rc::new(RefCell::new(SharedConsensusLog::default()));
    let driver = try_current_driver().expect("active hio driver");
    let disk = open_region_cache(
      driver,
      RegionCfg::new(dir.join("cache"), 2, 4 * hio_buf::io_align() as u64),
    )
    .await
    .expect("open region cache");
    let cache = HybridCache::new(512 * 1024, disk);
    let mgr = Rc::new(
      ShardMgr::new(SRV_NODE, 60_000, obj, cache, HotCfg::default()).expect("create shard mgr"),
    );
    let mut lease_client =
      ShardLeaseClient::new(Rc::clone(&mgr), SharedConsensusDriver::new(SRV_NODE, log));
    let grant = lease_client.acquire(SHARD).await.expect("acquire shard");

    let mut topo = TopoView::default();
    let ep_set = single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL).expect("ep");
    topo
      .join_member(SRV_NODE, 1, ep_set, NodeRoleMask::DATA, DeadlineMs(1))
      .expect("join member");
    topo
      .activate_member(SRV_NODE, 1, NodeRoleMask::DATA, DeadlineMs(2))
      .expect("activate member");
    topo
      .set_shard_override_at_ver(
        SHARD,
        OwnerOverride {
          owner: grant.owner,
          epoch: grant.epoch,
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        topo.ver(),
      )
      .expect("set override");

    let store = ShardKvStore::try_new(Rc::clone(&mgr)).expect("create shard kv store");
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 2))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(10_000),
    )
    .expect("bind server ep");
    let srv_addr = ep.local_addr().expect("server addr");
    let srv = KvRpcServer::new(ep, store);
    let srv_task = spawn_local(async move {
      let _ = srv.serve().await;
    });
    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(10_000),
    )
    .expect("bind client ep");
    Self {
      dir,
      mgr,
      grant,
      cli_ep,
      srv_addr,
      topo,
      srv_task: Some(srv_task),
    }
  }

  async fn backend(&self, member: Option<KvCoverageMember>) -> NodeKvBackend {
    let router = ClusterRouter::new(CLI_NODE, SHARD_CNT, self.topo.clone()).expect("router");
    let client = Rc::new(KvRpcClient::new(
      router,
      NodeLocalKv::default(),
      Duration::from_secs(3),
      2,
    ));
    let conn = self.cli_ep.connect(self.srv_addr).await.expect("connect");
    client.add_peer(SRV_NODE, RpcClient::new(conn));
    let mut store = RemoteKvStore::new(client).expect("remote store");
    if let Some(m) = member {
      store = store.with_coverage_member(m);
    }
    NodeKvBackend::remote(store)
  }

  async fn advance_floor(
    &self,
    coverage_ver: u64,
    member: CoverageMember,
    safe_ts: HlcTs,
  ) -> HlcTs {
    let observed_at_ms = self.mgr.try_current_now_ms().expect("now ms");
    let report = MemberSafeReport {
      member,
      owner_epoch: self.grant.epoch,
      coverage_ver,
      oldest_active_ts: None,
      safe_upper_ts: safe_ts,
      observed_at_ms,
      ttl_ms: 5_000,
    };
    self
      .mgr
      .advance_read_floor(SHARD, self.grant.epoch, coverage_ver, &[report])
      .await
      .expect("advance read floor")
      .floor
  }
}

fn cov_member(node_id: u64) -> CoverageMember {
  CoverageMember {
    node_id: NodeId(node_id),
    core_id: 0,
    keyspace_id: 0,
  }
}

fn rpc_member(node_id: u64) -> KvCoverageMember {
  KvCoverageMember {
    node_id,
    core_id: 0,
    keyspace_id: 0,
  }
}

async fn put_val(backend: &NodeKvBackend, key: &[u8], val: &[u8]) -> HlcTs {
  let fence = backend.shard_fence(key).expect("shard fence");
  backend
    .write_batch(
      &[fence],
      &[WriteItem {
        key: key.to_vec(),
        op: WriteOp::Put(val.to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("write_batch")
}

fn assert_unavailable_contains<T: Debug>(res: Result<T, KvErr>, needle: &str) {
  match res {
    Err(KvErr::Unavailable(ref msg)) if msg.contains(needle) => {}
    other => panic!("expected Unavailable containing {needle:?}, got {other:?}"),
  }
}

#[hio::test]
async fn ul1_25_kv_adapter_leased_reads_fail_closed_and_release() {
  let env = LeaseEnv::start("fail-closed").await;
  let m1 = cov_member(CLI_NODE.0);
  let r1 = rpc_member(CLI_NODE.0);
  let r2 = rpc_member(99);
  let enrolled = env.backend(Some(r1)).await;
  let outsider = env.backend(Some(r2)).await;
  let unrostered = env.backend(None).await;
  let range = KeyRange::forward(b"k", b"l", 8);

  // 1. Every leased read fails closed without a coverage roster; only LATEST point reads pass.
  // Batch and scan calls pin Some(v1_ts) so they exercise the leased path instead of unleased LATEST.
  let v1_ts = put_val(&unrostered, b"k1", b"v1").await;
  sleep(Duration::from_millis(2)).await;
  assert_eq!(
    enrolled.get(b"k1", None, None).await.unwrap(),
    Some(b"v1".to_vec())
  );
  assert_eq!(
    unrostered.get(b"k1", None, None).await.unwrap(),
    Some(b"v1".to_vec())
  );
  assert_unavailable_contains(
    enrolled.get(b"k1", Some(v1_ts), None).await,
    "missing coverage roster",
  );
  assert_unavailable_contains(
    unrostered.get(b"k1", Some(v1_ts), None).await,
    "missing coverage roster",
  );
  assert_unavailable_contains(
    enrolled
      .batch_get(&[b"k1".as_slice()], Some(v1_ts), None)
      .await,
    "missing coverage roster",
  );
  assert_unavailable_contains(
    unrostered.scan(&range, Some(v1_ts), None).await,
    "missing coverage roster",
  );
  assert_unavailable_contains(
    enrolled.scan(&range, Some(v1_ts), None).await,
    "missing coverage roster",
  );
  let no_roster_txn = enrolled.begin(None).await.unwrap();
  assert_unavailable_contains(
    no_roster_txn.get(b"k1", None).await,
    "missing coverage roster",
  );
  no_roster_txn.rollback().await.unwrap();

  // Install roster with only m1; unrostered defaults to CLI_NODE, outsider stays fail-closed.
  env
    .mgr
    .set_coverage_roster(
      SHARD,
      env.grant.epoch,
      CoverageRoster {
        coverage_ver: 1,
        member_li: vec![m1],
      },
    )
    .await
    .expect("install roster");
  assert_unavailable_contains(
    outsider.get(b"k1", Some(v1_ts), None).await,
    "unregistered coverage member",
  );
  assert_eq!(
    enrolled.get(b"k1", Some(v1_ts), None).await.unwrap(),
    Some(b"v1".to_vec())
  );
  assert_eq!(
    unrostered.get(b"k1", Some(v1_ts), None).await.unwrap(),
    Some(b"v1".to_vec())
  );

  // 2. Cross-request txn lease pins the floor until rollback, commit, or drop releases it.
  let rb_txn = enrolled.begin(None).await.unwrap();
  assert_eq!(rb_txn.get(b"k1", None).await.unwrap(), Some(b"v1".to_vec()));
  let v2_ts = put_val(&enrolled, b"k1", b"v2").await;
  let target_after_rb = v2_ts;
  let pinned_floor = env.advance_floor(1, m1, target_after_rb).await;
  assert!(pinned_floor <= rb_txn.start_ts());
  assert_eq!(rb_txn.get(b"k1", None).await.unwrap(), Some(b"v1".to_vec()));
  assert_eq!(
    rb_txn.batch_get(&[b"k1".as_slice()], None).await.unwrap(),
    vec![Some(b"v1".to_vec())]
  );
  assert_eq!(rb_txn.scan(&range, None).await.unwrap().len(), 1);
  let mut batch = KvBatch::with_capacity(1024, 64);
  let _ = rb_txn.scan_into(&range, &mut batch, None).await.unwrap();
  assert_eq!(batch.len(), 1);
  rb_txn.rollback().await.unwrap();
  let floor_after_rb = env.advance_floor(1, m1, target_after_rb).await;
  assert_eq!(floor_after_rb, target_after_rb);

  let commit_txn = enrolled.begin(None).await.unwrap();
  assert_eq!(
    commit_txn.get(b"k1", None).await.unwrap(),
    Some(b"v2".to_vec())
  );
  let v3_ts = put_val(&enrolled, b"k1", b"v3").await;
  let target_after_commit = v3_ts;
  assert!(env.advance_floor(1, m1, target_after_commit).await <= commit_txn.start_ts());
  let fence = enrolled.shard_fence(b"k1").unwrap();
  commit_txn.commit(&[fence], None).await.unwrap();
  assert_eq!(
    env.advance_floor(1, m1, target_after_commit).await,
    target_after_commit
  );

  let drop_txn = enrolled.begin(None).await.unwrap();
  assert_eq!(
    drop_txn.get(b"k1", None).await.unwrap(),
    Some(b"v3".to_vec())
  );
  let v4_ts = put_val(&enrolled, b"k1", b"v4").await;
  let target_after_drop = v4_ts;
  assert!(env.advance_floor(1, m1, target_after_drop).await <= drop_txn.start_ts());
  let drop_start = drop_txn.start_ts();
  drop(drop_txn);
  let mut released_after_drop = false;
  for _ in 0..50 {
    sleep(Duration::from_millis(20)).await;
    if env.advance_floor(1, m1, target_after_drop).await == target_after_drop {
      released_after_drop = true;
      break;
    }
  }
  assert!(
    released_after_drop,
    "dropped txn lease did not release above {drop_start:?}"
  );

  // 3. Once the durable floor passes v1_ts, every read API rejects Some(v1_ts).
  assert_eq!(
    enrolled.get(b"k1", Some(v1_ts), None).await,
    Err(KvErr::SnapshotTooOld)
  );
  assert_eq!(
    enrolled.get_versioned(b"k1", Some(v1_ts), None).await,
    Err(KvErr::SnapshotTooOld)
  );
  assert_eq!(
    enrolled
      .batch_get(&[b"k1".as_slice()], Some(v1_ts), None)
      .await,
    Err(KvErr::SnapshotTooOld)
  );
  assert_eq!(
    enrolled.scan(&range, Some(v1_ts), None).await,
    Err(KvErr::SnapshotTooOld)
  );
  assert_eq!(
    enrolled
      .scan_into(&range, Some(v1_ts), &mut batch, None)
      .await,
    Err(KvErr::SnapshotTooOld)
  );
}
