//! Remote reads must revalidate ownership after storage I/O, even for an empty result.

#[path = "support/cluster.rs"]
mod cluster;
#[path = "support/dir.rs"]
mod dir;
#[path = "support/net.rs"]
mod net;
#[path = "support/roster.rs"]
mod roster;
#[path = "support/shard.rs"]
mod shard;

use core::cell::Cell;
use std::{
  error::Error,
  fs,
  pin::pin,
  rc::Rc,
  task::{Context, Waker},
  time::Duration,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, ERR_SNAPSHOT_TOO_OLD, KvLocalStore, KvRpcClient, KvRpcErr, KvRpcServer,
  ShardKvStore, decode_err, encode_err, map_kv_to_rpc_err, map_rpc_to_kv_err,
};
use anydb_kv_shard::{ShardLeaseClient, ShardMgr};
use anydb_mock_cluster::MemConsensusCluster;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cluster::{LeaseGrant, LeaseSpi, NodeRoleMask};
use anydb_spi_kv::{KeyRange, KvErr};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use cluster::{AutoPumpDriver, SharedWallClock};
use dir::next_test_dir;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_exec::yield_now;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;
use hio_trait::UdpDriver;
use hlc_clock::{HlcClock, HlcTs, WallClock};
use net::loopback;
use roster::install_test_roster;
use shard::make_shard_mgr;

const LOCAL: ShardId = ShardId(0);
const REMOTE: ShardId = ShardId(1);
const READER_TTL_MS: u64 = 30_000;

#[test]
fn ul1_25_expired_history_is_not_an_inline_retry() {
  let (code, msg) = encode_err(&map_kv_to_rpc_err(KvErr::SnapshotTooOld));
  assert_eq!(code, ERR_SNAPSHOT_TOO_OLD);
  let decoded = decode_err(code, &msg);
  assert_eq!(decoded, KvRpcErr::SnapshotTooOld);
  let err = map_rpc_to_kv_err(decoded, Epoch(1));
  assert_eq!(err, KvErr::SnapshotTooOld);
  assert_eq!(err.sqlstate(), "40001");
  assert!(!err.is_retryable());
  assert!(matches!(decode_err(u16::MAX, &msg), KvRpcErr::Internal(_)));
}

/// Advance only the remote lease clock on the first cold read after flush.
#[derive(Clone)]
struct ExpiringObj {
  inner: MemObjStore,
  now: Rc<Cell<u64>>,
  expire_at: Rc<Cell<Option<u64>>>,
}

impl ExpiringObj {
  async fn expire_if_armed(&self) {
    if let Some(deadline) = self.expire_at.take() {
      yield_now().await;
      self.now.set(deadline);
    }
  }
}

impl ObjStore for ExpiringObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.expire_if_armed().await;
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.expire_if_armed().await;
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for ExpiringObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.expire_if_armed().await;
    self.inner.get_stream(req, on_chunk).await
  }
}

#[derive(Clone, Copy)]
enum Read {
  Point,
  BeforeInsert,
  Forward,
  Reverse,
  Reacquire,
  Cursor,
}

/// Routable keys spread across the local and remote shards in ascending order.
struct Keys {
  left: Vec<u8>,
  middle: Vec<u8>,
  right: Vec<u8>,
}

/// Shared read-path state handed to each per-scenario helper.
struct ReadEnv<'a, D: UdpDriver, S, W: WallClock> {
  client: &'a Rc<KvRpcClient<D, S>>,
  coord: &'a ClusterTxnCoord<D, S, W>,
  keys: &'a Keys,
  now_ms: u64,
  before: HlcTs,
  snapshot: HlcTs,
}

async fn expire_during_read(kind: Read) -> Result<(), Box<dyn Error>> {
  let dir = next_test_dir("ul1-25");
  let now = Rc::new(Cell::new(10_000));
  let obj = ExpiringObj {
    inner: MemObjStore::new(),
    now: Rc::new(Cell::new(now.get())),
    expire_at: Rc::new(Cell::new(None)),
  };
  let local = Box::pin(make_shard_mgr(&dir, 1, obj.inner.clone(), Rc::clone(&now))).await;
  let remote = Box::pin(make_shard_mgr(&dir, 2, obj.clone(), Rc::clone(&obj.now))).await;
  let clock = Rc::new(HlcClock::new(SharedWallClock(Rc::clone(&now)), 500)?);
  let cluster = MemConsensusCluster::new(&[NodeId(1), NodeId(2), NodeId(3)]);
  let driver = |id| AutoPumpDriver {
    cluster: cluster.clone(),
    inner: cluster.driver(NodeId(id)).expect("consensus peer"),
  };
  let local_grant =
    Box::pin(ShardLeaseClient::new(Rc::clone(&local), driver(1)).acquire(LOCAL)).await?;
  let mut remote_lease = ShardLeaseClient::new(Rc::clone(&remote), driver(2));
  let remote_grant = Box::pin(remote_lease.acquire(REMOTE)).await?;
  install_test_roster(&local, LOCAL, local_grant.epoch, &[1]).await;
  install_test_roster(&remote, REMOTE, remote_grant.epoch, &[1]).await;
  let mut topo = TopoView::default();
  for grant in [local_grant, remote_grant] {
    let id = grant.owner;
    topo.join_member(
      id,
      1,
      single_endpoint_set(loopback(), NetClass::Private, PlaneMask::ALL)?,
      NodeRoleMask::DATA,
      DeadlineMs(id.0),
    )?;
    topo.activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))?;
    topo.set_shard_override_at_ver(
      grant.shard,
      OwnerOverride {
        owner: id,
        epoch: grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      topo.ver(),
    )?;
  }

  let bind = |id| {
    PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, id)).with_mode(PlainMode::Crc32c),
    )
  };
  let ep = bind(2)?;
  let addr = ep.local_addr()?;
  let server = KvRpcServer::new(
    ep,
    ShardKvStore::with_clock(Rc::clone(&remote), Rc::clone(&clock), Rc::clone(&obj.now)),
  );
  let task = spawn_local(async move {
    let _ = server.serve().await;
  });
  let ep = bind(1)?;
  let client: Rc<KvRpcClient<PlatDriver, _>> = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(1), 2, topo.clone())?,
    ShardKvStore::with_clock(local, Rc::clone(&clock), Rc::clone(&now)),
    Duration::from_secs(2),
    2,
  ));
  let peer = Box::pin(ep.connect(addr)).await?;
  client.add_peer(NodeId(2), RpcClient::new(peer));
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&clock), Rc::clone(&now));
  let routable = |prefix, shard| {
    (0..=u8::MAX)
      .map(|i| vec![prefix, i])
      .find(|k| {
        client
          .route_key(k, now.get())
          .is_ok_and(|route| route.shard == shard)
      })
      .expect("routable key")
  };
  let keys = Keys {
    left: routable(b'a', LOCAL),
    middle: routable(b'm', REMOTE),
    right: routable(b'z', LOCAL),
  };
  let before = clock.now()?;
  for k in [&keys.left, &keys.middle, &keys.right] {
    Box::pin(client.put(k.to_vec(), b"old".to_vec(), now.get())).await?;
  }
  let snapshot = clock.now()?;
  Box::pin(client.put(keys.middle.clone(), b"new".to_vec(), now.get())).await?;
  assert_eq!(Box::pin(coord.get_at(&keys.middle, before)).await?, None);
  assert_eq!(
    Box::pin(coord.get_at(&keys.middle, snapshot)).await?,
    Some(b"old".to_vec())
  );
  assert_eq!(
    Box::pin(client.get(&keys.middle, now.get())).await?,
    Some(b"new".to_vec())
  );
  let env = ReadEnv {
    client: &client,
    coord: &coord,
    keys: &keys,
    now_ms: now.get(),
    before,
    snapshot,
  };

  if matches!(kind, Read::Cursor) {
    Box::pin(cursor_snapshot_pages(
      &env,
      &remote,
      &mut remote_lease,
      remote_grant,
      &mut topo,
    ))
    .await?;
    task.abort();
    fs::remove_dir_all(dir)?;
    return Ok(());
  }
  let reverse = matches!(kind, Read::Reverse);
  let mut range = KeyRange::forward(Vec::new(), Vec::new(), 1);
  range.reverse = reverse;
  let (first, more) = Box::pin(coord.scan_page(&range, snapshot, None)).await?;
  assert!(more);
  assert_eq!(first.len(), 1);
  assert_eq!(
    &first[0].key,
    if reverse { &keys.right } else { &keys.left }
  );
  if reverse {
    range.end = keys.right.clone();
  } else {
    range.start = keys.left.clone();
    range.start.push(0);
  }
  range.limit = 2;
  let (second, more) = Box::pin(coord.scan_page(&range, snapshot, None)).await?;
  assert_eq!(second.len(), 2);
  assert_eq!(second[0].key, keys.middle);
  assert_eq!(second[0].val, b"old");
  assert!(!more);
  let latest = Box::pin(client.scan(&keys.middle, b"n", reverse, 3, now.get())).await?;
  assert_eq!(latest.len(), 1);
  assert_eq!(latest[0].val, b"new");

  assert!(
    Box::pin(remote.engine_live(REMOTE)?.flush())
      .await?
      .is_some()
  );
  if matches!(kind, Read::Reacquire) {
    Box::pin(reacquire_epoch_reads(
      &env,
      &remote,
      &mut remote_lease,
      remote_grant,
      &range,
    ))
    .await?;
    task.abort();
    fs::remove_dir_all(dir)?;
    return Ok(());
  }
  Box::pin(expired_read_errors(&env, &obj, remote_grant, &range, kind)).await?;
  task.abort();
  fs::remove_dir_all(dir)?;
  Ok(())
}

/// Polls both scan directions over the remote shard, then rejects late or displaced pages.
async fn cursor_snapshot_pages<D, S, W, L>(
  env: &ReadEnv<'_, D, S, W>,
  remote: &ShardMgr<ExpiringObj, PlatDriver>,
  remote_lease: &mut L,
  remote_grant: LeaseGrant,
  topo: &mut TopoView,
) -> Result<(), Box<dyn Error>>
where
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  L: LeaseSpi,
{
  let scan = KeyRange::forward(Vec::new(), Vec::new(), 1);
  // Unleased historical cursors fail closed because they carry no reader lease.
  assert!(matches!(
    env.coord.scan_cursor(scan.clone(), env.snapshot, None),
    Err(KvRpcErr::SnapshotTooOld)
  ));
  let mut reader = env.coord.open_reader(env.snapshot, READER_TTL_MS)?;
  for reverse in [false, true] {
    let mut cursor = reader.scan_cursor(
      KeyRange {
        reverse,
        ..scan.clone()
      },
      None,
    )?;
    let expected = if reverse {
      [&env.keys.right, &env.keys.middle, &env.keys.left]
    } else {
      [&env.keys.left, &env.keys.middle, &env.keys.right]
    };
    for (idx, key) in expected.into_iter().enumerate() {
      let (page, more) = Box::pin(cursor.next_page()).await?;
      assert_eq!(page.len(), 1);
      assert_eq!(&page[0].key, key);
      assert_eq!(page[0].val, b"old");
      assert_eq!(more, idx != 2);
      yield_now().await;
    }
    let calls = env.client.remote_rpc_cnt();
    assert_eq!(Box::pin(cursor.next_page()).await?, (Vec::new(), false));
    assert_eq!(env.client.remote_rpc_cnt(), calls);
  }
  Box::pin(reader.release()).await?;

  // Dropping a polled page cannot turn its delayed reply into a new first page.
  let mut canceled_reader = env.coord.open_reader(env.snapshot, READER_TTL_MS)?;
  let mut canceled = canceled_reader.scan_cursor(scan.clone(), None)?;
  assert!(Box::pin(canceled.next_page()).await?.1);
  {
    let mut pending = pin!(canceled.next_page());
    assert!(
      pending
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
  }
  let calls = env.client.remote_rpc_cnt();
  assert_eq!(
    Box::pin(canceled.next_page()).await.unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  assert_eq!(env.client.remote_rpc_cnt(), calls);
  drop(canceled);
  Box::pin(canceled_reader.release()).await?;

  // A transient StaleEpoch hint can change the serving epoch without a topology delta.
  let mut displaced_reader = env.coord.open_reader(env.snapshot, READER_TTL_MS)?;
  let mut displaced = displaced_reader.scan_cursor(scan.clone(), None)?;
  assert!(Box::pin(displaced.next_page()).await?.1);
  Box::pin(remote_lease.revoke(remote_grant)).await?;
  let new_grant = Box::pin(remote_lease.acquire(REMOTE)).await?;
  assert!(new_grant.epoch > remote_grant.epoch);
  install_test_roster(remote, REMOTE, new_grant.epoch, &[1]).await;
  let calls = env.client.remote_rpc_cnt();
  assert_eq!(
    Box::pin(displaced.next_page()).await.unwrap_err(),
    KvRpcErr::StaleEpoch {
      shard: REMOTE,
      expected: new_grant.epoch,
      hint_owner: Some(new_grant.owner),
    }
  );
  assert_eq!(env.client.remote_rpc_cnt(), calls + 1);
  assert_eq!(
    Box::pin(displaced.next_page()).await.unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  assert_eq!(env.client.remote_rpc_cnt(), calls + 1);
  drop(displaced);
  drop(displaced_reader);

  // A new cursor can bind the fresh hint. Reject an otherwise valid late reply
  // if the original route set changes before the complete page is delivered.
  let mut late_reader = env.coord.open_reader(env.snapshot, READER_TTL_MS)?;
  let mut late = late_reader.scan_cursor(scan, None)?;
  assert!(Box::pin(late.next_page()).await?.1);
  {
    let mut pending = pin!(late.next_page());
    assert!(
      pending
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
        .is_pending()
    );
    let delta = topo.set_shard_override_at_ver(
      REMOTE,
      OwnerOverride {
        owner: new_grant.owner,
        epoch: new_grant.epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
      topo.ver(),
    )?;
    assert!(env.client.apply_delta(&delta)?);
    assert_eq!(pending.await.unwrap_err(), KvRpcErr::SnapshotTooOld);
  }
  assert_eq!(
    Box::pin(late.next_page()).await.unwrap_err(),
    KvRpcErr::SnapshotTooOld
  );
  drop(late);
  Box::pin(late_reader.release()).await?;
  assert_eq!(
    Box::pin(env.coord.get_at(&env.keys.middle, env.snapshot)).await?,
    Some(b"old".to_vec())
  );
  Ok(())
}

/// Keeps the router on the old epoch and verifies every read reacquires a fresh hint.
async fn reacquire_epoch_reads<D, S, W, L>(
  env: &ReadEnv<'_, D, S, W>,
  remote: &ShardMgr<ExpiringObj, PlatDriver>,
  remote_lease: &mut L,
  remote_grant: LeaseGrant,
  range: &KeyRange,
) -> Result<(), Box<dyn Error>>
where
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  L: LeaseSpi,
{
  Box::pin(remote_lease.revoke(remote_grant)).await?;
  let next = Box::pin(remote_lease.acquire(REMOTE)).await?;
  assert!(next.epoch > remote_grant.epoch);
  install_test_roster(remote, REMOTE, next.epoch, &[1]).await;
  // Keep the router on the old epoch. Each independent read has to obtain
  // a fresh hint, retry admission and retain both coordinates of the snapshot.
  let calls = env.client.remote_rpc_cnt();
  assert_eq!(
    Box::pin(env.coord.get_at(&env.keys.middle, env.snapshot)).await?,
    Some(b"old".to_vec())
  );
  assert_eq!(env.client.remote_rpc_cnt(), calls + 4);
  let mut range = KeyRange::clone(range);
  for reverse in [false, true] {
    range.reverse = reverse;
    let (page, more) = Box::pin(env.coord.scan_page(&range, env.snapshot, None)).await?;
    assert_eq!(page.len(), 2);
    let pos = usize::from(reverse);
    assert_eq!(page[pos].key, env.keys.middle);
    assert_eq!(page[pos].val, b"old");
    assert!(!more);
  }
  assert_eq!(env.client.remote_rpc_cnt(), calls + 12);
  assert_eq!(
    Box::pin(env.client.get(&env.keys.middle, env.now_ms)).await?,
    Some(b"new".to_vec())
  );
  let latest = Box::pin(
    env
      .client
      .scan(&env.keys.middle, b"n", false, 1, env.now_ms),
  )
  .await?;
  assert_eq!(latest[0].val, b"new");
  Ok(())
}

/// Expires the remote lease mid-read and checks the stale-owner rejection path.
async fn expired_read_errors<D, S, W>(
  env: &ReadEnv<'_, D, S, W>,
  obj: &ExpiringObj,
  remote_grant: LeaseGrant,
  range: &KeyRange,
  kind: Read,
) -> Result<(), Box<dyn Error>>
where
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
{
  let calls = env.client.remote_rpc_cnt();
  obj.expire_at.set(Some(remote_grant.expire_ms.0));
  let err = match kind {
    Read::Reacquire | Read::Cursor => unreachable!(),
    Read::Point => Box::pin(env.coord.get_at(&env.keys.middle, env.snapshot))
      .await
      .unwrap_err(),
    Read::BeforeInsert => Box::pin(env.coord.get_at(&env.keys.middle, env.before))
      .await
      .unwrap_err(),
    Read::Forward | Read::Reverse => Box::pin(env.coord.scan_page(range, env.snapshot, None))
      .await
      .unwrap_err(),
  };
  assert_eq!(err, KvRpcErr::NotHeld(REMOTE));
  assert_eq!(obj.expire_at.get(), None, "read must reach cold storage");
  assert_eq!(env.client.remote_rpc_cnt(), calls + 3);
  // The local shard still has a row. A failed peer must invalidate the entire page.
  assert_eq!(
    Box::pin(env.coord.scan_page(range, env.snapshot, None))
      .await
      .unwrap_err(),
    KvRpcErr::NotHeld(REMOTE)
  );
  Ok(())
}

#[hio::test]
async fn ul1_25_expiry_rejects_point_hit() -> Result<(), Box<dyn Error>> {
  Box::pin(expire_during_read(Read::Point)).await
}

#[hio::test]
async fn ul1_25_expiry_rejects_point_miss() -> Result<(), Box<dyn Error>> {
  Box::pin(expire_during_read(Read::BeforeInsert)).await
}

#[hio::test]
async fn ul1_25_expiry_rejects_forward_page() -> Result<(), Box<dyn Error>> {
  Box::pin(expire_during_read(Read::Forward)).await
}

#[hio::test]
async fn ul1_25_expiry_rejects_reverse_page() -> Result<(), Box<dyn Error>> {
  Box::pin(expire_during_read(Read::Reverse)).await
}

#[hio::test]
async fn ul1_25_epoch_retry_preserves_history_in_both_directions() -> Result<(), Box<dyn Error>> {
  Box::pin(expire_during_read(Read::Reacquire)).await
}

#[hio::test]
async fn ul1_25_cursor_preserves_snapshot_and_rejects_late_or_displaced_pages()
-> Result<(), Box<dyn Error>> {
  Box::pin(expire_during_read(Read::Cursor)).await
}
