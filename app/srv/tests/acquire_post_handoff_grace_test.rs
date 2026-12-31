#![cfg(feature = "role-kv")]

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll},
  time::Duration,
};
use std::{
  env, error, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::{HybridCache, open_region_cache};
use anydb_kv_shard::{HotCfg, LeaseAuthority, RemoteLeaseClient, ShardAuthView, ShardMgr};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverResult, LeaseGrant};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use anydb_srv::server::node_kv::{AcquireErr, AcquireLeaseOpts, acquire_lease_bounded};
use hio::{PlatDriver, Runtime, time::sleep, try_current_driver};
use hio_buf::io_align;
use hio_cache::RegionCfg;

type TestResult = Result<(), Box<dyn error::Error>>;

struct PendingForever;

impl Future for PendingForever {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Pending
  }
}

#[derive(Clone, Copy)]
enum FenceBehavior {
  Immediate,
  Delay(Duration),
  Hang,
}

#[derive(Clone)]
struct SlowFenceObj {
  inner: MemObjStore,
  behavior: Rc<Cell<FenceBehavior>>,
}

impl SlowFenceObj {
  fn new(behavior: FenceBehavior) -> Self {
    Self {
      inner: MemObjStore::new(),
      behavior: Rc::new(Cell::new(behavior)),
    }
  }
}

impl ObjStreamStore for SlowFenceObj {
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
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for SlowFenceObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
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
    match self.behavior.get() {
      FenceBehavior::Immediate => {}
      FenceBehavior::Delay(dur) => sleep(dur).await,
      FenceBehavior::Hang => PendingForever.await,
    }
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Default)]
struct CountingAuthState {
  hang_begin_handoff: bool,
  next_epoch: u64,
  begin_calls: u64,
  publish_calls: u64,
}

#[derive(Clone)]
struct CountingAuth {
  state: Rc<RefCell<CountingAuthState>>,
}

impl CountingAuth {
  fn new(hang_begin_handoff: bool) -> (Self, Rc<RefCell<CountingAuthState>>) {
    let state = Rc::new(RefCell::new(CountingAuthState {
      hang_begin_handoff,
      ..CountingAuthState::default()
    }));
    (
      Self {
        state: Rc::clone(&state),
      },
      state,
    )
  }
}

impl LeaseAuthority for CountingAuth {
  async fn begin_handoff(&mut self, shard: ShardId, owner: NodeId) -> DriverResult<LeaseGrant> {
    let hang = {
      let mut st = self.state.borrow_mut();
      st.begin_calls = st.begin_calls.saturating_add(1);
      st.hang_begin_handoff
    };
    if hang {
      PendingForever.await;
    }
    let mut st = self.state.borrow_mut();
    st.next_epoch = st.next_epoch.saturating_add(1);
    Ok(LeaseGrant {
      shard,
      owner,
      epoch: Epoch::new(st.next_epoch),
      expire_ms: DeadlineMs(0),
    })
  }

  async fn publish(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    let mut st = self.state.borrow_mut();
    st.publish_calls = st.publish_calls.saturating_add(1);
    Ok(LeaseGrant {
      shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(ttl_ms),
    })
  }

  async fn renew(
    &mut self,
    grant_shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    _prev_gen: u64,
    ttl_ms: u64,
  ) -> DriverResult<LeaseGrant> {
    Ok(LeaseGrant {
      shard: grant_shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(ttl_ms),
    })
  }

  async fn revoke(
    &mut self,
    _shard: ShardId,
    _owner: NodeId,
    _epoch: Epoch,
    _seq: u64,
  ) -> DriverResult<()> {
    Ok(())
  }

  async fn sync_view(&self, _shard: ShardId) -> DriverResult<Option<(ShardAuthView, u64)>> {
    Ok(None)
  }
}

async fn make_mgr(
  tag: &str,
  obj: SlowFenceObj,
  clock_ms: Rc<Cell<u64>>,
) -> Result<(PathBuf, Rc<ShardMgr<SlowFenceObj, PlatDriver>>), Box<dyn error::Error>> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-post-handoff-{tag}-{}-{nonce}",
    process::id()
  ));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  let driver = try_current_driver().ok_or("active hio driver")?;
  let disk = open_region_cache(driver, RegionCfg::new(&dir, 2, 4 * io_align() as u64)).await?;
  let cache = HybridCache::new(512 * 1024, disk);
  let mgr = Rc::new(
    ShardMgr::new(NodeId::new(1), 5_000, obj, cache, HotCfg::default())?.with_clock_ms(clock_ms),
  );
  Ok((dir, mgr))
}

#[test]
fn post_handoff_grace_avoids_epoch_thrash_and_reports_stalled_stage() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let shard = ShardId::new(7);
    let self_node = NodeId::new(1);
    let stop = Shutdown::new();

    // 1. Slow open_shard_engine (> 80ms initial budget, < 640ms grace) completes on Epoch(1).
    let clock1 = Rc::new(Cell::new(1_000));
    let (dir1, mgr1) = make_mgr(
      "slow-open",
      SlowFenceObj::new(FenceBehavior::Delay(Duration::from_millis(200))),
      clock1,
    )
    .await?;
    let (auth1, st1) = CountingAuth::new(false);
    let mut client1 = RemoteLeaseClient::new(Rc::clone(&mgr1), auth1);
    let grant = acquire_lease_bounded(
      &mut client1,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_millis(80),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((self_node, 1_u64))) },
    )
    .await?;
    if grant.epoch != Epoch::new(1)
      || st1.borrow().begin_calls != 1
      || st1.borrow().publish_calls != 1
    {
      return Err("expected single-epoch completion without thrashing".into());
    }
    let _ = fs::remove_dir_all(&dir1);

    // 2. Hung open_shard_engine (> initial + grace) times out with open_shard_engine stage detail.
    let clock2 = Rc::new(Cell::new(1_000));
    let (dir2, mgr2) =
      make_mgr("hung-open", SlowFenceObj::new(FenceBehavior::Hang), clock2).await?;
    let (auth2, st2) = CountingAuth::new(false);
    let mut client2 = RemoteLeaseClient::new(Rc::clone(&mgr2), auth2);
    let err_open = acquire_lease_bounded(
      &mut client2,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_millis(50),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((self_node, 1_u64))) },
    )
    .await
    .err()
    .ok_or("expected open_shard_engine timeout")?;
    let AcquireErr::Unavailable { detail, .. } = &err_open else {
      return Err(format!("expected Unavailable on hung open, got {err_open:?}").into());
    };
    if !detail.contains("open_shard_engine (epoch=1)") || st2.borrow().begin_calls != 1 {
      return Err(format!("unexpected hung open detail={detail:?}").into());
    }
    let _ = fs::remove_dir_all(&dir2);

    // 3. Hung begin_handoff does not extend post-handoff grace and reports begin_handoff stage.
    let clock3 = Rc::new(Cell::new(1_000));
    let (dir3, mgr3) = make_mgr(
      "hung-handoff",
      SlowFenceObj::new(FenceBehavior::Immediate),
      clock3,
    )
    .await?;
    let (auth3, st3) = CountingAuth::new(true);
    let mut client3 = RemoteLeaseClient::new(Rc::clone(&mgr3), auth3);
    let started = Instant::now();
    let err_handoff = acquire_lease_bounded(
      &mut client3,
      AcquireLeaseOpts {
        shard,
        self_node,
        budget: Duration::from_millis(80),
        retry_quorum: true,
      },
      &stop,
      |_| async move { Ok(Some((self_node, 1_u64))) },
    )
    .await
    .err()
    .ok_or("expected begin_handoff timeout")?;
    let elapsed = started.elapsed();
    let AcquireErr::Unavailable { detail, .. } = &err_handoff else {
      return Err(format!("expected Unavailable on hung handoff, got {err_handoff:?}").into());
    };
    if elapsed >= Duration::from_millis(300)
      || !detail.contains("begin_handoff")
      || st3.borrow().begin_calls != 1
    {
      return Err(
        format!("unexpected handoff timeout elapsed={elapsed:?} detail={detail:?}").into(),
      );
    }
    let _ = fs::remove_dir_all(&dir3);

    Ok(())
  }))
}
