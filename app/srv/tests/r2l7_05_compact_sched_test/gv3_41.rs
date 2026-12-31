//! GV3_41 regression coverage for bounded backoff on active compaction jobs without progress.

use core::{cell::Cell, future::Future, time::Duration};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_shard::{HotCfg, RemoteLeaseClient, ShardMgr};
use anydb_net::Shutdown;
use anydb_spi_cluster::LeaseSpi;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStreamStore, PutCond,
  RangeSpec, ReadPage, ReadPageReq, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::NodeId;
use anydb_srv::{
  config::{self, CompactDirCfg, FileCfg},
  server::node_kv::{
    ShardCompactPolicy, drive_held_shard_compaction_once, spawn_shard_compact_loop,
  },
};
use hio::time::sleep;

use super::{gv1_47::SimpleLeaseAuth, *};

/// Wrapper that counts coordinator polls via the per-round SST floor GET and all list scans.
#[derive(Clone, Default)]
struct PollCountingObj {
  inner: MemObjStore,
  poll_cnt: Rc<Cell<usize>>,
  list_page_cnt: Rc<Cell<usize>>,
}

impl PollCountingObj {
  fn reset(&self) {
    self.poll_cnt.set(0);
    self.list_page_cnt.set(0);
  }
}

impl ObjStore for PollCountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    // Each coordinator round resolves the SST floor with one next_sst_id GET.
    if key.as_str().ends_with("/next_sst_id") {
      self.poll_cnt.set(self.poll_cnt.get() + 1);
    }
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
    self.list_page_cnt.set(self.list_page_cnt.get() + 1);
    self.inner.list_page(req).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for PollCountingObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>>(
    &self,
    init: StreamPutInit,
    next_chunk: F,
  ) -> ObjResult<ObjMeta> {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>>(
    &self,
    req: StreamGetReq,
    on_chunk: F,
  ) -> ObjResult<u64> {
    self.inner.get_stream(req, on_chunk).await
  }
}

fn wall_now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX))
}

#[test]
fn gv3_41_running_job_without_progress_keeps_bounded_backoff() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = PollCountingObj::default();
    let clock = Rc::new(Cell::new(10_000_u64));
    let mgr: Rc<ShardMgr<PollCountingObj, hio::PlatDriver, PassThroughCache>> = Rc::new(
      ShardMgr::new_with_cache(
        NodeId(1),
        60_000,
        obj.clone(),
        PassThroughCache,
        HotCfg::default(),
      )?
      .with_clock_ms(Rc::clone(&clock)),
    );
    let auth = SimpleLeaseAuth::new(Rc::clone(&clock));
    let mut client = RemoteLeaseClient::new(Rc::clone(&mgr), auth);
    let shard_id = ShardId(341);
    let _ = client.acquire(shard_id).await?;

    let engine = mgr.engine_live(shard_id)?;
    for idx in 0..4_u8 {
      engine.put(vec![b'k', idx], vec![b'v', idx]).await?;
      if engine.flush().await?.is_none() {
        return Err("missing flushed L0 SST".into());
      }
    }

    let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
    let mut cfg = config::build_cfg(&matches, FileCfg::default())?;
    cfg.node.compact_poll_ms = 10;
    cfg.dir_services.compact = Some(
      CompactDirCfg {
        poll_ms: Some(10),
        lease_timeout_ms: Some(120_000),
        ..CompactDirCfg::default()
      }
      .resolve()?,
    );
    let policy = ShardCompactPolicy::from_cfg(&cfg);
    assert_eq!(policy.poll_ms, 10);

    let now_ms = wall_now_ms();
    let scheduled = drive_held_shard_compaction_once(&obj, &mgr, shard_id, policy, now_ms)
      .await?
      .ok_or("expected a coordinator round for the held shard")?;
    assert!(scheduled.scheduled_job, "unexpected report: {scheduled:?}");
    assert!(
      obj.poll_cnt.get() > 0,
      "coordinator round must resolve the SST floor before polling"
    );

    let scope = scope_for_shard(shard_id);
    let store = CompactionsStore::new(obj.clone(), scope.as_str())
      .with_shard(shard_id)
      .with_epoch(Epoch(1));
    let claimed = store
      .claim_job("gv3-41-stalled", now_ms)
      .await?
      .ok_or("expected a claimed compaction job")?;
    assert_eq!(claimed.state, CompactionJobState::Running);

    obj.reset();
    let stop = Shutdown::new();
    let handle = spawn_shard_compact_loop(&cfg, obj.clone(), Rc::clone(&mgr), &stop)?;
    sleep(Duration::from_secs(10)).await;
    stop.trigger();
    let _ = handle.await;

    let polls = obj.poll_cnt.get();
    let pages = obj.list_page_cnt.get();
    assert!(
      polls <= 15,
      "coordinator polled {polls} times in 10s; expected <= 15"
    );
    assert!(
      pages <= 15,
      "coordinator listed {pages} pages in 10s; expected <= 15"
    );
    let latest = store.load_latest().await?;
    assert!(
      latest.job_li.iter().any(|job| {
        job.state == CompactionJobState::Running
          && job.worker_id.as_deref() == Some("gv3-41-stalled")
      }),
      "running job should stay claimed without progress: {:?}",
      latest.job_li
    );
    Ok(())
  }))
}
