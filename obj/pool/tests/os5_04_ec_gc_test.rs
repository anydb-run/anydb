//! Acceptance tests for OS5_04: persistent `sys/pool/gc/` EC shard reclamation across
//! overwrites, deletes, pack compaction, CAS failure orphans, and offline-drive retries.

use std::{
  cell::{Cell, RefCell},
  error::Error as StdError,
  future::{Future, poll_fn, ready},
  rc::Rc,
  task::{Poll, Waker},
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, ExtentKeyCodec, GcPassBudget,
  GcPassStats, MIN_PACKED_ITEM_BYTES, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{Runtime, join, spawn_local, time::sleep, yield_now};
use ihash::hash64;

async fn sweep_at_grace<B: ObjStore + Clone, M: ObjStore + Clone>(
  cluster: &PoolCluster<B, M>,
  limit: usize,
) -> TestResult<GcPassStats> {
  let t0 = Instant::now();
  let _ = cluster.run_gc_pass_at(t0, limit).await?;
  Ok(
    cluster
      .run_gc_pass_at(t0 + Duration::from_secs(60), limit)
      .await?,
  )
}

async fn sweep_bounded_at_grace<B: ObjStore + Clone, M: ObjStore + Clone>(
  cluster: &PoolCluster<B, M>,
  budget: GcPassBudget,
) -> TestResult<anydb_obj_pool::GcBoundedOutcome> {
  let t0 = Instant::now();
  let _ = cluster.run_gc_pass_bounded_at(t0, budget).await?;
  Ok(
    cluster
      .run_gc_pass_bounded_at(t0 + Duration::from_secs(86_400), budget)
      .await?,
  )
}

fn make_4_plus_2_pool<B: ObjStore + Clone>(drives: &[B], stripe_byte: u32) -> PoolCfg<B> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("gc-d{i}"), d.clone()))
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, stripe_byte).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

async fn count_drive_shards_for_key(drive: &MemObjStore, key_fragment: &str) -> usize {
  let req = ListPageReq::prefix("e/", 1024);
  let items = drive.list_page(&req).await.unwrap().item_li;
  if key_fragment.is_empty() {
    return items.len();
  }
  let target_hash = hash64(key_fragment.as_bytes());
  items
    .iter()
    .filter(|m| {
      ExtentKeyCodec::decode_shard_key(m.key.as_str())
        .is_some_and(|(ext, ..)| ext.obj_hash == target_hash)
    })
    .count()
}

fn drives6() -> Vec<MemObjStore> {
  (0..6).map(|_| MemObjStore::new()).collect()
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn raw_over() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

#[derive(Default)]
struct Gate {
  done: Cell<bool>,
  waker: RefCell<Option<Waker>>,
}

impl Gate {
  fn signal(&self) {
    self.done.set(true);
    if let Some(w) = self.waker.borrow_mut().take() {
      w.wake();
    }
  }
  async fn wait(&self) {
    poll_fn(|cx| {
      if self.done.get() {
        Poll::Ready(())
      } else {
        *self.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }
}

async fn assert_shards(drives: &[MemObjStore], key_fragment: &str, want: usize) {
  for drv in drives {
    assert_eq!(count_drive_shards_for_key(drv, key_fragment).await, want);
  }
}

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn block_res<F: Future<Output = TestResult>>(f: F) {
  Runtime::new().unwrap().block_on(Box::pin(f)).unwrap();
}

fn k(s: &str) -> ObjKey {
  ObjKey::parse(s).unwrap()
}

fn late_ms() -> Instant {
  Instant::now() + Duration::from_secs(60)
}

fn stats_tup(s: &GcPassStats) -> (usize, usize, usize) {
  (s.reclaimed_intents, s.deleted_shards, s.retry_later)
}

fn ms(n: u64) -> Duration {
  Duration::from_millis(n)
}

fn is_not_found<T>(res: &Result<T, PoolErr>) -> bool {
  matches!(res, Err(PoolErr::Obj(ObjErr::NotFound)))
}

fn is_obj_nf<T>(res: &ObjResult<T>) -> bool {
  matches!(res, Err(ObjErr::NotFound))
}

async fn prefix_cnt(meta: &MemObjStore, prefix: &str) -> TestResult<usize> {
  let req = ListPageReq::prefix(prefix, 256);
  Ok(meta.list_page(&req).await?.item_li.len())
}

async fn open_4p2<B: ObjStore + Clone, M: ObjStore + Clone>(
  meta: M,
  drives: &[B],
  grace: Duration,
) -> TestResult<PoolCluster<B, M>> {
  let cfg = ClusterCfg {
    gc_grace: grace,
    ..ClusterCfg::default()
  };
  Ok(PoolCluster::open(meta, cfg, vec![make_4_plus_2_pool(drives, 4096)]).await?)
}

async fn open_default<B: ObjStore + Clone, M: ObjStore + Clone>(
  meta: M,
  drives: &[B],
) -> TestResult<PoolCluster<B, M>> {
  open_4p2(meta, drives, ClusterCfg::default().gc_grace).await
}

#[test]
fn os5_04_gc_reclaims_overwrite_delete_and_compacted_pack_shards_across_4_plus_2() {
  block_res(async {
    let (meta, drives) = (MemObjStore::new(), drives6());
    let cluster = open_4p2(meta.clone(), &drives, ms(30)).await?;
    let live_key = k("os5_04/live");
    let live_data = vec![0x7C_u8; 24 * 1024];
    cluster.put_ec(&live_key, &live_data, raw_absent()).await?;

    let doomed_key = k("os5_04/doomed");
    let v1 = vec![0x11_u8; 20 * 1024];
    let v2 = vec![0x22_u8; 20 * 1024];
    cluster.put_ec(&doomed_key, &v1, raw_absent()).await?;
    cluster.put_ec(&doomed_key, &v2, raw_over()).await?;
    assert!(cluster.delete_ec(&doomed_key).await?);

    let old_pack_key = k("os5_04/pack_old");
    let new_pack_key = k("os5_04/pack_new");
    let needle_1 = vec![0xA1_u8; MIN_PACKED_ITEM_BYTES];
    let needle_2 = vec![0xB2_u8; MIN_PACKED_ITEM_BYTES];
    cluster
      .put_ec_packed_batch(
        &old_pack_key,
        1,
        &[(10, &needle_1), (20, &needle_2)],
        PutCond::if_absent(),
      )
      .await?;
    assert!(
      cluster
        .compact_packed_volume(&old_pack_key, &new_pack_key, 2, &[20], PutCond::if_absent())
        .await?
        .is_some()
    );

    let early = cluster.run_gc_pass(64).await?;
    assert_eq!(early.reclaimed_intents, 0);
    assert!(early.deferred_grace >= 1);
    assert_shards(&drives, "os5_04/doomed", 2).await;
    assert_shards(&drives, "os5_04/pack_old", 1).await;

    sleep(ms(120)).await;
    let swept = cluster.run_gc_pass(64).await?;
    assert_eq!(stats_tup(&swept), (3, 18, 0));

    assert_shards(&drives, "os5_04/doomed", 0).await;
    assert_shards(&drives, "os5_04/pack_old", 0).await;
    assert_shards(&drives, "os5_04/live", 1).await;
    assert_shards(&drives, "os5_04/pack_new", 1).await;
    assert_eq!(prefix_cnt(&meta, "sys/pool/gc/").await?, 0);
    assert_eq!(cluster.get_ec(&live_key).await?, live_data);
    let got = cluster.get_ec_packed_needle(&new_pack_key, 20).await?;
    assert_eq!(got, needle_2);
    Ok(())
  });
}

#[derive(Clone, Copy)]
enum Reply {
  Lost,
  Exists,
  Conflict,
  Stale,
}

impl Reply {
  fn error(self) -> ObjErr {
    match self {
      Self::Lost => ObjErr::Backend("lost catalog reply".into()),
      Self::Exists => ObjErr::AlreadyExists,
      Self::Conflict => ObjErr::VersionConflict {
        expected: 0,
        actual: 1,
      },
      Self::Stale => ObjErr::StaleEpoch {
        expected: Epoch(2),
        actual: Epoch(1),
      },
    }
  }
}

#[derive(Clone, Copy)]
enum Fault {
  Yield,
  AfterPublish { reply: Reply, unreadable: bool },
  RejectGc,
  LostShardAck,
}

#[derive(Clone)]
struct FaultStore {
  inner: MemObjStore,
  fault: Fault,
}

impl ObjStore for FaultStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self.fault {
      Fault::Yield => yield_now().await,
      Fault::RejectGc if key.as_str().starts_with("sys/pool/gc/") => {
        return Err(ObjErr::Backend("GC unavailable".into()));
      }
      Fault::AfterPublish { reply, .. } if key.as_str().starts_with("sys/pool/obj/") => {
        self.inner.put(key, data, cond).await?;
        return Err(reply.error());
      }
      Fault::LostShardAck => {
        self.inner.put(key, data, cond).await?;
        return Err(ObjErr::Backend("lost shard reply".into()));
      }
      _ => {}
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let obj = self.inner.get(key).await?;
    if matches!(
      self.fault,
      Fault::AfterPublish {
        unreadable: true,
        ..
      }
    ) && key.as_str().starts_with("sys/pool/obj/")
    {
      return Err(ObjErr::Backend("catalog unavailable".into()));
    }
    Ok(obj)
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
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn day_later() -> Instant {
  Instant::now() + Duration::from_secs(86_400)
}

fn fault_store(inner: &MemObjStore, fault: Fault) -> FaultStore {
  FaultStore {
    inner: inner.clone(),
    fault,
  }
}

fn fault_drives(drives: &[MemObjStore], fault: Fault) -> Vec<FaultStore> {
  drives.iter().map(|d| fault_store(d, fault)).collect()
}

async fn meta_cnts(meta: &MemObjStore) -> TestResult<(usize, usize, usize)> {
  Ok((
    prefix_cnt(meta, "sys/pool/obj/").await?,
    prefix_cnt(meta, "sys/pool/handoff/").await?,
    prefix_cnt(meta, "sys/pool/gc/").await?,
  ))
}

#[test]
fn os5_04_gc_reclaims_cas_conflict_orphans_and_retries_offline_drive() {
  block_res(async {
    // Concurrent IfAbsent writers race catalog CAS: winner commits; loser records orphan GC intent.
    let (meta, drives) = (MemObjStore::new(), drives6());
    let cluster = open_default(meta.clone(), &fault_drives(&drives, Fault::Yield)).await?;

    let key = k("os5_04/cas-orphan");
    let (data_a, data_b) = (vec![0x33_u8; 20 * 1024], vec![0x44_u8; 20 * 1024]);
    let (ca, cb, ka, kb, da, db) = (
      cluster.clone(),
      cluster.clone(),
      key.clone(),
      key.clone(),
      data_a.clone(),
      data_b.clone(),
    );
    let ta = spawn_local(async move { ca.put_ec(&ka, &da, raw_absent()).await });
    let tb = spawn_local(async move { cb.put_ec(&kb, &db, raw_absent()).await });
    let (ra, rb) = join(ta, tb).await;
    let orig_data = match (ra.unwrap(), rb.unwrap()) {
      (Ok(_), Err(PoolErr::Obj(ObjErr::AlreadyExists))) => data_a,
      (Err(PoolErr::Obj(ObjErr::AlreadyExists)), Ok(_)) => data_b,
      other => panic!("expected one winner and one AlreadyExists loser, got {other:?}"),
    };

    assert_shards(&drives, "os5_04/cas-orphan", 2).await;
    let cas_gc = cluster.run_gc_pass(64).await?;
    assert_eq!((cas_gc.reclaimed_intents, cas_gc.deleted_shards), (1, 6));
    assert_shards(&drives, "os5_04/cas-orphan", 1).await;
    assert_eq!(cluster.get_ec(&key).await?, orig_data);

    // Delete live object while drive 5 is offline -> online drives clean up, intent retries later.
    assert!(cluster.delete_ec(&key).await?);
    assert!(cluster.set_drive_online("gc-d5", false));
    let degraded = sweep_at_grace(&cluster, 64).await?;
    assert_eq!(stats_tup(&degraded), (0, 5, 1));
    assert_shards(&drives[..5], "os5_04/cas-orphan", 0).await;
    let d5 = &drives[5];
    assert_eq!(count_drive_shards_for_key(d5, "os5_04/cas-orphan").await, 1);

    assert!(cluster.set_drive_online("gc-d5", true));
    let finished = cluster.run_gc_pass_at(late_ms(), 64).await?;
    assert_eq!(stats_tup(&finished), (1, 1, 0));
    assert_eq!(count_drive_shards_for_key(d5, "os5_04/cas-orphan").await, 0);
    assert_eq!(prefix_cnt(&meta, "sys/pool/gc/").await?, 0);
    Ok(())
  });
}

#[test]
fn if223_stream_source_error_after_first_stripe() {
  block_res(async {
    for oversized in [false, true] {
      for (chunk_cnt, overwrite) in [(0, true), (1, true), (16, true), (16, false)] {
        let (meta, drives) = (MemObjStore::new(), drives6());
        let cluster = open_default(meta.clone(), &drives).await?;
        let (key, original) = (k("if223/stream"), vec![0x2e; 24 * 1024]);
        let live = if overwrite {
          Some(cluster.put_ec(&key, &original, raw_absent()).await?)
        } else {
          None
        };
        let cond = match live {
          Some(ref m) => PutCond::if_version(m.version).with_codec(CodecKind::Raw),
          None => raw_absent(),
        };
        let init = StreamPutInit::new(key.clone(), cond);
        let (size, limit) = (init.chunk_byte.min(65536), init.chunk_byte);
        let mut left = (chunk_cnt * DEFAULT_HOT_CHUNK_BYTE / size).max(1);
        let result = cluster
          .put_stream(init, || {
            ready(if left > 0 {
              left -= 1;
              Ok(Some(vec![0x3b; size]))
            } else if oversized {
              Ok(Some(vec![0; limit + 1]))
            } else {
              Err(ObjErr::Backend("source disconnected".into()))
            })
          })
          .await;
        if oversized {
          assert!(matches!(result, Err(ObjErr::InvalidArg(_))));
        } else {
          assert!(matches!(result, Err(ObjErr::Backend(ref m)) if &**m == "source disconnected"));
        }
        match live {
          Some(ref l) => assert_eq!(cluster.head(&key).await?.version, l.version),
          None => assert!(is_obj_nf(&cluster.head(&key).await)),
        }
        drop(cluster);
        let reopened = open_default(meta, &drives).await?;
        assert_shards(&drives, "", chunk_cnt + usize::from(overwrite)).await;
        let sweep = reopened.run_gc_pass_at(day_later(), 1024).await?;
        let want = (usize::from(chunk_cnt > 0), chunk_cnt * drives.len());
        assert_eq!((sweep.scanned, sweep.deleted_shards), want);
        assert_eq!(reopened.run_gc_pass_at(day_later(), 1024).await?.scanned, 0);
        assert_shards(&drives, "", usize::from(overwrite)).await;
        if let Some(live) = live {
          assert_eq!(reopened.head(&key).await?.version, live.version);
          assert_eq!(reopened.get_ec(&key).await?, original);
        } else {
          assert!(is_obj_nf(&reopened.head(&key).await));
        }
      }
    }
    Ok(())
  });
}

#[test]
fn if223_catalog_reply_lost_keeps_published_shard() {
  block_res(async {
    for reply in [Reply::Lost, Reply::Exists, Reply::Conflict, Reply::Stale] {
      for unreadable in [false, true] {
        let (meta, drives) = (MemObjStore::new(), drives6());
        let fault = Fault::AfterPublish { reply, unreadable };
        let cluster = open_default(fault_store(&meta, fault), &drives).await?;
        let (key, data) = (k("if223/ack"), vec![9; 64 * 1024]);
        let mut piece = Some(data.clone());
        let res = cluster
          .put_stream(StreamPutInit::new(key.clone(), raw_absent()), || {
            ready(Ok(piece.take()))
          })
          .await;
        if unreadable {
          let expected = match reply {
            Reply::Conflict | Reply::Exists => ObjErr::Backend("catalog unavailable".into()),
            Reply::Lost | Reply::Stale => reply.error(),
          };
          assert_eq!(res.unwrap_err().to_string(), expected.to_string());
        } else {
          assert_eq!(res?.size_byte, data.len() as u64);
        }
        drop(cluster);
        let reopened = open_default(meta, &drives).await?;
        let stats = reopened.run_gc_pass_at(day_later(), 1024).await?;
        assert_eq!(stats.deleted_shards, 0);
        assert_eq!(stats.scanned, usize::from(unreadable));
        assert_eq!(reopened.get_ec(&key).await?, data);
      }
    }
    Ok(())
  });
}

#[test]
fn if223_stream_gc_enqueue_failure_is_reported() {
  block_res(async {
    let (meta, drives) = (MemObjStore::new(), drives6());
    let cluster = open_default(fault_store(&meta, Fault::RejectGc), &drives).await?;
    let mut init = StreamPutInit::new(k("if223/rejected"), raw_absent());
    init.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
    let mut piece = Some(vec![1; DEFAULT_HOT_CHUNK_BYTE]);
    let res = cluster
      .put_stream(init, || {
        ready(piece.take().map(Some).ok_or(ObjErr::Cancelled))
      })
      .await;
    assert!(
      matches!(res, Err(ObjErr::Backend(ref m)) if m.contains("GC unavailable") && m.contains("cancelled"))
    );
    assert_eq!(prefix_cnt(&meta, "sys/pool/handoff/").await?, 1);
    Ok(())
  });
}

#[test]
fn if223_partial_write_reclaims_attempted_chunk_including_tail() {
  block_res(async {
    for len in [24 * 1024, DEFAULT_HOT_CHUNK_BYTE] {
      let (meta, drives) = (MemObjStore::new(), drives6());
      let faulty = fault_drives(&drives, Fault::LostShardAck);
      let cluster = open_default(meta.clone(), &faulty).await?;
      let key = k("if223/partial");
      let mut init = StreamPutInit::new(key.clone(), raw_absent());
      init.chunk_byte = len;
      let mut piece = Some(vec![0x17; len]);
      let res = cluster.put_stream(init, || ready(Ok(piece.take()))).await;
      assert!(res.is_err());
      drop(cluster);
      let reopened = open_default(meta, &drives).await?;
      assert!(is_obj_nf(&reopened.head(&key).await));
      let sweep = reopened.run_gc_pass(64).await?;
      assert_eq!(sweep.reclaimed_intents, 1);
      assert!(sweep.deleted_shards > 0);
      assert_shards(&drives, "", 0).await;
    }
    Ok(())
  });
}

#[test]
fn st1_18_overwrite_crash_and_intent_fault_replays_after_reopen() {
  block_res(async {
    let (meta, drives) = (MemObjStore::new(), drives6());
    let cluster = open_4p2(meta.clone(), &drives, ms(20)).await?;
    let key = k("st1_18/overwrite-crash");
    let (v1_data, v2_data) = (vec![0x1A_u8; 24 * 1024], vec![0x2B_u8; 24 * 1024]);
    let m1 = cluster.put_ec(&key, &v1_data, raw_absent()).await?;
    drop(cluster);

    // Overwrite fails at GC intent enqueue: V2 stays published and V1 handoff persists durably.
    let fault_cluster = open_4p2(fault_store(&meta, Fault::RejectGc), &drives, ms(20)).await?;
    let res = fault_cluster.put_ec(&key, &v2_data, raw_over()).await;
    assert!(
      matches!(res, Err(PoolErr::Obj(ObjErr::Backend(ref m))) if m.contains("GC unavailable"))
    );
    assert!(fault_cluster.head_ec(&key).await?.version > m1.version);
    assert_eq!(fault_cluster.get_ec(&key).await?, v2_data);
    assert_eq!(meta_cnts(&meta).await?, (1, 1, 0));
    drop(fault_cluster);

    // Simulate crash & reopen: replay durable handoff and reclaim V1 shards without losing V2.
    let reopened = open_4p2(meta.clone(), &drives, ms(20)).await?;
    assert_eq!(reopened.get_ec(&key).await?, v2_data);
    assert_eq!(reopened.replay_pending_gc(64).await?, 1);
    assert_eq!(meta_cnts(&meta).await?, (1, 0, 1));
    let swept = sweep_at_grace(&reopened, 64).await?;
    assert_eq!((swept.reclaimed_intents, swept.deleted_shards), (1, 6));
    assert_shards(&drives, "st1_18/overwrite-crash", 1).await;
    assert_eq!(reopened.get_ec(&key).await?, v2_data);
    Ok(())
  });
}

#[test]
fn st1_18_slow_reader_past_grace_protected_and_converges_in_two_sweeps() {
  block_res(async {
    let (meta, drives) = (MemObjStore::new(), drives6());
    let cluster = open_4p2(meta.clone(), &drives, ms(10)).await?;
    let (k_read, k_other) = (k("st1_18/slow-reader"), k("st1_18/other-obsolete"));
    let (v1, v2) = (vec![0x3C_u8; 24 * 1024], vec![0x4D_u8; 24 * 1024]);
    cluster.put_ec(&k_read, &v1, raw_absent()).await?;
    cluster.put_ec(&k_other, &v1, raw_absent()).await?;

    // Pin V1 inside an active streaming reader stalled mid-response.
    let (seen, open) = (Rc::new(Gate::default()), Rc::new(Gate::default()));
    let mut req = StreamGetReq::new(k_read.clone());
    req.chunk_byte = 4096;
    let (c, s, o) = (cluster.clone(), Rc::clone(&seen), Rc::clone(&open));
    let reader = spawn_local(async move {
      let mut out = Vec::new();
      c.get_stream(req, |chunk| {
        let first = out.is_empty();
        out.extend_from_slice(&chunk);
        let (s, o) = (Rc::clone(&s), Rc::clone(&o));
        async move {
          if first {
            s.signal();
            o.wait().await;
          }
          Ok(())
        }
      })
      .await
      .map(|_| out)
    });
    seen.wait().await;

    cluster.put_ec(&k_read, &v2, raw_over()).await?;
    assert!(cluster.delete_ec(&k_other).await?);
    assert_eq!(cluster.active_extent_pin_cnt(), 1);

    // Past grace window, bounded pass must protect pinned V1 while reclaiming unpinned `k_other`.
    let budget = GcPassBudget {
      max_intents: 2,
      max_deleted_shards: None,
      max_duration: None,
    };
    let pinned = sweep_bounded_at_grace(&cluster, budget).await?;
    assert_eq!(stats_tup(&pinned.stats), (1, 6, 1));
    assert_shards(&drives, "st1_18/slow-reader", 2).await;
    assert_shards(&drives, "st1_18/other-obsolete", 0).await;

    // Release reader: V1 reads intact; two bounded sweep passes converge and remove V1 shards.
    open.signal();
    assert_eq!(reader.await.unwrap()?, v1);
    assert_eq!(cluster.active_extent_pin_cnt(), 0);
    let mut reclaimed = 0_usize;
    for _ in 0..2 {
      let pass = cluster.run_gc_pass_bounded_at(day_later(), budget).await?;
      reclaimed += pass.stats.reclaimed_intents;
    }
    assert_eq!(reclaimed, 1);
    assert_shards(&drives, "st1_18/slow-reader", 1).await;
    assert_eq!(prefix_cnt(&meta, "sys/pool/gc/").await?, 0);
    assert_eq!(cluster.get_ec(&k_read).await?, v2);
    Ok(())
  });
}

#[test]
fn st1_18_delete_gc_fault_retry_keeps_handoff_and_never_resurrects() {
  block_res(async {
    let (meta, drives) = (MemObjStore::new(), drives6());
    let key = k("st1_18/delete-fault-retry");
    let cluster = open_4p2(meta.clone(), &drives, ms(10)).await?;
    let data = vec![0x5E_u8; 24 * 1024];
    cluster.put_ec(&key, &data, raw_absent()).await?;
    drop(cluster);

    // Delete fails during GC enqueue: tombstone must stay hidden and handoff must remain durable.
    let fault_cluster = open_4p2(fault_store(&meta, Fault::RejectGc), &drives, ms(10)).await?;
    for _ in 0..2 {
      assert!(fault_cluster.delete_ec(&key).await.is_err());
      assert!(is_not_found(&fault_cluster.head_ec(&key).await));
      assert!(is_not_found(&fault_cluster.get_ec(&key).await));
      assert_eq!(meta_cnts(&meta).await?, (1, 1, 0));
    }
    drop(fault_cluster);

    // Recover GC and retry delete: replays handoff before removing tombstone, never resurrects key.
    let healthy = open_4p2(meta.clone(), &drives, ms(10)).await?;
    assert!(!healthy.delete_ec(&key).await?);
    assert!(is_not_found(&healthy.get_ec(&key).await));
    assert_eq!(meta_cnts(&meta).await?, (0, 0, 1));
    let swept = sweep_at_grace(&healthy, 64).await?;
    assert_eq!(stats_tup(&swept), (1, 6, 0));
    assert_shards(&drives, "st1_18/delete-fault-retry", 0).await;
    Ok(())
  });
}

#[path = "os5_04_ec_gc_test/late_reply.rs"]
mod late_reply;

#[path = "os5_04_ec_gc_test/fairness.rs"]
mod fairness;
