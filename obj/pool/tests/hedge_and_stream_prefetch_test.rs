//! Regression tests for low-latency EC 4+2 hedging defaults, staggered parity launch,
//! and bounded sliding-window prefetching in `ObjStreamStore::get_stream`.

use std::{
  cell::Cell,
  future::poll_fn,
  rc::Rc,
  task::Poll,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg,
  PoolCluster,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{spawn_local, time::sleep};

#[derive(Clone)]
struct SpyTimedDrive {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
  range_cnt: Rc<Cell<usize>>,
  delay_ms: Rc<Cell<u64>>,
  inflight: Rc<Cell<usize>>,
  peak_inflight: Rc<Cell<usize>>,
}

impl SpyTimedDrive {
  fn new(inflight: Rc<Cell<usize>>, peak_inflight: Rc<Cell<usize>>) -> Self {
    Self {
      inner: MemObjStore::new(),
      get_cnt: Rc::new(Cell::new(0)),
      range_cnt: Rc::new(Cell::new(0)),
      delay_ms: Rc::new(Cell::new(0)),
      inflight,
      peak_inflight,
    }
  }

  fn clear_counts(&self) {
    self.get_cnt.set(0);
    self.range_cnt.set(0);
  }

  fn enter(&self) -> InflightGuard {
    let cur = self.inflight.get() + 1;
    self.inflight.set(cur);
    if cur > self.peak_inflight.get() {
      self.peak_inflight.set(cur);
    }
    InflightGuard(Rc::clone(&self.inflight))
  }
}

struct InflightGuard(Rc<Cell<usize>>);

impl Drop for InflightGuard {
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

impl ObjStore for SpyTimedDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let _guard = self.enter();
    self.get_cnt.set(self.get_cnt.get() + 1);
    let ms = self.delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let _guard = self.enter();
    self.range_cnt.set(self.range_cnt.get() + 1);
    let ms = self.delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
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

struct TestCluster {
  cluster: PoolCluster<SpyTimedDrive, MemObjStore>,
  drives: Vec<SpyTimedDrive>,
  inflight: Rc<Cell<usize>>,
  peak_inflight: Rc<Cell<usize>>,
}

async fn make_4p2_cluster(cfg: ClusterCfg, stripe_byte: u32) -> TestCluster {
  let inflight = Rc::new(Cell::new(0));
  let peak_inflight = Rc::new(Cell::new(0));
  let drives: Vec<SpyTimedDrive> = (0..6)
    .map(|_| SpyTimedDrive::new(Rc::clone(&inflight), Rc::clone(&peak_inflight)))
    .collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("hsp-d{i}"), s.clone()))
    .collect();
  let pool_cfg = PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, stripe_byte).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  let cluster = PoolCluster::open(MemObjStore::new(), cfg, vec![pool_cfg])
    .await
    .unwrap();
  TestCluster {
    cluster,
    drives,
    inflight,
    peak_inflight,
  }
}

async fn yield_once() {
  let mut yielded = false;
  poll_fn(|cx| {
    if yielded {
      Poll::Ready(())
    } else {
      yielded = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  })
  .await;
}

#[hio::test]
async fn default_hedge_delay_eliminates_250ms_cliff_and_preserves_overrides() {
  let def_cfg = ClusterCfg::default();
  assert_eq!(def_cfg.hedge_delay, Some(Duration::from_millis(25)));
  assert_eq!(def_cfg.health.slow_threshold, Duration::from_millis(25));

  // 1. Default ClusterCfg hedges stalled drive far below the legacy 250ms cliff
  //    and only dispatches 1 parity read when missing == 1.
  let tc_def = make_4p2_cluster(ClusterCfg::default(), 256).await;
  let key = ObjKey::parse("hedge/default-cliff").unwrap();
  let payload: Vec<u8> = (0_usize..1024)
    .map(|i| ((i * 29 + 3) & 0xff) as u8)
    .collect();
  tc_def
    .cluster
    .put_ec(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();
  for d in &tc_def.drives {
    d.clear_counts();
  }
  tc_def.drives[0].delay_ms.set(5_000);
  let t0 = Instant::now();
  assert_eq!(tc_def.cluster.get_ec(&key).await.unwrap(), payload);
  assert!(
    t0.elapsed() < Duration::from_millis(120),
    "default hedge_delay stalled {:?}",
    t0.elapsed()
  );
  assert_eq!(tc_def.drives[4].get_cnt.get(), 1);
  assert_eq!(
    tc_def.drives[5].get_cnt.get(),
    0,
    "single slow drive must hedge only 1 parity shard initially"
  );

  // 2. When both d0 and d4 stall, staggered follow-up hedge recovers via d5 cleanly.
  tc_def.drives[4].delay_ms.set(5_000);
  let t1 = Instant::now();
  assert_eq!(tc_def.cluster.get_ec(&key).await.unwrap(), payload);
  assert!(
    t1.elapsed() < Duration::from_millis(150),
    "staggered second hedge took {:?}",
    t1.elapsed()
  );
  assert!(tc_def.drives[5].get_cnt.get() >= 1);

  // 3. Server-style ClusterCfg (500ms slow_threshold + ..ClusterCfg::default()) warms up
  //    adaptive hedging, avoids 500ms cliff, and does not penalize brief 35ms jitter.
  let srv_cfg = ClusterCfg {
    health: HealthCfg {
      slow_threshold: Duration::from_millis(500),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_secs(5),
    },
    ..ClusterCfg::default()
  };
  let tc_srv = make_4p2_cluster(srv_cfg, 256).await;
  let k_srv = ObjKey::parse("hedge/srv-adaptive").unwrap();
  tc_srv
    .cluster
    .put_ec(&k_srv, &payload, PutCond::if_absent())
    .await
    .unwrap();
  for _ in 0..4 {
    assert_eq!(tc_srv.cluster.get_ec(&k_srv).await.unwrap(), payload);
  }
  tc_srv.drives[0].delay_ms.set(40);
  for _ in 0..3 {
    let ts = Instant::now();
    assert_eq!(tc_srv.cluster.get_ec(&k_srv).await.unwrap(), payload);
    assert!(
      ts.elapsed() < Duration::from_millis(100),
      "adaptive hedge under 500ms slow_threshold took {:?}",
      ts.elapsed()
    );
    assert_eq!(tc_srv.cluster.drive_health("hsp-d0"), DriveHealth::Healthy);
  }

  // 4. Explicit Some(80ms) override must not prematurely hedge a 20ms drive.
  let explicit_cfg = ClusterCfg {
    hedge_delay: Some(Duration::from_millis(80)),
    health: HealthCfg {
      slow_threshold: Duration::from_millis(100),
      ..HealthCfg::default()
    },
    ..ClusterCfg::default()
  };
  let tc_exp = make_4p2_cluster(explicit_cfg, 256).await;
  let k_exp = ObjKey::parse("hedge/explicit-override").unwrap();
  tc_exp
    .cluster
    .put_ec(&k_exp, &payload, PutCond::if_absent())
    .await
    .unwrap();
  for d in &tc_exp.drives {
    d.clear_counts();
  }
  tc_exp.drives[0].delay_ms.set(18);
  assert_eq!(tc_exp.cluster.get_ec(&k_exp).await.unwrap(), payload);
  assert_eq!(tc_exp.drives[4].get_cnt.get(), 0);
  assert_eq!(tc_exp.drives[5].get_cnt.get(), 0);
}

#[hio::test]
async fn get_stream_prefetch_bounds_concurrency_preserves_order_and_cancels_cleanly() {
  let tc = make_4p2_cluster(ClusterCfg::default(), 1024).await;
  let total_len = DEFAULT_HOT_CHUNK_BYTE * 5 + 32 * 1024;
  let payload: Vec<u8> = (0_usize..total_len)
    .map(|i| ((i * 31 + 17) % 251) as u8)
    .collect();

  // 1. Healthy 6-chunk Raw object: sliding-window prefetch overlaps reads while staying bounded.
  let k_raw = ObjKey::parse("stream/prefetch-raw").unwrap();
  tc.cluster
    .put_ec(
      &k_raw,
      &payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  for d in &tc.drives {
    d.clear_counts();
    d.delay_ms.set(5);
  }
  tc.peak_inflight.set(0);
  let mut out = Vec::with_capacity(total_len);
  let got = tc
    .cluster
    .get_stream(StreamGetReq::new(k_raw.clone()), |chunk| {
      out.extend_from_slice(&chunk);
      async {
        sleep(Duration::from_millis(2)).await;
        Ok(())
      }
    })
    .await
    .unwrap();
  assert_eq!(got, total_len as u64);
  assert_eq!(out, payload);
  assert_eq!(tc.drives[4].get_cnt.get(), 0);
  assert_eq!(tc.drives[5].get_cnt.get(), 0);
  assert!(
    tc.peak_inflight.get() > 4,
    "expected concurrent chunk prefetch > 4 inflight shards, got {}",
    tc.peak_inflight.get()
  );
  assert!(
    tc.peak_inflight.get() <= 12,
    "prefetch window must bound inflight shards <= 3 * 4 = 12, got {}",
    tc.peak_inflight.get()
  );

  // 2. Multi-window Raw range stream prefetches concurrently and matches exact slice.
  for d in &tc.drives {
    d.clear_counts();
  }
  tc.peak_inflight.set(0);
  let range_off = DEFAULT_HOT_CHUNK_BYTE as u64 + 777;
  let range_len = (DEFAULT_HOT_CHUNK_BYTE * 3 + 4096) as u32;
  let mut range_req = StreamGetReq::new(k_raw.clone());
  range_req.range = Some(RangeSpec {
    off: range_off,
    len: range_len,
  });
  range_req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE / 2;
  let mut range_out = Vec::with_capacity(range_len as usize);
  let got_range = tc
    .cluster
    .get_stream(range_req, |chunk| {
      range_out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(got_range, u64::from(range_len));
  assert_eq!(
    range_out,
    payload[range_off as usize..range_off as usize + range_len as usize]
  );
  assert_eq!(tc.drives[4].range_cnt.get(), 0);
  assert_eq!(tc.drives[5].range_cnt.get(), 0);
  assert!(tc.peak_inflight.get() > 4 && tc.peak_inflight.get() <= 12);

  // 3. Compressed multi-chunk partial range stream preserves exact byte ordering.
  for d in &tc.drives {
    d.delay_ms.set(0);
  }
  let comp_payload: Vec<u8> = (0_usize..total_len)
    .map(|i| ((i / 128) % 19) as u8 + b'a')
    .collect();
  let k_lz4 = ObjKey::parse("stream/prefetch-lz4").unwrap();
  tc.cluster
    .put_ec(
      &k_lz4,
      &comp_payload,
      PutCond::if_absent().with_codec(CodecKind::Lz4Fast),
    )
    .await
    .unwrap();
  let mut lz4_req = StreamGetReq::new(k_lz4);
  lz4_req.range = Some(RangeSpec {
    off: range_off,
    len: range_len,
  });
  let mut lz4_out = Vec::with_capacity(range_len as usize);
  let got_lz4 = tc
    .cluster
    .get_stream(lz4_req, |chunk| {
      lz4_out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(got_lz4, u64::from(range_len));
  assert_eq!(
    lz4_out,
    comp_payload[range_off as usize..range_off as usize + range_len as usize]
  );

  // 4. Degraded 4+2 multi-chunk get_stream (d0 offline + d1 stalled) reconstructs promptly.
  assert!(tc.cluster.set_drive_online("hsp-d0", false));
  tc.drives[1].delay_ms.set(5_000);
  let mut deg_out = Vec::with_capacity(total_len);
  let t_deg = Instant::now();
  let got_deg = tc
    .cluster
    .get_stream(StreamGetReq::new(k_raw.clone()), |chunk| {
      deg_out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(got_deg, total_len as u64);
  assert_eq!(deg_out, payload);
  assert!(
    t_deg.elapsed() < Duration::from_millis(500),
    "degraded hedged get_stream stalled {:?}",
    t_deg.elapsed()
  );

  // 5. Dropping an active stream future mid-prefetch releases pins and all inflight futures.
  assert!(tc.cluster.set_drive_online("hsp-d0", true));
  tc.drives[1].delay_ms.set(0);
  for d in &tc.drives {
    d.delay_ms.set(50);
  }
  let entered_chunk1 = Rc::new(Cell::new(false));
  let entered_ref = Rc::clone(&entered_chunk1);
  let c_drop = tc.cluster.clone();
  let k_drop = k_raw.clone();
  let seen_chunks = Rc::new(Cell::new(0_usize));
  let seen_ref = Rc::clone(&seen_chunks);
  let drop_task = spawn_local(async move {
    let mut req = StreamGetReq::new(k_drop);
    req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
    let _ = c_drop
      .get_stream(req, |_| {
        let n = seen_ref.get();
        seen_ref.set(n + 1);
        let entered_ref = Rc::clone(&entered_ref);
        async move {
          if n >= 1 {
            entered_ref.set(true);
            poll_fn(|_| Poll::<ObjResult<()>>::Pending).await
          } else {
            Ok(())
          }
        }
      })
      .await;
  });
  while !entered_chunk1.get() {
    sleep(Duration::from_millis(5)).await;
  }
  assert_eq!(tc.cluster.active_extent_pin_cnt(), 1);
  drop_task.abort();
  yield_once().await;
  assert_eq!(tc.cluster.active_extent_pin_cnt(), 0);
  assert_eq!(tc.inflight.get(), 0);
}

#[hio::test]
async fn range_slice_probe_jitter_below_slow_threshold_never_false_trips_circuit() {
  let srv_cfg = ClusterCfg {
    health: HealthCfg {
      slow_threshold: Duration::from_millis(500),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_secs(5),
    },
    ..ClusterCfg::default()
  };
  let tc = make_4p2_cluster(srv_cfg, 1024).await;

  let small_key = ObjKey::parse("range/jitter-small").unwrap();
  let small_payload: Vec<u8> = (0_usize..4096)
    .map(|i| ((i * 17 + 5) & 0xff) as u8)
    .collect();
  tc.cluster
    .put_ec(
      &small_key,
      &small_payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();

  let multi_len = DEFAULT_HOT_CHUNK_BYTE * 2 + 4096;
  let multi_payload: Vec<u8> = (0_usize..multi_len)
    .map(|i| ((i * 23 + 11) & 0xff) as u8)
    .collect();
  let multi_key = ObjKey::parse("range/jitter-multi").unwrap();
  tc.cluster
    .put_ec(
      &multi_key,
      &multi_payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();

  // Data drive d0 experiences 40ms jitter (> 25ms hedge_delay, < 500ms slow_threshold).
  tc.drives[0].delay_ms.set(40);

  // 10+ consecutive range_read_ec and ranged get_stream calls must all reconstruct
  // via parity without miscounting speculative slice_timeout as drive errors.
  for _ in 0..12 {
    let t0 = Instant::now();
    let got = tc
      .cluster
      .range_read_ec(&small_key, RangeSpec { off: 0, len: 512 })
      .await
      .unwrap();
    assert_eq!(got, small_payload[..512]);
    assert!(t0.elapsed() < Duration::from_millis(200));

    let mut req = StreamGetReq::new(multi_key.clone());
    let span = (DEFAULT_HOT_CHUNK_BYTE * 2) as u32;
    req.range = Some(RangeSpec { off: 0, len: span });
    req.chunk_byte = DEFAULT_HOT_CHUNK_BYTE;
    let mut streamed = Vec::with_capacity(span as usize);
    let t1 = Instant::now();
    let got_n = tc
      .cluster
      .get_stream(req, |chunk| {
        streamed.extend_from_slice(&chunk);
        async { Ok(()) }
      })
      .await
      .unwrap();
    assert_eq!(got_n, u64::from(span));
    assert_eq!(streamed, multi_payload[..span as usize]);
    assert!(t1.elapsed() < Duration::from_millis(250));
  }

  for idx in 0..6 {
    assert_eq!(
      tc.cluster.drive_health(&format!("hsp-d{idx}")),
      DriveHealth::Healthy,
      "40ms jitter (< 500ms slow_threshold) must not false-trip hsp-d{idx}"
    );
  }

  // Real read_timeout exhaustion (non-slice path when avail_drives == quorum) must still trip CircuitOpen.
  let timeout_cfg = ClusterCfg {
    health: HealthCfg {
      slow_threshold: Duration::from_millis(500),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_secs(5),
    },
    read_timeout: Duration::from_millis(30),
    hedge_delay: Some(Duration::from_millis(25)),
    ..ClusterCfg::default()
  };
  let tc_to = make_4p2_cluster(timeout_cfg, 256).await;
  let to_key = ObjKey::parse("range/real-timeout").unwrap();
  let to_payload: Vec<u8> = (0_usize..1024).map(|i| (i & 0xff) as u8).collect();
  tc_to
    .cluster
    .put_ec(
      &to_key,
      &to_payload,
      PutCond::if_absent().with_codec(CodecKind::Raw),
    )
    .await
    .unwrap();
  assert!(tc_to.cluster.set_drive_online("hsp-d4", false));
  assert!(tc_to.cluster.set_drive_online("hsp-d5", false));
  tc_to.drives[0].delay_ms.set(80);
  for _ in 0..3 {
    let res = tc_to
      .cluster
      .range_read_ec(&to_key, RangeSpec { off: 0, len: 512 })
      .await;
    assert!(res.is_err());
  }
  assert_eq!(
    tc_to.cluster.drive_health("hsp-d0"),
    DriveHealth::CircuitOpen
  );
}
