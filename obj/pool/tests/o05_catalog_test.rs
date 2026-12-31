//! O05 acceptance suite: immutable versioned shards, persistent catalog CAS,
//! heterogeneous K+M pools, restart tamper refusal, circuit breaker, and pool lifecycle.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PoolErr,
  PoolState, PutEcOpts, single_drive_profile,
};
use anydb_spi_obj::{
  Checksum, CodecKind, DeleteCond, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec, StreamClass,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use byte_b64::B64_ORD;
use ec_stripe::EcProfile;
use hio::{spawn_local, time::sleep};

fn push_compact_u64(out: &mut String, mut v: u64) {
  const SMALL: &[u8; 37] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
  if v < SMALL.len() as u64 {
    out.push(char::from(SMALL[v as usize]));
    return;
  }
  let mut buf = [0_u8; 11];
  let mut len = 0_usize;
  while v > 0 {
    buf[len] = B64_ORD[(v & 63) as usize];
    v >>= 6;
    len += 1;
  }
  out.push(char::from(b'a' + (len as u8 - 1)));
  for &b in buf[..len].iter().rev() {
    out.push(char::from(b));
  }
}

fn compact_shard_key(
  pool_id: u32,
  set_id: u32,
  version: u64,
  key: &ObjKey,
  shard: usize,
) -> ObjKey {
  let mut raw = String::with_capacity(24 + key.as_str().len());
  raw.push('p');
  push_compact_u64(&mut raw, u64::from(pool_id));
  push_compact_u64(&mut raw, u64::from(set_id));
  push_compact_u64(&mut raw, version);
  raw.push('o');
  raw.push('/');
  raw.push_str(key.as_str());
  raw.push('/');
  push_compact_u64(&mut raw, shard as u64);
  ObjKey::parse(&raw).unwrap()
}

type FenceHook = Rc<RefCell<Option<(String, Epoch)>>>;

#[derive(Clone)]
struct HookStore {
  inner: MemObjStore,
  fail_puts_after: Rc<Cell<Option<usize>>>,
  put_seen: Rc<Cell<usize>>,
  fail_head_obj: Rc<Cell<bool>>,
  fence_before_head_obj: FenceHook,
  delay_ms: Rc<Cell<u64>>,
  fail_gets: Rc<Cell<bool>>,
  read_started: Rc<Cell<usize>>,
  obj_meta_get_cnt: Rc<Cell<usize>>,
  fence_obj_put_cnt: Rc<Cell<usize>>,
  fence_call_cnt: Rc<Cell<usize>>,
}

impl HookStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_puts_after: Rc::new(Cell::new(None)),
      put_seen: Rc::new(Cell::new(0)),
      fail_head_obj: Rc::new(Cell::new(false)),
      fence_before_head_obj: Rc::new(RefCell::new(None)),
      delay_ms: Rc::new(Cell::new(0)),
      fail_gets: Rc::new(Cell::new(false)),
      read_started: Rc::new(Cell::new(0)),
      obj_meta_get_cnt: Rc::new(Cell::new(0)),
      fence_obj_put_cnt: Rc::new(Cell::new(0)),
      fence_call_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for HookStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("sys/pool/fence/") {
      self.fence_obj_put_cnt.set(self.fence_obj_put_cnt.get() + 1);
    }
    if key.as_str().starts_with("sys/pool/obj/") {
      if self.fail_head_obj.get() {
        return Err(ObjErr::Backend("injected crash before obj head".into()));
      }
      let next_fence = self.fence_before_head_obj.borrow_mut().take();
      if let Some((scope, next_ep)) = next_fence {
        let _ = self.inner.fence_epoch(&scope, next_ep).await;
      }
    }
    if let Some(limit) = self.fail_puts_after.get() {
      let cur = self.put_seen.get();
      if cur >= limit {
        return Err(ObjErr::Backend("injected shard crash".into()));
      }
      self.put_seen.set(cur + 1);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("sys/pool/obj/") {
      self.obj_meta_get_cnt.set(self.obj_meta_get_cnt.get() + 1);
    }
    self.read_started.set(self.read_started.get() + 1);
    let ms = self.delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
    if self.fail_gets.get() {
      return Err(ObjErr::Backend("injected read fault".into()));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.read_started.set(self.read_started.get() + 1);
    let ms = self.delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
    if self.fail_gets.get() {
      return Err(ObjErr::Backend("injected range fault".into()));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn read_page(
    &self,
    req: anydb_spi_obj::ReadPageReq<'_>,
  ) -> ObjResult<anydb_spi_obj::ReadPage> {
    self.inner.read_page(req).await
  }

  async fn list_page(
    &self,
    req: &anydb_spi_obj::ListPageReq,
  ) -> ObjResult<anydb_spi_obj::ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.fence_call_cnt.set(self.fence_call_cnt.get() + 1);
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn make_pool(
  pool_id: u32,
  prefix: &str,
  profile: EcProfile,
  tier: &str,
) -> (PoolCfg<HookStore>, Vec<HookStore>) {
  let total = usize::from(profile.data_cnt) + usize::from(profile.parity_cnt);
  let stores: Vec<HookStore> = (0..total).map(|_| HookStore::new()).collect();
  let drive_li = stores
    .iter()
    .enumerate()
    .map(|(i, s)| DriveSpec::new(format!("{prefix}-d{i}"), s.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(pool_id),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
  .with_tier(tier);
  (cfg, stores)
}

#[hio::test]
async fn o05_crash_points_never_expose_mixed_versions() {
  let meta = HookStore::new();
  let (pool_cfg, drives) = make_pool(1, "p1", EcProfile::new(4, 2, 256).unwrap(), "standard");
  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool_cfg])
    .await
    .unwrap();
  let key = ObjKey::parse("sst/atom.bin").unwrap();
  let v1 = vec![0x11_u8; 1024];
  let v2 = vec![0x22_u8; 1024];

  let m1 = cluster
    .put_ec(&key, &v1, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v1);

  // Crash after 1 shard write: must still read intact v1.
  drives[1].fail_puts_after.set(Some(0));
  drives[2].fail_puts_after.set(Some(0));
  drives[3].fail_puts_after.set(Some(0));
  drives[4].fail_puts_after.set(Some(0));
  drives[5].fail_puts_after.set(Some(0));
  assert!(matches!(
    cluster.put_ec(&key, &v2, PutCond::overwrite()).await,
    Err(PoolErr::WriteQuorumFailed {
      needed: 4,
      succeeded: 1,
    })
  ));
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v1);
  assert_eq!(cluster.head_ec(&key).await.unwrap().version, m1.version);

  // Crash after all shards written, before obj_entry_key publish: must still read intact v1.
  for d in &drives {
    d.fail_puts_after.set(None);
  }
  meta.fail_head_obj.set(true);
  assert!(matches!(
    cluster.put_ec(&key, &v2, PutCond::overwrite()).await,
    Err(PoolErr::Obj(ObjErr::Backend(_)))
  ));
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v1);
  meta.fail_head_obj.set(false);

  // Stale CAS precondition rejected without overwriting v1.
  assert!(matches!(
    cluster
      .put_ec_cas(
        &key,
        &v2,
        PutEcOpts {
          cond: PutCond::if_version(m1.version + 99),
          checksum: Checksum::crc32c(&v2),
          tier: None,
        },
      )
      .await,
    Err(PoolErr::VersionConflict { .. })
  ));

  // Concurrent put_ec_cas with identical expected_version: only 1 succeeds, other gets VersionConflict.
  let c1 = cluster.clone();
  let c2 = cluster.clone();
  let k1 = key.clone();
  let k2 = key.clone();
  let b1 = v2.clone();
  let b2 = vec![0x33_u8; 1024];
  let t1 = spawn_local(async move {
    c1.put_ec_cas(
      &k1,
      &b1,
      PutEcOpts {
        cond: PutCond::if_version(m1.version),
        checksum: Checksum::crc32c(&b1),
        tier: None,
      },
    )
    .await
  });
  let t2 = spawn_local(async move {
    c2.put_ec_cas(
      &k2,
      &b2,
      PutEcOpts {
        cond: PutCond::if_version(m1.version),
        checksum: Checksum::crc32c(&b2),
        tier: None,
      },
    )
    .await
  });
  let (r1, r2) = (t1.await.unwrap(), t2.await.unwrap());
  assert!(matches!(
    (r1, r2),
    (Ok(_), Err(PoolErr::VersionConflict { .. })) | (Err(PoolErr::VersionConflict { .. }), Ok(_))
  ));

  // Fence advance between shard write and pointer publish must return StaleEpoch and preserve newer data.
  cluster
    .fence_epoch_async("ec-scope", Epoch(5))
    .await
    .unwrap();
  *meta.fence_before_head_obj.borrow_mut() = Some(("ec-scope".to_owned(), Epoch(6)));
  let stale_res = cluster
    .put_ec(&key, &v1, PutCond::fence("ec-scope", Epoch(5)))
    .await;
  assert!(matches!(
    stale_res,
    Err(PoolErr::Obj(ObjErr::StaleEpoch { .. }))
  ));

  // Clean overwrite with high-entropy bypass keeps Raw on both head_ec and drive shards.
  let m2 = cluster
    .put_ec(
      &key,
      &v2,
      PutCond::overwrite()
        .with_codec(CodecKind::Lz4Fast)
        .with_high_entropy_hint(true)
        .with_stream_class(StreamClass::ColdRepack),
    )
    .await
    .unwrap();
  assert!(m2.version > m1.version);
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v2);
  let head_m2 = cluster.head_ec(&key).await.unwrap();
  assert_eq!(head_m2.codec, CodecKind::Raw);
  assert!(head_m2.high_entropy_hint);
  assert_eq!(head_m2.stream_class, StreamClass::ColdRepack);
  let shard_key = compact_shard_key(1, 0, m2.version, &key, 0);
  let shard_meta = drives[0].head(&shard_key).await.unwrap();
  assert_eq!(shard_meta.codec, CodecKind::Raw);
  assert!(shard_meta.high_entropy_hint);
  assert_eq!(shard_meta.stream_class, StreamClass::ColdRepack);
}

#[hio::test]
async fn o05_cross_instance_reopen_fence_tombstone_and_stale_ticket() {
  let meta = HookStore::new();
  let (p1, _) = make_pool(1, "p1", EcProfile::new(4, 2, 256).unwrap(), "standard");
  let (p2, _) = make_pool(2, "p2", EcProfile::new(1, 2, 256).unwrap(), "replica");

  let a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()])
    .await
    .unwrap();
  assert_eq!(a.generation(), 1);
  let k_live = ObjKey::parse("db/live").unwrap();
  let k_del = ObjKey::parse("db/del").unwrap();
  a.put_ec(&k_live, b"persisted-live", PutCond::if_absent())
    .await
    .unwrap();
  a.put_ec(&k_del, b"persisted-del", PutCond::if_absent())
    .await
    .unwrap();
  assert!(a.delete_ec(&k_del).await.unwrap());
  let fence_calls_before = meta.fence_call_cnt.get();
  assert_eq!(
    a.fence_epoch_async("shard-1", Epoch(7)).await.unwrap(),
    Epoch(7)
  );
  assert_eq!(meta.fence_call_cnt.get() - fence_calls_before, 1);
  assert_eq!(
    meta.fence_obj_put_cnt.get(),
    0,
    "fence_epoch_async must not double-write sys/pool/fence/ objects"
  );

  // Two instances concurrently preflight at gen=1 -> only one commit succeeds.
  let b_pre = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()])
    .await
    .unwrap();
  let t_a = a.preflight_expand(p2.clone()).unwrap();
  let (p3, _) = make_pool(3, "p3", single_drive_profile(256), "hot");
  let t_b = b_pre.preflight_expand(p3).unwrap();
  assert_eq!(a.commit_expand_persisted(t_a).await.unwrap(), 2);
  assert!(matches!(
    b_pre.commit_expand_persisted(t_b).await,
    Err(PoolErr::StaleTicket)
  ));
  drop(a);
  drop(b_pre);

  // Reopen fresh instance over same meta_store and drives: 100% live readable, tombstone & fence hold.
  let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![p1, p2])
    .await
    .unwrap();
  assert_eq!(reopened.generation(), 2);
  assert_eq!(reopened.pool_cnt(), 2);
  assert_eq!(reopened.get_ec(&k_live).await.unwrap(), b"persisted-live");
  assert!(matches!(
    reopened.get_ec(&k_del).await,
    Err(PoolErr::Obj(ObjErr::NotFound))
  ));
  assert!(matches!(
    reopened
      .put_ec(&k_live, b"stale", PutCond::fence("shard-1", Epoch(6)))
      .await,
    Err(PoolErr::Obj(ObjErr::StaleEpoch { .. }))
  ));
}

#[hio::test]
async fn o05_heterogeneous_pools_tier_routing_width_cap_and_tamper_refusal() {
  let meta = HookStore::new();
  let (p_hot, _) = make_pool(1, "hot", single_drive_profile(256), "hot");
  let (p_rep, _) = make_pool(2, "rep", EcProfile::new(1, 2, 256).unwrap(), "replica");
  let (p_std, _) = make_pool(3, "std", EcProfile::new(3, 3, 768).unwrap(), "standard");
  let (p_cold, _) = make_pool(4, "cold", EcProfile::new(8, 4, 1024).unwrap(), "cold");

  let cluster = PoolCluster::open(
    meta.clone(),
    ClusterCfg::default(),
    vec![p_hot.clone(), p_rep.clone(), p_std.clone()],
  )
  .await
  .unwrap();
  let t4 = cluster.preflight_expand(p_cold.clone()).unwrap();
  cluster.commit_expand_persisted(t4).await.unwrap();

  let samples = [
    ("obj/hot", "hot", PoolId(1), 1500_usize),
    ("obj/rep", "replica", PoolId(2), 1500),
    ("obj/std", "standard", PoolId(3), 2300),
    ("obj/cold", "cold", PoolId(4), 3100),
  ];
  for (name, tier, want_pool, len) in samples {
    let key = ObjKey::parse(name).unwrap();
    let payload: Vec<u8> = (0..len).map(|i| ((i * 29 + 3) & 0xff) as u8).collect();
    cluster
      .put_ec_in_tier(&key, &payload, PutCond::if_absent(), tier)
      .await
      .unwrap();
    assert_eq!(
      cluster.locator_async(&key).await.unwrap().unwrap().pool_id,
      want_pool
    );
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(
      cluster
        .range_read_ec(&key, RangeSpec { off: 100, len: 512 })
        .await
        .unwrap(),
      payload[100..612]
    );
  }

  // Degraded tolerance: 1+2 loses 2 drives, 3+3 loses 3 drives, 8+4 loses 4 drives.
  for ep in [
    "rep-d0", "rep-d2", "std-d0", "std-d1", "std-d5", "cold-d0", "cold-d3", "cold-d8", "cold-d11",
  ] {
    assert!(cluster.set_drive_online(ep, false));
  }
  for (name, _, _, len) in &samples[1..] {
    let key = ObjKey::parse(name).unwrap();
    let expected: Vec<u8> = (0..*len).map(|i| ((i * 29 + 3) & 0xff) as u8).collect();
    assert_eq!(cluster.get_ec(&key).await.unwrap(), expected);
  }

  // Soft width cap 32 rejects 20+16 by default, accepts when raised to 64.
  let wide_profile = EcProfile::new(20, 16, 1280).unwrap();
  let (p_wide, _) = make_pool(5, "wide", wide_profile, "archive");
  assert!(matches!(
    cluster.preflight_expand(p_wide.clone()),
    Err(PoolErr::InvalidProfile(_))
  ));
  let wide_cluster = PoolCluster::with_meta_store(
    MemObjStore::new(),
    ClusterCfg {
      max_ec_width: 64,
      ..ClusterCfg::default()
    },
  );
  let tw = wide_cluster.preflight_expand(p_wide).unwrap();
  wide_cluster.commit_expand_persisted(tw).await.unwrap();

  // Restart tamper refusal (100%): changing K+M or stripe_byte on existing pool fails open().
  let (tampered_std, _) = make_pool(3, "std", EcProfile::new(4, 2, 768).unwrap(), "standard");
  assert!(matches!(
    PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![tampered_std]).await,
    Err(PoolErr::PoolProfileTampered {
      pool_id: PoolId(3),
      ..
    })
  ));
  let (tampered_hot, _) = make_pool(1, "hot", EcProfile::new(1, 2, 256).unwrap(), "hot");
  assert!(matches!(
    PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![tampered_hot]).await,
    Err(PoolErr::PoolProfileTampered {
      pool_id: PoolId(1),
      ..
    })
  ));
  let (tampered_stripe, _) = make_pool(3, "std", EcProfile::new(3, 3, 1536).unwrap(), "standard");
  assert!(matches!(
    PoolCluster::open(meta, ClusterCfg::default(), vec![tampered_stripe]).await,
    Err(PoolErr::PoolProfileTampered {
      pool_id: PoolId(3),
      ..
    })
  ));
}

#[hio::test]
async fn o05_drive_circuit_breaker_and_pool_decommission_lifecycle() {
  let meta = HookStore::new();
  let (p1, drives) = make_pool(1, "cb", EcProfile::new(4, 2, 256).unwrap(), "standard");
  let cfg = ClusterCfg {
    health: HealthCfg {
      slow_threshold: Duration::from_millis(15),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_secs(30),
    },
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(meta, cfg, vec![p1]).await.unwrap();
  let key = ObjKey::parse("cb/item").unwrap();
  let payload = vec![0x7C_u8; 1024];
  cluster
    .put_ec(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();

  // Inject slow responses on cb-d0 to trip Healthy -> Degraded -> CircuitOpen.
  drives[0].delay_ms.set(30);
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert_eq!(cluster.drive_health("cb-d0"), DriveHealth::Healthy);
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert_eq!(cluster.drive_health("cb-d0"), DriveHealth::Degraded);
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert_eq!(cluster.drive_health("cb-d0"), DriveHealth::CircuitOpen);

  // Subsequent reads immediately skip cb-d0 without incurring its delay or touching cb-d0.
  let d0_started_before_skip = drives[0].read_started.get();
  drives[0].delay_ms.set(400);
  let t0 = Instant::now();
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert!(t0.elapsed() < Duration::from_millis(100));
  assert_eq!(drives[0].read_started.get(), d0_started_before_skip);
  assert!(cluster.drive_skipped_cnt("cb-d0") >= 1);

  // Pool lifecycle: Active -> Decommissioned directly rejected.
  assert!(matches!(
    cluster.decommission_pool_persisted(PoolId(1)).await,
    Err(PoolErr::InvalidStateTransition {
      pool_id: PoolId(1),
      from: PoolState::Active,
      to: PoolState::Decommissioned,
    })
  ));

  // Active -> Draining blocks new writes while keeping reads intact.
  cluster.drain_pool_persisted(PoolId(1)).await.unwrap();
  assert_eq!(cluster.pool_state(PoolId(1)), Some(PoolState::Draining));
  assert!(matches!(
    cluster
      .put_ec(
        &ObjKey::parse("cb/new").unwrap(),
        b"x",
        PutCond::if_absent()
      )
      .await,
    Err(PoolErr::NoWritablePool)
  ));
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);

  // Draining -> Decommissioned retires reads too.
  cluster
    .decommission_pool_persisted(PoolId(1))
    .await
    .unwrap();
  assert_eq!(
    cluster.pool_state(PoolId(1)),
    Some(PoolState::Decommissioned)
  );
  assert!(matches!(
    cluster.get_ec(&key).await,
    Err(PoolErr::PoolDecommissioned(PoolId(1)))
  ));
}

#[hio::test]
async fn o05_stalled_drive_hedged_get_and_range_read_bypass_slow_tail() {
  let meta = HookStore::new();
  let (p1, drives) = make_pool(1, "hedge", EcProfile::new(4, 2, 256).unwrap(), "standard");
  let cfg = ClusterCfg {
    health: HealthCfg {
      slow_threshold: Duration::from_millis(12),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_secs(30),
    },
    read_timeout: Duration::from_millis(60),
    hedge_delay: Some(Duration::from_millis(12)),
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(meta, cfg, vec![p1]).await.unwrap();
  let key = ObjKey::parse("hedge/blob").unwrap();
  let payload: Vec<u8> = (0_usize..1024).map(|i| (i % 251) as u8).collect();
  cluster
    .put_ec(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();

  // Simulate a hung primary drive (5s stall): hedged read & range_read must finish in ~12ms.
  drives[0].delay_ms.set(5_000);
  let t0 = Instant::now();
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert!(
    t0.elapsed() < Duration::from_millis(250),
    "get_ec stalled on slow drive"
  );

  let t1 = Instant::now();
  let slice = cluster
    .range_read_ec(&key, RangeSpec { off: 0, len: 128 })
    .await
    .unwrap();
  assert_eq!(slice, payload[..128]);
  assert!(
    t1.elapsed() < Duration::from_millis(250),
    "range_read_ec stalled on slow drive"
  );

  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert_eq!(cluster.drive_health("hedge-d0"), DriveHealth::CircuitOpen);
}

#[hio::test]
async fn o05_cooldown_fast_probe_recovery_and_subthreshold_cancel_no_penalty() {
  // Part 1: Redundant cancellation before slow_threshold (5ms < 30ms) must not penalize.
  let meta_fast = HookStore::new();
  let (p_fast, drives_fast) = make_pool(1, "sub", EcProfile::new(4, 2, 256).unwrap(), "standard");
  let cfg_fast = ClusterCfg {
    health: HealthCfg {
      slow_threshold: Duration::from_millis(30),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_millis(25),
    },
    read_timeout: Duration::from_millis(120),
    hedge_delay: Some(Duration::from_millis(5)),
    ..ClusterCfg::default()
  };
  let c_fast = PoolCluster::open(meta_fast, cfg_fast, vec![p_fast])
    .await
    .unwrap();
  let k_fast = ObjKey::parse("sub/item").unwrap();
  let payload = vec![0xA5_u8; 1024];
  c_fast
    .put_ec(&k_fast, &payload, PutCond::if_absent())
    .await
    .unwrap();
  drives_fast[0].delay_ms.set(45);
  for _ in 0..5 {
    assert_eq!(c_fast.get_ec(&k_fast).await.unwrap(), payload);
    assert_eq!(c_fast.drive_health("sub-d0"), DriveHealth::Healthy);
  }

  // Part 2: Exact 2->Degraded, 3->CircuitOpen, zero accesses during cooldown, fast probe recovery.
  let meta = HookStore::new();
  let (p1, drives) = make_pool(1, "rec", EcProfile::new(4, 2, 256).unwrap(), "standard");
  let cfg = ClusterCfg {
    health: HealthCfg {
      slow_threshold: Duration::from_millis(15),
      degraded_threshold: 2,
      trip_threshold: 3,
      cooldown: Duration::from_millis(25),
    },
    read_timeout: Duration::from_millis(120),
    hedge_delay: None,
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(meta, cfg, vec![p1]).await.unwrap();
  let key = ObjKey::parse("rec/item").unwrap();
  cluster
    .put_ec(&key, &payload, PutCond::if_absent())
    .await
    .unwrap();

  // Slow responses >= 15ms trip Healthy -> Degraded (2) -> CircuitOpen (3).
  drives[0].delay_ms.set(30);
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert_eq!(cluster.drive_health("rec-d0"), DriveHealth::Healthy);
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert_eq!(cluster.drive_health("rec-d0"), DriveHealth::Degraded);
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert_eq!(cluster.drive_health("rec-d0"), DriveHealth::CircuitOpen);

  // During cooldown, slow drive receives 0 requests.
  let started_in_open = drives[0].read_started.get();
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert_eq!(drives[0].read_started.get(), started_in_open);

  // After cooldown, one fast probe restores Healthy.
  drives[0].delay_ms.set(0);
  sleep(Duration::from_millis(35)).await;
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert!(drives[0].read_started.get() > started_in_open);
  assert_eq!(cluster.drive_health("rec-d0"), DriveHealth::Healthy);
}

#[hio::test]
async fn o05_list_page_skips_tombstones_and_recovers_topo_without_head() {
  let meta = HookStore::new();
  let (p1, _) = make_pool(1, "lp", EcProfile::new(4, 2, 256).unwrap(), "standard");
  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1])
    .await
    .unwrap();

  for i in 0..200_u32 {
    let key = ObjKey::parse(&format!("lp/item_{i:03}")).unwrap();
    cluster
      .put_ec(&key, &[i as u8; 64], PutCond::if_absent())
      .await
      .unwrap();
  }
  for i in 0..150_u32 {
    let key = ObjKey::parse(&format!("lp/item_{i:03}")).unwrap();
    assert!(cluster.delete_ec(&key).await.unwrap());
  }

  let cas_key = ObjKey::parse("lp/item_199").unwrap();
  let cas_meta = cluster.head_ec(&cas_key).await.unwrap();
  assert!(matches!(
    cluster
      .delete_ec_if_version(&cas_key, Some(cas_meta.version + 1))
      .await,
    Err(PoolErr::VersionConflict { .. })
  ));
  assert!(
    cluster
      .delete_ec_if_version(&cas_key, Some(cas_meta.version))
      .await
      .unwrap()
  );
  cluster
    .put_ec(&cas_key, &[199_u8; 64], PutCond::if_absent())
    .await
    .unwrap();

  let meta_gets_before = meta.obj_meta_get_cnt.get();
  let page = cluster
    .list_page_ec(&ListPageReq {
      prefix: "lp/".into(),
      start_after: None,
      limit: 60,
    })
    .await
    .unwrap();
  assert_eq!(
    meta.obj_meta_get_cnt.get() - meta_gets_before,
    0,
    "list_page_ec must incur zero meta.get lookups"
  );
  assert_eq!(page.item_li.len(), 50);
  assert!(!page.truncated);
  assert_eq!(page.item_li[0].key.as_str(), "lp/item_150");
  assert_eq!(page.item_li[49].key.as_str(), "lp/item_199");

  // Expand cluster twice, delete topo head, and verify PoolCluster::open recovers latest gen.
  let (p2, _) = make_pool(2, "lp2", EcProfile::new(4, 2, 256).unwrap(), "hot");
  let t2 = cluster.preflight_expand(p2).unwrap();
  cluster.commit_expand_persisted(t2).await.unwrap();
  let (p3, _) = make_pool(3, "lp3", EcProfile::new(4, 2, 256).unwrap(), "cold");
  let t3 = cluster.preflight_expand(p3).unwrap();
  cluster.commit_expand_persisted(t3).await.unwrap();

  let head_key = ObjKey::parse("sys/pool/topo/head").unwrap();
  assert!(
    meta
      .inner
      .delete(&head_key, DeleteCond::any())
      .await
      .unwrap()
  );

  let (p1r, _) = make_pool(1, "lp", EcProfile::new(4, 2, 256).unwrap(), "standard");
  let (p2r, _) = make_pool(2, "lp2", EcProfile::new(4, 2, 256).unwrap(), "hot");
  let (p3r, _) = make_pool(3, "lp3", EcProfile::new(4, 2, 256).unwrap(), "cold");
  let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![p1r, p2r, p3r])
    .await
    .unwrap();
  assert_eq!(reopened.generation(), 3);
}
