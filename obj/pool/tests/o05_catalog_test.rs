//! O05 acceptance suite: immutable versioned shards, persistent catalog CAS,
//! heterogeneous K+M pools, restart tamper refusal, circuit breaker, and pool lifecycle.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PoolErr,
  PoolState, PutEcOpts, single_drive_profile,
};
use anydb_spi_obj::{
  Checksum, Epoch, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PoolId, PutMode, RangeSpec, SetId,
};
use hio::time::sleep;

#[derive(Clone)]
struct HookStore {
  inner: MemObjStore,
  fail_puts_after: Rc<Cell<Option<usize>>>,
  put_seen: Rc<Cell<usize>>,
  fail_cas_prefix: Rc<Cell<bool>>,
  fail_head_obj: Rc<Cell<bool>>,
  delay_ms: Rc<Cell<u64>>,
  fail_gets: Rc<Cell<bool>>,
}

impl HookStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      fail_puts_after: Rc::new(Cell::new(None)),
      put_seen: Rc::new(Cell::new(0)),
      fail_cas_prefix: Rc::new(Cell::new(false)),
      fail_head_obj: Rc::new(Cell::new(false)),
      delay_ms: Rc::new(Cell::new(0)),
      fail_gets: Rc::new(Cell::new(false)),
    }
  }
}

impl ObjStore for HookStore {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    if self.fail_cas_prefix.get() && key.as_str().starts_with("sys/pool/cas/") {
      return Err(ObjErr::Backend("injected crash before cas".into()));
    }
    if self.fail_head_obj.get() && key.as_str().starts_with("sys/pool/obj/") {
      return Err(ObjErr::Backend("injected crash before obj head".into()));
    }
    if let Some(limit) = self.fail_puts_after.get() {
      let cur = self.put_seen.get();
      if cur >= limit {
        return Err(ObjErr::Backend("injected shard crash".into()));
      }
      self.put_seen.set(cur + 1);
    }
    self.inner.put(key, data, mode).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn list_page(&self, req: &anydb_spi_obj::ListPageReq) -> ObjResult<anydb_spi_obj::ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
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

  let m1 = cluster.put_ec(&key, &v1, PutMode::IfAbsent).await.unwrap();
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v1);

  // Crash after 1 shard write: must still read intact v1.
  drives[1].fail_puts_after.set(Some(0));
  drives[2].fail_puts_after.set(Some(0));
  drives[3].fail_puts_after.set(Some(0));
  drives[4].fail_puts_after.set(Some(0));
  drives[5].fail_puts_after.set(Some(0));
  assert!(cluster.put_ec(&key, &v2, PutMode::Overwrite).await.is_err());
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v1);
  assert_eq!(cluster.head_ec(&key).await.unwrap().version, m1.version);

  // Crash after all shards written, before CAS claim: must still read intact v1.
  for d in &drives {
    d.fail_puts_after.set(None);
  }
  meta.fail_cas_prefix.set(true);
  assert!(cluster.put_ec(&key, &v2, PutMode::Overwrite).await.is_err());
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v1);
  meta.fail_cas_prefix.set(false);

  // Crash after CAS claim, before obj_entry_key publish: must still read intact v1.
  meta.fail_head_obj.set(true);
  assert!(cluster.put_ec(&key, &v2, PutMode::Overwrite).await.is_err());
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v1);
  meta.fail_head_obj.set(false);

  // Stale CAS precondition rejected without overwriting v1.
  assert!(matches!(
    cluster
      .put_ec_cas(
        &key,
        &v2,
        PutEcOpts {
          mode: PutMode::Overwrite,
          checksum: Checksum::crc32c(&v2),
          expected_version: Some(m1.version + 99),
          tier: None,
        },
      )
      .await,
    Err(PoolErr::VersionConflict { .. })
  ));

  // Clean overwrite publishes intact v2.
  let m2 = cluster.put_ec(&key, &v2, PutMode::Overwrite).await.unwrap();
  assert!(m2.version > m1.version);
  assert_eq!(cluster.get_ec(&key).await.unwrap(), v2);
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
  a.put_ec(&k_live, b"persisted-live", PutMode::IfAbsent)
    .await
    .unwrap();
  a.put_ec(&k_del, b"persisted-del", PutMode::IfAbsent)
    .await
    .unwrap();
  assert!(a.delete_ec(&k_del).await.unwrap());
  assert_eq!(
    a.fence_epoch_async("shard-1", Epoch(7)).await.unwrap(),
    Epoch(7)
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
      .put_ec(
        &k_live,
        b"stale",
        PutMode::Fence {
          scope: "shard-1".into(),
          epoch: Epoch(6),
        },
      )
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
      .put_ec_in_tier(&key, &payload, PutMode::IfAbsent, tier)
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
  let wide_cluster = PoolCluster::with_cfg(ClusterCfg {
    max_ec_width: 64,
    ..ClusterCfg::default()
  });
  let tw = wide_cluster.preflight_expand(p_wide).unwrap();
  wide_cluster.commit_expand(tw).unwrap();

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
    .put_ec(&key, &payload, PutMode::IfAbsent)
    .await
    .unwrap();

  // Inject slow responses on cb-d0 to trip Healthy -> Degraded -> CircuitOpen.
  drives[0].delay_ms.set(30);
  for _ in 0..3 {
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  }
  assert_eq!(cluster.drive_health("cb-d0"), DriveHealth::CircuitOpen);

  // Subsequent reads immediately skip cb-d0 without incurring its delay.
  drives[0].delay_ms.set(400);
  let t0 = Instant::now();
  assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
  assert!(t0.elapsed() < Duration::from_millis(100));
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
      .put_ec(&ObjKey::parse("cb/new").unwrap(), b"x", PutMode::IfAbsent)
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
