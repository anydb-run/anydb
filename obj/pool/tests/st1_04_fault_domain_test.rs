//! ST1_04 regression tests for synchronous distinct failure-domain durability budgets.

use std::{
  cell::Cell,
  future::poll_fn,
  rc::Rc,
  task::Poll,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr, PutEcOpts,
  single_drive_profile,
};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;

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

#[derive(Default)]
struct DriveStats {
  put_cnt: Cell<usize>,
  head_cnt: Cell<usize>,
  get_cnt: Cell<usize>,
}

#[derive(Clone)]
struct TestDrive {
  inner: MemObjStore,
  stats: Rc<DriveStats>,
  fail_put: Rc<Cell<bool>>,
  inflight: Rc<Cell<usize>>,
  peak_inflight: Rc<Cell<usize>>,
}

impl TestDrive {
  fn new() -> Self {
    Self::with_tracker(Rc::new(Cell::new(0)), Rc::new(Cell::new(0)))
  }

  fn with_tracker(inflight: Rc<Cell<usize>>, peak_inflight: Rc<Cell<usize>>) -> Self {
    Self {
      inner: MemObjStore::new(),
      stats: Rc::new(DriveStats::default()),
      fail_put: Rc::new(Cell::new(false)),
      inflight,
      peak_inflight,
    }
  }
}

impl ObjStore for TestDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.stats.put_cnt.set(self.stats.put_cnt.get() + 1);
    let cur = self.inflight.get() + 1;
    self.inflight.set(cur);
    if cur > self.peak_inflight.get() {
      self.peak_inflight.set(cur);
    }
    yield_once().await;
    let result = if self.fail_put.get() {
      Err(ObjErr::Backend("injected put failure".into()))
    } else {
      self.inner.put(key, data, cond).await
    };
    self.inflight.set(self.inflight.get().saturating_sub(1));
    result
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.stats.get_cnt.set(self.stats.get_cnt.get() + 1);
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.stats.head_cnt.set(self.stats.head_cnt.get() + 1);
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

fn build_pool(profile: EcProfile, endpoints: &[&str], drives: &[TestDrive]) -> PoolCfg<TestDrive> {
  let drive_li = endpoints
    .iter()
    .zip(drives)
    .map(|(ep, drive)| DriveSpec::new(*ep, drive.clone()))
    .collect();
  PoolCfg::new(
    PoolId(1),
    profile,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

async fn open_with_cfg(
  cfg: ClusterCfg,
  profile: EcProfile,
  endpoints: &[&str],
) -> (PoolCluster<TestDrive, MemObjStore>, Vec<TestDrive>) {
  let inflight = Rc::new(Cell::new(0));
  let peak_inflight = Rc::new(Cell::new(0));
  let drives: Vec<TestDrive> = (0..endpoints.len())
    .map(|_| TestDrive::with_tracker(inflight.clone(), peak_inflight.clone()))
    .collect();
  let pool = build_pool(profile, endpoints, &drives);
  let cluster = PoolCluster::with_meta_store(MemObjStore::new(), cfg);
  let ticket = cluster.preflight_expand(pool).unwrap();
  cluster.commit_expand_persisted(ticket).await.unwrap();
  (cluster, drives)
}

fn put_opts(data: &[u8]) -> PutEcOpts<'_> {
  PutEcOpts {
    cond: PutCond::if_absent(),
    checksum: Checksum::compute(ChecksumAlg::Crc32c, data),
    tier: None,
  }
}

async fn write_with_failures(
  cluster: &PoolCluster<TestDrive, MemObjStore>,
  drives: &[TestDrive],
  fail_idx_li: &[usize],
  key: &ObjKey,
  data: &[u8],
) -> Result<(ObjMeta, u8), PoolErr> {
  for (idx, drive) in drives.iter().enumerate() {
    drive.fail_put.set(fail_idx_li.contains(&idx));
  }
  let res = cluster
    .put_ec_with_fault_margin(key, data, put_opts(data))
    .await;
  for drive in drives {
    drive.fail_put.set(false);
  }
  res
}

fn payload(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add((i * 17 % 251) as u8))
    .collect()
}

#[hio::test]
async fn budget_zero_margins_and_reopen_domain_loss_readability() {
  let meta = MemObjStore::new();
  let cfg = ClusterCfg::default();
  assert!(cfg.is_zero_fault_tolerance());
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let endpoints = ["h0#d0", "h1#d0", "h2#d0", "h3#d0", "h4#d0", "h5#d0"];
  let drives: Vec<TestDrive> = (0..6).map(|_| TestDrive::new()).collect();
  let pool_cfg = build_pool(profile, &endpoints, &drives);
  let cluster = PoolCluster::open(meta.clone(), cfg, vec![pool_cfg.clone()])
    .await
    .unwrap();
  assert_eq!(cluster.fault_domain_budget(), 0);
  assert_eq!(cluster.validate_fault_domain_budget().unwrap(), 0);

  let k6 = ObjKey::parse("st104/six").unwrap();
  let k5 = ObjKey::parse("st104/five").unwrap();
  let k4 = ObjKey::parse("st104/four").unwrap();
  let k3 = ObjKey::parse("st104/three").unwrap();
  let p6 = payload(1, 2048);
  let p5 = payload(2, 2048);
  let p4 = payload(3, 2048);
  let p3 = payload(4, 2048);

  let (_, m6) = write_with_failures(&cluster, &drives, &[], &k6, &p6)
    .await
    .unwrap();
  let (_, m5) = write_with_failures(&cluster, &drives, &[5], &k5, &p5)
    .await
    .unwrap();
  let (_, m4) = write_with_failures(&cluster, &drives, &[4, 5], &k4, &p4)
    .await
    .unwrap();
  let err = write_with_failures(&cluster, &drives, &[3, 4, 5], &k3, &p3)
    .await
    .unwrap_err();
  assert_eq!((m6, m5, m4), (2, 1, 0));
  assert!(
    matches!(
      err,
      PoolErr::WriteQuorumFailed {
        needed: 4,
        succeeded: 3
      }
    ),
    "expected WriteQuorumFailed(4, 3), got {err:?}"
  );

  for drive in &drives {
    drive.fail_put.set(false);
  }
  let reopened = PoolCluster::open_existing(meta, cfg, vec![pool_cfg])
    .await
    .unwrap();
  // k6 has 6 shards: 2 offline drives still leave K=4 readable shards.
  for ep in &endpoints[0..2] {
    assert!(reopened.set_drive_online(ep, false));
  }
  assert_eq!(reopened.get_ec(&k6).await.unwrap(), p6);
  for ep in &endpoints[0..2] {
    assert!(reopened.set_drive_online(ep, true));
  }

  // k5 has 5 shards on drives 0..5: 2 offline written drives leave 3 < K.
  for ep in &endpoints[0..2] {
    assert!(reopened.set_drive_online(ep, false));
  }
  assert!(reopened.get_ec(&k5).await.is_err());
  for ep in &endpoints[0..2] {
    assert!(reopened.set_drive_online(ep, true));
  }

  // Restored drives are online again: 1 offline drive leaves 4 shards for k5.
  assert!(reopened.set_drive_online(endpoints[0], false));
  assert_eq!(reopened.get_ec(&k5).await.unwrap(), p5);
  assert!(reopened.set_drive_online(endpoints[0], true));

  // k4 has 4 shards on drives 0..4: 1 offline written drive leaves 3 < K.
  assert!(reopened.set_drive_online(endpoints[0], false));
  assert!(reopened.get_ec(&k4).await.is_err());
}

#[hio::test]
async fn explicit_fault_budget_rejects_under_confirmed_writes() {
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let endpoints = ["h0#d0", "h1#d0", "h2#d0", "h3#d0", "h4#d0", "h5#d0"];

  let (cluster2, drives2) = open_with_cfg(
    ClusterCfg::default().with_fault_domain_budget(2),
    profile,
    &endpoints,
  )
  .await;
  let k6 = ObjKey::parse("st104/f2-six").unwrap();
  let (_, margin) = write_with_failures(&cluster2, &drives2, &[], &k6, &payload(10, 2048))
    .await
    .unwrap();
  assert_eq!(margin, 2);
  for (fail_li, succeeded) in [(&[5][..], 5), (&[4, 5][..], 4), (&[3, 4, 5][..], 3)] {
    let key = ObjKey::parse(&format!("st104/f2-{succeeded}")).unwrap();
    let err = write_with_failures(&cluster2, &drives2, fail_li, &key, &payload(11, 2048))
      .await
      .unwrap_err();
    assert!(
      matches!(
        err,
        PoolErr::WriteQuorumFailed {
          needed: 6,
          succeeded: s
        } if s == succeeded
      ),
      "f=2 with {succeeded} confirmed must fail needing 6, got {err:?}"
    );
    assert!(cluster2.get_ec(&key).await.is_err());
  }

  let (cluster1, drives1) = open_with_cfg(
    ClusterCfg::default().with_fault_domain_budget(1),
    profile,
    &endpoints,
  )
  .await;
  let k_ok6 = ObjKey::parse("st104/f1-six").unwrap();
  let (_, m6) = write_with_failures(&cluster1, &drives1, &[], &k_ok6, &payload(12, 2048))
    .await
    .unwrap();
  let k_ok5 = ObjKey::parse("st104/f1-five").unwrap();
  let (_, m5) = write_with_failures(&cluster1, &drives1, &[5], &k_ok5, &payload(13, 2048))
    .await
    .unwrap();
  assert_eq!((m6, m5), (2, 1));
  for (fail_li, succeeded) in [(&[4, 5][..], 4), (&[3, 4, 5][..], 3)] {
    let key = ObjKey::parse(&format!("st104/f1-{succeeded}")).unwrap();
    let err = write_with_failures(&cluster1, &drives1, fail_li, &key, &payload(14, 2048))
      .await
      .unwrap_err();
    assert!(
      matches!(
        err,
        PoolErr::WriteQuorumFailed {
          needed: 5,
          succeeded: s
        } if s == succeeded
      ),
      "f=1 with {succeeded} confirmed must fail needing 5, got {err:?}"
    );
  }
}

#[hio::test]
async fn multi_drive_same_host_domains_enforce_static_and_confirm_checks() {
  let profile = EcProfile::new(4, 2, 256).unwrap();

  let two_host_ep = ["h1#d0", "h1#d1", "h1#d2", "h2#d0", "h2#d1", "h2#d2"];
  let two_host_drives: Vec<TestDrive> = (0..6).map(|_| TestDrive::new()).collect();
  let two_host_pool = build_pool(profile, &two_host_ep, &two_host_drives);
  assert_eq!(two_host_pool.max_fault_domain_tolerance(), 0);
  assert!(matches!(
    two_host_pool.validate_fault_domain_budget(1, None),
    Err(PoolErr::InvalidProfile(_))
  ));
  let (cluster_two, drives_two) = open_with_cfg(
    ClusterCfg::default().with_fault_domain_budget(1),
    profile,
    &two_host_ep,
  )
  .await;
  let data_two = payload(20, 2048);
  let err = cluster_two
    .put_ec_with_fault_margin(
      &ObjKey::parse("st104/two-host").unwrap(),
      &data_two,
      put_opts(&data_two),
    )
    .await
    .unwrap_err();
  assert!(matches!(err, PoolErr::InvalidProfile(_)));
  assert!(drives_two.iter().all(|d| d.stats.put_cnt.get() == 0));

  let three_host_ep = ["h1#d0", "h2#d0", "h3#d0", "h1#d1", "h2#d1", "h3#d1"];
  let (cluster_three, drives_three) = open_with_cfg(
    ClusterCfg::default().with_fault_domain_budget(1),
    profile,
    &three_host_ep,
  )
  .await;
  let k6 = ObjKey::parse("st104/three-host-six").unwrap();
  let (_, margin) =
    write_with_failures(&cluster_three, &drives_three, &[], &k6, &payload(21, 2048))
      .await
      .unwrap();
  assert_eq!(margin, 1);
  let k5 = ObjKey::parse("st104/three-host-five").unwrap();
  let err = write_with_failures(&cluster_three, &drives_three, &[5], &k5, &payload(22, 2048))
    .await
    .unwrap_err();
  assert!(
    matches!(
      err,
      PoolErr::WriteQuorumFailed {
        needed: 6,
        succeeded: 5
      }
    ),
    "expected WriteQuorumFailed(6, 5), got {err:?}"
  );

  let (cluster_three_static, drives_three_static) = open_with_cfg(
    ClusterCfg::default().with_fault_domain_budget(2),
    profile,
    &three_host_ep,
  )
  .await;
  let k_bad = ObjKey::parse("st104/three-host-f2").unwrap();
  let data_bad = payload(23, 2048);
  let err = cluster_three_static
    .put_ec_with_fault_margin(&k_bad, &data_bad, put_opts(&data_bad))
    .await
    .unwrap_err();
  assert!(matches!(err, PoolErr::InvalidProfile(_)));
  assert!(
    drives_three_static
      .iter()
      .all(|d| d.stats.put_cnt.get() == 0)
  );

  let five_host_ep = ["h0#d0", "h0#d1", "h1#d0", "h2#d0", "h3#d0", "h4#d0"];
  let five_host_drives: Vec<TestDrive> = (0..6).map(|_| TestDrive::new()).collect();
  let five_host_pool = build_pool(profile, &five_host_ep, &five_host_drives);
  assert_eq!(five_host_pool.max_fault_domain_tolerance(), 1);
  assert_eq!(
    five_host_pool
      .validate_fault_domain_budget(1, None)
      .unwrap(),
    1
  );
  let (cluster_five, drives_five) = open_with_cfg(
    ClusterCfg::default().with_fault_domain_budget(1),
    profile,
    &five_host_ep,
  )
  .await;
  let k_ok = ObjKey::parse("st104/five-host-balanced").unwrap();
  let (_, margin) =
    write_with_failures(&cluster_five, &drives_five, &[1], &k_ok, &payload(24, 2048))
      .await
      .unwrap();
  assert_eq!(margin, 1);
  let k_skew = ObjKey::parse("st104/five-host-skewed").unwrap();
  let err = write_with_failures(
    &cluster_five,
    &drives_five,
    &[5],
    &k_skew,
    &payload(25, 2048),
  )
  .await
  .unwrap_err();
  assert!(
    matches!(
      err,
      PoolErr::WriteQuorumFailed {
        needed: 6,
        succeeded: 5
      }
    ),
    "expected skewed 5/6 confirmation to fail, got {err:?}"
  );
}

#[hio::test]
async fn non_redundant_and_metadata_budget_checks() {
  assert_eq!(ClusterCfg::meta_quorum_fault_tolerance(&[1]), 0);
  assert_eq!(ClusterCfg::meta_quorum_fault_tolerance(&[2, 1]), 0);
  assert_eq!(ClusterCfg::meta_quorum_fault_tolerance(&[1, 1, 1]), 1);
  assert_eq!(ClusterCfg::meta_quorum_fault_tolerance(&[1, 1, 1, 1, 1]), 2);

  let direct = single_drive_profile(256);
  let (cluster_direct, drives_direct) =
    open_with_cfg(ClusterCfg::default(), direct, &["solo#d0"]).await;
  assert_eq!(cluster_direct.fault_domain_budget(), 0);
  let k_direct = ObjKey::parse("st104/direct-ok").unwrap();
  let (_, margin) = cluster_direct
    .put_ec_with_fault_margin(&k_direct, b"solo", put_opts(b"solo"))
    .await
    .unwrap();
  assert_eq!(margin, 0);
  assert_eq!(drives_direct[0].stats.put_cnt.get(), 1);

  let (cluster_direct_bad, drives_direct_bad) = open_with_cfg(
    ClusterCfg::default().with_fault_domain_budget(1),
    direct,
    &["solo#d0"],
  )
  .await;
  let k_bad = ObjKey::parse("st104/direct-f1").unwrap();
  let err = cluster_direct_bad
    .put_ec_with_fault_margin(&k_bad, b"solo", put_opts(b"solo"))
    .await
    .unwrap_err();
  assert!(matches!(err, PoolErr::InvalidProfile(_)));
  assert_eq!(drives_direct_bad[0].stats.put_cnt.get(), 0);

  let profile = EcProfile::new(4, 2, 256).unwrap();
  let endpoints = ["h0#d0", "h1#d0", "h2#d0", "h3#d0", "h4#d0", "h5#d0"];
  let (cluster_meta_bad, drives_meta_bad) = open_with_cfg(
    ClusterCfg::default()
      .with_fault_domain_budget(1)
      .with_meta_fault_tolerance(Some(0)),
    profile,
    &endpoints,
  )
  .await;
  let k_meta_bad = ObjKey::parse("st104/meta-bad").unwrap();
  let data_bad = payload(30, 2048);
  let err = cluster_meta_bad
    .put_ec_with_fault_margin(&k_meta_bad, &data_bad, put_opts(&data_bad))
    .await
    .unwrap_err();
  assert!(matches!(err, PoolErr::InvalidProfile(_)));
  assert!(drives_meta_bad.iter().all(|d| d.stats.put_cnt.get() == 0));

  let (cluster_meta_cap, drives_meta_cap) = open_with_cfg(
    ClusterCfg::default()
      .with_fault_domain_budget(0)
      .with_meta_fault_tolerance(Some(0)),
    profile,
    &endpoints,
  )
  .await;
  let k_cap = ObjKey::parse("st104/meta-cap").unwrap();
  let data_cap = payload(31, 2048);
  let (_, margin) = cluster_meta_cap
    .put_ec_with_fault_margin(&k_cap, &data_cap, put_opts(&data_cap))
    .await
    .unwrap();
  assert_eq!(margin, 0);
  assert_eq!(drives_meta_cap.len(), 6);
}

#[hio::test]
async fn healthy_write_is_single_concurrent_round_without_extra_probes() {
  let profile = EcProfile::new(4, 2, 256).unwrap();
  let endpoints = ["h0#d0", "h1#d0", "h2#d0", "h3#d0", "h4#d0", "h5#d0"];
  let (cluster, drives) = open_with_cfg(
    ClusterCfg::default().with_fault_domain_budget(2),
    profile,
    &endpoints,
  )
  .await;
  let key = ObjKey::parse("st104/healthy-round").unwrap();
  let data = payload(40, 2048);
  let started = Instant::now();
  let (_, margin) = cluster
    .put_ec_with_fault_margin(&key, &data, put_opts(&data))
    .await
    .unwrap();
  assert_eq!(margin, 2);
  assert!(
    started.elapsed() < Duration::from_millis(100),
    "healthy write stalled for {:?}",
    started.elapsed()
  );
  for (idx, drive) in drives.iter().enumerate() {
    assert_eq!(drive.stats.put_cnt.get(), 1, "drive {idx} put count");
    assert_eq!(drive.stats.head_cnt.get(), 0, "drive {idx} head count");
    assert_eq!(drive.stats.get_cnt.get(), 0, "drive {idx} get count");
    assert_eq!(
      drive.peak_inflight.get(),
      6,
      "drive {idx} peak in-flight put count"
    );
  }
}
