//! PF2_05 regression tests: healthy-first drive candidate ordering in
//! `read_chunk_reconstructed`, fallback to `Degraded` drives, `CircuitOpen` skip behavior,
//! and strict error propagation without silent suppression.

use std::{
  cell::Cell,
  io::{Error as StdIoError, ErrorKind},
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveHealth, DriveSpec, ErasureSetCfg, HealthCfg, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::{EcErr, EcProfile};
use hio::Runtime;

#[derive(Clone)]
struct SpyDrive {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
  fail_get: Rc<Cell<bool>>,
}

impl SpyDrive {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      get_cnt: Rc::new(Cell::new(0)),
      fail_get: Rc::new(Cell::new(false)),
    }
  }

  fn clear_count(&self) {
    self.get_cnt.set(0);
  }
}

impl ObjStore for SpyDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
    if self.fail_get.get() {
      return Err(ObjErr::Io(Box::new(StdIoError::new(
        ErrorKind::ConnectionReset,
        "injected drive read failure",
      ))));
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
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn sole_shard_key(drive: &SpyDrive) -> ObjKey {
  let page = drive
    .inner
    .list_page(&ListPageReq::prefix("", 16))
    .await
    .unwrap();
  assert_eq!(page.item_li.len(), 1);
  page.item_li[0].key.clone()
}

#[test]
fn pf2_05_read_chunk_reconstructed_schedules_healthy_drives_before_degraded() {
  let rt = Runtime::new().unwrap();
  rt.block_on(Box::pin(async {
    let profile = EcProfile::new(4, 2, 256).unwrap();
    let drives: Vec<SpyDrive> = (0..profile.total_cnt()).map(|_| SpyDrive::new()).collect();
    let drive_li = drives
      .iter()
      .enumerate()
      .map(|(i, s)| DriveSpec::new(format!("p1-d{i}"), s.clone()))
      .collect();
    let pool_cfg = PoolCfg::new(
      PoolId(1),
      profile,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li,
      }],
    );
    let cfg = ClusterCfg {
      checksum_alg: ChecksumAlg::Crc32c,
      health: HealthCfg {
        slow_threshold: Duration::from_millis(500),
        degraded_threshold: 2,
        trip_threshold: 4,
        cooldown: Duration::from_secs(60),
      },
      ..ClusterCfg::default()
    };
    let cluster = PoolCluster::open(MemObjStore::new(), cfg, vec![pool_cfg])
      .await
      .unwrap();

    let key = ObjKey::parse("pf2_05/healthy-first").unwrap();
    let payload: Vec<u8> = (0..1024_usize)
      .map(|i| ((i * 31 + 7) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &key,
        &payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await
      .unwrap();

    // Save clean copies of shards 0, 1, 2 so we can corrupt & restore deterministically.
    let k0 = sole_shard_key(&drives[0]).await;
    let orig0 = drives[0].inner.get(&k0).await.unwrap().data;
    let k1 = sole_shard_key(&drives[1]).await;
    let orig1 = drives[1].inner.get(&k1).await.unwrap().data;
    let k2 = sole_shard_key(&drives[2]).await;
    let orig2 = drives[2].inner.get(&k2).await.unwrap().data;

    // 1. Degrade d0 via silent corruption (d0 -> Degraded), then restore d0's valid data.
    let mut bad0 = orig0.clone();
    bad0[0] ^= 0xff;
    drives[0]
      .inner
      .put(&k0, &bad0, PutCond::overwrite())
      .await
      .unwrap();
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(cluster.drive_health("p1-d0"), DriveHealth::Degraded);
    drives[0]
      .inner
      .put(&k0, &orig0, PutCond::overwrite())
      .await
      .unwrap();

    // Initial wave must choose Healthy drives [1, 2, 3, 4] and skip Degraded d0.
    for d in &drives {
      d.clear_count();
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(drives[0].get_cnt.get(), 0, "Degraded d0 must not be tried");
    assert_eq!(drives[1].get_cnt.get(), 1);
    assert_eq!(drives[2].get_cnt.get(), 1);
    assert_eq!(drives[3].get_cnt.get(), 1);
    assert_eq!(drives[4].get_cnt.get(), 1);
    assert_eq!(drives[5].get_cnt.get(), 0);

    // `get_stream` uses `read_chunk_reconstructed` and must likewise prefer Healthy drives.
    for d in &drives {
      d.clear_count();
    }
    let mut streamed = Vec::new();
    let n = cluster
      .get_stream(StreamGetReq::new(key.clone()), |chunk| {
        streamed.extend_from_slice(&chunk);
        async { Ok(()) }
      })
      .await
      .unwrap();
    assert_eq!(n, payload.len() as u64);
    assert_eq!(streamed, payload);
    assert_eq!(drives[0].get_cnt.get(), 0);
    assert_eq!(drives[1].get_cnt.get(), 1);
    assert_eq!(drives[2].get_cnt.get(), 1);
    assert_eq!(drives[3].get_cnt.get(), 1);
    assert_eq!(drives[4].get_cnt.get(), 1);

    // 2. Degrade both d0 and d1 concurrently (keep bad0 while corrupting d1, then restore both).
    drives[0]
      .inner
      .put(&k0, &bad0, PutCond::overwrite())
      .await
      .unwrap();
    let mut bad1 = orig1.clone();
    bad1[0] ^= 0xff;
    drives[1]
      .inner
      .put(&k1, &bad1, PutCond::overwrite())
      .await
      .unwrap();
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(cluster.drive_health("p1-d0"), DriveHealth::Degraded);
    assert_eq!(cluster.drive_health("p1-d1"), DriveHealth::Degraded);
    drives[0]
      .inner
      .put(&k0, &orig0, PutCond::overwrite())
      .await
      .unwrap();
    drives[1]
      .inner
      .put(&k1, &orig1, PutCond::overwrite())
      .await
      .unwrap();

    // Only Healthy drives [2, 3, 4, 5] must be read when d0 and d1 are Degraded.
    for d in &drives {
      d.clear_count();
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(drives[0].get_cnt.get(), 0);
    assert_eq!(drives[1].get_cnt.get(), 0);
    assert_eq!(drives[2].get_cnt.get(), 1);
    assert_eq!(drives[3].get_cnt.get(), 1);
    assert_eq!(drives[4].get_cnt.get(), 1);
    assert_eq!(drives[5].get_cnt.get(), 1);

    // 3. When a Healthy drive (d2) fails, reconstruction falls back to Degraded d0 (before d1).
    for d in &drives {
      d.clear_count();
    }
    drives[2].fail_get.set(true);
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(drives[0].get_cnt.get(), 1);
    assert_eq!(drives[1].get_cnt.get(), 0);
    assert_eq!(
      cluster.drive_health("p1-d0"),
      DriveHealth::Healthy,
      "fast fallback read must recover d0 back to Healthy"
    );
    drives[2].fail_get.set(false);

    // 4. Keep CircuitOpen skip rules and valid error propagation intact.
    let mut bad2 = orig2.clone();
    bad2[0] ^= 0xff;
    drives[2]
      .inner
      .put(&k2, &bad2, PutCond::overwrite())
      .await
      .unwrap();
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(cluster.drive_health("p1-d2"), DriveHealth::Degraded);
    drives[2]
      .inner
      .put(&k2, &orig2, PutCond::overwrite())
      .await
      .unwrap();

    cluster.mark_drive_circuit_open("p1-d0");
    cluster.mark_drive_circuit_open("p1-d1");
    for d in &drives {
      d.clear_count();
    }
    assert_eq!(cluster.get_ec(&key).await.unwrap(), payload);
    assert_eq!(drives[0].get_cnt.get(), 0);
    assert_eq!(drives[1].get_cnt.get(), 0);
    assert!(cluster.drive_skipped_cnt("p1-d0") >= 1);
    assert!(cluster.drive_skipped_cnt("p1-d1") >= 1);

    // Failing d0, d1 (CircuitOpen fallback) and d2 (Degraded) must propagate TooManyMissing.
    for d in &drives {
      d.clear_count();
    }
    drives[0].fail_get.set(true);
    drives[1].fail_get.set(true);
    drives[2].fail_get.set(true);
    let err = cluster.get_ec(&key).await.unwrap_err();
    assert!(
      matches!(
        err,
        PoolErr::Ec(EcErr::TooManyMissing {
          missing: 3,
          max_parity: 2
        })
      ),
      "expected TooManyMissing(3, 2), got {err:?}"
    );
    assert_eq!(
      drives[0].get_cnt.get(),
      1,
      "fallback CircuitOpen drive d0 must be attempted before failing"
    );
    assert_eq!(
      drives[1].get_cnt.get(),
      1,
      "fallback CircuitOpen drive d1 must be attempted before failing"
    );

    // Silently corrupting 3 shards (d0, d1, d2) must propagate Corrupt instead of skipping.
    drives[0].fail_get.set(false);
    drives[1].fail_get.set(false);
    drives[2].fail_get.set(false);
    cluster.mark_drive_circuit_open("p1-d0");
    cluster.mark_drive_circuit_open("p1-d1");
    drives[0]
      .inner
      .put(&k0, &bad0, PutCond::overwrite())
      .await
      .unwrap();
    drives[1]
      .inner
      .put(&k1, &bad1, PutCond::overwrite())
      .await
      .unwrap();
    drives[2]
      .inner
      .put(&k2, &bad2, PutCond::overwrite())
      .await
      .unwrap();
    let corrupt_err = cluster.get_ec(&key).await.unwrap_err();
    assert!(
      matches!(corrupt_err, PoolErr::Obj(ObjErr::Corrupt { .. })),
      "expected Corrupt with 3 corrupt shards, got {corrupt_err:?}"
    );
  }));
}
