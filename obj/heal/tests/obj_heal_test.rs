use std::{cell::Cell, mem::size_of, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::{EcCodec, EcProfile};
use anydb_obj_heal::{BitrotHealer, HealCfg, HealErr, PoolRebalancer, RebalanceCfg};
use anydb_spi_obj::{ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec};
use anydb_spi_type::Epoch;

#[derive(Clone)]
struct FaultDrive {
  inner: MemObjStore,
  corrupt_once: Rc<Cell<bool>>,
  put_cnt: Rc<Cell<usize>>,
}

impl FaultDrive {
  fn new(corrupt_once: bool) -> Self {
    Self {
      inner: MemObjStore::new(),
      corrupt_once: Rc::new(Cell::new(corrupt_once)),
      put_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset_put_cnt(&self) {
    self.put_cnt.set(0);
  }

  fn put_cnt(&self) -> usize {
    self.put_cnt.get()
  }
}

impl ObjStore for FaultDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.corrupt_once.get() {
      self.corrupt_once.set(false);
      return Err(ObjErr::Corrupt {
        expected: 0x1111,
        actual: 0x2222,
      });
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(
    &self,
    req: &anydb_spi_obj::ListPageReq,
  ) -> ObjResult<anydb_spi_obj::ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[hio::test]
async fn bitrot_healer_repairs_corrupt_and_missing_ec_shards() {
  assert!(size_of::<HealErr>() <= 96);

  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..5000).map(|i| (i % 251) as u8).collect();
  let encoded = codec.encode(&payload).unwrap();

  let drive_li: Vec<FaultDrive> = (0..6).map(|i| FaultDrive::new(i == 1)).collect();
  let key_li: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("ec/obj1/shard_{i}")).unwrap())
    .collect();

  for i in 0..6 {
    drive_li[i]
      .put(&key_li[i], &encoded[i], PutCond::overwrite())
      .await
      .unwrap();
  }
  // Delete shard 4 to simulate a lost drive alongside corrupt shard 1.
  drive_li[4].delete(&key_li[4]).await.unwrap();
  for d in &drive_li {
    d.reset_put_cnt();
  }

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let stats = healer
    .heal_object(&drive_li, &key_li, payload.len())
    .await
    .unwrap();
  assert_eq!(stats.corrupt_or_missing, 2);
  assert_eq!(stats.rebuilt_shard, 2);
  assert_eq!(stats.rebuilt_obj, 1);

  let total_puts: usize = drive_li.iter().map(FaultDrive::put_cnt).sum();
  assert_eq!(total_puts, stats.corrupt_or_missing);
  for (idx, d) in drive_li.iter().enumerate() {
    let want = usize::from(idx == 1 || idx == 4);
    assert_eq!(d.put_cnt(), want);
  }

  // Every drive now holds exact original shard bytes.
  for i in 0..6 {
    assert_eq!(drive_li[i].get(&key_li[i]).await.unwrap().data, encoded[i]);
  }
}

#[hio::test]
async fn bitrot_healer_single_shard_touches_only_corrupt_drive() {
  let profile = EcProfile::new(4, 2, 1024).unwrap();
  let codec = EcCodec::new(profile).unwrap();
  let payload: Vec<u8> = (0_usize..4096).map(|i| ((i * 7 + 3) % 251) as u8).collect();
  let encoded = codec.encode(&payload).unwrap();

  let drive_li: Vec<FaultDrive> = (0..6).map(|i| FaultDrive::new(i == 2)).collect();
  let key_li: Vec<ObjKey> = (0..6)
    .map(|i| ObjKey::parse(&format!("ec/obj2/shard_{i}")).unwrap())
    .collect();

  for i in 0..6 {
    drive_li[i]
      .put(&key_li[i], &encoded[i], PutCond::overwrite())
      .await
      .unwrap();
    drive_li[i].reset_put_cnt();
  }

  let healer = BitrotHealer::new(codec, HealCfg::default());
  let stats = healer
    .heal_object(&drive_li, &key_li, payload.len())
    .await
    .unwrap();
  assert_eq!(stats.corrupt_or_missing, 1);
  assert_eq!(stats.rebuilt_shard, 1);
  assert_eq!(stats.rebuilt_obj, 1);

  let total_puts: usize = drive_li.iter().map(FaultDrive::put_cnt).sum();
  assert_eq!(total_puts, 1);
  for (idx, d) in drive_li.iter().enumerate() {
    assert_eq!(d.put_cnt(), usize::from(idx == 2));
    assert_eq!(d.get(&key_li[idx]).await.unwrap().data, encoded[idx]);
  }
}

#[hio::test]
async fn pool_rebalancer_migrates_in_bounded_passes() {
  let old_pool = MemObjStore::new();
  let new_pool = MemObjStore::new();
  for i in 0..4_u32 {
    let key = ObjKey::parse(&format!("cold/obj_{i}")).unwrap();
    old_pool
      .put(
        &key,
        format!("payload-{i}").as_bytes(),
        PutCond::if_absent(),
      )
      .await
      .unwrap();
  }

  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 2,
    max_byte_per_pass: 1024,
  });
  let p1 = reb
    .rebalance_prefix(&old_pool, &new_pool, "cold/")
    .await
    .unwrap();
  assert_eq!(p1.migrated, 2);
  assert_eq!(
    old_pool
      .list_page(&anydb_spi_obj::ListPageReq::prefix("cold/", 10))
      .await
      .unwrap()
      .item_li
      .len(),
    2
  );
  assert_eq!(
    new_pool
      .list_page(&anydb_spi_obj::ListPageReq::prefix("cold/", 10))
      .await
      .unwrap()
      .item_li
      .len(),
    2
  );

  let p2 = reb
    .rebalance_prefix(&old_pool, &new_pool, "cold/")
    .await
    .unwrap();
  assert_eq!(p2.migrated, 2);
  assert_eq!(
    old_pool
      .list_page(&anydb_spi_obj::ListPageReq::prefix("cold/", 10))
      .await
      .unwrap()
      .item_li
      .len(),
    0
  );
  assert_eq!(
    new_pool
      .list_page(&anydb_spi_obj::ListPageReq::prefix("cold/", 10))
      .await
      .unwrap()
      .item_li
      .len(),
    4
  );

  for i in 0..4_u32 {
    let key = ObjKey::parse(&format!("cold/obj_{i}")).unwrap();
    assert_eq!(
      new_pool.get(&key).await.unwrap().data,
      format!("payload-{i}").as_bytes()
    );
  }
}
