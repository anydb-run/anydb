//! Root-level BCT regression at a synthetic hundred-million-element scale.
//!
//! Writing one index row per element is not feasible in a unit test, but the
//! rank path only reads the root level, one root group of leaves and the bucket
//! that contains the target. The test therefore seeds the anchor levels of a
//! 120-million-element set directly and keeps a single real index bucket, which
//! exercises exactly the rows a rank query touches.

use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, TenantId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  KeyValue, PhysDb, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ZAddCfg, ZItem, ZRangeBy,
  ZRangeCfg, ZSET_BCT_LEVEL_ROOT, ZSET_BCT_ROOT_FANOUT, ZSET_ENC_EXTERNAL, decode_meta,
  encode_meta, meta_key, sub_key, version_end, zset_bct_key, zset_data_key, zset_index_key,
  zset_meta_empty, zset_sortable_encode,
};
use hio::MockRuntime;

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), tenant(), db())
    .unwrap()
    .with_clock(now_ms);
  Fixture {
    store,
    cluster,
    keyspace,
  }
}

impl Fixture {
  fn meta(&self, key: &[u8]) -> ValkeyMeta {
    let physical = self.keyspace.pack(&meta_key(tenant(), phys(), key));
    let raw = self
      .cluster
      .get_value(&physical, self.cluster.tso_one())
      .unwrap();
    decode_meta(&raw).unwrap()
  }

  fn tag_pair_li(&self, version: u64, tag: SubTag) -> Vec<KeyValue> {
    let begin = sub_key(tenant(), phys(), version, tag, b"");
    let end = version_end(tenant(), phys(), version);
    let physical_begin = self.keyspace.pack(&begin);
    let physical_end = self.keyspace.pack(&end);
    self
      .cluster
      .scan_range(
        &physical_begin,
        &physical_end,
        self.cluster.tso_one(),
        1_000_000,
      )
      .into_iter()
      .map(|(key, value)| (self.keyspace.strip(&key).unwrap().to_vec(), value))
      .filter(|(key, _)| key.get(27) == Some(&tag.tag()))
      .collect()
  }
}

#[test]
fn rank_seek_reads_a_root_level_of_a_hundred_million_element_tree() {
  const LEAF_CNT: u64 = 30_000;
  const LEAF_CAP: u64 = 4_000;
  let f = fixture();
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(0.0, b"seed".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let mut meta = f.meta(b"z");
  meta.encoding = ZSET_ENC_EXTERNAL;
  meta.set_bct_enabled(true);
  meta.exact_len = i64::try_from(LEAF_CNT * LEAF_CAP).unwrap();
  meta.ext_header = zset_meta_empty();

  let total = LEAF_CNT * LEAF_CAP;
  let target_leaf = LEAF_CNT - 1;
  let target_score = 2.0_f64;
  let target_sortable = zset_sortable_encode(target_score);
  let target = b"target".to_vec();
  let fanout = ZSET_BCT_ROOT_FANOUT;
  let mut txn = block_on(f.store.begin_txn()).unwrap();
  txn
    .put(
      &meta_key(tenant(), phys(), b"z"),
      &encode_meta(&meta).unwrap(),
    )
    .unwrap();
  for idx in 0..LEAF_CNT {
    let start = idx * LEAF_CAP;
    let anchor = anydb_valkey_store::zset_bct_key(tenant(), phys(), meta.version, 0, start);
    let mut value = [0_u8; 16];
    value[..8].copy_from_slice(&start.to_be_bytes());
    value[8..].copy_from_slice(&LEAF_CAP.to_be_bytes());
    txn.put(&anchor, &value).unwrap();
  }
  let root_cnt = LEAF_CNT.div_ceil(fanout);
  for idx in 0..root_cnt {
    let first_leaf = idx * fanout;
    let start = first_leaf * LEAF_CAP;
    let leaf_span = (LEAF_CNT - first_leaf).min(fanout);
    let count = leaf_span * LEAF_CAP;
    let anchor = zset_bct_key(tenant(), phys(), meta.version, ZSET_BCT_LEVEL_ROOT, start);
    let mut value = [0_u8; 16];
    value[..8].copy_from_slice(&start.to_be_bytes());
    value[8..].copy_from_slice(&count.to_be_bytes());
    txn.put(&anchor, &value).unwrap();
  }
  let index = zset_index_key(tenant(), phys(), meta.version, target_sortable, &target);
  txn.put(&index, &[]).unwrap();
  let data = zset_data_key(tenant(), phys(), meta.version, &target);
  txn.put(&data, &target_score.to_le_bytes()).unwrap();
  block_on(txn.commit()).unwrap();

  let rank = block_on(f.store.zrank(b"z", &target))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(rank, target_leaf * LEAF_CAP);
  assert_eq!(rank, total - LEAF_CAP);

  let page_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: i64::try_from(rank).unwrap(),
      stop: i64::try_from(rank).unwrap(),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(page_li.len(), 1);
  assert_eq!(page_li[0].member, target);

  let root_li = f.tag_pair_li(meta.version, SubTag::Bct);
  let root_pair_li: Vec<&KeyValue> = root_li
    .iter()
    .filter(|(key, _)| key[28] == ZSET_BCT_LEVEL_ROOT)
    .collect();
  assert_eq!(
    u64::try_from(root_pair_li.len()).unwrap(),
    root_cnt,
    "one root covers at most {fanout} leaves"
  );
  let root_sum: u64 = root_pair_li
    .iter()
    .map(|(_, raw)| u64::from_be_bytes(raw[8..16].try_into().unwrap()))
    .sum();
  assert_eq!(root_sum, total);
}
