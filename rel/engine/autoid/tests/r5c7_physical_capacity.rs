//! Boundary, overflow, recovery and KV key-encoding audits for 64-bit
//! physical table identifiers (`0_base_r5c7`).

use std::error;

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, GLOBAL_SHARD_CNT, KvAutoIdStore,
  PHYS_TABLE_BAND_BASE, SysIdAllocator, bounded_sharded_id,
};
use anydb_base::{PHYS_EXTENT_BAND_END, TimeoutBudget};
use anydb_catalog::{FIRST_USER_PHYS_TABLE_ID, autoid_key, table_boundary, table_range};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_store::row_prefix;
use hio::MockRuntime;
use ihash::{HashSet, HashSetExt};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestAllocator = SysIdAllocator<KvAutoIdStore<ScopedMemKvStore>>;

fn allocator(store: ScopedMemKvStore) -> Result<TestAllocator, Box<dyn error::Error>> {
  Ok(SysIdAllocator::new(
    KvAutoIdStore::new(store),
    AutoIdCfg::default(),
  )?)
}

async fn seed_phys_table_shards(
  store: &ScopedMemKvStore,
  watermark: i64,
) -> Result<(), Box<dyn error::Error>> {
  let mut txn = store.begin(None).await?;
  let mut fence_li = Vec::with_capacity(usize::try_from(GLOBAL_SHARD_CNT)?);
  for shard in 0..GLOBAL_SHARD_CNT {
    let key = autoid_key(0, shard, AutoIdKind::PhysTable.tag(), 0, 0);
    fence_li.push(store.shard_fence(&key)?);
    txn.put(key, watermark.to_be_bytes().to_vec())?;
  }
  txn.commit(&fence_li, None).await?;
  Ok(())
}

async fn seed_phys_extent_watermark(
  store: &ScopedMemKvStore,
  watermark: i64,
) -> Result<(), Box<dyn error::Error>> {
  let key = autoid_key(0, 0, AutoIdKind::PhysExtent.tag(), 0, 0);
  let fence = store.shard_fence(&key)?;
  let mut txn = store.begin(None).await?;
  txn.put(key, watermark.to_be_bytes().to_vec())?;
  txn.commit(&[fence], None).await?;
  Ok(())
}

#[test]
fn phys_table_id_allocates_and_recovers_above_32bit_boundaries() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base = u64::try_from(PHYS_TABLE_BAND_BASE)?;
    let boundary_li = [
      (1_u64 << 31) - 1,
      1_u64 << 31,
      u64::from(u32::MAX),
      u64::from(u32::MAX) + 1,
    ];
    for target in boundary_li {
      let cluster = MockKvCluster::new();
      let store = cluster.scoped_by_name("anydb")?;
      let seq_before = (target - base) / GLOBAL_SHARD_CNT;
      seed_phys_table_shards(&store, i64::try_from(seq_before.saturating_sub(1))?).await?;

      let node_a = allocator(store.clone())?;
      let node_b = allocator(store.clone())?;
      let budget = TimeoutBudget::empty();
      let mut seen = HashSet::new();
      let mut saw_above = false;

      for _ in 0..128 {
        let id = node_a.next_phys_table_id(0, budget).await?;
        assert!(id >= PHYS_TABLE_BAND_BASE);
        assert!(seen.insert(id), "duplicate id {id}");
        if u64::try_from(id)? >= target {
          saw_above = true;
        }
      }
      assert!(saw_above, "never crossed boundary {target}");

      // Simulated node restart on a fresh allocator sees durable watermarks
      // above the previously allocated values and emits disjoint > 32-bit ids.
      let restarted = allocator(store)?;
      for _ in 0..64 {
        let id_b = node_b.next_phys_table_id(0, budget).await?;
        let id_r = restarted.next_phys_table_id(0, budget).await?;
        assert!(seen.insert(id_b), "node_b reused id {id_b}");
        assert!(seen.insert(id_r), "restarted node reused id {id_r}");
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn phys_table_id_tail_overflows_without_negative_wrap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base = u64::try_from(PHYS_TABLE_BAND_BASE)?;
    let max_u64 = u64::try_from(i64::MAX)?;

    // Pick a shard sequence whose `base + seq * 64 + shard` fits below
    // `i64::MAX` for low shards and exceeds `i64::MAX` on `seq + 1` or high shards.
    let max_seq = (max_u64 - base) / GLOBAL_SHARD_CNT;
    let first_over = bounded_sharded_id(max_seq + 1, 0, base, max_u64);
    assert_eq!(first_over, None);

    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    seed_phys_table_shards(&store, i64::try_from(max_seq - 1)?).await?;
    let node = allocator(store)?;
    let budget = TimeoutBudget::empty();

    let mut last_ok = 0_i64;
    let mut saw_overflow = false;
    for _ in 0..(GLOBAL_SHARD_CNT * 2) {
      match node.next_phys_table_id(0, budget).await {
        Ok(id) => {
          assert!(id > 0);
          assert!(id >= PHYS_TABLE_BAND_BASE);
          last_ok = id;
        }
        Err(AutoIdErr::Overflow { max }) => {
          assert_eq!(max, i64::try_from(max_seq)?);
          saw_overflow = true;
          break;
        }
        Err(other) => return Err(other.into()),
      }
    }
    assert!(last_ok > i64::from(i32::MAX));
    assert!(saw_overflow, "expected tail exhaustion error at i64::MAX");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn phys_extent_domain_stays_strictly_below_2_to_30_while_64bit_table_encodes_cleanly() -> TestResult
{
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    seed_phys_extent_watermark(&store, PHYS_EXTENT_BAND_END - 65_537).await?;
    let node = allocator(store.clone())?;
    let budget = TimeoutBudget::empty();

    let extent = node.next_phys_extent(0, budget).await?;
    assert!(extent.start_phys_id >= FIRST_USER_PHYS_TABLE_ID);
    assert!(extent.end_phys_id <= PHYS_EXTENT_BAND_END);
    assert_eq!(extent.end_phys_id, PHYS_EXTENT_BAND_END);
    assert!(matches!(
      node.next_phys_extent(0, budget).await,
      Err(AutoIdErr::Overflow { max }) if max == PHYS_EXTENT_BAND_END - 1
    ));

    // Restarting must keep the extent domain fenced instead of wrapping.
    let restarted = allocator(store)?;
    assert!(matches!(
      restarted.next_phys_extent(0, budget).await,
      Err(AutoIdErr::Overflow { max }) if max == PHYS_EXTENT_BAND_END - 1
    ));

    // Key codec and catalog boundaries preserve ordering and uniqueness across
    // 31-bit, 32-bit, and 63-bit positive `i64` physical table identifiers.
    let codec = cluster.codec("anydb")?;
    let id_li = [
      (1_i64 << 31) - 1,
      1_i64 << 31,
      i64::from(u32::MAX),
      i64::from(u32::MAX) + 1,
      (1_i64 << 48) + 7,
      i64::MAX,
    ];
    let mut prev_bound: Option<Vec<u8>> = None;
    for id in id_li {
      let bound = table_boundary(id);
      let packed = codec.pack_key(&bound);
      let unpacked = codec.strip_key(&packed)?;
      assert_eq!(unpacked, bound.as_slice());

      if let Some(prev) = prev_bound {
        assert!(prev < packed, "packed boundary order broke at {id}");
      }
      prev_bound = Some(packed);

      let (range_start, range_end) = table_range(id).to_kv_bounds();
      assert_eq!(range_start, bound);
      if id < i64::MAX {
        assert!(!range_end.is_empty() && range_start < range_end);
      } else {
        assert_eq!(range_end, vec![b'u']);
      }

      let mut row_key = row_prefix(id);
      row_key.extend_from_slice(b"row");
      assert!(row_key.starts_with(&bound));
      let col_key = AutoIdKey::column(1, 1, u64::try_from(id)?, 1);
      assert_eq!(col_key.column_table_id(), u64::try_from(id)?);
      let packed_row = codec.pack_key(&row_key);
      let packed_range = codec.pack_range(&range_start, &range_end);
      assert!(packed_row >= packed_range.0 && packed_row < packed_range.1);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
