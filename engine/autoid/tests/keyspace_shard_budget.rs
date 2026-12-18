//! Role keyspace isolation, 64-shard global meta domains and physical extent
//! separation.

pub mod support;

use std::error;

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, GLOBAL_SHARD_CNT, PHYS_EXTENT_BAND_END,
  PHYS_TABLE_BAND_BASE, SysIdAllocator, bounded_sharded_id, global_split,
};
use anydb_base::{EngineKind, OrgId, TimeoutBudget};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use hio::MockRuntime;
use ihash::{HashSet, HashSetExt};
use support::MemAutoIdStore;

type TestResult = Result<(), Box<dyn error::Error>>;

fn allocator() -> Result<SysIdAllocator<MemAutoIdStore>, AutoIdErr> {
  SysIdAllocator::new(MemAutoIdStore::new(), AutoIdCfg::default())
}

#[test]
fn drop_database_keeps_every_engine_role_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(9);
    let engine_li = [
      EngineKind::Pg,
      EngineKind::MariaDb,
      EngineKind::Oracle,
      EngineKind::Valkey,
    ];
    for engine in engine_li {
      assert_eq!(alloc.next_role_id(org, engine, 0, budget).await?.get(), 1);
      assert_eq!(alloc.next_role_id(org, engine, 0, budget).await?.get(), 2);
    }
    for db_id in 1..=3 {
      alloc.remove_db(org.get(), db_id, budget).await?;
    }
    // Drop every resident window so the next role allocation must read the
    // durable watermark that `DROP DATABASE` could have erased.
    alloc.clear();
    for engine in engine_li {
      let after = alloc.next_role_id(org, engine, 0, budget).await?.get();
      assert!(
        after > 2,
        "DROP DATABASE rewound the {engine:?} role watermark to {after}"
      );
    }
    let mut obj_seen = Vec::new();
    for engine in engine_li {
      let key = AutoIdKey::role(org.get(), engine);
      assert_eq!(key.db_id(), 0);
      assert_eq!(key.kind(), AutoIdKind::Role.tag());
      assert!(!obj_seen.contains(&key.object_id()));
      obj_seen.push(key.object_id());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn global_meta_domains_use_disjoint_shards() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let store = MemAutoIdStore::new();
    let node_a = SysIdAllocator::new(store.clone(), AutoIdCfg::default())?;
    let node_b = SysIdAllocator::new(store, AutoIdCfg::default())?;
    let budget = TimeoutBudget::empty();
    let mut db_seen = Vec::new();
    let mut shard_seen = [false; GLOBAL_SHARD_CNT as usize];
    for node in [&node_a, &node_b] {
      for _ in 0..64 {
        let id = node.next_database_id(0, budget).await?.get();
        assert!(id > 0);
        assert!(!db_seen.contains(&id), "database id repeated: {id}");
        db_seen.push(id);
        let (_, shard) = global_split(i64::try_from(id)?).ok_or("negative database id")?;
        shard_seen[shard as usize] = true;
      }
    }
    assert!(
      shard_seen.iter().filter(|hit| **hit).count() >= (GLOBAL_SHARD_CNT / 2) as usize,
      "database ids did not spread over the 64 shards"
    );

    let mut schema_seen = Vec::new();
    let mut table_seen = Vec::new();
    let mut scope_seen = Vec::new();
    for node in [&node_a, &node_b] {
      for _ in 0..32 {
        let schema = node.next_schema_id(0, budget).await?.get();
        assert!(!schema_seen.contains(&schema));
        schema_seen.push(schema);
        let table = node.next_table_id(0, budget).await?.get();
        let col_key = AutoIdKey::column(1, 1, table, 1);
        assert_eq!(col_key.column_table_id(), table);
        assert!(!table_seen.contains(&table));
        table_seen.push(table);
        let scope = node.next_scope_id(0, budget).await?.get();
        assert!(!scope_seen.contains(&scope));
        scope_seen.push(scope);
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn bounded_physical_ids_are_injective_in_the_high_band() -> TestResult {
  let mut id_set = HashSet::new();
  for seq in FIRST_USER_PHYS_TABLE_ID as u64..FIRST_USER_PHYS_TABLE_ID as u64 + 256 {
    for shard in [0, 1, GLOBAL_SHARD_CNT - 1] {
      let id = bounded_sharded_id(seq, shard, PHYS_TABLE_BAND_BASE as u64, i64::MAX as u64)
        .ok_or("bounded id overflow")?;
      assert!(id >= PHYS_TABLE_BAND_BASE);
      assert!(id_set.insert(id), "bounded id repeated: {id}");
    }
  }
  assert_eq!(
    bounded_sharded_id(
      1,
      GLOBAL_SHARD_CNT,
      PHYS_TABLE_BAND_BASE as u64,
      u64::from(u32::MAX)
    ),
    None
  );
  Ok(())
}

#[test]
fn physical_extents_stay_below_sharded_table_ids() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let mut next_start = FIRST_USER_PHYS_TABLE_ID;
    for _ in 0..3 {
      let extent = alloc.next_phys_extent(0, budget).await?;
      assert_eq!(extent.start_phys_id, next_start);
      assert!(extent.end_phys_id <= PHYS_EXTENT_BAND_END);
      next_start = extent.end_phys_id;
      let phys = alloc.next_phys_table_id(0, budget).await?;
      assert!(phys >= PHYS_TABLE_BAND_BASE);
      assert!(!extent.contains(phys));
      // An embedded table stores the physical or logical id directly without 31-bit truncation.
      let col_key = AutoIdKey::column(1, 1, phys as u64, 1);
      assert_eq!(col_key.column_table_id(), phys as u64);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
