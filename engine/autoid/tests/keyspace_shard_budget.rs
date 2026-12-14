//! Role keyspace isolation, 64-shard global meta domains, physical extent
//! separation and budget-bounded pool waits.

pub mod support;

use std::{
  error,
  time::{Duration, Instant},
};

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, GLOBAL_SHARD_CNT, PHYS_EXTENT_BAND_END,
  PHYS_TABLE_BAND_BASE, SysIdAllocator, bounded_sharded_id, global_split, pool_channel,
};
use anydb_base::{EngineKind, TenantId, TimeoutBudget, TimeoutKind};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_kv::KvError;
use hio::MockRuntime;
use ihash::{HashSet, HashSetExt};
use support::MemAutoIdStore;

type TestResult = Result<(), Box<dyn error::Error>>;

fn allocator() -> Result<SysIdAllocator<MemAutoIdStore>, AutoIdErr> {
  SysIdAllocator::new(MemAutoIdStore::new(), AutoIdCfg::default())
}

/// Statement budget that lets one immediate ring send through but expires
/// before a reply that nobody serves.
fn short_budget() -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(5)), None, None)
}

fn timed_out(err: &AutoIdErr) -> bool {
  matches!(err, AutoIdErr::Kv(KvError::Timeout(TimeoutKind::Statement)))
}

#[test]
fn drop_database_keeps_every_engine_role_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let tenant = TenantId::new(9);
    let engine_li = [
      EngineKind::Pg,
      EngineKind::MariaDb,
      EngineKind::Oracle,
      EngineKind::Valkey,
    ];
    for engine in engine_li {
      assert_eq!(
        alloc.next_role_id(tenant, engine, 0, budget).await?.get(),
        1
      );
      assert_eq!(
        alloc.next_role_id(tenant, engine, 0, budget).await?.get(),
        2
      );
    }
    for db_id in 1..=3 {
      alloc.remove_db(tenant.get(), db_id, budget).await?;
    }
    // Drop every resident window so the next role allocation must read the
    // durable watermark that `DROP DATABASE` could have erased.
    alloc.clear();
    for engine in engine_li {
      let after = alloc.next_role_id(tenant, engine, 0, budget).await?.get();
      assert!(
        after > 2,
        "DROP DATABASE rewound the {engine:?} role watermark to {after}"
      );
    }
    let mut seq_seen = Vec::new();
    for engine in engine_li {
      let key = AutoIdKey::role(tenant.get(), engine);
      assert_eq!(key.db_id(), 0);
      assert!(!seq_seen.contains(&key.seq_id()));
      seq_seen.push(key.seq_id());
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
        assert!(table <= AutoIdKey::MAX_COLUMN_TABLE_ID);
        AutoIdKey::column(1, 1, table, 1)?;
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
      let id = bounded_sharded_id(
        seq,
        shard,
        PHYS_TABLE_BAND_BASE as u64,
        AutoIdKey::MAX_COLUMN_TABLE_ID,
      )
      .ok_or("bounded id overflow")?;
      assert!(id >= PHYS_TABLE_BAND_BASE);
      assert!(id <= AutoIdKey::MAX_COLUMN_TABLE_ID as i64);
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
      assert!(phys <= AutoIdKey::MAX_COLUMN_TABLE_ID as i64);
      assert!(!extent.contains(phys));
      // An embedded table stores the physical id beside a 32-bit column.
      AutoIdKey::column(1, 1, phys as u64, 1)?;
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn pool_client_stops_at_the_statement_budget_and_server_records_abandonment() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let alloc = allocator()?;
    let (mut server, client) = pool_channel(alloc);
    let key = AutoIdKey::system(AutoIdKind::Int8, 7, 0);

    let acquire = client
      .acquire(key, AutoIdKind::Int8, 4, short_budget())
      .await;
    assert!(
      acquire.as_ref().is_err_and(timed_out),
      "client must stop at its budget: {acquire:?}"
    );
    assert_eq!(server.abandoned_cnt(), 0);
    assert!(server.serve_one(0, TimeoutBudget::empty()).await?);
    assert_eq!(server.abandoned_cnt(), 1);
    let acquire_diag = server.last_abandon().ok_or("missing acquire abandon")?;
    assert_eq!(acquire_diag.key, key);
    assert_eq!(acquire_diag.kind, AutoIdKind::Int8);
    assert_eq!(acquire_diag.lost, 4);

    let reset = client
      .reset(key, AutoIdKind::Int8, 100, short_budget())
      .await;
    assert!(
      reset.as_ref().is_err_and(timed_out),
      "reset must stop at its budget: {reset:?}"
    );
    assert!(server.serve_one(0, TimeoutBudget::empty()).await?);
    assert_eq!(server.abandoned_cnt(), 2);
    let reset_diag = server.last_abandon().ok_or("missing reset abandon")?;
    assert_eq!(reset_diag.lost, 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
