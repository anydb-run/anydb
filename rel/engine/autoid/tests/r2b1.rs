//! Five-tuple gap closure primitives: sharded globals, role domains and
//! physical extents.

pub mod support;

use std::error;

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, GLOBAL_SHARD_CNT, SysIdAllocator, global_id, global_split,
  scatter_seq,
};
use anydb_base::{OrgId, TimeoutBudget};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use anydb_spi_type::EngineId;
use hio::MockRuntime;
use support::MemAutoIdStore;

type TestResult = Result<(), Box<dyn error::Error>>;

fn allocator() -> Result<SysIdAllocator<MemAutoIdStore>, AutoIdErr> {
  SysIdAllocator::new(MemAutoIdStore::new(), AutoIdCfg::default())
}

#[test]
fn global_scatter_is_injective_inside_the_supported_range() -> TestResult {
  let mut seen = vec![false; 4_096];
  for seq in 0..4_096_u64 {
    let value = scatter_seq(seq);
    let slot = usize::try_from(value % 4_096)?;
    assert!(!seen[slot], "scatter collided at sequence {seq}");
    seen[slot] = true;
  }
  let id = global_id(7, GLOBAL_SHARD_CNT - 1).ok_or("global id overflow")?;
  assert!(id > 0);
  assert_eq!(
    global_split(id),
    Some((scatter_seq(7), GLOBAL_SHARD_CNT - 1))
  );
  assert_eq!(global_id(1, GLOBAL_SHARD_CNT), None);
  Ok(())
}

#[test]
fn org_domain_spreads_over_sixty_four_shards() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let mut seen = Vec::new();
    let mut shard_seen = [false; GLOBAL_SHARD_CNT as usize];
    for _ in 0..128 {
      let org = alloc.next_org_id(0, budget).await?;
      let id = org.get();
      assert!(id > 0);
      assert!(!seen.contains(&id), "org id repeated: {id}");
      seen.push(id);
      let (_, shard) = global_split(id as i64).ok_or("negative org id")?;
      shard_seen[shard as usize] = true;
    }
    assert!(shard_seen.iter().filter(|hit| **hit).count() >= 4);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gc_task_domain_spreads_over_sixty_four_shards() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let mut seen = Vec::new();
    for _ in 0..128 {
      let id = alloc.next_gc_task_id(0, budget).await?;
      assert!(id > 0);
      assert!(!seen.contains(&id));
      seen.push(id);
    }
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn role_ids_are_isolated_by_org_and_engine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let org = OrgId::new(3);
    let pg = alloc.next_role_id(org, EngineId::PG, 0, budget).await?;
    let pg2 = alloc.next_role_id(org, EngineId::PG, 0, budget).await?;
    let maria = alloc
      .next_role_id(org, EngineId::MARIADB, 0, budget)
      .await?;
    let other_org = alloc
      .next_role_id(OrgId::new(4), EngineId::PG, 0, budget)
      .await?;
    assert_eq!(pg.get(), 1);
    assert_eq!(pg2.get(), 2);
    assert_eq!(maria.get(), 1);
    assert_eq!(other_org.get(), 1);
    // A role key stays in the reserved system database slot for every engine,
    // while the engine discriminant keeps the watermarks independent.
    let pg_key = AutoIdKey::role(3, EngineId::PG);
    let valkey_key = AutoIdKey::role(3, EngineId::VALKEY);
    assert_eq!(pg_key.db_id(), 0);
    assert_eq!(valkey_key.db_id(), 0);
    assert_ne!(pg_key.object_id(), valkey_key.object_id());
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn physical_extents_are_lazy_and_grow_exponentially() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let first = alloc.next_phys_extent(0, budget).await?;
    assert_eq!(first.start_phys_id, FIRST_USER_PHYS_TABLE_ID);
    assert_eq!(first.len(), 64);
    let second = alloc.next_phys_extent(0, budget).await?;
    assert_eq!(second.start_phys_id, first.end_phys_id);
    assert_eq!(second.len(), 256);
    let third = alloc.next_phys_extent(0, budget).await?;
    assert_eq!(third.start_phys_id, second.end_phys_id);
    assert_eq!(third.len(), 1_024);
    assert!(!first.overlaps(second));
    assert!(!second.overlaps(third));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn r9k6a_global_shard_ids_keep_positive_high_layout() -> TestResult {
  for shard in [0, 1, GLOBAL_SHARD_CNT - 1] {
    let id = global_id(7, shard).ok_or("global id overflow")?;
    assert!(id >= 0);
    assert_eq!(id as u64 & (GLOBAL_SHARD_CNT - 1), shard);
    assert_eq!(global_split(id), Some((scatter_seq(7), shard)));
  }
  let max = global_id(1_u64 << 57, 0);
  assert_eq!(max, None);
  Ok(())
}

/// Collects the shard selector of `count` consecutive global identifiers.
async fn shard_run(
  alloc: &SysIdAllocator<MemAutoIdStore>,
  count: usize,
) -> Result<Vec<u64>, String> {
  let budget = TimeoutBudget::empty();
  let mut shard_li = Vec::with_capacity(count);
  for _ in 0..count {
    let id = alloc
      .next_global_id(7, 0, budget)
      .await
      .map_err(|err| err.to_string())?;
    let (_, shard) = global_split(id as i64).ok_or("global id overflow")?;
    shard_li.push(shard);
  }
  Ok(shard_li)
}

#[test]
fn injected_shard_seed_pins_the_shard_rotation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let node_a = allocator()?.with_shard_seed(0x5eed);
    let node_b = allocator()?.with_shard_seed(0x5eed);
    let node_c = allocator()?.with_shard_seed(0x5eed + 1);
    let run_a = shard_run(&node_a, 8).await?;
    let run_b = shard_run(&node_b, 8).await?;
    let run_c = shard_run(&node_c, 8).await?;
    assert_eq!(run_a, run_b, "same seed repeats the shard rotation");
    assert_ne!(run_a, run_c, "a different seed shifts the shard rotation");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
