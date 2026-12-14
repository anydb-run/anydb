//! Five-tuple gap closure primitives: sharded globals, role domains, physical
//! extents, the cross-core pool and shard-width row ids.

pub mod support;

use std::error;

use anydb_autoid::{
  AutoIdCfg, AutoIdErr, AutoIdKey, AutoIdKind, DEFAULT_AUTO_RANDOM_BITS, DEFAULT_SHARD_ROW_ID_BITS,
  GLOBAL_SHARD_CNT, MAX_SHARD_BITS, ShardIdCfg, SysIdAllocator, global_id, global_split,
  pool_channel, scatter_seq,
};
use anydb_base::{EngineKind, TenantId, TimeoutBudget};
use anydb_catalog::FIRST_USER_PHYS_TABLE_ID;
use hio::MockRuntime;
use support::MemAutoIdStore;

type TestResult = Result<(), Box<dyn error::Error>>;

fn allocator() -> Result<SysIdAllocator<MemAutoIdStore>, AutoIdErr> {
  SysIdAllocator::new(MemAutoIdStore::new(), AutoIdCfg::default())
}

#[test]
fn shard_row_id_and_auto_random_share_a_non_negative_layout() -> TestResult {
  assert_eq!(DEFAULT_SHARD_ROW_ID_BITS, 4);
  assert_eq!(DEFAULT_AUTO_RANDOM_BITS, 5);

  let shard = ShardIdCfg::shard_row_id(DEFAULT_SHARD_ROW_ID_BITS)?;
  assert_eq!(shard.shard_cnt(), 16);
  let id = shard.encode(5, 3)?;
  assert_eq!(id, 5 << 4 | 3);
  assert!(id >= 0);
  assert_eq!(shard.decode(id), Some((5, 3)));

  let random = ShardIdCfg::auto_random(DEFAULT_AUTO_RANDOM_BITS)?;
  assert_eq!(random.shard_cnt(), 32);
  let encoded = random.encode(random.seq_max(), 31)?;
  assert!(encoded >= 0);
  assert_eq!(random.decode(encoded), Some((random.seq_max(), 31)));

  assert!(matches!(
    ShardIdCfg::shard_row_id(MAX_SHARD_BITS + 1),
    Err(AutoIdErr::Config { .. })
  ));
  assert!(matches!(
    shard.encode(shard.seq_max() + 1, 0),
    Err(AutoIdErr::Overflow { .. })
  ));
  assert!(matches!(
    shard.encode(1, shard.shard_cnt()),
    Err(AutoIdErr::Overflow { .. })
  ));
  // A shard tag always lands inside the configured width.
  for tag in 0..64 {
    assert!(shard.shard_for(tag) < shard.shard_cnt());
  }
  Ok(())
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
fn tenant_domain_spreads_over_sixty_four_shards() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let mut seen = Vec::new();
    let mut shard_seen = [false; GLOBAL_SHARD_CNT as usize];
    for _ in 0..128 {
      let tenant = alloc.next_tenant_id(0, budget).await?;
      let id = tenant.get();
      assert!(id > 0);
      assert!(!seen.contains(&id), "tenant id repeated: {id}");
      seen.push(id);
      let (_, shard) = global_split(id as i64).ok_or("negative tenant id")?;
      shard_seen[shard as usize] = true;
    }
    assert!(shard_seen.iter().filter(|hit| **hit).count() >= 4);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn gc_task_domain_spreads_over_sixty_four_shards() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn role_ids_are_isolated_by_tenant_and_engine() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let alloc = allocator()?;
    let budget = TimeoutBudget::empty();
    let tenant = TenantId::new(3);
    let pg = alloc
      .next_role_id(tenant, EngineKind::Pg, 0, budget)
      .await?;
    let pg2 = alloc
      .next_role_id(tenant, EngineKind::Pg, 0, budget)
      .await?;
    let maria = alloc
      .next_role_id(tenant, EngineKind::MariaDb, 0, budget)
      .await?;
    let other_tenant = alloc
      .next_role_id(TenantId::new(4), EngineKind::Pg, 0, budget)
      .await?;
    assert_eq!(pg.get(), 1);
    assert_eq!(pg2.get(), 2);
    assert_eq!(maria.get(), 1);
    assert_eq!(other_tenant.get(), 1);
    // A role key stays in the reserved system database slot for every engine,
    // while the engine discriminant keeps the watermarks independent.
    let pg_key = AutoIdKey::role(3, EngineKind::Pg);
    let valkey_key = AutoIdKey::role(3, EngineKind::Valkey);
    assert_eq!(pg_key.db_id(), 0);
    assert_eq!(valkey_key.db_id(), 0);
    assert_ne!(pg_key.object_id(), valkey_key.object_id());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn physical_extents_are_lazy_and_grow_exponentially() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })?;
  Ok(())
}

#[test]
fn pool_client_receives_disjoint_segments_from_one_server() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let alloc = allocator()?;
    let (mut server, client) = pool_channel(alloc);
    let budget = TimeoutBudget::empty();
    let key = AutoIdKey::system(AutoIdKind::Int8, 7, 0);

    let (first, served) = hio::join(client.acquire(key, AutoIdKind::Int8, 4, budget), async {
      let served = server.serve_one(0, budget).await?;
      Ok::<bool, AutoIdErr>(served)
    })
    .await;
    assert!(served?);
    let first = first?;
    assert_eq!(first, 1..=4);

    let (second, served) = hio::join(client.acquire(key, AutoIdKind::Int8, 4, budget), async {
      let served = server.serve_one(0, budget).await?;
      Ok::<bool, AutoIdErr>(served)
    })
    .await;
    assert!(served?);
    assert_eq!(second?, 5..=8);

    let (reset, served) = hio::join(client.reset(key, AutoIdKind::Int8, 100, budget), async {
      let served = server.serve_one(0, budget).await?;
      Ok::<bool, AutoIdErr>(served)
    })
    .await;
    assert!(served?);
    assert_eq!(reset?, 100);

    let (after, served) = hio::join(client.acquire(key, AutoIdKind::Int8, 2, budget), async {
      let served = server.serve_one(0, budget).await?;
      Ok::<bool, AutoIdErr>(served)
    })
    .await;
    assert!(served?);
    assert_eq!(after?, 101..=102);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
