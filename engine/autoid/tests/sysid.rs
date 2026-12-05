//! Stateless global identifier allocation across independent compute nodes.

use std::{error, rc::Rc};

use anydb_autoid::{AutoIdCfg, AutoIdKind, SysIdAllocator, TiKvAutoIdStore};
use anydb_base::{DatabaseId, TenantId};
use anydb_catalog::{FIRST_USER_OID, FIRST_USER_PHYS_TABLE_ID, autoid_key, is_user_oid};
use anydb_kv::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn allocator(
  cluster: &MockCluster,
) -> TestResult2<SysIdAllocator<TiKvAutoIdStore<MockTiKvClient>>> {
  let codec = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), codec);
  Ok(SysIdAllocator::new(
    TiKvAutoIdStore::new(Rc::new(client)),
    AutoIdCfg::default(),
  )?)
}

type TestResult2<T> = Result<T, Box<dyn error::Error>>;

#[test]
fn two_nodes_share_one_disjoint_physical_table_watermark() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let node_a = allocator(&cluster)?;
    let node_b = allocator(&cluster)?;
    let mut seen = Vec::new();
    for _ in 0..32 {
      let id = node_a.next_phys_table_id(0).await?;
      assert!(id >= FIRST_USER_PHYS_TABLE_ID);
      assert!(!seen.contains(&id));
      seen.push(id);
    }
    for _ in 0..32 {
      let id = node_b.next_phys_table_id(0).await?;
      assert!(id >= FIRST_USER_PHYS_TABLE_ID);
      assert!(!seen.contains(&id));
      seen.push(id);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn oid_domains_start_above_the_bootstrap_reservation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let node_a = allocator(&cluster)?;
    let node_b = allocator(&cluster)?;
    let tenant = TenantId::new(7);
    let db = DatabaseId::new(9);
    let mut seen = Vec::new();
    for _ in 0..16 {
      let oid = node_a.next_oid(tenant, db, 0).await?;
      assert!(is_user_oid(oid));
      assert!(!seen.contains(&oid));
      seen.push(oid);
    }
    for _ in 0..16 {
      let oid = node_b.next_oid(tenant, db, 0).await?;
      assert!(is_user_oid(oid));
      assert!(!seen.contains(&oid));
      seen.push(oid);
    }
    // A different database owns an independent OID watermark.
    let other = node_a.next_oid(tenant, DatabaseId::new(10), 0).await?;
    assert_eq!(other, FIRST_USER_OID);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn one_pc_reservation_skips_the_second_commit_rpc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(true);
    let node = allocator(&cluster)?;
    let first = node
      .next_oid(TenantId::new(1), DatabaseId::new(2), 0)
      .await?;
    let second = node
      .next_oid(TenantId::new(1), DatabaseId::new(2), 0)
      .await?;
    assert!(second > first);
    assert_eq!(cluster.commit_call_cnt(), 0);
    assert_eq!(cluster.prewrite_call_cnt(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn reservation_retries_a_bounded_cas_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let node = allocator(&cluster)?;
    cluster.inject_prewrite_conflict();
    let oid = node
      .next_oid(TenantId::new(1), DatabaseId::new(2), 0)
      .await?;
    assert!(is_user_oid(oid));
    assert_eq!(cluster.prewrite_call_cnt(), 2);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn oid_headroom_fails_without_burning_the_last_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let node = allocator(&cluster)?;
    let tenant = TenantId::new(1);
    let db = DatabaseId::new(2);
    let max = i64::from(u32::MAX);
    let physical = codec.pack_key(&autoid_key(
      tenant.get(),
      db.get(),
      u64::from(AutoIdKind::Oid.tag()),
    ));
    let start_ts = cluster.tso_one();
    cluster.commit_write(
      vec![(physical, Some((max - 1).to_be_bytes().to_vec()))],
      start_ts,
      start_ts + 1,
      0,
    );
    assert_eq!(node.next_oid(tenant, db, 0).await?, u32::MAX);
    assert!(node.next_oid(tenant, db, 0).await.is_err());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
