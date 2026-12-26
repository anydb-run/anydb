//! Valkey GC task validation, encoding and drain tests.

use anydb_base::{
  OrgId, TimeoutBudget, VALKEY_ADMIN_ORG_GEN, VALKEY_GEN_PREFIX_LEN, VALKEY_SPACE_ADMIN,
  ValkeyDbHead, valkey_gen_range_stack, valkey_sub_key, valkey_version_bounds_stack,
};
use anydb_catalog::{CatalogMutation, commit_mutation_li};
use anydb_ddl::{
  Error as DdlError, GcQueue, GcTask, ValkeyGcTarget, valkey_gen_range, valkey_version_range,
};
use anydb_spi_kv::{KeyRange, KvPair, KvStore};
use hio::MockRuntime;

use super::common::{TestCluster, TestResult, abort_token, advance_gc, backend, drained};

#[test]
fn valkey_task_with_a_zero_org_is_rejected_on_persist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let queue = GcQueue::new();
    let target = ValkeyGcTarget {
      org_gen: 0,
      space: 0,
      db_id: 2,
      version: 3,
    };
    let task = GcTask::valkey(
      1,
      0,
      1_000,
      target,
      vec![valkey_version_range(0, 0, 0, 2, 3)],
    );
    let err = queue
      .persist(&codec, &kv, &task, TimeoutBudget::empty())
      .await
      .expect_err("the reserved org must be rejected before it is durable");
    assert!(matches!(err, DdlError::UnsafeRange(_)));
    assert!(
      queue
        .pending_li(&kv, TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok(())
  })
}

#[test]
fn gc_queue_accepts_a_valkey_version_prefix() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let (start, end) = valkey_version_range(1, 0, 0, 2, 7);
    let target = ValkeyGcTarget {
      org_gen: 0,
      space: 0,
      db_id: 2,
      version: 7,
    };
    let mut task = GcTask::valkey(1, 1, 1_000, target, vec![(start, end)]);
    task.drop_ts = 1_000;
    queue.persist(&codec, &kv, &task, budget).await?;
    // A version-8 interval or a neighbor generation can never be destroyed by
    // a generation-0 version-7 task.
    let (other_start, other_end) = valkey_version_range(1, 0, 0, 2, 8);
    let mut escaped = GcTask::valkey(2, 1, 1_000, target, vec![(other_start, other_end)]);
    escaped.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&codec, &kv, &escaped, budget).await,
      Err(DdlError::UnsafeRange(_))
    ));
    let (next_gen_start, next_gen_end) = valkey_version_range(1, 1, 0, 2, 7);
    let mut cross_gen = GcTask::valkey(3, 1, 1_000, target, vec![(next_gen_start, next_gen_end)]);
    cross_gen.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&codec, &kv, &cross_gen, budget).await,
      Err(DdlError::UnsafeRange(_))
    ));
    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 1_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );
    assert_eq!(cluster.destroy_li().len(), 1);
    assert!(queue.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  })
}

#[test]
fn valkey_task_carries_its_physical_space_and_generation() {
  let identity = valkey_version_range(1, 3, 0, 2, 7);
  let rotation = valkey_version_range(1, 3, 1, 2, 7);
  // The space marker follows `v{org}{org_gen}` and keeps the two namespaces apart.
  assert_eq!(identity.0[VALKEY_GEN_PREFIX_LEN], 0);
  assert_eq!(rotation.0[VALKEY_GEN_PREFIX_LEN], 1);
  assert_ne!(identity, rotation);
  let target = ValkeyGcTarget {
    org_gen: 3,
    space: 1,
    db_id: 2,
    version: 7,
  };
  let task = GcTask::valkey(3, 1, 1_000, target, vec![rotation]);
  let raw = task.encode().expect("encode");
  assert_eq!(GcTask::decode(&raw).expect("decode"), task);
  // An unknown space can never be persisted or decoded.
  let bad_target = ValkeyGcTarget {
    org_gen: 3,
    space: 2,
    db_id: 2,
    version: 7,
  };
  let bad = GcTask::valkey(4, 1, 1_000, bad_target, Vec::new());
  assert!(matches!(bad.encode(), Err(DdlError::InvalidJob(_))));
}

#[test]
fn valkey_gen_gc_drains_old_generation_and_preserves_adjacent_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let oid = OrgId::new(1);
    let gen0_key = valkey_sub_key(ValkeyDbHead::new(oid, 0, 0, 2), 7, b'f', b"old");
    let gen1_key = valkey_sub_key(ValkeyDbHead::new(oid, 1, 0, 2), 7, b'f', b"new");
    commit_mutation_li(
      &kv,
      vec![
        CatalogMutation::put(&gen0_key, b"v0"),
        CatalogMutation::put(&gen1_key, b"v1"),
      ],
      budget,
    )
    .await?;

    let (g0_start, g0_end) = valkey_gen_range(1, 0);
    let mut task = GcTask::valkey_gen(9, 1, 1_000, 0, vec![(g0_start, g0_end)]);
    task.drop_ts = 1_000;
    queue.persist(&codec, &kv, &task, budget).await?;

    let abort = abort_token();
    let safe = advance_gc(&cluster, &codec, 2_000, &abort).await?;
    assert_eq!(
      drained(&mut queue, &codec, &cluster, &kv, safe, &abort).await?,
      1
    );

    let left_g0 = kv
      .scan(
        &KeyRange::forward(gen0_key.clone(), gen1_key.clone(), 10),
        None,
        None,
      )
      .await?;
    assert!(left_g0.is_empty(), "old generation keys must be removed");

    let (g1_start, g1_end) = valkey_gen_range(1, 1);
    let left_g1 = kv
      .scan(&KeyRange::forward(g1_start, g1_end, 10), None, None)
      .await?;
    assert_eq!(
      left_g1,
      vec![KvPair {
        key: gen1_key,
        val: b"v1".to_vec(),
      }]
    );
    Ok(())
  })
}

#[test]
fn valkey_admin_generation_and_space_are_rejected_on_persist() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let queue = GcQueue::new();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();

    let (ag_start, ag_end) = valkey_gen_range_stack(OrgId::new(1), VALKEY_ADMIN_ORG_GEN);
    let mut admin_gen_task = GcTask::valkey_gen(
      11,
      1,
      1_000,
      VALKEY_ADMIN_ORG_GEN,
      vec![(ag_start.to_vec(), ag_end.to_vec())],
    );
    admin_gen_task.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&codec, &kv, &admin_gen_task, budget).await,
      Err(DdlError::UnsafeRange(_))
    ));

    let (as_start, as_end) =
      valkey_version_bounds_stack(OrgId::new(1), 0, VALKEY_SPACE_ADMIN, 2, 7);
    let admin_target = ValkeyGcTarget {
      org_gen: 0,
      space: VALKEY_SPACE_ADMIN,
      db_id: 2,
      version: 7,
    };
    let mut admin_space_task = GcTask::valkey(
      12,
      1,
      1_000,
      admin_target,
      vec![(as_start.to_vec(), as_end.to_vec())],
    );
    admin_space_task.drop_ts = 1_000;
    assert!(matches!(
      queue.persist(&codec, &kv, &admin_space_task, budget).await,
      Err(DdlError::UnsafeRange(_))
    ));
    Ok(())
  })
}
