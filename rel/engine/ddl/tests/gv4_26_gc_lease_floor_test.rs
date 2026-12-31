//! Regression tests for GV4_26 `SYS_GC_LEASE` global safe-point floor queries.

use std::error;

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{Catalog, SYS_GC_LEASE, table_prefix_with};
use anydb_ddl::{
  GcAdvance, GcLeaseStamp, GcQueue, GcRun, SafePointSet, kv_delete_barrier, kv_gc_lease_floor,
  kv_set_barrier,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  GC_LEASE_TAG_LEASE, GC_LEASE_TAG_SSI_SAFE_POINT, GC_LEASE_TAG_WATERMARK, KvErr, KvStore,
  SYS_GC_LEASE_END, SYS_GC_LEASE_PREFIX, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::KeyspaceCodec;
use hio::MockRuntime;
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const BASE_CLOCK_MS: u64 = 2_000_000;
const OWNER_ID: [u8; 16] = [0x26_u8; 16];

async fn advance(
  queue: &mut GcQueue,
  codec: &KeyspaceCodec,
  kv: &ScopedMemKvStore,
  stamp: GcLeaseStamp,
  candidate: u64,
) -> TestResult<()> {
  let abort_src = AbortSource::new();
  let abort = abort_src.token();
  let safe_points = SafePointSet::new();
  safe_points.register(codec.id().get());
  queue
    .advance_and_drain(
      codec,
      &safe_points,
      kv,
      GcRun {
        policy: GcAdvance {
          stamp,
          candidate,
          ttl: 60,
        },
        budget: TimeoutBudget::empty(),
        abort: &abort,
      },
    )
    .await?;
  Ok(())
}

#[test]
fn gv4_26_lease_floor_fails_closed_then_clamps_to_live_barriers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(BASE_CLOCK_MS, 0));
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = cluster.scoped(codec.clone());
    let budget = TimeoutBudget::empty();

    assert_eq!(kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await?, None);

    let barrier_id = format!("anydb_ks{ks}_node_1_slot_0");
    kv_set_barrier(&kv, (ks, &barrier_id), 100, 60, budget).await?;
    assert_eq!(
      kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await?,
      None,
      "a barrier without a durable GC watermark must fail closed"
    );

    let catalog = Catalog::new(kv.clone())?;
    let owner = LeaseOwnerId::new(OWNER_ID);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: OWNER_ID,
      lease_epoch: lease.lease_epoch,
    };
    let mut queue = GcQueue::new();
    advance(&mut queue, &codec, &kv, stamp, 500).await?;
    assert_eq!(
      kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await?,
      Some(100),
      "read floor must stay clamped to the live barrier"
    );

    let _ = kv_delete_barrier(&kv, ks, &barrier_id, budget).await?;
    let upper_id = format!("anydb_ks{ks}_node_2_slot_0");
    kv_set_barrier(&kv, (ks, &upper_id), 800, 60, budget).await?;
    advance(&mut queue, &codec, &kv, stamp, 2_000).await?;
    assert_eq!(
      kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await?,
      Some(800),
      "read floor must stay clamped to the smallest live barrier"
    );

    let later_ms = BASE_CLOCK_MS + 61_000;
    cluster.store().set_clock(HlcTs::new(later_ms, 0));
    advance(&mut queue, &codec, &kv, stamp, 2_000).await?;
    assert_eq!(
      kv_gc_lease_floor(&kv, later_ms, budget).await?,
      Some(2_000),
      "expired barriers must no longer clamp the read floor"
    );
    Ok(())
  }))
}

#[test]
fn gv4_26_lease_prefix_matches_catalog() -> TestResult {
  let prefix = table_prefix_with(SYS_GC_LEASE, 0);
  assert_eq!(prefix.as_slice(), SYS_GC_LEASE_PREFIX.as_slice());
  let end = ordkey::prefix_end(&prefix).ok_or("lease prefix has no upper bound")?;
  assert_eq!(end.as_slice(), SYS_GC_LEASE_END.as_slice());
  Ok(())
}

fn lease_row_key(tag: u8, keyspace_id: u32) -> Vec<u8> {
  let mut key = SYS_GC_LEASE_PREFIX.to_vec();
  key.push(tag);
  key.extend_from_slice(&keyspace_id.to_be_bytes());
  key
}

fn pair_bytes(first: u64, second: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(16);
  out.extend_from_slice(&first.to_be_bytes());
  out.extend_from_slice(&second.to_be_bytes());
  out
}

async fn write_lease_row(kv: &ScopedMemKvStore, key: Vec<u8>, val: Vec<u8>) -> TestResult {
  let fence = kv.shard_fence(&key)?;
  kv.write_batch(
    &[fence],
    &[WriteItem {
      key,
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    }],
    None,
  )
  .await?;
  Ok(())
}

fn is_corrupt<T>(res: Result<T, anydb_ddl::Error>) -> bool {
  matches!(res, Err(anydb_ddl::Error::Kv(KvErr::Corrupt)))
}

#[test]
fn gv4_26_lease_floor_rejects_malformed_payloads_and_unknown_tags() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    cluster.store().set_clock(HlcTs::new(BASE_CLOCK_MS, 0));
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = cluster.scoped(codec.clone());
    let budget = TimeoutBudget::empty();

    write_lease_row(
      &kv,
      lease_row_key(GC_LEASE_TAG_WATERMARK, ks),
      pair_bytes(500, 500),
    )
    .await?;
    write_lease_row(&kv, lease_row_key(GC_LEASE_TAG_LEASE, ks), vec![0_u8; 32]).await?;
    write_lease_row(
      &kv,
      lease_row_key(GC_LEASE_TAG_SSI_SAFE_POINT, ks),
      vec![0_u8; 8],
    )
    .await?;
    assert_eq!(
      kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await?,
      Some(500),
      "well-formed lease and SSI rows must not break the floor scan"
    );

    write_lease_row(&kv, lease_row_key(GC_LEASE_TAG_LEASE, ks), vec![0_u8; 31]).await?;
    let short_lease = kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await;
    assert!(
      is_corrupt(short_lease),
      "a `b'l'` row with a truncated 31-byte lease payload must report Corrupt"
    );
    write_lease_row(&kv, lease_row_key(GC_LEASE_TAG_LEASE, ks), vec![0_u8; 33]).await?;
    let long_lease = kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await;
    assert!(
      is_corrupt(long_lease),
      "a `b'l'` row with an oversized 33-byte lease payload must report Corrupt"
    );
    write_lease_row(&kv, lease_row_key(GC_LEASE_TAG_LEASE, ks), vec![0_u8; 32]).await?;

    write_lease_row(
      &kv,
      lease_row_key(GC_LEASE_TAG_SSI_SAFE_POINT, ks),
      vec![0_u8; 7],
    )
    .await?;
    let short_ssi = kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await;
    assert!(
      is_corrupt(short_ssi),
      "a `b's'` row with a truncated 7-byte counter must report Corrupt"
    );
    write_lease_row(
      &kv,
      lease_row_key(GC_LEASE_TAG_SSI_SAFE_POINT, ks),
      vec![0_u8; 9],
    )
    .await?;
    let long_ssi = kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await;
    assert!(
      is_corrupt(long_ssi),
      "a `b's'` row with an oversized 9-byte counter must report Corrupt"
    );
    write_lease_row(
      &kv,
      lease_row_key(GC_LEASE_TAG_SSI_SAFE_POINT, ks),
      vec![0_u8; 8],
    )
    .await?;

    write_lease_row(&kv, lease_row_key(b'x', ks), vec![0_u8; 16]).await?;
    let unknown_tag = kv_gc_lease_floor(&kv, BASE_CLOCK_MS, budget).await;
    assert!(
      is_corrupt(unknown_tag),
      "an unknown `SYS_GC_LEASE` sub-row tag must report Corrupt"
    );
    Ok(())
  }))
}
