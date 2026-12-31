//! GV4_103 regression tests (updated for LR1_09): pool GC enqueue and sweep no longer
//! depend on executor wall clock and enforce grace monotonically via `Instant`.

use std::{
  error::Error as StdError,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, GcPassBudget, PoolCfg, PoolCluster, PoolResult,
};
use anydb_spi_obj::{CodecKind, ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

const GC_PREFIX: &str = "sys/pool/gc/";

fn k(raw: &str) -> ObjKey {
  ObjKey::parse(raw).expect("valid key")
}

fn ms(n: u64) -> Duration {
  Duration::from_millis(n)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn raw_over() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

fn drives6() -> Vec<MemObjStore> {
  (0..6).map(|_| MemObjStore::new()).collect()
}

fn make_4_plus_2_pool(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("gv4-103-d{i}"), d.clone()))
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 4096).expect("valid profile"),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  )
}

async fn open_cluster(
  meta: &MemObjStore,
  drives: &[MemObjStore],
  grace: Duration,
) -> PoolResult<PoolCluster<MemObjStore, MemObjStore>> {
  let cfg = ClusterCfg {
    gc_grace: grace,
    ..ClusterCfg::default()
  };
  PoolCluster::open(meta.clone(), cfg, vec![make_4_plus_2_pool(drives)]).await
}

/// Polls a self-driven future outside any hio executor context.
///
/// All stores used by these tests resolve each poll synchronously, so polling
/// directly completes every step while `hio_exec::try_wall_clock_ms()` reports
/// the missing executor clock.
fn poll_outside_executor<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    thread::yield_now();
  }
}

fn gc_intent_keys(meta: &MemObjStore) -> TestResult<Vec<String>> {
  let page = poll_outside_executor(meta.list_page(&ListPageReq::prefix(GC_PREFIX, 64)))?;
  Ok(
    page
      .item_li
      .into_iter()
      .map(|m| m.key.as_str().to_owned())
      .collect(),
  )
}

#[test]
fn gv4_103_enqueue_gc_intent_succeeds_without_wall_clock() -> TestResult {
  let meta = MemObjStore::new();
  let drives = drives6();
  let key = k("gv4_103/enqueue");
  let old_data = vec![0x11_u8; 4096];
  let new_data = vec![0x22_u8; 4096];

  let rt = Runtime::new().expect("runtime");
  let setup: PoolResult<PoolCluster<MemObjStore, MemObjStore>> = rt.block_on(Box::pin(async {
    let cluster = open_cluster(&meta, &drives, ms(30)).await?;
    cluster.put_ec(&key, &old_data, raw_absent()).await?;
    cluster.put_ec(&key, &new_data, raw_over()).await?;
    Ok(cluster)
  }));
  drop(rt);
  let cluster = setup?;
  let before = gc_intent_keys(&meta)?;
  assert_eq!(before.len(), 1);
  assert!(before.iter().all(|k| k.starts_with("sys/pool/gc/1/")));

  // Outside an executor the wall clock is unavailable. Overwrite enqueue must
  // still succeed without encoding any wall-clock deadline into the intent key.
  poll_outside_executor(cluster.put_ec(&key, &old_data, raw_over()))?;
  let after = gc_intent_keys(&meta)?;
  assert_eq!(after.len(), 2);
  assert!(after.iter().all(|k| k.starts_with("sys/pool/gc/1/")));
  Ok(())
}

#[test]
fn gv4_103_gc_sweeps_succeed_and_defer_monotonically_without_wall_clock() -> TestResult {
  let meta = MemObjStore::new();
  let drives = drives6();
  let key = k("gv4_103/sweep");
  let old_data = vec![0x33_u8; 4096];
  let new_data = vec![0x44_u8; 4096];

  let rt = Runtime::new().expect("runtime");
  let setup: PoolResult<PoolCluster<MemObjStore, MemObjStore>> = rt.block_on(Box::pin(async {
    let cluster = open_cluster(&meta, &drives, ms(30)).await?;
    cluster.put_ec(&key, &old_data, raw_absent()).await?;
    cluster.put_ec(&key, &new_data, raw_over()).await?;
    Ok(cluster)
  }));
  drop(rt);
  let cluster = setup?;
  let before = gc_intent_keys(&meta)?;
  assert_eq!(before.len(), 1);

  // First sweep records leader-local monotonic observation time and defers.
  let pass = poll_outside_executor(cluster.run_gc_pass(16))?;
  assert_eq!(pass.deferred_grace, 1);
  assert_eq!(pass.reclaimed_intents, 0);
  assert_eq!(gc_intent_keys(&meta)?, before);

  // Immediate bounded sweep remains deferred until monotonic grace elapses.
  let bounded = poll_outside_executor(cluster.run_gc_pass_bounded(GcPassBudget::default()))?;
  assert_eq!(bounded.stats.deferred_grace, 1);
  assert_eq!(bounded.stats.reclaimed_intents, 0);
  assert_eq!(gc_intent_keys(&meta)?, before);

  thread::sleep(ms(45));
  let swept = poll_outside_executor(cluster.run_gc_pass(16))?;
  assert_eq!(swept.reclaimed_intents, 1);
  assert!(gc_intent_keys(&meta)?.is_empty());
  Ok(())
}
