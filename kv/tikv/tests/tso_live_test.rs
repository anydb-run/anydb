//! Live PD TSO concurrency test for multiple batchers and streams.

use std::{
  cell::RefCell,
  env,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_grpc::H2Cfg;
use anydb_kv::{KvError, PdClient, TsoBatcher};
use hio::{Runtime, time::timeout_at, try_spawn_local, yield_now};

/// Runs concurrent callers across two batchers and two independent streams.
///
/// Set `ANYDB_TEST_PD` to a disposable PD address to run this ignored test.
#[test]
#[ignore = "requires a disposable PD cluster via ANYDB_TEST_PD"]
fn live_multiple_batchers_allocate_unique_monotonic_tso() -> Result<(), KvError> {
  let addr =
    env::var("ANYDB_TEST_PD").map_err(|_| KvError::RegionError("ANYDB_TEST_PD is not set"))?;
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
  rt.block_on(async {
    let mut batcher_li = Vec::new();
    for _ in 0..2 {
      let pd = PdClient::connect(&addr, H2Cfg::default()).await?;
      batcher_li.push(TsoBatcher::new(Rc::new(pd)));
    }
    let all_ts = Rc::new(RefCell::new(Vec::<u64>::new()));
    let failed = Rc::new(RefCell::new(Vec::<String>::new()));
    let mut handle_li = Vec::new();
    for (batch_idx, batcher) in batcher_li.iter().enumerate() {
      for task_idx in 0..6 {
        let batcher = batcher.clone();
        let all_ts = Rc::clone(&all_ts);
        let failed = Rc::clone(&failed);
        handle_li.push(
          try_spawn_local(async move {
            let mut last = 0u64;
            for iter in 0..100 {
              let result = timeout_at(Instant::now() + Duration::from_secs(5), batcher.tso()).await;
              match result {
                Ok(Ok(ts)) => {
                  if ts <= last {
                    failed.borrow_mut().push(format!(
                      "batcher {batch_idx} task {task_idx} iter {iter}: {ts} <= {last}"
                    ));
                  }
                  last = ts;
                  all_ts.borrow_mut().push(ts);
                }
                Ok(Err(error)) => failed
                  .borrow_mut()
                  .push(format!("batcher {batch_idx} task {task_idx}: {error}")),
                Err(_) => failed
                  .borrow_mut()
                  .push(format!("batcher {batch_idx} task {task_idx}: timeout")),
              }
              if iter % 7 == 0 {
                yield_now().await;
              }
            }
          })
          .map_err(|_| KvError::RegionError("spawn caller"))?,
        );
      }
    }
    for handle in handle_li {
      handle
        .await
        .map_err(|_| KvError::RegionError("caller join failed"))?;
    }
    let failed = failed.borrow();
    assert!(failed.is_empty(), "live TSO failures: {failed:?}");
    let mut seen = all_ts.borrow().clone();
    assert_eq!(seen.len(), 1200);
    seen.sort_unstable();
    seen.dedup();
    assert_eq!(seen.len(), 1200, "every live timestamp must be unique");
    for (idx, batcher) in batcher_li.iter().enumerate() {
      assert!(
        batcher.last_ts() > 0,
        "batcher {idx} must allocate timestamps"
      );
    }
    Ok::<(), KvError>(())
  })
}
