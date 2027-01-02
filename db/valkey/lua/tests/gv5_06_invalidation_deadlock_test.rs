//! Regression tests for `GV5_06`: non-blocking `publish_now` and full-queue coalescing.

use std::{error::Error, thread};

use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_lua::{FunctionRegistry, ScriptStore};
use hio::{MockRuntime, yield_now};
use hio_chan::{mpmc, oneshot};

type TestResult = Result<(), Box<dyn Error>>;

const BURST_LEN: usize = 300;

#[test]
fn two_cores_burst_publish_now_without_deadlock_and_apply_overflow() -> TestResult {
  let org = OrgId::new(6001);
  let db_flush = DatabaseId::new(1);
  let db_fn = DatabaseId::new(2);

  let (a_ready_tx, a_ready_rx) = mpmc::bounded_block::<()>(1);
  let (b_ready_tx, b_ready_rx) = mpmc::bounded_block::<()>(1);
  let (a_burst_tx, a_burst_rx) = oneshot::channel::<()>();
  let (b_done_tx, b_done_rx) = oneshot::channel::<()>();

  let peer = thread::Builder::new()
    .name("gv5-06-core-b".to_owned())
    .spawn(move || -> Result<(), String> {
      let runtime = MockRuntime::new().map_err(|err| err.to_string())?;
      runtime.block_on(async {
        let mut flush_store = ScriptStore::for_resource(org, db_flush);
        let mut fn_store = ScriptStore::for_resource(org, db_fn);
        let digest = flush_store
          .load(b"return 42")
          .map_err(|err| err.to_string())?;
        fn_store.set_function_registry(FunctionRegistry::new(), 1, 0);
        if !flush_store.contains_digest(&digest) || fn_store.functions_need_sync() {
          return Err("initial core B caches were not populated".to_owned());
        }

        b_ready_tx
          .send(())
          .map_err(|_| "b_ready channel closed".to_owned())?;
        a_ready_rx
          .recv()
          .map_err(|_| "a_ready channel closed".to_owned())?;

        // Burst more than CORE_QUEUE_CAP (256) synchronous invalidations before yielding.
        for _ in 0..BURST_LEN {
          flush_store.flush();
        }

        a_burst_rx
          .await
          .map_err(|_| "a_burst channel closed".to_owned())?;

        for _ in 0..1024 {
          if fn_store.functions_need_sync() && !flush_store.contains_digest(&digest) {
            break;
          }
          yield_now().await;
        }
        if !fn_store.functions_need_sync() {
          return Err("overflowed function reload notice was lost".to_owned());
        }
        if flush_store.contains_digest(&digest) {
          return Err("script flush notice was not applied".to_owned());
        }

        b_done_tx
          .send(())
          .map_err(|_| "b_done channel closed".to_owned())?;
        Result::<(), String>::Ok(())
      })
    })
    .map_err(|err| err.to_string())?;

  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let mut flush_store = ScriptStore::for_resource(org, db_flush);
    let fn_store = ScriptStore::for_resource(org, db_fn);

    a_ready_tx
      .send(())
      .map_err(|_| "a_ready channel closed".to_owned())?;
    b_ready_rx
      .recv()
      .map_err(|_| "b_ready channel closed".to_owned())?;

    for _ in 0..BURST_LEN {
      flush_store.flush();
    }
    fn_store.publish_function_reload_now();

    a_burst_tx
      .send(())
      .map_err(|_| "a_burst channel closed".to_owned())?;
    b_done_rx
      .await
      .map_err(|_| "core B did not finish draining".to_owned())?;
    flush_store.flush_confirmed().await;
    TestResult::Ok(())
  })?;

  peer
    .join()
    .map_err(|_| "core B thread panicked".to_owned())??;
  TestResult::Ok(())
}

#[test]
fn confirmed_invalidation_waits_for_preceding_overflowed_dirty_notice() -> TestResult {
  let org = OrgId::new(6002);
  let db_fill = DatabaseId::new(10);
  let db_target = DatabaseId::new(11);

  let (a_ready_tx, a_ready_rx) = mpmc::bounded_block::<()>(1);
  let (b_ready_tx, b_ready_rx) = mpmc::bounded_block::<()>(1);
  let (burst_done_tx, burst_done_rx) = oneshot::channel::<()>();
  let (confirmed_tx, confirmed_rx) = oneshot::channel::<()>();

  let peer = thread::Builder::new()
    .name("gv5-06-order-b".to_owned())
    .spawn(move || -> Result<(), String> {
      let runtime = MockRuntime::new().map_err(|err| err.to_string())?;
      runtime.block_on(async {
        let mut fill_store = ScriptStore::for_resource(org, db_fill);
        let mut target_store = ScriptStore::for_resource(org, db_target);
        let digest = target_store
          .load(b"return 99")
          .map_err(|err| err.to_string())?;
        fill_store.set_function_registry(FunctionRegistry::new(), 1, 0);

        b_ready_tx
          .send(())
          .map_err(|_| "b_ready channel closed".to_owned())?;
        a_ready_rx
          .recv()
          .map_err(|_| "a_ready channel closed".to_owned())?;

        burst_done_rx
          .await
          .map_err(|_| "burst_done channel closed".to_owned())?;
        confirmed_rx
          .await
          .map_err(|_| "confirmed channel closed".to_owned())?;

        if target_store.contains_digest(&digest) {
          return Err("overflowed script flush was not settled before ack".to_owned());
        }
        if !fill_store.functions_need_sync() {
          return Err("confirmed version notice was not applied".to_owned());
        }
        Result::<(), String>::Ok(())
      })
    })
    .map_err(|err| err.to_string())?;

  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let mut fill_store = ScriptStore::for_resource(org, db_fill);
    let mut target_store = ScriptStore::for_resource(org, db_target);

    a_ready_tx
      .send(())
      .map_err(|_| "a_ready channel closed".to_owned())?;
    b_ready_rx
      .recv()
      .map_err(|_| "b_ready channel closed".to_owned())?;

    // Saturate peer's bounded queue, then overflow target_store.flush() into dirty.
    for _ in 0..BURST_LEN {
      fill_store.flush();
    }
    target_store.flush();

    burst_done_tx
      .send(())
      .map_err(|_| "burst_done channel closed".to_owned())?;
    fill_store.publish_function_version(2).await;
    confirmed_tx
      .send(())
      .map_err(|_| "confirmed channel closed".to_owned())?;
    TestResult::Ok(())
  })?;

  peer
    .join()
    .map_err(|_| "order B thread panicked".to_owned())??;
  TestResult::Ok(())
}
