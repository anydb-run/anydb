//! Wire cancel hooks registered by several worker cores on one engine.
//!
//! A later worker registration must not replace an earlier one, and a trusted
//! node broadcast must reach every registered worker.

use std::{error, rc::Rc, thread::Builder};

use anydb_base::{LeaseOwnerId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal};
use anydb_kv_mock::MockTiKvClient;
use anydb_net::{CancelRegistry, encode_pid, pid_node_id};
use anydb_pg_engine::{
  EngineCtx,
  cluster::{EmbedCancelListener, LocalAbortHook},
};
use anydb_pg_server::{IdleSweepSlot, cluster::CancelListenerSpi, idle_cancel_map};
use anydb_runtime::AnyDbConfig;
use anydb_runtime_mock::MockCdcFeed;
use hio::MockRuntime;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Stack size for the SQL execution chain in debug builds.
const TEST_STACK: usize = 16 * 1024 * 1024;

fn on_test_stack<F>(body: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  Builder::new()
    .stack_size(TEST_STACK)
    .spawn(body)?
    .join()
    .map_err(|_| String::from("test thread panicked"))?
    .map_err(Into::into)
}

/// Registers one token registry as the hook of `worker`.
fn register(
  engine: &EngineCtx<MockTiKvClient>,
  worker: usize,
  pid: u32,
  secret: &[u8],
) -> hio_sync::AbortToken {
  let registry = CancelRegistry::new().expect("registry");
  let token = registry.register(pid, secret);
  engine.register_local_abort_hook(
    worker,
    LocalAbortHook::new(registry, idle_cancel_map(), IdleSweepSlot::default()),
  );
  token
}

async fn stage(
  engine: &EngineCtx<MockTiKvClient>,
  pid: u32,
  reason: CancelReason,
) -> Result<(), Box<dyn error::Error>> {
  let ts = engine.probe().tso.tso().await?;
  let signal = CancelSignal {
    origin_id: LeaseOwnerId::default(),
    expire_ts_ms: tso_physical_ms(ts).saturating_add(30_000),
    pid,
    reason,
    auth: CancelAuth::Trusted,
  };
  engine
    .probe()
    .kv
    .put_cancel_signal(
      u64::from(pid_node_id(pid)),
      pid,
      &signal,
      TimeoutBudget::empty(),
    )
    .await?;
  Ok(())
}

#[test]
fn later_worker_registration_keeps_the_earlier_hook() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      engine
        .seed("hook_t", "hook_db", "hook_u", TimeoutCeiling::default())
        .await?;
      let node_pid = engine.node_pid_u32();
      let pid_a = encode_pid(engine.node_id_wire(), 0, 101);
      let pid_b = encode_pid(engine.node_id_wire(), 1, 102);

      let token_a = register(&engine, 0, pid_a, b"aaaa");
      let token_b = register(&engine, 1, pid_b, b"bbbb");
      assert!(
        !token_a.is_aborted() && !token_b.is_aborted(),
        "registration must not fire a cancel"
      );

      // A node-wide terminate reaches every worker hook, not just the last
      // one registered.
      stage(&engine, node_pid, CancelReason::Terminate).await?;
      let mut listener =
        EmbedCancelListener::<_, MockCdcFeed>::with_feed(Rc::clone(&engine)).await?;
      listener.poll().await?;
      assert!(
        token_a.is_aborted(),
        "worker zero must observe the broadcast"
      );
      assert!(
        token_b.is_aborted(),
        "worker one must observe the broadcast"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn targeted_pid_aborts_only_its_owning_worker() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      engine
        .seed("hook2_t", "hook2_db", "hook2_u", TimeoutCeiling::default())
        .await?;
      let pid_a = encode_pid(engine.node_id_wire(), 0, 201);
      let pid_b = encode_pid(engine.node_id_wire(), 1, 202);

      let token_a = register(&engine, 0, pid_a, b"aaaa");
      let token_b = register(&engine, 1, pid_b, b"bbbb");
      stage(&engine, pid_a, CancelReason::Cancel).await?;
      let mut listener =
        EmbedCancelListener::<_, MockCdcFeed>::with_feed(Rc::clone(&engine)).await?;
      listener.poll().await?;
      assert!(token_a.is_aborted(), "the owning worker must be aborted");
      assert!(
        !token_b.is_aborted(),
        "a sibling worker must not abort another pid"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
