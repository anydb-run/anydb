//! Cluster listener recovery after a terminal CDC failure.
//!
//! A cancel or notification stream that dies must be rebuilt from its last
//! consumed checkpoint, so cross-node cancellation and `NOTIFY` keep working
//! for the rest of the process lifetime without a periodic poll timer.

use core::cell::Cell;
use std::{error, rc::Rc, thread::Builder, time::Instant};

use anydb_base::{LeaseOwnerId, TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal};
use anydb_cdc::{CdcChangeBatch, Error};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::MockTiKvClient;
use anydb_net::{encode_pid, pid_node_id};
use anydb_pg_engine::{
  EmbedSqlSession, EngineCtx, QueryOutcome,
  auth::auth_lookup,
  cluster::{EmbedCancelListener, EmbedNotifyListener},
  own_output,
};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_server::cluster::{CancelListenerSpi, NotifyListenerSpi};
use anydb_runtime::{
  AnyDbConfig,
  runtime::{CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
};
use anydb_runtime_mock::MockCdcFeed;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::SimEngine;

mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Stack size for the SQL execution chain in debug builds.
const TEST_STACK: usize = 16 * 1024 * 1024;

thread_local! {
  /// One-shot terminal failure request of the next `next` call.
  static FAIL_ONCE: Cell<bool> = const { Cell::new(false) };
  /// Number of feeds opened on this test thread.
  static OPEN_CNT: Cell<usize> = const { Cell::new(0) };
}

/// Ordered feed that reports one terminal failure before serving the simulator.
struct FlakyFeed {
  /// Simulator body serving every successful poll.
  inner: MockCdcFeed,
}

impl CdcFeedSpi for FlakyFeed {
  async fn next(&mut self) -> anydb_cdc::Result<Option<CdcChangeBatch>> {
    let fail = FAIL_ONCE.with(Cell::get);
    if fail {
      FAIL_ONCE.with(|flag| flag.set(false));
      return Err(Error::Aborted);
    }
    self.inner.next().await
  }

  fn abort(&mut self) {
    self.inner.abort();
  }
}

impl CdcOpen<MockTiKvClient> for FlakyFeed {
  fn open(
    client: &MockTiKvClient,
    keyspace: &KeyspaceCodec,
    cfg: anydb_cdc::PipelineCfg,
  ) -> anydb_runtime::Result<RuntimeCdcFeed<Self>> {
    OPEN_CNT.with(|cnt| cnt.set(cnt.get() + 1));
    Ok(RuntimeCdcFeed::new(Self {
      inner: MockCdcFeed::new(client.cluster().clone(), keyspace.clone(), cfg),
    }))
  }
}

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

async fn try_exec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<QueryOutcome, Box<PgDiag>> {
  let abort = AbortSource::new();
  let token = abort.token();
  let budget = session.budget_at(Instant::now());
  let out_li = session.execute_simple(query, budget, &token).await?;
  Ok(
    out_li
      .into_iter()
      .next()
      .map_or_else(QueryOutcome::default, own_output),
  )
}

async fn exec(
  session: &mut EmbedSqlSession<MockTiKvClient>,
  query: &str,
) -> Result<(), Box<dyn error::Error>> {
  try_exec(session, query)
    .await
    .map(|_| ())
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

async fn stage_cancel(
  engine: &EngineCtx<MockTiKvClient>,
  pid: u32,
) -> Result<(), Box<dyn error::Error>> {
  let ts = engine.probe().tso.tso().await?;
  let signal = CancelSignal {
    origin_id: LeaseOwnerId::default(),
    expire_ts_ms: tso_physical_ms(ts).saturating_add(30_000),
    pid,
    reason: CancelReason::Cancel,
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
fn cancel_listener_rebuilds_after_terminal_cdc_error() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_node(&cfg)?);
      let (tenant, db, role) = node_a
        .seed(
          "rebuild_t",
          "rebuild_db",
          "rebuild_u",
          TimeoutCeiling::default(),
        )
        .await?;

      let auth = auth_lookup(tenant, db, role).identity.clone();
      let pid = encode_pid(node_b.node_id_wire(), 0, 4244);
      let mut sess = EmbedSqlSession::new(Rc::clone(&node_b), auth);
      sess.set_backend_pid(pid);

      FAIL_ONCE.with(|flag| flag.set(true));
      let mut listener = EmbedCancelListener::<_, FlakyFeed>::with_feed(Rc::clone(&node_b)).await?;
      let first = listener.poll().await;
      assert!(first.is_err(), "the terminal feed failure must surface");

      // The signal is committed while the stream is dead; the rebuild must
      // replay it from the checkpoint and abort the target session.
      stage_cancel(&node_a, pid).await?;
      listener.poll().await?;

      let err = try_exec(&mut sess, "SELECT 1")
        .await
        .expect_err("the rebuilt listener must deliver the cancel");
      assert_eq!(err.sqlstate, "57014");
      assert_eq!(
        OPEN_CNT.with(Cell::get),
        2,
        "the terminal feed must be reopened exactly once"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn notify_listener_rebuilds_after_terminal_cdc_error() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_node(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("nrbl_t", "nrbl_db", "nrbl_u", TimeoutCeiling::default())
        .await?;

      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut listener_sess = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());
      let mut sender = EmbedSqlSession::new(Rc::clone(&node_a), auth);
      exec(&mut listener_sess, "LISTEN rebuild_chan").await?;

      FAIL_ONCE.with(|flag| flag.set(true));
      let mut listener = EmbedNotifyListener::<_, FlakyFeed>::with_feed(Rc::clone(&node_b)).await?;
      assert!(
        listener.poll().await.is_err(),
        "the terminal feed failure must surface"
      );

      exec(&mut sender, "NOTIFY rebuild_chan, 'hello'").await?;
      listener.poll().await?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("rebuild_chan"), String::from("hello"))]
      );
      assert_eq!(
        OPEN_CNT.with(Cell::get),
        2,
        "the terminal feed must be reopened exactly once"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn healthy_listener_keeps_its_stream_open() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let engine = Rc::new(support::mock_engine(&cfg)?);
      let mut listener = EmbedNotifyListener::<_, FlakyFeed>::with_feed(Rc::clone(&engine)).await?;
      for _ in 0..8 {
        listener.poll().await?;
      }
      assert_eq!(
        OPEN_CNT.with(Cell::get),
        1,
        "a healthy listener must never rebuild its stream"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
