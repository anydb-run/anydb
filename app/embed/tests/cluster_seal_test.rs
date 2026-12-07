//! Cluster activity, advisory, cancel and notification loop of the embedded engine.

use std::{error, rc::Rc, thread::Builder, time::Instant};

use anydb::{
  AnyDbConfig, EmbedSqlSession, EngineCtx, QueryOutcome,
  auth::auth_lookup,
  cluster::{EmbedCancelListener, EmbedClusterHook, EmbedNotifyListener},
  own_output,
};
use anydb_base::{TimeoutBudget, TimeoutCeiling, tso_physical_ms};
use anydb_catalog::repl_slot_key;
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_repl::SlotState;
use anydb_pg_server::{
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
  notify::notify_scan_bound,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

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

async fn try_exec(session: &mut EmbedSqlSession, query: &str) -> Result<QueryOutcome, Box<PgDiag>> {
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
  session: &mut EmbedSqlSession,
  query: &str,
) -> Result<QueryOutcome, Box<dyn error::Error>> {
  try_exec(session, query)
    .await
    .map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res
    .row_li
    .get(row)
    .and_then(|line| line.get(col))
    .and_then(|value| value.as_ref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn cluster_views_aggregate_node_leases_and_slots() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("clu_t", "clu_db", "clu_u", TimeoutCeiling::default())
        .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      let tid = tenant.tenant_id;
      let did = db.db_id;
      let auth = auth_lookup(tenant, db, role).identity.clone();

      node_a.publish_node_lease(TimeoutBudget::empty()).await?;
      node_b.publish_node_lease(TimeoutBudget::empty()).await?;
      let ts = node_a.tso.tso().await?;
      let now_ms = tso_physical_ms(ts);
      let mut slot = SlotState::new("slot_a", "pgoutput", 0x1000);
      slot.acquire(7, now_ms, 60_000)?;
      node_a
        .catalog
        .put_raw(
          &repl_slot_key(tid.get(), did.get(), slot.slot_id),
          &slot.encode(),
          TimeoutBudget::empty(),
        )
        .await?;
      node_a.refresh_cluster_view(TimeoutBudget::empty()).await?;

      let mut sess = EmbedSqlSession::new(Rc::clone(&node_a), auth);
      let out = exec(
        &mut sess,
        "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'compute node'",
      )
      .await?;
      assert_eq!(cell(&out, 0, 0), "2");

      let out = exec(
        &mut sess,
        "SELECT application_name FROM pg_stat_replication",
      )
      .await?;
      assert_eq!(cell(&out, 0, 0), "slot_a");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn advisory_leases_are_visible_across_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("adv_t", "adv_db", "adv_u", TimeoutCeiling::default())
        .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      let tid = tenant.tenant_id;
      let did = db.db_id;
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "SELECT pg_advisory_lock(42)").await?;
      assert_eq!(node_a.advisory.held_cnt(), 1);
      let lease = node_a
        .catalog
        .get_advisory_lock(tid.get(), did.get(), 42, TimeoutBudget::empty())
        .await?;
      assert_eq!(lease.map(|lock| lock.lock_id), Some(42));

      let out = exec(&mut sess_b, "SELECT pg_try_advisory_lock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "f");

      let out = exec(&mut sess_a, "SELECT pg_advisory_unlock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "t");
      let out = exec(&mut sess_b, "SELECT pg_try_advisory_lock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "t");
      exec(&mut sess_b, "SELECT pg_advisory_unlock_all()").await?;
      assert_eq!(node_a.advisory.held_cnt(), 0);
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn cross_node_cancel_signal_aborts_target_backend() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("can_t", "can_db", "can_u", TimeoutCeiling::default())
        .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      let tid = tenant.tenant_id;
      let did = db.db_id;
      let mut auth = auth_lookup(tenant, db, role).identity.clone();
      auth.is_superuser = true;
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      node_b.publish_node_lease(TimeoutBudget::empty()).await?;
      node_a.refresh_cluster_view(TimeoutBudget::empty()).await?;
      let target = node_b.node_pid();
      let out = exec(
        &mut sess_a,
        &format!("SELECT pg_cancel_backend({target}::int)"),
      )
      .await?;
      assert_eq!(cell(&out, 0, 0), "t");

      let signal = node_a
        .catalog
        .get_cancel_signal(
          tid.get(),
          did.get(),
          u32::try_from(target).unwrap_or(0),
          TimeoutBudget::empty(),
        )
        .await?;
      assert!(signal.is_some());

      let mut listener = EmbedCancelListener::new(Rc::clone(&node_b));
      listener.poll().await?;
      let err = try_exec(&mut sess_b, "SELECT 1")
        .await
        .expect_err("target backend must observe the cancel");
      assert_eq!(err.sqlstate, "57014");
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn notify_cdc_listener_delivers_across_nodes() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(EngineCtx::new_mock(&cfg)?);
      let node_b = Rc::new(node_a.clone_mock(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("ntf_t", "ntf_db", "ntf_u", TimeoutCeiling::default())
        .await?;
      assert!(node_b.reload_catalog(TimeoutBudget::empty()).await?);
      let tid = tenant.tenant_id;
      let did = db.db_id;
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "LISTEN seal_chan").await?;
      let mut listener = EmbedNotifyListener::new(Rc::clone(&node_a));
      listener.poll().await?;
      let start = node_a.tso.tso().await?;
      let mut raw = anydb_cdc::CdcPipeline::new(
        node_a.cluster.clone(),
        node_a.keyspace.clone(),
        anydb_cdc::PipelineCfg::new(anydb_base::EngineKind::Pg, anydb_base::Tso::new(start)),
      );
      raw.poll().await?;
      exec(&mut sess_b, "NOTIFY seal_chan, 'hello'").await?;
      let batch = raw.poll().await?;
      assert!(!batch.change_li.is_empty(), "raw CDC saw no notify row");
      let (begin, end) = notify_scan_bound(tid, did, 0);
      let ts = node_b.tso.tso().await?;
      let pair_li = node_b
        .catalog
        .backend()
        .scan(ScanReq {
          begin,
          end,
          limit: 16,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: "test".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?;
      assert!(!pair_li.is_empty(), "notify log row was not persisted");
      listener.poll().await?;
      let notification_li = sess_a.take_notification_li();
      assert_eq!(
        notification_li,
        vec![(String::from("seal_chan"), String::from("hello"))]
      );

      exec(&mut sess_b, "BEGIN").await?;
      exec(&mut sess_b, "NOTIFY seal_chan, 'txn'").await?;
      exec(&mut sess_b, "COMMIT").await?;
      listener.poll().await?;
      let notification_li = sess_a.take_notification_li();
      assert_eq!(
        notification_li,
        vec![(String::from("seal_chan"), String::from("txn"))]
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn cluster_hook_builds_both_listeners() {
  let rt = MockRuntime::new().expect("runtime");
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(EngineCtx::new_mock(&cfg).expect("engine"));
    let mut hook = EmbedClusterHook::new(engine);
    assert!(hook.notify_listener().is_some());
    assert!(hook.cancel_listener().is_some());
  }));
}
