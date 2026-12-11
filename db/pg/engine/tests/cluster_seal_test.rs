//! Cluster activity, advisory, cancel and notification loop of the embedded engine.

use anydb_base::NodeId;
mod support;
use std::{error, rc::Rc, thread::Builder, time::Instant};

use anydb_base::{EngineKind, LeaseOwnerId, TimeoutBudget, TimeoutCeiling, Tso, tso_physical_ms};
use anydb_catalog::{
  AdvisoryKind, AdvisoryLockId, CancelAuth, CancelReason, CancelSignal, repl_slot_key,
};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::MockTiKvClient;
use anydb_net::{CancelRegistry, PID_NODE_MASK, pid_node_id};
use anydb_pg_engine::{
  EmbedSqlSession, QueryOutcome,
  auth::auth_lookup,
  cluster::{EmbedCancelListener, EmbedClusterHook, EmbedNotifyListener},
  own_output,
};
use anydb_pg_err::PgDiag;
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_repl::SlotState;
use anydb_pg_server::{
  cluster::{CancelListenerSpi, ClusterHookSpi, NotifyListenerSpi},
  notify::notify_scan_bound,
};
use anydb_runtime::AnyDbConfig;
use anydb_runtime_mock::MockCdcFeed;
use hio::MockRuntime;
use hio_sync::AbortSource;
use support::SimEngine;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Wraps a non-zero raw node id for the tests that pin one explicitly.
fn node_id(raw: u64) -> anydb_base::NodeId {
  NodeId::new(raw).expect("non-zero node id")
}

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
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("clu_t", "clu_db", "clu_u", TimeoutCeiling::default())
        .await?;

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
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("adv_t", "adv_db", "adv_u", TimeoutCeiling::default())
        .await?;

      let tid = tenant.tenant_id;
      let did = db.db_id;
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "SELECT pg_advisory_lock(42)").await?;
      assert_eq!(node_a.advisory.held_cnt(), 1);
      let lease = node_a
        .catalog
        .get_advisory_lock(
          tid.get(),
          did.get(),
          AdvisoryLockId::new(AdvisoryKind::Big, 42),
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(lease.map(|lock| lock.lock_id), Some(42));

      let out = exec(&mut sess_b, "SELECT pg_try_advisory_lock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "f");

      let out = exec(&mut sess_a, "SELECT pg_advisory_unlock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "t");
      let out = exec(&mut sess_b, "SELECT pg_try_advisory_lock(42)").await?;
      assert_eq!(cell(&out, 0, 0), "t");
      exec(&mut sess_b, "SELECT pg_advisory_unlock_all()").await?;
      assert_eq!(node_b.advisory.held_cnt(), 0);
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
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("can_t", "can_db", "can_u", TimeoutCeiling::default())
        .await?;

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

      // A broadcast to the node pid records its signal under the owning node
      // field of the frozen wire pid layout.
      let signal = node_a
        .catalog
        .get_cancel_signal(
          u64::from(pid_node_id(u32::try_from(target).unwrap_or(0))),
          u32::try_from(target).unwrap_or(0),
          TimeoutBudget::empty(),
        )
        .await?;
      assert!(signal.is_some());

      let mut listener =
        EmbedCancelListener::<_, MockCdcFeed>::with_feed(Rc::clone(&node_b)).await?;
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
fn cross_node_terminate_marks_the_target_session() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("term_t", "term_db", "term_u", TimeoutCeiling::default())
        .await?;

      let _tid = tenant.tenant_id;
      let _did = db.db_id;
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      // Pin the wire backend pid so the cross-node signal targets this
      // session and its local cancel registration.
      sess_b.set_backend_pid(4242);
      let ts = node_a.tso.tso().await?;
      let signal = CancelSignal {
        origin_id: LeaseOwnerId::default(),
        expire_ts_ms: tso_physical_ms(ts).saturating_add(30_000),
        pid: 4242,
        reason: CancelReason::Terminate,
        auth: CancelAuth::Trusted,
      };
      node_a
        .catalog
        .put_cancel_signal(
          node_b.node_id.get() & u64::from(PID_NODE_MASK),
          4242,
          &signal,
          TimeoutBudget::empty(),
        )
        .await?;

      let mut listener =
        EmbedCancelListener::<_, MockCdcFeed>::with_feed(Rc::clone(&node_b)).await?;
      listener.poll().await?;
      assert!(sess_b.is_terminated());
      assert_eq!(listener.take_pid_li(), vec![4242]);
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
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("ntf_t", "ntf_db", "ntf_u", TimeoutCeiling::default())
        .await?;

      let tid = tenant.tenant_id;
      let did = db.db_id;
      let auth = auth_lookup(tenant, db, role).identity.clone();
      let mut sess_a = EmbedSqlSession::new(Rc::clone(&node_a), auth.clone());
      let mut sess_b = EmbedSqlSession::new(Rc::clone(&node_b), auth);

      exec(&mut sess_a, "LISTEN seal_chan").await?;
      let mut listener =
        EmbedNotifyListener::<_, MockCdcFeed>::with_feed(Rc::clone(&node_a)).await?;
      listener.poll().await?;
      let start = node_a.tso.tso().await?;
      let mut raw = CdcPipeline::new(
        node_a.sim_cluster().expect("mock engine").clone(),
        node_a.keyspace.clone(),
        PipelineCfg::new(EngineKind::Pg, Tso::new(start)),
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
fn notify_delivers_across_cores_of_one_node() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let mut core_a = support::mock_engine(&cfg)?;
      core_a.node_id = node_id(0x0000_002a);
      core_a.set_core_id(0);
      let core_a = Rc::new(core_a);
      let mut core_b = core_a.clone_core(&cfg)?;
      // Sibling cores of one compute node share the node id but not the core.
      core_b.node_id = node_id(0x0000_002a);
      core_b.set_core_id(1);
      let core_b = Rc::new(core_b);
      let (tenant, db, role) = core_a
        .seed("core_t", "core_db", "core_u", TimeoutCeiling::default())
        .await?;

      let auth = auth_lookup(tenant, db, role).identity;
      let mut listener_sess = EmbedSqlSession::new(Rc::clone(&core_b), auth.clone());
      let mut sender = EmbedSqlSession::new(Rc::clone(&core_a), auth);

      exec(&mut listener_sess, "LISTEN core_chan").await?;
      let mut listener =
        EmbedNotifyListener::<_, MockCdcFeed>::with_feed(Rc::clone(&core_b)).await?;
      listener.poll().await?;
      exec(&mut sender, "NOTIFY core_chan, 'cross'").await?;
      listener.poll().await?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("core_chan"), String::from("cross"))],
        "a notice published on another core of the same node must be delivered"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn notify_ignores_low_pid_bit_collisions_between_full_node_ids() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let mut node_a = support::mock_engine(&cfg)?;
      node_a.node_id = node_id(0x0001_0001);
      let node_a = Rc::new(node_a);
      let mut node_b = node_a.clone_core(&cfg)?;
      // Both ids end in 0x001, the low twelve bits the wire pid can carry.
      node_b.node_id = node_id(0x0002_0001);
      let node_b = Rc::new(node_b);
      let (tenant, db, role) = node_a
        .seed("coll_t", "coll_db", "coll_u", TimeoutCeiling::default())
        .await?;

      let auth = auth_lookup(tenant, db, role).identity;
      let mut listener_sess = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());
      let mut sender = EmbedSqlSession::new(Rc::clone(&node_a), auth);

      exec(&mut listener_sess, "LISTEN coll_chan").await?;
      let mut listener =
        EmbedNotifyListener::<_, MockCdcFeed>::with_feed(Rc::clone(&node_b)).await?;
      listener.poll().await?;
      exec(&mut sender, "NOTIFY coll_chan, 'distinct'").await?;
      listener.poll().await?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("coll_chan"), String::from("distinct"))],
        "truncating a node id to the low pid bits must not suppress the notice"
      );
      Ok::<(), Box<dyn error::Error>>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn sibling_hook_shares_one_notify_pipeline_and_wakes_shared_registry() -> TestResult {
  on_test_stack(|| {
    let rt = MockRuntime::new().map_err(|e| e.to_string())?;
    rt.block_on(Box::pin(async {
      let cfg = AnyDbConfig::default();
      let node_a = Rc::new(support::mock_engine(&cfg)?);
      let node_b = Rc::new(node_a.clone_core(&cfg)?);
      let (tenant, db, role) = node_a
        .seed("sib_t", "sib_db", "sib_u", TimeoutCeiling::default())
        .await?;

      let auth = auth_lookup(tenant, db, role).identity;
      let mut listener_sess = EmbedSqlSession::new(Rc::clone(&node_b), auth.clone());
      let mut sender = EmbedSqlSession::new(Rc::clone(&node_a), auth);

      exec(&mut listener_sess, "LISTEN sib_chan").await?;
      let mut primary = EmbedClusterHook::<_, MockCdcFeed>::with_feed(Rc::clone(&node_b));
      let mut sibling =
        EmbedClusterHook::<_, MockCdcFeed>::with_feed(Rc::clone(&node_b)).without_notify();
      let mut notify = primary
        .notify_listener()
        .await
        .expect("primary notify result")
        .expect("primary notify listener");
      assert!(
        sibling
          .notify_listener()
          .await
          .expect("sibling notify result")
          .is_none(),
        "a sibling listener of the same engine must not build a second CDC pipeline"
      );
      // Cancellation stays per listener, so a sibling still routes its own
      // signals even without the notification pipeline.
      assert!(
        primary
          .cancel_listener()
          .await
          .expect("primary cancel")
          .is_some()
      );
      assert!(
        sibling
          .cancel_listener()
          .await
          .expect("sibling cancel")
          .is_some()
      );

      notify.poll().await?;
      exec(&mut sender, "NOTIFY sib_chan, 'once'").await?;
      notify.poll().await?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("sib_chan"), String::from("once"))],
        "one remote notice must reach the local listener exactly once"
      );

      // Both listeners of the engine share one registry, so a wake sent
      // through either handle reaches a session accepted on the other one.
      let registry = CancelRegistry::new().map_err(|err| err.to_string())?;
      let first = registry.clone();
      let second = registry.clone();
      let first_token = first.register(4101, b"sibc");
      let second_token = second.register(4102, b"sibc");
      assert!(second.abort(4101));
      assert!(first_token.is_aborted());
      assert!(!second_token.is_aborted());
      assert!(first.abort(4102));
      assert!(second_token.is_aborted());
      assert!(registry.contains(4101));
      assert!(registry.contains(4102));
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
    let engine = Rc::new(support::mock_engine(&cfg).expect("engine"));
    let mut hook = EmbedClusterHook::<_, MockCdcFeed>::with_feed(Rc::clone(&engine));
    assert!(hook.notify_listener().await.expect("notify").is_some());
    assert!(hook.cancel_listener().await.expect("cancel").is_some());
    let mut sibling = EmbedClusterHook::<_, MockCdcFeed>::with_feed(engine).without_notify();
    assert!(sibling.notify_listener().await.expect("notify").is_none());
    assert!(
      sibling
        .cancel_listener()
        .await
        .expect("sibling cancel")
        .is_some()
    );
  }));
}
