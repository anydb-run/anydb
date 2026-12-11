//! Cross-node cancellation of active and parked sessions.

use core::time::Duration;

use anydb_net::{PID_NODE_SHIFT, TlsMode, pid_node_id};
use anydb_pg_server::ServerCfg;
use hio::{
  Runtime,
  time::{sleep, timeout},
};

use super::harness::{
  TestResult, Wire, connect, exec, on_test_stack, send_cancel, start_cluster, start_cluster_with,
};

/// Long query aborted by the first cancel request.
const SLOW_QUERY: &str = "SELECT pg_sleep(2)";
/// Short query that outlives the cancel request arrival.
const SHORT_SLEEP: &str = "SELECT pg_sleep(0.3)";

#[test]
fn cross_node_wire_cancel_verifies_secret_and_sheds_flood() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      let mut client_a = connect(&cluster.a).await?;
      exec(
        &mut client_a,
        "CREATE TABLE cancel_rows (id int8 PRIMARY KEY, label text)",
      )
      .await?;
      let mut slow = Wire::connect(&cluster.a).await?;
      let pid = slow.pid;
      let secret = slow.secret.clone();
      let (query, cancel) = hio::join(slow.query(SLOW_QUERY), async {
        sleep(Duration::from_millis(50)).await;
        send_cancel(&cluster.b, pid, &secret).await
      })
      .await;
      cancel?;
      let failure = query.expect_err("the valid cross-node cancel must abort");
      assert!(failure.contains("57014"), "expected 57014, got {failure}");
      let mut slow = Wire::connect(&cluster.a).await?;
      let pid = slow.pid;
      let (query, cancel) = hio::join(slow.query(SHORT_SLEEP), async {
        sleep(Duration::from_millis(20)).await;
        send_cancel(&cluster.b, pid, b"nope").await
      })
      .await;
      cancel?;
      assert!(
        query.is_ok(),
        "a forged wire secret must never abort a session: {query:?}"
      );
      // Exhaust the per-source window. Every request waits for the peer to
      // close its cancel connection, so all 48 are counted before the next.
      for _ in 0..48 {
        send_cancel(&cluster.b, pid, &secret).await?;
      }
      let mut slow = Wire::connect(&cluster.a).await?;
      let pid = slow.pid;
      // The third connection carries its own secret; using the stale first
      // secret would let the rate-limited request appear harmless.
      let secret = slow.secret.clone();
      let (query, cancel) = hio::join(slow.query(SHORT_SLEEP), async {
        sleep(Duration::from_millis(20)).await;
        send_cancel(&cluster.b, pid, &secret).await
      })
      .await;
      cancel?;
      assert!(
        query.is_ok(),
        "the rate-limited cancel must not reach the owner: {query:?}"
      );
      client_a.close().await;
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn invalid_wire_cancel_pid_is_ignored() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      let mut slow = Wire::connect(&cluster.a).await?;
      let pid = slow.pid;
      let secret = slow.secret.clone();
      // A broadcast id (zero sequence) and a negative id can never name a
      // session, so neither may be forwarded as a durable cancel signal.
      let node = pid_node_id(u32::try_from(pid).map_err(|_| String::from("pid must be positive"))?);
      let broadcast = i32::try_from(node << PID_NODE_SHIFT)
        .map_err(|_| String::from("broadcast pid must fit a signed int4"))?;
      let (query, cancel) = hio::join(slow.query(SHORT_SLEEP), async {
        sleep(Duration::from_millis(20)).await;
        let (negative_res, broadcast_res) = hio::join(
          send_cancel(&cluster.b, -1, &secret),
          send_cancel(&cluster.b, broadcast, &secret),
        )
        .await;
        negative_res?;
        broadcast_res
      })
      .await;
      cancel?;
      assert!(
        query.is_ok(),
        "invalid wire pids must never abort a session: {query:?}"
      );
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn cross_node_wire_cancel_wakes_deep_idle_session() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      // The coarse sweep runs once every two seconds, so the next scheduled
      // pass is far beyond the deadline and only the listener wake can unpark
      // the connection in time.
      let cluster = start_cluster_with(ServerCfg {
        tls_mode: TlsMode::Disabled,
        idle_sweep: Duration::from_secs(2),
        idle_park_delay: Duration::ZERO,
        deep_idle: Duration::from_millis(20),
        ..ServerCfg::default()
      })
      .await?;
      let mut slow = Wire::connect(&cluster.a).await?;
      let pid = slow.pid;
      let secret = slow.secret.clone();
      // Let the session dehydrate and the sweep move its overlay to a cold
      // page before the cancel arrives.
      sleep(Duration::from_millis(2300)).await;
      send_cancel(&cluster.b, pid, &secret).await?;
      let sqlstate = timeout(Duration::from_secs(1), slow.cancel_error())
        .await
        .map_err(|_| String::from("deep-idle cross-node cancel timed out"))??;
      assert_eq!(sqlstate, "57014");
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}
