//! Termination and cancellation of dehydrated wire sessions.
//!
//! A parked connection owns no executor, so a terminate must reach the wire
//! idle table through the engine hook and wake the sweep immediately; a plain
//! cancel has no running statement and must leave the connection open.

use core::time::Duration;

use anydb_net::{PID_SEQ_BROADCAST, encode_pid};
use anydb_pg_proto::FeMessage;
use anydb_pg_server::ServerCfg;
use hio::Runtime;
use hio_conn::TlsMode;
use hio_exec::{sleep, timeout};

use super::harness::{
  NODE_A, Peer, TestResult, Wire, connect, encode, err_str, on_test_stack, scalar, send_cancel,
  start_cluster_with,
};

/// Park delay and a coarse sweep far beyond the delivery deadline, so only the
/// immediate idle-sweep wake can deliver a terminate in time.
fn park_cfg() -> ServerCfg {
  ServerCfg {
    tls_mode: TlsMode::Disabled,
    idle_park_delay: Duration::ZERO,
    ..ServerCfg::default()
  }
}

/// Opens one session, runs a statement and lets the core park the transport.
async fn parked(peer: &Peer) -> Result<Wire, String> {
  let mut wire = Wire::connect(peer).await?;
  wire.query("SELECT 1").await?;
  sleep(Duration::from_millis(120)).await;
  Ok(wire)
}

/// Waits for the administrator-shutdown diagnostic and a closed socket.
async fn expect_terminate(wire: &mut Wire) -> Result<(), String> {
  let sqlstate = timeout(Duration::from_millis(900), wire.cancel_error())
    .await
    .map_err(|_| String::from("terminate was not delivered promptly"))??;
  assert_eq!(sqlstate, "57P01");
  assert!(
    wire.stream.read_frame().await.map_err(err_str)?.is_none(),
    "an administrator terminate must close the connection"
  );
  Ok(())
}

#[test]
fn parked_pid_terminate_releases_the_connection() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster_with(park_cfg()).await?;
      let mut wire = parked(&cluster.a).await?;
      let pid = wire.pid;
      let mut admin = connect(&cluster.a).await?;
      let res = scalar(&mut admin, &format!("SELECT pg_terminate_backend({pid})")).await?;
      assert_eq!(res, "t", "the superuser terminate must be accepted");
      expect_terminate(&mut wire).await?;
      // A fresh login proves the backend slot and its quota lease were released.
      let mut again = connect(&cluster.a).await?;
      again.close().await;
      admin.close().await;
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn node_broadcast_terminate_reaches_a_peer_parked_session() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster_with(park_cfg()).await?;
      let mut wire = parked(&cluster.a).await?;
      let node_pid = encode_pid(NODE_A, 0, PID_SEQ_BROADCAST);
      let mut admin = connect(&cluster.b).await?;
      let res = scalar(
        &mut admin,
        &format!("SELECT pg_terminate_backend({node_pid})"),
      )
      .await?;
      assert_eq!(res, "t", "the node broadcast must be accepted");
      expect_terminate(&mut wire).await?;
      let mut again = connect(&cluster.a).await?;
      again.close().await;
      admin.close().await;
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn local_active_pid_terminate_releases_the_connection() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster_with(park_cfg()).await?;
      let mut wire = Wire::connect(&cluster.a).await?;
      let pid = wire.pid;
      let body = encode(FeMessage::Query {
        query: "SELECT pg_sleep(2)",
      })?;
      wire
        .stream
        .write_frame(body[0], &body[5..])
        .await
        .map_err(err_str)?;
      wire.stream.flush().await.map_err(err_str)?;
      sleep(Duration::from_millis(50)).await;
      let mut admin = connect(&cluster.a).await?;
      let res = scalar(&mut admin, &format!("SELECT pg_terminate_backend({pid})")).await?;
      assert_eq!(res, "t", "the local terminate must be accepted");
      expect_terminate(&mut wire).await?;
      admin.close().await;
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}

#[test]
fn plain_cancel_keeps_the_parked_connection() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster_with(park_cfg()).await?;
      let mut wire = parked(&cluster.a).await?;
      let cancel_res = send_cancel(&cluster.a, wire.pid, &wire.secret).await;
      assert_eq!(cancel_res, Ok(()));
      // The parked session has no running statement, so the cancel is a no-op
      // and the connection must still answer the next request.
      let query_res = wire.query("SELECT 1").await;
      assert_eq!(query_res, Ok(()));
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}
