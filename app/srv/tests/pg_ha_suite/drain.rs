//! Graceful drain health reporting and peer data retention.

use core::time::Duration;

use hio::Runtime;
use hio_exec::sleep;

use super::harness::{
  TestResult, Wire, connect, exec, http_get, on_test_stack, scalar, start_cluster,
};

#[test]
fn graceful_drain_reports_503_and_peer_keeps_data() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      sleep(Duration::from_millis(20)).await;
      let health = http_get(cluster.a.admin, "/healthz").await?;
      assert!(
        health.starts_with("HTTP/1.1 200"),
        "healthy peer must answer 200: {health}"
      );
      let mut client_a = connect(&cluster.a).await?;
      exec(
        &mut client_a,
        "CREATE TABLE drain_rows (id int8 PRIMARY KEY, payload text)",
      )
      .await?;
      exec(
        &mut client_a,
        "INSERT INTO drain_rows VALUES (1, 'kept'), (2, 'kept')",
      )
      .await?;
      // Drain the health latch before the listener closes so the admin
      // surface reports the graceful state immediately.
      cluster.a.ready.set(false);
      let draining = http_get(cluster.a.admin, "/healthz").await?;
      assert!(
        draining.starts_with("HTTP/1.1 503") && draining.contains("draining"),
        "draining peer must answer 503: {draining}"
      );
      cluster.a.stop.trigger();
      sleep(Duration::from_millis(100)).await;
      let err = Wire::connect(&cluster.a)
        .await
        .err()
        .expect("a draining peer must refuse new handshakes");
      assert!(
        !err.is_empty(),
        "draining peer handshake refusal must return a diagnostic error"
      );
      let mut client_b = connect(&cluster.b).await?;
      assert_eq!(
        scalar(&mut client_b, "SELECT count(*) FROM drain_rows").await?,
        "2"
      );
      client_a.close().await;
      client_b.close().await;
      cluster.a.admin_stop.trigger();
      cluster.b.stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}
