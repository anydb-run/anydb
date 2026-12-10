//! Peer read/write and cross-node notification over the zero-poll CDC stream.

use core::time::Duration;

use anydb_base::TimeoutBudget;
use hio::{Runtime, time::timeout};

use super::harness::{
  TestResult, Wire, connect, err_str, exec, on_test_stack, scalar, start_cluster,
};

/// Channel used by the cross-node notification case.
const CHANNEL: &str = "ha_chan";

#[test]
fn peer_node_read_write_and_notify_over_zero_poll_cdc() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      let mut client_a = connect(&cluster.a).await?;
      let mut client_b = connect(&cluster.b).await?;
      assert_eq!(
        scalar(&mut client_a, "SELECT pg_is_in_recovery()").await?,
        "f"
      );
      assert_eq!(
        scalar(&mut client_b, "SHOW transaction_read_only").await?,
        "off"
      );
      exec(
        &mut client_a,
        "CREATE TABLE ha_rows (id int8 PRIMARY KEY, label text)",
      )
      .await?;
      cluster
        .b
        .engine
        .mark_db_stale(cluster.tenant_id, cluster.db_id, 0, None);
      cluster
        .b
        .engine
        .ensure_db_loaded(cluster.tenant_id, cluster.db_id, TimeoutBudget::empty())
        .await
        .map_err(err_str)?;
      exec(
        &mut client_a,
        "INSERT INTO ha_rows (id, label) VALUES (1, 'from-a')",
      )
      .await?;
      assert_eq!(
        scalar(&mut client_b, "SELECT label FROM ha_rows WHERE id = 1").await?,
        "from-a"
      );
      exec(
        &mut client_b,
        "INSERT INTO ha_rows (id, label) VALUES (2, 'from-b')",
      )
      .await?;
      assert_eq!(
        scalar(&mut client_a, "SELECT count(*) FROM ha_rows").await?,
        "2"
      );
      // A notice published on peer A wakes the listener parked on peer B.
      let mut listener = Wire::connect(&cluster.b).await?;
      listener.query(&format!("LISTEN {CHANNEL}")).await?;
      exec(&mut client_a, &format!("NOTIFY {CHANNEL}, 'cross-node'")).await?;
      let (channel, payload) = timeout(Duration::from_secs(5), listener.notification())
        .await
        .map_err(|_| String::from("cross-node NOTIFY timed out"))??;
      assert_eq!(channel, CHANNEL);
      assert_eq!(payload, "cross-node");
      client_a.close().await;
      client_b.close().await;
      cluster.a.stop.trigger();
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}
