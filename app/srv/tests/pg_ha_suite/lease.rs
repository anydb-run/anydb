//! Lease expiry and peer takeover after one compute node fails.

use core::time::Duration;
use std::rc::Rc;

use anydb_base::{NodeId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{AdvisoryKind, AdvisoryLockId, NodeLease, node_lease_key};
use anydb_pg_engine::PgOrgAuth;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, Error as TenantErr};
use anydb_spi_type::EngineId;
use hio::Runtime;
use hio_exec::sleep;
use hio_sync::AbortSource;

use super::harness::{
  DATABASE, NODE_A, ORG, ROLE, TestResult, connect, err_str, exec, on_test_stack, scalar,
  start_cluster,
};
use crate::support::MockEngine;

/// Expires the node lease of one compute node.
async fn expire_node_lease(engine: &MockEngine, node_id: u32) -> Result<(), String> {
  let id = NodeId::new(u64::from(node_id)).ok_or_else(|| String::from("bad node id"))?;
  let current = engine
    .probe()
    .kv
    .get_node_lease(id.get(), TimeoutBudget::empty())
    .await
    .map_err(err_str)?
    .ok_or_else(|| String::from("node lease missing"))?;
  let expired = NodeLease {
    expire_ts_ms: 1,
    ..current
  };
  engine
    .probe()
    .kv
    .put_raw(
      &node_lease_key(id.get()),
      &expired.encode(),
      TimeoutBudget::empty(),
    )
    .await
    .map_err(err_str)
}

/// Attempts to acquire one connection lease on `engine`.
async fn try_conn_lease(engine: Rc<MockEngine>) -> Result<Result<(), TenantErr>, String> {
  let auth = PgOrgAuth::new(engine, Some(ORG));
  let req = EngineLoginReq {
    engine_id: EngineId::PG,
    principal_name: ROLE,
    database_name: DATABASE,
    tenant_hint: Some(ORG),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(ORG),
  };
  let abort = AbortSource::new();
  let lookup = auth
    .resolve_auth(&req, None, &abort.token())
    .await
    .map_err(err_str)?;
  match auth.acquire_conn_lease(&lookup, None, &abort.token()).await {
    Ok(lease) => {
      auth.release_conn_lease(lease).await.map_err(err_str)?;
      Ok(Ok(()))
    }
    Err(err) => Ok(Err(err)),
  }
}

#[test]
fn node_failure_expires_lease_and_peer_takes_over() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      let (mut org, db, _) = cluster
        .a
        .engine
        .seed(ORG, DATABASE, ROLE, TimeoutCeiling::default())
        .await
        .map_err(err_str)?;
      // Cap each compute node's active slots to 1 so an active connection on B
      // blocks a second login until released.
      org.resource_limit = 1;
      cluster.a.engine.update_org(&org).await.map_err(err_str)?;
      cluster
        .a
        .engine
        .publish_node_lease(TimeoutBudget::empty())
        .await
        .map_err(err_str)?;
      let mut client_a = connect(&cluster.a).await?;
      exec(&mut client_a, "SELECT pg_advisory_lock(42)").await?;
      let lock_id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
      let _held = cluster
        .a
        .engine
        .probe()
        .kv
        .get_advisory_lock(
          org.tenant_id,
          db.db_id.get(),
          lock_id,
          TimeoutBudget::empty(),
        )
        .await
        .map_err(err_str)?
        .ok_or_else(|| String::from("advisory lock was not persisted"))?;
      let mut client_b = connect(&cluster.b).await?;
      assert_eq!(
        scalar(&mut client_b, "SELECT pg_try_advisory_lock(42)").await?,
        "f"
      );
      let lease_res = try_conn_lease(Rc::clone(&cluster.b.engine)).await?;
      assert!(
        matches!(lease_res, Err(TenantErr::QuotaExceeded)),
        "live connection on peer B must consume its connection slot: {lease_res:?}"
      );
      cluster.a.stop.trigger();
      sleep(Duration::from_millis(50)).await;
      expire_node_lease(&cluster.a.engine, NODE_A).await?;
      cluster
        .b
        .engine
        .refresh_cluster_view(TimeoutBudget::empty())
        .await
        .map_err(err_str)?;
      assert!(
        !cluster
          .b
          .engine
          .probe()
          .cluster_view
          .borrow()
          .node_lease_li
          .iter()
          .any(|lease| lease.node_id.get() == u64::from(NODE_A)),
        "an expired node lease must leave the peer cluster view"
      );
      assert_eq!(
        scalar(&mut client_b, "SELECT pg_try_advisory_lock(42)").await?,
        "t"
      );
      client_a.close().await;
      client_b.close().await;
      sleep(Duration::from_millis(20)).await;
      try_conn_lease(Rc::clone(&cluster.b.engine))
        .await?
        .map_err(|err| format!("peer B must reclaim its slot after close: {err}"))?;
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}
