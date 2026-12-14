//! Lease expiry and peer takeover after one compute node fails.

use core::time::Duration;
use std::rc::Rc;

use anydb::PgTenantAuth;
use anydb_base::{DatabaseId, EngineKind, NodeId, TenantId, TimeoutBudget, TimeoutCeiling};
use anydb_catalog::{AdvisoryKind, AdvisoryLockId, NodeLease, advisory_lock_key, node_lease_key};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_tenant::{ConnLeaseScope, ConnLeaseSlice, conn_lease_key, worker_node_id};
use hio::{Runtime, sync::AbortSource, time::sleep};

use super::harness::{
  DATABASE, NODE_A, ROLE, TENANT, TestResult, connect, err_str, exec, on_test_stack, scalar,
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

/// Expires every connection slice one compute node holds.
async fn expire_conn_slice(
  engine: &MockEngine,
  tenant_id: TenantId,
  db_id: DatabaseId,
  node_id: u32,
) -> Result<(), String> {
  let node = worker_node_id(node_id, 0).ok_or_else(|| String::from("bad worker id"))?;
  let scope_li = [
    ConnLeaseScope::Tenant { tenant_id },
    ConnLeaseScope::Engine {
      tenant_id,
      engine: EngineKind::Pg,
    },
    ConnLeaseScope::Database {
      tenant_id,
      engine: EngineKind::Pg,
      db_id,
    },
  ];
  for scope in scope_li {
    let key = conn_lease_key(scope, node);
    let Some(raw) = engine
      .probe()
      .kv
      .get_raw(&key, TimeoutBudget::empty())
      .await
      .map_err(err_str)?
    else {
      continue;
    };
    let mut slice = ConnLeaseSlice::decode(&raw).map_err(err_str)?;
    slice.expires_at_ms = 1;
    engine
      .probe()
      .kv
      .put_raw(
        &key,
        &slice.encode().map_err(err_str)?,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(err_str)?;
  }
  Ok(())
}

/// Attempts to acquire one connection lease for a third worker core.
async fn try_conn_lease(engine: Rc<MockEngine>) -> Result<Result<(), String>, String> {
  let auth = PgTenantAuth::new(engine, 1, Some(TENANT)).map_err(err_str)?;
  auth.plane().set_disconnect_grace_ms(0);
  let req = EngineLoginReq {
    engine: EngineKind::Pg,
    role_name: ROLE,
    database_name: DATABASE,
    tenant_hint: Some(TENANT),
    sni_host: None,
    is_tls: false,
    default_tenant: Some(TENANT),
  };
  let abort = AbortSource::new();
  let lookup = auth
    .resolve_auth(&req, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(err_str)?;
  match auth
    .acquire_conn_lease(&lookup, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(lease) => {
      auth.release_conn_lease(lease).await.map_err(err_str)?;
      Ok(Ok(()))
    }
    Err(err) => Ok(Err(err_str(err))),
  }
}

#[test]
fn node_failure_expires_lease_and_peer_takes_over() -> TestResult {
  on_test_stack(|| {
    let runtime = Runtime::new().map_err(|err| err.to_string())?;
    runtime.block_on(Box::pin(async {
      let cluster = start_cluster().await?;
      let (tenant, db, _) = cluster
        .a
        .engine
        .seed(TENANT, DATABASE, ROLE, TimeoutCeiling::default())
        .await
        .map_err(err_str)?;
      let mut tenant = tenant;
      // Peer A and peer B each hold one slot; a third core must be denied
      // until A's node lease expires.
      tenant.max_conn = 2;
      cluster
        .a
        .engine
        .update_tenant(&tenant)
        .await
        .map_err(err_str)?;
      cluster
        .a
        .engine
        .publish_node_lease(TimeoutBudget::empty())
        .await
        .map_err(err_str)?;
      let mut client_a = connect(&cluster.a).await?;
      exec(&mut client_a, "SELECT pg_advisory_lock(42)").await?;
      let lock_id = AdvisoryLockId::new(AdvisoryKind::Big, 42);
      let held = cluster
        .a
        .engine
        .probe()
        .kv
        .get_advisory_lock(
          tenant.tenant_id.get(),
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
      assert!(
        try_conn_lease(Rc::clone(&cluster.b.engine)).await?.is_err(),
        "both live peers must hold every connection slot"
      );
      cluster.a.stop.trigger();
      sleep(Duration::from_millis(50)).await;
      expire_node_lease(&cluster.a.engine, NODE_A).await?;
      expire_conn_slice(&cluster.a.engine, tenant.tenant_id, db.db_id, NODE_A).await?;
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
      let mut expired = held;
      expired.expire_ts_ms = 1;
      cluster
        .a
        .engine
        .probe()
        .kv
        .put_raw(
          &advisory_lock_key(tenant.tenant_id.get(), db.db_id.get(), lock_id),
          &expired.encode(),
          TimeoutBudget::empty(),
        )
        .await
        .map_err(err_str)?;
      assert_eq!(
        scalar(&mut client_b, "SELECT pg_try_advisory_lock(42)").await?,
        "t"
      );
      try_conn_lease(Rc::clone(&cluster.b.engine))
        .await?
        .map_err(|err| format!("the peer must reclaim the released slot: {err}"))?;
      client_a.close().await;
      client_b.close().await;
      cluster.b.stop.trigger();
      cluster.a.admin_stop.trigger();
      cluster.b.admin_stop.trigger();
      Ok::<(), String>(())
    }))
  })
}
