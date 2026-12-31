//! Live real-node S3 control-plane bucket provisioning and PG-to-S3 round-trip checks (`S14`).

use anydb_spi_type::EngineId;
use anydb_verify_e2e::{TestResult, VerifyError, message};

use super::{
  live_pg_s3::{
    free_peer_block, free_tcp_addr, main_node_cfg, peer_offset_addr, pg_connect, pg_scalar,
    provision_tenants, sigv4, spawn_live_node, unique_dir, wait_node_ready,
  },
  pg_wire::PgConn,
};

fn query_rows(pg: &mut PgConn, sql: &str) -> Result<Vec<Vec<Option<String>>>, VerifyError> {
  pg.query(sql).map_err(message)
}

#[test]
fn s14_live_pg_anydb_resource_bucket_create_and_pg_s3_roundtrip() -> TestResult {
  let dir = unique_dir("pg_bucket")?;
  let pg_addr = free_tcp_addr()?;
  let s3_addr = free_tcp_addr()?;
  let admin_addr = free_tcp_addr()?;
  let peer_addr = free_peer_block()?;
  let obj_addr = peer_offset_addr(peer_addr, 1);
  let cfg = main_node_cfg(&dir, pg_addr, s3_addr, admin_addr, peer_addr);
  let mut node = spawn_live_node(dir.clone(), cfg)?;
  wait_node_ready(admin_addr, pg_addr, s3_addr)?;
  let (tid_a, _admin_a, _tid_b, _admin_b) = provision_tenants(&dir, peer_addr, obj_addr)?;

  let mut pg_a = pg_connect(pg_addr, "adm_alpha@s14-alpha", "pg-alpha", "db_alpha")?;
  let mut pg_b = pg_connect(pg_addr, "adm_beta@s14-beta", "pg-beta", "db_beta")?;

  let alpha = "adm_alpha@s14-alpha";
  let alpha_secret = b"sk-alpha-secret".as_slice();
  let beta = "adm_beta@s14-beta";
  let beta_secret = b"sk-beta-secret".as_slice();
  // Both tenants create the same-named S3 bucket `assets` through the S3 control plane.
  assert_eq!(
    sigv4(s3_addr, "PUT", "/assets", alpha, alpha_secret, b"")?.0,
    200
  );
  assert_eq!(
    sigv4(s3_addr, "PUT", "/assets", beta, beta_secret, b"")?.0,
    200
  );

  let select_assets = format!(
    "SELECT resource_id, incarnation FROM anydb.resource \
     WHERE name = 'assets' AND engine_id = {} AND state = 0",
    EngineId::S3.get()
  );
  let rows_a = query_rows(&mut pg_a, &select_assets)?;
  let rows_b = query_rows(&mut pg_b, &select_assets)?;
  assert_eq!(rows_a.len(), 1, "tenant A must own one assets bucket row");
  assert_eq!(rows_b.len(), 1, "tenant B must own one assets bucket row");
  assert_eq!(rows_a[0][1].as_deref(), Some("1"));
  assert_eq!(rows_b[0][1].as_deref(), Some("1"));
  assert_ne!(
    rows_a, rows_b,
    "same-name buckets must keep distinct identity"
  );
  let assets_id = rows_a[0][0]
    .clone()
    .ok_or_else(|| message("missing tenant A assets resource id"))?;
  assert_eq!(
    pg_scalar(
      &mut pg_a,
      &format!("SELECT COUNT(*) FROM anydb.grant WHERE resource_id = {assets_id}")
    )?
    .as_deref(),
    Some("1"),
    "S3 bucket provisioning must attach an owner grant"
  );
  assert_eq!(
    pg_scalar(
      &mut pg_b,
      &format!("SELECT COUNT(*) FROM anydb.grant WHERE resource_id = {assets_id}")
    )?
    .as_deref(),
    Some("0"),
    "another tenant must not observe the bucket grant"
  );

  // Direct PG SQL writes to `anydb.resource` are refused by ControlPlaneOnly.
  let denied = pg_a
    .query(&format!(
      "INSERT INTO anydb.resource (resource_id, tenant_id, namespace, engine_id, name, incarnation, state) \
       VALUES (9501, {}, 'default', {}, 'forged', 1, 0)",
      tid_a.get(),
      EngineId::S3.get()
    ))
    .map_err(message)
    .expect_err("direct INSERT INTO anydb.resource must be denied")
    .to_string();
  assert!(denied.contains("42501"), "expected 42501, got {denied}");

  // S3 HTTP traffic against the provisioned buckets stays isolated per tenant.
  let put = |target: &str, user: &str, secret: &[u8], body: &[u8]| {
    sigv4(s3_addr, "PUT", target, user, secret, body)
  };
  let get =
    |target: &str, user: &str, secret: &[u8]| sigv4(s3_addr, "GET", target, user, secret, b"");
  assert_eq!(
    put("/assets/k1", alpha, alpha_secret, b"alpha-pg-bucket")?.0,
    200
  );
  assert_eq!(
    put("/assets/k1", beta, beta_secret, b"beta-pg-bucket")?.0,
    200
  );
  assert_eq!(
    get("/assets/k1", alpha, alpha_secret)?,
    (200, String::from("alpha-pg-bucket"))
  );
  assert_eq!(
    get("/assets/k1", beta, beta_secret)?,
    (200, String::from("beta-pg-bucket"))
  );

  // A bucket created through S3 HTTP is immediately visible to the owning PG tenant only.
  assert_eq!(put("/s3-created", alpha, alpha_secret, b"")?.0, 200);
  assert_eq!(
    pg_scalar(
      &mut pg_a,
      "SELECT COUNT(*) FROM anydb.resource WHERE name = 's3-created' AND state = 0"
    )?
    .as_deref(),
    Some("1")
  );
  assert_eq!(
    pg_scalar(
      &mut pg_b,
      "SELECT COUNT(*) FROM anydb.resource WHERE name = 's3-created' AND state = 0"
    )?
    .as_deref(),
    Some("0")
  );

  // Non-empty PG-provisioned buckets still refuse deletion until they are drained.
  let (busy_status, _) = sigv4(s3_addr, "DELETE", "/assets", alpha, alpha_secret, b"")?;
  assert_eq!(busy_status, 409);

  let _ = pg_a.close();
  let _ = pg_b.close();
  node.shutdown()?;
  Ok(())
}
