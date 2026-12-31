use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, StaticTable, TableSchema};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};
use rel_derive::RelTable;

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 4001,
  name = "ext_route_rule",
  shard_by = "tenant_id",
  pk = "rule_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
struct ExtRouteRuleRow {
  pub rule_id: u64,
  pub tenant_id: u64,
  pub domain_norm: String,
  pub enabled: bool,
}

static EXT_ROUTE_SCHEMA: &[&TableSchema] = &[&ExtRouteRuleRow::SCHEMA];

#[test]
fn module_registered_static_tables_stream_and_reject_direct_sql_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, _pg_client) = admin_provision_engine(&cluster)?;
    engine.register_static_schemas(EXT_ROUTE_SCHEMA);

    let (plat_org, plat_db, plat_root) = engine
      .seed(
        "ext_mod_org",
        "sys_db",
        "plat_root",
        TimeoutCeiling::default(),
      )
      .await?;
    let plat_auth = try_auth_lookup(plat_org, plat_db, plat_root)
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let org_id = plat_auth.tenant_id.get();
    let mut sess = EmbedSqlSession::new(Rc::clone(&engine), plat_auth);

    // 1. Direct SQL writes are rejected by ControlPlaneOnly.
    expect_denied(
      &mut sess,
      &format!(
        "INSERT INTO anydb.ext_route_rule (rule_id, tenant_id, domain_norm, enabled) \
         VALUES (1, {org_id}, 'example.test', true)"
      ),
    )
    .await?;

    // 2. Internal RelCatalog writes remain the supported path and stream via SQL.
    let tid = TenantId::new(org_id).ok_or("zero tenant")?;
    let row = ExtRouteRuleRow {
      rule_id: 1,
      tenant_id: org_id,
      domain_norm: String::from("example.test"),
      enabled: true,
    };
    let key = row.key();
    let mut txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        ExtRouteRuleRow::TABLE,
      )
      .await?;
    ExtRouteRuleRow::put(&mut txn, &row).await?;
    txn.commit().await?;

    let rows = exec_ok(
      &mut sess,
      "SELECT rule_id, domain_norm, enabled FROM anydb.ext_route_rule ORDER BY rule_id",
    )
    .await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("1"));
    assert_eq!(rows[0][1].as_deref(), Some("example.test"));
    assert_eq!(rows[0][2].as_deref(), Some("t"));

    expect_denied(
      &mut sess,
      "UPDATE anydb.ext_route_rule SET enabled = false WHERE rule_id = 1",
    )
    .await?;
    expect_denied(
      &mut sess,
      "DELETE FROM anydb.ext_route_rule WHERE rule_id = 1",
    )
    .await?;
    let rows = exec_ok(
      &mut sess,
      "SELECT enabled FROM anydb.ext_route_rule WHERE rule_id = 1",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some(String::from("t"))]]);

    let mut updated = row;
    updated.enabled = false;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        ExtRouteRuleRow::TABLE,
      )
      .await?;
    ExtRouteRuleRow::put(&mut txn, &updated).await?;
    txn.commit().await?;
    let rows = exec_ok(
      &mut sess,
      "SELECT enabled FROM anydb.ext_route_rule WHERE rule_id = 1",
    )
    .await?;
    assert_eq!(rows, vec![vec![Some(String::from("f"))]]);

    let mut txn = engine
      .rel_catalog()
      .begin(
        tid,
        DatabaseId::new(0),
        SchemaId::new(0),
        ExtRouteRuleRow::TABLE,
      )
      .await?;
    ExtRouteRuleRow::remove(&mut txn, &key).await?;
    txn.commit().await?;
    assert!(
      exec_ok(&mut sess, "SELECT rule_id FROM anydb.ext_route_rule")
        .await?
        .is_empty()
    );
    Ok(())
  }))
}
