use std::time::Duration;

use anydb_base::RoleId;
use anydb_pg_engine::CreateRoleSpec;
use anydb_spi_tenant::{CAP_TENANT_ADMIN, VALKEY_ALL};
use anydb_spi_type::EngineMask;
use anydb_valkey_engine::wire::{ServeCfg, serve};
use hio::{
  Either, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  select,
  tcp::{connect, listen},
  time::sleep,
};
use serde::Deserialize;

use super::*;

#[derive(Deserialize)]
struct Enabled {
  resource_id: u64,
}

#[derive(Deserialize)]
struct Issued {
  token: String,
}

async fn check_data_plane(
  engine: &support::MockEngine,
  session: &mut support::MockSession,
  resource: u64,
) -> TestResult {
  let sql = format!(
    "SELECT anydb.token_new('valkey', 8::bigint, 7::bigint, {resource}::bigint, NULL::bigint)::text"
  );
  let row = exec_ok(session, &sql).await?;
  let issued: Issued = sonic_rs::from_str(row[0][0].as_deref().ok_or("missing token")?)?;
  let listener = listen("127.0.0.1:0")?;
  let addr = listener.local_addr()?;
  let stop = AbortSource::new();
  let server = serve(
    listener,
    Rc::clone(engine.tenant_plane()),
    engine.kv_backend(),
    engine.sys_kv_backend(),
    ServeCfg::new(1, 1000),
    stop.token(),
  );
  let client = async {
    let mut stream = connect(addr).await?;
    let req = format!(
      concat!(
        "AUTH {} {}\r\nSET team:x 41\r\n",
        "EVAL \"return redis.call('INCR', KEYS[1])\" 1 team:x\r\n",
        "GET team:x\r\nGET other:x\r\n"
      ),
      resource, issued.token,
    );
    stream.write_all(req.into_bytes()).await.0?;
    let expected = b"+OK\r\n+OK\r\n:42\r\n$2\r\n42\r\n-NOPERM access denied\r\n";
    let mut replies = Vec::new();
    while replies.len() < expected.len() {
      let (n, buf) = stream.read(vec![0; 4096]).await;
      let n = n?;
      if n == 0 {
        break;
      }
      replies.extend_from_slice(&buf[..n]);
    }
    assert_eq!(replies, expected);
    stop.abort();
    TestResult::Ok(())
  };
  let both = async {
    let (server, client) = hio::join(server, client).await;
    client?;
    server?;
    TestResult::Ok(())
  };
  match select(both, sleep(Duration::from_secs(5))).await {
    Either::Left(result) => result,
    Either::Right(()) => Err("Valkey listener timeout".into()),
  }
}

#[test]
fn valkey_sql_management() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let (engine, _) = admin_provision_engine(&cluster)?;
    let root = engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    let org = OrgId::new(root.tenant_id);
    let db = engine
      .ensure_database(org, "sys_db", RoleId::new(1))
      .await?;
    let role = engine
      .create_role(CreateRoleSpec::login(
        org,
        db.db_id,
        "vk_admin",
        true,
        CapMask::from_raw(CAP_TENANT_ADMIN | VALKEY_ALL),
        None,
      ))
      .await?;
    let pid = role.role_id.get();
    let mut session = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(root, db, role)?.identity,
    );
    let enabled = exec_ok(&mut session, "SELECT anydb.valkey_enable()::text").await?;
    assert_eq!(
      enabled,
      exec_ok(&mut session, "SELECT anydb.valkey_enable()::text").await?
    );
    let sql = format!("SELECT anydb.valkey_acl_set({pid}::bigint, 0, 'team:', 7::bigint)");
    exec_ok(&mut session, &sql).await?;
    let resource: Enabled =
      sonic_rs::from_str(enabled[0][0].as_deref().ok_or("missing resource")?)?;
    check_data_plane(&engine, &mut session, resource.resource_id).await?;
    let rows = exec_ok(&mut session, "SELECT cap_mask FROM anydb.valkey_acl").await?;
    assert_eq!(rows[0][0].as_deref(), Some("7"));
    expect_denied(&mut session, "DELETE FROM anydb.valkey_acl").await?;
    exec_ok(
      &mut session,
      "SELECT anydb.valkey_replica_set('127.0.0.1', 6380)",
    )
    .await?;
    assert_eq!(
      exec_ok(&mut session, "SELECT host FROM anydb.valkey_replica").await?[0][0].as_deref(),
      Some("127.0.0.1")
    );
    exec_ok(&mut session, "SELECT anydb.valkey_replica_rm()").await?;
    exec_ok(
      &mut session,
      &format!("SELECT anydb.valkey_acl_rm({pid}::bigint)"),
    )
    .await?;
    assert!(
      exec_ok(&mut session, "SELECT cap_mask FROM anydb.valkey_acl")
        .await?
        .is_empty()
    );
    TestResult::Ok(())
  }))
}
