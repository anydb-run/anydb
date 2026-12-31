//! SQL integration tests for the built-in `auth.*` API-token control-plane plugin.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, QueryOutcome, auth::try_auth_lookup};
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask};
use anydb_spi_type::{EngineId, PrincipalId, TenantId};
use hio::MockRuntime;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::exec;

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|row| row.get(col))
    .and_then(|cell| cell.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

#[test]
fn auth_sql_control_plane_issues_lists_and_revokes_tokens() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed("default", "appdb", "root", TimeoutCeiling::default())
      .await?;
    let tenant_id = TenantId::new(org.tenant_id).ok_or("missing root tenant id")?;
    let principal_id = PrincipalId::new(role.role_id.get()).ok_or("missing root principal id")?;
    engine.tenant_plane().add_principal(
      tenant_id,
      principal_id,
      "root",
      CapMask::from_raw(CAP_TENANT_ADMIN),
      false,
    )?;
    let mut session =
      EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org, db, role)?.identity);

    let issued = exec(&mut session, "SELECT anydb.token_new('svc')::text").await?;
    let issued_json = cell(&issued, 0, 0);
    assert!(issued_json.contains("\"ok\":true"), "{issued_json}");
    assert!(issued_json.contains("\"label\":\"svc\""), "{issued_json}");
    assert!(issued_json.contains("\"token\":\"adb1."), "{issued_json}");
    let id_start = issued_json
      .find("\"credential_id\":")
      .ok_or("missing credential_id")?
      + "\"credential_id\":".len();
    let digits: String = issued_json[id_start..]
      .chars()
      .take_while(char::is_ascii_digit)
      .collect();
    let credential_id = digits.parse::<u64>()?;
    assert!(credential_id > 0);

    let listed = exec(&mut session, "SELECT anydb.token_ls()::text").await?;
    let list_json = cell(&listed, 0, 0);
    assert!(list_json.contains("\"label\":\"svc\""), "{list_json}");
    assert!(list_json.contains("\"enabled\":true"), "{list_json}");

    let revoke_sql = format!("SELECT anydb.token_revoke({credential_id}::bigint)::text");
    let revoked = exec(&mut session, &revoke_sql).await?;
    assert!(cell(&revoked, 0, 0).contains("\"revoked\":true"));

    let listed = exec(&mut session, "SELECT anydb.token_ls()::text").await?;
    let list_json = cell(&listed, 0, 0);
    assert!(list_json.contains("\"enabled\":false"), "{list_json}");

    let default_token = exec(&mut session, "SELECT anydb.token_new()::text").await?;
    let default_json = cell(&default_token, 0, 0);
    assert!(
      default_json.contains("\"label\":\"default\""),
      "{default_json}"
    );
    assert!(
      default_json.contains(&format!("\"engine_mask\":{}", 1_u64 << EngineId::PG.get())),
      "{default_json}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
