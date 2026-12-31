//! Cross-end token hash parity test (`GV2_30`): confirmation tokens issued by
//! `anydb_mail_core` verify through the PG control plane SQL entry point
//! `anydb.mail_forward_dest_verify`, while tampered tokens are rejected without
//! consuming the valid token.
#![cfg(all(feature = "role-sql", feature = "mail_send"))]

use std::{error, rc::Rc};

use anydb_base::{TimeoutBudget, TimeoutCeiling, crypto::sha256};
use anydb_mail_core::{FWD_DEST_VERIFIED, MailPlane};
use anydb_mail_server::{MailServerModule, encode_forward_token_hex};
use anydb_mock_obj::MemObjStore;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgModule, auth::try_auth_lookup};
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use anydb_spi_type::TenantId;
use hio::Runtime;
use hio_exec::try_set_wall_clock_us;
use hio_sync::AbortSource;

#[path = "pg_tenant_support/mod.rs"]
mod support;

type TestResult = Result<(), Box<dyn error::Error>>;

async fn exec(
  session: &mut support::MockSession,
  sql: &str,
) -> Result<Vec<Vec<String>>, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  let out = session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
    .map_err(|diag| format!("sql `{sql}` ({}): {}", diag.sqlstate, diag.message))?;
  let Some(ExecOutput::RowSet(batch)) = out.into_iter().next() else {
    return Ok(Vec::new());
  };
  Ok(
    batch
      .row_li
      .into_iter()
      .map(|row| {
        row
          .iter()
          .map(|cell| {
            cell
              .map(|value| String::from_utf8_lossy(value).into_owned())
              .unwrap_or_default()
          })
          .collect()
      })
      .collect(),
  )
}

async fn exec_err(
  session: &mut support::MockSession,
  sql: &str,
) -> Result<String, Box<dyn error::Error>> {
  let abort = AbortSource::new();
  match session
    .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
    .await
  {
    Ok(_) => Err(format!("expected SQL error for `{sql}`").into()),
    Err(diag) => Ok(diag.sqlstate.to_string()),
  }
}

#[test]
fn gv2_30_mail_core_token_verifies_through_pg_verify_forward_dest() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let base_ms = 1_750_000_000_000_u64;
    let _ = try_set_wall_clock_us(base_ms * 1000);

    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let mut schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    schemas.extend(MailServerModule.static_schema_li().iter());
    engine.register_static_schemas(&schemas);

    let (org, db, role) = engine
      .seed(
        "gv230",
        "gv230_db",
        "gv230_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), db, role)?.identity,
    );
    exec(&mut sess, "SELECT anydb.mail_enable()").await?;

    let plane = MailPlane::new(engine.backend.clone(), MemObjStore::new())?;
    let (rec, confirm_tok, _optout_tok) = plane
      .add_forward_dest(tid, "cross@ext.example", base_ms)
      .await?;
    assert_eq!(
      rec.verify_token_hash,
      sha256(&confirm_tok).to_vec(),
      "mail_core must persist a cryptographic SHA-256 digest"
    );

    let confirm_hex = encode_forward_token_hex(&confirm_tok);
    let mut tampered_tok = confirm_tok.clone();
    tampered_tok[0] ^= 0x80;
    let tampered_hex = encode_forward_token_hex(&tampered_tok);
    let sqlstate = exec_err(
      &mut sess,
      &format!("SELECT anydb.mail_forward_dest_verify('cross@ext.example', '{tampered_hex}')"),
    )
    .await?;
    assert_eq!(sqlstate, "42501");

    let verified = exec(
      &mut sess,
      &format!("SELECT anydb.mail_forward_dest_verify('cross@ext.example', '{confirm_hex}')::text"),
    )
    .await?;
    assert!(
      verified
        .first()
        .and_then(|row| row.first())
        .is_some_and(|cell| cell.contains("\"verified\":true")),
      "valid mail_core token must verify through SQL"
    );
    let row = plane
      .get_forward_dest(tid, "cross@ext.example")
      .await?
      .ok_or("missing forward destination after verification")?;
    assert_eq!(row.verify_state, FWD_DEST_VERIFIED);
    Ok::<(), Box<dyn error::Error>>(())
  }))
}
