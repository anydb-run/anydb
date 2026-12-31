//! Integration coverage for `HI1_40` SMTP normalization and JSON reply encoding
//! through the public `mail.*` SQL control-plane entry points.

use std::{error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, PgModule, QueryOutcome, auth};
use hio::MockRuntime;

#[path = "em1_06/schema.rs"]
mod mail_schema;
#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use mail_schema::{TEST_MAIL_TABLE_LI, seed_mock_tenant_row};
use simple::exec;

type TestResult = Result<(), Box<dyn error::Error>>;

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn mail_session()
-> Result<(Rc<support::MockEngine>, support::MockSession), Box<dyn error::Error>> {
  let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  let (org, db, admin) = engine
    .seed(
      "hi1_40_smtp_org",
      "hi1_40_db",
      "admin",
      TimeoutCeiling::default(),
    )
    .await?;
  seed_mock_tenant_row(&engine, &org, org.created_ms).await?;
  let auth = auth::try_auth_lookup(org, db, admin).map_err(|err| err.to_string())?;
  let mut sess = EmbedSqlSession::new(Rc::clone(&engine), auth.identity);
  exec(&mut sess, "SELECT anydb.mail_enable()").await?;
  Ok((engine, sess))
}

#[test]
fn mail_domain_bind_rejects_invalid_labels_and_normalizes_domain() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut sess) = mail_session().await?;

    for bad in ["a$b.c", "bad_host.example", "_dmarc.example", "localhost"] {
      let sql = format!("SELECT anydb.mail_domain_bind('{bad}')");
      assert!(exec(&mut sess, &sql).await.is_err(), "must reject {bad}");
    }

    let out = exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind(' Example.COM. ')::text",
    )
    .await?;
    let txt = cell(&out, 0, 0);
    assert!(txt.starts_with('{'), "{txt}");
    assert!(txt.contains("\"domain\":\"example.com\""), "{txt}");
    assert!(txt.contains("\"required_dns_records\":[{"), "{txt}");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn mail_forward_dest_set_rejects_unpaired_angles_and_normalizes_mailbox() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut sess) = mail_session().await?;

    for bad in [
      "<foo@bar",
      "user@a$b.c",
      "user@bad_host.example",
      "user@example",
      "no-at-sign",
    ] {
      let sql = format!("SELECT anydb.mail_forward_dest_set('{bad}')");
      assert!(exec(&mut sess, &sql).await.is_err(), "must reject {bad}");
    }

    let out = exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set(' <User@Example.COM.> ')::text",
    )
    .await?;
    let txt = cell(&out, 0, 0);
    assert!(txt.starts_with('{'), "{txt}");
    assert!(txt.contains("\"dest\":\"user@example.com\""), "{txt}");
    assert!(txt.contains("\"pre_verified\":false"), "{txt}");
    assert!(txt.contains("\"verify_state\":0"), "{txt}");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn mail_quota_group_reply_escapes_json_string_fields() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut sess) = mail_session().await?;

    let out = exec(
      &mut sess,
      "SELECT anydb.mail_quota_group_set('quota\"x', 10, 2048, 5, 3, 60)::text",
    )
    .await?;
    let txt = cell(&out, 0, 0);
    assert!(txt.starts_with('{'), "{txt}");
    assert!(txt.contains("\"group_name\":\"quota\\\"x\""), "{txt}");
    assert!(txt.contains("\"daily_send_limit\":10"), "{txt}");
    assert!(txt.contains("\"daily_send_byte_limit\":2048"), "{txt}");
    assert!(txt.contains("\"reset_tz_offset_min\":60"), "{txt}");

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
