//! Administrative and billing command round trips.

use std::io;

use anydb_pg_proto::SqlState;

use super::mock::{Auth, accept_one, base_arg_li, listener, parse, to_io};

#[hio::test]
async fn billing_current_round_trip_over_scram() -> io::Result<()> {
  let (listener, port) = listener()?;
  let expected = "SELECT * FROM pg_billing_current ORDER BY tenant_id, db_id LIMIT 100";
  let server = accept_one(listener, Auth::Scram, Some(expected), None, None);
  let client = async move {
    let arg_li = base_arg_li(port, &["--format", "json", "billing", "current"]);
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  let (_, out) = hio::try_join(server, client).await?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(
    text.contains("\"tenant_id\":1"),
    "unexpected output: {text}"
  );
  assert!(
    text.contains("\"storage_gb_month\":0.5"),
    "unexpected output: {text}"
  );
  Ok(())
}

#[hio::test]
async fn tenant_create_generates_expected_ddl() -> io::Result<()> {
  let (listener, port) = listener()?;
  let expected = "CREATE TENANT \"acme\" WITH (statement_timeout = 5000)";
  let server = accept_one(listener, Auth::Cleartext, Some(expected), None, None);
  let client = async move {
    let arg_li = base_arg_li(
      port,
      &[
        "--format",
        "table",
        "tenant",
        "create",
        "acme",
        "--statement-timeout",
        "5s",
      ],
    );
    let matches = parse(arg_li);
    let mut out = Vec::new();
    anydb_cli::run(&matches, &mut out).await.map_err(to_io)?;
    Ok::<_, io::Error>(out)
  };
  let (_, out) = hio::try_join(server, client).await?;
  let text =
    String::from_utf8(out).map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
  assert!(text.contains("CREATE TENANT"), "unexpected output: {text}");
  Ok(())
}

#[hio::test]
async fn privilege_denied_is_surfaced() -> io::Result<()> {
  let (listener, port) = listener()?;
  let server = accept_one(
    listener,
    Auth::Cleartext,
    None,
    Some(SqlState::INSUFFICIENT_PRIVILEGE),
    None,
  );
  let client = async move {
    let arg_li = base_arg_li(
      port,
      &["database", "alter", "app", "--statement-timeout", "10m"],
    );
    let matches = parse(arg_li);
    let mut out = Vec::new();
    let result = anydb_cli::run(&matches, &mut out).await;
    let error = result.expect_err("statement must fail");
    assert!(error.is_privilege_denied(), "unexpected error: {error}");
    Ok::<_, io::Error>(())
  };
  hio::try_join(server, client).await?;
  Ok(())
}
