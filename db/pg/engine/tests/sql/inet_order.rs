//! `inet` range and sort results must match PostgreSQL ordering before and
//! after a secondary index is built.

use anydb_pg_engine::QueryOutcome;
use anydb_spi_tenant::TenantPlaneSpi;
use hio::MockRuntime;
use session::{new_session, sql};

use crate::session;

type TestResult = Result<(), String>;

fn text_li(out: &QueryOutcome) -> Vec<String> {
  out
    .row_li
    .iter()
    .map(|row| {
      row.first().and_then(|cell| cell.as_ref()).map_or_else(
        || String::from("NULL"),
        |raw| String::from_utf8_lossy(raw).into_owned(),
      )
    })
    .collect()
}

async fn check_queries<B: anydb_spi_kv::KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  session: &mut anydb_pg_engine::SessionHandle<B, P>,
  stage: &str,
) -> Result<Vec<String>, String> {
  let lower = sql(
    session
      .execute("SELECT v::text FROM inet_order WHERE v < '10.0.0.0/32'::inet ORDER BY v::text")
      .await,
  )?;
  assert_eq!(
    text_li(&lower),
    vec![String::from("10.0.0.1/8")],
    "{stage}: v < B"
  );

  let upper = sql(
    session
      .execute("SELECT v::text FROM inet_order WHERE v > '10.0.0.0/32'::inet ORDER BY v::text")
      .await,
  )?;
  assert!(text_li(&upper).is_empty(), "{stage}: v > B");

  let ordered = sql(
    session
      .execute("SELECT v::text FROM inet_order ORDER BY v")
      .await,
  )?;
  let asc = text_li(&ordered);
  assert_eq!(
    asc,
    vec![String::from("10.0.0.1/8"), String::from("10.0.0.0/32")],
    "{stage}: ascending"
  );

  let reversed = sql(
    session
      .execute("SELECT v::text FROM inet_order ORDER BY v DESC")
      .await,
  )?;
  assert_eq!(
    text_li(&reversed),
    vec![String::from("10.0.0.0/32"), String::from("10.0.0.1/8")],
    "{stage}: descending"
  );
  Ok(asc)
}

#[test]
fn inet_range_and_sort_match_postgres_order() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session) = new_session().await?;
    sql(session.execute("CREATE TABLE inet_order (v inet)").await)?;
    sql(
      session
        .execute("INSERT INTO inet_order VALUES ('10.0.0.1/8'), ('10.0.0.0/32')")
        .await,
    )?;
    let no_index = check_queries(&mut session, "no index").await?;
    sql(
      session
        .execute("CREATE INDEX inet_order_v ON inet_order (v)")
        .await,
    )?;
    let indexed = check_queries(&mut session, "indexed").await?;
    sql(session.execute("DROP INDEX inet_order_v").await)?;
    let dropped = check_queries(&mut session, "dropped index").await?;
    assert_eq!(
      no_index,
      vec![String::from("10.0.0.1/8"), String::from("10.0.0.0/32")]
    );
    assert_eq!(indexed, no_index);
    assert_eq!(dropped, no_index);
    Ok::<(), String>(())
  }))?;
  Ok(())
}
