//! UNIQUE enforcement across numeric, inet, jsonb and range key columns.

use anydb_pg_engine::AnyDbInstance;
use anydb_pg_proto::PgResult;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;

type TestResult = Result<(), String>;

fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

#[test]
fn unique_index_backfill_rejects_duplicates_for_each_key_type() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    let case_li = [
      ("u_num", "numeric", "1.5", "1.50"),
      ("u_inet", "inet", "'10.0.0.1/24'", "'10.0.0.1/24'"),
      ("u_jsonb", "jsonb", "'{\"a\": 1}'", "'{\"a\": 1}'"),
      ("u_range", "int4range", "'[1,2]'", "'[1,2]'"),
    ];
    for (table, ty, left, right) in case_li {
      let create = format!("CREATE TABLE {table} (v {ty})");
      sql(session.execute(&create).await)?;
      let insert = format!("INSERT INTO {table} VALUES ({left}), ({right})");
      sql(session.execute(&insert).await)?;
      let index = format!("CREATE UNIQUE INDEX {table}_u ON {table} (v)");
      let error = session
        .execute(&index)
        .await
        .expect_err("duplicate keys must reject CREATE UNIQUE INDEX");
      assert_eq!(error.sqlstate, "23505", "{}: {}", ty, error.message);
      let drop = format!("DROP TABLE {table}");
      sql(session.execute(&drop).await)?;
    }
    Ok::<(), String>(())
  })?;
  Ok(())
}

#[test]
fn unique_constraints_reject_equivalent_values_on_insert() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE u_scale (v numeric UNIQUE)")
        .await,
    )?;
    sql(session.execute("INSERT INTO u_scale VALUES (2.5)").await)?;
    let numeric_error = session
      .execute("INSERT INTO u_scale VALUES (2.50)")
      .await
      .expect_err("numeric values with equal magnitude must collide");
    assert_eq!(numeric_error.sqlstate, "23505", "{}", numeric_error.message);

    sql(
      session
        .execute("CREATE TABLE u_inet_t (v inet UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO u_inet_t VALUES ('10.0.0.1/24')")
        .await,
    )?;
    let inet_error = session
      .execute("INSERT INTO u_inet_t VALUES ('10.0.0.1/24')")
      .await
      .expect_err("equal inet values must collide");
    assert_eq!(inet_error.sqlstate, "23505", "{}", inet_error.message);

    sql(
      session
        .execute("CREATE TABLE u_jsonb_t (v jsonb UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO u_jsonb_t VALUES ('{\"a\": 1}')")
        .await,
    )?;
    let jsonb_error = session
      .execute("INSERT INTO u_jsonb_t VALUES ('{\"a\": 1}')")
      .await
      .expect_err("equal jsonb values must collide");
    assert_eq!(jsonb_error.sqlstate, "23505", "{}", jsonb_error.message);

    sql(
      session
        .execute("CREATE TABLE u_range_t (v int4range UNIQUE)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO u_range_t VALUES ('[1,2]')")
        .await,
    )?;
    let range_error = session
      .execute("INSERT INTO u_range_t VALUES ('[1,2]')")
      .await
      .expect_err("equal range values must collide");
    assert_eq!(range_error.sqlstate, "23505", "{}", range_error.message);

    sql(
      session
        .execute("CREATE TABLE u_money (v money UNIQUE)")
        .await,
    )?;
    sql(session.execute("INSERT INTO u_money VALUES ('1.5')").await)?;
    let money_error = session
      .execute("INSERT INTO u_money VALUES ('1.50')")
      .await
      .expect_err("equal money values must collide");
    assert_eq!(money_error.sqlstate, "23505", "{}", money_error.message);
    Ok::<(), String>(())
  })?;
  Ok(())
}
