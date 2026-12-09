//! `ON CONFLICT` arbiter selection: only the named unique index may absorb a
//! conflict, and a collision on any other index stays a unique violation.

use anydb_pg_engine::AnyDbInstance;
use anydb_pg_proto::PgResult;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;

type TestResult = Result<(), String>;

fn sql<T>(out: PgResult<T>) -> Result<T, String> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate))
}

#[test]
fn on_conflict_only_absorbs_the_named_arbiter() -> TestResult {
  let rt = MockRuntime::new().map_err(|error| error.to_string())?;
  rt.block_on(async {
    let instance = AnyDbInstance::new(AnyDbConfig::default())
      .await
      .map_err(|error| error.to_string())?;
    let mut session = instance.session().map_err(|error| error.to_string())?;
    sql(
      session
        .execute("CREATE TABLE arbiter_t (k int PRIMARY KEY, fruit text)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX arbiter_fruit_u ON arbiter_t (fruit)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO arbiter_t VALUES (1, 'a'), (2, 'b')")
        .await,
    )?;

    // Row 2 satisfies the primary key of the proposed row, but `(fruit)` is the
    // arbiter: the conflict on row 1's fruit is the one that must be absorbed,
    // leaving row 2 untouched.
    sql(
      session
        .execute(
          "INSERT INTO arbiter_t VALUES (2, 'a') \
           ON CONFLICT (fruit) DO UPDATE SET fruit = excluded.fruit",
        )
        .await,
    )?;

    // A collision on an index that is not the arbiter must stay a duplicate
    // key violation instead of being absorbed by the primary-key arbiter.
    let err = session
      .execute(
        "INSERT INTO arbiter_t VALUES (2, 'a') \
         ON CONFLICT (k) DO UPDATE SET fruit = excluded.fruit",
      )
      .await
      .expect_err("a non-arbiter unique collision must be rejected");
    assert_eq!(err.sqlstate, "23505");
    Ok::<(), String>(())
  })?;
  Ok(())
}
