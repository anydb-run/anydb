//! Trigger privileges are checked at installation, not at row mutation.

use hio::MockRuntime;

use crate::{
  identity::{fixture, make_role, session},
  pl_sql::{cell_str, exec_all, exec_err},
  support::MockSession as Session,
};

type TestResult = Result<(), String>;

async fn setup() -> Result<(Session, Session), String> {
  let (f, mut admin) = fixture("trigger_acl").await?;
  let user = make_role(&f, "alice").await?;
  exec_all(
    &mut admin,
    "
    CREATE ROLE writers NOLOGIN;
    GRANT writers TO alice;
    CREATE SCHEMA app;
    CREATE SCHEMA hooks;
    CREATE TABLE app.item (id int8 PRIMARY KEY, v int);
    CREATE TABLE app.parent (id int8 PRIMARY KEY);
    CREATE FUNCTION hooks.bump() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN NEW.v := NEW.v + 1; RETURN NEW; END $$;
    GRANT USAGE ON SCHEMA app, hooks TO writers;
    GRANT SELECT, INSERT, UPDATE, DELETE ON app.item TO writers;
  ",
  )
  .await?;
  Ok((admin, session(&f, &user)))
}

const CREATE: &str =
  "CREATE TRIGGER bump BEFORE INSERT ON app.item FOR EACH ROW EXECUTE FUNCTION hooks.bump()";

#[test]
fn trigger_requires_table_schema_and_function_privileges() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (mut admin, mut alice) = setup().await?;
    assert_eq!(exec_err(&mut alice, CREATE).await?, "42501");
    exec_all(&mut admin, "
      GRANT TRIGGER ON app.item TO writers;
      REVOKE EXECUTE ON FUNCTION hooks.bump() FROM PUBLIC;
    ").await?;
    assert_eq!(exec_err(&mut alice, CREATE).await?, "42501");
    exec_all(&mut admin, "
      GRANT EXECUTE ON FUNCTION hooks.bump() TO writers;
      REVOKE USAGE ON SCHEMA hooks FROM writers;
    ").await?;
    assert_eq!(exec_err(&mut alice, CREATE).await?, "42501");
    exec_all(&mut admin, "
      GRANT USAGE ON SCHEMA hooks TO writers;
      REVOKE USAGE ON SCHEMA app FROM writers;
    ").await?;
    assert_eq!(exec_err(&mut alice, CREATE).await?, "42501");
    exec_all(&mut admin, "GRANT USAGE ON SCHEMA app TO writers").await?;
    exec_all(&mut alice, CREATE).await?;
    assert_eq!(cell_str(&mut alice, "SELECT tgname FROM pg_catalog.pg_trigger WHERE tgname = 'bump'").await?.as_deref(), Some("bump"));
    for sql in [
      "ALTER TRIGGER bump ON app.item RENAME TO bumped",
      "ALTER TABLE app.item DISABLE TRIGGER bump",
      "DROP TRIGGER bump ON app.item",
      "CREATE TRIGGER dispatch AFTER INSERT ON app.item FOR EACH ROW EXECUTE FUNCTION anydb.invoke('/event')",
    ] {
      assert_eq!(exec_err(&mut alice, sql).await?, "42501", "{sql}");
    }
    let another = CREATE.replace("TRIGGER bump", "TRIGGER other");
    exec_all(&mut admin, "REVOKE EXECUTE ON FUNCTION hooks.bump() FROM writers").await?;
    assert_eq!(exec_err(&mut alice, &another).await?, "42501");
    exec_all(&mut admin, "
      GRANT EXECUTE ON FUNCTION hooks.bump() TO writers;
      REVOKE TRIGGER ON app.item FROM writers;
    ").await?;
    assert_eq!(exec_err(&mut alice, &another).await?, "42501");
    exec_all(&mut admin, "REVOKE EXECUTE ON FUNCTION hooks.bump() FROM writers").await?;
    exec_all(&mut alice, "INSERT INTO app.item VALUES (1, 41)").await?;
    assert_eq!(cell_str(&mut alice, "SELECT v FROM app.item WHERE id = 1").await?.as_deref(), Some("42"));
    Ok(())
  }))
}

#[test]
fn constraint_trigger_checks_from_table_and_view_uses_own_acl() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (mut admin, mut alice) = setup().await?;
    exec_all(&mut admin, "
      GRANT TRIGGER ON app.item TO writers;
      CREATE VIEW app.items AS SELECT id, v FROM app.item;
    ").await?;
    for (sql, relation) in [
      ("CREATE CONSTRAINT TRIGGER chk AFTER INSERT ON app.item FROM app.parent FOR EACH ROW EXECUTE FUNCTION hooks.bump()", "app.parent"),
      ("CREATE TRIGGER view_bump INSTEAD OF INSERT ON app.items FOR EACH ROW EXECUTE FUNCTION hooks.bump()", "app.items"),
    ] {
      assert_eq!(exec_err(&mut alice, sql).await?, "42501", "{sql}");
      exec_all(&mut admin, &format!("GRANT TRIGGER ON {relation} TO writers")).await?;
      exec_all(&mut alice, sql).await?;
    }
    Ok(())
  }))
}

#[test]
fn unqualified_trigger_names_skip_inaccessible_schemas() -> TestResult {
  let rt = MockRuntime::new().map_err(|e| e.to_string())?;
  rt.block_on(Box::pin(async {
    let (mut admin, mut alice) = setup().await?;
    exec_all(
      &mut admin,
      "
      GRANT TRIGGER ON app.item TO writers;
      CREATE SCHEMA hidden;
      CREATE TABLE hidden.item (id int8 PRIMARY KEY, v int);
      CREATE FUNCTION hidden.bump() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN NEW.v := NEW.v + 100; RETURN NEW; END $$;
    ",
    )
    .await?;
    exec_all(
      &mut alice,
      "
      SET search_path TO hidden, app, hooks;
      CREATE TRIGGER bump BEFORE INSERT ON item FOR EACH ROW EXECUTE FUNCTION bump();
      INSERT INTO app.item VALUES (1, 41);
    ",
    )
    .await?;
    assert_eq!(
      cell_str(&mut alice, "SELECT v FROM app.item WHERE id = 1")
        .await?
        .as_deref(),
      Some("42")
    );
    Ok(())
  }))
}
