//! Control-plane-only static table guard tests: direct SQL DML is rejected with
//! SQLSTATE 42501 while internal `RelCatalog` writes and SQL reads still work.

use std::{error, rc::Rc};

use anydb_base::{DatabaseId, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, PgModule, QueryOutcome, auth::try_auth_lookup};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, StaticTable, TableSchema};
use anydb_spi_type::{SchemaId, TenantId};
use hio::MockRuntime;
use rel_derive::RelTable;

#[path = "support/simple.rs"]
mod simple;
#[path = "support/mod.rs"]
mod support;

use simple::{exec, try_exec};
use support::{MockEngine, MockSession};

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 4010,
  name = "cp1_validated_row",
  shard_by = "tenant_id",
  pk = "item_id",
  cdc = "row",
  write_policy = "control_plane_only"
)]
struct ValidatedRow {
  pub item_id: u64,
  pub tenant_id: u64,
  pub parent_id: u64,
  pub name: String,
}

static VALIDATED_ROW_SCHEMAS: &[&TableSchema] = &[&ValidatedRow::SCHEMA];

fn cell(out: &QueryOutcome, row: usize, col: usize) -> String {
  out
    .row_li
    .get(row)
    .and_then(|r| r.get(col))
    .and_then(|c| c.as_deref())
    .map_or_else(String::new, |raw| String::from_utf8_lossy(raw).into_owned())
}

async fn open_session(
  engine: &Rc<MockEngine>,
  org: &str,
  db: &str,
  role: &str,
) -> Result<(MockSession, u64), Box<dyn error::Error>> {
  let (org, db, role) = engine
    .seed(org, db, role, TimeoutCeiling::default())
    .await?;
  let auth = try_auth_lookup(org, db, role)?.identity;
  let tid = auth.tenant_id.get();
  Ok((MockSession::new(Rc::clone(engine), auth), tid))
}

async fn reject_sqlstate(
  session: &mut MockSession,
  sql: &str,
  expected: &str,
) -> Result<(), Box<dyn error::Error>> {
  match try_exec(session, sql).await {
    Ok(_) => Err(format!("statement must be rejected: {sql}").into()),
    Err(diag) => {
      if diag.sqlstate != expected {
        return Err(
          format!(
            "expected SQLSTATE {expected}, got {}: {}",
            diag.sqlstate, diag.message
          )
          .into(),
        );
      }
      Ok(())
    }
  }
}

#[test]
fn control_plane_only_row_rejects_direct_dml_and_keeps_internal_reads() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);
    engine.register_static_schemas(VALIDATED_ROW_SCHEMAS);
    let (mut sess, tid) = open_session(&engine, "cp103_org", "cp103_db", "cp103_role").await?;
    let (mut other_sess, _other_tid) =
      open_session(&engine, "cp103_org_b", "cp103_db_b", "cp103_role_b").await?;

    let tid_u = TenantId::new(tid).ok_or("zero tenant")?;
    let mut txn = engine
      .rel_catalog()
      .begin(
        tid_u,
        DatabaseId::new(0),
        SchemaId::new(0),
        ValidatedRow::TABLE,
      )
      .await?;
    ValidatedRow::put(
      &mut txn,
      &ValidatedRow {
        item_id: 1,
        tenant_id: tid,
        parent_id: 0,
        name: String::from("root"),
      },
    )
    .await?;
    txn.commit().await?;

    let rows = exec(
      &mut sess,
      "SELECT item_id, parent_id, name FROM anydb.cp1_validated_row ORDER BY item_id",
    )
    .await?;
    assert_eq!(rows.row_li.len(), 1);
    assert_eq!(cell(&rows, 0, 0), "1");
    assert_eq!(cell(&rows, 0, 2), "root");

    reject_sqlstate(
      &mut sess,
      &format!(
        "INSERT INTO anydb.cp1_validated_row (item_id, tenant_id, parent_id, name) \
         VALUES (2, {tid}, 0, 'direct')"
      ),
      "42501",
    )
    .await?;
    reject_sqlstate(
      &mut sess,
      "UPDATE anydb.cp1_validated_row SET name = 'changed' WHERE item_id = 1",
      "42501",
    )
    .await?;
    reject_sqlstate(
      &mut sess,
      "DELETE FROM anydb.cp1_validated_row WHERE item_id = 1",
      "42501",
    )
    .await?;
    reject_sqlstate(
      &mut other_sess,
      &format!(
        "INSERT INTO anydb.cp1_validated_row (item_id, tenant_id, parent_id, name) \
         VALUES (3, {tid}, 0, 'foreign')"
      ),
      "42501",
    )
    .await?;

    let rows = exec(
      &mut sess,
      "SELECT item_id, parent_id, name FROM anydb.cp1_validated_row ORDER BY item_id",
    )
    .await?;
    assert_eq!(rows.row_li.len(), 1);
    assert_eq!(cell(&rows, 0, 0), "1");
    assert_eq!(cell(&rows, 0, 2), "root");
    Ok(())
  }))
}
