//! Foreign-key actions must survive a cold catalog reload without a second
//! action record in the PostgreSQL extension. Reject ambiguous legacy data.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_catalog::{FkAction, FkMatch, TableExt, TableExtList};
use anydb_pg_engine::{AnyDbConfig, auth::try_auth_lookup};
use anydb_plan::ForeignKey;
use hio::MockRuntime;
use statement::{cell_str as query_one, exec_all};
use support::{MockEngine, MockSession, SimEngine, mock_engine};

use crate::{statement, support};

type TestResult = Result<(), String>;

/// Resident plan-level foreign keys of one table.
fn resident_fk_li(
  engine: &MockEngine,
  org_id: OrgId,
  db_id: DatabaseId,
  table: &str,
) -> Result<Vec<ForeignKey>, String> {
  engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, table)
    .map(|entry| entry.fk_li.clone())
    .ok_or_else(|| format!("{table} is not resident"))
}

/// The previous icode layout duplicated both local column IDs and actions.
fn legacy_reloption(fk: &ForeignKey) -> Vec<u8> {
  #[derive(icode::Encode)]
  struct LegacyKey(
    String,
    Vec<u32>,
    String,
    Option<String>,
    Vec<String>,
    u8,
    u8,
    #[icode(default)] u8,
  );
  #[derive(icode::Encode)]
  struct LegacyExt(Option<u32>, Vec<LegacyKey>, #[icode(default)] Option<u32>);
  let key = LegacyKey(
    fk.name.to_string(),
    fk.col_li.iter().map(|id| id.get()).collect(),
    fk.ref_table.to_string(),
    fk.ref_schema.as_ref().map(ToString::to_string),
    fk.ref_col_name_li.iter().map(ToString::to_string).collect(),
    fk.on_update as u8,
    fk.on_delete as u8,
    fk.match_type as u8,
  );
  icode::encode(&LegacyExt(None, vec![key], None))
}

/// Mirror of the current extension record used to corrupt one field at a time.
#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct FkReferenceWire(String, Option<String>, Vec<String>);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct FkEntryWire(String, FkReferenceWire);

#[derive(Debug, Default, icode::Encode, icode::Decode)]
struct PgTableExtWire(
  Option<u32>,
  Vec<FkEntryWire>,
  #[icode(default)] Option<u32>,
  #[icode(default)] Vec<(u32, u32, bool)>,
);

/// Rewrites the child's own extension record without touching its descriptor.
fn mutated_ext(
  ext: &TableExtList,
  mutate: impl FnOnce(&mut PgTableExtWire) -> Result<(), String>,
) -> Result<TableExtList, String> {
  let mut out = ext.clone();
  let mut found = false;
  for item in &mut out.ext_li {
    if let TableExt::Pg(pg) = item {
      found = true;
      let mut wire: PgTableExtWire =
        icode::decode(&pg.reloption_raw).map_err(|err| format!("decode extension: {err}"))?;
      mutate(&mut wire)?;
      pg.reloption_raw = icode::encode(&wire);
      break;
    }
  }
  if !found {
    return Err("child table has no PostgreSQL extension".to_owned());
  }
  Ok(out)
}

#[test]
fn fk_actions_round_trip_and_legacy_payload_rejected() -> TestResult {
  let rt = MockRuntime::new().map_err(|err| err.to_string())?;
  rt.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let engine = Rc::new(mock_engine(&cfg).map_err(|err| err.to_string())?);
    let (org, db, role) = engine
      .seed(
        "fk_sync_t",
        "fk_sync_db",
        "admin",
        TimeoutCeiling::default(),
      )
      .await
      .map_err(|err| format!("seed: {err:?}"))?;
    let identity = try_auth_lookup(org.clone(), db.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity;
    let mut session = MockSession::new(Rc::clone(&engine), identity);

    exec_all(
      &mut session,
      "CREATE TABLE fk_parent (id int4 PRIMARY KEY); \
       CREATE TABLE fk_child ( \
         id int4 PRIMARY KEY, \
         pid int4, \
         CONSTRAINT fk_child_pid FOREIGN KEY (pid) REFERENCES fk_parent(id) \
           ON UPDATE CASCADE ON DELETE SET NULL MATCH FULL); \
       CREATE TABLE fk_other (pid int4 CONSTRAINT fk_other_pid REFERENCES fk_parent);",
    )
    .await?;

    let persisted = resident_fk_li(&engine, OrgId::new(org.tenant_id), db.db_id, "fk_child")?;
    let key = persisted.first().ok_or("child foreign key is missing")?;
    assert_eq!(key.on_update, FkAction::Cascade);
    assert_eq!(key.on_delete, FkAction::SetNull);
    assert_eq!(key.match_type, FkMatch::Full);

    let org_id = OrgId::new(org.tenant_id);
    let restarted = Rc::new(engine.clone_node(&cfg).map_err(|err| err.to_string())?);
    restarted
      .ensure_db_loaded(org_id, db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("reload: {err:?}"))?;
    assert_eq!(
      resident_fk_li(&restarted, org_id, db.db_id, "fk_child")?,
      persisted
    );
    let other = resident_fk_li(&restarted, org_id, db.db_id, "fk_other")?;
    assert!(
      other
        .first()
        .is_some_and(|fk| fk.ref_col_name_li.is_empty())
    );
    let mut restarted_session = MockSession::new(
      restarted,
      try_auth_lookup(org, db.clone(), role)
        .expect("auth lookup requires non-zero tenant and role ids")
        .identity,
    );
    let rendered = query_one(
      &mut restarted_session,
      "SELECT confupdtype::text || confdeltype::text || confmatchtype::text \
       FROM pg_catalog.pg_constraint WHERE conname = 'fk_child_pid'",
    )
    .await?;
    assert_eq!(rendered.as_deref(), Some("cnf"));

    let ts = engine
      .probe()
      .tso
      .tso()
      .await
      .map_err(|err| err.to_string())?;
    let table_li = engine
      .probe()
      .kv
      .list_table_with_ext_li_at(org_id, db.db_id, Tso::new(ts), TimeoutBudget::empty())
      .await
      .map_err(|err| format!("list: {err:?}"))?;
    let lookup = |name: &str| {
      table_li
        .iter()
        .find(|(meta, ..)| meta.name.as_str() == name)
        .ok_or_else(|| format!("persisted {name} descriptor is missing"))
    };
    let (meta, ext, epoch) = lookup("fk_child")?;
    let (parent, ..) = lookup("fk_parent")?;
    let canonical = meta
      .foreign_key_li
      .first()
      .ok_or("missing bound foreign key")?;
    assert_eq!(canonical.ref_table_id, parent.table_id);
    assert_eq!(canonical.name, key.name);
    assert_eq!(canonical.col_li, key.col_li);
    assert_eq!(canonical.on_update, key.on_update);
    assert_eq!(canonical.on_delete, key.on_delete);
    assert_eq!(canonical.match_type, key.match_type);
    assert_ne!(canonical.pg_oid, 0);

    // Only the extension changes. The committed FK descriptor stays intact.
    let mut legacy_ext = ext.clone();
    for item in &mut legacy_ext.ext_li {
      if let TableExt::Pg(pg) = item {
        pg.reloption_raw = legacy_reloption(key);
      }
    }
    let missing_binding_ext = mutated_ext(ext, |wire| {
      wire.3.clear();
      Ok(())
    })?;
    let renamed_ext = mutated_ext(ext, |wire| {
      let entry = wire.1.first_mut().ok_or("missing FK entry")?;
      entry.0 = format!("{}_renamed", entry.0);
      Ok(())
    })?;
    let count_mismatch_ext = mutated_ext(ext, |wire| {
      wire.1.clear();
      Ok(())
    })?;
    for (bad_ext, expected) in [
      (&legacy_ext, "corrupt table extension payload"),
      (
        &missing_binding_ext,
        "foreign key is missing its referenced index binding",
      ),
      (&renamed_ext, "foreign-key name mismatch in table extension"),
      (
        &count_mismatch_ext,
        "foreign-key count mismatch in table extension",
      ),
    ] {
      engine
        .probe()
        .kv
        .put_table_with_ext(meta, *epoch, bad_ext, TimeoutBudget::empty())
        .await
        .map_err(|err| format!("rewrite: {err:?}"))?;
      let cold = engine.clone_node(&cfg).map_err(|err| err.to_string())?;
      let err = cold
        .ensure_db_loaded(org_id, db.db_id, TimeoutBudget::empty())
        .await
        .expect_err("invalid foreign-key extension must fail reload");
      assert!(
        format!("{err:?}").contains(expected),
        "expected {expected}, got {err:?}"
      );
      engine
        .probe()
        .kv
        .put_table_with_ext(meta, *epoch, ext, TimeoutBudget::empty())
        .await
        .map_err(|err| format!("restore: {err:?}"))?;
    }
    let restored = engine.clone_node(&cfg).map_err(|err| err.to_string())?;
    restored
      .ensure_db_loaded(org_id, db.db_id, TimeoutBudget::empty())
      .await
      .map_err(|err| format!("restored reload: {err:?}"))?;
    assert_eq!(
      resident_fk_li(&restored, org_id, db.db_id, "fk_child")?,
      persisted
    );
    Ok::<(), String>(())
  }))?;
  Ok(())
}
