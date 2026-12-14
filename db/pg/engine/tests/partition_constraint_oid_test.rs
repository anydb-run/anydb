//! Partition children inherit parent constraints under fresh OIDs.

mod support;

use std::error;

use anydb_pg_proto::PgResult;
use anydb_runtime::AnyDbConfig;
use hio::MockRuntime;
use ihash::HashSet;

type TestResult = Result<(), Box<dyn error::Error>>;

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

#[test]
fn hash_partition_children_get_distinct_constraint_oid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let mut session = instance.session()?;
    sql(
      session
        .execute(
          "CREATE TABLE parts (id int PRIMARY KEY, name text) PARTITION BY HASH (id) PARTITIONS 4",
        )
        .await,
    )?;
    let dir = engine.probe().dir.borrow();
    let tenant = dir.tenant("anydb").expect("tenant");
    let db = dir.database(tenant, "anydb").expect("database");
    let mut oid_li = Vec::new();
    for name in ["parts", "parts_p0", "parts_p1", "parts_p2", "parts_p3"] {
      let entry = dir.table(tenant, db, name).expect("partition relation");
      assert!(
        !entry.meta.constraint_li.is_empty(),
        "{name} must inherit the parent constraints"
      );
      oid_li.extend(
        entry
          .meta
          .constraint_li
          .iter()
          .map(|constraint| constraint.pg_oid.get()),
      );
    }
    let unique: HashSet<u32> = oid_li.iter().copied().collect();
    assert_eq!(
      unique.len(),
      oid_li.len(),
      "pg_constraint.oid must stay unique across the parent and its children"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn attach_partition_gives_the_child_a_fresh_constraint_oid() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let instance = support::new_instance(AnyDbConfig::default()).await?;
    let engine = instance.engine_handle();
    let mut session = instance.session()?;
    sql(
      session
        .execute("CREATE TABLE parent (id int PRIMARY KEY) PARTITION BY RANGE (id)")
        .await,
    )?;
    sql(
      session
        .execute("CREATE TABLE child (id int PRIMARY KEY)")
        .await,
    )?;
    let child_before = {
      let dir = engine.probe().dir.borrow();
      let tenant = dir.tenant("anydb").expect("tenant");
      let db = dir.database(tenant, "anydb").expect("database");
      dir
        .table(tenant, db, "child")
        .map(|entry| entry.meta.constraint_li.clone())
        .expect("child")
    };
    sql(
      session
        .execute("ALTER TABLE parent ATTACH PARTITION child FOR VALUES FROM (0) TO (100)")
        .await,
    )?;
    let dir = engine.probe().dir.borrow();
    let tenant = dir.tenant("anydb").expect("tenant");
    let db = dir.database(tenant, "anydb").expect("database");
    let parent_oid_li: HashSet<u32> = dir
      .table(tenant, db, "parent")
      .expect("parent")
      .meta
      .constraint_li
      .iter()
      .map(|constraint| constraint.pg_oid.get())
      .collect();
    let child_oid_li: HashSet<u32> = dir
      .table(tenant, db, "child")
      .expect("child")
      .meta
      .constraint_li
      .iter()
      .map(|constraint| constraint.pg_oid.get())
      .collect();
    assert!(!child_before.is_empty());
    assert!(
      parent_oid_li.is_disjoint(&child_oid_li),
      "ATTACH PARTITION must not reuse the parent constraint OIDs"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
