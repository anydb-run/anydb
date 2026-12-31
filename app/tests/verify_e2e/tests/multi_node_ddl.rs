//! Three-node F1 online DDL convergence and transactional rollback.

mod support;

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::SchemaState;
use anydb_verify_e2e::{TestResult, message, mock_runtime};
use support::{NodeSet, exec, on_test_stack, scalar};

fn column_state(set: &NodeSet, index: usize, name: &str) -> Option<SchemaState> {
  let node = set.node(index);
  let dir = node.probe().dir.borrow();
  let table = dir.table(
    OrgId::new(set.auth.tenant_id.get()),
    DatabaseId::new(set.auth.db_id.get()),
    "ddl_rows",
  )?;
  table
    .meta
    .column_li
    .iter()
    .find(|column| column.name.as_str() == name)
    .map(|column| column.state)
}

fn table_version(set: &NodeSet, index: usize) -> Option<u64> {
  let node = set.node(index);
  let dir = node.probe().dir.borrow();
  dir
    .table(
      OrgId::new(set.auth.tenant_id.get()),
      DatabaseId::new(set.auth.db_id.get()),
      "ddl_rows",
    )
    .map(|table| table.meta.table_version)
}

#[test]
fn three_nodes_converge_on_the_five_state_add_column() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(3).await?;
      let mut writer = set.session(0);
      exec(&mut writer, "CREATE TABLE ddl_rows (id int8 PRIMARY KEY)").await?;
      set.reload_all().await?;
      let before = table_version(&set, 1)
        .ok_or_else(|| message("the peer did not converge on the new table"))?;

      // `Absent -> DeleteOnly -> WriteOnly -> WriteReorg -> Public`: the
      // statement returns only after the descriptor reached `Public`.
      exec(
        &mut writer,
        "ALTER TABLE ddl_rows ADD COLUMN val int8 DEFAULT 7",
      )
      .await?;
      set.reload_all().await?;

      let mut version = None;
      for index in 0..set.node_li.len() {
        assert_eq!(
          column_state(&set, index, "val"),
          Some(SchemaState::Public),
          "node {index} did not publish the new column"
        );
        let seen =
          table_version(&set, index).ok_or_else(|| message("a node lost the table descriptor"))?;
        assert!(seen > before, "node {index} did not advance the version");
        match version {
          Some(expected) => assert_eq!(seen, expected, "node {index} diverged"),
          None => version = Some(seen),
        }
      }

      let mut peer = set.session(1);
      exec(&mut peer, "INSERT INTO ddl_rows (id) VALUES (1)").await?;
      assert_eq!(
        scalar(&exec(&mut writer, "SELECT val FROM ddl_rows WHERE id = 1").await?),
        "7"
      );
      Ok(())
    }))
  })
}

#[test]
fn failed_online_ddl_leaves_every_node_unchanged() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(3).await?;
      let mut writer = set.session(0);
      let mut peer = set.session(1);
      exec(
        &mut writer,
        "CREATE TABLE ddl_rows (id int8 PRIMARY KEY, val int8)",
      )
      .await?;
      exec(&mut writer, "INSERT INTO ddl_rows VALUES (1, 5), (2, 5)").await?;
      set.reload_all().await?;
      let before =
        table_version(&set, 0).ok_or_else(|| message("the table descriptor is missing"))?;

      // The unique build fails half-way through the scan and rolls back
      // monotonically through F1 intermediate states (`WriteReorg -> WriteOnly
      // -> DeleteOnly -> Absent`), so every node converges on the same
      // post-rollback table version without keeping any partial index descriptor.
      let failed = exec(
        &mut peer,
        "CREATE UNIQUE INDEX ddl_rows_val_uidx ON ddl_rows (val)",
      )
      .await
      .expect_err("duplicate values must abort the unique index build");
      assert!(
        failed.to_string().contains("23505"),
        "unexpected diagnostic: {failed}"
      );
      set.reload_all().await?;

      let mut converged = None;
      for index in 0..set.node_li.len() {
        let node = set.node(index);
        let dir = node.probe().dir.borrow();
        let table = dir
          .table(
            OrgId::new(set.auth.tenant_id.get()),
            DatabaseId::new(set.auth.db_id.get()),
            "ddl_rows",
          )
          .ok_or_else(|| message("table descriptor missing"))?;
        assert!(
          table
            .meta
            .index_li
            .iter()
            .all(|item| item.name.as_str() != "ddl_rows_val_uidx"),
          "node {index} kept a rolled-back index descriptor"
        );
        assert!(
          table.meta.table_version > before,
          "node {index} did not advance monotonically through F1 rollback"
        );
        match converged {
          Some(expected) => {
            assert_eq!(table.meta.table_version, expected, "node {index} diverged")
          }
          None => converged = Some(table.meta.table_version),
        }
      }
      exec(&mut writer, "INSERT INTO ddl_rows VALUES (3, 7)").await?;
      assert_eq!(
        scalar(&exec(&mut writer, "SELECT count(*) FROM ddl_rows").await?),
        "3"
      );
      Ok(())
    }))
  })
}

#[test]
fn index_ddl_converges_and_is_used_by_a_peer_node() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(3).await?;
      let mut writer = set.session(0);
      exec(
        &mut writer,
        "CREATE TABLE ddl_rows (id int8 PRIMARY KEY, val int8)",
      )
      .await?;
      set.reload_all().await?;
      exec(&mut writer, "INSERT INTO ddl_rows VALUES (1, 10), (2, 20)").await?;
      exec(
        &mut writer,
        "CREATE INDEX ddl_rows_val_idx ON ddl_rows (val)",
      )
      .await?;
      set.reload_all().await?;

      for index in 0..set.node_li.len() {
        let node = set.node(index);
        let dir = node.probe().dir.borrow();
        let table = dir
          .table(
            OrgId::new(set.auth.tenant_id.get()),
            DatabaseId::new(set.auth.db_id.get()),
            "ddl_rows",
          )
          .ok_or_else(|| message("table descriptor missing"))?;
        let built = table
          .meta
          .index_li
          .iter()
          .find(|item| item.name.as_str() == "ddl_rows_val_idx")
          .ok_or_else(|| message("index descriptor missing"))?;
        assert!(
          built.state.is_public(),
          "node {index} did not publish the index"
        );
      }

      let mut peer = set.session(2);
      exec(&mut peer, "INSERT INTO ddl_rows VALUES (3, 30)").await?;
      assert_eq!(
        scalar(&exec(&mut writer, "SELECT count(*) FROM ddl_rows WHERE val >= 20").await?),
        "2"
      );
      Ok(())
    }))
  })
}
