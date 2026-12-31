//! Shared runtime and storage verification helpers for `r7d11_add_constraint`.

use core::future::Future;
use std::error;

use anydb_base::{DatabaseId, OrgId};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_store::index_range;
use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  support::MockEngine,
};

pub(super) type TestResult = Result<(), Box<dyn error::Error>>;

pub(super) fn run_block(fut: impl Future<Output = TestResult>) -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(fut))
}

pub(super) async fn run_detached_fk_case()
-> Result<(String, String, String, String, String), Box<dyn error::Error>> {
  let (_, mut s, ..) = new_session().await?;
  run(
    &mut s,
    "
      CREATE TABLE p(id INT PRIMARY KEY);
      CREATE TABLE c(id INT, pid INT, CONSTRAINT ref_p FOREIGN KEY(pid) REFERENCES p ON DELETE CASCADE)
          PARTITION BY RANGE(id);
      CREATE TABLE leaf PARTITION OF c FOR VALUES FROM (0) TO (10);
      INSERT INTO p VALUES (1);
      INSERT INTO leaf VALUES (2,1);
      ALTER TABLE c DETACH PARTITION leaf;
      ALTER TABLE c DROP CONSTRAINT ref_p
    ",
  )
  .await?;
  let row = run(
    &mut s,
    "SELECT conparentid, conislocal, coninhcount FROM pg_constraint
      WHERE conname='ref_p' AND conrelid='leaf'::regclass",
  )
  .await?;
  let parent_id = cell(&row, 0, 0);
  let is_local = cell(&row, 0, 1);
  let inh_count = cell(&row, 0, 2);
  let insert_state = run_err(&mut s, "INSERT INTO leaf VALUES (3,9)")
    .await?
    .sqlstate
    .to_string();
  run(&mut s, "DELETE FROM p WHERE id=1").await?;
  let leaf_cnt = cell(&run(&mut s, "SELECT count(*) FROM leaf").await?, 0, 0);
  run(
    &mut s,
    "ALTER TABLE leaf DROP CONSTRAINT ref_p; INSERT INTO leaf VALUES (3,9)",
  )
  .await?;
  Ok((parent_id, is_local, inh_count, insert_state, leaf_cnt))
}

pub(super) async fn index_entry_counts(
  engine: &MockEngine,
  org_id: OrgId,
  db_id: DatabaseId,
  table_name: &str,
  index_names: &[&str],
) -> Result<Vec<(&'static str, usize)>, Box<dyn error::Error>> {
  let meta = engine
    .probe()
    .dir
    .borrow()
    .table(org_id, db_id, table_name)
    .ok_or("table missing")?
    .meta
    .clone();
  let mut out = Vec::with_capacity(index_names.len());
  for &index_name in index_names {
    let index = meta
      .index_li
      .iter()
      .find(|index| index.name.as_str() == index_name)
      .ok_or("index missing")?;
    let (begin, end) =
      index_range(meta.phys_table_id, i64::try_from(index.index_id.get())?).to_kv_bounds();
    let count = engine
      .kv_backend()
      .scan(&KeyRange::forward(begin, end, 100), None, None)
      .await?
      .len();
    let static_name = if index_name == "t_id_idx" {
      "t_id_idx"
    } else {
      "t_tag_idx"
    };
    out.push((static_name, count));
  }
  Ok(out)
}
