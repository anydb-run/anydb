//! End-to-end HNSW ANN execution plan and GUC integration regression test.

use std::{error::Error, rc::Rc};

use anydb_base::TimeoutCeiling;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::{AnyDbConfig, EmbedSqlSession, EngineCtx, auth::try_auth_lookup};
use hio::MockRuntime;
use probe_store::ProbeStore;
use support::TestPlane;

#[path = "support/statement.rs"]
mod pl_sql;
#[path = "support/probe_store.rs"]
mod probe_store;
#[path = "support/row.rs"]
mod row;
#[path = "support/mod.rs"]
mod support;

type ProbeEngine = EngineCtx<ProbeStore, TestPlane>;
type ProbeSession = EmbedSqlSession<ProbeStore, TestPlane>;

/// Reads every row of `query` as strings.
async fn rows(session: &mut ProbeSession, query: &str) -> Result<Vec<Vec<String>>, Box<dyn Error>> {
  let row_li = row::row_li(session, query).await?;
  Ok(
    row_li
      .into_iter()
      .map(|row| {
        row
          .into_iter()
          .map(|cell| cell.unwrap_or_else(|| "NULL".to_owned()))
          .collect()
      })
      .collect(),
  )
}

/// Reads the first column of `query` as strings.
async fn ids(session: &mut ProbeSession, query: &str) -> Result<Vec<String>, Box<dyn Error>> {
  let rows = rows(session, query).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|row| row.into_iter().next())
      .collect(),
  )
}

/// Renders the full plain-text `EXPLAIN` output of `query`.
async fn explain(session: &mut ProbeSession, query: &str) -> Result<String, Box<dyn Error>> {
  let rows = row::row_li(session, query).await?;
  Ok(
    rows
      .into_iter()
      .filter_map(|row| row.into_iter().next().flatten())
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

#[cfg(feature = "pgvector")]
#[test]
fn hnsw_ann_plan_covers_metrics_filters_offsets_and_gucs() -> Result<(), Box<dyn Error>> {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cfg = AnyDbConfig::default();
    let cluster = MockKvCluster::new();
    let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
    let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
    let plane = Rc::new(TestPlane::new());
    let engine: Rc<ProbeEngine> = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
      store, keyspace, plane, &cfg,
    )?);
    let (org, db, role) = engine
      .seed("pgx108", "pgx108_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org, db, role)?.identity;
    let mut sess = ProbeSession::new(Rc::clone(&engine), auth);

    pl_sql::exec_all(
      &mut sess,
      "CREATE EXTENSION IF NOT EXISTS vector;
       CREATE TABLE pgx108_l2 (id int PRIMARY KEY, grp text, emb vector(3));
       CREATE INDEX pgx108_l2_hnsw ON pgx108_l2 USING hnsw (emb vector_l2_ops);
       INSERT INTO pgx108_l2 VALUES
         (1, 'a', '[1,0,0]'),
         (2, 'a', '[0,1,0]'),
         (3, 'b', '[0,0,1]'),
         (4, 'b', '[0.9,0.1,0]'),
         (5, 'a', '[0.5,0.5,0]');
       CREATE TABLE pgx108_l2_plain (id int PRIMARY KEY, grp text, emb vector(3));
       INSERT INTO pgx108_l2_plain VALUES
         (1, 'a', '[1,0,0]'),
         (2, 'a', '[0,1,0]'),
         (3, 'b', '[0,0,1]'),
         (4, 'b', '[0.9,0.1,0]'),
         (5, 'a', '[0.5,0.5,0]');",
    )
    .await?;

    let l2_plan = explain(
      &mut sess,
      "EXPLAIN SELECT id FROM pgx108_l2 ORDER BY emb <-> '[0,1,0]' LIMIT 5",
    )
    .await?;
    assert!(
      l2_plan.contains("Index Scan") && l2_plan.contains("pgx108_l2_hnsw"),
      "L2 ANN query must use the HNSW index: {l2_plan}"
    );

    let no_limit_plan = explain(
      &mut sess,
      "EXPLAIN SELECT id FROM pgx108_l2 ORDER BY emb <-> '[0,1,0]'",
    )
    .await?;
    assert!(
      no_limit_plan.contains("Seq Scan") && !no_limit_plan.contains("pgx108_l2_hnsw"),
      "ANN query without LIMIT must stay a sequential scan: {no_limit_plan}"
    );

    let desc_plan = explain(
      &mut sess,
      "EXPLAIN SELECT id FROM pgx108_l2 ORDER BY emb <-> '[0,1,0]' DESC LIMIT 2",
    )
    .await?;
    assert!(
      desc_plan.contains("Seq Scan") && !desc_plan.contains("pgx108_l2_hnsw"),
      "ANN query ordered DESC must stay a sequential scan: {desc_plan}"
    );

    let top = pl_sql::cell_str(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 ORDER BY emb <-> '[0,1,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(top.as_deref(), Some("2"));

    let second = pl_sql::cell_str(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 ORDER BY emb <-> '[0,1,0]' LIMIT 1 OFFSET 1",
    )
    .await?;
    assert_eq!(second.as_deref(), Some("5"));

    let filtered = pl_sql::cell_str(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 WHERE id > 2 \
       ORDER BY emb <-> '[0,1,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(filtered.as_deref(), Some("5"));

    let group_matched = pl_sql::cell_str(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 WHERE grp = 'b' \
       ORDER BY emb <-> '[0,1,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(group_matched.as_deref(), Some("4"));

    let indexed_top3 = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 ORDER BY emb <-> '[0.9,0.1,0]' LIMIT 3",
    )
    .await?;
    let plain_top3 = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_l2_plain ORDER BY emb <-> '[0.9,0.1,0]' LIMIT 3",
    )
    .await?;
    assert_eq!(indexed_top3, ["4", "1", "5"]);
    assert_eq!(indexed_top3, plain_top3);

    let indexed_where = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 WHERE grp = 'a' \
       ORDER BY emb <-> '[0,1,0]' LIMIT 2",
    )
    .await?;
    let plain_where = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_l2_plain WHERE grp = 'a' \
       ORDER BY emb <-> '[0,1,0]' LIMIT 2",
    )
    .await?;
    assert_eq!(indexed_where, ["2", "5"]);
    assert_eq!(indexed_where, plain_where);

    // Indexed ANN execution reads the HNSW graph without a base-table scan.
    metric.reset();
    let indexed_rows = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 ORDER BY emb <-> '[0,1,0]' LIMIT 2",
    )
    .await?;
    assert_eq!(indexed_rows, ["2", "5"]);
    let indexed_gets = metric.get_key_cnt.get();
    assert!(
      indexed_gets > 0,
      "HNSW ANN execution must read index graph rows"
    );
    assert_eq!(
      metric.base_scan_cnt.get(),
      0,
      "HNSW ANN execution must not fall back to a base-table scan"
    );

    metric.reset();
    let plain_rows = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_l2_plain ORDER BY emb <-> '[0,1,0]' LIMIT 2",
    )
    .await?;
    assert_eq!(plain_rows, indexed_rows);
    assert!(
      metric.base_scan_cnt.get() > 0,
      "unindexed exact ordering must scan the base table"
    );

    pl_sql::exec_all(
      &mut sess,
      "SET hnsw.iterative_scan = 'relaxed_order';
       SET hnsw.max_scan_tuples = 128;
       SET hnsw.scan_mem_multiplier = 2;",
    )
    .await?;

    pl_sql::exec_all(&mut sess, "SET hnsw.ef_search = 1;").await?;
    metric.reset();
    let ef_one = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 ORDER BY emb <-> '[0,1,0]' LIMIT 2",
    )
    .await?;
    let ef_one_gets = metric.get_key_cnt.get();

    pl_sql::exec_all(&mut sess, "SET hnsw.ef_search = 64;").await?;
    metric.reset();
    let ef_wide = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_l2 ORDER BY emb <-> '[0,1,0]' LIMIT 2",
    )
    .await?;
    let ef_wide_gets = metric.get_key_cnt.get();
    assert_eq!(ef_one, ef_wide);
    assert_eq!(ef_wide, ["2", "5"]);
    assert!(
      ef_wide_gets > ef_one_gets,
      "SET hnsw.ef_search must widen the search beam ({ef_wide_gets} vs {ef_one_gets})"
    );

    pl_sql::exec_all(
      &mut sess,
      "RESET hnsw.ef_search;
       RESET hnsw.iterative_scan;
       RESET hnsw.max_scan_tuples;
       RESET hnsw.scan_mem_multiplier;",
    )
    .await?;

    pl_sql::exec_all(
      &mut sess,
      "CREATE TABLE pgx108_cos (id int PRIMARY KEY, grp text, emb vector(2));
       CREATE INDEX pgx108_cos_hnsw ON pgx108_cos USING hnsw (emb vector_cosine_ops);
       INSERT INTO pgx108_cos VALUES
         (1, 'a', '[1,0]'),
         (2, 'a', '[0,1]'),
         (3, 'b', '[-1,0]');
       CREATE TABLE pgx108_cos_plain (id int PRIMARY KEY, grp text, emb vector(2));
       INSERT INTO pgx108_cos_plain VALUES
         (1, 'a', '[1,0]'),
         (2, 'a', '[0,1]'),
         (3, 'b', '[-1,0]');
       CREATE TABLE pgx108_ip (id int PRIMARY KEY, grp text, emb vector(2));
       CREATE INDEX pgx108_ip_hnsw ON pgx108_ip USING hnsw (emb vector_ip_ops);
       INSERT INTO pgx108_ip VALUES
         (1, 'a', '[1,0]'),
         (2, 'a', '[2,0]'),
         (3, 'b', '[0,2]');
       CREATE TABLE pgx108_ip_plain (id int PRIMARY KEY, grp text, emb vector(2));
       INSERT INTO pgx108_ip_plain VALUES
         (1, 'a', '[1,0]'),
         (2, 'a', '[2,0]'),
         (3, 'b', '[0,2]');",
    )
    .await?;

    let cosine_plan = explain(
      &mut sess,
      "EXPLAIN SELECT id FROM pgx108_cos ORDER BY emb <=> '[1,0]' LIMIT 1",
    )
    .await?;
    assert!(
      cosine_plan.contains("Index Scan") && cosine_plan.contains("pgx108_cos_hnsw"),
      "cosine ANN query must use the HNSW index: {cosine_plan}"
    );

    let ip_plan = explain(
      &mut sess,
      "EXPLAIN SELECT id FROM pgx108_ip ORDER BY emb <#> '[1,0]' LIMIT 1",
    )
    .await?;
    assert!(
      ip_plan.contains("Index Scan") && ip_plan.contains("pgx108_ip_hnsw"),
      "inner-product ANN query must use the HNSW index: {ip_plan}"
    );

    let cosine = pl_sql::cell_str(
      &mut sess,
      "SELECT id::text FROM pgx108_cos ORDER BY emb <=> '[1,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(cosine.as_deref(), Some("1"));

    let inner_product = pl_sql::cell_str(
      &mut sess,
      "SELECT id::text FROM pgx108_ip ORDER BY emb <#> '[1,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(inner_product.as_deref(), Some("2"));

    pl_sql::exec_all(
      &mut sess,
      "PREPARE pgx108_cos_q (text, text) AS \
         SELECT id::text FROM pgx108_cos WHERE grp = $2 \
         ORDER BY emb <=> $1::vector LIMIT 2;
       PREPARE pgx108_ip_q (text, text) AS \
         SELECT id::text FROM pgx108_ip WHERE grp = $2 \
         ORDER BY emb <#> $1::vector LIMIT 2;",
    )
    .await?;

    let cosine_param = ids(&mut sess, "EXECUTE pgx108_cos_q('[1,0]', 'a')").await?;
    let cosine_exact = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_cos_plain WHERE grp = 'a' \
       ORDER BY emb <=> '[1,0]' LIMIT 2",
    )
    .await?;
    assert_eq!(cosine_param, ["1", "2"]);
    assert_eq!(cosine_param, cosine_exact);

    let ip_param = ids(&mut sess, "EXECUTE pgx108_ip_q('[1,0]', 'a')").await?;
    let ip_exact = ids(
      &mut sess,
      "SELECT id::text FROM pgx108_ip_plain WHERE grp = 'a' \
       ORDER BY emb <#> '[1,0]' LIMIT 2",
    )
    .await?;
    assert_eq!(ip_param, ["2", "1"]);
    assert_eq!(ip_param, ip_exact);

    pl_sql::exec_all(
      &mut sess,
      "CREATE TABLE pgx108_l1 (id int PRIMARY KEY, emb vector(2));
       CREATE INDEX pgx108_l1_hnsw ON pgx108_l1 USING hnsw (emb vector_l2_ops);
       INSERT INTO pgx108_l1 VALUES (1, '[1,0]'), (2, '[0,0]'), (3, '[0,1]');",
    )
    .await?;
    let l1_plan = explain(
      &mut sess,
      "EXPLAIN SELECT id FROM pgx108_l1 ORDER BY emb <+> '[1,0]' LIMIT 1",
    )
    .await?;
    assert!(
      l1_plan.contains("Seq Scan") && !l1_plan.contains("pgx108_l1_hnsw"),
      "L1 distance must not use an L2 HNSW index: {l1_plan}"
    );
    let l1_fallback = pl_sql::cell_str(
      &mut sess,
      "SELECT id::text FROM pgx108_l1 ORDER BY emb <+> '[1,0]' LIMIT 1",
    )
    .await?;
    assert_eq!(l1_fallback.as_deref(), Some("1"));
    Ok::<(), Box<dyn Error>>(())
  }))
}
