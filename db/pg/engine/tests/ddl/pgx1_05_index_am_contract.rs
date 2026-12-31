//! Regression coverage for `PGX1_05`: DDL must reject unsupported access
//! methods and HNSW distance classes instead of silently building B-tree or
//! L2 indexes, and must persist explicit `m`/`ef_construction` options.

use std::error;

use anydb_catalog::IndexKind;
use anydb_index::{HnswKindConfig, VectorMetric, decode_hnsw_kind_raw};
use hio::MockRuntime;

use crate::{ddl::new_session, ddl_error::run_err, ddl_query::run, dir_meta, support::MockSession};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn expect_sqlstate(session: &mut MockSession, sql: &str, sqlstate: &str) -> TestResult {
  let diag = run_err(session, sql).await?;
  assert_eq!(diag.sqlstate, sqlstate, "{sql}: {}", diag.message);
  Ok(())
}

#[test]
fn pgx1_05_rejects_ivfflat_l1_and_applies_hnsw_options() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (engine, mut session, org, db) = new_session().await?;
    run(&mut session, "CREATE EXTENSION vector").await?;
    run(
      &mut session,
      "CREATE TABLE t (id int4, emb vector(3))",
    )
    .await?;

    for (sql, sqlstate) in [
      (
        "CREATE INDEX bad_ivfflat ON t USING ivfflat (emb vector_l2_ops) WITH (lists = 100)",
        "0A000",
      ),
      ("CREATE INDEX bad_hash ON t USING hash (id)", "0A000"),
      ("CREATE INDEX bad_bogus ON t USING bogus (id)", "0A000"),
      (
        "CREATE INDEX bad_l1 ON t USING hnsw (emb vector_l1_ops)",
        "0A000",
      ),
      (
        "CREATE INDEX bad_opclass ON t USING hnsw (emb vector_l7_ops)",
        "0A000",
      ),
      (
        "CREATE INDEX bad_m_low ON t USING hnsw (emb vector_l2_ops) WITH (m = 1)",
        "22023",
      ),
      (
        "CREATE INDEX bad_m_high ON t USING hnsw (emb vector_l2_ops) WITH (m = 101)",
        "22023",
      ),
      (
        "CREATE INDEX bad_ef_low ON t USING hnsw (emb vector_l2_ops) WITH (ef_construction = 3)",
        "22023",
      ),
      (
        "CREATE INDEX bad_ef_high ON t USING hnsw (emb vector_l2_ops) WITH (ef_construction = 1001)",
        "22023",
      ),
      (
        "CREATE INDEX bad_option ON t USING hnsw (emb vector_l2_ops) WITH (lists = 10)",
        "22023",
      ),
      (
        "CREATE INDEX bad_m_bare ON t USING hnsw (emb vector_l2_ops) WITH (m)",
        "22023",
      ),
      (
        "CREATE INDEX bad_m_text ON t USING hnsw (emb vector_l2_ops) WITH (m = 'wide')",
        "22023",
      ),
      (
        "CREATE INDEX bad_ef_float ON t USING hnsw (emb vector_l2_ops) \
         WITH (ef_construction = 1.5)",
        "22023",
      ),
      (
        "CREATE INDEX bad_option_bare ON t USING hnsw (emb vector_l2_ops) WITH (lists)",
        "22023",
      ),
    ] {
      expect_sqlstate(&mut session, sql, sqlstate).await?;
    }

    let meta = dir_meta(&engine, org, db, "t").ok_or("table t missing")?;
    assert!(
      meta.index_li.is_empty(),
      "rejected index DDL must not publish descriptors: {:?}",
      meta
        .index_li
        .iter()
        .map(|idx| idx.name.as_str())
        .collect::<Vec<_>>()
    );

    run(
      &mut session,
      "CREATE INDEX ok_hnsw ON t USING hnsw (emb vector_l2_ops) \
       WITH (m = 32, ef_construction = 128)",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX ok_default ON t USING hnsw (emb)",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX ok_cosine ON t USING hnsw (emb vector_cosine_ops) \
       WITH (m = 2, ef_construction = 4)",
    )
    .await?;
    run(
      &mut session,
      "CREATE INDEX ok_ip ON t USING hnsw (emb vector_ip_ops) \
       WITH (m = 100, ef_construction = 1000)",
    )
    .await?;
    run(&mut session, "CREATE INDEX ok_btree ON t USING btree (id)").await?;

    let meta = dir_meta(&engine, org, db, "t").ok_or("table t missing")?;
    let stored = |name: &str| -> Result<HnswKindConfig, Box<dyn error::Error>> {
      let index = meta
        .index_li
        .iter()
        .find(|idx| idx.name.as_str() == name)
        .ok_or_else(|| format!("index {name} missing"))?;
      let decoded = decode_hnsw_kind_raw(index.kind.raw()).map_err(|err| err.to_string())?;
      assert!(decoded.registrable, "{name} must be registrable");
      Ok(decoded.config)
    };
    assert_eq!(
      stored("ok_hnsw")?,
      HnswKindConfig::new(VectorMetric::L2, 32, 128)
    );
    assert_eq!(
      stored("ok_default")?,
      HnswKindConfig::new(VectorMetric::L2, 16, 64)
    );
    assert_eq!(
      stored("ok_cosine")?,
      HnswKindConfig::new(VectorMetric::Cosine, 2, 4)
    );
    assert_eq!(
      stored("ok_ip")?,
      HnswKindConfig::new(VectorMetric::InnerProduct, 100, 1000)
    );
    let btree = meta
      .index_li
      .iter()
      .find(|idx| idx.name.as_str() == "ok_btree")
      .ok_or("btree index missing")?;
    assert_eq!(btree.kind, IndexKind::BTree);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
