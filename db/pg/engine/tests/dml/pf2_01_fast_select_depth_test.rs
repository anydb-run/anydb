//! Regression tests for deep point-select predicates, `IN` trees, and `PointKeySet` dedup.

use std::{error, iter::repeat_n, rc::Rc};

use anydb_base::{OidMap, TimeoutBudget, TimeoutCeiling};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_mock_tenant::MockTenantPlane;
use anydb_pg_engine::{
  AnyDbConfig, BindParam, EngineCtx, QueryOutcome, SessionHandle, TypedQueryOutcome,
  auth::try_auth_lookup,
};
use anydb_pg_proto::PgResult;
use anydb_spi_type::SqlType;
use hio::MockRuntime;
use probe_store::{ProbeMetric, ProbeStore};

use crate::{probe_store, support};

type TestResult = Result<(), Box<dyn error::Error>>;

async fn warm_probe_session()
-> Result<(Rc<ProbeMetric>, SessionHandle<ProbeStore, MockTenantPlane>), Box<dyn error::Error>> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (client, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let plane = Rc::new(MockTenantPlane::new());
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    client, keyspace, plane, &cfg,
  )?);
  let (org, db, role) = engine
    .seed(
      "pf2_01_org",
      "pf2_01_db",
      "alice",
      TimeoutCeiling::default(),
    )
    .await?;
  engine.publish_node_lease(TimeoutBudget::empty()).await?;
  let auth = try_auth_lookup(org, db, role)?.identity;
  let bypass_rls = auth.is_superuser;
  let session = SessionHandle::new(engine, auth, bypass_rls);
  Ok((metric, session))
}

fn sql<T>(out: PgResult<T>) -> Result<T, Box<dyn error::Error>> {
  out.map_err(|diag| format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn cell(res: &QueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

fn balanced_or_expr(id_li: &[i32]) -> String {
  if id_li.len() == 1 {
    return format!("id = {}", id_li[0]);
  }
  let mid = id_li.len() / 2;
  let left = balanced_or_expr(&id_li[..mid]);
  let right = balanced_or_expr(&id_li[mid..]);
  format!("({left} OR {right})")
}

#[test]
fn explicit_or_over_64_and_deep_expr_use_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_probe_session().await?;
    sql(
      session
        .execute("CREATE TABLE pf2_or_probe (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    let values = (1..=120_i32)
      .map(|id| format!("({id}, {})", id * 10))
      .collect::<Vec<_>>()
      .join(", ");
    sql(
      session
        .execute(&format!("INSERT INTO pf2_or_probe VALUES {values}"))
        .await,
    )?;

    // Left-associative explicit OR chain with 96 branches exceeds depth 64.
    let or_chain = (1..=96_i32)
      .map(|id| format!("id = {id}"))
      .collect::<Vec<_>>()
      .join(" OR ");
    metric.reset();
    let res = sql(
      session
        .execute(&format!("SELECT id, v FROM pf2_or_probe WHERE {or_chain}"))
        .await,
    )?;
    assert_eq!(res.row_li.len(), 96);
    assert_eq!(cell(&res, 0, 0), "1");
    assert_eq!(cell(&res, 95, 1), "960");
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 96);
    assert!(metric.batch_get_req_cnt.get() >= 1);

    // Deep nested arithmetic/COALESCE expression (>80 deep) in both projection
    // and residual predicate exercises iterative plain_pred / slots_within / expr_needs_effect.
    let deep_zero = repeat_n("0", 80).collect::<Vec<_>>().join(" + ");
    let deep_proj = format!("COALESCE(v + {deep_zero}, 0)");
    let deep_pred = format!("id = 7 AND ({deep_proj}) = 70");
    metric.reset();
    let deep_res = sql(
      session
        .execute(&format!(
          "SELECT {deep_proj} FROM pf2_or_probe WHERE {deep_pred}"
        ))
        .await,
    )?;
    assert_eq!(deep_res.row_li.len(), 1);
    assert_eq!(cell(&deep_res, 0, 0), "70");
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 1);

    // PointUpdateFastPlan also accepts deep expressions in assignment and filter.
    let updated = sql(
      session
        .execute(&format!(
          "UPDATE pf2_or_probe SET v = v + {deep_zero} + 1 WHERE {deep_pred}"
        ))
        .await,
    )?;
    assert_eq!(updated.tag, "UPDATE 1");
    let after_upd = sql(
      session
        .execute("SELECT v FROM pf2_or_probe WHERE id = 7")
        .await,
    )?;
    assert_eq!(cell(&after_upd, 0, 0), "71");
    Ok(())
  }))
}

#[test]
fn balanced_in_1024_and_or_tree_use_fast_path() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_probe_session().await?;
    sql(
      session
        .execute("CREATE TABLE pf2_in_1024 (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    for chunk in [1..=512_i32, 513..=1024_i32] {
      let values = chunk
        .map(|id| format!("({id}, {})", id * 3))
        .collect::<Vec<_>>()
        .join(", ");
      sql(
        session
          .execute(&format!("INSERT INTO pf2_in_1024 VALUES {values}"))
          .await,
      )?;
    }

    let in_sql = (1..=1024_i32)
      .map(|id| id.to_string())
      .collect::<Vec<_>>()
      .join(", ");
    metric.reset();
    let res = sql(
      session
        .execute(&format!(
          "SELECT id, v FROM pf2_in_1024 WHERE id IN ({in_sql})"
        ))
        .await,
    )?;
    assert_eq!(res.row_li.len(), 1024);
    assert_eq!(cell(&res, 0, 0), "1");
    assert_eq!(cell(&res, 1023, 1), "3072");
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 1024);
    assert!(metric.batch_get_req_cnt.get() >= 1);

    let balanced_ids: Vec<i32> = (1..=128_i32).collect();
    let balanced_sql = balanced_or_expr(&balanced_ids);
    metric.reset();
    let tree_res = sql(
      session
        .execute(&format!(
          "SELECT id, v FROM pf2_in_1024 WHERE {balanced_sql}"
        ))
        .await,
    )?;
    assert_eq!(tree_res.row_li.len(), 128);
    assert_eq!(cell(&tree_res, 0, 0), "1");
    assert_eq!(cell(&tree_res, 127, 1), "384");
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 128);
    Ok(())
  }))
}

#[test]
fn point_key_set_single_and_batch_dedup_preserve_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_probe_session().await?;
    sql(
      session
        .execute("CREATE TABLE pf2_dedup (id int4 PRIMARY KEY, v int4)")
        .await,
    )?;
    let values = (1..=48_i32)
      .map(|id| format!("({id}, {})", id * 100))
      .collect::<Vec<_>>()
      .join(", ");
    sql(
      session
        .execute(&format!("INSERT INTO pf2_dedup VALUES {values}"))
        .await,
    )?;

    // Single duplicate hit (`Single` -> `Single` without batch promotion).
    metric.reset();
    let single_dup = sql(
      session
        .execute("SELECT id, v FROM pf2_dedup WHERE id = 5 OR id = 5")
        .await,
    )?;
    assert_eq!(single_dup.row_li.len(), 1);
    assert_eq!(cell(&single_dup, 0, 0), "5");
    assert_eq!(cell(&single_dup, 0, 1), "500");
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 1);
    assert_eq!(metric.batch_get_req_cnt.get(), 0);

    // Single -> Batch transition with two distinct keys.
    metric.reset();
    let pair = sql(
      session
        .execute("SELECT id, v FROM pf2_dedup WHERE id = 5 OR id = 6")
        .await,
    )?;
    assert_eq!(pair.row_li.len(), 2);
    assert_eq!(cell(&pair, 0, 0), "5");
    assert_eq!(cell(&pair, 1, 0), "6");
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 2);
    assert_eq!(metric.batch_get_req_cnt.get(), 1);

    // Batch >16 dedup with interleaved duplicates before and after key 16.
    let expected: Vec<i32> = (1..=40_i32).rev().collect();
    let mut raw_in = Vec::with_capacity(expected.len() * 2 + 16);
    raw_in.extend_from_slice(&expected[..10]);
    raw_in.extend_from_slice(&expected[..10]);
    raw_in.extend_from_slice(&expected[10..]);
    raw_in.extend(expected.iter().copied());
    let in_sql = raw_in
      .iter()
      .map(i32::to_string)
      .collect::<Vec<_>>()
      .join(", ");
    metric.reset();
    let batch_res = sql(
      session
        .execute(&format!(
          "SELECT id, v FROM pf2_dedup WHERE id IN ({in_sql})"
        ))
        .await,
    )?;
    assert_eq!(batch_res.row_li.len(), expected.len());
    for (idx, &id) in expected.iter().enumerate() {
      assert_eq!(cell(&batch_res, idx, 0), id.to_string());
      assert_eq!(cell(&batch_res, idx, 1), (id * 100).to_string());
    }
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), expected.len());
    assert!(metric.batch_get_req_cnt.get() >= 1);

    // Heap-spilled key (>64 bytes) single-key dedup.
    sql(
      session
        .execute("CREATE TABLE pf2_heap_pk (k text PRIMARY KEY, v int4)")
        .await,
    )?;
    let long_key = "k".repeat(96);
    sql(
      session
        .execute(&format!(
          "INSERT INTO pf2_heap_pk VALUES ('{long_key}', 42)"
        ))
        .await,
    )?;
    metric.reset();
    let heap_dup = sql(
      session
        .execute(&format!(
          "SELECT v FROM pf2_heap_pk WHERE k = '{long_key}' OR k = '{long_key}'"
        ))
        .await,
    )?;
    assert_eq!(heap_dup.row_li.len(), 1);
    assert_eq!(cell(&heap_dup, 0, 0), "42");
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 1);
    assert_eq!(metric.batch_get_req_cnt.get(), 0);
    Ok(())
  }))
}

#[test]
fn composite_pk_or_over_64_in_txn_uses_bounded_ranges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_probe_session().await?;
    sql(
      session
        .execute("CREATE TABLE pf2_comp_or (a int4, b int4, v int4, PRIMARY KEY (a, b))")
        .await,
    )?;
    let values = (1..=300_i32)
      .map(|b| format!("(1, {b}, {})", b * 10))
      .collect::<Vec<_>>()
      .join(", ");
    sql(
      session
        .execute(&format!("INSERT INTO pf2_comp_or VALUES {values}"))
        .await,
    )?;

    let or_chain = (101..=180_i32)
      .map(|b| format!("b = {b}"))
      .collect::<Vec<_>>()
      .join(" OR ");
    sql(session.execute("BEGIN").await)?;
    metric.reset();
    let res = sql(
      session
        .execute(&format!(
          "SELECT b FROM pf2_comp_or WHERE a = 1 AND ({or_chain}) LIMIT 5"
        ))
        .await,
    )?;
    sql(session.execute("COMMIT").await)?;
    assert_eq!(res.row_li.len(), 5);
    assert_eq!(cell(&res, 0, 0), "101");
    assert_eq!(cell(&res, 4, 0), "105");
    assert!(metric.scan_row_cnt.get() <= 5);
    Ok(())
  }))
}

async fn explain_with_prefix(
  session: &mut SessionHandle<ProbeStore, MockTenantPlane>,
  prefix: &str,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  let res = sql(session.execute(&format!("{prefix} {query}")).await)?;
  Ok(
    (0..res.row_li.len())
      .map(|row| cell(&res, row, 0))
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

async fn explain_text(
  session: &mut SessionHandle<ProbeStore, MockTenantPlane>,
  query: &str,
) -> Result<String, Box<dyn error::Error>> {
  explain_with_prefix(session, "EXPLAIN", query).await
}

#[test]
fn batch_point_get_order_by_pk_fastpath_and_fallback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_probe_session().await?;
    sql(
      session
        .execute("CREATE TABLE pf2_ord (id int4 PRIMARY KEY, name text NOT NULL)")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO pf2_ord VALUES (-2, 'neg2'), (0, 'zero'), (1, 'one'), (3, 'three'), (5, 'five')",
        )
        .await,
    )?;
    sql(
      session
        .execute("CREATE UNIQUE INDEX idx_pf2_ord_name ON pf2_ord (name)")
        .await,
    )?;

    // 1. Single-column PK ORDER BY id ASC / DESC uses BatchPointGet without slow Sort.
    let asc_q = "SELECT id, name FROM pf2_ord WHERE id IN (5, -2, 0, 3) ORDER BY id";
    let asc_exp = explain_text(&mut session, asc_q).await?;
    assert!(asc_exp.contains("BatchPointGet on pf2_ord (keys=4)"), "got:\n{asc_exp}");
    assert!(!asc_exp.contains("Sort"), "got:\n{asc_exp}");
    metric.reset();
    let asc_res = sql(session.execute(asc_q).await)?;
    assert_eq!(asc_res.row_li.len(), 4);
    let asc_ids: Vec<String> = (0..4).map(|r| cell(&asc_res, r, 0)).collect();
    assert_eq!(asc_ids, vec!["-2", "0", "3", "5"]);
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 4);
    assert!(metric.batch_get_req_cnt.get() >= 1);

    let desc_q = "SELECT id, name FROM pf2_ord WHERE id IN (5, -2, 0, 3) ORDER BY id DESC";
    let desc_exp = explain_text(&mut session, desc_q).await?;
    assert!(desc_exp.contains("BatchPointGet on pf2_ord (keys=4)"), "got:\n{desc_exp}");
    assert!(!desc_exp.contains("Sort"), "got:\n{desc_exp}");
    metric.reset();
    let desc_res = sql(session.execute(desc_q).await)?;
    let desc_ids: Vec<String> = (0..4).map(|r| cell(&desc_res, r, 0)).collect();
    assert_eq!(desc_ids, vec!["5", "3", "0", "-2"]);
    assert_eq!(metric.base_scan_cnt.get(), 0);
    assert_eq!(metric.base_get_key_cnt.get(), 4);

    // 2. Hidden ORDER BY PK column not in SELECT list.
    let hidden_q = "SELECT name FROM pf2_ord WHERE id IN (5, 1, 3) ORDER BY id DESC";
    let hidden_exp = explain_text(&mut session, hidden_q).await?;
    assert!(
      hidden_exp.contains("BatchPointGet on pf2_ord (keys=3)"),
      "got:\n{hidden_exp}"
    );
    assert!(!hidden_exp.contains("Sort"), "got:\n{hidden_exp}");
    metric.reset();
    let hidden_res = sql(session.execute(hidden_q).await)?;
    assert_eq!(hidden_res.col_li, vec!["name"]);
    let hidden_names: Vec<String> = (0..3).map(|r| cell(&hidden_res, r, 0)).collect();
    assert_eq!(hidden_names, vec!["five", "three", "one"]);
    assert_eq!(metric.base_scan_cnt.get(), 0);

    // 3. Missing key with ORDER BY + LIMIT must not consume a LIMIT slot.
    let lim_q = "SELECT id, name FROM pf2_ord WHERE id IN (99, 5, 1, 3) ORDER BY id DESC LIMIT 2";
    let lim_exp = explain_text(&mut session, lim_q).await?;
    assert!(lim_exp.contains("BatchPointGet on pf2_ord (keys=4)"), "got:\n{lim_exp}");
    assert!(!lim_exp.contains("Sort"), "got:\n{lim_exp}");
    metric.reset();
    let lim_res = sql(session.execute(lim_q).await)?;
    assert_eq!(lim_res.row_li.len(), 2);
    assert_eq!(cell(&lim_res, 0, 0), "5");
    assert_eq!(cell(&lim_res, 1, 0), "3");
    assert_eq!(metric.base_scan_cnt.get(), 0);

    // Explicit txn + FOR UPDATE path also honors sorted BatchPointGet.
    sql(session.execute("BEGIN").await)?;
    metric.reset();
    let lock_res = sql(
      session
        .execute("SELECT id FROM pf2_ord WHERE id IN (5, -2, 0, 3) ORDER BY id DESC FOR UPDATE")
        .await,
    )?;
    sql(session.execute("COMMIT").await)?;
    let lock_ids: Vec<String> = (0..4).map(|r| cell(&lock_res, r, 0)).collect();
    assert_eq!(lock_ids, vec!["5", "3", "0", "-2"]);
    assert_eq!(metric.base_scan_cnt.get(), 0);

    // Unique secondary index lookup ordered by PK falls back to general executor.
    let uniq_q = "SELECT id, name FROM pf2_ord WHERE name IN ('one', 'five') ORDER BY id DESC";
    let uniq_exp = explain_text(&mut session, uniq_q).await?;
    assert!(
      uniq_exp.contains("Seq Scan on pf2_ord"),
      "got:\n{uniq_exp}"
    );
    assert!(
      !uniq_exp.contains("BatchPointGet") && !uniq_exp.contains("PointGet"),
      "got:\n{uniq_exp}"
    );
    let uniq_res = sql(session.execute(uniq_q).await)?;
    assert_eq!(cell(&uniq_res, 0, 0), "5");
    assert_eq!(cell(&uniq_res, 1, 0), "1");

    // 4. Composite PK (a, b): matching prefix uses fastpath; mixed/non-prefix/non-PK fall back.
    sql(
      session
        .execute("CREATE TABLE pf2_comp_ord (a int4, b int4, name text, PRIMARY KEY (a, b))")
        .await,
    )?;
    sql(
      session
        .execute(
          "INSERT INTO pf2_comp_ord VALUES (1, 1, 'd'), (1, 2, 'b'), (2, 1, 'c'), (2, 2, 'a')",
        )
        .await,
    )?;

    let comp_desc_q = "SELECT a, b, name FROM pf2_comp_ord WHERE (a, b) IN ((1, 1), (2, 2), (1, 2), (2, 1)) ORDER BY a DESC, b DESC";
    let comp_desc_exp = explain_text(&mut session, comp_desc_q).await?;
    assert!(
      comp_desc_exp.contains("BatchPointGet on pf2_comp_ord (keys=4)"),
      "got:\n{comp_desc_exp}"
    );
    assert!(!comp_desc_exp.contains("Sort"), "got:\n{comp_desc_exp}");
    metric.reset();
    let comp_desc_res = sql(session.execute(comp_desc_q).await)?;
    let comp_desc_pairs: Vec<(String, String)> = (0..4)
      .map(|r| (cell(&comp_desc_res, r, 0), cell(&comp_desc_res, r, 1)))
      .collect();
    assert_eq!(
      comp_desc_pairs,
      vec![
        (String::from("2"), String::from("2")),
        (String::from("2"), String::from("1")),
        (String::from("1"), String::from("2")),
        (String::from("1"), String::from("1")),
      ]
    );
    assert_eq!(metric.base_scan_cnt.get(), 0);

    let mixed_q = "SELECT a, b FROM pf2_comp_ord WHERE (a, b) IN ((1, 1), (2, 2), (1, 2), (2, 1)) ORDER BY a ASC, b DESC";
    let mixed_exp = explain_text(&mut session, mixed_q).await?;
    assert!(mixed_exp.contains("Sort"), "got:\n{mixed_exp}");
    assert!(!mixed_exp.contains("BatchPointGet"), "got:\n{mixed_exp}");
    let mixed_res = sql(session.execute(mixed_q).await)?;
    let mixed_pairs: Vec<(String, String)> = (0..4)
      .map(|r| (cell(&mixed_res, r, 0), cell(&mixed_res, r, 1)))
      .collect();
    assert_eq!(
      mixed_pairs,
      vec![
        (String::from("1"), String::from("2")),
        (String::from("1"), String::from("1")),
        (String::from("2"), String::from("2")),
        (String::from("2"), String::from("1")),
      ]
    );

    let non_prefix_q = "SELECT a, b FROM pf2_comp_ord WHERE (a, b) IN ((2, 1), (1, 2), (2, 2)) ORDER BY b";
    let non_prefix_exp = explain_text(&mut session, non_prefix_q).await?;
    assert!(non_prefix_exp.contains("Sort"), "got:\n{non_prefix_exp}");
    assert!(!non_prefix_exp.contains("BatchPointGet"), "got:\n{non_prefix_exp}");
    let non_prefix_res = sql(session.execute(non_prefix_q).await)?;
    let non_prefix_pairs: Vec<(String, String)> = (0..3)
      .map(|r| (cell(&non_prefix_res, r, 0), cell(&non_prefix_res, r, 1)))
      .collect();
    assert_eq!(
      non_prefix_pairs,
      vec![
        (String::from("2"), String::from("1")),
        (String::from("1"), String::from("2")),
        (String::from("2"), String::from("2")),
      ]
    );

    let non_pk_q = "SELECT a, b, name FROM pf2_comp_ord WHERE (a, b) IN ((1, 1), (2, 2), (1, 2), (2, 1)) ORDER BY name";
    let non_pk_exp = explain_text(&mut session, non_pk_q).await?;
    assert!(non_pk_exp.contains("Sort"), "got:\n{non_pk_exp}");
    assert!(!non_pk_exp.contains("BatchPointGet"), "got:\n{non_pk_exp}");
    let non_pk_res = sql(session.execute(non_pk_q).await)?;
    let non_pk_names: Vec<String> = (0..4).map(|r| cell(&non_pk_res, r, 2)).collect();
    assert_eq!(non_pk_names, vec!["a", "b", "c", "d"]);

    // 5. EXPLAIN edge cases: OFFSET > 0 fallback, covering secondary index, and EXPLAIN ANALYZE.
    let offset_q = "SELECT id FROM pf2_ord WHERE id IN (5, 1) ORDER BY id OFFSET 1";
    let offset_exp = explain_text(&mut session, offset_q).await?;
    assert!(
      offset_exp.contains("Seq Scan on pf2_ord"),
      "got:\n{offset_exp}"
    );
    assert!(
      !offset_exp.contains("BatchPointGet") && !offset_exp.contains("PointGet"),
      "got:\n{offset_exp}"
    );
    let offset_res = sql(session.execute(offset_q).await)?;
    assert_eq!(offset_res.row_li.len(), 1);
    assert_eq!(cell(&offset_res, 0, 0), "5");

    let cov_q = "SELECT id FROM pf2_ord WHERE id IN (1, 2) AND name = 'a' ORDER BY id";
    let cov_exp = explain_text(&mut session, cov_q).await?;
    assert!(cov_exp.contains("BatchPointGet on pf2_ord (keys=2)"), "got:\n{cov_exp}");
    assert!(!cov_exp.contains("Index Only Scan"), "got:\n{cov_exp}");
    assert!(!cov_exp.contains("Sort"), "got:\n{cov_exp}");

    let analyze_q = "SELECT id FROM pf2_ord WHERE id IN (5, 1) ORDER BY id";
    let analyze_exp = explain_with_prefix(&mut session, "EXPLAIN ANALYZE", analyze_q).await?;
    assert!(
      analyze_exp.contains("BatchPointGet on pf2_ord (keys=2)"),
      "got:\n{analyze_exp}"
    );
    assert!(!analyze_exp.contains("Sort"), "got:\n{analyze_exp}");
    let root_line = analyze_exp.lines().next().unwrap_or("");
    assert!(
      root_line.contains("(actual ") && root_line.contains("rows=2 "),
      "expected root actual row count on promoted root, got:\n{analyze_exp}"
    );
    Ok(())
  }))
}

fn typed_cell(res: &TypedQueryOutcome, row: usize, col: usize) -> String {
  res.row_li[row][col].as_ref().map_or_else(
    || String::from("NULL"),
    |bytes| String::from_utf8_lossy(bytes).into_owned(),
  )
}

async fn explain_params_text(
  session: &mut SessionHandle<ProbeStore, MockTenantPlane>,
  sql_text: &str,
  param_li: &[BindParam<'_>],
) -> Result<String, Box<dyn error::Error>> {
  let res = sql(session.execute_params(sql_text, param_li).await)?;
  Ok(
    (0..res.row_li.len())
      .map(|row| typed_cell(&res, row, 0))
      .collect::<Vec<_>>()
      .join("\n"),
  )
}

#[test]
fn repeated_fast_select_and_explain_preserve_params() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (metric, mut session) = warm_probe_session().await?;
    sql(
      session
        .execute("CREATE TABLE pf2_param_guard (id int4 PRIMARY KEY, ukey text UNIQUE NOT NULL, v int4 NOT NULL)")
        .await,
    )?;
    sql(
      session
        .execute("INSERT INTO pf2_param_guard VALUES (1, 'k1', 10), (2, 'k2', 20), (3, 'k3', 30)")
        .await,
    )?;

    let int4_oid = OidMap::oid(SqlType::Int4);
    let text_oid = OidMap::oid(SqlType::Text);
    let p_int = |val: Option<&'static [u8]>| BindParam {
      oid: int4_oid,
      binary: false,
      val,
    };
    let p_text = |val: Option<&'static [u8]>| BindParam {
      oid: text_oid,
      binary: false,
      val,
    };

    // Repeated parameterized EXPLAIN & EXPLAIN ANALYZE keep param_li intact across every path.
    for (id_b, v_b) in [(b"1".as_slice(), b"10".as_slice()), (b"2", b"20"), (b"3", b"30")] {
      let exp = explain_params_text(
        &mut session,
        "EXPLAIN SELECT id, v FROM pf2_param_guard WHERE id = $1 AND v = $2",
        &[p_int(Some(id_b)), p_int(Some(v_b))],
      )
      .await?;
      assert!(exp.contains("PointGet on pf2_param_guard"), "got:\n{exp}");

      let analyze = explain_params_text(
        &mut session,
        "EXPLAIN ANALYZE SELECT id, v FROM pf2_param_guard WHERE id = $1 AND v = $2",
        &[p_int(Some(id_b)), p_int(Some(v_b))],
      )
      .await?;
      assert!(
        analyze.contains("PointGet on pf2_param_guard") && analyze.contains("rows=1 "),
        "got:\n{analyze}"
      );
    }

    for key_b in [b"k1".as_slice(), b"k2"] {
      let uniq_exp = explain_params_text(
        &mut session,
        "EXPLAIN SELECT id, v FROM pf2_param_guard WHERE ukey = $1 FOR UPDATE",
        &[p_text(Some(key_b))],
      )
      .await?;
      assert!(
        uniq_exp.contains("PointGet on pf2_param_guard using ") && uniq_exp.contains("(FOR UPDATE)"),
        "got:\n{uniq_exp}"
      );
    }

    let lim_sql = "SELECT id, v FROM pf2_param_guard WHERE id = $1 LIMIT $2";
    let exp_lim_sql = "EXPLAIN SELECT id, v FROM pf2_param_guard WHERE id = $1 LIMIT $2";
    let null_lim_exp =
      explain_params_text(&mut session, exp_lim_sql, &[p_int(Some(b"1")), p_int(None)]).await?;
    assert!(null_lim_exp.contains("PointGet on pf2_param_guard"), "got:\n{null_lim_exp}");
    let neg_lim_exp = explain_params_text(
      &mut session,
      exp_lim_sql,
      &[p_int(Some(b"1")), p_int(Some(b"-1"))],
    )
    .await?;
    assert!(!neg_lim_exp.contains("PointGet"), "got:\n{neg_lim_exp}");
    let null_key_exp =
      explain_params_text(&mut session, exp_lim_sql, &[p_int(None), p_int(Some(b"1"))]).await?;
    assert!(!null_key_exp.contains("PointGet"), "got:\n{null_key_exp}");

    // Autocommit execute_params exercises execute_point_select_autocommit (hit + fallbacks).
    let ac_pk_sql = "SELECT id, v FROM pf2_param_guard WHERE id = $1 AND v = $2";
    metric.reset();
    let ac_hit = sql(session.execute_params(ac_pk_sql, &[p_int(Some(b"2")), p_int(Some(b"20"))]).await)?;
    assert_eq!((ac_hit.row_li.len(), typed_cell(&ac_hit, 0, 0).as_str(), typed_cell(&ac_hit, 0, 1).as_str()), (1, "2", "20"));
    assert_eq!((metric.base_scan_cnt.get(), metric.base_get_key_cnt.get()), (0, 1));

    let ac_null_lim = sql(session.execute_params(lim_sql, &[p_int(Some(b"1")), p_int(None)]).await)?;
    assert_eq!((ac_null_lim.row_li.len(), typed_cell(&ac_null_lim, 0, 1).as_str()), (1, "10"));
    let neg_lim_err = session
      .execute_params(lim_sql, &[p_int(Some(b"1")), p_int(Some(b"-1"))])
      .await
      .unwrap_err();
    assert!(neg_lim_err.message.contains("LIMIT must not be negative"));
    let ac_null_key = sql(session.execute_params(lim_sql, &[p_int(None), p_int(Some(b"1"))]).await)?;
    assert!(ac_null_key.row_li.is_empty());

    metric.reset();
    let ac_after = sql(session.execute_params(ac_pk_sql, &[p_int(Some(b"3")), p_int(Some(b"30"))]).await)?;
    assert_eq!((ac_after.row_li.len(), typed_cell(&ac_after, 0, 0).as_str(), metric.base_scan_cnt.get()), (1, "3", 0));

    // Repeated execute_point_select_fast calls via PREPARE/EXECUTE in BEGIN..COMMIT
    // (including fast-path hits, residual miss, FOR UPDATE unique fallback, and NULL key).
    sql(
      session
        .execute("PREPARE pf2_pk_sel (int4, int4) AS SELECT id, v FROM pf2_param_guard WHERE id = $1 AND v = $2")
        .await,
    )?;
    sql(
      session
        .execute("PREPARE pf2_uniq_lock (text, int4) AS SELECT id, v FROM pf2_param_guard WHERE ukey = $1 AND v = $2 FOR UPDATE")
        .await,
    )?;
    sql(session.execute("BEGIN").await)?;
    for (id, v) in [(1, 10), (2, 20), (3, 30)] {
      metric.reset();
      let res = sql(session.execute(&format!("EXECUTE pf2_pk_sel({id}, {v})")).await)?;
      assert_eq!(res.row_li.len(), 1);
      assert_eq!(cell(&res, 0, 0), id.to_string());
      assert_eq!(cell(&res, 0, 1), v.to_string());
      assert_eq!(metric.base_scan_cnt.get(), 0);
      assert_eq!(metric.base_get_key_cnt.get(), 1);
    }

    metric.reset();
    let miss_res = sql(session.execute("EXECUTE pf2_pk_sel(1, 999)").await)?;
    assert!(miss_res.row_li.is_empty());
    assert_eq!(metric.base_scan_cnt.get(), 0);

    // Unique index FOR UPDATE residual miss returns Ok(None) and falls back with params intact.
    let uniq_miss = sql(session.execute("EXECUTE pf2_uniq_lock('k2', 999)").await)?;
    assert!(uniq_miss.row_li.is_empty());

    metric.reset();
    let uniq_hit = sql(session.execute("EXECUTE pf2_uniq_lock('k2', 20)").await)?;
    assert_eq!(uniq_hit.row_li.len(), 1);
    assert_eq!(cell(&uniq_hit, 0, 0), "2");
    assert_eq!(cell(&uniq_hit, 0, 1), "20");
    assert_eq!(metric.base_scan_cnt.get(), 0);

    let null_res = sql(session.execute("EXECUTE pf2_pk_sel(NULL, 10)").await)?;
    assert!(null_res.row_li.is_empty());

    metric.reset();
    let after_fallback = sql(session.execute("EXECUTE pf2_pk_sel(2, 20)").await)?;
    assert_eq!(after_fallback.row_li.len(), 1);
    assert_eq!(cell(&after_fallback, 0, 1), "20");
    assert_eq!(metric.base_scan_cnt.get(), 0);
    sql(session.execute("COMMIT").await)?;
    Ok(())
  }))
}
