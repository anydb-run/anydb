//! Regression coverage for `WA1_03`: paged foreign-key validation with a
//! bounded cross-page dedup cache, early abort on the first page, wide-row
//! paging, NOT VALID tail-page validation, cache-cap eviction, partitioned
//! child leaf remapping, and MATCH FULL mixed-NULL aborts.

use std::error;

use hio::MockRuntime;

use crate::{
  ddl::new_session,
  ddl_error::run_err,
  ddl_query::{cell, run},
  fk_probe::setup_probe,
  probe_store::ProbeMetric,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn assert_bounded_scan(metric: &ProbeMetric) {
  let limit_li = metric.base_scan_limit_li.borrow();
  assert!(
    limit_li.iter().all(|&lim| lim <= 1_024),
    "expected bounded SCAN_PAGE limits, saw {limit_li:?}"
  );
}

#[test]
fn first_page_orphan_aborts_validation_without_scanning_later_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    run(
      &mut session,
      "CREATE TABLE p_first (id int4 PRIMARY KEY);
       INSERT INTO p_first VALUES (1);
       CREATE TABLE c_first (id int4 PRIMARY KEY, pid int4);
       INSERT INTO c_first
         SELECT g, CASE WHEN g = 1 THEN 999 ELSE 1 END
         FROM generate_series(1, 1500) AS g;",
    )
    .await?;

    metric.reset();
    let err = run_err(
      &mut session,
      "ALTER TABLE c_first ADD CONSTRAINT fk_first
         FOREIGN KEY (pid) REFERENCES p_first (id)",
    )
    .await?;
    assert_eq!(err.sqlstate, "23503");
    // Catalog reads do not consume a page of child rows.
    assert_eq!(metric.base_scan_cnt.get(), 1);
    assert_bounded_scan(&metric);

    let count = run(
      &mut session,
      "SELECT count(*) FROM pg_constraint
       WHERE conrelid = 'c_first'::regclass AND conname = 'fk_first'",
    )
    .await?;
    assert_eq!(cell(&count, 0, 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn wide_row_first_page_orphan_aborts_below_total_row_count() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    run(
      &mut session,
      "CREATE TABLE p_wide (id int4 PRIMARY KEY);
       INSERT INTO p_wide VALUES (1);
       CREATE TABLE c_wide (id int4 PRIMARY KEY, pid int4, pad text);
       INSERT INTO c_wide
         SELECT g, CASE WHEN g = 1 THEN 999 ELSE 1 END, repeat('x', 1200)
         FROM generate_series(1, 1000) AS g;",
    )
    .await?;

    metric.reset();
    let err = run_err(
      &mut session,
      "ALTER TABLE c_wide ADD CONSTRAINT fk_wide
         FOREIGN KEY (pid) REFERENCES p_wide (id)",
    )
    .await?;
    assert_eq!(err.sqlstate, "23503");
    assert!(
      metric.scan_row_cnt.get() < 1_000,
      "wide-row orphan must stop early below the 1000-row table, scanned {}",
      metric.scan_row_cnt.get()
    );
    assert_bounded_scan(&metric);
    let kept = run(&mut session, "SELECT count(*) FROM c_wide").await?;
    assert_eq!(cell(&kept, 0, 0), "1000");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn not_valid_skips_scan_tail_orphan_aborts_and_fix_validates_with_dedup() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut session, metric) = setup_probe().await?;
    run(
      &mut session,
      "CREATE TABLE p_tail (id int4 PRIMARY KEY);
       INSERT INTO p_tail SELECT g FROM generate_series(1, 8) AS g;
       CREATE TABLE c_tail (id int4 PRIMARY KEY, pid int4);
       INSERT INTO c_tail
         SELECT g, CASE WHEN g = 1400 THEN 999 ELSE ((g - 1) % 8) + 1 END
         FROM generate_series(1, 1500) AS g;",
    )
    .await?;

    metric.reset();
    run(
      &mut session,
      "ALTER TABLE c_tail ADD CONSTRAINT fk_tail
         FOREIGN KEY (pid) REFERENCES p_tail (id) NOT VALID",
    )
    .await?;
    assert_eq!(
      metric.base_scan_cnt.get(),
      0,
      "NOT VALID FK must skip the child data scan"
    );
    let flag = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint
       WHERE conrelid = 'c_tail'::regclass AND conname = 'fk_tail'",
    )
    .await?;
    assert_eq!(cell(&flag, 0, 0), "f");

    metric.reset();
    let err = run_err(
      &mut session,
      "ALTER TABLE c_tail VALIDATE CONSTRAINT fk_tail",
    )
    .await?;
    assert_eq!(err.sqlstate, "23503");
    assert!(
      metric.scan_row_cnt.get() > 1_024,
      "tail-page orphan must be found after the first page, scanned {} rows",
      metric.scan_row_cnt.get()
    );
    let still = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint
       WHERE conrelid = 'c_tail'::regclass AND conname = 'fk_tail'",
    )
    .await?;
    assert_eq!(cell(&still, 0, 0), "f");

    run(&mut session, "UPDATE c_tail SET pid = 1 WHERE id = 1400").await?;
    metric.reset();
    run(
      &mut session,
      "ALTER TABLE c_tail VALIDATE CONSTRAINT fk_tail",
    )
    .await?;
    let done = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint
       WHERE conrelid = 'c_tail'::regclass AND conname = 'fk_tail'",
    )
    .await?;
    assert_eq!(cell(&done, 0, 0), "t");
    assert_bounded_scan(&metric);
    assert!(
      metric.base_get_key_cnt.get() <= 8,
      "cross-page dedup must probe each parent key at most once, saw base_get_key_cnt={}",
      metric.base_get_key_cnt.get()
    );
    assert!(
      metric.user_lock_req_cnt.get() == 1,
      "cross-page dedup must bound parent keys to one probe batch, saw lock_req={}",
      metric.user_lock_req_cnt.get()
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn cache_cap_partitioned_leaf_remap_and_match_full_abort() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session, _org_id, _db_id) = new_session().await?;

    // More distinct referenced keys than the 1024-entry dedup cache cap.
    run(
      &mut session,
      "CREATE TABLE cap_parent (id int4 PRIMARY KEY);
       INSERT INTO cap_parent SELECT g FROM generate_series(1, 1500) AS g;
       CREATE TABLE cap_child (id int4 PRIMARY KEY, pid int4);
       INSERT INTO cap_child SELECT g, g FROM generate_series(1, 1500) AS g;",
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE cap_child ADD CONSTRAINT fk_cap
         FOREIGN KEY (pid) REFERENCES cap_parent (id)",
    )
    .await?;
    let cap_cnt = run(&mut session, "SELECT count(*) FROM cap_child").await?;
    assert_eq!(cell(&cap_cnt, 0, 0), "1500");

    // Partitioned child validation must remap FK columns onto each leaf.
    run(
      &mut session,
      "CREATE TABLE p_leaf_parent (id int4 PRIMARY KEY);
       INSERT INTO p_leaf_parent VALUES (1), (2);
       CREATE TABLE p_leaf_child (id int4, pid int4) PARTITION BY RANGE (id);
       CREATE TABLE p_leaf_child_0 PARTITION OF p_leaf_child
         FOR VALUES FROM (0) TO (100);
       CREATE TABLE p_leaf_child_1 PARTITION OF p_leaf_child
         FOR VALUES FROM (100) TO (200);
       INSERT INTO p_leaf_child
         SELECT g, CASE WHEN g = 150 THEN 999 WHEN g < 100 THEN 1 ELSE 2 END
         FROM generate_series(1, 180) AS g;",
    )
    .await?;
    let leaf_err = run_err(
      &mut session,
      "ALTER TABLE p_leaf_child ADD CONSTRAINT fk_leaf
         FOREIGN KEY (pid) REFERENCES p_leaf_parent (id)",
    )
    .await?;
    assert_eq!(leaf_err.sqlstate, "23503");
    run(
      &mut session,
      "UPDATE p_leaf_child SET pid = 2 WHERE id = 150",
    )
    .await?;
    run(
      &mut session,
      "ALTER TABLE p_leaf_child ADD CONSTRAINT fk_leaf
         FOREIGN KEY (pid) REFERENCES p_leaf_parent (id)",
    )
    .await?;
    let leaf_flag = run(
      &mut session,
      "SELECT convalidated FROM pg_constraint
       WHERE conrelid = 'p_leaf_child_1'::regclass AND conname = 'fk_leaf'",
    )
    .await?;
    assert_eq!(cell(&leaf_flag, 0, 0), "t");

    // MATCH FULL mixed NULL on the first page aborts before later pages.
    let (_instance, mut probe_session, metric) = setup_probe().await?;
    run(
      &mut probe_session,
      "CREATE TABLE mf_parent (a int4, b int4, PRIMARY KEY (a, b));
       INSERT INTO mf_parent VALUES (1, 1);
       CREATE TABLE mf_child (id int4 PRIMARY KEY, a int4, b int4);
       INSERT INTO mf_child
         SELECT g, 1, CASE WHEN g = 1 THEN NULL ELSE 1 END
         FROM generate_series(1, 1200) AS g;",
    )
    .await?;
    metric.reset();
    let mf_err = run_err(
      &mut probe_session,
      "ALTER TABLE mf_child ADD CONSTRAINT fk_mf
         FOREIGN KEY (a, b) REFERENCES mf_parent (a, b) MATCH FULL",
    )
    .await?;
    assert_eq!(mf_err.sqlstate, "23503");
    // Catalog reads do not consume a page of child rows.
    assert_eq!(metric.base_scan_cnt.get(), 1);
    assert_bounded_scan(&metric);
    let mf_cnt = run(
      &mut probe_session,
      "SELECT count(*) FROM pg_constraint
       WHERE conrelid = 'mf_child'::regclass AND conname = 'fk_mf'",
    )
    .await?;
    assert_eq!(cell(&mf_cnt, 0, 0), "0");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
