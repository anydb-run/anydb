//! Regression coverage for `WA1_02`:
//! - self-referencing FK `UPDATE` changing PK/UNIQUE key + FK simultaneously
//! - dual-path `FkRefCache` invalidation across partitioned parent and leaf
//! - fail-closed `FkRefCache::rollback_to` when savepoint marks are cleared by DDL

use std::error;

use hio::MockRuntime;

use crate::{
  fk_probe::setup_probe,
  outcome::row_li,
  simple::{exec, try_exec},
};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn wa1_02_self_fk_update_pk_and_fk_handles_self_vs_independent_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut sess, _metric) = setup_probe().await?;
    exec(
      &mut sess,
      "CREATE TABLE emp (
         id int8 PRIMARY KEY,
         u int8 UNIQUE,
         mgr int8 REFERENCES emp(id) ON UPDATE RESTRICT ON DELETE RESTRICT
       );
       INSERT INTO emp VALUES (1, 10, 1);",
    )
    .await?;

    // Simultaneous PK + FK update of a self-referencing row must exclude its
    // own stale physical row handle instead of failing with a false 23503.
    exec(&mut sess, "UPDATE emp SET id = 2, mgr = 2 WHERE id = 1;").await?;
    let row = exec(&mut sess, "SELECT id, mgr FROM emp ORDER BY id;").await?;
    assert_eq!(row_li(&row), [["2", "2"]]);

    // Re-keying while clearing the self-FK to NULL must also exclude self.
    exec(&mut sess, "UPDATE emp SET id = 3, mgr = NULL WHERE id = 2;").await?;

    // Re-keying while setting the FK to the vanishing old PK must fail with 23503.
    let self_orphan = try_exec(&mut sess, "UPDATE emp SET id = 4, mgr = 3 WHERE id = 3;")
      .await
      .expect_err("self-update pointing at vanishing old key must fail with 23503");
    assert_eq!(self_orphan.sqlstate, "23503");

    // Re-keying a self-referencing row without moving its FK away from the old PK
    // must still be rejected with 23503.
    exec(&mut sess, "UPDATE emp SET mgr = 3 WHERE id = 3;").await?;
    let keep_old_fk = try_exec(&mut sess, "UPDATE emp SET id = 4 WHERE id = 3;")
      .await
      .expect_err("re-keying while retaining old self-FK must fail with 23503");
    assert_eq!(keep_old_fk.sqlstate, "23503");

    // An independent child row referencing id=3 must block simultaneous PK+FK re-key.
    exec(&mut sess, "INSERT INTO emp VALUES (10, 100, 3);").await?;
    let blocked_by_child = try_exec(&mut sess, "UPDATE emp SET id = 4, mgr = 4 WHERE id = 3;")
      .await
      .expect_err("independent child row must block PK update with 23503");
    assert_eq!(blocked_by_child.sqlstate, "23503");

    // Self-delete is blocked by independent child (10) and succeeds once unreferenced.
    let del_blocked = try_exec(&mut sess, "DELETE FROM emp WHERE id = 3;")
      .await
      .expect_err("independent child row must block self-delete with 23503");
    assert_eq!(del_blocked.sqlstate, "23503");
    exec(&mut sess, "DELETE FROM emp WHERE id = 10;").await?;
    exec(&mut sess, "DELETE FROM emp WHERE id = 3;").await?;

    // Simultaneous UNIQUE parent key + FK update on a PK-bearing self-ref table.
    exec(
      &mut sess,
      "CREATE TABLE emp_u (
         id int8 PRIMARY KEY,
         code int8 UNIQUE,
         mgr_code int8 REFERENCES emp_u(code) ON UPDATE RESTRICT
       );
       INSERT INTO emp_u VALUES (1, 10, 10);
       UPDATE emp_u SET code = 20, mgr_code = 20 WHERE id = 1;",
    )
    .await?;
    let u_row = exec(&mut sess, "SELECT code, mgr_code FROM emp_u WHERE id = 1;").await?;
    assert_eq!(row_li(&u_row), [["20", "20"]]);
    Ok(())
  }))
}

#[test]
fn wa1_02_fk_cache_dual_path_invalidation_across_partition_parent_and_leaf() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut sess, metric) = setup_probe().await?;
    exec(
      &mut sess,
      "CREATE TABLE p (id int8 PRIMARY KEY, tag text) PARTITION BY RANGE (id);
       CREATE TABLE p_1 PARTITION OF p FOR VALUES FROM (0) TO (100);
       INSERT INTO p VALUES (1, 'a'), (2, 'b');
       CREATE TABLE c_parent (id int8 PRIMARY KEY, pid int8 REFERENCES p(id));
       CREATE TABLE c_leaf (id int8 PRIMARY KEY, pid int8 REFERENCES p_1(id));",
    )
    .await?;

    // 1. Mutating via parent `p` must invalidate leaf-keyed `c_leaf` cache too.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "INSERT INTO c_parent VALUES (1, 1);").await?;
    exec(&mut sess, "INSERT INTO c_leaf VALUES (1, 1);").await?;

    // Confirm warm cache hit reuses zero extra lock requests on second insert.
    let before_hit = metric.lock_req_cnt.get();
    exec(&mut sess, "INSERT INTO c_leaf VALUES (2, 1);").await?;
    assert_eq!(
      metric.lock_req_cnt.get().saturating_sub(before_hit),
      0,
      "warm leaf FK cache should avoid redundant KeyShare locks"
    );

    exec(&mut sess, "DELETE FROM c_parent WHERE id = 1;").await?;
    exec(&mut sess, "DELETE FROM c_leaf WHERE id IN (1, 2);").await?;
    exec(&mut sess, "DELETE FROM p WHERE id = 1;").await?;

    let leaf_after_parent_del = try_exec(&mut sess, "INSERT INTO c_leaf VALUES (3, 1);")
      .await
      .expect_err("parent delete must invalidate leaf-keyed FK cache");
    assert_eq!(leaf_after_parent_del.sqlstate, "23503");
    exec(&mut sess, "ROLLBACK;").await?;

    // 2. Mutating directly on leaf `p_1` must invalidate parent-keyed `c_parent` cache.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "INSERT INTO c_parent VALUES (10, 2);").await?;
    exec(&mut sess, "INSERT INTO c_leaf VALUES (10, 2);").await?;
    exec(&mut sess, "DELETE FROM c_parent WHERE id = 10;").await?;
    exec(&mut sess, "DELETE FROM c_leaf WHERE id = 10;").await?;
    exec(&mut sess, "DELETE FROM p_1 WHERE id = 2;").await?;

    let parent_after_leaf_del = try_exec(&mut sess, "INSERT INTO c_parent VALUES (11, 2);")
      .await
      .expect_err("leaf delete must invalidate parent-keyed FK cache");
    assert_eq!(parent_after_leaf_del.sqlstate, "23503");
    exec(&mut sess, "ROLLBACK;").await?;
    Ok(())
  }))
}

#[test]
fn wa1_02_savepoint_rollback_after_ddl_invalidates_fk_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_instance, mut sess, metric) = setup_probe().await?;
    exec(
      &mut sess,
      "CREATE TABLE sp_parent (id int8 PRIMARY KEY);
       CREATE TABLE sp_child (id int8 PRIMARY KEY, pid int8 REFERENCES sp_parent(id));
       INSERT INTO sp_parent VALUES (1);",
    )
    .await?;

    // 1. Savepoint mark wiped by in-transaction DDL must fail closed on rollback.
    exec(&mut sess, "BEGIN; SAVEPOINT sp1;").await?;
    exec(&mut sess, "CREATE TABLE sp_tmp (x int8);").await?;
    exec(&mut sess, "INSERT INTO sp_parent VALUES (99);").await?;
    exec(&mut sess, "INSERT INTO sp_child VALUES (1, 99);").await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp1;").await?;

    let after_ddl_sp = try_exec(&mut sess, "INSERT INTO sp_child VALUES (2, 99);")
      .await
      .expect_err("missing parent after DDL+savepoint rollback must fail with 23503");
    assert_eq!(after_ddl_sp.sqlstate, "23503");
    exec(&mut sess, "ROLLBACK;").await?;

    // 2. Normal savepoint rollback drops post-savepoint keys and preserves pre-savepoint keys.
    exec(&mut sess, "BEGIN;").await?;
    exec(&mut sess, "INSERT INTO sp_child VALUES (10, 1);").await?;
    exec(&mut sess, "SAVEPOINT sp2;").await?;
    exec(&mut sess, "INSERT INTO sp_parent VALUES (88);").await?;
    exec(&mut sess, "INSERT INTO sp_child VALUES (11, 88);").await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp2;").await?;

    let after_sp2 = try_exec(&mut sess, "INSERT INTO sp_child VALUES (12, 88);")
      .await
      .expect_err("rolled-back parent 88 must fail with 23503");
    assert_eq!(after_sp2.sqlstate, "23503");
    exec(&mut sess, "ROLLBACK TO SAVEPOINT sp2;").await?;

    // Pre-savepoint key `1` remains cached and valid without extra KeyShare lock RPCs.
    let before_pre_sp = metric.lock_req_cnt.get();
    exec(&mut sess, "INSERT INTO sp_child VALUES (13, 1);").await?;
    assert_eq!(
      metric.lock_req_cnt.get().saturating_sub(before_pre_sp),
      0,
      "pre-savepoint cached parent key 1 should remain hit"
    );
    exec(&mut sess, "COMMIT;").await?;
    Ok(())
  }))
}
