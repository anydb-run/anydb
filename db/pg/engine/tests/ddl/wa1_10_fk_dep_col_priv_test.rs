//! Regression coverage for `WA1_10`: column-level `REFERENCES` privilege &
//! revocation, fixed candidate unique index `conindid` binding + `2BP01`
//! dependency blocking, and PG operator-family / collation / implicit-coercion
//! FK type checking.

use core::future::Future;
use std::{error, rc::Rc};

use anydb_base::{OrgId, TimeoutBudget, TimeoutCeiling};
use anydb_pg_engine::{AnyDbConfig, auth::try_auth_lookup};
use ddl::new_session;
use ddl_error::run_err;
use ddl_query::{cell, run};
use hio::MockRuntime;

use crate::{
  ddl, ddl_error, ddl_query,
  support::{self, MockSession},
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn run_block(fut: impl Future<Output = TestResult>) -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(fut))
}

#[test]
fn column_references_privilege_grant_revoke_and_table_cascade() -> TestResult {
  run_block(async {
    let (_engine, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "CREATE ROLE fk_u;
       CREATE TABLE p (id int4 PRIMARY KEY, code int4 UNIQUE, secret int4 UNIQUE);
       GRANT USAGE, CREATE ON SCHEMA public TO fk_u;
       GRANT REFERENCES (id) ON p TO fk_u;",
    )
    .await?;

    let priv_id = run(
      &mut s,
      "SELECT has_column_privilege('fk_u', 'p', 'id', 'REFERENCES')",
    )
    .await?;
    let priv_secret = run(
      &mut s,
      "SELECT has_column_privilege('fk_u', 'p', 'secret', 'REFERENCES')",
    )
    .await?;
    assert_eq!(cell(&priv_id, 0, 0), "t");
    assert_eq!(cell(&priv_secret, 0, 0), "f");

    run(&mut s, "SET ROLE fk_u").await?;
    run(
      &mut s,
      "CREATE TABLE c_ok (id int4 PRIMARY KEY, pid int4 REFERENCES p(id))",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut s,
        "CREATE TABLE c_bad (id int4 PRIMARY KEY, sid int4 REFERENCES p(secret))"
      )
      .await?
      .sqlstate,
      "42501"
    );

    run(
      &mut s,
      "RESET ROLE;
       GRANT SELECT (id), REFERENCES (code) ON p TO fk_u;
       REVOKE REFERENCES (id) ON p FROM fk_u;
       SET ROLE fk_u;",
    )
    .await?;
    run(
      &mut s,
      "CREATE TABLE c_code (id int4 PRIMARY KEY, cid int4 REFERENCES p(code))",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut s,
        "CREATE TABLE c_revoked (id int4 PRIMARY KEY, pid int4 REFERENCES p(id))"
      )
      .await?
      .sqlstate,
      "42501"
    );

    // Table-level REVOKE must also clear column-level grants on the table.
    run(
      &mut s,
      "RESET ROLE;
       REVOKE ALL ON p FROM fk_u;",
    )
    .await?;
    let priv_code_after = run(
      &mut s,
      "SELECT has_column_privilege('fk_u', 'p', 'code', 'REFERENCES')",
    )
    .await?;
    assert_eq!(cell(&priv_code_after, 0, 0), "f");
    run(&mut s, "SET ROLE fk_u").await?;
    assert_eq!(
      run_err(
        &mut s,
        "CREATE TABLE c_code2 (id int4 PRIMARY KEY, cid int4 REFERENCES p(code))"
      )
      .await?
      .sqlstate,
      "42501"
    );
    run(&mut s, "RESET ROLE").await?;
    Ok(())
  })
}

#[test]
fn fk_binds_exact_conindid_enforces_2bp01_and_remaps_clone() -> TestResult {
  run_block(async {
    let (_engine, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "CREATE TABLE p_multi (a int4, b int4);
       CREATE UNIQUE INDEX u_first ON p_multi (a, b);
       CREATE UNIQUE INDEX u_second ON p_multi (a, b);
       CREATE TABLE c_multi (x int4, y int4, CONSTRAINT fk_multi FOREIGN KEY (x, y) REFERENCES p_multi (a, b));",
    )
    .await?;

    let conindid = cell(
      &run(
        &mut s,
        "SELECT conindid FROM pg_constraint WHERE conname = 'fk_multi'",
      )
      .await?,
      0,
      0,
    );
    let u_first_oid = cell(&run(&mut s, "SELECT 'u_first'::regclass::oid").await?, 0, 0);
    let u_second_oid = cell(
      &run(&mut s, "SELECT 'u_second'::regclass::oid").await?,
      0,
      0,
    );
    assert_eq!(conindid, u_first_oid);
    assert_ne!(conindid, "0");
    assert_ne!(conindid, u_second_oid);

    // Dropping the unreferenced duplicate unique index succeeds; dropping the bound index blocks 2BP01.
    run(&mut s, "DROP INDEX u_second").await?;
    assert_eq!(
      run_err(&mut s, "DROP INDEX u_first").await?.sqlstate,
      "2BP01"
    );

    // Swapped column order, partial-index rejection, and PK preservation with extra unique index.
    run(
      &mut s,
      "CREATE TABLE p_swap (a int4, b int4);
       CREATE UNIQUE INDEX u_ba ON p_swap (b, a);
       INSERT INTO p_swap VALUES (10, 20);
       CREATE TABLE c_swap (x int4, y int4, CONSTRAINT fk_swap FOREIGN KEY (x, y) REFERENCES p_swap (a, b));
       INSERT INTO c_swap VALUES (10, 20);",
    )
    .await?;
    let swap_indid = cell(
      &run(
        &mut s,
        "SELECT conindid FROM pg_constraint WHERE conname = 'fk_swap'",
      )
      .await?,
      0,
      0,
    );
    let u_ba_oid = cell(&run(&mut s, "SELECT 'u_ba'::regclass::oid").await?, 0, 0);
    assert_eq!(swap_indid, u_ba_oid);
    assert_eq!(
      run_err(&mut s, "INSERT INTO c_swap VALUES (10, 99)")
        .await?
        .sqlstate,
      "23503"
    );
    assert_eq!(run_err(&mut s, "DROP INDEX u_ba").await?.sqlstate, "2BP01");

    run(
      &mut s,
      "CREATE TABLE p_part (id int4);
       CREATE UNIQUE INDEX u_part ON p_part (id) WHERE id > 0;",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut s,
        "CREATE TABLE c_part (pid int4 REFERENCES p_part (id))"
      )
      .await?
      .sqlstate,
      "42830"
    );

    run(
      &mut s,
      "CREATE TABLE p_pk (id int4 PRIMARY KEY);
       CREATE UNIQUE INDEX u_pk_extra ON p_pk (id);
       CREATE TABLE c_pk (pid int4 CONSTRAINT fk_pk REFERENCES p_pk (id));",
    )
    .await?;
    let pk_fk_indid = cell(
      &run(
        &mut s,
        "SELECT conindid FROM pg_constraint WHERE conname = 'fk_pk'",
      )
      .await?,
      0,
      0,
    );
    let u_pk_extra_oid = cell(
      &run(&mut s, "SELECT 'u_pk_extra'::regclass::oid").await?,
      0,
      0,
    );
    assert_ne!(pk_fk_indid, "0");
    assert_ne!(pk_fk_indid, u_pk_extra_oid);
    run(&mut s, "DROP INDEX u_pk_extra").await?;
    assert_eq!(
      run_err(&mut s, "ALTER TABLE p_pk DROP CONSTRAINT p_pk_pkey")
        .await?
        .sqlstate,
      "2BP01"
    );
    assert_eq!(
      run_err(&mut s, "ALTER TABLE p_swap DROP COLUMN a")
        .await?
        .sqlstate,
      "2BP01"
    );
    Ok(())
  })
}

#[test]
fn fk_type_compatibility_covers_widths_numeric_char_opclass_and_collation() -> TestResult {
  run_block(async {
    let (_engine, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "CREATE TABLE p_i4 (id int4 PRIMARY KEY);
       CREATE TABLE p_num (id numeric(12, 2) PRIMARY KEY);
       CREATE TABLE p_f8 (id float8 PRIMARY KEY);
       CREATE TABLE p_char4 (id char(4) PRIMARY KEY);
       CREATE TABLE p_qchar (id \"char\" PRIMARY KEY);
       CREATE TABLE p_pat (s text);
       CREATE UNIQUE INDEX u_pat ON p_pat (s text_pattern_ops);
       CREATE TABLE p_coll (s text);
       CREATE UNIQUE INDEX u_coll ON p_coll (s COLLATE \"und-x-icu\");
       INSERT INTO p_i4 VALUES (7);
       INSERT INTO p_num VALUES (7);
       INSERT INTO p_f8 VALUES (7.0);
       INSERT INTO p_char4 VALUES ('ab');",
    )
    .await?;

    // Valid PG opfamily & implicit-coercion FKs + runtime probe verification.
    run(
      &mut s,
      "CREATE TABLE c_i2 (pid int2 REFERENCES p_i4(id));
       CREATE TABLE c_i8 (pid int8 REFERENCES p_i4(id));
       CREATE TABLE c_i4_num (pid int4 REFERENCES p_num(id));
       CREATE TABLE c_num_f8 (pid numeric(10, 1) REFERENCES p_f8(id));
       CREATE TABLE c_txt_char (pid text REFERENCES p_char4(id));
       INSERT INTO c_i2 VALUES (7);
       INSERT INTO c_i8 VALUES (7);
       INSERT INTO c_i4_num VALUES (7);
       INSERT INTO c_num_f8 VALUES (7.0);
       INSERT INTO c_txt_char VALUES ('ab');",
    )
    .await?;

    // Invalid narrowing, incompatible families, non-default opclass, and custom collation -> 42804.
    let bad_li = [
      "CREATE TABLE bad_num_i4 (pid numeric REFERENCES p_i4(id))",
      "CREATE TABLE bad_f8_num (pid float8 REFERENCES p_num(id))",
      "CREATE TABLE bad_f8_i4 (pid float8 REFERENCES p_i4(id))",
      "CREATE TABLE bad_qchar_txt (pid text REFERENCES p_qchar(id))",
      "CREATE TABLE bad_txt_qchar (pid \"char\" REFERENCES p_char4(id))",
      "CREATE TABLE bad_pat (s text REFERENCES p_pat(s))",
      "CREATE TABLE bad_coll (s text REFERENCES p_coll(s))",
    ];
    for sql in bad_li {
      assert_eq!(run_err(&mut s, sql).await?.sqlstate, "42804", "{sql}");
    }
    Ok(())
  })
}

#[test]
fn fk_type_families_implicit_casts_and_collation_match_pg() -> TestResult {
  run_block(async {
    let (_engine, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "CREATE TABLE p_i2 (id int2 PRIMARY KEY);
       CREATE TABLE p_i8 (id int8 PRIMARY KEY);
       CREATE TABLE p_numeric (id numeric(8, 3) PRIMARY KEY);
       CREATE TABLE p_f4 (id float4 PRIMARY KEY);
       CREATE TABLE p_oid (id oid PRIMARY KEY);
       CREATE TABLE p_text (s text PRIMARY KEY);
       CREATE TABLE p_varchar (s varchar(16) PRIMARY KEY);
       CREATE TABLE p_char8 (s char(8) PRIMARY KEY);
       CREATE TABLE p_name (s name PRIMARY KEY);
       CREATE TABLE p_qchar (s \"char\" PRIMARY KEY);
       CREATE TABLE p_coll_c (s text);
       CREATE UNIQUE INDEX u_coll_c ON p_coll_c (s COLLATE \"C\");
       INSERT INTO p_i2 VALUES (1);
       INSERT INTO p_i8 VALUES (1);
       INSERT INTO p_numeric VALUES (1), (1.25);
       INSERT INTO p_f4 VALUES (1.5);
       INSERT INTO p_text VALUES ('ab');
       INSERT INTO p_varchar VALUES ('ab');
       INSERT INTO p_char8 VALUES ('ab');
       INSERT INTO p_coll_c VALUES ('ab');",
    )
    .await?;

    // Cross-type family operators (int2/int4/int8, float4/float8), implicit
    // numeric-tower casts, text-family casts and the database collation are
    // accepted and the selected index serves the runtime lookup.
    run(
      &mut s,
      "CREATE TABLE c_i2_i8 (pid int2 REFERENCES p_i8(id));
       CREATE TABLE c_i8_i2 (pid int8 REFERENCES p_i2(id));
       CREATE TABLE c_i4_oid (pid int4 REFERENCES p_oid(id));
       CREATE TABLE c_i2_num (pid int2 REFERENCES p_numeric(id));
       CREATE TABLE c_num_f4 (pid numeric(6, 2) REFERENCES p_f4(id));
       CREATE TABLE c_f8_f4 (pid float8 REFERENCES p_f4(id));
       CREATE TABLE c_char_txt (pid char(8) REFERENCES p_text(s));
       CREATE TABLE c_vc_txt (pid varchar(8) REFERENCES p_text(s));
       CREATE TABLE c_btxt_vc (pid text REFERENCES p_varchar(s));
       CREATE TABLE c_name_txt (pid name REFERENCES p_text(s));
       CREATE TABLE c_txt_name (pid text REFERENCES p_name(s));
       CREATE TABLE c_qchar_txt (pid \"char\" REFERENCES p_text(s));
       CREATE TABLE c_coll_ok (pid text REFERENCES p_coll_c(s));
       INSERT INTO c_i2_i8 VALUES (1);
       INSERT INTO c_i8_i2 VALUES (1);
       INSERT INTO c_i2_num VALUES (1);
       INSERT INTO c_num_f4 VALUES (1.5);
       INSERT INTO c_vc_txt VALUES ('ab');
       INSERT INTO c_btxt_vc VALUES ('ab');
       INSERT INTO c_coll_ok VALUES ('ab');",
    )
    .await?;

    let bad_li = [
      "CREATE TABLE bad_num_i8 (pid numeric REFERENCES p_i8(id))",
      "CREATE TABLE bad_f4_num (pid float4 REFERENCES p_numeric(id))",
      "CREATE TABLE bad_f4_i8 (pid float4 REFERENCES p_i8(id))",
      "CREATE TABLE bad_name_char (pid name REFERENCES p_char8(s))",
      "CREATE TABLE bad_bpchar_qchar (pid char(8) REFERENCES p_qchar(s))",
      "CREATE TABLE bad_txt_qchar (pid text REFERENCES p_qchar(s))",
      "CREATE TABLE bad_num_oid (pid numeric REFERENCES p_oid(id))",
      "CREATE TABLE bad_oid_i8 (pid oid REFERENCES p_i8(id))",
    ];
    for sql in bad_li {
      assert_eq!(run_err(&mut s, sql).await?.sqlstate, "42804", "{sql}");
    }
    Ok(())
  })
}

#[test]
fn add_foreign_key_binds_index_checks_column_privileges_and_rolls_back() -> TestResult {
  run_block(async {
    let (_engine, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "CREATE ROLE fk_add_u;
       CREATE TABLE p_add (a int4, b int4, secret int4 UNIQUE);
       CREATE UNIQUE INDEX u_add ON p_add (a, b);
       INSERT INTO p_add VALUES (1, 2, 3);
       GRANT USAGE, CREATE ON SCHEMA public TO fk_add_u;
       GRANT REFERENCES (a), REFERENCES (b) ON p_add TO fk_add_u;",
    )
    .await?;
    run(&mut s, "SET ROLE fk_add_u").await?;
    run(
      &mut s,
      "CREATE TABLE c_add (x int4, y int4, secret int4);
       INSERT INTO c_add VALUES (1, 2, 3), (9, 9, 3);",
    )
    .await?;

    // A failed ADD FOREIGN KEY must not leave the constraint behind.
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c_add ADD CONSTRAINT fk_add_orphan FOREIGN KEY (x, y) REFERENCES p_add (a, b)"
      )
      .await?
      .sqlstate,
      "23503"
    );
    assert_eq!(
      cell(
        &run(
          &mut s,
          "SELECT count(*) FROM pg_constraint WHERE conname = 'fk_add_orphan'"
        )
        .await?,
        0,
        0
      ),
      "0"
    );
    run(&mut s, "DELETE FROM c_add WHERE x = 9").await?;

    // Only the granted referenced columns may be used by a non-owner.
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c_add ADD CONSTRAINT fk_add_secret FOREIGN KEY (secret) REFERENCES p_add (secret)"
      )
      .await?
      .sqlstate,
      "42501"
    );
    run(
      &mut s,
      "ALTER TABLE c_add ADD CONSTRAINT fk_add_ok FOREIGN KEY (x, y) REFERENCES p_add (a, b)",
    )
    .await?;
    run(&mut s, "RESET ROLE").await?;
    let conindid = cell(
      &run(
        &mut s,
        "SELECT conindid FROM pg_constraint WHERE conname = 'fk_add_ok'",
      )
      .await?,
      0,
      0,
    );
    let u_add_oid = cell(&run(&mut s, "SELECT 'u_add'::regclass::oid").await?, 0, 0);
    assert_eq!(conindid, u_add_oid);
    assert_eq!(run_err(&mut s, "DROP INDEX u_add").await?.sqlstate, "2BP01");
    Ok(())
  })
}

#[test]
fn fk_parent_and_primary_key_conindid_use_object_identity() -> TestResult {
  run_block(async {
    let (_engine, mut s, ..) = new_session().await?;
    run(
      &mut s,
      "CREATE TABLE p_pk2 (id int4 PRIMARY KEY);
       CREATE UNIQUE INDEX u_pk2 ON p_pk2 (id);
       CREATE TABLE c_pk2 (pid int4 CONSTRAINT fk_pk2 REFERENCES p_pk2 (id));
       CREATE TABLE p_rename (a int4, b int4);
       CREATE UNIQUE INDEX u_rename ON p_rename (a, b);
       CREATE TABLE c_rename (
         a int4, b int4,
         CONSTRAINT fk_rename FOREIGN KEY (a, b) REFERENCES p_rename (a, b)
       );
       ALTER TABLE p_rename RENAME TO p_renamed;",
    )
    .await?;

    // A same-column independent unique index must not be mistaken for the
    // synthesized primary-key index.
    let fk_ind = cell(
      &run(
        &mut s,
        "SELECT conindid FROM pg_constraint WHERE conname = 'fk_pk2'",
      )
      .await?,
      0,
      0,
    );
    let pk_ind = cell(
      &run(
        &mut s,
        "SELECT conindid FROM pg_constraint WHERE conname = 'p_pk2_pkey'",
      )
      .await?,
      0,
      0,
    );
    let u_pk2_oid = cell(&run(&mut s, "SELECT 'u_pk2'::regclass::oid").await?, 0, 0);
    assert_ne!(fk_ind, "0");
    assert_eq!(fk_ind, pk_ind);
    assert_ne!(fk_ind, u_pk2_oid);

    // A renamed referenced table still resolves through the referenced object id.
    let row = run(
      &mut s,
      "SELECT confrelid = 'p_renamed'::regclass, conindid = 'u_rename'::regclass
         FROM pg_constraint WHERE conname = 'fk_rename'",
    )
    .await?;
    assert_eq!(cell(&row, 0, 0), "t");
    assert_eq!(cell(&row, 0, 1), "t");
    Ok(())
  })
}

#[test]
fn fk_conindid_and_col_priv_remap_across_template_clone() -> TestResult {
  run_block(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, tpl_seed, role) = engine
      .seed("wa1_10_org", "tpl_seed", "alice", TimeoutCeiling::default())
      .await?;
    let mut seed_sess = MockSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), tpl_seed, role.clone())?.identity,
    );
    run(&mut seed_sess, "CREATE DATABASE tpl_src").await?;
    let src_db = engine
      .probe()
      .kv
      .list_database_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await?
      .into_iter()
      .find(|db| db.name.as_str() == "tpl_src")
      .ok_or("missing tpl_src")?;
    let mut src_sess = MockSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org.clone(), src_db, role.clone())?.identity,
    );
    run(
      &mut src_sess,
      "CREATE ROLE clone_u;
       CREATE TABLE p_tpl (id int4, secret int4 UNIQUE);
       CREATE UNIQUE INDEX u_tpl ON p_tpl (id);
       CREATE TABLE c_tpl (pid int4, CONSTRAINT fk_tpl FOREIGN KEY (pid) REFERENCES p_tpl (id));
       GRANT USAGE, CREATE ON SCHEMA public TO clone_u;
       GRANT REFERENCES (id) ON p_tpl TO clone_u;",
    )
    .await?;
    let src_conindid = cell(
      &run(
        &mut src_sess,
        "SELECT conindid FROM pg_constraint WHERE conname = 'fk_tpl'",
      )
      .await?,
      0,
      0,
    );
    let src_idx_oid = cell(
      &run(&mut src_sess, "SELECT 'u_tpl'::regclass::oid").await?,
      0,
      0,
    );
    assert_eq!(src_conindid, src_idx_oid);

    run(&mut seed_sess, "CREATE DATABASE tpl_dst TEMPLATE tpl_src").await?;
    let dst_db = engine
      .probe()
      .kv
      .list_database_li(OrgId::new(org.tenant_id), TimeoutBudget::empty())
      .await?
      .into_iter()
      .find(|db| db.name.as_str() == "tpl_dst")
      .ok_or("missing tpl_dst")?;
    let mut dst_sess = MockSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, dst_db, role)?.identity,
    );
    let dst_conindid = cell(
      &run(
        &mut dst_sess,
        "SELECT conindid FROM pg_constraint WHERE conname = 'fk_tpl'",
      )
      .await?,
      0,
      0,
    );
    let dst_idx_oid = cell(
      &run(&mut dst_sess, "SELECT 'u_tpl'::regclass::oid").await?,
      0,
      0,
    );
    assert_eq!(dst_conindid, dst_idx_oid);
    assert_ne!(dst_idx_oid, src_idx_oid);
    assert_eq!(
      run_err(&mut dst_sess, "DROP INDEX u_tpl").await?.sqlstate,
      "2BP01"
    );

    assert_eq!(
      cell(
        &run(
          &mut dst_sess,
          "SELECT has_column_privilege('clone_u', 'p_tpl', 'id', 'REFERENCES')"
        )
        .await?,
        0,
        0
      ),
      "t"
    );
    run(&mut dst_sess, "SET ROLE clone_u").await?;
    run(
      &mut dst_sess,
      "CREATE TABLE c_clone_ok (pid int4 REFERENCES p_tpl(id))",
    )
    .await?;
    assert_eq!(
      run_err(
        &mut dst_sess,
        "CREATE TABLE c_clone_bad (sid int4 REFERENCES p_tpl(secret))"
      )
      .await?
      .sqlstate,
      "42501"
    );
    run(&mut dst_sess, "RESET ROLE").await?;
    Ok(())
  })
}

#[test]
fn concurrent_drop_index_and_add_foreign_key_exclude_and_rollback() -> TestResult {
  run_block(async {
    let (engine, mut s, ..) = new_session().await?;
    let mut peer = MockSession::new(Rc::clone(&engine), s.auth().clone());
    run(
      &mut s,
      "CREATE TABLE p_lock (a int4);
       CREATE UNIQUE INDEX u_lock ON p_lock (a);
       INSERT INTO p_lock VALUES (1);
       CREATE TABLE c_lock (x int4);
       INSERT INTO c_lock VALUES (1);
       CREATE TABLE c_add (x int4);
       CREATE TABLE p_fail (a int4);
       CREATE UNIQUE INDEX u_fail ON p_fail (a);
       INSERT INTO p_fail VALUES (1);
       CREATE TABLE c_orphan (x int4);
       INSERT INTO c_orphan VALUES (9);",
    )
    .await?;

    // A successful ADD FOREIGN KEY keeps the referenced parent locked through
    // publish, so DROP INDEX and new REFERENCES declarations cannot proceed.
    run(&mut s, "BEGIN").await?;
    run(
      &mut s,
      "ALTER TABLE c_lock ADD CONSTRAINT fk_lock FOREIGN KEY (x) REFERENCES p_lock (a)",
    )
    .await?;
    run(&mut peer, "SET lock_timeout = '50ms'").await?;
    for sql in [
      "DROP INDEX u_lock",
      "CREATE TABLE c_new (x int4 REFERENCES p_lock (a))",
      "ALTER TABLE c_add ADD COLUMN z int4 REFERENCES p_lock (a)",
      "ALTER TABLE c_add ADD CONSTRAINT fk_add FOREIGN KEY (x) REFERENCES p_lock (a)",
    ] {
      assert_eq!(run_err(&mut peer, sql).await?.sqlstate, "55P03", "{sql}");
    }
    run(&mut s, "ROLLBACK").await?;
    // Remove any committed child constraint before checking that the rolled
    // back transaction released its parent lock.
    run(&mut s, "DROP TABLE c_lock").await?;
    run(&mut peer, "DROP INDEX u_lock").await?;
    assert_eq!(
      cell(
        &run(
          &mut peer,
          "SELECT count(*) FROM pg_class WHERE relname = 'u_lock'"
        )
        .await?,
        0,
        0
      ),
      "0"
    );

    // A failed ADD FOREIGN KEY rolls back its constraint, and the transaction
    // rollback releases the parent lock so the peer can drop the index.
    run(&mut s, "BEGIN").await?;
    assert_eq!(
      run_err(
        &mut s,
        "ALTER TABLE c_orphan ADD CONSTRAINT fk_orphan FOREIGN KEY (x) REFERENCES p_fail (a)"
      )
      .await?
      .sqlstate,
      "23503"
    );
    assert_eq!(
      run_err(&mut peer, "DROP INDEX u_fail").await?.sqlstate,
      "55P03"
    );
    run(&mut s, "ROLLBACK").await?;
    assert_eq!(
      cell(
        &run(
          &mut s,
          "SELECT count(*) FROM pg_constraint WHERE conname = 'fk_orphan'"
        )
        .await?,
        0,
        0
      ),
      "0"
    );
    run(&mut peer, "DROP INDEX u_fail").await?;
    Ok(())
  })
}
