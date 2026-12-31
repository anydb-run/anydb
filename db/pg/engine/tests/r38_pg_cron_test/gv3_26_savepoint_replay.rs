//! GV3_26 regression tests: explicit SQL and PL savepoints keep `pg_cron`
//! replay savepoints balanced and clear cross-transaction replay state.

use super::*;

#[test]
fn gv3_26_cron_explicit_savepoints_clear_replay_state() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "gv3_26_cron_org",
        "gv3_26_cron_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)?.identity,
    );

    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "SAVEPOINT gv3_26_outer").await?;
    exec(
      &mut sess,
      "SELECT cron.schedule('gv3_26_keep', '*/5 * * * *', 'SELECT 1')",
    )
    .await?;
    exec(&mut sess, "SAVEPOINT gv3_26_inner").await?;
    exec(
      &mut sess,
      "SELECT cron.schedule('gv3_26_dropped', '*/5 * * * *', 'SELECT 2')",
    )
    .await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT gv3_26_inner").await?;
    exec(&mut sess, "RELEASE SAVEPOINT gv3_26_inner").await?;
    exec(&mut sess, "RELEASE SAVEPOINT gv3_26_outer").await?;
    exec(&mut sess, "COMMIT").await?;

    let kept = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname IN ('gv3_26_keep', 'gv3_26_dropped') ORDER BY jobname",
    )
    .await?;
    assert_eq!(kept.row_li.len(), 1);
    assert_eq!(cell(&kept, 0, 0), "gv3_26_keep");

    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "SAVEPOINT gv3_26_left_open").await?;
    exec(
      &mut sess,
      "SELECT cron.schedule('gv3_26_left_job', '*/5 * * * *', 'SELECT 3')",
    )
    .await?;
    exec(&mut sess, "COMMIT").await?;

    exec(&mut sess, "BEGIN").await?;
    exec(&mut sess, "SAVEPOINT gv3_26_after_reset").await?;
    exec(
      &mut sess,
      "SELECT cron.schedule('gv3_26_after_drop', '*/5 * * * *', 'SELECT 4')",
    )
    .await?;
    exec(&mut sess, "ROLLBACK TO SAVEPOINT gv3_26_after_reset").await?;
    exec(
      &mut sess,
      "SELECT cron.schedule('gv3_26_after_keep', '*/5 * * * *', 'SELECT 5')",
    )
    .await?;
    exec(&mut sess, "COMMIT").await?;

    let after = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname IN ('gv3_26_left_job', 'gv3_26_after_drop', 'gv3_26_after_keep') ORDER BY jobname",
    )
    .await?;
    assert_eq!(after.row_li.len(), 2);
    assert_eq!(cell(&after, 0, 0), "gv3_26_after_keep");
    assert_eq!(cell(&after, 1, 0), "gv3_26_left_job");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv3_26_cron_pl_nested_savepoints_commit_and_rollback_reset() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, db, role) = engine
      .seed(
        "gv3_26_pl_org",
        "gv3_26_pl_db",
        "alice",
        TimeoutCeiling::default(),
      )
      .await?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, role)?.identity,
    );

    exec(
      &mut sess,
      "CREATE PROCEDURE p_gv3_26_cron_commit() LANGUAGE plpgsql AS $$
       BEGIN
         PERFORM cron.schedule('gv3_26_pl_keep', '*/5 * * * *', 'SELECT 1');
         BEGIN
           PERFORM cron.schedule('gv3_26_pl_rb', '*/5 * * * *', 'SELECT 2');
           RAISE EXCEPTION 'gv3_26_inner_abort';
         EXCEPTION WHEN OTHERS THEN
           NULL;
         END;
         COMMIT;
         PERFORM cron.schedule('gv3_26_pl_after_commit', '*/5 * * * *', 'SELECT 3');
         COMMIT;
       END;
       $$;",
    )
    .await?;
    exec(&mut sess, "CALL p_gv3_26_cron_commit()").await?;

    let committed = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname IN ('gv3_26_pl_keep', 'gv3_26_pl_rb', 'gv3_26_pl_after_commit') ORDER BY jobname",
    )
    .await?;
    assert_eq!(committed.row_li.len(), 2);
    assert_eq!(cell(&committed, 0, 0), "gv3_26_pl_after_commit");
    assert_eq!(cell(&committed, 1, 0), "gv3_26_pl_keep");

    exec(
      &mut sess,
      "CREATE PROCEDURE p_gv3_26_cron_rollback() LANGUAGE plpgsql AS $$
       BEGIN
         PERFORM cron.schedule('gv3_26_pl_rb_keep', '*/5 * * * *', 'SELECT 4');
         COMMIT;
         PERFORM cron.schedule('gv3_26_pl_rb_drop', '*/5 * * * *', 'SELECT 5');
         ROLLBACK;
         PERFORM cron.schedule('gv3_26_pl_rb_after', '*/5 * * * *', 'SELECT 6');
         COMMIT;
       END;
       $$;",
    )
    .await?;
    exec(&mut sess, "CALL p_gv3_26_cron_rollback()").await?;

    let rolled = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname IN ('gv3_26_pl_rb_keep', 'gv3_26_pl_rb_drop', 'gv3_26_pl_rb_after') ORDER BY jobname",
    )
    .await?;
    assert_eq!(rolled.row_li.len(), 2);
    assert_eq!(cell(&rolled, 0, 0), "gv3_26_pl_rb_after");
    assert_eq!(cell(&rolled, 1, 0), "gv3_26_pl_rb_keep");

    exec(
      &mut sess,
      "SELECT cron.schedule('gv3_26_pl_post', '*/5 * * * *', 'SELECT 7')",
    )
    .await?;
    let post = exec(
      &mut sess,
      "SELECT jobname FROM cron.job WHERE jobname = 'gv3_26_pl_post'",
    )
    .await?;
    assert_eq!(post.row_li.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
