//! ST1_27 post-commit flush failure tests.

use anydb_base::TimeoutBudget;
use anydb_pg_proto::TransactionStatus;
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::*;
use crate::worker::on_worker;

#[test]
fn st1_27_explicit_commit_post_commit_hnsw_flush_failure() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut fx = mock_fx("st1_27_explicit").await?;
      fx.exec("CREATE EXTENSION IF NOT EXISTS vector").await?;
      fx.exec("CREATE TABLE p_explicit (id int PRIMARY KEY)")
        .await?;
      fx.exec(
        "CREATE TABLE t_explicit (id int PRIMARY KEY, pid int REFERENCES p_explicit(id) \
         ON UPDATE CASCADE, emb vector(3))",
      )
      .await?;
      fx.exec("CREATE INDEX t_explicit_hnsw ON t_explicit USING hnsw (emb vector_l2_ops)")
        .await?;
      let spec = index_spec(&mut fx.session, "t_explicit", "t_explicit_hnsw", "i").await?;
      fx.exec("INSERT INTO p_explicit VALUES (5)").await?;
      fx.exec("INSERT INTO t_explicit VALUES (5, 5, '[1,1,1]')")
        .await?;
      let mut listener = fx.new_session();
      run_sql(&mut listener, "LISTEN st1_27_explicit").await?;
      let forged_key = fx.forge_existing_node(&spec, 5).await?;
      fx.exec("BEGIN").await?;
      fx.exec("UPDATE p_explicit SET id = 50 WHERE id = 5")
        .await?;
      fx.exec("SELECT pg_advisory_xact_lock(2701)").await?;
      fx.exec("LOCK TABLE t_explicit IN ACCESS EXCLUSIVE MODE")
        .await?;
      fx.exec("NOTIFY st1_27_explicit, 'kept'").await?;
      let err = fx
        .session
        .execute_simple(
          "COMMIT",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("the forged mapping must fail the flush");
      assert_eq!(err.sqlstate, "XX000");
      assert_eq!(fx.session.txn_status(), TransactionStatus::Idle);
      let mut bystander = fx.new_session();
      assert_eq!(
        scalar_text(
          &mut bystander,
          "SELECT count(*) FROM t_explicit WHERE id = 5 AND pid = 50"
        )
        .await?,
        "1"
      );
      assert_eq!(
        take_notifies(&mut listener),
        vec![(String::from("st1_27_explicit"), String::from("kept"))]
      );
      assert!(take_notifies(&mut listener).is_empty());
      fx.assert_locks_free("t_explicit", 2701).await?;
      assert_eq!(fx.intent_pair_li().await?.len(), 1);
      fx.recover("t_explicit", &spec, forged_key, 5, vec![1.0, 1.0, 1.0])
        .await?;
      Ok::<(), TestError>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn st1_27_autocommit_post_commit_hnsw_flush_failure() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut fx = mock_fx("st1_27_auto").await?;
      let spec = fx.vector_table("t_auto").await?;
      fx.exec(
        "CREATE FUNCTION st1_27_auto_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
           BEGIN PERFORM pg_notify('st1_27_auto', 'kept'); \
           PERFORM pg_advisory_xact_lock(2702); RETURN NEW; END $$",
      )
      .await?;
      fx.exec(
        "CREATE TRIGGER st1_27_auto_t AFTER INSERT ON t_auto \
           FOR EACH ROW EXECUTE FUNCTION st1_27_auto_trg()",
      )
      .await?;
      let mut listener = fx.new_session();
      run_sql(&mut listener, "LISTEN st1_27_auto").await?;
      let forged_key = fx.forge_node(&spec, 5).await?;
      let err = fx
        .session
        .execute_simple(
          "INSERT INTO t_auto VALUES (5, '[1,1,1]')",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("the forged mapping must fail the flush");
      assert_eq!(err.sqlstate, "XX000");
      assert_eq!(fx.session.txn_status(), TransactionStatus::Idle);
      let mut bystander = fx.new_session();
      assert_eq!(
        scalar_text(&mut bystander, "SELECT count(*) FROM t_auto WHERE id = 5").await?,
        "1"
      );
      assert_eq!(
        take_notifies(&mut listener),
        vec![(String::from("st1_27_auto"), String::from("kept"))]
      );
      assert!(take_notifies(&mut listener).is_empty());
      fx.assert_locks_free("t_auto", 2702).await?;
      assert_eq!(fx.intent_pair_li().await?.len(), 1);
      fx.recover("t_auto", &spec, forged_key, 5, vec![1.0, 1.0, 1.0])
        .await?;
      Ok::<(), TestError>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}

#[test]
fn st1_27_copy_in_post_commit_hnsw_flush_failure() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut fx = mock_fx("st1_27_copy").await?;
      let spec = fx.vector_table("t_copy").await?;
      fx.exec(
        "CREATE FUNCTION st1_27_copy_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
           BEGIN PERFORM pg_notify('st1_27_copy', 'copy_kept'); \
           PERFORM pg_advisory_xact_lock(2703); RETURN NEW; END $$",
      )
      .await?;
      fx.exec(
        "CREATE TRIGGER st1_27_copy_t AFTER INSERT ON t_copy \
           FOR EACH ROW EXECUTE FUNCTION st1_27_copy_trg()",
      )
      .await?;
      let mut listener = fx.new_session();
      run_sql(&mut listener, "LISTEN st1_27_copy").await?;
      let forged_key = fx.forge_node(&spec, 5).await?;
      fx.exec("COPY t_copy FROM STDIN").await?;
      fx.session
        .copy_in_data(
          b"5\t[1,1,1]\n",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(pgerr)?;
      let err = fx
        .session
        .copy_in_finish(TimeoutBudget::empty(), &AbortSource::new().token())
        .await
        .expect_err("the forged mapping must fail the copy commit flush");
      assert_eq!(err.sqlstate, "XX000");
      assert_eq!(fx.session.txn_status(), TransactionStatus::Idle);
      let mut bystander = fx.new_session();
      assert_eq!(
        scalar_text(&mut bystander, "SELECT count(*) FROM t_copy WHERE id = 5").await?,
        "1"
      );
      assert_eq!(
        take_notifies(&mut listener),
        vec![(String::from("st1_27_copy"), String::from("copy_kept"))]
      );
      assert!(take_notifies(&mut listener).is_empty());
      fx.assert_locks_free("t_copy", 2703).await?;
      assert_eq!(fx.intent_pair_li().await?.len(), 1);
      fx.recover("t_copy", &spec, forged_key, 5, vec![1.0, 1.0, 1.0])
        .await?;
      Ok::<(), TestError>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
