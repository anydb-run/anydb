//! ST1_27 extended batch and routine post-commit tests.

use anydb_base::TimeoutBudget;
use anydb_pg_proto::{BindReq, TransactionStatus};
use hio::MockRuntime;
use hio_sync::AbortSource;

use super::*;
use crate::worker::on_worker;

#[test]
fn st1_27_extended_batch_and_routine_post_commit_flush_failure() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut fx = mock_fx("st1_27_batch").await?;
      fx.exec("CREATE EXTENSION IF NOT EXISTS vector").await?;
      fx.exec("CREATE TABLE p_batch (id int PRIMARY KEY)").await?;
      fx.exec(
        "CREATE TABLE t_batch (id int PRIMARY KEY, pid int REFERENCES p_batch(id) \
         ON UPDATE CASCADE, emb vector(3))",
      )
      .await?;
      fx.exec("CREATE INDEX t_batch_hnsw ON t_batch USING hnsw (emb vector_l2_ops)")
        .await?;
      let batch_spec = index_spec(&mut fx.session, "t_batch", "t_batch_hnsw", "i").await?;
      fx.exec("INSERT INTO p_batch VALUES (5)").await?;
      fx.exec("INSERT INTO t_batch VALUES (5, 5, '[1,1,1]')")
        .await?;
      fx.exec(
        "CREATE FUNCTION st1_27_batch_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
           BEGIN PERFORM pg_notify('st1_27_batch', 'batch'); \
           PERFORM pg_advisory_xact_lock(2706); RETURN NEW; END $$",
      )
      .await?;
      fx.exec(
        "CREATE TRIGGER st1_27_batch_t AFTER UPDATE ON t_batch \
           FOR EACH ROW EXECUTE FUNCTION st1_27_batch_trg()",
      )
      .await?;
      let mut listener = fx.new_session();
      run_sql(&mut listener, "LISTEN st1_27_batch").await?;
      run_sql(&mut listener, "LISTEN st1_27_routine").await?;
      let batch_forged = fx.forge_existing_node(&batch_spec, 5).await?;
      let budget = TimeoutBudget::empty();
      let abort = AbortSource::new();
      fx.session
        .begin_simple_batch(budget, &abort.token())
        .await
        .map_err(pgerr)?;
      fx.session
        .parse(
          "st1_27_batch_stmt",
          "UPDATE p_batch SET id = 50 WHERE id = 5",
          &[],
          budget,
          &abort.token(),
        )
        .await
        .map_err(pgerr)?;
      fx.session
        .bind(BindReq {
          portal: "st1_27_batch_p",
          stmt: "st1_27_batch_stmt",
          param_format_li: &[],
          param_val_li: &[],
          result_format_li: &[],
        })
        .await
        .map_err(pgerr)?;
      fx.session
        .execute_portal("st1_27_batch_p", 0, budget, &abort.token())
        .await
        .map_err(pgerr)?;
      let err = fx
        .session
        .sync(true)
        .await
        .expect_err("the batch commit must keep its post-commit error");
      assert_eq!(err.sqlstate, "XX000");
      assert_eq!(fx.session.txn_status(), TransactionStatus::Idle);
      let mut bystander = fx.new_session();
      assert_eq!(
        scalar_text(
          &mut bystander,
          "SELECT count(*) FROM t_batch WHERE id = 5 AND pid = 50"
        )
        .await?,
        "1"
      );
      assert_eq!(
        take_notifies(&mut listener),
        vec![(String::from("st1_27_batch"), String::from("batch"))]
      );
      assert!(take_notifies(&mut listener).is_empty());
      fx.assert_locks_free("t_batch", 2706).await?;
      assert_eq!(fx.intent_pair_li().await?.len(), 1);
      fx.recover("t_batch", &batch_spec, batch_forged, 5, vec![1.0, 1.0, 1.0])
        .await?;

      fx.exec("CREATE TABLE p_routine (id int PRIMARY KEY)")
        .await?;
      fx.exec(
        "CREATE TABLE t_routine (id int PRIMARY KEY, pid int REFERENCES p_routine(id) \
         ON UPDATE CASCADE, emb vector(3))",
      )
      .await?;
      fx.exec("CREATE INDEX t_routine_hnsw ON t_routine USING hnsw (emb vector_l2_ops)")
        .await?;
      let routine_spec = index_spec(&mut fx.session, "t_routine", "t_routine_hnsw", "i").await?;
      fx.exec("INSERT INTO p_routine VALUES (5)").await?;
      fx.exec("INSERT INTO t_routine VALUES (5, 5, '[1,1,1]')")
        .await?;
      let routine_forged = fx.forge_existing_node(&routine_spec, 5).await?;
      fx.exec("BEGIN").await?;
      fx.exec("UPDATE p_routine SET id = 50 WHERE id = 5").await?;
      fx.exec(
        "CREATE FUNCTION st1_27_routine_fn() RETURNS int LANGUAGE plpgsql \
           AS $$ BEGIN RETURN 42; END $$",
      )
      .await?;
      fx.exec("SELECT pg_advisory_xact_lock(2707)").await?;
      fx.exec("LOCK TABLE t_routine IN ACCESS EXCLUSIVE MODE")
        .await?;
      fx.exec("NOTIFY st1_27_routine, 'routine'").await?;
      let err = fx
        .session
        .execute_simple(
          "COMMIT",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("the routine commit must keep its post-commit error");
      assert_eq!(err.sqlstate, "XX000");
      assert_eq!(fx.session.txn_status(), TransactionStatus::Idle);
      assert_eq!(
        scalar_text(
          &mut bystander,
          "SELECT count(*) FROM t_routine WHERE id = 5 AND pid = 50"
        )
        .await?,
        "1"
      );
      assert_eq!(fx.scalar("SELECT st1_27_routine_fn()").await?, "42");
      assert_eq!(
        take_notifies(&mut listener),
        vec![(String::from("st1_27_routine"), String::from("routine"))]
      );
      assert!(take_notifies(&mut listener).is_empty());
      fx.assert_locks_free("t_routine", 2707).await?;
      assert_eq!(fx.intent_pair_li().await?.len(), 1);
      fx.recover(
        "t_routine",
        &routine_spec,
        routine_forged,
        5,
        vec![1.0, 1.0, 1.0],
      )
      .await?;
      Ok::<(), TestError>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
