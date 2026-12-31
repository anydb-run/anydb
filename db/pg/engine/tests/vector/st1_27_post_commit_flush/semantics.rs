//! ST1_27 pre-commit semantics test.

use std::{mem::replace, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_pg_err::SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN;
use anydb_pg_proto::TransactionStatus;
use anydb_pg_server::notify::notify_db_prefix;
use hio::{MockRuntime, spawn_local, yield_now};
use hio_sync::AbortSource;

use super::{gate::gate_fx, *};
use crate::worker::on_worker;

#[test]
fn st1_27_pre_commit_abort_and_unknown_outcome_keep_original_semantics() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut gfx = gate_fx("st1_27_pre").await?;
      gfx
        .fx
        .exec("CREATE TABLE pre_t (id int PRIMARY KEY)")
        .await?;
      gfx
        .fx
        .exec(
          "CREATE FUNCTION st1_27_pre_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
           BEGIN PERFORM pg_notify('st1_27_pre', 'lost'); RETURN NEW; END $$",
        )
        .await?;
      gfx
        .fx
        .exec(
          "CREATE TRIGGER st1_27_pre_t AFTER INSERT ON pre_t \
           FOR EACH ROW EXECUTE FUNCTION st1_27_pre_trg()",
        )
        .await?;
      let mut listener = gfx.fx.new_session();
      run_sql(&mut listener, "LISTEN st1_27_pre").await?;

      gfx.fx.exec("BEGIN").await?;
      gfx.fx.exec("INSERT INTO pre_t VALUES (1)").await?;
      gfx.fx.exec("NOTIFY st1_27_pre, 'lost'").await?;
      gfx.fx.exec("ROLLBACK").await?;
      assert!(take_notifies(&mut listener).is_empty());
      assert_eq!(gfx.fx.scalar("SELECT count(*) FROM pre_t").await?, "0");
      assert!(gfx.fx.intent_pair_li().await?.is_empty());

      gfx.fx.exec("BEGIN").await?;
      gfx.fx.exec("INSERT INTO pre_t VALUES (2)").await?;
      gfx.fx.exec("NOTIFY st1_27_pre, 'lost'").await?;
      let failed = gfx
        .fx
        .session
        .execute_simple(
          "SELECT * FROM st1_27_missing",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .expect_err("the explicit transaction must fail before commit");
      assert_eq!(failed.sqlstate, "42P01");
      gfx.fx.exec("COMMIT").await?;
      assert!(take_notifies(&mut listener).is_empty());
      assert_eq!(gfx.fx.scalar("SELECT count(*) FROM pre_t").await?, "0");
      assert!(gfx.fx.intent_pair_li().await?.is_empty());

      let pid: u32 = scalar_text(&mut gfx.fx.session, "SELECT pg_backend_pid()")
        .await?
        .parse()
        .map_err(|err| format!("backend pid: {err}"))?;
      let engine = Rc::clone(&gfx.fx.engine);
      gfx
        .gate
        .commit_prefix
        .replace(notify_db_prefix(gfx.fx.org_id, gfx.fx.db_id));
      gfx.gate.commit_armed.set(true);
      gfx.gate.commit_entered.set(false);
      let replacement = gfx.fx.new_session();
      let mut session = replace(&mut gfx.fx.session, replacement);
      let handle = spawn_local(async move {
        let token = AbortSource::new().token();
        let state = match session
          .execute_simple(
            "INSERT INTO pre_t VALUES (9)",
            TimeoutBudget::empty(),
            &token,
          )
          .await
        {
          Ok(_) => None,
          Err(diag) => Some(diag.sqlstate),
        };
        (session, state)
      });
      for _ in 0..2_000 {
        if gfx.gate.commit_entered.get() {
          break;
        }
        yield_now().await;
      }
      assert!(gfx.gate.commit_entered.get(), "commit did not pause");
      assert!(engine.cancel_backend(pid));
      let (session, err_state) = handle.await.map_err(|err| err.to_string())?;
      gfx.fx.session = session;
      assert_eq!(err_state, Some(SQLSTATE_TRANSACTION_RESOLUTION_UNKNOWN));
      assert_eq!(gfx.fx.session.txn_status(), TransactionStatus::Idle);
      assert!(take_notifies(&mut listener).is_empty());
      assert_eq!(gfx.fx.scalar("SELECT count(*) FROM pre_t").await?, "0");
      Ok::<(), TestError>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
