//! ST1_27 post-commit cancellation tests.

use std::{mem::replace, pin::pin, rc::Rc};

use anydb_base::TimeoutBudget;
use anydb_pg_proto::TransactionStatus;
use hio::{Either, MockRuntime, select, spawn_local, yield_now};
use hio_sync::AbortSource;

use super::{
  gate::{arm_flush_gate, gate_fx, wait_flush_gate},
  *,
};
use crate::worker::on_worker;

#[test]
fn st1_27_autocommit_and_copy_cancel_after_commit_preserve_notify_and_locks() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut gfx = gate_fx("st1_27_cancel").await?;
      let ins_spec = gfx.fx.vector_table("t_cancel_ins").await?;
      let copy_spec = gfx.fx.vector_table("t_cancel_copy").await?;
      gfx
        .fx
        .exec(
          "CREATE FUNCTION st1_27_cancel_ins_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
           BEGIN PERFORM pg_notify('st1_27_cancel_ins', 'ins'); \
           PERFORM pg_advisory_xact_lock(2711); RETURN NEW; END $$",
        )
        .await?;
      gfx
        .fx
        .exec(
          "CREATE TRIGGER st1_27_cancel_ins_t AFTER INSERT ON t_cancel_ins \
           FOR EACH ROW EXECUTE FUNCTION st1_27_cancel_ins_trg()",
        )
        .await?;
      gfx
        .fx
        .exec(
          "CREATE FUNCTION st1_27_cancel_copy_trg() RETURNS trigger LANGUAGE plpgsql AS $$ \
           BEGIN PERFORM pg_notify('st1_27_cancel_copy', 'copy'); \
           PERFORM pg_advisory_xact_lock(2712); RETURN NEW; END $$",
        )
        .await?;
      gfx
        .fx
        .exec(
          "CREATE TRIGGER st1_27_cancel_copy_t AFTER INSERT ON t_cancel_copy \
           FOR EACH ROW EXECUTE FUNCTION st1_27_cancel_copy_trg()",
        )
        .await?;
      let mut listener = gfx.fx.new_session();
      run_sql(&mut listener, "LISTEN st1_27_cancel_ins").await?;
      run_sql(&mut listener, "LISTEN st1_27_cancel_copy").await?;
      let ins_forged = gfx.fx.forge_node(&ins_spec, 5).await?;
      let copy_forged = gfx.fx.forge_node(&copy_spec, 5).await?;

      let pid: u32 = scalar_text(&mut gfx.fx.session, "SELECT pg_backend_pid()")
        .await?
        .parse()
        .map_err(|err| format!("backend pid: {err}"))?;
      let engine = Rc::clone(&gfx.fx.engine);
      arm_flush_gate(&gfx).await;
      let replacement = gfx.fx.new_session();
      let mut session = replace(&mut gfx.fx.session, replacement);
      let handle = spawn_local(async move {
        let token = AbortSource::new().token();
        let state = match session
          .execute_simple(
            "INSERT INTO t_cancel_ins VALUES (5, '[1,1,1]')",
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
      wait_flush_gate(&gfx).await;
      assert!(engine.cancel_backend(pid));
      let (session, err_state) = handle.await.map_err(|err| err.to_string())?;
      gfx.fx.session = session;
      assert!(
        err_state.is_some(),
        "cancelled post-commit insert must fail"
      );
      assert_eq!(gfx.fx.session.txn_status(), TransactionStatus::Idle);
      assert_eq!(
        take_notifies(&mut listener),
        vec![(String::from("st1_27_cancel_ins"), String::from("ins"))]
      );
      let mut bystander = gfx.fx.new_session();
      assert_eq!(
        scalar_text(
          &mut bystander,
          "SELECT count(*) FROM t_cancel_ins WHERE id = 5"
        )
        .await?,
        "1"
      );
      gfx.fx.assert_locks_free("t_cancel_ins", 2711).await?;
      assert_eq!(gfx.fx.intent_pair_li().await?.len(), 1);
      gfx
        .fx
        .recover(
          "t_cancel_ins",
          &ins_spec,
          ins_forged,
          5,
          vec![1.0, 1.0, 1.0],
        )
        .await?;

      arm_flush_gate(&gfx).await;
      gfx.fx.exec("COPY t_cancel_copy FROM STDIN").await?;
      gfx
        .fx
        .session
        .copy_in_data(
          b"5\t[1,1,1]\n",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(pgerr)?;
      let cancel = AbortSource::new();
      let cancel_token = cancel.token();
      let engine = Rc::clone(&gfx.fx.engine);
      let gate = Rc::clone(&gfx.gate);
      let finish = Box::pin(
        gfx
          .fx
          .session
          .copy_in_finish(TimeoutBudget::empty(), &cancel_token),
      );
      let waiter = async move {
        for _ in 0..2_000 {
          if gate.entered.get() {
            break;
          }
          yield_now().await;
        }
        if gate.entered.get() {
          engine.cancel_backend(pid);
        }
      };
      let outcome = select(finish, waiter).await;
      assert!(
        matches!(outcome, Either::Right(())),
        "cancellation must interrupt the paused copy commit"
      );
      assert!(gfx.gate.entered.get(), "copy flush did not pause");
      gfx.fx.session.copy_in_abort().await.map_err(pgerr)?;
      assert_eq!(gfx.fx.session.txn_status(), TransactionStatus::Idle);
      assert_eq!(
        take_notifies(&mut listener),
        vec![(String::from("st1_27_cancel_copy"), String::from("copy"))]
      );
      assert_eq!(
        scalar_text(
          &mut bystander,
          "SELECT count(*) FROM t_cancel_copy WHERE id = 5"
        )
        .await?,
        "1"
      );
      gfx.fx.assert_locks_free("t_cancel_copy", 2712).await?;
      assert_eq!(gfx.fx.intent_pair_li().await?.len(), 1);
      gfx
        .fx
        .recover(
          "t_cancel_copy",
          &copy_spec,
          copy_forged,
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

#[test]
fn st1_27_direct_drop_after_post_commit_cancel_clears_tls() -> TestResult {
  on_worker(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut gfx = gate_fx("st1_27_drop_cancel").await?;
      gfx.fx.vector_table("t_drop_cancel_copy").await?;
      let replacement = gfx.fx.new_session();
      let mut session = replace(&mut gfx.fx.session, replacement);
      let pid: u32 = scalar_text(&mut session, "SELECT pg_backend_pid()")
        .await?
        .parse()
        .map_err(|err| format!("backend pid: {err}"))?;
      arm_flush_gate(&gfx).await;
      run_sql(&mut session, "COPY t_drop_cancel_copy FROM STDIN").await?;
      session
        .copy_in_data(
          b"7\t[1,1,1]\n",
          TimeoutBudget::empty(),
          &AbortSource::new().token(),
        )
        .await
        .map_err(pgerr)?;
      let cancel = AbortSource::new();
      let cancel_token = cancel.token();
      let engine = Rc::clone(&gfx.fx.engine);
      let gate = Rc::clone(&gfx.gate);
      let waiter = async move {
        for _ in 0..2_000 {
          if gate.entered.get() {
            break;
          }
          yield_now().await;
        }
        if gate.entered.get() {
          engine.cancel_backend(pid);
        }
      };
      let outcome = {
        let finish = pin!(session.copy_in_finish(TimeoutBudget::empty(), &cancel_token));
        select(finish, waiter).await
      };
      assert!(
        matches!(outcome, Either::Right(())),
        "cancellation must interrupt the paused copy commit"
      );
      assert!(gfx.gate.entered.get(), "copy flush did not pause");
      // Drop the cancelled session directly without copy_in_abort; the
      // committed row stays durable and the thread-local marker is cleared.
      drop(session);
      let mut bystander = gfx.fx.new_session();
      assert_eq!(
        scalar_text(
          &mut bystander,
          "SELECT count(*) FROM t_drop_cancel_copy WHERE id = 7"
        )
        .await?,
        "1"
      );
      assert_eq!(gfx.fx.session.txn_status(), TransactionStatus::Idle);
      run_sql(
        &mut gfx.fx.session,
        "INSERT INTO t_drop_cancel_copy VALUES (8, '[2,2,2]')",
      )
      .await?;
      assert_eq!(gfx.fx.session.txn_status(), TransactionStatus::Idle);
      assert_eq!(
        scalar_text(
          &mut gfx.fx.session,
          "SELECT count(*) FROM t_drop_cancel_copy WHERE id = 8"
        )
        .await?,
        "1"
      );
      Ok::<(), TestError>(())
    }))
    .map_err(|err| err.to_string())?;
    Ok(())
  })
}
