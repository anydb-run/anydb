//! Cross-node notifications, advisory locks, cancellation and node activity.

mod support;

use std::time::Duration;

use anydb_base::TimeoutBudget;
use anydb_pg_engine::cdc_feed::BackgroundCdcFeed;
use anydb_pg_engine::cluster::{EmbedCancelListener, EmbedNotifyListener};
use anydb_pg_proto::SqlSessionSpi;
use anydb_pg_server::cluster::{CancelListenerSpi, NotifyListenerSpi};
use anydb_verify_e2e::{TestResult, VerifyError, message, mock_runtime};
use hio::join;
use hio_exec::sleep;
use support::{NodeSet, exec, on_test_stack, scalar};

/// Opens one superuser session for administrative statements.
fn admin_session(set: &NodeSet, index: usize) -> support::MockSession {
  let mut auth = set.auth.clone();
  auth.is_superuser = true;
  support::MockSession::new(set.node(index), auth)
}

#[test]
fn listen_notify_reaches_a_remote_node() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut listener_sess = set.session(1);
      let mut sender = set.session(0);
      exec(&mut listener_sess, "LISTEN verify_chan").await?;
      set.reload_all().await?;
      let mut listener = EmbedNotifyListener::<_, BackgroundCdcFeed>::with_feed(set.node(1))
        .await
        .map_err(|err| message(err.to_string()))?;
      listener
        .poll()
        .await
        .map_err(|err| message(err.to_string()))?;

      exec(&mut sender, "NOTIFY verify_chan, 'hello'").await?;
      listener
        .poll()
        .await
        .map_err(|err| message(err.to_string()))?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("verify_chan"), String::from("hello"))]
      );

      exec(&mut sender, "BEGIN").await?;
      exec(&mut sender, "NOTIFY verify_chan, 'txn'").await?;
      exec(&mut sender, "COMMIT").await?;
      listener
        .poll()
        .await
        .map_err(|err| message(err.to_string()))?;
      assert_eq!(
        listener_sess.take_notification_li(),
        vec![(String::from("verify_chan"), String::from("txn"))]
      );
      Ok(())
    }))
  })
}

#[test]
fn distributed_advisory_lock_wakes_the_remote_waiter() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut holder = set.session(0);
      let mut waiter = set.session(1);

      exec(&mut holder, "SELECT pg_advisory_lock(11)").await?;
      assert_eq!(
        scalar(&exec(&mut waiter, "SELECT pg_try_advisory_lock(11)").await?),
        "f"
      );

      let release = async {
        sleep(Duration::from_millis(10)).await;
        exec(&mut holder, "SELECT pg_advisory_unlock(11)").await?;
        Ok::<(), VerifyError>(())
      };
      let acquire = async {
        exec(&mut waiter, "SELECT pg_advisory_lock(11)").await?;
        exec(&mut waiter, "SELECT pg_advisory_unlock(11)").await?;
        Ok::<(), VerifyError>(())
      };
      let (release_res, acquire_res) = join(release, acquire).await;
      release_res?;
      acquire_res?;
      assert_eq!(set.node(0).probe().advisory.held_cnt(), 0);
      assert_eq!(set.node(1).probe().advisory.held_cnt(), 0);
      Ok(())
    }))
  })
}

#[test]
fn cancel_backend_aborts_a_remote_session_without_terminating_it() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut target = set.session(1);
      set
        .node(1)
        .publish_node_lease(TimeoutBudget::empty())
        .await?;
      set
        .node(0)
        .refresh_cluster_view(TimeoutBudget::empty())
        .await?;
      let target_pid = set.node(1).node_pid();
      let mut admin = admin_session(&set, 0);
      assert_eq!(
        scalar(
          &exec(
            &mut admin,
            &format!("SELECT pg_cancel_backend({target_pid})"),
          )
          .await?
        ),
        "t"
      );
      let mut listener = EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(set.node(1))
        .await
        .map_err(|err| message(err.to_string()))?;
      listener
        .poll()
        .await
        .map_err(|err| message(err.to_string()))?;

      let err = exec(&mut target, "SELECT 1")
        .await
        .expect_err("the cancelled backend must observe the signal");
      assert!(
        err.to_string().contains("57014"),
        "unexpected diagnostic: {err}"
      );
      assert!(
        !target.is_terminated(),
        "cancel must keep the session alive"
      );
      assert_eq!(scalar(&exec(&mut target, "SELECT 1").await?), "1");
      Ok(())
    }))
  })
}

#[test]
fn terminate_backend_marks_a_remote_session_permanently() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let mut target = set.session(1);
      set
        .node(1)
        .publish_node_lease(TimeoutBudget::empty())
        .await?;
      set
        .node(0)
        .refresh_cluster_view(TimeoutBudget::empty())
        .await?;
      let target_pid = set.node(1).node_pid();
      let mut admin = admin_session(&set, 0);
      assert_eq!(
        scalar(
          &exec(
            &mut admin,
            &format!("SELECT pg_terminate_backend({target_pid})"),
          )
          .await?
        ),
        "t"
      );
      let mut listener = EmbedCancelListener::<_, BackgroundCdcFeed>::with_feed(set.node(1))
        .await
        .map_err(|err| message(err.to_string()))?;
      listener
        .poll()
        .await
        .map_err(|err| message(err.to_string()))?;
      assert!(target.is_terminated());

      let err = exec(&mut target, "SELECT 1")
        .await
        .expect_err("a terminated backend keeps rejecting statements");
      assert!(
        err.to_string().contains("57P01"),
        "unexpected diagnostic: {err}"
      );
      Ok(())
    }))
  })
}

#[test]
fn remote_node_leases_are_visible_in_pg_stat_activity() -> TestResult {
  on_test_stack(|| {
    let rt = mock_runtime()?;
    rt.block_on(Box::pin(async {
      let set = NodeSet::new(2).await?;
      let node_a = set.node(0);
      let node_b = set.node(1);
      node_a.publish_node_lease(TimeoutBudget::empty()).await?;
      node_b.publish_node_lease(TimeoutBudget::empty()).await?;
      node_a.refresh_cluster_view(TimeoutBudget::empty()).await?;

      let mut session = admin_session(&set, 0);
      assert_eq!(
        scalar(
          &exec(
            &mut session,
            "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'compute node'",
          )
          .await?
        ),
        "2"
      );
      Ok(())
    }))
  })
}
