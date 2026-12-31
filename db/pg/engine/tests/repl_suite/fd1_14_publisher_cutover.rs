//! FD1_14: prebuilt slot cutover over a real embedded publisher and subscriber.

use std::io;

use anydb_pg_repl::lsn_text;
use hio_chan::oneshot;
use hio_exec::sleep;

use super::*;

#[path = "fd1_14_bridge.rs"]
mod fd1_14_bridge;

use fd1_14_bridge::*;

#[hio::test]
async fn fd1_14_real_publisher_prebuilt_slot_shares_one_cutover() -> io::Result<()> {
  let body: TestResult = async {
    let (listener, port) = bind_listener()?;
    let (mut pub_side, s_lsn) =
      setup_publisher("CREATE_REPLICATION_SLOT \"s\" LOGICAL pgoutput (SNAPSHOT 'export')").await?;
    run_sql(
      &mut pub_side.session,
      "INSERT INTO fd1_14_t (id, v) VALUES (2, 20)",
    )
    .await?;
    let shared = spawn_bridge(listener, &pub_side, None);
    // Observe the committed snapshot before allowing the pending WAL to stream.
    let (release, gate) = oneshot::channel();
    shared.stream_gate.replace(Some(gate));
    let mut sub_side = setup_subscriber(port).await?;

    let mut copied = false;
    for _ in 0..3_000 {
      {
        let log = shared.log_li.borrow();
        if let Some(copy_idx) = log.iter().position(|query| query.starts_with("COPY "))
          && log
            .iter()
            .skip(copy_idx + 1)
            .any(|query| query.starts_with("COMMIT"))
        {
          copied = true;
        }
      }
      if copied && !table_pair_li(&mut sub_side.session).await?.is_empty() {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      copied,
      "initial COPY must complete: {:?}",
      shared.log_li.borrow()
    );
    assert_eq!(table_pair_li(&mut sub_side.session).await?, vec![(1, 10)]);
    let copy_text = shared.copy_text_li.borrow().join("");
    assert!(
      copy_text.contains("1\t10"),
      "COPY must see the snapshot row: {copy_text:?}"
    );
    assert!(
      !copy_text.contains("2\t20"),
      "COPY must not see a commit after the snapshot: {copy_text:?}"
    );
    release
      .send(())
      .map_err(|_| io::Error::other("stream gate lost"))?;

    run_sql(
      &mut pub_side.session,
      "INSERT INTO fd1_14_t (id, v) VALUES (3, 30)",
    )
    .await?;
    let mut converged = false;
    for _ in 0..3_000 {
      if table_pair_li(&mut sub_side.session).await? == vec![(1, 10), (2, 20), (3, 30)] {
        converged = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      converged,
      "rows must converge: log={:?} inserts={:?}",
      shared.log_li.borrow(),
      shared.insert_field_li.borrow()
    );
    let inserts = shared.insert_field_li.borrow().clone();
    assert_eq!(
      inserts,
      vec![
        vec![String::from("2"), String::from("20")],
        vec![String::from("3"), String::from("30")],
      ],
      "exactly the two commits after the cutover must stream once each"
    );
    assert_eq!(
      table_pair_li(&mut sub_side.session).await?,
      vec![(1, 10), (2, 20), (3, 30)]
    );

    let log = shared.log_li.borrow().clone();
    assert_no_query(&log, "CREATE_REPLICATION_SLOT");
    assert_no_query(&log, "DROP_REPLICATION_SLOT");
    assert!(has_query(&log, "SET TRANSACTION SNAPSHOT"));
    let start_li: Vec<&String> = log
      .iter()
      .filter(|query| query.starts_with("START_REPLICATION"))
      .collect();
    let conn_err_li = shared.conn_err_li.borrow().clone();
    assert!(
      conn_err_li.is_empty(),
      "normal streaming run must not record connection errors: {conn_err_li:?}"
    );
    assert_eq!(
      start_li.len(),
      1,
      "exactly one stream must start: conn_err_li={:?} stream_end_li={:?} start_record_li={:?}",
      shared.conn_err_li.borrow(),
      shared.stream_end_li.borrow(),
      shared.start_record_li.borrow()
    );
    assert!(
      start_li[0].contains(&format!("LOGICAL {}", lsn_text(s_lsn))),
      "the stream must resume at the slot cutover: {}",
      start_li[0]
    );
    Ok(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn fd1_14_real_publisher_explicit_disconnect_recovers_once() -> io::Result<()> {
  let body: TestResult = async {
    let (listener, port) = bind_listener()?;
    let (mut pub_side, s_lsn) =
      setup_publisher("CREATE_REPLICATION_SLOT \"s\" LOGICAL pgoutput (SNAPSHOT 'export')").await?;
    run_sql(
      &mut pub_side.session,
      "INSERT INTO fd1_14_t (id, v) VALUES (2, 20)",
    )
    .await?;
    let shared = spawn_bridge(listener, &pub_side, None);
    shared.drop_stream_after_xlog_cnt.set(Some(1));
    let (release, gate) = oneshot::channel();
    shared.stream_gate.replace(Some(gate));
    let mut sub_side = setup_subscriber(port).await?;

    let mut copied = false;
    for _ in 0..3_000 {
      {
        let log = shared.log_li.borrow();
        if let Some(copy_idx) = log.iter().position(|query| query.starts_with("COPY "))
          && log
            .iter()
            .skip(copy_idx + 1)
            .any(|query| query.starts_with("COMMIT"))
        {
          copied = true;
        }
      }
      if copied && !table_pair_li(&mut sub_side.session).await?.is_empty() {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      copied,
      "initial COPY must complete before the injected disconnect: {:?}",
      shared.log_li.borrow()
    );
    assert_eq!(table_pair_li(&mut sub_side.session).await?, vec![(1, 10)]);
    release
      .send(())
      .map_err(|_| io::Error::other("stream gate lost"))?;
    run_sql(
      &mut pub_side.session,
      "INSERT INTO fd1_14_t (id, v) VALUES (3, 30)",
    )
    .await?;

    let mut recovered = false;
    for _ in 0..3_000 {
      let rows = table_pair_li(&mut sub_side.session).await?;
      let starts = shared
        .log_li
        .borrow()
        .iter()
        .filter(|query| query.starts_with("START_REPLICATION"))
        .count();
      let disconnected = shared
        .stream_end_li
        .borrow()
        .iter()
        .any(|(_, reason)| reason == "transport_disconnect");
      if rows == vec![(1, 10), (2, 20), (3, 30)] && starts == 2 && disconnected {
        recovered = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      recovered,
      "subscriber must reconnect once after the injected disconnect: log={:?} \
       conn_err_li={:?} stream_end_li={:?} start_record_li={:?} inserts={:?}",
      shared.log_li.borrow(),
      shared.conn_err_li.borrow(),
      shared.stream_end_li.borrow(),
      shared.start_record_li.borrow(),
      shared.insert_field_li.borrow()
    );
    assert!(
      shared
        .stream_end_li
        .borrow()
        .iter()
        .any(|(_, reason)| reason == "transport_disconnect"),
      "the injected disconnect must be recorded: {:?}",
      shared.stream_end_li.borrow()
    );
    let log = shared.log_li.borrow().clone();
    let start_li: Vec<&String> = log
      .iter()
      .filter(|query| query.starts_with("START_REPLICATION"))
      .collect();
    assert_eq!(
      start_li.len(),
      2,
      "exactly one reconnect stream must start: conn_err_li={:?} stream_end_li={:?} \
       start_record_li={:?}",
      shared.conn_err_li.borrow(),
      shared.stream_end_li.borrow(),
      shared.start_record_li.borrow()
    );
    assert!(
      start_li[0].contains(&format!("LOGICAL {}", lsn_text(s_lsn))),
      "the first stream must resume at the slot cutover: {}",
      start_li[0]
    );
    assert_eq!(
      shared.start_record_li.borrow().len(),
      2,
      "each start attempt must record the pre-stream slot state: {:?}",
      shared.start_record_li.borrow()
    );
    let record_li = shared.start_record_li.borrow().clone();
    assert_ne!(
      record_li[0].0, record_li[1].0,
      "the reconnect must open a fresh publisher connection: {record_li:?}"
    );
    let first_slot = record_li[0]
      .2
      .as_ref()
      .ok_or("the first start must record the slot state")?;
    let second_slot = record_li[1]
      .2
      .as_ref()
      .ok_or("the reconnect start must record the slot state")?;
    assert_eq!(
      first_slot.0, s_lsn,
      "the first stream must resume at the slot cutover: {first_slot:?}"
    );
    assert_eq!(
      second_slot.0, s_lsn,
      "a reconnect must reuse the same slot cutover: {second_slot:?}"
    );
    assert!(
      second_slot.1 >= first_slot.1,
      "the confirmed position must not move backwards across a reconnect: \
       {first_slot:?} -> {second_slot:?}"
    );
    assert_eq!(
      table_pair_li(&mut sub_side.session).await?,
      vec![(1, 10), (2, 20), (3, 30)],
      "reconnect must converge without lost or duplicated rows"
    );
    let inserts = shared.insert_field_li.borrow().clone();
    let two = vec![String::from("2"), String::from("20")];
    let three = vec![String::from("3"), String::from("30")];
    assert!(
      inserts.contains(&two) && inserts.contains(&three),
      "both post-cutover commits must stream: {inserts:?}"
    );
    assert!(
      inserts
        .iter()
        .all(|fields| *fields == two || *fields == three),
      "only post-cutover rows may stream: {inserts:?}"
    );
    assert_no_query(&log, "CREATE_REPLICATION_SLOT");
    assert_no_query(&log, "DROP_REPLICATION_SLOT");
    let slot = slot_state(&pub_side.engine, pub_side.org_id, pub_side.db_id, "s").await?;
    assert_eq!(slot.name, "s", "slot cutover must be preserved");
    Ok(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn fd1_14_real_publisher_snapshot_nothing_stops_without_fallback() -> io::Result<()> {
  let body: TestResult = async {
    let (listener, port) = bind_listener()?;
    let (pub_side, _) =
      setup_publisher("CREATE_REPLICATION_SLOT \"s\" LOGICAL pgoutput (SNAPSHOT 'nothing')")
        .await?;
    let slot_before = slot_state(&pub_side.engine, pub_side.org_id, pub_side.db_id, "s").await?;
    let shared = spawn_bridge(listener, &pub_side, None);
    let mut sub_side = setup_subscriber(port).await?;

    let mut read_seen = false;
    for _ in 0..3_000 {
      if shared
        .log_li
        .borrow()
        .iter()
        .any(|query| query.starts_with("READ_REPLICATION_SLOT"))
      {
        read_seen = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      read_seen,
      "the subscriber must read the prebuilt slot: {:?}",
      shared.log_li.borrow()
    );
    sleep(Duration::from_millis(300)).await;
    let log = shared.log_li.borrow().clone();
    for prefix in [
      "COPY ",
      "BEGIN",
      "SET TRANSACTION SNAPSHOT",
      "START_REPLICATION",
      "CREATE_REPLICATION_SLOT",
      "DROP_REPLICATION_SLOT",
    ] {
      assert_no_query(&log, prefix);
    }
    let slot_after = slot_state(&pub_side.engine, pub_side.org_id, pub_side.db_id, "s").await?;
    assert_eq!(
      slot_after, slot_before,
      "a slot without an exported snapshot must stay intact"
    );
    assert!(
      table_pair_li(&mut sub_side.session).await?.is_empty(),
      "no row may be copied without a pinned slot snapshot"
    );
    Ok(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}

#[hio::test]
async fn fd1_14_real_publisher_start_behind_confirmed_is_rejected() -> io::Result<()> {
  let body: TestResult = async {
    let (listener, port) = bind_listener()?;
    let (pub_side, s_lsn) =
      setup_publisher("CREATE_REPLICATION_SLOT \"s\" LOGICAL pgoutput (SNAPSHOT 'export')").await?;
    let shared = spawn_bridge(listener, &pub_side, Some("s"));
    let mut sub_side = setup_subscriber(port).await?;

    let mut rejected = false;
    for _ in 0..3_000 {
      let advanced = shared.advanced_lsn.borrow().is_some();
      let saw_08p01 = shared
        .error_sqlstate_li
        .borrow()
        .iter()
        .any(|code| code == "08P01");
      if advanced && saw_08p01 {
        rejected = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert!(
      rejected,
      "START_REPLICATION must be rejected with 08P01: log={:?} errors={:?}",
      shared.log_li.borrow(),
      shared.error_sqlstate_li.borrow()
    );
    let advanced = shared
      .advanced_lsn
      .borrow()
      .expect("advanced confirmed position");
    assert!(
      advanced > s_lsn,
      "the confirmed position must move past the snapshot: {advanced} <= {s_lsn}"
    );

    sleep(Duration::from_millis(250)).await;
    let state = subscription_state(
      &sub_side.engine,
      sub_side.org_id,
      sub_side.db_id,
      "fd1_14_sub",
    )
    .await?;
    assert_ne!(
      state.applied_lsn, advanced,
      "the subscriber cursor must not jump to the advanced confirmed position"
    );
    assert!(
      state.applied_lsn <= s_lsn,
      "the subscriber cursor must stay at or below the slot cutover: {} > {}",
      state.applied_lsn,
      s_lsn
    );
    assert_eq!(table_pair_li(&mut sub_side.session).await?, vec![(1, 10)]);
    let slot = slot_state(&pub_side.engine, pub_side.org_id, pub_side.db_id, "s").await?;
    assert_eq!(slot.name, "s");
    assert_eq!(
      slot.restart_lsn, s_lsn,
      "a rejected start must not clear the prebuilt slot"
    );
    assert_eq!(slot.confirmed_flush_lsn, advanced);
    let log = shared.log_li.borrow().clone();
    assert_no_query(&log, "CREATE_REPLICATION_SLOT");
    assert_no_query(&log, "DROP_REPLICATION_SLOT");
    Ok(())
  }
  .await;
  body.map_err(|err| io::Error::other(err.to_string()))
}
