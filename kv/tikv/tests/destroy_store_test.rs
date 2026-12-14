//! Store filtering, `disk_full_allowed`, concurrency bound and redo safety
//! for `TiKvClient::destroy_range`.

#[path = "support/destroy_h2.rs"]
mod destroy_h2;
pub mod support;

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, KeyspaceId, TimeoutBudget, TimeoutKind};
use anydb_kv::{KeyspaceCodec, KvError, TiKvTransport, table_key, unsafe_destroy_range};
use anydb_kv_proto::{kvrpcpb::DiskFullOpt, metapb::StoreState};
use destroy_h2::{StoreReply, make_store, spawn_mock_pd, spawn_mock_store};
use hio::{Runtime, sync::AbortSource, time::sleep};
use support::{TestResult, bootstrap_channel};

const MIN_PHYSICAL_TABLE_ID: i64 = 1024;

fn test_codec() -> KeyspaceCodec {
  let id = KeyspaceId::new(7).expect("valid keyspace id");
  KeyspaceCodec::new(id, "ks_7")
}

fn logical_range() -> (Vec<u8>, Vec<u8>) {
  let codec = KeyspaceCodec::new(KeyspaceId::new(1).expect("id"), "tmp");
  let start = codec
    .strip_key(&table_key(&codec, 1024, b""))
    .expect("strip")
    .to_vec();
  let end = codec
    .strip_key(&table_key(&codec, 1025, b""))
    .expect("strip")
    .to_vec();
  (start, end)
}

#[test]
fn destroy_range_sends_to_up_and_offline_and_sets_disk_full_allowed() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let store1 = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store2 = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let pd = spawn_mock_pd(vec![
      make_store(1, &store1.addr, StoreState::Up, Some("tikv")),
      make_store(2, &store2.addr, StoreState::Offline, None),
    ])
    .await?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let codec = test_codec();
    let client = transport.client_for(codec.clone());
    let (start, end) = logical_range();

    unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;

    let want_start = codec.pack_key(&start);
    let want_end = codec.pack_key(&end);
    for (name, req_li) in [
      ("up store", store1.req_li.borrow()),
      ("offline store", store2.req_li.borrow()),
    ] {
      assert_eq!(req_li.len(), 1, "{name} must receive one destroy request");
      let req = &req_li[0];
      assert_eq!(req.start_key, want_start);
      assert_eq!(req.end_key, want_end);
      let ctx = req.context.as_ref().expect("context");
      assert_eq!(
        ctx.disk_full_opt,
        DiskFullOpt::AllowedOnAlmostFull as i32,
        "{name} must allow disk almost full"
      );
    }

    // An Offline store failure must fail the overall destroy call so GC keeps redo state.
    let store3 = spawn_mock_store(
      StoreReply::StoreError(String::from("offline reject")),
      Duration::ZERO,
      None,
      None,
    )?;
    *pd.store_li.borrow_mut() = vec![
      make_store(1, &store1.addr, StoreState::Up, Some("tikv")),
      make_store(3, &store3.addr, StoreState::Offline, Some("tikv")),
    ];
    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("offline store error must fail destroy_range");
    assert!(matches!(err, KvError::RegionError(_)));
    assert_eq!(
      store3.req_li.borrow().len(),
      1,
      "offline store must be contacted before failing"
    );

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store1.shutdown().await;
    store2.shutdown().await;
    store3.shutdown().await;
    Ok(())
  })
}

#[test]
fn destroy_range_skips_tombstone_tiflash_and_tiflash_compute() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let store_up = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store_tomb = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store_tiflash = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store_compute = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store_tomb_unknown = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;

    let pd = spawn_mock_pd(vec![
      make_store(1, &store_up.addr, StoreState::Up, Some("tikv")),
      make_store(2, &store_tomb.addr, StoreState::Tombstone, None),
      make_store(3, &store_tiflash.addr, StoreState::Up, Some("tiflash")),
      make_store(
        4,
        &store_compute.addr,
        StoreState::Offline,
        Some("tiflash_compute"),
      ),
      make_store(
        5,
        &store_tomb_unknown.addr,
        StoreState::Tombstone,
        Some("retired_engine"),
      ),
    ])
    .await?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(test_codec());
    let (start, end) = logical_range();

    unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;

    assert_eq!(store_up.req_li.borrow().len(), 1);
    assert_eq!(store_tomb.req_li.borrow().len(), 0);
    assert_eq!(store_tiflash.req_li.borrow().len(), 0);
    assert_eq!(store_compute.req_li.borrow().len(), 0);
    assert_eq!(store_tomb_unknown.req_li.borrow().len(), 0);

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store_up.shutdown().await;
    store_tomb.shutdown().await;
    store_tiflash.shutdown().await;
    store_compute.shutdown().await;
    store_tomb_unknown.shutdown().await;
    Ok(())
  })
}

#[test]
fn destroy_range_rejects_empty_and_all_skipped_stores() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let store_tomb = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store_tiflash = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store_compute = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let pd = spawn_mock_pd(Vec::new()).await?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(test_codec());
    let (start, end) = logical_range();

    // Empty store list must fail.
    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("empty store list must return error");
    assert!(matches!(err, KvError::RegionError(_)));

    // All-skipped stores must also fail instead of silently returning Ok(()).
    *pd.store_li.borrow_mut() = vec![
      make_store(2, &store_tomb.addr, StoreState::Tombstone, None),
      make_store(3, &store_tiflash.addr, StoreState::Up, Some("tiflash")),
      make_store(
        4,
        &store_compute.addr,
        StoreState::Offline,
        Some("tiflash_compute"),
      ),
    ];
    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("all-skipped store list must return error");
    assert!(matches!(err, KvError::RegionError(_)));
    assert_eq!(store_tomb.req_li.borrow().len(), 0);
    assert_eq!(store_tiflash.req_li.borrow().len(), 0);
    assert_eq!(store_compute.req_li.borrow().len(), 0);

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store_tomb.shutdown().await;
    store_tiflash.shutdown().await;
    store_compute.shutdown().await;
    Ok(())
  })
}

#[test]
fn destroy_range_rejects_unknown_engine_label_and_unknown_state() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let store_tikv = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store_unknown = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let pd = spawn_mock_pd(vec![
      make_store(1, &store_tikv.addr, StoreState::Up, Some("tikv")),
      make_store(2, &store_unknown.addr, StoreState::Up, Some("bogus_engine")),
    ])
    .await?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(test_codec());
    let (start, end) = logical_range();

    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("unknown engine label must fail");
    assert!(matches!(err, KvError::RegionError(_)));
    assert_eq!(
      store_tikv.req_li.borrow().len(),
      0,
      "snapshot validation must reject unknown engine label before dispatching"
    );
    assert_eq!(store_unknown.req_li.borrow().len(), 0);

    // Unknown engine on Offline store must also fail before dispatching.
    *pd.store_li.borrow_mut() = vec![
      make_store(1, &store_tikv.addr, StoreState::Up, Some("tikv")),
      make_store(
        2,
        &store_unknown.addr,
        StoreState::Offline,
        Some("unknown_offline"),
      ),
    ];
    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("unknown engine label on offline store must fail");
    assert!(matches!(err, KvError::RegionError(_)));
    assert_eq!(store_tikv.req_li.borrow().len(), 0);

    // Unknown store state integer must also fail before dispatching.
    let mut bad_state_store = make_store(3, &store_unknown.addr, StoreState::Up, Some("tikv"));
    bad_state_store.state = 99;
    *pd.store_li.borrow_mut() = vec![
      make_store(1, &store_tikv.addr, StoreState::Up, Some("tikv")),
      bad_state_store,
    ];
    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("unknown store state must fail");
    assert!(matches!(err, KvError::RegionError(_)));
    assert_eq!(store_tikv.req_li.borrow().len(), 0);

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store_tikv.shutdown().await;
    store_unknown.shutdown().await;
    Ok(())
  })
}

#[test]
fn destroy_range_preserves_redo_on_failure_and_topology_change() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let store1 = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store2_dead = spawn_mock_store(StoreReply::CloseConnection, Duration::ZERO, None, None)?;
    let pd = spawn_mock_pd(vec![
      make_store(1, &store1.addr, StoreState::Up, Some("tikv")),
      make_store(2, &store2_dead.addr, StoreState::Offline, Some("tikv")),
    ])
    .await?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(test_codec());
    let (start, end) = logical_range();

    // First attempt fails on store 2 closing the connection.
    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("closed store connection must fail destroy_range");
    assert!(matches!(err, KvError::Grpc(_)));

    // Topology changes: store 2 restarts on a new port and store 3 joins as Up.
    let store2_new = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    let store3_new = spawn_mock_store(StoreReply::Ok, Duration::ZERO, None, None)?;
    *pd.store_li.borrow_mut() = vec![
      make_store(1, &store1.addr, StoreState::Up, Some("tikv")),
      make_store(2, &store2_new.addr, StoreState::Offline, Some("tikv")),
      make_store(3, &store3_new.addr, StoreState::Up, Some("tikv")),
    ];

    // Redo must re-read PD snapshot, evict old store 2 connection, and hit all 3 targets.
    unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;

    assert_eq!(store2_new.req_li.borrow().len(), 1);
    assert_eq!(store3_new.req_li.borrow().len(), 1);

    // Region error and incompatible protocol error both preserve redo state.
    let store4_err = spawn_mock_store(StoreReply::RegionError, Duration::ZERO, None, None)?;
    *pd.store_li.borrow_mut() = vec![
      make_store(1, &store1.addr, StoreState::Up, Some("tikv")),
      make_store(4, &store4_err.addr, StoreState::Up, Some("tikv")),
    ];
    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("region_error on store must fail destroy_range");
    assert!(matches!(err, KvError::RegionError(_)));

    let store5_incompat =
      spawn_mock_store(StoreReply::IncompatibleError, Duration::ZERO, None, None)?;
    *pd.store_li.borrow_mut() = vec![make_store(
      5,
      &store5_incompat.addr,
      StoreState::Up,
      Some("tikv"),
    )];
    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("incompatible_request must surface");
    assert!(matches!(err, KvError::IncompatibleRequest(_)));

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    store1.shutdown().await;
    store2_dead.shutdown().await;
    store2_new.shutdown().await;
    store3_new.shutdown().await;
    store4_err.shutdown().await;
    store5_incompat.shutdown().await;
    Ok(())
  })
}

#[test]
fn destroy_range_bounds_concurrency_across_many_stores() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let active_cnt = Rc::new(Cell::new(0_usize));
    let max_active_cnt = Rc::new(Cell::new(0_usize));
    let mut store_handle_li = Vec::with_capacity(10);
    let mut pd_store_li = Vec::with_capacity(10);
    for idx in 1..=10_u64 {
      let handle = spawn_mock_store(
        StoreReply::Ok,
        Duration::from_millis(15),
        Some(Rc::clone(&active_cnt)),
        Some(Rc::clone(&max_active_cnt)),
      )?;
      let state = if idx % 2 == 0 {
        StoreState::Offline
      } else {
        StoreState::Up
      };
      pd_store_li.push(make_store(idx, &handle.addr, state, Some("tikv")));
      store_handle_li.push(handle);
    }

    let pd = spawn_mock_pd(pd_store_li).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(test_codec());
    let (start, end) = logical_range();

    unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;

    for (idx, handle) in store_handle_li.iter().enumerate() {
      assert_eq!(
        handle.req_li.borrow().len(),
        1,
        "store {} must receive one request",
        idx + 1
      );
    }
    let observed_max = max_active_cnt.get();
    assert!(
      observed_max > 1 && observed_max <= 8,
      "expected bounded concurrency in 2..=8, got {observed_max}"
    );

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    for handle in store_handle_li {
      handle.shutdown().await;
    }
    Ok(())
  })
}

#[test]
fn destroy_range_honors_abort_and_budget_expiry() -> TestResult {
  let rt = Runtime::new().expect("runtime");
  rt.block_on(async {
    let slow_store = spawn_mock_store(StoreReply::Ok, Duration::from_secs(2), None, None)?;
    let pd = spawn_mock_pd(vec![make_store(
      1,
      &slow_store.addr,
      StoreState::Up,
      Some("tikv"),
    )])
    .await?;

    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let (start, end) = logical_range();

    let abort_src = Rc::new(AbortSource::new());
    let client = transport
      .client_for(test_codec())
      .with_abort(Some(abort_src.token()));
    let trigger = Rc::clone(&abort_src);
    let _aborter = hio::try_spawn_local(async move {
      sleep(Duration::from_millis(15)).await;
      trigger.abort();
    })
    .expect("spawn aborter");

    let err = unsafe_destroy_range(
      &client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await
    .expect_err("abort must cancel in-flight destroy_range");
    assert!(matches!(err, KvError::Flow(FlowError::Canceled)));

    let fresh_client = transport.client_for(test_codec());
    let now = Instant::now();
    let expired = TimeoutBudget::new(Some(now), None, None);
    let err = unsafe_destroy_range(
      &fresh_client,
      &start,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      expired,
      now,
    )
    .await
    .expect_err("expired budget must fail before dispatch");
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));

    let _ = boot_stop.send(());
    let _ = boot_task.await;
    pd.shutdown().await;
    slow_store.shutdown().await;
    Ok(())
  })
}
