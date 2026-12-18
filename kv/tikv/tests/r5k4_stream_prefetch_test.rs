//! Bounded cross-region prefetch coverage for `CoprStream`.

use hio::Either;
#[path = "support/prefetch_backend.rs"]
mod support;

use std::{
  cell::{Cell, RefCell},
  error,
  future::pending,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, TimeoutBudget, WindowCfg};
use anydb_kv::{CoprBatch, CoprClient, CoprOpt, DagPlan, KvResult, Route};
use anydb_kv_proto::coprocessor;
use hio::{MockRuntime, select, sync::AbortSource, yield_now};
use support::{
  ActiveGuard, CoprHandler, Stats, TABLE_ID, TestBackend, build_fixture, collect_value_li,
  latency_handler, page_of, run, wave_handler,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn wave_body(desc: bool) -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let region_cnt = 7_usize;
    for window in [1_usize, 3] {
      let fixture = build_fixture(region_cnt, 1)?;
      let stats = Rc::new(Stats::default());
      let row_li = Rc::new(fixture.row_li);
      let (handler, wave) = wave_handler(
        Rc::clone(&stats),
        Rc::clone(&row_li),
        fixture.codec.clone(),
        region_cnt,
        window,
      );
      let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li, handler);
      let copr = CoprClient::new(backend);
      let plan = if desc {
        DagPlan::table_scan(TABLE_ID, Vec::new()).with_desc()
      } else {
        DagPlan::table_scan(TABLE_ID, Vec::new())
      };
      let opt = CoprOpt {
        paging_size: 0,
        prefetch_region_cnt: window,
        ..CoprOpt::new()
      };
      let mut stream = copr.open_stream(run(&plan, opt));
      let value_li = collect_value_li(&mut stream).await?;
      let expected_li: Vec<i64> = if desc {
        (0..region_cnt as i64).rev().collect()
      } else {
        (0..region_cnt as i64).collect()
      };
      assert_eq!(value_li, expected_li);
      let wave_cnt = region_cnt.div_ceil(window);
      assert_eq!(
        wave.entered_li.borrow().len(),
        wave_cnt,
        "window={window} desc={desc} must finish in ceil(R/W) dispatch waves"
      );
      assert_eq!(
        stats.peak_active.get(),
        window.min(region_cnt),
        "window={window} desc={desc} must saturate the configured concurrency"
      );
      assert_eq!(stats.started.get(), region_cnt);
      let call_li = stats.call_li.borrow();
      assert_eq!(call_li.len(), region_cnt);
      assert!(call_li.iter().all(|call| call.desc == desc));
      assert!(call_li.iter().all(|call| call.paging_size == 0));
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn forward_and_reverse_prefetch_reduce_rounds_to_ceil_r_over_w() -> TestResult {
  wave_body(false)?;
  wave_body(true)
}

#[test]
fn slow_first_region_does_not_block_sibling_dispatch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for window in [1_usize, 3] {
      let fixture = build_fixture(3, 1)?;
      let stats = Rc::new(Stats::default());
      let row_li = Rc::new(fixture.row_li);
      let finish_li = Rc::new(RefCell::new(Vec::<u64>::new()));
      let finish_cell = Rc::clone(&finish_li);
      let handler_stats = Rc::clone(&stats);
      let handler_rows = Rc::clone(&row_li);
      let handler_codec = fixture.codec.clone();
      let handler: CoprHandler = Rc::new(move |req| {
        let stats = Rc::clone(&handler_stats);
        let row_li = Rc::clone(&handler_rows);
        let codec = handler_codec.clone();
        let finish_li = Rc::clone(&finish_cell);
        let region_id = req.task_li.first().map_or(0, |task| task.region_id);
        let delay = if region_id == 1 { 20 } else { 0 };
        Box::pin(async move {
          let _guard = ActiveGuard::enter(stats, &req);
          for _ in 0..delay {
            yield_now().await;
          }
          finish_li.borrow_mut().push(region_id);
          page_of(&row_li, &codec, &req)
        })
      });
      let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li, handler);
      let copr = CoprClient::new(backend);
      let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
      let opt = CoprOpt {
        paging_size: 0,
        prefetch_region_cnt: window,
        ..CoprOpt::new()
      };
      let mut stream = copr.open_stream(run(&plan, opt));
      let first = stream
        .next_page(TimeoutBudget::empty(), Instant::now())
        .await?
        .ok_or("missing first page")?;
      assert_eq!(first.row_cnt(), 1);
      assert_eq!(stats.started.get(), window);
      if window > 1 {
        let finish_li = finish_li.borrow();
        let first_pos = finish_li
          .iter()
          .position(|region_id| *region_id == 1)
          .ok_or("slow region never finished")?;
        assert!(
          finish_li[..first_pos]
            .iter()
            .any(|region_id| *region_id != 1),
          "a sibling region must finish while the first region is slow"
        );
      }
      let rest = collect_value_li(&mut stream).await?;
      assert_eq!(rest, vec![1, 2]);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn empty_page_continuation_keeps_region_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Forward: the first region returns an empty page that only advances the
    // cursor to its first row, then the continuation returns both rows.
    let fixture = build_fixture(2, 2)?;
    let first_key = fixture.codec.pack_key(&fixture.row_li[0].0);
    let stats = Rc::new(Stats::default());
    let row_li = Rc::new(fixture.row_li);
    let codec = fixture.codec.clone();
    let empty_sent = Rc::new(Cell::new(false));
    let handler: CoprHandler = {
      let stats = Rc::clone(&stats);
      let row_li = Rc::clone(&row_li);
      let codec = codec.clone();
      let empty_sent = Rc::clone(&empty_sent);
      Rc::new(move |req| {
        let stats = Rc::clone(&stats);
        let row_li = Rc::clone(&row_li);
        let codec = codec.clone();
        let first_key = first_key.clone();
        let empty_sent = Rc::clone(&empty_sent);
        Box::pin(async move {
          let _guard = ActiveGuard::enter(stats, &req);
          let task = req.task_li.first().cloned();
          let is_region_one_start = task.as_ref().is_some_and(|task| {
            let full = codec.pack_range(b"", b"");
            task.region_id == 1 && task.range.start == full.start
          });
          if is_region_one_start && !empty_sent.replace(true) {
            let mut batch = CoprBatch::with_col_cnt(1);
            batch.region_cnt = req.task_li.len();
            batch.paging_size = req.paging_size;
            batch.next_range = task.map(|task| coprocessor::KeyRange {
              start: task.range.start,
              end: first_key,
            });
            return Ok(batch);
          }
          page_of(&row_li, &codec, &req)
        })
      })
    };
    let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li, handler);
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let opt = CoprOpt {
      paging_size: 0,
      prefetch_region_cnt: 2,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let first = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or("missing empty first page")?;
    assert_eq!(first.row_cnt(), 0);
    let value_li = collect_value_li(&mut stream).await?;
    assert_eq!(value_li, vec![0, 1, 2, 3]);
    assert_eq!(stats.started.get(), 3);

    // Descending: the first high-region page moves the upper bound down to an
    // intermediate boundary before rows are returned.
    let fixture = build_fixture(2, 2)?;
    let top_region_start = fixture.route_li[1].start.clone();
    let stats = Rc::new(Stats::default());
    let row_li = Rc::new(fixture.row_li);
    let codec = fixture.codec.clone();
    let full_end = codec.pack_range(b"", b"").end;
    let empty_upper = fixture.codec.pack_key(b"k0003z");
    let empty_sent = Rc::new(Cell::new(false));
    let handler: CoprHandler = {
      let stats = Rc::clone(&stats);
      let row_li = Rc::clone(&row_li);
      let codec = codec.clone();
      let empty_sent = Rc::clone(&empty_sent);
      Rc::new(move |req| {
        let stats = Rc::clone(&stats);
        let row_li = Rc::clone(&row_li);
        let codec = codec.clone();
        let empty_sent = Rc::clone(&empty_sent);
        let top_region_start = top_region_start.clone();
        let full_end = full_end.clone();
        let empty_upper = empty_upper.clone();
        Box::pin(async move {
          let _guard = ActiveGuard::enter(stats, &req);
          let is_top_region = req
            .task_li
            .first()
            .is_some_and(|task| task.range.start == top_region_start && task.range.end == full_end);
          if is_top_region && !empty_sent.replace(true) {
            let mut batch = CoprBatch::with_col_cnt(1);
            batch.region_cnt = req.task_li.len();
            batch.paging_size = req.paging_size;
            batch.next_range = Some(coprocessor::KeyRange {
              start: empty_upper,
              end: full_end,
            });
            return Ok(batch);
          }
          page_of(&row_li, &codec, &req)
        })
      })
    };
    let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li, handler);
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new()).with_desc();
    let opt = CoprOpt {
      paging_size: 0,
      prefetch_region_cnt: 2,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let first = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or("missing descending empty page")?;
    assert_eq!(first.row_cnt(), 0);
    let value_li = collect_value_li(&mut stream).await?;
    assert_eq!(value_li, vec![3, 2, 1, 0]);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn buffer_byte_budget_backpressures_prefetch_dispatch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = build_fixture(3, 2)?;
    let stats = Rc::new(Stats::default());
    let row_li = Rc::new(fixture.row_li);
    let event_li = Rc::new(RefCell::new(Vec::<String>::new()));
    let event_cell = Rc::clone(&event_li);
    let handler_stats = Rc::clone(&stats);
    let handler_rows = Rc::clone(&row_li);
    let handler_codec = fixture.codec.clone();
    let handler: CoprHandler = Rc::new(move |req| {
      let stats = Rc::clone(&handler_stats);
      let row_li = Rc::clone(&handler_rows);
      let codec = handler_codec.clone();
      let event_li = Rc::clone(&event_cell);
      let region_id = req.task_li.first().map_or(0, |task| task.region_id);
      let delay = match region_id {
        1 => 8_usize,
        2 => 40_usize,
        _ => 0_usize,
      };
      Box::pin(async move {
        let _guard = ActiveGuard::enter(stats, &req);
        event_li.borrow_mut().push(format!(
          "start:{region_id}:{:?}",
          req.task_li.first().map(|t| t.range.start.clone())
        ));
        for _ in 0..delay {
          yield_now().await;
        }
        event_li.borrow_mut().push(format!(
          "end:{region_id}:{:?}",
          req.task_li.first().map(|t| t.range.start.clone())
        ));
        page_of(&row_li, &codec, &req)
      })
    });
    let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li, handler);
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let opt = CoprOpt {
      paging_size: 1,
      prefetch_region_cnt: 3,
      prefetch_buffer_byte: 1,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let first = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or("missing first paged batch")?;
    assert_eq!(first.row_cnt(), 1);
    assert!(
      stream.buffered_byte() > 1,
      "a sibling prefetched page must consume the byte budget"
    );
    let second = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or("missing continuation page")?;
    assert_eq!(second.row_cnt(), 1);
    let event_li = event_li.borrow();
    let region_two_end = event_li
      .iter()
      .position(|event| event.starts_with("end:2:"))
      .ok_or("region 2 request never ended")?;
    let start_li: Vec<usize> = event_li
      .iter()
      .enumerate()
      .filter(|(_, event)| event.starts_with("start:1:"))
      .map(|(pos, _)| pos)
      .collect();
    assert_eq!(start_li.len(), 2, "region 1 must issue two pages");
    assert!(
      start_li[1] > region_two_end,
      "continuation must be dispatched after the in-flight sibling completed: {event_li:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn limit_one_drop_aborts_in_flight_tasks_and_buffered_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = build_fixture(4, 1)?;
    let stats = Rc::new(Stats::default());
    let row_li = Rc::new(fixture.row_li);
    let handler_stats = Rc::clone(&stats);
    let handler_rows = Rc::clone(&row_li);
    let handler_codec = fixture.codec.clone();
    let handler: CoprHandler = Rc::new(move |req| {
      let stats = Rc::clone(&handler_stats);
      let row_li = Rc::clone(&handler_rows);
      let codec = handler_codec.clone();
      let region_id = req.task_li.first().map_or(0, |task| task.region_id);
      Box::pin(async move {
        let _guard = ActiveGuard::enter(stats, &req);
        match region_id {
          1 => {
            for _ in 0..5 {
              yield_now().await;
            }
            page_of(&row_li, &codec, &req)
          }
          2 => page_of(&row_li, &codec, &req),
          _ => pending::<KvResult<CoprBatch>>().await,
        }
      })
    });
    let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li, handler);
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let opt = CoprOpt {
      paging_size: 0,
      prefetch_region_cnt: 4,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let first = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or("missing limited first page")?;
    assert_eq!(first.row_cnt(), 1);
    assert_eq!(stats.started.get(), 4);
    assert!(stream.buffered_byte() > 0);
    assert!(stats.active.get() >= 1);
    drop(stream);
    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(
      stats.active.get(),
      0,
      "dropped stream leaked prefetch tasks"
    );
    assert_eq!(
      stats.started.get(),
      4,
      "dropped stream dispatched another request"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cancelling_next_page_aborts_prefetch_without_another_request() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = build_fixture(4, 1)?;
    let stats = Rc::new(Stats::default());
    let handler_stats = Rc::clone(&stats);
    let handler: CoprHandler = Rc::new(move |req| {
      let stats = Rc::clone(&handler_stats);
      Box::pin(async move {
        let _guard = ActiveGuard::enter(stats, &req);
        pending::<KvResult<CoprBatch>>().await
      })
    });
    let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li, handler);
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let opt = CoprOpt {
      paging_size: 0,
      prefetch_region_cnt: 4,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let source = Rc::new(AbortSource::new());
    let source_task = Rc::clone(&source);
    hio::spawn_local(async move {
      yield_now().await;
      source_task.abort();
    })
    .detach();
    let out = select(
      source.token().aborted(),
      stream.next_page(TimeoutBudget::empty(), Instant::now()),
    )
    .await;
    assert!(matches!(out, Either::Left(())));
    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(
      stats.active.get(),
      0,
      "cancelled stream leaked prefetch tasks"
    );
    assert_eq!(stats.started.get(), 4);
    assert_eq!(stream.buffered_byte(), 0);
    assert_eq!(stream.in_flight_cnt(), 0);
    let next = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?;
    assert!(next.is_none());
    assert_eq!(stats.started.get(), 4);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tied_values_across_regions_keep_scan_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = build_fixture(4, 2)?;
    let mut row_li = fixture.row_li;
    for (_, value) in &mut row_li {
      *value = 7;
    }
    let row_li = Rc::new(row_li);
    let stats = Rc::new(Stats::default());
    let handler = latency_handler(
      Rc::clone(&stats),
      Rc::clone(&row_li),
      fixture.codec.clone(),
      Rc::new(|_| 0),
    );
    let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li.clone(), handler);
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let opt = CoprOpt {
      paging_size: 0,
      prefetch_region_cnt: 4,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let mut handle_li = Vec::new();
    while let Some(page) = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
    {
      handle_li.extend(
        page
          .row_li_iter()
          .map(|row| String::from_utf8_lossy(row.handle).into_owned()),
      );
    }
    let expected_li: Vec<String> = (0..8).map(|index| format!("k{index:04}")).collect();
    assert_eq!(handle_li, expected_li);

    let backend = TestBackend::new(
      fixture.codec.clone(),
      fixture.route_li,
      latency_handler(
        Rc::clone(&stats),
        Rc::clone(&row_li),
        fixture.codec.clone(),
        Rc::new(|_| 0),
      ),
    );
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new()).with_desc();
    let opt = CoprOpt {
      paging_size: 0,
      prefetch_region_cnt: 4,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let mut handle_li = Vec::new();
    while let Some(page) = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
    {
      handle_li.extend(
        page
          .row_li_iter()
          .map(|row| String::from_utf8_lossy(row.handle).into_owned()),
      );
    }
    let expected_li: Vec<String> = (0..8).rev().map(|index| format!("k{index:04}")).collect();
    assert_eq!(handle_li, expected_li);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn split_mid_scan_only_requests_unconfirmed_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = build_fixture(3, 4)?;
    let full = fixture.codec.pack_range(b"", b"");
    let split_key = fixture.codec.pack_key(b"k0002");
    let region_one_end = fixture.codec.pack_key(b"k0004");
    let stats = Rc::new(Stats::default());
    let row_li = Rc::new(fixture.row_li);
    let route_li = Rc::new(RefCell::new(fixture.route_li));
    let split_sent = Rc::new(Cell::new(false));
    let handler: CoprHandler = {
      let stats = Rc::clone(&stats);
      let row_li = Rc::clone(&row_li);
      let codec = fixture.codec.clone();
      let route_li = Rc::clone(&route_li);
      let split_sent = Rc::clone(&split_sent);
      let full_start = full.start.clone();
      let split_key = split_key.clone();
      let region_one_end = region_one_end.clone();
      Rc::new(move |req| {
        let stats = Rc::clone(&stats);
        let row_li = Rc::clone(&row_li);
        let codec = codec.clone();
        let route_li = Rc::clone(&route_li);
        let split_sent = Rc::clone(&split_sent);
        let full_start = full_start.clone();
        let split_key = split_key.clone();
        let region_one_end = region_one_end.clone();
        Box::pin(async move {
          let _guard = ActiveGuard::enter(stats, &req);
          let is_first_region_start = req
            .task_li
            .first()
            .is_some_and(|task| task.region_id == 1 && task.range.start == full_start);
          if is_first_region_start && !split_sent.replace(true) {
            let mut route_list = route_li.borrow_mut();
            if let Some(first) = route_list.iter_mut().find(|route| route.region_id == 1) {
              first.end = split_key.clone();
            }
            route_list.push(Route {
              start: split_key.clone(),
              end: region_one_end,
              region_id: 99,
              store_id: 1,
            });
            route_list.sort_by(|left, right| left.start.cmp(&right.start));
          }
          page_of(&row_li, &codec, &req)
        })
      })
    };
    let backend = TestBackend {
      keyspace: fixture.codec.clone(),
      window: Rc::new(AdaptiveWindow::new(WindowCfg::default())),
      route_li,
      handler,
    };
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let opt = CoprOpt {
      paging_size: 2,
      prefetch_region_cnt: 2,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let value_li = collect_value_li(&mut stream).await?;
    assert_eq!(value_li, (0..12).collect::<Vec<i64>>());
    let full_start = full.start;
    let call_li = stats.call_li.borrow();
    let full_start_cnt = call_li
      .iter()
      .filter(|call| call.start == full_start)
      .count();
    assert_eq!(
      full_start_cnt, 1,
      "confirmed prefix must not be requested again: {call_li:?}"
    );
    assert!(
      call_li
        .iter()
        .any(|call| call.start == split_key && call.end == region_one_end),
      "continuation must request only the unconfirmed suffix: {call_li:?}"
    );
    assert!(
      call_li
        .iter()
        .all(|call| !call.start.is_empty() && !call.end.is_empty()),
      "every prefetched request must carry an explicit range"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn dropping_unpolled_next_page_cancels_existing_prefetch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fixture = build_fixture(4, 1)?;
    let stats = Rc::new(Stats::default());
    let row_li = Rc::new(fixture.row_li);
    let handler_stats = Rc::clone(&stats);
    let handler_rows = Rc::clone(&row_li);
    let handler_codec = fixture.codec.clone();
    let handler: CoprHandler = Rc::new(move |req| {
      let stats = Rc::clone(&handler_stats);
      let row_li = Rc::clone(&handler_rows);
      let codec = handler_codec.clone();
      let region_id = req.task_li.first().map_or(0, |task| task.region_id);
      Box::pin(async move {
        let _guard = ActiveGuard::enter(stats, &req);
        match region_id {
          1 => {
            for _ in 0..5 {
              yield_now().await;
            }
            page_of(&row_li, &codec, &req)
          }
          2 => page_of(&row_li, &codec, &req),
          _ => pending::<KvResult<CoprBatch>>().await,
        }
      })
    });
    let backend = TestBackend::new(fixture.codec.clone(), fixture.route_li, handler);
    let copr = CoprClient::new(backend);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let opt = CoprOpt {
      paging_size: 0,
      prefetch_region_cnt: 4,
      ..CoprOpt::new()
    };
    let mut stream = copr.open_stream(run(&plan, opt));
    let first = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or("missing first page")?;
    assert_eq!(first.row_cnt(), 1);
    assert_eq!(stats.started.get(), 4);
    assert!(stream.buffered_byte() > 0);
    assert!(stats.active.get() > 0);
    // `ctx.race` drops an unpolled future when cancellation already fired.
    let fut = stream.next_page(TimeoutBudget::empty(), Instant::now());
    drop(fut);
    for _ in 0..8 {
      yield_now().await;
    }
    assert_eq!(stats.active.get(), 0, "unpolled drop leaked prefetch tasks");
    assert_eq!(stats.started.get(), 4);
    assert_eq!(stream.buffered_byte(), 0);
    assert_eq!(stream.in_flight_cnt(), 0);
    let next = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?;
    assert!(next.is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
