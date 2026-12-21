use super::*;

fn seed_three_peer_region(
  transport: &TiKvTransport,
  codec: &KeyspaceCodec,
  leader_store: u64,
  follower_a: u64,
  follower_b: u64,
) -> RegionMeta {
  let p_leader = peer(101, leader_store);
  let p_a = peer(102, follower_a);
  let p_b = peer(103, follower_b);
  let meta = RegionMeta {
    id: 1,
    start_key: codec.prefix().to_vec(),
    end_key: codec.end_key().to_vec(),
    epoch: RegionEpoch {
      conf_ver: 1,
      version: 1,
    },
    leader: Some(p_leader),
    peer_li: vec![p_leader, p_a, p_b],
    term: 1,
    store_id: leader_store,
    bucket: None,
    context_cache: Default::default(),
  };
  transport.cache().borrow_mut().insert(meta.clone());
  meta

}

#[test]
fn stale_read_hedges_slow_replica_and_keeps_fast_path_unamplified() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let call_log_li: CallLogLi = Rc::new(RefCell::new(Vec::new()));
    let srv_log = Rc::clone(&call_log_li);
    let slow_store = Rc::new(Cell::new(2_u64));
    let slow_all = Rc::new(Cell::new(false));
    let srv_slow = Rc::clone(&slow_store);
    let srv_slow_all = Rc::clone(&slow_all);

    let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, item| {
      let srv_log = Rc::clone(&srv_log);
      let srv_slow = Rc::clone(&srv_slow);
      let srv_slow_all = Rc::clone(&srv_slow_all);
      Box::pin(async move {
        match item.cmd {
          Some(batch_req::Cmd::Get(get_req)) => {
            let ctx = get_req.context.as_ref();
            let store_id = ctx.and_then(|c| c.peer).map_or(0, |p| p.store_id);
            let stale_flag = ctx.is_some_and(|c| c.stale_read);
            srv_log.borrow_mut().push((store_id, stale_flag));
            if srv_slow_all.get() || store_id == srv_slow.get() {
              sleep(Duration::from_millis(80)).await;
            }
            let batch_resp = BatchCommandsResponse {
              response_li: vec![BatchResp {
                cmd: Some(batch_resp::Cmd::Get(GetResponse {
                  value: b"stale-val".to_vec(),
                  ..GetResponse::default()
                })),
              }],
              request_id_li: vec![req_id],
              ..BatchCommandsResponse::default()
            };
            stream_data_frame_bytes(stream_id, &batch_resp)
          }
          Some(batch_req::Cmd::Coprocessor(req)) => {
            let ctx = req.context.as_ref();
            let store_id = ctx.and_then(|c| c.peer).map_or(0, |p| p.store_id);
            let stale_flag = ctx.is_some_and(|c| c.stale_read);
            srv_log.borrow_mut().push((store_id, stale_flag));
            if srv_slow_all.get() || store_id == srv_slow.get() {
              sleep(Duration::from_millis(80)).await;
            }
            copr_batch_frame(
              stream_id,
              req_id,
              coprocessor::Response {
                data: encode_int_rows(&[42]),
                ..coprocessor::Response::default()
              },
            )
          }
          _ => Vec::new(),
        }
      })
    });
    let on_unary: UnaryHandler = Rc::new(|_, _| Box::pin(async { Vec::new() }));

    let transport = spawn_concurrent_tcp_transport(on_unary, on_batch).await?;
    let meta = seed_three_peer_region(&transport, &codec, 1, 2, 3);
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg());

    // 1. Slow follower on Store 2 triggers backup hedge on Store 3 for `get` (StaleRead).
    let start = Instant::now();
    let val_li = client
      .get(GetReq {
        key_li: vec![b"k1".to_vec()],
        ts: 100,
        mode: ReadMode::StaleRead,
        budget: stmt_budget(start, Duration::from_secs(2)),
        now: start,
        request_source: None,
      })
      .await?;
    let elapsed = start.elapsed();
    assert_eq!(val_li, vec![Some(b"stale-val".to_vec())]);
    assert!(
      elapsed < Duration::from_millis(60),
      "hedged get should finish well before 80ms slow store, took {elapsed:?}"
    );
    {
      let log = call_log_li.borrow();
      assert_eq!(log.len(), 2, "must send primary + 1 hedged backup");
      assert_ne!(log[0].0, log[1].0, "backup must target a different store");
      assert!(
        log.iter().all(|item| item.1),
        "stale_read flag must stay true"
      );
    }

    // 2. Slow follower triggers backup hedge for `coprocessor` (StaleRead, busy_threshold_ms=5).
    call_log_li.borrow_mut().clear();
    let plan = DagPlan::table_scan(1024, Vec::new());
    let mut copr_req = CoprReq {
      dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
      out_field_li: vec![field_type(SqlType::Int8)],
      task_li: vec![CoprTask {
        region_id: meta.id,
        store_id: meta.store_id,
        range: coprocessor::KeyRange {
          start: codec.prefix().to_vec(),
          end: codec.end_key().to_vec(),
        },
      }],
      desc: false,
      start_ts: 100,
      paging_size: 0,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: true,
      single_page: false,
      read_mode: ReadMode::StaleRead,
      busy_threshold_ms: 5,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: stmt_budget(Instant::now(), Duration::from_secs(2)),
      now: Instant::now(),
    };
    let start_copr = Instant::now();
    // Next round-robin cursor hits Store 3 first, so mark Store 3 slow to trigger hedge to Store 2.
    slow_store.set(3);
    let copr_batch = client.coprocessor(copr_req.clone()).await?;
    assert_eq!(extract_i64_li(&copr_batch), vec![42]);
    assert!(start_copr.elapsed() < Duration::from_millis(60));
    {
      let log = call_log_li.borrow();
      assert_eq!(
        log.len(),
        2,
        "slow primary copr must launch 1 hedged backup"
      );
      assert_ne!(log[0].0, log[1].0);
      assert!(
        log.iter().all(|item| item.1),
        "coprocessor hedge must preserve stale_read=true"
      );
    }

    // 3. Fast path: when no store stalls, hedge must NOT fire (1 RPC only).
    call_log_li.borrow_mut().clear();
    slow_store.set(999);
    copr_req.busy_threshold_ms = 20;
    copr_req.budget = stmt_budget(Instant::now(), Duration::from_secs(2));
    let fast_batch = client.coprocessor(copr_req.clone()).await?;
    assert_eq!(extract_i64_li(&fast_batch), vec![42]);
    assert_eq!(
      call_log_li.borrow().len(),
      1,
      "fast primary must not launch a backup hedge RPC"
    );

    // 4. Tight budget guard: remaining budget <= hedge_delay must not launch a hedge.
    call_log_li.borrow_mut().clear();
    slow_all.set(true);
    copr_req.busy_threshold_ms = 50;
    let tight_now = Instant::now();
    copr_req.now = tight_now;
    copr_req.budget = stmt_budget(tight_now, Duration::from_millis(15));
    let err = client
      .coprocessor(copr_req)
      .await
      .expect_err("tight budget should time out on slow store without hedging");
    assert_eq!(err.timeout_kind(), Some(TimeoutKind::Statement));
    assert_eq!(
      call_log_li.borrow().len(),
      1,
      "tight budget <= hedge_delay must not amplify RPCs"
    );
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn stale_read_falls_back_on_data_not_ready_and_avoids_slow_health_score() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let unready_store = Rc::new(Cell::new(2_u64));
    let unready_all = Rc::new(Cell::new(false));
    let emit_slow_feedback = Rc::new(Cell::new(false));
    let seen_store_li: Rc<RefCell<Vec<u64>>> = Rc::new(RefCell::new(Vec::new()));

    let srv_unready = Rc::clone(&unready_store);
    let srv_all = Rc::clone(&unready_all);
    let srv_seen = Rc::clone(&seen_store_li);
    let batch_feedback = Rc::clone(&emit_slow_feedback);
    let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, item| {
      let srv_unready = Rc::clone(&srv_unready);
      let srv_all = Rc::clone(&srv_all);
      let srv_seen = Rc::clone(&srv_seen);
      let batch_feedback = Rc::clone(&batch_feedback);
      Box::pin(async move {
        match item.cmd {
          Some(batch_req::Cmd::Coprocessor(req)) => {
            let store_id = req
              .context
              .as_ref()
              .and_then(|c| c.peer)
              .map_or(0, |p| p.store_id);
            srv_seen.borrow_mut().push(store_id);
            let resp = if srv_all.get() || store_id == srv_unready.get() {
              coprocessor::Response {
                region_error: Some(Box::new(data_not_ready_err(1))),
                ..coprocessor::Response::default()
              }
            } else {
              coprocessor::Response {
                data: encode_int_rows(&[7]),
                ..coprocessor::Response::default()
              }
            };
            copr_batch_frame(stream_id, req_id, resp)
          }
          Some(batch_req::Cmd::Get(get_req)) => {
            let store_id = get_req
              .context
              .as_ref()
              .and_then(|c| c.peer)
              .map_or(0, |p| p.store_id);
            srv_seen.borrow_mut().push(store_id);
            let feedback = if batch_feedback.get() && store_id == 2 {
              Some(HealthFeedback {
                store_id: 2,
                feedback_seq_no: 1,
                slow_score: 20,
              })
            } else {
              None
            };
            let resp = BatchResp {
              cmd: Some(batch_resp::Cmd::Get(GetResponse {
                value: b"ok".to_vec(),
                ..GetResponse::default()
              })),
            };
            let batch_resp = BatchCommandsResponse {
              response_li: vec![resp],
              request_id_li: vec![req_id],
              health_feedback: feedback,
              ..BatchCommandsResponse::default()
            };
            stream_data_frame_bytes(stream_id, &batch_resp)
          }
          _ => Vec::new(),
        }
      })
    });
    let on_unary: UnaryHandler = Rc::new(|_, _| Box::pin(async { Vec::new() }));

    let transport = spawn_concurrent_mock_transport(&rt, on_unary, on_batch)?;
    let meta = seed_three_peer_region(&transport, &codec, 1, 2, 3);
    let client = transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg());

    // 1. Coprocessor `StaleRead`: primary Store 2 returns DataNotReady -> backup Store 3 succeeds.
    let plan = DagPlan::table_scan(1024, Vec::new());
    let copr_req = CoprReq {
      dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
      out_field_li: vec![field_type(SqlType::Int8)],
      task_li: vec![CoprTask {
        region_id: meta.id,
        store_id: meta.store_id,
        range: coprocessor::KeyRange {
          start: codec.prefix().to_vec(),
          end: codec.end_key().to_vec(),
        },
      }],
      desc: false,
      start_ts: 100,
      paging_size: 0,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: true,
      single_page: false,
      read_mode: ReadMode::StaleRead,
      busy_threshold_ms: 5,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };
    let batch = client.coprocessor(copr_req.clone()).await?;
    assert_eq!(extract_i64_li(&batch), vec![7]);
    assert!(seen_store_li.borrow().contains(&3));

    // 2. When ALL replicas report DataNotReady, StaleRead surfaces DataNotReady.
    unready_all.set(true);
    let err = client
      .coprocessor(copr_req.clone())
      .await
      .expect_err("all unready replicas must surface DataNotReady");
    assert!(matches!(err, KvError::DataNotReady));
    unready_all.set(false);

    // 3. HealthFeedback marking Store 2 slow makes subsequent StaleRead calls avoid Store 2.
    emit_slow_feedback.set(true);
    for _ in 0..4 {
      let _ = client
        .get(GetReq {
          key_li: vec![b"k".to_vec()],
          ts: 100,
          mode: ReadMode::StaleRead,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      if transport.health_score(2).is_some_and(|score| score > 1) {
        break;
      }
    }
    assert!(
      transport.health_score(2).is_some_and(|score| score > 1),
      "Store 2 slow_score should be recorded in transport"
    );
    seen_store_li.borrow_mut().clear();
    for _ in 0..3 {
      let _ = client.coprocessor(copr_req.clone()).await?;
    }
    assert!(
      seen_store_li.borrow().iter().all(|&id| id != 2),
      "StaleRead must avoid Store 2 once its health_score > 1: {:?}",
      seen_store_li.borrow()
    );
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn desc_store_batch_stale_read_hedges_slow_replica_and_switches_unready() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let slow_store = Rc::new(Cell::new(2_u64));
    let unready_store = Rc::new(Cell::new(0_u64));
    let call_store_li: CallLogLi = Rc::new(RefCell::new(Vec::new()));

    let srv_slow = Rc::clone(&slow_store);
    let srv_unready = Rc::clone(&unready_store);
    let srv_calls = Rc::clone(&call_store_li);
    let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, item| {
      let srv_slow = Rc::clone(&srv_slow);
      let srv_unready = Rc::clone(&srv_unready);
      let srv_calls = Rc::clone(&srv_calls);
      Box::pin(async move {
        let Some(batch_req::Cmd::Coprocessor(req)) = item.cmd else {
          return Vec::new();
        };
        let ctx = req.context.as_ref();
        let store_id = ctx.and_then(|c| c.peer).map_or(0, |p| p.store_id);
        let stale = ctx.is_some_and(|c| c.stale_read);
        srv_calls.borrow_mut().push((store_id, stale));
        if store_id == srv_slow.get() {
          sleep(Duration::from_millis(80)).await;
        }
        let resp = if store_id == srv_unready.get() {
          coprocessor::Response {
            region_error: Some(Box::new(data_not_ready_err(1))),
            ..coprocessor::Response::default()
          }
        } else {
          coprocessor::Response {
            data: encode_int_rows(&[6, 5]),
            batch_response_li: req
              .task_li
              .iter()
              .map(|task| coprocessor::StoreBatchTaskResponse {
                task_id: task.task_id,
                data: encode_int_rows(&[2, 1]),
                ..coprocessor::StoreBatchTaskResponse::default()
              })
              .collect(),
            ..coprocessor::Response::default()
          }
        };
        copr_batch_frame(stream_id, req_id, resp)
      })
    });
    let on_unary: UnaryHandler = Rc::new(|_, _| Box::pin(async { Vec::new() }));
    let transport = spawn_concurrent_tcp_transport(on_unary, on_batch).await?;

    // Seed two regions both replicated across Stores {1 (leader), 2 (follower), 3 (follower)}.
    let bound_li = [
      (1_u64, codec.prefix().to_vec(), codec.pack_key(b"g")),
      (2_u64, codec.pack_key(b"g"), codec.end_key().to_vec()),
    ];
    let mut task_li = Vec::new();
    {
      let mut cache = transport.cache().borrow_mut();
      for (id, start, end) in bound_li {
        let p1 = peer(id * 10 + 1, 1);
        let p2 = peer(id * 10 + 2, 2);
        let p3 = peer(id * 10 + 3, 3);
        cache.insert(RegionMeta {
          id,
          start_key: start.clone(),
          end_key: end.clone(),
          epoch: RegionEpoch {
            conf_ver: 1,
            version: 1,
          },
          leader: Some(p1),
          peer_li: vec![p1, p2, p3],
          term: 1,
          store_id: 1,
          bucket: None,
          context_cache: Default::default(),
        });
        task_li.push(CoprTask {
          region_id: id,
          store_id: 1,
          range: coprocessor::KeyRange { start, end },
        });
      }
    }
    let client = transport.client_for(codec).with_retry_cfg(fast_retry_cfg());
    let mut req = make_desc_copr_req(task_li);
    req.read_mode = ReadMode::StaleRead;
    req.busy_threshold_ms = 5;
    req.budget = stmt_budget(Instant::now(), Duration::from_secs(2));

    // 1. Store 2 stalls -> StoreBatch hedges to Store 3 and finishes fast in descending order.
    let start = Instant::now();
    let batch = client.coprocessor(req.clone()).await?;
    assert_eq!(extract_i64_li(&batch), vec![6, 5, 2, 1]);
    assert!(start.elapsed() < Duration::from_millis(60));
    assert!(call_store_li.borrow().iter().all(|item| item.1));

    // 2. Store 2 reports DataNotReady -> StoreBatch switches to Store 3/1 and succeeds.
    call_store_li.borrow_mut().clear();
    slow_store.set(999);
    unready_store.set(2);
    let batch = client.coprocessor(req).await?;
    assert_eq!(extract_i64_li(&batch), vec![6, 5, 2, 1]);
    assert!(call_store_li.borrow().iter().all(|item| item.1));
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}
