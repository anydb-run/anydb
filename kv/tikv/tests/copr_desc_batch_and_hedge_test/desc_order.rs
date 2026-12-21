use super::*;

#[test]
fn desc_single_store_coalesces_and_split_retry_preserves_descending_order() -> TestResult {
  for split_head in [false, true] {
    let rt = MockRuntime::new()?;
    rt.block_on(async {
      let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
      let (transport, sent_range_li) =
        spawn_desc_single_store_split_server(&rt, codec.clone(), split_head, false)?;
      let task_li = seed_three_regions(&transport, &codec);
      let client = transport
        .client_for(codec.clone())
        .with_retry_cfg(fast_retry_cfg());
      // Scramble input task order to verify descending ordering before store batching.
      let req = make_desc_copr_req(vec![
        task_li[0].clone(),
        task_li[2].clone(),
        task_li[1].clone(),
      ]);
      let batch = client.coprocessor(req).await?;
      assert_eq!(extract_i64_li(&batch), vec![6, 5, 4, 3, 2, 1]);

      let recorded = sent_range_li.borrow();
      assert_eq!(recorded.len(), 2, "must complete in two batched Store RPCs");
      assert_eq!(
        recorded[0],
        vec![
          (codec.pack_key(b"m"), codec.end_key().to_vec()),
          (codec.pack_key(b"g"), codec.pack_key(b"m")),
          (codec.prefix().to_vec(), codec.pack_key(b"g")),
        ],
        "round 1 batch must be ordered in strict descending range order"
      );
      if split_head {
        assert_eq!(
          recorded[1],
          vec![
            (codec.pack_key(b"p"), codec.end_key().to_vec()),
            (codec.pack_key(b"m"), codec.pack_key(b"p")),
          ],
          "round 2 must retry split head pieces in descending order"
        );
      } else {
        assert_eq!(
          recorded[1],
          vec![
            (codec.pack_key(b"j"), codec.pack_key(b"m")),
            (codec.pack_key(b"g"), codec.pack_key(b"j")),
          ],
          "round 2 must retry split middle pieces in descending order"
        );
      }
      Ok::<_, Box<dyn Error>>(())
    })?;
  }
  Ok(())
}

#[test]
fn desc_store_batch_with_buckets_orders_sub_ranges_descending() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let sent_range_li: SentRangeLi = Rc::new(RefCell::new(Vec::new()));
    let srv_range_li = Rc::clone(&sent_range_li);
    let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, item| {
      let srv_range_li = Rc::clone(&srv_range_li);
      Box::pin(async move {
        let Some(batch_req::Cmd::Coprocessor(req)) = item.cmd else {
          return Vec::new();
        };
        let mut range_li = vec![(req.range_li[0].start.clone(), req.range_li[0].end.clone())];
        for task in &req.task_li {
          range_li.push((task.range_li[0].start.clone(), task.range_li[0].end.clone()));
        }
        srv_range_li.borrow_mut().push(range_li);

        let resp = coprocessor::Response {
          data: encode_int_rows(&[6]),
          batch_response_li: vec![
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[0].task_id,
              data: encode_int_rows(&[5]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[1].task_id,
              data: encode_int_rows(&[4]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
            coprocessor::StoreBatchTaskResponse {
              task_id: req.task_li[2].task_id,
              data: encode_int_rows(&[3, 2, 1]),
              ..coprocessor::StoreBatchTaskResponse::default()
            },
          ],
          ..coprocessor::Response::default()
        };
        copr_batch_frame(stream_id, req_id, resp)
      })
    });
    let on_unary: UnaryHandler = Rc::new(|_, _| Box::pin(async { Vec::new() }));
    let transport = spawn_concurrent_mock_transport(&rt, on_unary, on_batch)?;

    // Seed two regions on Store 1, with Region 2 holding 3 bucket sub-ranges:
    // [g, i), [i, k), [k, m).
    let r1_start = codec.prefix().to_vec();
    let r1_end = codec.pack_key(b"g");
    let r2_start = codec.pack_key(b"g");
    let r2_end = codec.pack_key(b"m");
    let b_i = codec.pack_key(b"i");
    let b_k = codec.pack_key(b"k");
    {
      let mut cache = transport.cache().borrow_mut();
      let p1 = peer(1, 1);
      cache.insert(RegionMeta {
        id: 1,
        start_key: r1_start.clone(),
        end_key: r1_end.clone(),
        epoch: RegionEpoch {
          conf_ver: 1,
          version: 1,
        },
        leader: Some(p1),
        peer_li: vec![p1],
        term: 1,
        store_id: 1,
        bucket: None,
        context_cache: Default::default(),
      });
      let p2 = peer(2, 1);
      cache.insert(RegionMeta {
        id: 2,
        start_key: r2_start.clone(),
        end_key: r2_end.clone(),
        epoch: RegionEpoch {
          conf_ver: 1,
          version: 1,
        },
        leader: Some(p2),
        peer_li: vec![p2],
        term: 1,
        store_id: 1,
        bucket: Some(BucketMeta {
          version: 1,
          key_li: vec![r2_start.clone(), b_i.clone(), b_k.clone(), r2_end.clone()],
        }),
        context_cache: Default::default(),
      });
    }
    let task_li = vec![
      CoprTask {
        region_id: 1,
        store_id: 1,
        range: coprocessor::KeyRange {
          start: r1_start.clone(),
          end: r1_end.clone(),
        },
      },
      CoprTask {
        region_id: 2,
        store_id: 1,
        range: coprocessor::KeyRange {
          start: r2_start.clone(),
          end: r2_end.clone(),
        },
      },
    ];
    let client = transport.client_for(codec);
    let batch = client.coprocessor(make_desc_copr_req(task_li)).await?;
    assert_eq!(extract_i64_li(&batch), vec![6, 5, 4, 3, 2, 1]);
    let recorded = sent_range_li.borrow();
    assert_eq!(recorded.len(), 1, "must coalesce into one StoreBatch RPC");
    assert_eq!(
      recorded[0],
      vec![
        (b_k.clone(), r2_end),
        (b_i.clone(), b_k),
        (r2_start, b_i),
        (r1_start, r1_end),
      ],
      "bucket sub-ranges must be dispatched in strict descending order"
    );
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn desc_multi_store_split_fanout_preserves_descending_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let store_round_li: StoreRoundLi = Rc::new(RefCell::new(Vec::new()));
    let srv_round_li = Rc::clone(&store_round_li);
    let round1_done = Rc::new(Cell::new(false));
    let codec_srv = codec.clone();

    let (client_io, server_io) = mock_pair(&rt)?;
    let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
    let _srv = try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      if srv.handshake().await.is_err() {
        return;
      }
      let mut round2_pending: Vec<(u32, u64, u64)> = Vec::new();
      loop {
        let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
          break;
        };
        if let Some(store_resp) = handle_pd_store(&raw) {
          if send_unary(&mut srv, stream_id, &store_resp).await.is_err() {
            break;
          }
          continue;
        }
        let Some(copr_li) = decode_batch_copr(raw.as_slice()) else {
          break;
        };
        for (req_id, req) in copr_li {
          let store_id = req
            .context
            .as_ref()
            .and_then(|ctx| ctx.peer)
            .map_or(0, |p| p.store_id);
          if !round1_done.get() {
            round1_done.set(true);
            srv_round_li.borrow_mut().push(vec![store_id]);
            // Descending round 1 on Store 1:
            //   Head [m, end) splits into r30 [m, p) on Store 2 and r31 [p, end) on Store 3.
            //   Task 1 [g, m) moves to Store 4.
            //   Task 2 [prefix, g) succeeds on Store 1 ([2, 1]).
            let r30 = pb_region(
              30,
              &codec_srv.pack_key(b"m"),
              &codec_srv.pack_key(b"p"),
              2,
              2,
            );
            let r31 = pb_region(31, &codec_srv.pack_key(b"p"), codec_srv.end_key(), 3, 2);
            let r20 = pb_region(
              20,
              &codec_srv.pack_key(b"g"),
              &codec_srv.pack_key(b"m"),
              4,
              2,
            );
            let resp = coprocessor::Response {
              region_error: Some(Box::new(epoch_not_match(vec![r30, r31]))),
              batch_response_li: vec![
                coprocessor::StoreBatchTaskResponse {
                  task_id: req.task_li[1].task_id,
                  data: encode_int_rows(&[2, 1]),
                  ..coprocessor::StoreBatchTaskResponse::default()
                },
                coprocessor::StoreBatchTaskResponse {
                  task_id: req.task_li[0].task_id,
                  region_error: Some(Box::new(epoch_not_match(vec![r20]))),
                  ..coprocessor::StoreBatchTaskResponse::default()
                },
              ],
              ..coprocessor::Response::default()
            };
            if srv
              .send_batch_msg(stream_id, &batch_copr_response(req_id, resp))
              .await
              .is_err()
            {
              return;
            }
            continue;
          }

          round2_pending.push((stream_id, req_id, store_id));
          if round2_pending.len() == 3 {
            // Reply in ascending store_id order (Store 2 -> Store 3 -> Store 4) so
            // `JoinGuard::join_next()` receives out-of-order completions.
            round2_pending.sort_by_key(|item| item.2);
            let store_li: Vec<u64> = round2_pending.iter().map(|item| item.2).collect();
            srv_round_li.borrow_mut().push(store_li);
            for (sid, req_id, store) in round2_pending.drain(..) {
              let data = match store {
                3 => encode_int_rows(&[6]),
                2 => encode_int_rows(&[5]),
                4 => encode_int_rows(&[4, 3]),
                _ => encode_int_rows(&[]),
              };
              let resp = coprocessor::Response {
                data,
                ..coprocessor::Response::default()
              };
              if srv
                .send_batch_msg(sid, &batch_copr_response(req_id, resp))
                .await
                .is_err()
              {
                return;
              }
            }
          }
        }
      }
    })
    .map_err(|_| "spawn desc multi-store split server failed")?;
    let transport = shared_test_transport(channel, 7);
    let task_li = seed_three_regions(&transport, &codec);
    let client = transport.client_for(codec).with_retry_cfg(fast_retry_cfg());
    let batch = client.coprocessor(make_desc_copr_req(task_li)).await?;
    assert_eq!(extract_i64_li(&batch), vec![6, 5, 4, 3, 2, 1]);

    let round_li = store_round_li.borrow();
    assert_eq!(round_li.len(), 2);
    assert_eq!(round_li[0], vec![1]);
    assert_eq!(round_li[1], vec![2, 3, 4]);
    Ok::<_, Box<dyn Error>>(())
  })?;
  Ok(())
}
