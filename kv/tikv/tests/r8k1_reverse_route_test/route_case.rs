use super::*;

#[test]
fn r8k1_reverse_single_region_crossing_keyspace_matches_forward_and_warms() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(21);
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i", b"j"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let scan_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&scan_log))?;
    let region = pd_region(101, &[], &[], 1, true);
    let region_calls = Rc::new(Cell::new(0_usize));
    let pd_calls = Rc::clone(&region_calls);
    let pd_region = region.clone();
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let pd_region = pd_region.clone();
        match req {
          PdRequest::Region(_) => {
            pd_calls.set(pd_calls.get() + 1);
            Box::pin(async move { region_reply(Some(pd_region)) })
          }
          PdRequest::Scan(_) => Box::pin(async move { PdReply::Scan(vec![pd_region]) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));

    let cold = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(
      logical_rows(&cold),
      expected_logical(&keys)
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
    );
    assert_eq!(
      region_calls.get(),
      1,
      "one GetRegion resolves the crossing region"
    );
    {
      let log = scan_log.borrow();
      assert_eq!(
        log.len(),
        1,
        "one batched request covers the crossing region"
      );
      assert_eq!(log[0].0, codec.end_key().to_vec());
      assert_eq!(log[0].1, codec.prefix());
    }

    let warm = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(warm, cold);
    assert_eq!(region_calls.get(), 1, "warm cache must not query PD again");

    // Clear only the cache to exercise the forward scan's BatchScanRegions route
    // on the same scripted PD, then compare key-for-key with reverse.
    *client.cache().borrow_mut() = LocalRegionCache::new(64);
    let forward = client
      .scan(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(logical_rows(&forward), expected_logical(&keys));
    assert_eq!(
      logical_rows(&cold),
      logical_rows(&forward).into_iter().rev().collect::<Vec<_>>()
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_reverse_boundary_aligned_keyspace_end_and_upper_strictly_decreases() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(22);
    let keys: Vec<&[u8]> = vec![b"m", b"n", b"o", b"p", b"q"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let scan_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&scan_log))?;
    let mid = codec.pack_key(b"m");
    let end = codec.end_key().to_vec();
    let r1 = pd_region(201, &[], &mid, 1, true);
    let r2 = pd_region(202, &mid, &end, 1, true);
    let r3 = pd_region(203, &end, &[], 1, true);
    let region_calls = Rc::new(Cell::new(0_usize));
    let end_calls = Rc::new(Cell::new(0_usize));
    let mid_calls = Rc::new(Cell::new(0_usize));
    let pd_end_key = encode(&end);
    let pd_mid_key = encode(&mid);
    let pd_calls = Rc::clone(&region_calls);
    let pd_end_calls = Rc::clone(&end_calls);
    let pd_mid_calls = Rc::clone(&mid_calls);
    let scan_regions = vec![r1.clone(), r2.clone(), r3.clone()];
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r1 = r1.clone();
        let r2 = r2.clone();
        let r3 = r3.clone();
        let end_key = pd_end_key.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            pd_calls.set(pd_calls.get() + 1);
            let reply = if req.region_key == end_key {
              let seq = pd_end_calls.get() + 1;
              pd_end_calls.set(seq);
              if seq == 1 {
                Some(r3.clone())
              } else {
                Some(r2.clone())
              }
            } else if req.region_key == mid_key {
              let seq = pd_mid_calls.get() + 1;
              pd_mid_calls.set(seq);
              if seq == 1 {
                Some(r2.clone())
              } else {
                Some(r1.clone())
              }
            } else {
              None
            };
            Box::pin(async move { region_reply(reply) })
          }
          PdRequest::Scan(_) => {
            let region_li = scan_regions.clone();
            Box::pin(async move { PdReply::Scan(region_li) })
          }
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(4));

    let reverse = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    let reverse_rows = logical_rows(&reverse);
    assert_eq!(
      reverse_rows,
      expected_logical(&keys)
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
    );
    assert_eq!(
      region_calls.get(),
      4,
      "two boundaries each need GetRegion + GetPrevRegion"
    );
    {
      let log = scan_log.borrow();
      assert_eq!(log.len(), 2, "one batched value scan covers each region");
      assert_eq!(log[0].0, end);
      assert_eq!(
        *log.last().map(|entry| &entry.0).expect("log nonempty"),
        mid
      );
      assert!(
        log.windows(2).all(|pair| pair[1].0 < pair[0].0),
        "each region step must strictly lower upper"
      );
    }

    let log_before = scan_log.borrow().len();
    let warm = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(warm, reverse);
    assert_eq!(region_calls.get(), 4, "warm reverse scan must not query PD");
    {
      let log = scan_log.borrow();
      let warm_log = &log[log_before..];
      assert_eq!(warm_log.len(), 2);
      assert_eq!(warm_log[0].0, end);
      assert_eq!(warm_log[1].0, mid);
      assert!(warm_log.windows(2).all(|pair| pair[1].0 < pair[0].0));
    }

    *client.cache().borrow_mut() = LocalRegionCache::new(64);
    let forward = client
      .scan(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(logical_rows(&forward), expected_logical(&keys));
    assert_eq!(
      reverse_rows,
      logical_rows(&forward).into_iter().rev().collect::<Vec<_>>()
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_reverse_gap_fails_instead_of_returning_partial_tail() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(23);
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c", b"d", b"e", b"m", b"n", b"o", b"p", b"q"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let scan_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&scan_log))?;
    let mid = codec.pack_key(b"m");
    let r1 = pd_region(301, &[], &mid, 1, true);
    let r2 = pd_region(302, &mid, &[], 1, true);
    let region_calls = Rc::new(Cell::new(0_usize));
    let mid_calls = Rc::new(Cell::new(0_usize));
    let pd_mid_key = encode(&mid);
    let pd_calls = Rc::clone(&region_calls);
    let pd_mid_calls = Rc::clone(&mid_calls);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r1 = r1.clone();
        let r2 = r2.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            pd_calls.set(pd_calls.get() + 1);
            if req.region_key == mid_key {
              let seq = pd_mid_calls.get() + 1;
              pd_mid_calls.set(seq);
              // GetRegion at the boundary starts at m; the predecessor lookup
              // gets a successful empty response, which is a gap here.
              let reply = if seq % 2 == 1 { Some(r2.clone()) } else { None };
              Box::pin(async move { region_reply(reply) })
            } else {
              Box::pin(async move { region_reply(Some(r2.clone())) })
            }
          }
          PdRequest::Scan(_) => {
            let region_li = vec![r1.clone(), r2.clone()];
            Box::pin(async move { PdReply::Scan(region_li) })
          }
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));
    let err = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await
      .expect_err("gap must not complete a partial reverse scan");
    assert!(
      matches!(err, KvError::RegionError(_)),
      "unexpected gap error: {err:?}"
    );
    assert_eq!(
      region_calls.get(),
      7,
      "1 covering lookup + 3 retries of 2 boundary calls"
    );
    assert_eq!(
      scan_log.borrow().len(),
      1,
      "tail region rows were read in one batched request before the gap"
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_reverse_second_region_timeout_fails_not_partial() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(24);
    let keys: Vec<&[u8]> = vec![b"a", b"m", b"n"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let scan_log = Rc::new(RefCell::new(Vec::new()));
    let store = spawn_scan_store(Rc::clone(&dataset), Rc::clone(&scan_log))?;
    let mid = codec.pack_key(b"m");
    let r2 = pd_region(402, &mid, &[], 1, true);
    let pd_mid_key = encode(&mid);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r2 = r2.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            if req.region_key == mid_key {
              Box::pin(async move {
                sleep(Duration::from_secs(1)).await;
                region_reply(Some(r2))
              })
            } else {
              let reply = Some(r2);
              Box::pin(async move { region_reply(reply) })
            }
          }
          PdRequest::Scan(_) => {
            let region_li = vec![r2];
            Box::pin(async move { PdReply::Scan(region_li) })
          }
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(150)),
      None,
      None,
    );
    let err = client
      .scan_reverse(scan_req(&[], &[], 100, budget))
      .await
      .expect_err("second region timeout must not return the first region only");
    assert!(
      matches!(err, KvError::Timeout(TimeoutKind::Statement)),
      "unexpected timeout error: {err:?}"
    );
    assert_eq!(
      scan_log.borrow().len(),
      1,
      "tail region rows read in one batched request before timeout"
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_reverse_split_recovery_replays_unread_segment() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(25);
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c", b"d", b"m", b"n", b"o", b"p"];
    let dataset = Rc::new(dataset(&codec, &keys));
    let mid = codec.pack_key(b"m");
    let r21 = pb_region(501, &[], &mid, 2);
    let r22 = pb_region(502, &mid, &[], 2);
    let dataset_store = Rc::clone(&dataset);
    let first = Rc::new(Cell::new(true));
    let store = spawn_batch_store(Rc::new(move |_, req| {
      let dataset = Rc::clone(&dataset_store);
      let first = Rc::clone(&first);
      let r21 = r21.clone();
      let r22 = r22.clone();
      Box::pin(async move {
        let Some(batch_req::Cmd::Scan(scan)) = req.cmd.as_ref() else {
          return ok_batch_resp(&req);
        };
        if first.replace(false) {
          return BatchResp {
            cmd: Some(batch_resp::Cmd::Scan(ScanResponse {
              region_error: Some(Box::new(errorpb::Error {
                epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
                  current_region_li: vec![r21, r22],
                })),
                ..errorpb::Error::default()
              })),
              ..ScanResponse::default()
            })),
          };
        }
        let pair_li = scan_rows(&dataset, scan);
        scan_batch_resp(&req, pair_li)
      })
    }))?;
    let region_calls = Rc::new(Cell::new(0_usize));
    let pd_calls = Rc::clone(&region_calls);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        pd_calls.set(pd_calls.get() + 1);
        match req {
          PdRequest::Region(_) => Box::pin(async move { region_reply(None) }),
          PdRequest::Scan(_) => Box::pin(async move { PdReply::Scan(Vec::new()) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));
    let old = RegionMeta {
      id: 500,
      start_key: Vec::new(),
      end_key: Vec::new(),
      epoch: RegionEpoch {
        conf_ver: 1,
        version: 1,
      },
      leader: Some(pd_peer()),
      peer_li: vec![pd_peer()],
      term: 1,
      store_id: 1,
      bucket: None,
      context_cache: Default::default(),
    };
    client.cache().borrow_mut().insert(old);

    let reverse = client
      .scan_reverse(scan_req(&[], &[], 100, TimeoutBudget::empty()))
      .await?;
    assert_eq!(
      logical_rows(&reverse),
      expected_logical(&keys)
        .into_iter()
        .rev()
        .collect::<Vec<_>>()
    );
    assert_eq!(
      region_calls.get(),
      0,
      "EpochNotMatch recovery is inline and reuses the budget"
    );

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_desc_copr_task_gap_fails_not_partial() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(26);
    let mid = codec.pack_key(b"m");
    let end = codec.end_key().to_vec();
    let store = spawn_copr_store().await?;
    let r2 = pd_region(602, &mid, &[], 1, true);
    let mid_calls = Rc::new(Cell::new(0_usize));
    let pd_mid_key = encode(&mid);
    let pd_mid_calls = Rc::clone(&mid_calls);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r2 = r2.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            if req.region_key == mid_key {
              let seq = pd_mid_calls.get() + 1;
              pd_mid_calls.set(seq);
              let reply = if seq % 2 == 1 { Some(r2.clone()) } else { None };
              Box::pin(async move { region_reply(reply) })
            } else {
              Box::pin(async move { region_reply(Some(r2.clone())) })
            }
          }
          PdRequest::Scan(_) => Box::pin(async move { PdReply::Scan(Vec::new()) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));
    let err = client
      .coprocessor(copr_req(&codec, &[], &[], false, TimeoutBudget::empty()))
      .await
      .expect_err("descending copr task must fail when the next region is missing");
    assert!(
      matches!(err, KvError::RegionError(_)),
      "unexpected copr gap error: {err:?}"
    );
    assert_eq!(
      store.range_li.borrow().len(),
      1,
      "only the tail region was dispatched"
    );
    let range = store.range_li.borrow()[0].clone();
    assert_eq!(range.0, mid);
    assert_eq!(range.1, end);

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn r8k1_desc_copr_single_page_second_page_timeout_fails() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = test_codec(27);
    let mid = codec.pack_key(b"m");
    let end = codec.end_key().to_vec();
    let store = spawn_copr_store().await?;
    let r2 = pd_region(702, &mid, &[], 1, true);
    let mid_calls = Rc::new(Cell::new(0_usize));
    let pd_mid_key = encode(&mid);
    let pd_mid_calls = Rc::clone(&mid_calls);
    let pd = spawn_route_pd(
      store.addr.clone(),
      Rc::new(move |req| {
        let r2 = r2.clone();
        let mid_key = pd_mid_key.clone();
        match req {
          PdRequest::Region(req) => {
            if req.region_key == mid_key {
              pd_mid_calls.set(pd_mid_calls.get() + 1);
              Box::pin(async move {
                sleep(Duration::from_secs(1)).await;
                region_reply(Some(r2))
              })
            } else {
              Box::pin(async move { region_reply(Some(r2)) })
            }
          }
          PdRequest::Scan(_) => Box::pin(async move { PdReply::Scan(Vec::new()) }),
        }
      }),
    )
    .await?;
    let client = pd
      .transport
      .client_for(codec.clone())
      .with_retry_cfg(fast_retry_cfg(3));

    let first = client
      .coprocessor(copr_req(&codec, &[], &[], true, TimeoutBudget::empty()))
      .await?;
    let next = first
      .next_range
      .expect("first page must report the unread remainder");
    assert_eq!(next.start, mid);
    assert_eq!(next.end, end);

    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(150)),
      None,
      None,
    );
    let err = client
      .coprocessor(copr_req(&codec, &[], b"m", true, budget))
      .await
      .expect_err("second page timeout must not complete the stream");
    assert!(
      matches!(err, KvError::Timeout(TimeoutKind::Statement)),
      "unexpected second-page error: {err:?}"
    );
    assert_eq!(mid_calls.get(), 1);

    store.shutdown().await;
    pd.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })
}
