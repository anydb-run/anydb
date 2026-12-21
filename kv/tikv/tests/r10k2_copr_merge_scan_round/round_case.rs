use super::*;

fn extract_i64_li(batch: &CoprBatch) -> Vec<i64> {
  batch
    .row_li_iter()
    .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64))
    .collect()
}

fn merge_resp(
  first: &Cell<bool>,
  current_li: &[Region],
  dataset: &[(Vec<u8>, i64)],
  desc: bool,
  req: &coprocessor::Request,
) -> coprocessor::Response {
  if first.replace(false) {
    return coprocessor::Response {
      region_error: Some(Box::new(errorpb::Error {
        epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
          current_region_li: current_li.to_vec(),
        })),
        ..errorpb::Error::default()
      })),
      ..coprocessor::Response::default()
    };
  }
  let range = &req.range_li[0];
  let val_li = select_rows(dataset, &range.start, &range.end, desc);
  coprocessor::Response {
    data: encode_int_rows(&val_li),
    ..coprocessor::Response::default()
  }
}

fn copr_req(
  range: coprocessor::KeyRange,
  desc: bool,
  single_page: bool,
  budget: TimeoutBudget,
) -> CoprReq {
  let plan = if desc {
    DagPlan::table_scan(1024, Vec::new()).with_desc()
  } else {
    DagPlan::table_scan(1024, Vec::new())
  };
  CoprReq {
    dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
    out_field_li: vec![field_type(SqlType::Int8)],
    task_li: vec![CoprTask {
      region_id: 1,
      store_id: 1,
      range,
    }],
    desc,
    start_ts: 10,
    paging_size: 0,
    is_cache_enabled: false,
    cache_if_match_version: 0,
    req_type: REQ_TYPE_DAG,
    single_region: true,
    single_page,
    read_mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r10k2"),
    budget,
    now: Instant::now(),
  }
}

fn select_rows(dataset: &[(Vec<u8>, i64)], start: &[u8], end: &[u8], desc: bool) -> Vec<i64> {
  let mut val_li: Vec<i64> = dataset
    .iter()
    .filter(|(key, _)| {
      let after_start = start.is_empty() || key.as_slice() >= start;
      let before_end = end.is_empty() || key.as_slice() < end;
      after_start && before_end
    })
    .map(|(_, val)| *val)
    .collect();
  if desc {
    val_li.reverse();
  } else {
    val_li.sort_unstable();
  }
  val_li
}

fn merge_dataset(codec: &KeyspaceCodec) -> Vec<(Vec<u8>, i64)> {
  [
    (b"a".as_slice(), 1_i64),
    (b"m".as_slice(), 2),
    (b"t".as_slice(), 3),
  ]
  .into_iter()
  .map(|(key, val)| (codec.pack_key(key), val))
  .collect()
}

fn spawn_merge_handlers(
  desc: bool,
  current_li: Vec<Region>,
  dataset: Vec<(Vec<u8>, i64)>,
) -> (UnaryHandler, BatchHandler) {
  let first = Rc::new(Cell::new(true));
  let srv_first = Rc::clone(&first);
  let srv_dataset = dataset.clone();
  let batch_current = current_li.clone();
  let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
    let srv_first = Rc::clone(&srv_first);
    let srv_dataset = srv_dataset.clone();
    let current_li = current_li.clone();
    Box::pin(async move {
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
        return Vec::new();
      };
      let resp = merge_resp(&srv_first, &current_li, &srv_dataset, desc, &req);
      unary_frame_bytes(stream_id, &resp)
    })
  });
  let batch_first = Rc::clone(&first);
  let batch_dataset = dataset.clone();
  let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, batch| {
    let first = Rc::clone(&batch_first);
    let dataset = batch_dataset.clone();
    let current_li = batch_current.clone();
    Box::pin(async move {
      let cmd = match batch.cmd {
        Some(batch_req::Cmd::Coprocessor(req)) => {
          batch_resp::Cmd::Coprocessor(merge_resp(&first, &current_li, &dataset, desc, &req))
        }
        _ => batch_resp::Cmd::Empty(Default::default()),
      };
      batch_reply_bytes(stream_id, req_id, BatchResp { cmd: Some(cmd) })
    })
  });
  (on_unary, on_batch)
}

async fn run_merge_task_case(desc: bool, merged_end: Option<&[u8]>) -> TestResult {
  let codec = KeyspaceCodec::new(KeyspaceId::new(31)?, "r10k2");
  let dataset = merge_dataset(&codec);
  let p_start = codec.prefix().to_vec();
  let p_a = codec.pack_key(b"a");
  let p_m = codec.pack_key(b"m");
  let p_end = codec.end_key().to_vec();
  let stale = if desc {
    region_meta(1, p_m.clone(), p_end.clone())
  } else {
    region_meta(1, p_start.clone(), p_m.clone())
  };
  let merged_end_key = match (desc, merged_end) {
    (_, None) => Vec::new(),
    (true, Some(_)) => p_end.clone(),
    (false, Some(_)) => codec.pack_key(b"s"),
  };
  let merged = (p_start.clone(), merged_end_key);
  let mut current_li = vec![pb_region(2, &merged.0, &merged.1, 2)];
  if !merged.1.is_empty() && merged.1.as_slice() < p_end.as_slice() {
    current_li.push(pb_region(3, &merged.1, &p_end, 2));
  }
  let (on_unary, on_batch) = spawn_merge_handlers(desc, current_li, dataset);
  let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
  harness.client.cache().borrow_mut().insert(stale);
  let range = coprocessor::KeyRange {
    start: if desc { p_a } else { p_start },
    end: p_end,
  };
  let budget = TimeoutBudget::empty();
  let batch = harness
    .client
    .coprocessor(copr_req(range, desc, false, budget))
    .await?;
  let got = extract_i64_li(&batch);
  let expected = if desc { vec![3, 2, 1] } else { vec![1, 2, 3] };
  assert_eq!(
    got, expected,
    "task progress desc={desc} merged_end={merged_end:?} lost rows"
  );
  harness.shutdown().await;
  Ok(())
}

#[test]
fn copr_merge_expansion_keeps_rows_in_task_and_single_page() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    for desc in [false, true] {
      for merged_end in [Some(b"s".as_slice()), None] {
        run_merge_task_case(desc, merged_end).await?;
      }
    }

    for desc in [false, true] {
      for merged_end in [Some(b"s".as_slice()), None] {
        let codec = KeyspaceCodec::new(KeyspaceId::new(31)?, "r10k2");
        let dataset = merge_dataset(&codec);
        let p_start = codec.prefix().to_vec();
        let p_a = codec.pack_key(b"a");
        let p_m = codec.pack_key(b"m");
        let p_end = codec.end_key().to_vec();
        let stale = if desc {
          region_meta(1, p_m.clone(), p_end.clone())
        } else {
          region_meta(1, p_start.clone(), p_m.clone())
        };
        let merged_end_key = match (desc, merged_end) {
          (_, None) => Vec::new(),
          (true, Some(_)) => p_end.clone(),
          (false, Some(_)) => codec.pack_key(b"s"),
        };
        let merged = (p_start.clone(), merged_end_key);
        let mut current_li = vec![pb_region(2, &merged.0, &merged.1, 2)];
        if !merged.1.is_empty() && merged.1.as_slice() < p_end.as_slice() {
          current_li.push(pb_region(3, &merged.1, &p_end, 2));
        }
        let (on_unary, on_batch) = spawn_merge_handlers(desc, current_li, dataset);
        let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
        harness.client.cache().borrow_mut().insert(stale);
        let task_start = if desc { p_a } else { p_start };
        let task_end = p_end;
        let mut range = coprocessor::KeyRange {
          start: task_start.clone(),
          end: task_end.clone(),
        };
        let mut got = Vec::new();
        let budget = TimeoutBudget::empty();
        for _ in 0..8 {
          let batch = harness
            .client
            .coprocessor(copr_req(range.clone(), desc, true, budget))
            .await?;
          got.extend(extract_i64_li(&batch));
          let Some(next) = batch.next_range else {
            break;
          };
          if desc {
            if next.start.as_slice() <= task_start.as_slice() {
              break;
            }
            range.end = next.start;
          } else {
            if !task_end.is_empty() && next.end.as_slice() >= task_end.as_slice() {
              break;
            }
            range.start = next.end;
          }
        }
        let expected = if desc { vec![3, 2, 1] } else { vec![1, 2, 3] };
        assert_eq!(
          got, expected,
          "single-page progress desc={desc} merged_end={merged_end:?} lost rows"
        );
        harness.shutdown().await;
      }
    }
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

fn scan_req(begin: &[u8], end: &[u8], limit: u32) -> ScanReq {
  ScanReq {
    begin: begin.to_vec(),
    end: end.to_vec(),
    limit,
    ts: 10,
    mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("r10k2"),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn scan_rows(
  dataset: &[(Vec<u8>, i64)],
  scan: &kvrpcpb::ScanRequest,
  limit: u32,
) -> Vec<kvrpcpb::KvPair> {
  let mut rows: Vec<RawRow> = dataset
    .iter()
    .filter(|(key, _)| {
      if scan.reverse {
        (scan.end_key.is_empty() || key.as_slice() >= scan.end_key.as_slice())
          && (scan.start_key.is_empty() || key.as_slice() < scan.start_key.as_slice())
      } else {
        key.as_slice() >= scan.start_key.as_slice()
          && (scan.end_key.is_empty() || key.as_slice() < scan.end_key.as_slice())
      }
    })
    .map(|(key, val)| (key.clone(), val.to_be_bytes().to_vec()))
    .collect();
  rows.sort_by(|left, right| left.0.cmp(&right.0));
  let take = usize::try_from(limit).unwrap_or(usize::MAX).min(rows.len());
  rows.truncate(take);
  if scan.reverse {
    rows.reverse();
  }
  rows
    .into_iter()
    .map(|(key, value)| kvrpcpb::KvPair {
      key,
      value,
      ..kvrpcpb::KvPair::default()
    })
    .collect()
}

fn spawn_scan_lock_handlers(
  dataset: Vec<(Vec<u8>, u64)>,
  locked: Rc<RefCell<HashSet<u64>>>,
  scan_cnt: Option<Rc<Cell<u32>>>,
) -> (UnaryHandler, BatchHandler) {
  let batch_dataset: Vec<(Vec<u8>, i64)> = dataset
    .iter()
    .map(|(key, val)| (key.clone(), i64::try_from(*val).unwrap_or(0)))
    .collect();
  let lock_key_map: HashMap<u64, Vec<u8>> = dataset
    .iter()
    .enumerate()
    .map(|(idx, (key, _))| (u64::try_from(idx + 1).unwrap_or(1), key.clone()))
    .collect();
  let srv_locked = Rc::clone(&locked);
  let srv_dataset = batch_dataset;
  let srv_lock_key = lock_key_map;
  let srv_scan_cnt = scan_cnt.clone();
  let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, req| {
    let srv_locked = Rc::clone(&srv_locked);
    let srv_dataset = srv_dataset.clone();
    let srv_lock_key = srv_lock_key.clone();
    let srv_scan_cnt = srv_scan_cnt.clone();
    Box::pin(async move {
      let cmd = match req.cmd.as_ref() {
        Some(batch_req::Cmd::Scan(call)) => {
          if let Some(cnt) = &srv_scan_cnt {
            cnt.set(cnt.get().saturating_add(1));
          }
          let region_id = call.context.as_ref().map_or(0, |ctx| ctx.region_id);
          if srv_locked.borrow_mut().insert(region_id) {
            let key = srv_lock_key.get(&region_id).cloned().unwrap_or_default();
            batch_resp::Cmd::Scan(ScanResponse {
              error: Some(Box::new(KeyError {
                locked: Some(Box::new(lock_info(key))),
                ..KeyError::default()
              })),
              ..ScanResponse::default()
            })
          } else {
            let pair_li = scan_rows(&srv_dataset, call, call.limit);
            batch_resp::Cmd::Scan(ScanResponse {
              pair_li,
              ..ScanResponse::default()
            })
          }
        }
        Some(batch_req::Cmd::CheckTxnStatus(_)) => {
          batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
            action: Action::TtlExpireRollback as i32,
            ..CheckTxnStatusResponse::default()
          })
        }
        Some(batch_req::Cmd::ResolveLock(_)) => {
          batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())
        }
        _ => batch_resp::Cmd::Empty(Default::default()),
      };
      batch_reply_bytes(stream_id, req_id, BatchResp { cmd: Some(cmd) })
    })
  });
  let on_unary: UnaryHandler = Rc::new(|stream_id, _raw| {
    let resp = coprocessor::Response::default();
    Box::pin(async move { unary_frame_bytes(stream_id, &resp) })
  });
  (on_unary, on_batch)
}

fn seed_lock_regions(client: &TiKvClient, codec: &KeyspaceCodec, keys: &[Vec<u8>]) {
  let mut cache = client.cache().borrow_mut();
  for (idx, key) in keys.iter().enumerate() {
    let id = u64::try_from(idx + 1).unwrap_or(1);
    let start = if idx == 0 {
      Vec::new()
    } else {
      codec.pack_key(key)
    };
    let end = match keys.get(idx + 1) {
      Some(next) => codec.pack_key(next),
      None => Vec::new(),
    };
    cache.insert(region_meta(id, start, end));
  }
}

fn locked_copr_resp(
  locked: &RefCell<HashSet<u64>>,
  lock_key: &HashMap<u64, Vec<u8>>,
  req: &coprocessor::Request,
) -> coprocessor::Response {
  let region_id = req.context.as_ref().map_or(0, |ctx| ctx.region_id);
  if locked.borrow_mut().insert(region_id) {
    let key = lock_key.get(&region_id).cloned().unwrap_or_default();
    coprocessor::Response {
      locked: Some(Box::new(lock_info(key))),
      ..coprocessor::Response::default()
    }
  } else {
    coprocessor::Response {
      data: encode_int_rows(&[i64::try_from(region_id).unwrap_or(0)]),
      ..coprocessor::Response::default()
    }
  }
}

#[test]
fn scan_and_copr_reset_round_across_twenty_regions() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let key_li: Vec<Vec<u8>> = (0..20)
      .map(|idx| format!("k{idx:02}").into_bytes())
      .collect();
    let codec = KeyspaceCodec::new(KeyspaceId::new(32)?, "r10k2");
    let dataset: Vec<(Vec<u8>, u64)> = key_li
      .iter()
      .enumerate()
      .map(|(idx, key)| (codec.pack_key(key), idx as u64))
      .collect();

    for reverse in [false, true] {
      let locked = Rc::new(RefCell::new(HashSet::new()));
      let (on_unary, on_batch) = spawn_scan_lock_handlers(dataset.clone(), locked, None);
      let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
      seed_lock_regions(&harness.client, &codec, &key_li);
      let pair_li = if reverse {
        harness.client.scan_reverse(scan_req(&[], &[], 100)).await?
      } else {
        harness.client.scan(scan_req(&[], &[], 100)).await?
      };
      let logical = pair_li
        .into_iter()
        .map(|(_, value)| i64::from_be_bytes(value.as_slice().try_into().expect("value bytes")))
        .collect::<Vec<_>>();
      let expected = if reverse {
        (0..20).rev().collect::<Vec<i64>>()
      } else {
        (0..20).collect::<Vec<i64>>()
      };
      assert_eq!(
        logical, expected,
        "reverse={reverse} lost or duplicated rows"
      );
      harness.shutdown().await;
    }

    for desc in [false, true] {
      let locked = Rc::new(RefCell::new(HashSet::new()));
      let srv_locked = Rc::clone(&locked);
      let srv_lock_key: HashMap<u64, Vec<u8>> = dataset
        .iter()
        .enumerate()
        .map(|(idx, (key, _))| (u64::try_from(idx + 1).unwrap_or(1), key.clone()))
        .collect();
      let batch_lock_key = srv_lock_key.clone();
      let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, req| {
        let srv_locked = Rc::clone(&srv_locked);
        let srv_lock_key = batch_lock_key.clone();
        Box::pin(async move {
          let cmd = match req.cmd.as_ref() {
            Some(batch_req::Cmd::Coprocessor(copr)) => {
              batch_resp::Cmd::Coprocessor(locked_copr_resp(&srv_locked, &srv_lock_key, copr))
            }
            Some(batch_req::Cmd::CheckTxnStatus(_)) => {
              batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
                action: Action::TtlExpireRollback as i32,
                ..CheckTxnStatusResponse::default()
              })
            }
            Some(batch_req::Cmd::ResolveLock(_)) => {
              batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())
            }
            _ => batch_resp::Cmd::Empty(Default::default()),
          };
          let _ = srv_locked.borrow();
          batch_reply_bytes(stream_id, req_id, BatchResp { cmd: Some(cmd) })
        })
      });
      let srv_locked = Rc::clone(&locked);
      let on_unary: UnaryHandler = Rc::new(move |stream_id, raw| {
        let srv_locked = Rc::clone(&srv_locked);
        let srv_lock_key = srv_lock_key.clone();
        Box::pin(async move {
          let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
            return Vec::new();
          };
          let resp = locked_copr_resp(&srv_locked, &srv_lock_key, &req);
          unary_frame_bytes(stream_id, &resp)
        })
      });
      let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
      seed_lock_regions(&harness.client, &codec, &key_li);
      let range = coprocessor::KeyRange {
        start: codec.prefix().to_vec(),
        end: codec.end_key().to_vec(),
      };
      let batch = harness
        .client
        .coprocessor(copr_req(range, desc, false, TimeoutBudget::empty()))
        .await?;
      let got = extract_i64_li(&batch);
      let expected = if desc {
        (1..=20_i64).rev().collect::<Vec<_>>()
      } else {
        (1..=20_i64).collect::<Vec<_>>()
      };
      assert_eq!(got, expected, "copr desc={desc} lost or duplicated rows");
      harness.shutdown().await;
    }
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn persistent_lock_at_one_position_still_aborts_at_round_limit() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(34)?, "r10k2");
    let key = codec.pack_key(b"hot");
    let cnt = Rc::new(Cell::new(0_u32));
    let srv_cnt = Rc::clone(&cnt);
    let srv_key = key.clone();
    let on_batch: BatchHandler = Rc::new(move |stream_id, req_id, req| {
      let srv_cnt = Rc::clone(&srv_cnt);
      let srv_key = srv_key.clone();
      Box::pin(async move {
        let cmd = match req.cmd.as_ref() {
          Some(batch_req::Cmd::Scan(_)) => {
            srv_cnt.set(srv_cnt.get().saturating_add(1));
            batch_resp::Cmd::Scan(ScanResponse {
              error: Some(Box::new(KeyError {
                locked: Some(Box::new(lock_info(srv_key.clone()))),
                ..KeyError::default()
              })),
              ..ScanResponse::default()
            })
          }
          Some(batch_req::Cmd::CheckTxnStatus(_)) => {
            batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
              action: Action::TtlExpireRollback as i32,
              ..CheckTxnStatusResponse::default()
            })
          }
          Some(batch_req::Cmd::ResolveLock(_)) => {
            batch_resp::Cmd::ResolveLock(ResolveLockResponse::default())
          }
          _ => batch_resp::Cmd::Empty(Default::default()),
        };
        batch_reply_bytes(stream_id, req_id, BatchResp { cmd: Some(cmd) })
      })
    });
    let on_unary: UnaryHandler = Rc::new(|stream_id, _raw| {
      let resp = coprocessor::Response::default();
      Box::pin(async move { unary_frame_bytes(stream_id, &resp) })
    });
    let harness = Harness::new(codec.clone(), on_unary, on_batch).await?;
    harness
      .client
      .cache()
      .borrow_mut()
      .insert(region_meta(1, Vec::new(), Vec::new()));
    let err = harness
      .client
      .scan(scan_req(&[], &[], 10))
      .await
      .expect_err("persistent lock must abort");
    assert!(
      matches!(err, KvError::KeyLocked(_)),
      "unexpected persistent lock error: {err:?}"
    );
    assert_eq!(
      cnt.get(),
      17,
      "same-position lock must hit MAX_REQUEST_ROUND=16 retry bound"
    );
    harness.shutdown().await;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}
