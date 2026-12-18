//! Transaction commit shapes, reads, timeouts and mock client contracts.

use std::{error, rc::Rc, slice, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  CommitKind, DEFAULT_LOCK_TTL_MS, GetReq, KvClient, KvError, MutationEntry, ReadMode, TxnCfg,
  TxnMode,
  rpc::{CommitReq, KvTxnRpc, PessimisticReq, PrewriteReq},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

fn cfg(mode: TxnMode, read_mode: ReadMode) -> TxnCfg {
  TxnCfg {
    mode,
    read_mode,
    ..TxnCfg::new()
  }
}

#[test]
fn one_phase_commit_is_atomic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"1");
    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&key, b"v1")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::OnePc);

    let reader = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"v1".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn multi_region_commit_uses_async_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let split = codec.pack_key(&row_key(1024, b"m"));
    assert!(cluster.split_region(&split).is_some());
    let low = row_key(1024, b"a");
    let high = row_key(1024, b"z");
    assert_eq!(
      cluster.region_cnt(&codec.pack_key(&low), &codec.pack_key(&high)),
      2
    );
    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&low, b"1")?;
    txn.put(&high, b"2")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::AsyncCommit);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn optimistic_pipelined_flush_and_buffer_read() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"pipe");
    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&key, b"flushed")?;
    assert_eq!(txn.flush_chunk().await?, 1);
    assert!(txn.state().is_flushed());
    assert_eq!(txn.state().generation, 1);
    let value_li = txn.buffer_batch_get(slice::from_ref(&key)).await?;
    assert_eq!(value_li[0], Some(b"flushed".to_vec()));
    let second = row_key(1024, b"pipe2");
    txn.put(&second, b"late")?;
    txn.commit().await?;
    let reader = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"flushed".to_vec()));
    assert_eq!(reader.get(&second).await?, Some(b"late".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn flushed_key_deduplicates_and_preserves_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let first = row_key(1024, b"dedup-a");
    let second = row_key(1024, b"dedup-b");
    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&first, b"1")?;
    txn.put(&second, b"2")?;
    txn.flush_chunk().await?;
    txn.put(&first, b"3")?;
    txn.flush_chunk().await?;
    assert_eq!(
      txn.state().flushed_key_li(),
      &[first.clone(), second.clone()]
    );
    assert!(txn.state().is_flushed_key(&first));
    txn.commit().await?;
    let reader = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&first).await?, Some(b"3".to_vec()));
    assert_eq!(reader.get(&second).await?, Some(b"2".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn stale_read_falls_back_to_leader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"stale");
    let mut writer = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"fresh")?;
    writer.commit().await?;

    cluster.set_stale_not_ready(true);
    let reader = begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Optimistic, ReadMode::StaleRead),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"fresh".to_vec()));
    assert_eq!(cluster.stale_fallback_cnt(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_client_prewrite_then_commit_writes_prewritten_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let kept = row_key(1024, b"prewrite");
    let removed = row_key(1024, b"removed");
    let start_ts = cluster.tso_one();
    let mutation_li = vec![
      MutationEntry::put(&kept, b"prewritten"),
      MutationEntry::delete(&removed),
    ];
    client
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(mutation_li),
        primary: kept.clone(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: 1_000,
        txn_size: 2,
        min_commit_ts: 0,
        try_one_pc: false,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let commit_ts = cluster.tso_one();
    client
      .commit(CommitReq {
        key_li: vec![kept.clone(), removed.clone()],
        start_ts,
        commit_ts,
        primary: kept.clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let reader = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&kept).await?, Some(b"prewritten".to_vec()));
    assert_eq!(reader.get(&removed).await?, None);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_client_stale_read_falls_back_to_leader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"stale-direct");
    let mut writer = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"value")?;
    writer.commit().await?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let ts = cluster.tso_one();
    cluster.set_stale_not_ready(true);
    for mode in [ReadMode::StaleRead, ReadMode::Follower] {
      let value_li = client
        .get(GetReq {
          key_li: vec![key.clone()],
          ts,
          mode,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      assert_eq!(value_li[0], Some(b"value".to_vec()));
    }
    assert_eq!(cluster.stale_fallback_cnt(), 2);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

fn prewrite_req(key: &[u8], assertion: Option<Assertion>, start_ts: u64) -> PrewriteReq {
  PrewriteReq {
    mutation_li: Rc::new(vec![match assertion {
      Some(assertion) => MutationEntry::put(key, b"next").with_assertion(assertion),
      None => MutationEntry::put(key, b"next"),
    }]),
    primary: key.to_vec(),
    secondary_li: Vec::new(),
    start_ts,
    lock_ttl: DEFAULT_LOCK_TTL_MS,
    txn_size: 1,
    min_commit_ts: 0,
    try_one_pc: false,
    use_async_commit: false,
    max_commit_ts: 0,
    for_update_ts: 0,
    txn_source: 0,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
    request_source: None,
  }
}

#[test]
fn mock_prewrite_enforces_assertion_and_write_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let key = row_key(1024, b"assert");
    let physical = codec.pack_key(&key);
    cluster.commit_write(vec![(physical.clone(), Some(b"old".to_vec()))], 1, 2, 0);

    let not_exist = client
      .prewrite(prewrite_req(&key, Some(Assertion::NotExist), 10))
      .await;
    assert!(matches!(not_exist, Err(KvError::AlreadyExist)));

    let missing = row_key(1024, b"absent");
    let exist = client
      .prewrite(prewrite_req(&missing, Some(Assertion::Exist), 10))
      .await;
    assert!(matches!(exist, Err(KvError::Conflict)));

    let present = client
      .prewrite(prewrite_req(&key, Some(Assertion::Exist), 10))
      .await;
    assert!(present.is_ok());

    // A version committed after `start_ts` is a write conflict even without an
    // assertion, matching TiKV's optimistic prewrite check.
    let stale = client.prewrite(prewrite_req(&key, None, 1)).await;
    assert!(matches!(stale, Err(KvError::Conflict)));
    Ok(())
  })
}

#[test]
fn pessimistic_prewrite_checks_assertions_at_the_update_timestamp() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let key = row_key(1024, b"locked");
    let physical = codec.pack_key(&key);

    // Lock the key at `start_ts` 10 while its `for_update_ts` is already 30.
    client
      .pessimistic_lock(PessimisticReq {
        key_li: vec![key.clone()],
        held_key_li: Vec::new(),
        primary: key.clone(),
        start_ts: 10,
        lock_ttl: DEFAULT_LOCK_TTL_MS,
        for_update_ts: 30,
        wait_timeout: -1,
        force_single: false,
        return_value: false,
        first_lock: true,
        is_shared: false,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;

    // A concurrent transaction commits the key between `start_ts` and
    // `for_update_ts`; the assertion must observe it at the later timestamp.
    cluster.commit_write(vec![(physical, Some(b"raced".to_vec()))], 15, 20, 0);
    let req = PrewriteReq {
      for_update_ts: 30,
      ..prewrite_req(&key, Some(Assertion::NotExist), 10)
    };
    assert!(matches!(
      client.prewrite(req).await,
      Err(KvError::AlreadyExist)
    ));
    Ok(())
  })
}

#[test]
fn scan_layers_buffered_puts_and_deletes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let a = row_key(1024, b"a");
    let b = row_key(1024, b"b");
    let c = row_key(1024, b"c");
    let d = row_key(1024, b"d");
    let mut seed = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    seed.put(&b, b"2")?;
    seed.put(&c, b"3")?;
    seed.commit().await?;

    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&a, b"1")?;
    txn.delete(&c)?;
    txn.put(&d, b"4")?;

    let begin = row_key(1024, b"a");
    let end = row_key(1024, b"e");
    let rows = txn.scan(&begin, &end, 16).await?;
    assert_eq!(
      rows,
      vec![
        (a.clone(), b"1".to_vec()),
        (b.clone(), b"2".to_vec()),
        (d.clone(), b"4".to_vec()),
      ]
    );
    let head = txn.scan(&begin, &end, 2).await?;
    assert_eq!(head, vec![(a, b"1".to_vec()), (b.clone(), b"2".to_vec())]);
    let tail = txn.scan_reverse(&begin, &end, 16).await?;
    assert_eq!(
      tail,
      vec![
        (d, b"4".to_vec()),
        (b.clone(), b"2".to_vec()),
        (row_key(1024, b"a"), b"1".to_vec()),
      ]
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn scan_with_empty_end_layers_the_write_buffer() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let a = row_key(1024, b"a");
    let b = row_key(1024, b"b");
    let c = row_key(1024, b"c");
    let d = row_key(1024, b"d");
    let mut seed = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    seed.put(&b, b"2")?;
    seed.put(&c, b"3")?;
    seed.commit().await?;

    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&a, b"1")?;
    txn.delete(&c)?;
    txn.put(&d, b"4")?;

    // An empty upper bound is the unbounded convention, so buffered mutations
    // must survive in both directions instead of being filtered out.
    let begin = row_key(1024, b"a");
    let rows = txn.scan(&begin, b"", 16).await?;
    assert_eq!(
      rows,
      vec![
        (a.clone(), b"1".to_vec()),
        (b.clone(), b"2".to_vec()),
        (d.clone(), b"4".to_vec()),
      ]
    );
    let tail = txn.scan_reverse(&begin, b"", 16).await?;
    assert_eq!(
      tail,
      vec![(d, b"4".to_vec()), (b, b"2".to_vec()), (a, b"1".to_vec()),]
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn scan_with_zero_limit_skips_the_backend() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"a");
    let mut seed = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    seed.put(&key, b"1")?;
    seed.commit().await?;

    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&row_key(1024, b"b"), b"2")?;
    let before = cluster.scan_call_cnt();
    assert!(txn.scan(&key, b"", 0).await?.is_empty());
    assert!(txn.scan_reverse(&key, b"", 0).await?.is_empty());
    assert_eq!(cluster.scan_call_cnt(), before);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn scan_after_pipelined_flush_reads_own_writes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"pipe");
    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&key, b"flushed")?;
    txn.flush_chunk().await?;
    assert_eq!(
      txn.scan(&key, b"", 16).await?,
      [(key.clone(), b"flushed".to_vec())]
    );
    txn.put(&key, b"newer")?;
    assert_eq!(
      txn.scan(&key, b"", 16).await?,
      [(key.clone(), b"newer".to_vec())]
    );
    txn.delete(&key)?;
    assert!(txn.scan(&key, b"", 16).await?.is_empty());
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
