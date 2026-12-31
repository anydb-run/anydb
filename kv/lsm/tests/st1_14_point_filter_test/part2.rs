use super::*;

#[hio::test]
async fn st1_14_cold_coalesced_window_records_single_access_and_preserves_tinylfu_one_hit_filter()
-> TestResult {
  const SHARD: u64 = 143;
  let opts = ScanOpts {
    reverse: false,
    limit: usize::MAX,
    prefetch_blocks: 4,
    data_cache_hint: CacheHint::Normal,
  };
  let obj = CountingObj::new();
  let info = build_big_sst(SHARD, &obj).await?;
  obj.set_data_end(info.filter_off);

  // 1. Cold scan records one access per block; warm repeat hits cache.
  let dir_cold = unique_dir("cold-access");
  let probe_cold = AccessProbe::default();
  let cache_cold = open_picker_cache(&dir_cold, probe_cold.clone()).await?;
  let engine_cold = open_gated_engine(SHARD, 2, &obj, cache_cold.clone()).await?;
  probe_cold.reset();
  obj.reset();
  let cold_rows = engine_cold.scan_coalesced(b"", b"", opts).await?;
  assert_eq!(cold_rows.len(), 4096);
  assert_eq!(cold_rows[0].0, info.first_key);
  assert_eq!(cold_rows[0].1.len(), info.val_len);
  assert_eq!(cold_rows[cold_rows.len() - 1].0, info.last_key);
  let cold_data_reads = obj.data_reads.get();
  assert!(
    cold_data_reads >= 1 && cold_data_reads * 4 < info.block_cnt,
    "expected coalesced data reads, got {cold_data_reads}"
  );
  assert_cold_single_access(&probe_cold, info.block_cnt);
  assert_eq!(probe_cold.record_calls.get(), (info.block_cnt + 3) as u64);

  obj.reset();
  let warm_rows = engine_cold.scan_coalesced(b"", b"", opts).await?;
  assert_eq!(warm_rows, cold_rows);
  assert_eq!(obj.range_reads.get(), 0, "warm scan must hit cache");
  for (key, &cnt) in probe_cold.counts.borrow().iter() {
    assert_eq!(cnt, 2, "warm block {key:?} recorded {cnt} accesses");
  }
  drop(warm_rows);
  drop(cold_rows);

  // 2. Cold cache eviction rejects 1-hit data blocks through TinyLfuAdmit.
  drop(engine_cold);
  let dir_evict = unique_dir("tinylfu-evict");
  let probe_evict = AccessProbe::default();
  let cache_evict = open_picker_cache(&dir_evict, probe_evict.clone()).await?;
  let engine_evict = open_gated_engine(SHARD, 3, &obj, cache_evict.clone()).await?;
  probe_evict.reset();
  obj.reset();
  let cold_evict = engine_evict.scan_coalesced(b"", b"", opts).await?;
  assert_eq!(cold_evict.len(), 4096);
  drop(cold_evict);
  assert_cold_single_access(&probe_evict, info.block_cnt);
  cache_evict.set_mem_max_byte(0);
  cache_evict.try_drain_writes().await?;
  let stats = cache_evict.stats();
  assert!(
    stats.write_rejected * 10 >= info.block_cnt as u64 * 9
      && stats.write_rejected <= info.block_cnt as u64,
    "TinyLfu must reject 1-hit cold data blocks on eviction: {stats:?}"
  );
  assert_eq!(probe_evict.admit_calls.get(), (info.block_cnt + 3) as u64);
  assert!(
    stats.write_flushed >= 3
      && stats.write_flushed + stats.write_rejected == (info.block_cnt + 3) as u64,
    "footer, filter, index must spill: {stats:?}"
  );

  cache_cold.close().await?;
  cache_evict.close().await?;
  let _ = (
    fs::remove_dir_all(&dir_cold),
    fs::remove_dir_all(&dir_evict),
  );
  Ok(())
}

#[hio::test]
async fn st1_14_hundred_concurrent_cold_window_coalesces_once_and_recovers_on_leader_cancel()
-> TestResult {
  const SHARD: u64 = 144;
  let obj = CountingObj::new();
  let (expected, filter_off) = build_small_gated_sst(SHARD, &obj).await?;
  obj.set_data_end(filter_off);
  let opts = ScanOpts {
    reverse: false,
    limit: 64,
    prefetch_blocks: 4,
    data_cache_hint: CacheHint::Normal,
  };

  // 1. 100 concurrent readers coalesce onto one cold coalesced data window.
  let (dir_many, dir_cancel) = (unique_dir("coalesce-100"), unique_dir("cancel-leader"));
  let cache_many = open_picker_cache(&dir_many, AccessProbe::default()).await?;
  let engine_many = open_gated_engine(SHARD, 2, &obj, cache_many.clone()).await?;
  obj.reset();
  obj.arm_gate(filter_off);
  let mut many = Vec::with_capacity(100);
  for _ in 0..100 {
    let eng = engine_many.clone();
    many.push(spawn_local(async move {
      eng.scan_coalesced(b"", b"", opts).await
    }));
  }
  wait_until(|| obj.gate_started() >= 1 && cache_many.stats().coalesced_join + 1 >= 100).await?;
  obj.release_gate();
  for task in many {
    assert_eq!(timeout(Duration::from_secs(5), task).await???, expected);
  }
  assert_eq!(obj.gate_started(), 1);
  assert_eq!(obj.data_reads.get(), 1);

  // 2. Cancelling a gated leader hands off to a coalesced waiter.
  drop(engine_many);
  let cache_cancel = open_picker_cache(&dir_cancel, AccessProbe::default()).await?;
  let engine_cancel = open_gated_engine(SHARD, 3, &obj, cache_cancel.clone()).await?;
  obj.reset();
  obj.arm_gate(filter_off);
  let leader_eng = engine_cancel.clone();
  let leader = spawn_local(async move { leader_eng.scan_coalesced(b"", b"", opts).await });
  wait_until(|| obj.gate_started() > 0).await?;

  let joins_before = cache_cancel.stats().coalesced_join;
  let mut waiters = Vec::with_capacity(4);
  for _ in 0..4 {
    let eng = engine_cancel.clone();
    waiters.push(spawn_local(async move {
      eng.scan_coalesced(b"", b"", opts).await
    }));
  }
  wait_until(|| cache_cancel.stats().coalesced_join >= joins_before + 4).await?;

  leader.cancel();
  assert!(
    timeout(Duration::from_secs(5), leader)
      .await?
      .unwrap_or_cancel()
      .is_none()
  );
  wait_until(|| obj.gate_started() >= 2).await?;
  assert_eq!(obj.gate_started(), 2);

  obj.release_gate();
  for waiter in waiters {
    assert_eq!(timeout(Duration::from_secs(5), waiter).await???, expected);
  }
  assert_eq!(obj.data_reads.get(), 2);

  cache_many.close().await?;
  cache_cancel.close().await?;
  let _ = (
    fs::remove_dir_all(&dir_many),
    fs::remove_dir_all(&dir_cancel),
  );
  Ok(())
}
