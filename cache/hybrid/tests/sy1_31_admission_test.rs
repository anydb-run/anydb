//! Regression tests for `SY1_31`: unified `put` vs `get_or_load` semantics under
//! `WriteOnEviction` and single-boundary admission/throttling across both policies.

use core::{cell::Cell, fmt::Display};
use std::{env, fs, path::PathBuf, process, rc::Rc};

use anydb_cache_hybrid::{HybridCache, TinyLfuAdmit, open_region_cache};
use anydb_mock_cache::conformance::{ConformanceWritePolicy, verify_write_policy_put_contract};
use anydb_mock_obj::MemObjStore;
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheHint, CacheResult,
};
use anydb_spi_type::ShardId;
use hio_buf::AlignedBuf;
use hio_cache::{
  AdmissionPicker, BlockKey as HioBlockKey, CacheHint as HioCacheHint, HybridCfg, RegionCfg,
  WritePolicy,
};

fn temp_dir(prefix: &str, tag: &str) -> PathBuf {
  let dir = env::temp_dir().join(format!("{prefix}-{tag}-{}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  dir
}

fn make_key(sst_id: u64, block_off: u64, block_len: u32) -> BlockKey {
  BlockKey {
    shard: ShardId::new(1),
    sst_id,
    block_off,
    block_len,
    kind: BlockKind::Data,
  }
}

struct CountingPicker<P> {
  inner: P,
  record_calls: Rc<Cell<u64>>,
  admit_calls: Rc<Cell<u64>>,
}

impl<P: AdmissionPicker> AdmissionPicker for CountingPicker<P> {
  fn record_access(&self, key: HioBlockKey) {
    self.record_calls.set(self.record_calls.get() + 1);
    self.inner.record_access(key);
  }

  fn admit(&self, key: HioBlockKey, byte_len: usize, hint: HioCacheHint) -> bool {
    self.admit_calls.set(self.admit_calls.get() + 1);
    self.inner.admit(key, byte_len, hint)
  }
}

struct FixedLoader {
  payload: Vec<u8>,
}

impl BlockLoader for FixedLoader {
  async fn load(&self, _key: BlockKey) -> CacheResult<AlignedBuf> {
    Ok(AlignedBuf::from_slice(&self.payload))
  }
}

fn test_fail<T>(msg: impl Display) -> Result<T, String> {
  Err(msg.to_string())
}

#[test]
fn sy1_31_write_on_eviction_put_matches_get_or_load_with_tinylfu() {
  let rt = match hio::Runtime::new() {
    Ok(rt) => rt,
    Err(err) => {
      assert_eq!(err.to_string(), "");
      return;
    }
  };
  let dir = temp_dir("anydb-hybrid-sy1-31", "unify-put-load");
  let res: Result<(), String> = rt.block_on(async {
    let driver = hio::try_current_driver().ok_or_else(|| "missing hio driver".to_string())?;
    let cfg = RegionCfg::new(&dir, 2, 128 * 1024)
      .with_write_buf_byte(0)
      .with_direct(false);
    let disk = open_region_cache(driver, cfg)
      .await
      .map_err(|e| format!("open disk: {e}"))?;

    let record_calls = Rc::new(Cell::new(0_u64));
    let admit_calls = Rc::new(Cell::new(0_u64));
    let picker = CountingPicker {
      inner: Rc::new(TinyLfuAdmit::new(256)),
      record_calls: Rc::clone(&record_calls),
      admit_calls: Rc::clone(&admit_calls),
    };
    let cache = HybridCache::with_cfg(
      HybridCfg::new(16 * 4096)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_throttle(64 * 1024, 4096),
      disk,
      MemObjStore::new(),
      picker,
    );

    let k_put = make_key(11, 0, 4096);
    let k_load = make_key(11, 4096, 4096);
    let data = vec![0x4b_u8; 4096];
    let loader = FixedLoader {
      payload: data.clone(),
    };

    // First-time `Normal` put and `get_or_load` both admit into memory S3Fifo without entry `admit`/`throttle`.
    verify_write_policy_put_contract(
      &cache,
      &loader,
      ConformanceWritePolicy::WriteOnEviction,
      k_put,
      k_load,
      &data,
    )
    .await
    .map_err(|e| e.to_string())?;
    if admit_calls.get() != 0 {
      return test_fail(format!(
        "resident WriteOnEviction entries must trigger 0 admit calls before eviction, got {}",
        admit_calls.get()
      ));
    }
    if cache.stat().throttle_cnt != 0 {
      return test_fail("resident WriteOnEviction entries must trigger 0 throttle checks");
    }

    // Replacing an existing resident key must not trigger eviction `enqueue` or extra `admit`.
    let replaced = cache
      .put(
        k_put,
        AlignedBuf::from_slice(&[0x5c_u8; 4096]),
        CacheHint::Normal,
      )
      .map_err(|e| format!("replace put: {e}"))?;
    if replaced != AdmitDecision::Admit || admit_calls.get() != 0 {
      return test_fail("replacing resident WriteOnEviction entry must not run eviction admit");
    }

    // Shrinking memory evicts k_put (freq 2 -> admitted) and k_load (freq 1 -> rejected once).
    cache.set_mem_max_byte(0);
    cache
      .try_drain_writes()
      .await
      .map_err(|e| format!("drain: {e}"))?;
    if admit_calls.get() != 2 {
      return test_fail(format!(
        "expected exactly 1 admit call per evicted block (total 2), got {}",
        admit_calls.get()
      ));
    }
    if cache.stats().write_rejected != 1 {
      return test_fail(format!(
        "expected freq-1 k_load rejected once on eviction, got write_rejected={}",
        cache.stats().write_rejected
      ));
    }
    cache.close().await.map_err(|e| format!("close: {e}"))?;
    Ok(())
  });
  let _ = fs::remove_dir_all(&dir);
  assert_eq!(res, Ok(()));
}

#[test]
fn sy1_31_meta_high_1000_prefetch_runs_single_admit_and_throttle() {
  let rt = match hio::Runtime::new() {
    Ok(rt) => rt,
    Err(err) => {
      assert_eq!(err.to_string(), "");
      return;
    }
  };
  let dir_woe = temp_dir("anydb-hybrid-sy1-31", "meta-1000-woe");
  let dir_wt = temp_dir("anydb-hybrid-sy1-31", "meta-wt");
  let res: Result<(), String> = rt.block_on(async {
    let driver = hio::try_current_driver().ok_or_else(|| "missing hio driver".to_string())?;

    // 1. WriteOnEviction: 1000 MetaHigh tail blocks trigger exactly 1000 admit & throttle checks.
    let disk_woe = open_region_cache(
      Rc::clone(&driver),
      RegionCfg::new(&dir_woe, 4, 8 * 1024 * 1024)
        .with_write_buf_byte(64 * 1024)
        .with_direct(false),
    )
    .await
    .map_err(|e| format!("open disk_woe: {e}"))?;

    let record_woe = Rc::new(Cell::new(0_u64));
    let admit_woe = Rc::new(Cell::new(0_u64));
    let picker_woe = CountingPicker {
      inner: hio_cache::AlwaysAdmit,
      record_calls: Rc::clone(&record_woe),
      admit_calls: Rc::clone(&admit_woe),
    };
    let cache_woe = HybridCache::with_cfg(
      HybridCfg::new(32 * 4096)
        .with_write_policy(WritePolicy::WriteOnEviction)
        .with_write_queue_bounds(1024, 8 * 1024 * 1024)
        .with_write_throttle(1_000_000, 500 * 4096),
      disk_woe,
      MemObjStore::new(),
      picker_woe,
    );

    let payload = [0x6d_u8; 4096];
    for idx in 0_u64..1000 {
      let key = make_key(77, idx * 4096, 4096);
      let dec = cache_woe
        .put(key, AlignedBuf::from_slice(&payload), CacheHint::MetaHigh)
        .map_err(|e| format!("put woe {idx}: {e}"))?;
      if dec != AdmitDecision::Admit {
        return test_fail(format!("WriteOnEviction MetaHigh {idx} returned {dec:?}"));
      }
    }
    cache_woe.set_mem_max_byte(0);
    cache_woe
      .try_drain_writes()
      .await
      .map_err(|e| format!("drain woe: {e}"))?;

    let st_woe = cache_woe.stats();
    if admit_woe.get() != 1000 {
      return test_fail(format!(
        "expected exactly 1000 admit calls for 1000 MetaHigh blocks, got {}",
        admit_woe.get()
      ));
    }
    if record_woe.get() != 1000 {
      return test_fail(format!(
        "expected exactly 1000 record_access calls, got {}",
        record_woe.get()
      ));
    }
    if st_woe.write_throttled == 0 || st_woe.write_flushed == 0 {
      return test_fail(format!(
        "expected non-zero flushed ({}) and throttled ({}) across 1000 blocks",
        st_woe.write_flushed, st_woe.write_throttled
      ));
    }
    if st_woe.write_flushed + st_woe.write_throttled + st_woe.write_dropped != 1000 {
      return test_fail(format!(
        "expected exactly 1000 single-pass throttle outcomes, got flushed={} throttled={} dropped={}",
        st_woe.write_flushed, st_woe.write_throttled, st_woe.write_dropped
      ));
    }
    cache_woe.close().await.map_err(|e| format!("close woe: {e}"))?;

    // 2. WriteThrough: N MetaHigh blocks call admit synchronously once at entry and never again in WriteSink.
    let disk_wt = open_region_cache(
      driver,
      RegionCfg::new(&dir_wt, 2, 1024 * 1024)
        .with_write_buf_byte(64 * 1024)
        .with_direct(false),
    )
    .await
    .map_err(|e| format!("open disk_wt: {e}"))?;
    let admit_wt = Rc::new(Cell::new(0_u64));
    let cache_wt = HybridCache::with_cfg(
      HybridCfg::new(64 * 4096)
        .with_write_policy(WritePolicy::WriteThrough)
        .with_write_queue_bounds(64, 1024 * 1024),
      disk_wt,
      MemObjStore::new(),
      CountingPicker {
        inner: hio_cache::AlwaysAdmit,
        record_calls: Rc::new(Cell::new(0)),
        admit_calls: Rc::clone(&admit_wt),
      },
    );
    for idx in 0_u64..16 {
      let dec = cache_wt
        .put(
          make_key(88, idx * 4096, 4096),
          AlignedBuf::from_slice(&payload),
          CacheHint::MetaHigh,
        )
        .map_err(|e| format!("put wt {idx}: {e}"))?;
      if dec != AdmitDecision::Admit {
        return test_fail("WriteThrough MetaHigh must admit");
      }
    }
    cache_wt
      .try_drain_writes()
      .await
      .map_err(|e| format!("drain wt: {e}"))?;
    if admit_wt.get() != 16 {
      return test_fail(format!(
        "WriteThrough must evaluate admit once per put (16), got {}",
        admit_wt.get()
      ));
    }
    cache_wt.close().await.map_err(|e| format!("close wt: {e}"))?;
    Ok(())
  });
  let _ = fs::remove_dir_all(&dir_woe);
  let _ = fs::remove_dir_all(&dir_wt);
  assert_eq!(res, Ok(()));
}

#[test]
fn sy1_31_low_bypass_rejects_without_throttle_in_both_policies() {
  let rt = match hio::Runtime::new() {
    Ok(rt) => rt,
    Err(err) => {
      assert_eq!(err.to_string(), "");
      return;
    }
  };
  let dir_woe = temp_dir("anydb-hybrid-sy1-31", "bypass-woe");
  let dir_wt = temp_dir("anydb-hybrid-sy1-31", "bypass-wt");
  let res: Result<(), String> = rt.block_on(async {
    let driver = hio::try_current_driver().ok_or_else(|| "missing hio driver".to_string())?;
    for (dir, policy) in [
      (&dir_woe, WritePolicy::WriteOnEviction),
      (&dir_wt, WritePolicy::WriteThrough),
    ] {
      let disk = open_region_cache(
        Rc::clone(&driver),
        RegionCfg::new(dir, 2, 64 * 1024)
          .with_write_buf_byte(0)
          .with_direct(false),
      )
      .await
      .map_err(|e| format!("open disk: {e}"))?;
      let cache = HybridCache::with_cfg(
        HybridCfg::new(16 * 1024)
          .with_write_policy(policy)
          .with_write_throttle(1000, 4096),
        disk,
        MemObjStore::new(),
        Rc::new(TinyLfuAdmit::new(256)),
      );
      let k_bypass = make_key(99, 0, 4096);
      let payload = [0x9a_u8; 4096];
      let dec = cache
        .put(
          k_bypass,
          AlignedBuf::from_slice(&payload),
          CacheHint::LowBypass,
        )
        .map_err(|e| format!("put bypass: {e}"))?;
      if dec != AdmitDecision::Reject {
        return test_fail(format!("{policy:?}: LowBypass must return Reject"));
      }
      let st = cache.stat();
      if st.admit_reject_cnt != 1 || st.throttle_cnt != 0 {
        return test_fail(format!(
          "{policy:?}: LowBypass expected reject=1 throttle=0, got reject={} throttle={}",
          st.admit_reject_cnt, st.throttle_cnt
        ));
      }
      if cache
        .get(k_bypass)
        .await
        .map_err(|e| format!("get bypass: {e}"))?
        .is_some()
      {
        return test_fail(format!(
          "{policy:?}: LowBypass block must not reside in cache"
        ));
      }
      cache.close().await.map_err(|e| format!("close: {e}"))?;
    }
    Ok(())
  });
  let _ = fs::remove_dir_all(&dir_woe);
  let _ = fs::remove_dir_all(&dir_wt);
  assert_eq!(res, Ok(()));
}
