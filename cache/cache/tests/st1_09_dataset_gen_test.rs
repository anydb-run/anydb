//! Regression tests for `ST1_09`: non-reusable cluster + dataset history generation
//! binding in region superblocks, stale cache rejection across reused directories,
//! valid warm restarts, corrupted identity headers, and concurrent cancel/close.

use core::cell::Cell;
use std::{path::Path, rc::Rc};

use hio_cache::{
  BLOCK_KEY_LEN, BlockKey, BlockKind, CacheBytes, CacheHint, DatasetIdentity, DiskCacheErr,
  HybridCache, HybridCfg, HybridLoadErr, REGION_HDR_LEN, RecoverMode, RegionCache, RegionCfg,
  TinyLfuAdmit,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_fs::OpenOpt;
use hio_mock::MockDriver;
use hio_trait::DriverCfg;

const REGION_BYTE: u64 = 1024 * 1024;
const REGION_CNT: usize = 4;
const WRITE_BPS: u64 = 128 * 1024 * 1024;
const WRITE_BURST: u64 = 16 * 1024 * 1024;

const _: () = assert!(BLOCK_KEY_LEN == 29);

fn mk_id(cluster_tag: u8, history_tag: u8, generation: u64) -> DatasetIdentity {
  DatasetIdentity::new([cluster_tag; 16], [history_tag; 16], generation)
    .expect("non-zero dataset identity")
}

fn prod_cfg(dir: &Path, id: Option<DatasetIdentity>, mode: RecoverMode) -> RegionCfg {
  let mut cfg = RegionCfg::new(dir, REGION_CNT, REGION_BYTE)
    .with_direct(true)
    .with_fixed_buf_pool(64, 64 * 1024)
    .with_recover_mode(mode);
  if let Some(dataset_id) = id {
    cfg = cfg.with_dataset_id(dataset_id);
  }
  cfg
}

fn open_hybrid_prod(
  disk: RegionCache<MockDriver>,
  mem_cap: usize,
) -> HybridCache<MockDriver, TinyLfuAdmit> {
  HybridCache::try_with_cfg(
    HybridCfg::new(mem_cap).with_write_throttle(WRITE_BPS, WRITE_BURST),
    disk,
    TinyLfuAdmit::new(512),
  )
  .expect("open hybrid cache")
}

async fn read_raw(driver: &Rc<MockDriver>, path: &Path) -> Vec<u8> {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .open(path)
    .await
    .expect("open raw region");
  let stat = file.stat().await.expect("stat raw region");
  let (res, buf) = file.read_exact_at(vec![0_u8; stat.size as usize], 0).await;
  res.expect("read raw region");
  file.close().await.expect("close raw region");
  buf
}

async fn write_raw(driver: &Rc<MockDriver>, path: &Path, data: Vec<u8>) {
  let file = OpenOpt::new(Rc::clone(driver))
    .read(true)
    .write(true)
    .create(true)
    .open(path)
    .await
    .expect("open raw region rw");
  file.set_len(0).await.expect("truncate raw region");
  let (res, _) = file.write_all_at(data, 0).await;
  res.expect("write raw region");
  file.close().await.expect("close raw region rw");
}

async fn load_pattern_block(
  cache: &HybridCache<MockDriver, TinyLfuAdmit>,
  key: BlockKey,
  fill_byte: u8,
  origin_fetches: &Rc<Cell<usize>>,
) -> Result<CacheBytes, HybridLoadErr> {
  let fetches = Rc::clone(origin_fetches);
  let len = key.block_len as usize;
  cache
    .get_or_load_with(key, CacheHint::Normal, move || {
      let fetches = Rc::clone(&fetches);
      async move {
        fetches.set(fetches.get() + 1);
        Ok(CacheBytes::Slice(Rc::from(vec![fill_byte; len])))
      }
    })
    .await
}

#[test]
fn st1_09_shared_dir_two_datasets_zero_stale_hits_and_zero_key_overhead() {
  assert!(DatasetIdentity::new([0; 16], [1; 16], 1).is_none());
  assert!(DatasetIdentity::new([1; 16], [0; 16], 1).is_none());
  assert!(DatasetIdentity::new([1; 16], [1; 16], 0).is_none());

  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/st1_09_shared_cache_dir");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let bad_cfg = RegionCfg::new(dir, REGION_CNT, REGION_BYTE).with_dataset_id(DatasetIdentity {
      cluster_id: [0; 16],
      history_id: [2; 16],
      generation: 1,
    });
    assert!(matches!(
      RegionCache::open(Rc::clone(&driver), bad_cfg).await,
      Err(DiskCacheErr::InvalidCfg)
    ));

    let key = BlockKey {
      shard_id: 1,
      obj_id: 1,
      block_off: 0,
      block_len: 4096,
      block_kind: BlockKind::Data,
    };

    // Dataset 1 warms cache-core-0 with byte 1 using production TinyLFU + S3FIFO eviction to NVMe.
    let id1 = mk_id(0x11, 0xa1, 1);
    let d1 = RegionCache::open(
      Rc::clone(&driver),
      prod_cfg(dir, Some(id1), RecoverMode::Safe),
    )
    .await
    .expect("open dataset 1");
    assert_eq!(d1.dataset_id(), Some(id1));
    let h1 = open_hybrid_prod(d1.clone(), 4096);
    let f1 = Rc::new(Cell::new(0_usize));

    // Access twice so TinyLFU admits the data block when memory budget shrinks to 0.
    let b1 = load_pattern_block(&h1, key, 1, &f1)
      .await
      .expect("load ds1");
    assert_eq!(b1[0], 1);
    let _ = load_pattern_block(&h1, key, 1, &f1)
      .await
      .expect("mem hit ds1");
    h1.set_mem_max_byte(0);
    assert_eq!(
      h1.try_drain_writes().await.expect("drain ds1"),
      1,
      "evicted block must flush onto disk region"
    );
    assert_eq!(d1.len(), 1);
    h1.close().await.expect("close ds1");

    // Reusing the same directory for Dataset 2 (different history), volume swap (different cluster),
    // or forked history (different generation) must yield zero stale hits.
    for (label, id2) in [
      ("new_dataset_history", mk_id(0x11, 0xb2, 1)),
      ("volume_or_cluster_swap", mk_id(0x22, 0xa1, 1)),
      ("forked_generation", mk_id(0x11, 0xa1, 2)),
    ] {
      // Strict mode must fail closed on dataset identity mismatch.
      let strict_res = RegionCache::open(
        Rc::clone(&driver),
        prod_cfg(dir, Some(id2), RecoverMode::Strict),
      )
      .await;
      assert!(
        matches!(strict_res, Err(DiskCacheErr::Corrupt)),
        "{label}: Strict open must reject mismatched dataset identity"
      );

      // Safe mode must reset the region cleanly and serve zero stale bytes.
      let d2 = RegionCache::open(
        Rc::clone(&driver),
        prod_cfg(dir, Some(id2), RecoverMode::Safe),
      )
      .await
      .expect("safe open dataset 2");
      assert!(d2.is_empty(), "{label}: stale entries must be discarded");
      let h2 = open_hybrid_prod(d2.clone(), 4096);
      let f2 = Rc::new(Cell::new(0_usize));
      for _ in 0..4 {
        let got = load_pattern_block(&h2, key, 2, &f2)
          .await
          .expect("load ds2");
        assert_eq!(got[0], 2, "{label}: stale value 1 must never be returned");
      }
      assert_eq!(
        f2.get(),
        1,
        "{label}: must miss once to origin and hit locally"
      );
      assert_eq!(h2.stats().disk_hit, 0);
      h2.set_mem_max_byte(0);
      assert_eq!(h2.try_drain_writes().await.expect("drain ds2"), 1);
      h2.close().await.expect("close ds2");
    }

    // Opening an identified directory without any DatasetIdentity must refuse warm reuse.
    for mode in [RecoverMode::Safe, RecoverMode::Strict] {
      let anon = RegionCache::open(Rc::clone(&driver), prod_cfg(dir, None, mode))
        .await
        .expect("anon open resets bound region");
      assert!(
        anon.is_empty(),
        "warm restart without identity must be disabled ({mode:?})"
      );
      anon.close().await.expect("close anon");
    }

    // Opening an unidentified directory with an explicit DatasetIdentity must refuse warm reuse.
    let anon_seed = RegionCache::open(Rc::clone(&driver), prod_cfg(dir, None, RecoverMode::None))
      .await
      .expect("seed anon");
    anon_seed
      .put(&key.encode(), &[9_u8; 4096])
      .await
      .expect("put anon");
    anon_seed.close().await.expect("close anon seed");

    assert!(matches!(
      RegionCache::open(
        Rc::clone(&driver),
        prod_cfg(dir, Some(id1), RecoverMode::Strict),
      )
      .await,
      Err(DiskCacheErr::Corrupt)
    ));
    let safe_id = RegionCache::open(
      Rc::clone(&driver),
      prod_cfg(dir, Some(id1), RecoverMode::Safe),
    )
    .await
    .expect("safe open upgrades empty region cleanly");
    assert!(safe_id.is_empty());
    assert_eq!(
      safe_id.get_rc(&key.encode()).await.expect("get stale"),
      None
    );
    safe_id.close().await.expect("close safe id");
  }));
}

#[test]
fn st1_09_same_history_warm_restart_and_rotation_preserve_hits() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/st1_09_warm_restart");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let id = mk_id(0x33, 0xc3, 7);
    let align = hio_buf::io_align();
    let region_byte = 4 * align as u64;
    let cfg = RegionCfg::new(dir, 3, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_dataset_id(id);

    let disk = RegionCache::open(Rc::clone(&driver), cfg.clone())
      .await
      .expect("open warm");
    let mut keys = Vec::new();
    for obj_id in 1_u64..=6 {
      let key = BlockKey {
        shard_id: 1,
        obj_id,
        block_off: 0,
        block_len: align as u32,
        block_kind: BlockKind::Meta,
      };
      let payload = vec![obj_id as u8; align];
      disk.put(&key.encode(), &payload).await.expect("put");
      keys.push((key, payload));
    }
    assert!(
      disk.evicted_region_cnt() >= 1,
      "must rotate across regions with dataset_id persisted on each new region"
    );
    disk.close().await.expect("close warm");

    // Reopen strictly with identical DatasetIdentity and verify surviving disk hits.
    let reopened = RegionCache::open(
      Rc::clone(&driver),
      cfg.with_recover_mode(RecoverMode::Strict),
    )
    .await
    .expect("strict warm restart");
    assert!(!reopened.is_empty());
    let hybrid = open_hybrid_prod(reopened.clone(), 0);
    let fetches = Rc::new(Cell::new(0_usize));
    let mut hit_cnt = 0_usize;
    for (key, expected) in &keys {
      if reopened
        .get_rc_checked(&key.encode())
        .await
        .expect("check slot")
        .is_some()
      {
        let got = load_pattern_block(&hybrid, *key, 0xff, &fetches)
          .await
          .expect("warm disk hit");
        assert_eq!(got.as_slice(), expected.as_slice());
        hit_cnt += 1;
      }
    }
    assert!(hit_cnt >= 2, "expected multiple surviving warm disk hits");
    assert_eq!(
      fetches.get(),
      0,
      "warm restart must hit NVMe with 0 origin fetches"
    );
    assert_eq!(hybrid.stats().disk_hit as usize, hit_cnt);
    hybrid.close().await.expect("close reopened");
  }));
}

#[test]
fn st1_09_corrupt_region_identity_header_rejected() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/st1_09_corrupt_hdr");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let id_a = mk_id(0x44, 0xd4, 1);
    let id_b = mk_id(0x44, 0xd5, 1);
    let align = hio_buf::io_align();
    let region_byte = 4 * align as u64;
    let cfg_a = RegionCfg::new(dir, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_dataset_id(id_a);

    let disk = RegionCache::open(Rc::clone(&driver), cfg_a.clone())
      .await
      .expect("open corrupt test");
    let key = BlockKey {
      shard_id: 1,
      obj_id: 1,
      block_off: 0,
      block_len: 4096,
      block_kind: BlockKind::Meta,
    };
    disk
      .put(&key.encode(), &[0x5a_u8; 4096])
      .await
      .expect("put");
    disk.close().await.expect("close");

    let r0 = dir.join("region_0000.acache");
    let clean_r0 = read_raw(&driver, &r0).await;

    // Bitflip across unified ACRG v4 flags, incompat_flags, cluster_id, history_id, generation, hdr_crc, and trailing sector.
    for (label, off) in [
      ("flags", 8_usize),
      ("incompat_flags", 10_usize),
      ("cluster_id", 32_usize),
      ("history_id", 48_usize),
      ("generation", 64_usize),
      ("hdr_crc", REGION_HDR_LEN - 1),
      ("trailing_garbage", REGION_HDR_LEN + 16),
    ] {
      let mut mutated = clean_r0.clone();
      mutated[off] ^= 0x01;
      write_raw(&driver, &r0, mutated).await;

      assert!(
        matches!(
          RegionCache::open(
            Rc::clone(&driver),
            cfg_a.clone().with_recover_mode(RecoverMode::Strict),
          )
          .await,
          Err(DiskCacheErr::Corrupt)
        ),
        "{label}: Strict open must return Corrupt"
      );

      let safe = RegionCache::open(
        Rc::clone(&driver),
        cfg_a.clone().with_recover_mode(RecoverMode::Safe),
      )
      .await
      .expect("Safe open resets corrupt identity");
      assert!(safe.is_empty(), "{label}: Safe open must reset empty");
      safe.close().await.expect("close safe");

      // Re-seed clean_r0 before testing the next bitflip offset.
      write_raw(&driver, &r0, clean_r0.clone()).await;
    }

    // Mixed directory: region_0000 has id_a while region_0001 has valid region_id=1 bound to id_b.
    let dir_b = Path::new("/st1_09_corrupt_hdr_src_b");
    let cfg_b = RegionCfg::new(dir_b, 2, region_byte)
      .with_direct(false)
      .with_write_buf_byte(0)
      .with_dataset_id(id_b);
    let disk_b = RegionCache::open(Rc::clone(&driver), cfg_b)
      .await
      .expect("open b");
    for idx in 1_u64..=4 {
      let kb = BlockKey {
        shard_id: 1,
        obj_id: idx,
        block_off: 0,
        block_len: align as u32,
        block_kind: BlockKind::Meta,
      };
      disk_b
        .put(&kb.encode(), &vec![0x6b_u8; align])
        .await
        .expect("put b");
    }
    assert!(disk_b.evicted_region_cnt() >= 1);
    disk_b.close().await.expect("close b");
    let r1_b = read_raw(&driver, &dir_b.join("region_0001.acache")).await;
    write_raw(&driver, &dir.join("region_0001.acache"), r1_b).await;

    assert!(matches!(
      RegionCache::open(
        Rc::clone(&driver),
        cfg_a.clone().with_recover_mode(RecoverMode::Strict),
      )
      .await,
      Err(DiskCacheErr::Corrupt)
    ));
    let safe_mixed = RegionCache::open(
      Rc::clone(&driver),
      cfg_a.with_recover_mode(RecoverMode::Safe),
    )
    .await
    .expect("Safe open resets mixed directory");
    assert!(safe_mixed.is_empty());
    safe_mixed.close().await.expect("close safe mixed");
  }));
}

#[test]
fn st1_09_concurrent_cancel_and_close_never_serves_stale_or_leaks_handles() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let dir = Path::new("/st1_09_cancel_close");

  exec.block_on(hio_exec::cold_pin(|| async move {
    let id1 = mk_id(0x55, 0xe5, 1);
    let id2 = mk_id(0x55, 0xe6, 1);
    let key = BlockKey {
      shard_id: 1,
      obj_id: 1,
      block_off: 0,
      block_len: 4096,
      block_kind: BlockKind::Meta,
    };

    // Seed dataset 1, then run concurrent read/load + cancel + close.
    let d1 = RegionCache::open(
      Rc::clone(&driver),
      prod_cfg(dir, Some(id1), RecoverMode::Safe),
    )
    .await
    .expect("open d1");
    let h1 = open_hybrid_prod(d1.clone(), 4096);
    let fetches1 = Rc::new(Cell::new(0_usize));
    let _ = load_pattern_block(&h1, key, 1, &fetches1)
      .await
      .expect("seed d1");

    let h_bg = h1.clone();
    let f_bg = Rc::clone(&fetches1);
    let bg_task = spawn_local(async move {
      for idx in 2_u64..8 {
        let k = BlockKey {
          shard_id: 1,
          obj_id: idx,
          block_off: 0,
          block_len: 4096,
          block_kind: BlockKind::Data,
        };
        let _ = load_pattern_block(&h_bg, k, 1, &f_bg).await;
        yield_now().await;
      }
    });
    yield_now().await;
    // Cancel in-flight background loads concurrently with close.
    drop(bg_task);
    h1.close().await.expect("close d1 after cancel");
    assert_eq!(d1.open_handle_cnt(), 0);

    // Spawn an open for dataset 2 and cancel it before completion, then reopen with dataset 2.
    let open_task = spawn_local({
      let d = Rc::clone(&driver);
      async move { RegionCache::open(d, prod_cfg(dir, Some(id2), RecoverMode::Safe)).await }
    });
    drop(open_task);

    let d2 = RegionCache::open(
      Rc::clone(&driver),
      prod_cfg(dir, Some(id2), RecoverMode::Safe),
    )
    .await
    .expect("reopen d2 after cancelled open");
    assert!(d2.is_empty());
    assert_eq!(d2.open_handle_cnt(), 1);
    let h2 = open_hybrid_prod(d2.clone(), 4096);
    let fetches2 = Rc::new(Cell::new(0_usize));
    let got = load_pattern_block(&h2, key, 2, &fetches2)
      .await
      .expect("load d2");
    assert_eq!(got[0], 2);
    assert_eq!(fetches2.get(), 1);
    h2.close().await.expect("close d2");
    assert_eq!(d2.open_handle_cnt(), 0);
  }));
}
