use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_mock_cache::{MockCacheCfg, MockCacheFault, MockHybridCache, conformance};
use anydb_spi_cache::{
  AdmitDecision, BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint, CachePayload,
  CacheResult, MAX_BLOCK_BYTE,
};
use anydb_spi_type::ShardId;
use hio_buf::AlignedBuf;
use hio_test_support::block_on as drive;

const TEST_BLOCK_BYTE: u32 = 4096;

fn make_key(shard: u64, sst_id: u64, block_off: u64, block_len: u32, kind: BlockKind) -> BlockKey {
  BlockKey {
    shard: ShardId::new(shard),
    sst_id,
    block_off,
    block_len,
    kind,
  }
}

fn poll_once<F: Future + ?Sized>(fut: Pin<&mut F>) -> Poll<F::Output> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

struct GateState {
  released: bool,
  load_cnt: u64,
  fail_msg: Option<Box<str>>,
  waker_li: Vec<Waker>,
}

struct GatedLoader {
  gate: Rc<RefCell<GateState>>,
  fill_byte: u8,
}

impl GatedLoader {
  fn new(fill_byte: u8) -> (Self, Rc<RefCell<GateState>>) {
    let gate = Rc::new(RefCell::new(GateState {
      released: false,
      load_cnt: 0,
      fail_msg: None,
      waker_li: Vec::new(),
    }));
    (
      Self {
        gate: Rc::clone(&gate),
        fill_byte,
      },
      gate,
    )
  }

  /// Counts one load attempt, then waits for the gate and returns the shared payload slice.
  async fn released_payload(&self, key: BlockKey) -> CacheResult<Rc<[u8]>> {
    self.gate.borrow_mut().load_cnt += 1;
    let fill = self.fill_byte;
    let gate = Rc::clone(&self.gate);
    poll_fn(move |cx| {
      let mut g = gate.borrow_mut();
      if g.released {
        if let Some(msg) = &g.fail_msg {
          return Poll::Ready(Err(CacheErr::OriginUnavailable(msg.clone())));
        }
        let payload = vec![fill; key.block_len as usize].into_boxed_slice();
        return Poll::Ready(Ok(Rc::from(payload)));
      }
      g.waker_li.push(cx.waker().clone());
      Poll::Pending
    })
    .await
  }
}

impl BlockLoader for GatedLoader {
  async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
    Ok(CachePayload::Slice(self.released_payload(key).await?))
  }
}

struct CountingLoader {
  calls: Cell<u64>,
  fill_byte: u8,
}

impl CountingLoader {
  /// Counts one load attempt and returns the shared filler payload slice.
  fn payload(&self, key: BlockKey) -> Rc<[u8]> {
    self.calls.set(self.calls.get() + 1);
    Rc::from(vec![self.fill_byte; key.block_len as usize].into_boxed_slice())
  }
}

impl BlockLoader for CountingLoader {
  async fn load_payload(&self, key: BlockKey) -> CacheResult<CachePayload> {
    Ok(CachePayload::Slice(self.payload(key)))
  }
}

#[test]
fn block_key_roundtrip_and_invalid_kind_rejection() {
  for kind in [
    BlockKind::Data,
    BlockKind::Index,
    BlockKind::Filter,
    BlockKind::Meta,
  ] {
    let key = make_key(7, 42, 8192, TEST_BLOCK_BYTE, kind);
    let encoded = key.encode();
    assert_eq!(encoded.len(), 29);
    let decoded = BlockKey::decode(&encoded).unwrap();
    assert_eq!(decoded, key);
  }

  let mut bad = make_key(1, 2, 0, TEST_BLOCK_BYTE, BlockKind::Data).encode();
  bad[28] = 99;
  assert!(matches!(BlockKey::decode(&bad), Err(CacheErr::InvalidKey)));
}

#[test]
fn reject_oversized_and_zero_frames() {
  let cache = MockHybridCache::default();

  for bad_len in [0_u32, MAX_BLOCK_BYTE + 1, 256 * 1024, 4 * 1024 * 1024] {
    let key = make_key(1, 1, 0, bad_len, BlockKind::Data);
    assert!(matches!(
      key.validate_block_len(),
      Err(CacheErr::BlockTooLarge { byte_len }) if byte_len == bad_len
    ));
    let payload = vec![0_u8; bad_len.min(256 * 1024) as usize];
    assert!(matches!(
      cache.put(key, AlignedBuf::from_slice(&payload), CacheHint::Normal),
      Err(CacheErr::BlockTooLarge { .. })
    ));
    assert!(matches!(
      cache.invalidate(key),
      Err(CacheErr::BlockTooLarge { byte_len }) if byte_len == bad_len
    ));
  }

  let ok_key = make_key(1, 1, 0, TEST_BLOCK_BYTE, BlockKind::Data);
  let big_payload = vec![1_u8; 256 * 1024];
  assert!(matches!(
    cache.put(
      ok_key,
      AlignedBuf::from_slice(&big_payload),
      CacheHint::Normal
    ),
    Err(CacheErr::BlockTooLarge { byte_len: 262_144 })
  ));
}

#[test]
fn admission_reject_and_throttle_in_mock_cache() {
  let key = make_key(1, 10, 0, TEST_BLOCK_BYTE, BlockKind::Data);
  let cache = MockHybridCache::default();
  let data = vec![7_u8; TEST_BLOCK_BYTE as usize];
  cache.set_fault(MockCacheFault {
    reject_next_cnt: 1,
    throttle_next_cnt: 1,
    throttle_retry_ms: 12,
    ..MockCacheFault::default()
  });
  assert_eq!(
    cache
      .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
      .unwrap(),
    AdmitDecision::Reject
  );
  assert_eq!(
    cache
      .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
      .unwrap(),
    AdmitDecision::Throttled { retry_ms: 12 }
  );
  assert_eq!(
    cache
      .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
      .unwrap(),
    AdmitDecision::Admit
  );
  let stat = cache.stat();
  assert_eq!(stat.throttle_cnt, 1);
  assert_eq!(stat.admit_reject_cnt, 1);
}

#[test]
fn rl3_05_low_bypass_takes_precedence_over_reject_and_throttle() {
  let key = make_key(1, 11, 0, TEST_BLOCK_BYTE, BlockKind::Data);
  let cache = MockHybridCache::default();
  let data = vec![8_u8; TEST_BLOCK_BYTE as usize];
  cache.set_fault(MockCacheFault {
    reject_next_cnt: 1,
    throttle_next_cnt: 1,
    throttle_retry_ms: 9,
    ..MockCacheFault::default()
  });

  conformance::verify_low_bypass_over_backpressure(&cache, key, &data).unwrap();
  assert_eq!(cache.stat().admit_reject_cnt, 1);
  assert_eq!(cache.stat().throttle_cnt, 0);

  // Next Normal write hits reject_next_cnt BEFORE throttle_next_cnt.
  assert_eq!(
    cache
      .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
      .unwrap(),
    AdmitDecision::Reject
  );
  assert_eq!(cache.stat().admit_reject_cnt, 2);
  assert_eq!(cache.stat().throttle_cnt, 0);

  // Subsequent Normal write hits throttle_next_cnt.
  assert_eq!(
    cache
      .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
      .unwrap(),
    AdmitDecision::Throttled { retry_ms: 9 }
  );
  assert_eq!(cache.stat().throttle_cnt, 1);

  // Followed by Admit.
  assert_eq!(
    cache
      .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
      .unwrap(),
    AdmitDecision::Admit
  );
}

#[test]
fn eviction_storm_disk_full_and_corruption() {
  drive(async {
    let cache = MockHybridCache::new(MockCacheCfg {
      mem_cap_byte: 8192,
      disk_cap_byte: 8192,
      default_retry_ms: 5,
    });
    let k1 = make_key(1, 1, 0, 4096, BlockKind::Data);
    let k2 = make_key(1, 1, 4096, 4096, BlockKind::Index);
    let k3 = make_key(1, 1, 8192, 4096, BlockKind::Filter);
    let k4 = make_key(1, 2, 0, 4096, BlockKind::Meta);

    assert_eq!(
      cache
        .put(k1, AlignedBuf::from_slice(&[1; 4096]), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(
      cache
        .put(k2, AlignedBuf::from_slice(&[2; 4096]), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    // Triggers unidirectional demotion of k1 from mem to disk.
    assert_eq!(
      cache
        .put(k3, AlignedBuf::from_slice(&[3; 4096]), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    assert!(cache.get(k1).await.unwrap().is_some());
    assert_eq!(cache.stat().disk_byte, 4096);

    // Corrupt stored block in place and verify CRC32 detects & removes it.
    assert!(cache.corrupt_stored_block(k1));
    assert!(matches!(
      cache.get(k1).await,
      Err(CacheErr::CorruptChecksum)
    ));
    assert_eq!(cache.stat().corrupt_cnt, 1);
    assert!(cache.get(k1).await.unwrap().is_none());

    // Eviction storm drops all existing blocks before inserting k4.
    cache.set_fault(MockCacheFault {
      evict_storm_on_put: true,
      ..MockCacheFault::default()
    });
    assert_eq!(
      cache
        .put(k4, AlignedBuf::from_slice(&[4; 4096]), CacheHint::MetaHigh)
        .unwrap(),
      AdmitDecision::Admit
    );
    assert!(cache.get(k2).await.unwrap().is_none());
    assert!(cache.get(k3).await.unwrap().is_none());
    assert!(cache.get(k4).await.unwrap().is_some());
    assert!(cache.stat().evict_cnt >= 3);

    // Disk full drops spilled disk writes on overflow without failing synchronous put.
    cache.set_fault(MockCacheFault {
      disk_full: true,
      ..MockCacheFault::default()
    });
    let k5 = make_key(2, 1, 0, 4096, BlockKind::Data);
    let k6 = make_key(2, 1, 4096, 4096, BlockKind::Data);
    assert_eq!(
      cache
        .put(k5, AlignedBuf::from_slice(&[5; 4096]), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    let drops_before = cache.disk_spill_drop_cnt();
    assert_eq!(
      cache
        .put(k6, AlignedBuf::from_slice(&[6; 4096]), CacheHint::Normal)
        .unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(cache.disk_spill_drop_cnt(), drops_before + 1);

    assert!(cache.invalidate_shard(ShardId::new(2)) >= 1);
    assert_eq!(cache.advance_ms(25), 25);
  });
}

#[test]
fn singleflight_coalesces_32_followers_with_zero_copy() {
  let cache = MockHybridCache::default();
  let key = make_key(3, 9, 0, 4096, BlockKind::Data);
  let (loader, gate) = GatedLoader::new(0xab);

  let mut fut_li = Vec::with_capacity(32);
  for _ in 0..32 {
    let mut fut = Box::pin(cache.get_or_load(key, &loader, CacheHint::Normal));
    assert!(poll_once(fut.as_mut()).is_pending());
    fut_li.push(fut);
  }
  assert_eq!(gate.borrow().load_cnt, 1);

  gate.borrow_mut().released = true;
  let mut block_li = Vec::with_capacity(32);
  for mut fut in fut_li {
    let block = match poll_once(fut.as_mut()) {
      Poll::Ready(res) => res.unwrap(),
      Poll::Pending => panic!("coalesced future should finish once gate opens"),
    };
    assert_eq!(&*block, &[0xab; 4096]);
    block_li.push(block);
  }
  let base_ptr = block_li[0].as_ptr();
  assert!(block_li.iter().all(|b| b.as_ptr() == base_ptr));
  assert_eq!(gate.borrow().load_cnt, 1);
  assert_eq!(cache.stat().singleflight_join_cnt, 31);
}

#[test]
fn singleflight_leader_drop_wakes_follower_to_retry() {
  let cache = MockHybridCache::default();
  let key = make_key(4, 1, 0, 4096, BlockKind::Data);
  let (slow_loader, gate) = GatedLoader::new(0x11);
  let fast_loader = CountingLoader {
    calls: Cell::new(0),
    fill_byte: 0x22,
  };

  let mut leader = Box::pin(cache.get_or_load(key, &slow_loader, CacheHint::Normal));
  let mut follower = pin!(cache.get_or_load(key, &fast_loader, CacheHint::Normal));

  assert!(poll_once(leader.as_mut()).is_pending());
  assert!(poll_once(follower.as_mut()).is_pending());
  assert_eq!(gate.borrow().load_cnt, 1);
  assert_eq!(fast_loader.calls.get(), 0);

  // Dropping the leader must release FlightLead and wake the waiting follower.
  drop(leader);
  let res = match poll_once(follower.as_mut()) {
    Poll::Ready(val) => val.unwrap(),
    Poll::Pending => panic!("follower should wake and complete after leader drop"),
  };
  assert_eq!(res.as_slice(), &[0x22; 4096]);
  assert_eq!(fast_loader.calls.get(), 1);
}

#[test]
fn singleflight_leader_failure_surfaces_error_to_followers() {
  let cache = MockHybridCache::default();
  let key = make_key(5, 2, 0, 4096, BlockKind::Data);
  let (fail_loader, gate) = GatedLoader::new(0x00);
  let recovery_loader = CountingLoader {
    calls: Cell::new(0),
    fill_byte: 0x33,
  };

  let mut leader = pin!(cache.get_or_load(key, &fail_loader, CacheHint::Normal));
  let mut follower = pin!(cache.get_or_load(key, &recovery_loader, CacheHint::Normal));

  assert!(poll_once(leader.as_mut()).is_pending());
  assert!(poll_once(follower.as_mut()).is_pending());

  {
    let mut g = gate.borrow_mut();
    g.fail_msg = Some("origin down".into());
    g.released = true;
  }

  let err = match poll_once(leader.as_mut()) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("leader should return error"),
  };
  assert!(matches!(err, Err(CacheErr::OriginUnavailable(_))));

  let follower_err = match poll_once(follower.as_mut()) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("follower should observe shared failure"),
  };
  assert!(matches!(follower_err, Err(CacheErr::OriginUnavailable(_))));
  assert_eq!(recovery_loader.calls.get(), 0);

  // Subsequent request starts a fresh load and recovers cleanly.
  let recovered = drive(cache.get_or_load(key, &recovery_loader, CacheHint::Normal)).unwrap();
  assert_eq!(recovered.as_slice(), &[0x33; 4096]);
  assert_eq!(recovery_loader.calls.get(), 1);
}

#[test]
fn singleflight_invalidate_rejects_stale_inflight_fill() {
  let cache = MockHybridCache::default();
  let key = make_key(6, 3, 0, 4096, BlockKind::Data);
  let (stale_loader, stale_gate) = GatedLoader::new(0x10);
  let fresh_loader = CountingLoader {
    calls: Cell::new(0),
    fill_byte: 0x99,
  };

  let mut inflight = pin!(cache.get_or_load(key, &stale_loader, CacheHint::Normal));
  assert!(poll_once(inflight.as_mut()).is_pending());
  assert_eq!(stale_gate.borrow().load_cnt, 1);

  // Invalidate while pre-existing load is in flight.
  assert!(!cache.invalidate(key).unwrap());

  // New caller after invalidate does not join the stale flight and loads fresh bytes.
  let fresh = drive(cache.get_or_load(key, &fresh_loader, CacheHint::Normal)).unwrap();
  assert_eq!(fresh.as_slice(), &[0x99; 4096]);
  assert_eq!(fresh_loader.calls.get(), 1);

  // Completing the stale in-flight load must not overwrite fresh cache contents.
  stale_gate.borrow_mut().released = true;
  let _ = poll_once(inflight.as_mut());
  let cached = drive(cache.get(key)).unwrap().unwrap();
  assert_eq!(cached.as_slice(), &[0x99; 4096]);
}

#[test]
fn block_cache_conformance_suite() {
  let cache = MockHybridCache::default();
  let key = make_key(9, 4, 0, 4096, BlockKind::Data);
  let data = vec![0xab; 4096];
  drive(conformance::verify_block_cache(&cache, key, &data)).unwrap();

  let k_a = make_key(9, 5, 0, 4096, BlockKind::Data);
  let k_b = make_key(9, 5, 4096, 4096, BlockKind::Data);
  let data_a = vec![0x1a; 4096];
  let data_b = vec![0x2b; 4096];
  let override_b = vec![0x3c; 4096];
  drive(conformance::verify_block_cache_inflight_contract(
    &cache,
    k_a,
    k_b,
    &data_a,
    &data_b,
    &override_b,
  ))
  .unwrap();

  let k_corrupt = make_key(9, 6, 0, 4096, BlockKind::Data);
  let healer = CountingLoader {
    calls: Cell::new(0),
    fill_byte: 0x7e,
  };
  cache
    .put(
      k_corrupt,
      AlignedBuf::from_slice(&[0x11; 4096]),
      CacheHint::Normal,
    )
    .unwrap();
  assert!(cache.corrupt_stored_block(k_corrupt));
  drive(conformance::verify_corrupt_fallback(
    &cache,
    k_corrupt,
    &healer,
    &[0x7e; 4096],
  ))
  .unwrap();
  assert_eq!(healer.calls.get(), 1);

  // Invalid invalidate lengths (0 and MAX_BLOCK_BYTE + 1) must reject without poisoning active flight.
  let k_inv_bad = make_key(9, 7, 0, 4096, BlockKind::Data);
  let (gate_loader, gate_state) = GatedLoader::new(0x55);
  let mut flight = pin!(cache.get_or_load(k_inv_bad, &gate_loader, CacheHint::Normal));
  assert!(poll_once(flight.as_mut()).is_pending());
  assert!(matches!(
    cache.invalidate(BlockKey {
      block_len: 0,
      ..k_inv_bad
    }),
    Err(CacheErr::BlockTooLarge { byte_len: 0 })
  ));
  assert!(matches!(
    cache.invalidate(BlockKey {
      block_len: anydb_spi_cache::MAX_BLOCK_BYTE + 1,
      ..k_inv_bad
    }),
    Err(CacheErr::BlockTooLarge { .. })
  ));
  gate_state.borrow_mut().released = true;
  let loaded = match poll_once(flight.as_mut()) {
    Poll::Ready(res) => res.unwrap(),
    Poll::Pending => panic!("flight must resolve"),
  };
  assert_eq!(loaded.as_slice(), &[0x55; 4096]);
  assert!(drive(cache.get(k_inv_bad)).unwrap().is_some());
}

#[test]
fn rejected_throttled_and_region_full_put_do_not_fence_inflight_load() {
  drive(async {
    // 1. LowBypass, Reject, and Throttled puts during suspended get_or_load must not fence fill.
    let cache = MockHybridCache::default();
    let cases = [
      (
        make_key(10, 1, 0, 4096, BlockKind::Data),
        0x11_u8,
        CacheHint::LowBypass,
        MockCacheFault::default(),
      ),
      (
        make_key(10, 2, 0, 4096, BlockKind::Data),
        0x22_u8,
        CacheHint::Normal,
        MockCacheFault {
          reject_next_cnt: 1,
          ..MockCacheFault::default()
        },
      ),
      (
        make_key(10, 3, 0, 4096, BlockKind::Data),
        0x33_u8,
        CacheHint::Normal,
        MockCacheFault {
          throttle_next_cnt: 1,
          throttle_retry_ms: 9,
          ..MockCacheFault::default()
        },
      ),
    ];

    for (key, fill, put_hint, fault) in cases {
      let (loader, gate) = GatedLoader::new(fill);
      let mut fut = pin!(cache.get_or_load(key, &loader, CacheHint::Normal));
      assert!(poll_once(fut.as_mut()).is_pending());

      cache.set_fault(fault);
      let decision = cache
        .put(key, AlignedBuf::from_slice(&[0xee_u8; 4096]), put_hint)
        .unwrap();
      assert_ne!(decision, AdmitDecision::Admit);

      gate.borrow_mut().released = true;
      let loaded = match poll_once(fut.as_mut()) {
        Poll::Ready(res) => res.unwrap(),
        Poll::Pending => panic!("get_or_load must complete after gate opens"),
      };
      assert_eq!(loaded.as_slice(), &[fill; 4096]);

      let cached = cache
        .get(key)
        .await
        .unwrap()
        .expect("non-admitted put must not block get_or_load fill");
      assert_eq!(cached.as_slice(), &[fill; 4096]);
    }

    // 2. Disk-full spill drops on put do not fence concurrent get_or_load.
    let full_cache = MockHybridCache::new(MockCacheCfg {
      mem_cap_byte: 4096,
      disk_cap_byte: 4096,
      default_retry_ms: 5,
    });
    let k_resident = make_key(10, 4, 0, 4096, BlockKind::Data);
    assert_eq!(
      full_cache
        .put(
          k_resident,
          AlignedBuf::from_slice(&[0x44_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    full_cache.set_fault(MockCacheFault {
      disk_full: true,
      ..MockCacheFault::default()
    });
    let k_full = make_key(10, 5, 0, 4096, BlockKind::Data);
    let (full_loader, full_gate) = GatedLoader::new(0x55);
    let mut full_fut = pin!(full_cache.get_or_load(k_full, &full_loader, CacheHint::Normal));
    assert!(poll_once(full_fut.as_mut()).is_pending());

    assert_eq!(
      full_cache
        .put(
          k_full,
          AlignedBuf::from_slice(&[0xff_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(full_cache.disk_spill_drop_cnt(), 1);

    full_cache.set_fault(MockCacheFault::default());
    full_gate.borrow_mut().released = true;
    let loaded_full = match poll_once(full_fut.as_mut()) {
      Poll::Ready(res) => res.unwrap(),
      Poll::Pending => panic!("get_or_load must complete after spill drop put"),
    };
    assert_eq!(loaded_full.as_slice(), &[0x55_u8; 4096]);
    let cached_full = full_cache
      .get(k_full)
      .await
      .unwrap()
      .expect("admitted put updates key while concurrent load yields original bytes");
    assert_eq!(cached_full.as_slice(), &[0xff_u8; 4096]);
    assert!(full_cache.get(k_resident).await.unwrap().is_none());

    // 3. Admitted put still supersedes stale concurrent get_or_load.
    let k_admit = make_key(10, 6, 0, 4096, BlockKind::Data);
    let (stale_loader, stale_gate) = GatedLoader::new(0x66);
    let mut stale_fut = pin!(cache.get_or_load(k_admit, &stale_loader, CacheHint::Normal));
    assert!(poll_once(stale_fut.as_mut()).is_pending());

    assert_eq!(
      cache
        .put(
          k_admit,
          AlignedBuf::from_slice(&[0x77_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    stale_gate.borrow_mut().released = true;
    let _ = poll_once(stale_fut.as_mut());
    let fresh = cache.get(k_admit).await.unwrap().unwrap();
    assert_eq!(fresh.as_slice(), &[0x77_u8; 4096]);
  });
}

#[test]
fn rl3_05_disk_full_spills_drop_async_equivalent_without_failing_put_and_tier_handles_churn() {
  drive(async {
    let cache = MockHybridCache::new(MockCacheCfg {
      mem_cap_byte: 4096,
      disk_cap_byte: 4096,
      default_retry_ms: 5,
    });
    let k_disk = make_key(20, 1, 0, 4096, BlockKind::Data);
    let k_mem = make_key(20, 2, 0, 4096, BlockKind::Data);
    assert_eq!(
      cache
        .put(
          k_disk,
          AlignedBuf::from_slice(&[0x11_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(
      cache
        .put(
          k_mem,
          AlignedBuf::from_slice(&[0x22_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    let evict_before = cache.stat().evict_cnt;

    cache.set_fault(MockCacheFault {
      disk_full: true,
      ..MockCacheFault::default()
    });
    // Overwriting k_disk succeeds synchronously and drops demoted k_mem on disk_full spill.
    assert_eq!(
      cache
        .put(
          k_disk,
          AlignedBuf::from_slice(&[0x99_u8; 4096]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );
    // Oversized block spilling straight to disk also succeeds synchronously and drops on disk_full.
    let k_big = make_key(20, 3, 0, 8192, BlockKind::Data);
    assert_eq!(
      cache
        .put(
          k_big,
          AlignedBuf::from_slice(&[0x88_u8; 8192]),
          CacheHint::Normal
        )
        .unwrap(),
      AdmitDecision::Admit
    );

    assert_eq!(cache.disk_spill_drop_cnt(), 2);
    assert_eq!(cache.stat().evict_cnt, evict_before + 3);
    assert_eq!(
      cache.get(k_disk).await.unwrap().unwrap().as_slice(),
      &[0x99_u8; 4096]
    );
    assert!(cache.get(k_mem).await.unwrap().is_none());
    assert!(cache.get(k_big).await.unwrap().is_none());

    // 10_000 put + invalidate cycles with lazy O(1) CacheTier eviction and shard invalidation.
    cache.set_fault(MockCacheFault::default());
    let churn_cache = MockHybridCache::new(MockCacheCfg {
      mem_cap_byte: 1024 * 1024,
      disk_cap_byte: 1024 * 1024,
      default_retry_ms: 5,
    });
    for idx in 0..10_000_u64 {
      let key = make_key((idx % 4) + 1, idx, 0, 4096, BlockKind::Data);
      assert_eq!(
        churn_cache
          .put(
            key,
            AlignedBuf::from_slice(&[0x33_u8; 4096]),
            CacheHint::Normal
          )
          .unwrap(),
        AdmitDecision::Admit
      );
      assert!(churn_cache.invalidate(key).unwrap());
    }
    for idx in 0..64_u64 {
      let key = make_key(99, idx, 0, 4096, BlockKind::Data);
      churn_cache
        .put(
          key,
          AlignedBuf::from_slice(&[0x44_u8; 4096]),
          CacheHint::Normal,
        )
        .unwrap();
    }
    assert_eq!(churn_cache.invalidate_shard(ShardId::new(99)), 64);
  });
}
