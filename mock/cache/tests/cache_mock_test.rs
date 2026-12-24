use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  mem::size_of,
  pin::{Pin, pin},
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_mock_cache::{MockCacheCfg, MockCacheFault, MockHybridCache, conformance};
use anydb_spi_cache::{
  AdmitDecision, BLOCK_KEY_LEN, BlockCache, BlockKey, BlockKind, BlockLoader, CacheErr, CacheHint,
  CacheResult, MAX_BLOCK_BYTE, MIN_BLOCK_BYTE,
};
use anydb_spi_type::ShardId;
use hio_buf::AlignedBuf;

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

fn drive<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  for _ in 0..256 {
    if let Poll::Ready(val) = poll_once(fut.as_mut()) {
      return val;
    }
  }
  panic!("future did not complete within poll budget");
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
}

impl BlockLoader for GatedLoader {
  async fn load(&self, key: BlockKey) -> CacheResult<AlignedBuf> {
    self.gate.borrow_mut().load_cnt += 1;
    let fill = self.fill_byte;
    let gate = Rc::clone(&self.gate);
    poll_fn(move |cx| {
      let mut g = gate.borrow_mut();
      if g.released {
        if let Some(msg) = &g.fail_msg {
          return Poll::Ready(Err(CacheErr::OriginUnavailable(msg.clone())));
        }
        return Poll::Ready(Ok(AlignedBuf::from_slice(&vec![
          fill;
          key.block_len as usize
        ])));
      }
      g.waker_li.push(cx.waker().clone());
      Poll::Pending
    })
    .await
  }
}

struct CountingLoader {
  calls: Cell<u64>,
  fill_byte: u8,
}

impl BlockLoader for CountingLoader {
  async fn load(&self, key: BlockKey) -> CacheResult<AlignedBuf> {
    self.calls.set(self.calls.get() + 1);
    Ok(AlignedBuf::from_slice(&vec![
      self.fill_byte;
      key.block_len as usize
    ]))
  }
}

#[test]
fn cache_err_size_and_block_key_roundtrip() {
  assert!(size_of::<CacheErr>() <= 24);
  assert_eq!(BLOCK_KEY_LEN, 29);

  for kind in [
    BlockKind::Data,
    BlockKind::Index,
    BlockKind::Filter,
    BlockKind::Meta,
  ] {
    let key = make_key(7, 42, 8192, MIN_BLOCK_BYTE, kind);
    let encoded = key.encode();
    assert_eq!(encoded.len(), 29);
    let decoded = BlockKey::decode(&encoded).unwrap();
    assert_eq!(decoded, key);
  }

  let mut bad = make_key(1, 2, 0, MIN_BLOCK_BYTE, BlockKind::Data).encode();
  bad[28] = 99;
  assert!(matches!(BlockKey::decode(&bad), Err(CacheErr::InvalidKey)));
}

#[test]
fn reject_oversized_and_zero_frames() {
  drive(async {
    let cache = MockHybridCache::default();

    for bad_len in [0_u32, MAX_BLOCK_BYTE + 1, 256 * 1024, 4 * 1024 * 1024] {
      let key = make_key(1, 1, 0, bad_len, BlockKind::Data);
      assert!(matches!(
        key.validate_block_len(),
        Err(CacheErr::BlockTooLarge { byte_len }) if byte_len == bad_len
      ));
      let payload = vec![0_u8; bad_len.min(256 * 1024) as usize];
      assert!(matches!(
        cache
          .put(key, AlignedBuf::from_slice(&payload), CacheHint::Normal)
          .await,
        Err(CacheErr::BlockTooLarge { .. })
      ));
    }

    let ok_key = make_key(1, 1, 0, MIN_BLOCK_BYTE, BlockKind::Data);
    let big_payload = vec![1_u8; 256 * 1024];
    assert!(matches!(
      cache
        .put(ok_key, AlignedBuf::from_slice(&big_payload), CacheHint::Normal)
        .await,
      Err(CacheErr::BlockTooLarge { byte_len: 262_144 })
    ));
  });
}

#[test]
fn admission_reject_and_throttle_in_mock_cache() {
  let key = make_key(1, 10, 0, MIN_BLOCK_BYTE, BlockKind::Data);

  drive(async {
    let cache = MockHybridCache::default();
    let data = vec![7_u8; MIN_BLOCK_BYTE as usize];
    cache.set_fault(MockCacheFault {
      reject_next_cnt: 1,
      throttle_next_cnt: 1,
      throttle_retry_ms: 12,
      ..MockCacheFault::default()
    });
    assert_eq!(
      cache
        .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
        .await
        .unwrap(),
      AdmitDecision::Throttled { retry_ms: 12 }
    );
    assert_eq!(
      cache
        .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
        .await
        .unwrap(),
      AdmitDecision::Reject
    );
    assert_eq!(
      cache
        .put(key, AlignedBuf::from_slice(&data), CacheHint::Normal)
        .await
        .unwrap(),
      AdmitDecision::Admit
    );
    let stat = cache.stat();
    assert_eq!(stat.throttle_cnt, 1);
    assert_eq!(stat.admit_reject_cnt, 1);
  });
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
        .await
        .unwrap(),
      AdmitDecision::Admit
    );
    assert_eq!(
      cache
        .put(k2, AlignedBuf::from_slice(&[2; 4096]), CacheHint::Normal)
        .await
        .unwrap(),
      AdmitDecision::Admit
    );
    // Triggers unidirectional demotion of k1 from mem to disk.
    assert_eq!(
      cache
        .put(k3, AlignedBuf::from_slice(&[3; 4096]), CacheHint::Normal)
        .await
        .unwrap(),
      AdmitDecision::Admit
    );
    assert!(cache.get(k1).await.unwrap().is_some());
    assert_eq!(cache.stat().disk_byte, 4096);

    // Corrupt stored block in place and verify CRC32 detects & removes it.
    assert!(cache.corrupt_stored_block(k1));
    assert!(matches!(cache.get(k1).await, Err(CacheErr::CorruptChecksum)));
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
        .await
        .unwrap(),
      AdmitDecision::Admit
    );
    assert!(cache.get(k2).await.unwrap().is_none());
    assert!(cache.get(k3).await.unwrap().is_none());
    assert!(cache.get(k4).await.unwrap().is_some());
    assert!(cache.stat().evict_cnt >= 3);

    // Disk full rejects spill on next memory overflow.
    cache.set_fault(MockCacheFault {
      disk_full: true,
      ..MockCacheFault::default()
    });
    let k5 = make_key(2, 1, 0, 4096, BlockKind::Data);
    let k6 = make_key(2, 1, 4096, 4096, BlockKind::Data);
    assert_eq!(
      cache
        .put(k5, AlignedBuf::from_slice(&[5; 4096]), CacheHint::Normal)
        .await
        .unwrap(),
      AdmitDecision::Admit
    );
    assert!(matches!(
      cache
        .put(k6, AlignedBuf::from_slice(&[6; 4096]), CacheHint::Normal)
        .await,
      Err(CacheErr::RegionFull)
    ));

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
  assert!(!drive(cache.invalidate(key)).unwrap());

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
}
