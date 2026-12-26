//! O02 acceptance suite: tombstone safety, minority rejection, slow-tail non-blocking,
//! pagination/streaming, and 3/5-replica linearizability checking.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::{spawn_local, time::sleep};

#[derive(Clone)]
struct FaultStore {
  inner: MemObjStore,
  delay_ms: Rc<Cell<u64>>,
  corrupt_gets: Rc<Cell<bool>>,
}

impl FaultStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      delay_ms: Rc::new(Cell::new(0)),
      corrupt_gets: Rc::new(Cell::new(false)),
    }
  }

  fn set_delay_ms(&self, ms: u64) {
    self.delay_ms.set(ms);
  }

  fn set_corrupt_gets(&self, corrupt: bool) {
    self.corrupt_gets.set(corrupt);
  }

  async fn maybe_delay(&self) {
    let ms = self.delay_ms.get();
    if ms > 0 {
      sleep(Duration::from_millis(ms)).await;
    }
  }
}

impl ObjStore for FaultStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.maybe_delay().await;
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.maybe_delay().await;
    if self.corrupt_gets.get() && key.as_str().starts_with("d/") {
      let mut bad = self.inner.get(key).await?;
      if let Some(first) = bad.data.first_mut() {
        *first ^= 0xFF;
      }
      return Ok(bad);
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.maybe_delay().await;
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.maybe_delay().await;
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.maybe_delay().await;
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.maybe_delay().await;
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.maybe_delay().await;
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.maybe_delay().await;
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for FaultStore {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.maybe_delay().await;
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.maybe_delay().await;
    self.inner.get_stream(req, on_chunk).await
  }
}

fn make_fault_group(n: usize) -> (WalRepStore<FaultStore>, Vec<FaultStore>) {
  let raw: Vec<FaultStore> = (0..n).map(|_| FaultStore::new()).collect();
  let nodes = raw
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  (WalRepStore::with_writer_id(nodes, 1).unwrap(), raw)
}

#[hio::test]
async fn o02_delete_never_resurrects_after_reconnect_on_3_and_5_replicas() {
  for n in [3_usize, 5] {
    let (wal, _) = make_fault_group(n);
    let fail_cnt = n / 2;
    let key = ObjKey::parse("wal/repro/item").unwrap();
    wal.put(&key, b"old", PutCond::overwrite()).await.unwrap();

    for i in 0..fail_cnt {
      assert!(wal.set_online(&format!("r{i}"), false));
    }
    assert!(wal.delete(&key).await.unwrap());
    for i in 0..fail_cnt {
      assert!(wal.set_online(&format!("r{i}"), true));
    }

    // Reconnected stale replicas must never resurrect `old`.
    assert!(matches!(wal.get(&key).await, Err(ObjErr::NotFound)));
    assert!(matches!(wal.head(&key).await, Err(ObjErr::NotFound)));
    assert!(matches!(
      wal.range_read(&key, RangeSpec { off: 0, len: 2 }).await,
      Err(ObjErr::NotFound)
    ));
    assert!(
      wal
        .list_page(&anydb_spi_obj::ListPageReq::prefix("wal/repro/", 10))
        .await
        .unwrap()
        .item_li
        .is_empty()
    );
    assert!(
      wal
        .list_page(&ListPageReq {
          prefix: "wal/repro/".into(),
          start_after: None,
          limit: 10,
        })
        .await
        .unwrap()
        .item_li
        .is_empty()
    );

    // Disable healthy replicas so only reconnected + 1 healthy remain: tombstone persists.
    for i in fail_cnt..(n - 1) {
      assert!(wal.set_online(&format!("r{i}"), false));
    }
    assert!(matches!(wal.get(&key).await, Err(ObjErr::NotFound)));
    assert!(matches!(wal.head(&key).await, Err(ObjErr::NotFound)));
  }
}

#[hio::test]
async fn o02_minority_reachable_always_errors_for_all_ops() {
  for n in [3_usize, 5] {
    let (wal, _) = make_fault_group(n);
    let key = ObjKey::parse("wal/min/k").unwrap();
    wal.put(&key, b"seed", PutCond::if_absent()).await.unwrap();

    let quorum = n / 2 + 1;
    for i in 0..quorum {
      assert!(wal.set_online(&format!("r{i}"), false));
    }

    assert!(matches!(
      wal.put(&key, b"x", PutCond::overwrite()).await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal.get(&key).await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal.head(&key).await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal.range_read(&key, RangeSpec { off: 0, len: 1 }).await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal.delete(&key).await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal.list_page(&anydb_spi_obj::ListPageReq::prefix("wal/", 10)).await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal.list_page(&anydb_spi_obj::ListPageReq::prefix("wal/", 0)).await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal
        .list_page(&ListPageReq {
          prefix: "wal/".into(),
          start_after: None,
          limit: 10,
        })
        .await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal
        .list_page(&ListPageReq {
          prefix: "wal/".into(),
          start_after: None,
          limit: 0,
        })
        .await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal
        .put_stream(
          StreamPutInit::new(key.clone(), PutCond::overwrite()),
          || async { Ok(None) }
        )
        .await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal
        .get_stream(StreamGetReq::new(key.clone()), |_| async { Ok(()) })
        .await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
    assert!(matches!(
      wal.fence_epoch("scope", Epoch(9)).await,
      Err(ObjErr::Backend(msg)) if msg.contains("quorum")
    ));
  }
}

#[hio::test]
async fn o02_slow_tail_does_not_block_confirmed_quorum() {
  for n in [3_usize, 5] {
    let (wal, stores) = make_fault_group(n);
    let fail_cnt = n / 2;
    for s in stores.iter().take(fail_cnt) {
      s.set_delay_ms(500);
    }
    let key = ObjKey::parse("wal/fast/k").unwrap();
    let t0 = Instant::now();

    wal.fence_epoch("fast", Epoch(2)).await.unwrap();
    wal
      .put(
        &key,
        b"quorum-fast-payload",
        PutCond::fence("fast", Epoch(2)),
      )
      .await
      .unwrap();
    assert_eq!(wal.get(&key).await.unwrap().data, b"quorum-fast-payload");
    assert_eq!(
      wal
        .range_read(&key, RangeSpec { off: 7, len: 4 })
        .await
        .unwrap(),
      b"fast"
    );
    assert_eq!(wal.head(&key).await.unwrap().size_byte, 19);
    let sk = ObjKey::parse("wal/fast/stream").unwrap();
    let mut parts = vec![vec![1_u8; 64], vec![2_u8; 64]].into_iter();
    wal
      .put_stream(
        StreamPutInit {
          key: sk.clone(),
          cond: PutCond::if_absent(),
          chunk_byte: 64,
          max_inflight: 2,
          checksum_alg: ChecksumAlg::Crc32c,
        },
        || {
          let next = parts.next();
          async move { Ok(next) }
        },
      )
      .await
      .unwrap();
    let mut got = Vec::new();
    let total = wal
      .get_stream(StreamGetReq::new(sk), |c| {
        got.extend_from_slice(&c);
        async { Ok(()) }
      })
      .await
      .unwrap();
    assert_eq!(total, 128);
    assert_eq!(got.len(), 128);
    assert!(wal.delete(&key).await.unwrap());
    let elapsed = t0.elapsed();
    assert!(
      elapsed < Duration::from_millis(250),
      "n={n}: slow tail blocked quorum for {elapsed:?}"
    );
  }
}

#[hio::test]
async fn o02_pagination_streaming_corrupt_fallback_and_cancel() {
  let (wal, stores) = make_fault_group(3);
  // Corrupt blob reads on replica 0; reads must seamlessly verify and recover from healthy peers.
  let vec_key = ObjKey::parse("vec/123456789").unwrap();
  let meta = wal
    .put(&vec_key, b"123456789", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(meta.checksum, Checksum::crc32c(b"123456789"));
  stores[0].set_corrupt_gets(true);
  assert_eq!(wal.get(&vec_key).await.unwrap().data, b"123456789");
  stores[0].set_corrupt_gets(false);

  // Mid-stream cancellation publishes zero metadata.
  let cancel_key = ObjKey::parse("stream/cancel").unwrap();
  let step = Cell::new(0_u8);
  let res = wal
    .put_stream(
      StreamPutInit::new(cancel_key.clone(), PutCond::if_absent()),
      || {
        let cur = step.get();
        step.set(cur + 1);
        async move {
          if cur == 0 {
            Ok(Some(vec![0xAA_u8; 32]))
          } else {
            Err(ObjErr::Cancelled)
          }
        }
      },
    )
    .await;
  assert!(matches!(res, Err(ObjErr::Cancelled)));
  assert!(matches!(wal.head(&cancel_key).await, Err(ObjErr::NotFound)));

  // Pagination across page sizes with tombstones interleaved.
  let mut expected = Vec::new();
  for i in 0..17_u32 {
    let name = format!("pg/{i:02}");
    let k = ObjKey::parse(&name).unwrap();
    wal
      .put(&k, name.as_bytes(), PutCond::if_absent())
      .await
      .unwrap();
    if i % 4 == 1 {
      assert!(wal.delete(&k).await.unwrap());
    } else {
      expected.push(name);
    }
  }
  for page_size in [1, 2, 5, 17] {
    let mut got = Vec::new();
    let mut cursor = None;
    loop {
      let page = wal
        .list_page(&ListPageReq {
          prefix: "pg/".into(),
          start_after: cursor.clone(),
          limit: page_size,
        })
        .await
        .unwrap();
      got.extend(page.item_li.into_iter().map(|m| m.key.as_str().to_owned()));
      if !page.truncated {
        assert!(page.next_cursor.is_none());
        break;
      }
      cursor = page.next_cursor;
    }
    assert_eq!(got, expected, "page_size={page_size}");
  }
}

type RegState = Option<(u64, Vec<u8>)>;

#[derive(Debug, Clone, PartialEq, Eq)]
enum OpKind {
  Put(Vec<u8>),
  PutIfAbsent(Vec<u8>),
  Delete,
  DeleteIfVer(u64),
  Get,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum OpRet {
  PutOk(u64),
  AlreadyExists,
  Deleted(bool),
  GetVal(RegState),
  Err,
}

#[derive(Debug, Clone)]
struct Event {
  id: usize,
  start: u64,
  end: u64,
  kind: OpKind,
  ret: OpRet,
}

fn step_model(state: &RegState, kind: &OpKind, ret: &OpRet) -> Option<RegState> {
  match (kind, ret) {
    (OpKind::Put(v), OpRet::PutOk(ver)) => Some(Some((*ver, v.clone()))),
    (OpKind::PutIfAbsent(v), OpRet::PutOk(ver)) if state.is_none() => Some(Some((*ver, v.clone()))),
    (OpKind::PutIfAbsent(_), OpRet::AlreadyExists) if state.is_some() => Some(state.clone()),
    (OpKind::Delete, OpRet::Deleted(true)) if state.is_some() => Some(None),
    (OpKind::Delete, OpRet::Deleted(false)) if state.is_none() => Some(None),
    (OpKind::DeleteIfVer(want), OpRet::Deleted(true)) => state
      .as_ref()
      .and_then(|(ver, _)| (*ver == *want).then_some(None)),
    (OpKind::DeleteIfVer(want), OpRet::Deleted(false)) => {
      state.as_ref().map_or(Some(None), |(ver, _)| {
        (*ver != *want).then(|| state.clone())
      })
    }
    (OpKind::Get, OpRet::GetVal(got)) if got == state => Some(state.clone()),
    _ => None,
  }
}

fn check_linearizable_dfs(events: &[Event], used: &mut [bool], state: &RegState) -> bool {
  let mut remaining = 0_usize;
  let mut min_end = u64::MAX;
  for (i, ev) in events.iter().enumerate() {
    if !used[i] {
      remaining += 1;
      if ev.end < min_end {
        min_end = ev.end;
      }
    }
  }
  if remaining == 0 {
    return true;
  }
  for (i, ev) in events.iter().enumerate() {
    if used[i] || ev.start > min_end {
      continue;
    }
    if let Some(next_state) = step_model(state, &ev.kind, &ev.ret) {
      used[i] = true;
      if check_linearizable_dfs(events, used, &next_state) {
        return true;
      }
      used[i] = false;
    }
  }
  false
}

fn next_rand(seed: &mut u64) -> u64 {
  *seed = seed
    .wrapping_mul(6364136223846793005)
    .wrapping_add(1442695040888963407);
  *seed
}

#[hio::test]
async fn o02_linearizability_3_and_5_replicas_zero_counterexamples() {
  for (n, seed_init) in [(3_usize, 0xA5A5_0003_u64), (5_usize, 0x5A5A_0005_u64)] {
    let mut seed = seed_init;
    for trial in 0..10_u32 {
      let (wal, stores) = make_fault_group(n);
      let key = ObjKey::parse("lin/reg").unwrap();
      let tick = Rc::new(Cell::new(0_u64));
      let events = Rc::new(RefCell::new(Vec::<Event>::new()));

      // Inject random per-replica latency (0..8ms).
      for s in &stores {
        let d = next_rand(&mut seed) % 6;
        s.set_delay_ms(d);
      }

      let mut handles = Vec::new();
      for worker in 0..4_usize {
        let w = wal.clone();
        let k = key.clone();
        let tick = Rc::clone(&tick);
        let events = Rc::clone(&events);
        let op_tag = next_rand(&mut seed) % 5;
        let val = format!("t{trial}-w{worker}").into_bytes();
        handles.push(spawn_local(async move {
          let want_ver = if op_tag == 3 {
            match w.head(&k).await {
              Ok(m) => m.version,
              Err(_) => {
                sleep(Duration::from_millis(2)).await;
                w.head(&k).await.map_or(0, |m| m.version)
              }
            }
          } else {
            0
          };
          let t_start = tick.get() + 1;
          tick.set(t_start);
          let (kind, ret) = match op_tag {
            0 => {
              let r = w.put(&k, &val, PutCond::overwrite()).await;
              let ret = match r {
                Ok(m) => OpRet::PutOk(m.version),
                Err(_) => OpRet::Err,
              };
              (OpKind::Put(val), ret)
            }
            1 => {
              let r = w.put(&k, &val, PutCond::if_absent()).await;
              let ret = match r {
                Ok(m) => OpRet::PutOk(m.version),
                Err(ObjErr::AlreadyExists) => OpRet::AlreadyExists,
                Err(_) => OpRet::Err,
              };
              (OpKind::PutIfAbsent(val), ret)
            }
            2 => {
              let r = w.delete(&k).await;
              let ret = match r {
                Ok(b) => OpRet::Deleted(b),
                Err(_) => OpRet::Err,
              };
              (OpKind::Delete, ret)
            }
            3 => {
              let r = w.delete_if_version(&k, want_ver).await;
              let ret = match r {
                Ok(b) => OpRet::Deleted(b),
                Err(_) => OpRet::Err,
              };
              (OpKind::DeleteIfVer(want_ver), ret)
            }
            _ => {
              let r = w.get(&k).await;
              let ret = match r {
                Ok(v) => OpRet::GetVal(Some((v.meta.version, v.data))),
                Err(ObjErr::NotFound) => OpRet::GetVal(None),
                Err(_) => OpRet::Err,
              };
              (OpKind::Get, ret)
            }
          };
          let t_end = tick.get() + 1;
          tick.set(t_end);
          events.borrow_mut().push(Event {
            id: worker,
            start: t_start,
            end: t_end,
            kind,
            ret,
          });
        }));
      }

      // Toggle one minority replica mid-flight and reconnect before completion.
      let fault_idx = (next_rand(&mut seed) as usize) % n;
      let _ = wal.set_online(&format!("r{fault_idx}"), false);
      sleep(Duration::from_millis(3)).await;
      let _ = wal.set_online(&format!("r{fault_idx}"), true);

      for h in handles {
        h.await.unwrap();
      }
      let hist: Vec<Event> = events
        .borrow()
        .iter()
        .filter(|e| !matches!(e.ret, OpRet::Err))
        .cloned()
        .collect();
      let mut used = vec![false; hist.len()];
      assert!(
        check_linearizable_dfs(&hist, &mut used, &None),
        "n={n} trial={trial} seed={seed_init:#x} non-linearizable history: {hist:?}"
      );
      let _ = hist.first().map(|e| e.id);
    }
  }
}
