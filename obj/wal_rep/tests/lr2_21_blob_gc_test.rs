//! Acceptance tests for `LR2_21` Phase 1: bounded stale `d/` blob GC preserving `m/` tombstones.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{INLINE_META_MAX, ReplicaNode, WalGcCfg, WalRepStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::time::sleep;

const B64_ORD: &[u8; 64] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz";

type CallbackSlot = Rc<RefCell<Option<Box<dyn FnMut() -> Rc<Cell<bool>>>>>>;

#[derive(Clone, Default)]
struct FaultReplica {
  inner: MemObjStore,
  fail_meta_put: Rc<Cell<bool>>,
  fail_meta_if_ver_put: Rc<Cell<bool>>,
  on_blob_read: CallbackSlot,
}

impl FaultReplica {
  async fn fire_blob_read(&self) {
    let done = self.on_blob_read.borrow_mut().take().map(|mut cb| cb());
    if let Some(flag) = done {
      for _ in 0..2_000 {
        if flag.get() {
          return;
        }
        sleep(Duration::from_millis(1)).await;
      }
      panic!("blob read switch hook did not finish");
    }
  }
}

impl ObjStore for FaultReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("m/") {
      if self.fail_meta_put.get() {
        return Err(ObjErr::Backend("injected meta put failure".into()));
      }
      if self.fail_meta_if_ver_put.get() && matches!(cond.match_cond, PutMatch::IfVersion(_)) {
        return Err(ObjErr::Backend("injected meta clear failure".into()));
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("d/") {
      self.fire_blob_read().await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().starts_with("d/") {
      self.fire_blob_read().await;
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for FaultReplica {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    if req.key.as_str().starts_with("d/") {
      self.fire_blob_read().await;
    }
    self.inner.get_stream(req, on_chunk).await
  }
}

fn make_group() -> (WalRepStore<FaultReplica>, [FaultReplica; 3]) {
  let reps = [
    FaultReplica::default(),
    FaultReplica::default(),
    FaultReplica::default(),
  ];
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  (WalRepStore::with_writer_id(nodes, 1).unwrap(), reps)
}

fn make_peer(reps: &[FaultReplica; 3], writer_id: u64) -> WalRepStore<FaultReplica> {
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| {
      ReplicaNode::new(
        format!("r{i}"),
        FaultReplica {
          inner: s.inner.clone(),
          ..FaultReplica::default()
        },
      )
    })
    .collect();
  WalRepStore::with_writer_id(nodes, writer_id).unwrap()
}

fn zero_grace_cfg() -> WalGcCfg {
  WalGcCfg {
    superseded_grace: Duration::ZERO,
    orphan_grace: Duration::ZERO,
    ..WalGcCfg::default()
  }
}

fn ext_blob(tag: &str) -> Vec<u8> {
  let mut buf = vec![b'.'; INLINE_META_MAX + 1];
  let n = tag.len().min(buf.len());
  buf[..n].copy_from_slice(&tag.as_bytes()[..n]);
  buf
}

fn push_ord_u64(v: u64, dst: &mut Vec<u8>) {
  if v <= 240 {
    dst.push(v as u8);
  } else if v <= 2288 {
    let d = v - 241;
    dst.push(241 + (d >> 8) as u8);
    dst.push((d & 0xFF) as u8);
  } else if v <= 67_824 {
    let d = v - 2289;
    dst.push(249);
    dst.push((d >> 8) as u8);
    dst.push((d & 0xFF) as u8);
  } else {
    let len = (64_usize.saturating_sub(v.leading_zeros() as usize)).div_ceil(8);
    dst.push(247 + len as u8);
    let be = v.to_be_bytes();
    dst.extend_from_slice(&be[8 - len..]);
  }
}

fn encode_b64_ord(raw: &[u8]) -> String {
  let mut out = Vec::with_capacity(raw.len().div_ceil(3) * 4);
  let (chunks, rem) = raw.as_chunks::<3>();
  for &[b0, b1, b2] in chunks {
    out.push(B64_ORD[usize::from(b0 >> 2)]);
    out.push(B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))]);
    out.push(B64_ORD[usize::from(((b1 & 0x0F) << 2) | (b2 >> 6))]);
    out.push(B64_ORD[usize::from(b2 & 0x3F)]);
  }
  match *rem {
    [b0] => {
      out.push(B64_ORD[usize::from(b0 >> 2)]);
      out.push(B64_ORD[usize::from((b0 & 0x03) << 4)]);
    }
    [b0, b1] => {
      out.push(B64_ORD[usize::from(b0 >> 2)]);
      out.push(B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))]);
      out.push(B64_ORD[usize::from((b1 & 0x0F) << 2)]);
    }
    _ => {}
  }
  String::from_utf8(out).unwrap()
}

fn encode_ver_tok(epoch: u64, seq: u64, writer_id: u64, attempt_seq: u64) -> String {
  let mut raw = Vec::new();
  push_ord_u64(epoch, &mut raw);
  push_ord_u64(seq, &mut raw);
  push_ord_u64(writer_id, &mut raw);
  push_ord_u64(attempt_seq, &mut raw);
  encode_b64_ord(&raw)
}

async fn sleep_at_least(min: Duration) {
  let start = Instant::now();
  while start.elapsed() < min {
    sleep(Duration::from_millis(10)).await;
  }
}

async fn count_d_keys(reps: &[FaultReplica; 3]) -> [usize; 3] {
  let mut out = [0_usize; 3];
  for (i, rep) in reps.iter().enumerate() {
    let page = rep
      .inner
      .list_page(&ListPageReq::prefix("d/", 512))
      .await
      .unwrap();
    out[i] = page.item_li.len();
  }
  out
}

#[hio::test]
async fn lr2_21_overwrites_respect_superseded_grace_and_paginate() {
  let (wal, reps) = make_group();
  let key = ObjKey::parse("lr2_21/overwrite/log").unwrap();
  for i in 0..100_u32 {
    wal
      .put(
        &key,
        &ext_blob(&format!("val-{i:03}")),
        PutCond::overwrite(),
      )
      .await
      .unwrap();
  }

  let grace_cfg = WalGcCfg {
    superseded_grace: Duration::from_millis(50),
    orphan_grace: Duration::from_secs(300),
    max_scan_per_replica: 32,
    max_delete_per_replica: 20,
    max_tracked: 4096,
  };

  // First pass records candidates and defers every superseded blob within grace.
  let mut total_deferred = 0_usize;
  loop {
    let st = wal.gc_stale_blobs(grace_cfg).await.unwrap();
    assert_eq!(st.deleted_superseded, 0);
    assert_eq!(st.deleted_orphan, 0);
    total_deferred += st.deferred_grace;
    if !st.has_more {
      break;
    }
  }
  assert!(total_deferred >= 99);

  sleep_at_least(Duration::from_millis(65)).await;

  let mut deleted = 0_usize;
  let mut saw_has_more = false;
  for _ in 0..64 {
    let st = wal.gc_stale_blobs(grace_cfg).await.unwrap();
    deleted += st.deleted_superseded;
    saw_has_more |= st.has_more;
    if !st.has_more {
      break;
    }
  }
  assert!(saw_has_more);
  assert!(deleted >= 99);
  for cnt in count_d_keys(&reps).await {
    assert!(cnt <= 1, "expected at most 1 live d/ blob, got {cnt}");
  }
  assert_eq!(wal.get(&key).await.unwrap().data, ext_blob("val-099"));
}

#[hio::test]
async fn lr2_21_delete_clears_blobs_while_preserving_tombstone_epoch_and_seq() {
  let (wal, reps) = make_group();
  let key = ObjKey::parse("lr2_21/tombstone/k").unwrap();
  let put_meta = wal
    .put(
      &key,
      &ext_blob("payload-v1"),
      PutCond::fence("scope-t", Epoch(5)),
    )
    .await
    .unwrap();
  assert_eq!(put_meta.version, 1);
  assert!(wal.delete(&key, DeleteCond::any()).await.unwrap());

  let stats = wal.gc_stale_blobs(zero_grace_cfg()).await.unwrap();
  assert!(stats.deleted_superseded >= wal.quorum());
  assert_eq!(count_d_keys(&reps).await, [0, 0, 0]);

  let mkey = ObjKey::parse("m/lr2_21/tombstone/k").unwrap();
  let mut m_cnt = 0_usize;
  for rep in &reps {
    if rep.inner.head(&mkey).await.is_ok() {
      m_cnt += 1;
    }
  }
  assert!(m_cnt >= wal.quorum(), "tombstone m/ slots must remain");
  assert!(matches!(wal.head(&key).await, Err(ObjErr::NotFound)));
  assert!(matches!(
    wal
      .put(&key, b"stale", PutCond::fence("scope-t", Epoch(4)))
      .await,
    Err(ObjErr::StaleEpoch { .. })
  ));
  let recreated = wal
    .put(&key, b"payload-v3", PutCond::fence("scope-t", Epoch(5)))
    .await
    .unwrap();
  assert_eq!(recreated.version, 3);
}

#[hio::test]
async fn lr2_21_orphan_deferred_when_replica_offline_or_prepared_and_cleaned_after_grace() {
  // Case A: offline replica blocks orphan deletion until all N replicas are online and grace passes.
  let (wal, reps) = make_group();
  let tok = encode_ver_tok(1, 9, 7, 3);
  let orphan = ObjKey::parse(&format!("d/{tok}/lr2_21/orphan/off")).unwrap();
  reps[0]
    .inner
    .put(&orphan, b"orphan-bytes", PutCond::if_absent())
    .await
    .unwrap();

  assert!(wal.set_online("r2", false));
  let st_off = wal.gc_stale_blobs(zero_grace_cfg()).await.unwrap();
  assert_eq!(st_off.deleted_orphan, 0);
  assert_eq!(st_off.deferred_offline, 1);
  assert!(reps[0].inner.head(&orphan).await.is_ok());

  assert!(wal.set_online("r2", true));
  let grace = WalGcCfg {
    superseded_grace: Duration::ZERO,
    orphan_grace: Duration::from_millis(40),
    ..WalGcCfg::default()
  };
  let st_g0 = wal.gc_stale_blobs(grace).await.unwrap();
  assert_eq!(st_g0.deleted_orphan, 0);
  assert_eq!(st_g0.deferred_grace, 1);

  sleep_at_least(Duration::from_millis(55)).await;
  let st_done = wal.gc_stale_blobs(grace).await.unwrap();
  assert_eq!(st_done.deleted_orphan, 1);
  assert!(matches!(
    reps[0].inner.head(&orphan).await,
    Err(ObjErr::NotFound)
  ));

  // Case B: remote prepared slot aborts orphan GC and clears orphan_seen.
  let (wal2, reps2) = make_group();
  reps2[0].fail_meta_put.set(true);
  reps2[1].fail_meta_if_ver_put.set(true);
  reps2[2].fail_meta_put.set(true);
  let prep_key = ObjKey::parse("lr2_21/orphan/prep").unwrap();
  assert!(
    wal2
      .put(&prep_key, &ext_blob("in-flight"), PutCond::overwrite())
      .await
      .is_err()
  );
  reps2[0].fail_meta_put.set(false);
  reps2[1].fail_meta_if_ver_put.set(false);
  reps2[2].fail_meta_put.set(false);

  // Confirm r0 holds an orphan blob without m/, while r1 holds the prepared slot.
  let r0_d = reps2[0]
    .inner
    .list_page(&ListPageReq::prefix("d/", 16))
    .await
    .unwrap();
  assert_eq!(r0_d.item_li.len(), 1);
  let orphan_bkey = r0_d.item_li[0].key.clone();
  let prep_mkey = ObjKey::parse("m/lr2_21/orphan/prep").unwrap();
  assert!(matches!(
    reps2[0].inner.head(&prep_mkey).await,
    Err(ObjErr::NotFound)
  ));
  assert!(reps2[1].inner.head(&prep_mkey).await.is_ok());

  let grace2 = WalGcCfg {
    superseded_grace: Duration::ZERO,
    orphan_grace: Duration::from_millis(40),
    ..WalGcCfg::default()
  };
  assert_eq!(wal2.gc_stale_blobs(grace2).await.unwrap().deleted_orphan, 0);
  sleep_at_least(Duration::from_millis(55)).await;
  // Abort due to r1 holding prepared must remove the key from orphan_seen.
  assert_eq!(wal2.gc_stale_blobs(grace2).await.unwrap().deleted_orphan, 0);
  assert!(reps2[0].inner.head(&orphan_bkey).await.is_ok());

  // Removing r1's prepared slot must restart the orphan grace window.
  reps2[1]
    .inner
    .delete(&prep_mkey, DeleteCond::any())
    .await
    .unwrap();
  let st_reset = wal2.gc_stale_blobs(grace2).await.unwrap();
  assert_eq!(st_reset.deleted_orphan, 0);
  assert!(st_reset.deferred_grace >= 1);
  sleep_at_least(Duration::from_millis(55)).await;
  let st_cleaned = wal2.gc_stale_blobs(grace2).await.unwrap();
  assert!(st_cleaned.deleted_orphan >= 1);
  assert!(matches!(
    reps2[0].inner.head(&orphan_bkey).await,
    Err(ObjErr::NotFound)
  ));
}

#[hio::test]
async fn lr2_21_failed_prepare_cleanup_deletes_unreferenced_blob_immediately() {
  let (wal, reps) = make_group();
  reps[1].fail_meta_put.set(true);
  reps[2].fail_meta_put.set(true);
  let key = ObjKey::parse("lr2_21/abort/cleanup").unwrap();
  assert!(
    wal
      .put(&key, &ext_blob("aborted"), PutCond::overwrite())
      .await
      .is_err()
  );
  let cnt = count_d_keys(&reps).await;
  assert_eq!(
    cnt[0], 0,
    "cleared prepared replica must delete its d/ blob"
  );
}

#[hio::test]
async fn lr2_21_read_retries_after_superseded_gc_and_preserves_missing_current_error() {
  let (wal, reps) = make_group();
  let peer = make_peer(&reps, 2);
  let key = ObjKey::parse("lr2_21/retry/obj").unwrap();
  wal
    .put(&key, &ext_blob("v1-initial-data"), PutCond::overwrite())
    .await
    .unwrap();

  let arm_switch = |reps: &[FaultReplica; 3],
                    peer: &WalRepStore<FaultReplica>,
                    key: &ObjKey,
                    next: Option<Vec<u8>>| {
    let triggered = Rc::new(Cell::new(false));
    let done = Rc::new(Cell::new(false));
    for rep in reps {
      let peer = peer.clone();
      let key = key.clone();
      let triggered = Rc::clone(&triggered);
      let done = Rc::clone(&done);
      let next = next.clone();
      *rep.on_blob_read.borrow_mut() = Some(Box::new(move || {
        if !triggered.replace(true) {
          let peer = peer.clone();
          let key = key.clone();
          let done_bg = Rc::clone(&done);
          let next = next.clone();
          hio::spawn_local(async move {
            match next {
              Some(data) => {
                let _ = peer.put(&key, &data, PutCond::overwrite()).await;
              }
              None => {
                let _ = peer.delete(&key, DeleteCond::any()).await;
              }
            }
            let _ = peer.gc_stale_blobs(zero_grace_cfg()).await;
            done_bg.set(true);
          });
        }
        Rc::clone(&done)
      }));
    }
  };

  // get retries when v1 is GC'd after v2 commits.
  let v2_data = ext_blob("v2-replacement-payload");
  arm_switch(&reps, &peer, &key, Some(v2_data.clone()));
  let got = wal.get(&key).await.unwrap();
  assert_eq!(got.data, v2_data);

  // range_read retries when v2 is GC'd after v3 commits and re-resolves range against v3.
  arm_switch(
    &reps,
    &peer,
    &key,
    Some(ext_blob("v3-range-replacement-bytes")),
  );
  let slice = wal
    .range_read(&key, RangeSpec { off: 3, len: 5 })
    .await
    .unwrap();
  assert_eq!(slice, b"range");

  // get_stream retries before sending any byte when v3 is GC'd after v4 commits.
  let v4_data = ext_blob("v4-stream-payload-ok");
  arm_switch(&reps, &peer, &key, Some(v4_data.clone()));
  let mut out = Vec::new();
  let n = wal
    .get_stream(StreamGetReq::new(key.clone()), |chunk| {
      out.extend_from_slice(&chunk);
      async { Ok(()) }
    })
    .await
    .unwrap();
  assert_eq!(n, out.len() as u64);
  assert_eq!(out, v4_data);

  // range_read re-resolves against a shorter newly committed version and rejects InvalidRange.
  arm_switch(&reps, &peer, &key, Some(ext_blob("tiny")));
  assert!(matches!(
    wal
      .range_read(
        &key,
        RangeSpec {
          off: (INLINE_META_MAX + 10) as u64,
          len: 4
        }
      )
      .await,
    Err(ObjErr::InvalidRange)
  ));

  // Tombstone switch causes get to return NotFound cleanly after retry.
  arm_switch(&reps, &peer, &key, None);
  assert!(matches!(wal.get(&key).await, Err(ObjErr::NotFound)));

  // Recreate a live version, then delete its current blob directly without advancing version.
  wal
    .put(&key, &ext_blob("current-missing"), PutCond::overwrite())
    .await
    .unwrap();
  let d_page = reps[0]
    .inner
    .list_page(&ListPageReq::prefix("d/", 16))
    .await
    .unwrap();
  for rep in &reps {
    for item in &d_page.item_li {
      rep
        .inner
        .delete(&item.key, DeleteCond::any())
        .await
        .unwrap();
    }
  }
  assert!(matches!(
    wal.get(&key).await,
    Err(ObjErr::QuorumUnavailable(_))
  ));
  assert!(matches!(
    wal.range_read(&key, RangeSpec { off: 0, len: 4 }).await,
    Err(ObjErr::QuorumUnavailable(_))
  ));
}

#[hio::test]
async fn lr2_21_parse_blob_key_boundaries_and_invalid_tokens() {
  let (wal, reps) = make_group();
  let boundaries = [0_u64, 240, 241, 2288, 2289, 67_824, 67_825, u64::MAX];

  // Valid tokens across all 4 varint slots plus nested logical keys containing '/'.
  let mut valid_keys = Vec::new();
  for &val in &boundaries {
    let tok = encode_ver_tok(val, val, val, val);
    let key = ObjKey::parse(&format!("d/{tok}/lr2_21/nested/path/{val}")).unwrap();
    reps[0]
      .inner
      .put(&key, b"b", PutCond::if_absent())
      .await
      .unwrap();
    valid_keys.push(key);
  }

  // Invalid tokens must never be parsed or deleted by GC.
  let valid_tok = encode_ver_tok(1, 1, 1, 1);
  let mut trailing_bits_rem2 = encode_ver_tok(0, 0, 0, 0);
  // 4 zero bytes -> 6 base64 chars; last char has 4 unused low bits.
  trailing_bits_rem2.pop();
  trailing_bits_rem2.push('0');
  let mut trailing_bits_rem3 = encode_b64_ord(&[0_u8; 5]);
  // 5 zero bytes -> 7 base64 chars; last char has 2 unused low bits.
  trailing_bits_rem3.pop();
  trailing_bits_rem3.push('0');
  let mut extra_varint_raw = Vec::new();
  for _ in 0..5 {
    push_ord_u64(0, &mut extra_varint_raw);
  }
  let extra_varint_tok = encode_b64_ord(&extra_varint_raw);
  let mut non_canon_raw = vec![250, 0, 0, 0];
  for _ in 0..3 {
    push_ord_u64(0, &mut non_canon_raw);
  }
  let non_canon_tok = encode_b64_ord(&non_canon_raw);

  let invalid_keys = [
    ObjKey::parse("d/!bad/k").unwrap(),
    ObjKey::parse("d/-----/k").unwrap(),
    ObjKey::parse(&format!("d/{trailing_bits_rem2}/k")).unwrap(),
    ObjKey::parse(&format!("d/{trailing_bits_rem3}/k")).unwrap(),
    ObjKey::parse(&format!("d/{extra_varint_tok}/k")).unwrap(),
    ObjKey::parse(&format!("d/{non_canon_tok}/k")).unwrap(),
    ObjKey::parse(&format!("d/{valid_tok}")).unwrap(),
  ];
  for key in &invalid_keys {
    reps[0]
      .inner
      .put(key, b"inv", PutCond::if_absent())
      .await
      .unwrap();
  }

  let stats = wal.gc_stale_blobs(zero_grace_cfg()).await.unwrap();
  assert_eq!(stats.deleted_orphan, valid_keys.len());
  assert_eq!(stats.deleted_superseded, 0);
  for key in &valid_keys {
    assert!(matches!(
      reps[0].inner.head(key).await,
      Err(ObjErr::NotFound)
    ));
  }
  for key in &invalid_keys {
    assert!(
      reps[0].inner.head(key).await.is_ok(),
      "invalid blob key must be ignored: {}",
      key.as_str()
    );
  }
}

#[hio::test]
async fn lr2_21_distinct_writer_attempt_seq_blobs_gc_to_latest() {
  let (w1, reps) = make_group();
  let w2 = make_peer(&reps, 2);
  let key = ObjKey::parse("lr2_21/attempt-seq").unwrap();
  let w2_a1 = ext_blob("w2-a1");

  w1.put(&key, &ext_blob("w1-a0"), PutCond::if_absent())
    .await
    .unwrap();
  w1.put(&key, &ext_blob("w1-a1"), PutCond::overwrite())
    .await
    .unwrap();
  w2.put(&key, &ext_blob("w2-a0"), PutCond::overwrite())
    .await
    .unwrap();
  w2.put(&key, &w2_a1, PutCond::overwrite()).await.unwrap();

  let before = reps[0]
    .inner
    .list_page(&ListPageReq::prefix("d/", 64))
    .await
    .unwrap();
  assert_eq!(before.item_li.len(), 4);

  let gc_stats = w1.gc_stale_blobs(zero_grace_cfg()).await.unwrap();
  assert!(gc_stats.deleted_superseded >= 3);
  let remaining = reps[0]
    .inner
    .list_page(&ListPageReq::prefix("d/", 64))
    .await
    .unwrap();
  assert_eq!(remaining.item_li.len(), 1);
  assert_eq!(
    reps[0]
      .inner
      .get(&remaining.item_li[0].key)
      .await
      .unwrap()
      .data,
    w2_a1
  );
  assert_eq!(w1.get(&key).await.unwrap().data, w2_a1);
}
