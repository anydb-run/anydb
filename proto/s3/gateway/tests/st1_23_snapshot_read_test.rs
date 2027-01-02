//! ST1_23 regression tests: snapshot-consistent object/extra/version reads and stream cancellation.

mod common;
#[path = "st1_23_snapshot_read/stream_cancel.rs"]
mod stream_cancel;

use core::cell::{Cell, RefCell};
use std::{net::SocketAddr, rc::Rc, time::Duration};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{ObjectCurrentRecord, key::object_current_key};
use anydb_s3_gateway::{
  S3GatewayCfg, bind_s3_gateway,
  meta::{DEFAULT_BUCKET_NS, compute_etag_bytes, format_etag_bytes, push_unique_fence},
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, ScanStatus,
  ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs, TenantId};
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_signed, setup_tenant_owner};
use hio::{spawn_local, time::sleep};

#[derive(Clone, Copy, PartialEq, Eq)]
enum LateShardMode {
  PinnedTs,
  UnpinnedNone,
}

struct CrossShardBarrier {
  mode: LateShardMode,
  cur_entered: bool,
  writer_done: bool,
}

struct WatchedKeys {
  cur_key: Vec<u8>,
}

/// KV wrapper that counts single-key object reads and injects pinned/unpinned barriers.
#[derive(Clone)]
struct SnapshotProbeKv {
  inner: MemKvStore,
  watch: Rc<RefCell<Option<WatchedKeys>>>,
  cur_get_cnt: Rc<Cell<usize>>,
  barrier: Rc<RefCell<Option<CrossShardBarrier>>>,
}

impl SnapshotProbeKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      watch: Rc::new(RefCell::new(None)),
      cur_get_cnt: Rc::new(Cell::new(0)),
      barrier: Rc::new(RefCell::new(None)),
    }
  }

  fn cur_entered(&self) -> bool {
    self
      .barrier
      .borrow()
      .as_ref()
      .is_some_and(|b| b.cur_entered)
  }
}

macro_rules! fwd_kv {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvStore for SnapshotProbeKv {
  type Txn = MemKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    let watched = self
      .watch
      .borrow()
      .as_ref()
      .is_some_and(|w| key == w.cur_key.as_slice());
    if watched {
      self.cur_get_cnt.set(self.cur_get_cnt.get() + 1);
      let barrier_mode = self
        .barrier
        .borrow()
        .as_ref()
        .filter(|b| !b.cur_entered)
        .map(|b| b.mode);
      if let Some(mode) = barrier_mode {
        let pin_ts = match read_ts {
          Some(ts) => ts,
          None => {
            let fence = self.inner.shard_fence(key)?;
            self.inner.write_batch(&[fence], &[], deadline).await?
          }
        };
        if let Some(b) = self.barrier.borrow_mut().as_mut() {
          b.cur_entered = true;
        }
        for _ in 0..2_500 {
          if self.barrier.borrow().as_ref().is_none_or(|b| b.writer_done) {
            break;
          }
          sleep(Duration::from_millis(4)).await;
        }
        let target_ts = match mode {
          LateShardMode::PinnedTs => Some(pin_ts),
          LateShardMode::UnpinnedNone => None,
        };
        return self.inner.get(key, target_ts, deadline).await;
      }
    }
    self.inner.get(key, read_ts, deadline).await
  }

  fwd_kv! {
    get_versioned(key: &[u8], read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(key_li: &[&[u8]], read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(range: &KeyRange, read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(range: &KeyRange, read_ts: Option<HlcTs>, out: &mut KvBatch, deadline: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    write_batch(fence_li: &[ShardFence], item_li: &[WriteItem], deadline: Option<DeadlineMs>) -> KvResult<HlcTs>;
    delete_range(fence_li: &[ShardFence], start: &[u8], end: &[u8], deadline: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

impl CdcSource for SnapshotProbeKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

struct Harness {
  kv: SnapshotProbeKv,
  tid: TenantId,
  addr: SocketAddr,
  host: String,
  ak: String,
  sk: Vec<u8>,
  stop: Shutdown,
  srv: hio::JoinHandle<()>,
}

impl Harness {
  async fn start(name: &str, secret: &[u8]) -> Self {
    let kv = SnapshotProbeKv::new();
    let obj = MemObjStore::new();
    let plane = TenantPlane::new(kv.inner.clone()).expect("tenant plane");
    plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("bootstrap root");
    let (tid, _session, ak, sk) = setup_tenant_owner(&plane, name, name, secret).await;
    let stop = Shutdown::new();
    let cfg = S3GatewayCfg {
      base_domain: None,
      cleanup_sweep_interval: None,
      max_skew_secs: None,
      ..S3GatewayCfg::default()
    };
    let bound = bind_s3_gateway(
      "127.0.0.1:0".parse().expect("bind addr"),
      kv.clone(),
      obj,
      cfg,
      stop.clone(),
    )
    .expect("bind gateway");
    let addr = bound.local_addr().expect("local addr");
    let host = addr.to_string();
    let srv = spawn_local(async move {
      let _ = bound.serve().await;
    });
    Self {
      kv,
      tid,
      addr,
      host,
      ak,
      sk,
      stop,
      srv,
    }
  }

  async fn get(&self, path: &str) -> HttpResp {
    self.call("GET", path, &[], b"").await
  }

  async fn get_hdr(&self, path: &str, k: &str, v: &str) -> HttpResp {
    self.call("GET", path, &[(k, v)], b"").await
  }

  async fn put(&self, path: &str, body: &[u8]) -> HttpResp {
    self.call("PUT", path, &[], body).await
  }

  async fn call(&self, m: &str, path: &str, extra: &[(&str, &str)], body: &[u8]) -> HttpResp {
    send_signed(
      (self.addr, &self.host),
      m,
      path,
      (&self.ak, self.sk.as_slice()),
      extra,
      body,
    )
    .await
  }

  fn spawn_call(
    &self,
    m: &'static str,
    target: String,
    hdr: Option<(String, String)>,
    body: Vec<u8>,
  ) -> hio::JoinHandle<HttpResp> {
    let (addr, host, ak, sk) = (
      self.addr,
      self.host.clone(),
      self.ak.clone(),
      self.sk.clone(),
    );
    spawn_local(async move {
      let extra: Vec<(&str, &str)> = hdr
        .as_ref()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .into_iter()
        .collect();
      send_signed(
        (addr, &host),
        m,
        &target,
        (&ak, sk.as_slice()),
        &extra,
        &body,
      )
      .await
    })
  }

  async fn make_bucket(&self, bucket: &str) {
    let resp = self.call("PUT", &format!("/{bucket}"), &[], b"").await;
    assert_eq!(resp.status, 200, "create bucket: {}", resp.body_str());
  }

  async fn bucket_id(&self, bucket: &str) -> u64 {
    let lookup = TenantPlane::new(self.kv.inner.clone()).expect("lookup plane");
    lookup
      .resource_by_name(self.tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), bucket)
      .await
      .expect("lookup bucket")
      .expect("bucket exists")
      .resource_id
  }

  fn watch_key(&self, bucket_id: u64, key: &str) {
    *self.kv.watch.borrow_mut() = Some(WatchedKeys {
      cur_key: object_current_key(bucket_id, key),
    });
  }

  fn reset_counts(&self) {
    self.kv.cur_get_cnt.set(0);
  }

  fn assert_inline_single_get(&self, label: &str) {
    assert!(self.kv.cur_get_cnt.get() > 0, "{label}: no cur get()");
  }

  async fn check_round_set(
    &self,
    path: &str,
    r: usize,
    etags: (&str, &str),
    bodies: (&[u8], &[u8]),
  ) {
    let a = [VerSpec {
      etag: etags.0,
      body: bodies.0,
    }];
    let b = [VerSpec {
      etag: etags.1,
      body: bodies.1,
    }];
    let ab = [a[0], b[0]];
    check_round_reads(
      self,
      path,
      &format!("r{r} A"),
      etags,
      &a,
      (Some(&a), None, false),
    )
    .await;
    let writer = self.spawn_call("PUT", path.to_owned(), None, bodies.1.to_vec());
    check_round_reads(
      self,
      path,
      &format!("r{r} mid"),
      etags,
      &ab,
      (Some(&a), Some(&b), true),
    )
    .await;
    let put_b = writer.await.expect("join put B");
    assert_eq!(put_b.status, 200, "round {r}: put B");
    assert_eq!(resp_etag(&put_b), etags.1, "round {r}: B ETag mismatch");
    check_round_reads(
      self,
      path,
      &format!("r{r} B"),
      etags,
      &b,
      (None, Some(&b), false),
    )
    .await;
  }

  async fn stop(self) {
    self.stop.trigger();
    let _ = self.srv.await;
    sleep(Duration::from_millis(10)).await;
  }
}

fn payload_etag(body: &[u8]) -> String {
  format_etag_bytes(&compute_etag_bytes(body), 0)
}

fn pattern_buf(len: usize, mul: usize, add: usize) -> Vec<u8> {
  (0..len).map(|i| ((i * mul + add) & 0xFF) as u8).collect()
}

fn resp_etag(resp: &HttpResp) -> String {
  resp
    .header("etag")
    .expect("etag header")
    .trim_matches('"')
    .to_owned()
}

#[derive(Clone, Copy)]
struct VerSpec<'a> {
  etag: &'a str,
  body: &'a [u8],
}

fn check_body(
  resp: &HttpResp,
  label: &str,
  ver_li: &[VerSpec<'_>],
  allow_412: bool,
  range: Option<(usize, usize)>,
) {
  if resp.status == 412 {
    assert!(allow_412, "{label}: unexpected 412: {}", resp.body_str());
    return;
  }
  assert_eq!(
    resp.status,
    if range.is_some() { 206 } else { 200 },
    "{label}: {}",
    resp.body_str()
  );
  let got = resp_etag(resp);
  let spec = ver_li
    .iter()
    .find(|ver| ver.etag == got)
    .unwrap_or_else(|| panic!("{label}: unexpected ETag {got}"));
  let expected = match range {
    Some((start, end)) => &spec.body[start..=end],
    None => spec.body,
  };
  assert_eq!(
    resp.body.as_slice(),
    expected,
    "{label}: ETag {} body mismatch",
    spec.etag
  );
}

fn check_head(resp: &HttpResp, label: &str, ver_li: &[VerSpec<'_>]) {
  assert_eq!(resp.status, 200, "{label}: {}", resp.body_str());
  assert!(resp.body.is_empty(), "{label}: HEAD returned body");
  let got = resp_etag(resp);
  let spec = ver_li
    .iter()
    .find(|ver| ver.etag == got)
    .unwrap_or_else(|| panic!("{label}: unexpected ETag {got}"));
  assert_eq!(
    resp
      .header("content-length")
      .and_then(|v| v.parse::<usize>().ok()),
    Some(spec.body.len()),
    "{label}: HEAD content-length mismatch"
  );
}

async fn check_round_reads(
  h: &Harness,
  path: &str,
  label: &str,
  etags: (&str, &str),
  uncond: &[VerSpec<'_>],
  cond: (Option<&[VerSpec<'_>]>, Option<&[VerSpec<'_>]>, bool),
) {
  let (if_a_ver, if_b_ver, allow_412) = cond;
  let (get, range, head) = (
    h.get(path).await,
    h.get_hdr(path, "Range", "bytes=3-10").await,
    h.call("HEAD", path, &[], b"").await,
  );
  check_body(&get, &format!("{label} GET"), uncond, false, None);
  check_body(
    &range,
    &format!("{label} Range"),
    uncond,
    false,
    Some((3, 10)),
  );
  check_head(&head, &format!("{label} HEAD"), uncond);
  let if_a = h
    .get_hdr(path, "If-Match", &format!("\"{}\"", etags.0))
    .await;
  let if_b = h
    .get_hdr(path, "If-Match", &format!("\"{}\"", etags.1))
    .await;
  if let Some(v) = if_a_ver {
    check_body(&if_a, &format!("{label} If-Match A"), v, allow_412, None);
  } else {
    assert_eq!(if_a.status, 412, "{label}: If-Match A must 412");
  }
  if let Some(v) = if_b_ver {
    check_body(&if_b, &format!("{label} If-Match B"), v, allow_412, None);
  } else {
    assert_eq!(if_b.status, 412, "{label}: If-Match B must 412");
  }
}

#[hio::test]
async fn st1_23_snapshot_read_never_tears_current_and_extra() {
  let h = Harness::start("st123snap", b"st123-snapshot-secret").await;
  let bucket = "st123-snap-bkt";
  h.make_bucket(bucket).await;
  let bid = h.bucket_id(bucket).await;
  let size_li = [
    (64 * 1024, 64 * 1024),
    (32 * 1024, 8 * 1024),
    (8 * 1024, 32 * 1024),
  ];

  for (round, (a_len, b_len)) in size_li.into_iter().enumerate() {
    let key = format!("obj-r{round}.bin");
    let path = format!("/{bucket}/{key}");
    let body_a = pattern_buf(a_len, 3, round + 1);
    let body_b = pattern_buf(b_len, 5, round + 17);
    let etag_a = payload_etag(&body_a);
    let etag_b = payload_etag(&body_b);
    assert_ne!(etag_a, etag_b, "round {round}: payloads must differ");
    h.watch_key(bid, &key);
    h.reset_counts();

    let put_a = h.call("PUT", &path, &[], &body_a).await;
    assert_eq!(put_a.status, 200, "round {round}: put A");
    assert_eq!(resp_etag(&put_a), etag_a, "round {round}: A ETag mismatch");
    h.check_round_set(&path, round, (&etag_a, &etag_b), (&body_a, &body_b))
      .await;
    h.assert_inline_single_get(&format!("round {round}"));
  }
  h.stop().await;
}

#[hio::test]
async fn st1_23_torn_current_extra_fails_closed() {
  let h = Harness::start("st123torn", b"st123-torn-secret").await;
  let bucket = "st123-torn-bkt";
  let key = "torn.bin";
  let path = format!("/{bucket}/{key}");
  h.make_bucket(bucket).await;
  let bid = h.bucket_id(bucket).await;
  h.watch_key(bid, key);
  let cur_key = object_current_key(bid, key);

  let body_b = vec![0xBBu8; 32 * 1024];
  let etag_b = payload_etag(&body_b);
  assert_eq!(h.call("PUT", &path, &[], &body_b).await.status, 200);
  let valid_raw = h
    .kv
    .inner
    .get(&cur_key, None, None)
    .await
    .expect("get cur")
    .expect("cur");
  let mut bad_cur: ObjectCurrentRecord = icode::decode(&valid_raw).expect("decode cur");
  bad_cur.flags &= !ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA;
  bad_cur.http_meta_raw.clear();
  let mut f_vec = Vec::new();
  push_unique_fence(&h.kv.inner, &mut f_vec, &cur_key).expect("f cur");
  let mut bad_txn = h.kv.inner.begin(None).await.expect("begin bad");
  bad_txn
    .put(cur_key.clone(), icode::encode(&bad_cur))
    .expect("put bad");
  bad_txn.commit(&f_vec, None).await.expect("commit bad");

  assert!(h.get(&path).await.status >= 500, "stripped GET");
  assert!(
    h.get_hdr(&path, "Range", "bytes=3-10").await.status >= 500,
    "stripped Range"
  );
  assert!(
    h.call("HEAD", &path, &[], b"").await.status >= 500,
    "stripped HEAD"
  );

  let mut rest_txn = h.kv.inner.begin(None).await.expect("begin rest");
  rest_txn.put(cur_key, valid_raw).expect("put rest");
  rest_txn.commit(&f_vec, None).await.expect("commit rest");
  let ok = h.get(&path).await;
  assert_eq!((ok.status, resp_etag(&ok).as_str()), (200, etag_b.as_str()));
  assert_eq!(ok.body, body_b);
  h.stop().await;
}

#[hio::test]
async fn st1_23_tag_only_update_keeps_object_reads_intact() {
  let h = Harness::start("st123tag", b"st123-tag-secret").await;
  let (bucket, key) = ("st123-tag-bkt", "tagged.bin");
  let path = format!("/{bucket}/{key}");
  h.make_bucket(bucket).await;
  let bid = h.bucket_id(bucket).await;
  h.watch_key(bid, key);

  let body = pattern_buf(64 * 1024, 7, 3);
  let etag = payload_etag(&body);
  let put = h.put(&path, &body).await;
  assert_eq!((put.status, resp_etag(&put).as_str()), (200, etag.as_str()));

  let tagging = "<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>";
  let tagged = h.put(&format!("{path}?tagging"), tagging.as_bytes()).await;
  assert_eq!(tagged.status, 200, "tagging update: {}", tagged.body_str());
  let read_tagging = h.get(&format!("{path}?tagging")).await;
  assert_eq!(read_tagging.status, 200);
  assert!(read_tagging.body_str().contains("<Value>prod</Value>"));

  h.reset_counts();
  let ver = [VerSpec {
    etag: &etag,
    body: &body,
  }];
  check_body(&h.get(&path).await, "tag-only GET", &ver, false, None);
  let range = h.get_hdr(&path, "Range", "bytes=3-10").await;
  check_body(&range, "tag-only Range", &ver, false, Some((3, 10)));
  let cond = h.get_hdr(&path, "If-Match", &format!("\"{etag}\"")).await;
  check_body(&cond, "tag-only If-Match", &ver, false, None);
  h.assert_inline_single_get("tag-only");
  h.stop().await;
}

#[hio::test]
async fn st1_23_cross_shard_low_ts_late_arrival_comparison() {
  let h = Harness::start("st123cross", b"st123-cross-secret").await;
  let bucket = "st123-cross-bkt";
  h.make_bucket(bucket).await;
  let ver_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  let ver_resp = h.put(&format!("/{bucket}?versioning"), ver_xml).await;
  assert_eq!(
    ver_resp.status,
    200,
    "enable versioning: {}",
    ver_resp.body_str()
  );
  let bid = h.bucket_id(bucket).await;

  let body_a = pattern_buf(64 * 1024, 7, 1);
  let body_b = pattern_buf(64 * 1024, 13, 9);
  let (etag_a, etag_b) = (payload_etag(&body_a), payload_etag(&body_b));
  assert_ne!(etag_a, etag_b);
  let a_ver = [VerSpec {
    etag: &etag_a,
    body: &body_a,
  }];
  let b_ver = [VerSpec {
    etag: &etag_b,
    body: &body_b,
  }];
  let if_a_val = format!("\"{etag_a}\"");
  let cases = [
    ("get", None, None),
    ("range", Some(("Range", "bytes=3-10")), Some((3, 10))),
    ("ifm", Some(("If-Match", if_a_val.as_str())), None),
  ];

  for (idx, (tag, hdr, range)) in cases.into_iter().enumerate() {
    let extra = hdr.map(|(k, v)| (k.to_owned(), v.to_owned()));
    for (mtag, mode) in [
      ("pin", LateShardMode::PinnedTs),
      ("unpin", LateShardMode::UnpinnedNone),
    ] {
      let key = format!("cross-{tag}-{mtag}-{idx}.bin");
      let path = format!("/{bucket}/{key}");
      h.watch_key(bid, &key);
      h.reset_counts();

      assert_eq!(h.put(&path, &body_a).await.status, 200);
      *h.kv.barrier.borrow_mut() = Some(CrossShardBarrier {
        mode,
        cur_entered: false,
        writer_done: false,
      });
      let reader = h.spawn_call("GET", path.clone(), extra.clone(), Vec::new());
      for _ in 0..2_500 {
        if h.kv.cur_entered() || reader.is_finished() {
          break;
        }
        sleep(Duration::from_millis(4)).await;
      }
      if !h.kv.cur_entered() {
        if reader.is_finished() {
          panic!(
            "{tag}/{mtag}: reader exited before barrier: {:?}",
            reader.await.map(|r| r.status)
          );
        }
        panic!("{tag}/{mtag}: reader timed out before entering barrier");
      }
      let put_b = h.put(&path, &body_b).await;
      assert_eq!(
        (put_b.status, resp_etag(&put_b).as_str()),
        (200, etag_b.as_str())
      );
      if let Some(b) = h.kv.barrier.borrow_mut().as_mut() {
        b.writer_done = true;
      }
      let resp = reader.await.expect("join delayed reader");
      *h.kv.barrier.borrow_mut() = None;

      if mode == LateShardMode::PinnedTs {
        check_body(&resp, &format!("{tag} pinned"), &a_ver, false, range);
        assert_eq!(
          h.get_hdr(&path, "If-Match", &if_a_val).await.status,
          412,
          "{tag}: post-B If-Match A"
        );
      } else if tag == "ifm" {
        assert_eq!(resp.status, 412, "{tag} unpinned status={}", resp.status);
      } else {
        check_body(&resp, &format!("{tag} unpinned"), &b_ver, false, range);
      }
      check_body(
        &h.get(&path).await,
        &format!("{tag}/{mtag} latest"),
        &b_ver,
        false,
        None,
      );
      h.assert_inline_single_get(&format!("{tag}/{mtag}"));
    }
  }
  h.stop().await;
}
