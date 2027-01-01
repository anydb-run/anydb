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
  meta::{
    DEFAULT_BUCKET_NS, compute_etag_bytes, extra_meta_key, format_etag_bytes, push_unique_fence,
  },
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, ScanStatus,
  ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineId, EngineMask, Epoch, HlcTs, TenantId};
use anydb_tenant::TenantPlane;
use common::{HttpResp, send_signed, setup_tenant_owner};
use hio::{spawn_local, time::sleep};

#[derive(Clone)]
struct TornPair {
  cur_key: Vec<u8>,
  ex_key: Vec<u8>,
  val_li: Vec<Option<Vec<u8>>>,
}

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
  ex_key: Vec<u8>,
}

/// KV wrapper that counts split current/extra reads and injects torn or delayed responses.
#[derive(Clone)]
struct SnapshotProbeKv {
  inner: MemKvStore,
  watch: Rc<RefCell<Option<WatchedKeys>>>,
  cur_get_cnt: Rc<Cell<usize>>,
  ex_get_cnt: Rc<Cell<usize>>,
  pair_batch_cnt: Rc<Cell<usize>>,
  torn_hit_cnt: Rc<Cell<usize>>,
  torn: Rc<RefCell<Option<TornPair>>>,
  barrier: Rc<RefCell<Option<CrossShardBarrier>>>,
}

impl SnapshotProbeKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      watch: Rc::new(RefCell::new(None)),
      cur_get_cnt: Rc::new(Cell::new(0)),
      ex_get_cnt: Rc::new(Cell::new(0)),
      pair_batch_cnt: Rc::new(Cell::new(0)),
      torn_hit_cnt: Rc::new(Cell::new(0)),
      torn: Rc::new(RefCell::new(None)),
      barrier: Rc::new(RefCell::new(None)),
    }
  }

  fn is_watched_cur(&self, key: &[u8]) -> bool {
    self
      .watch
      .borrow()
      .as_ref()
      .is_some_and(|watched| key == watched.cur_key.as_slice())
  }

  fn is_watched_ex(&self, key: &[u8]) -> bool {
    self
      .watch
      .borrow()
      .as_ref()
      .is_some_and(|watched| key == watched.ex_key.as_slice())
  }

  fn is_watched_pair(&self, key_li: &[&[u8]]) -> bool {
    self.watch.borrow().as_ref().is_some_and(|watched| {
      key_li.len() == 2
        && key_li[0] == watched.cur_key.as_slice()
        && key_li[1] == watched.ex_key.as_slice()
    })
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
    if self.is_watched_cur(key) {
      self
        .cur_get_cnt
        .set(self.cur_get_cnt.get().saturating_add(1));
    } else if self.is_watched_ex(key) {
      self.ex_get_cnt.set(self.ex_get_cnt.get().saturating_add(1));
    }
    self.inner.get(key, read_ts, deadline).await
  }

  fwd_kv! {
    get_versioned(key: &[u8], read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    scan(range: &KeyRange, read_ts: Option<HlcTs>, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(range: &KeyRange, read_ts: Option<HlcTs>, out: &mut KvBatch, deadline: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    write_batch(fence_li: &[ShardFence], item_li: &[WriteItem], deadline: Option<DeadlineMs>) -> KvResult<HlcTs>;
    delete_range(fence_li: &[ShardFence], start: &[u8], end: &[u8], deadline: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let watched = self.is_watched_pair(key_li);
    if watched {
      self
        .pair_batch_cnt
        .set(self.pair_batch_cnt.get().saturating_add(1));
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
            let fence = self.inner.shard_fence(key_li[0])?;
            self.inner.write_batch(&[fence], &[], deadline).await?
          }
        };
        let cur = self.inner.get(key_li[0], Some(pin_ts), deadline).await?;
        if let Some(b) = self.barrier.borrow_mut().as_mut() {
          b.cur_entered = true;
        }
        for _ in 0..2_500 {
          if self.barrier.borrow().as_ref().is_none_or(|b| b.writer_done) {
            break;
          }
          sleep(Duration::from_millis(4)).await;
        }
        let ex_ts = match mode {
          LateShardMode::PinnedTs => Some(pin_ts),
          LateShardMode::UnpinnedNone => None,
        };
        let ex = self.inner.get(key_li[1], ex_ts, deadline).await?;
        return Ok(vec![cur, ex]);
      }
      let torn = self.torn.borrow().clone();
      if let Some(torn) = torn
        && key_li.len() == 2
        && key_li[0] == torn.cur_key.as_slice()
        && key_li[1] == torn.ex_key.as_slice()
      {
        self
          .torn_hit_cnt
          .set(self.torn_hit_cnt.get().saturating_add(1));
        return Ok(torn.val_li);
      }
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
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
    extra: Vec<(String, String)>,
    body: Vec<u8>,
  ) -> hio::JoinHandle<HttpResp> {
    let (addr, host, ak, sk) = (
      self.addr,
      self.host.clone(),
      self.ak.clone(),
      self.sk.clone(),
    );
    spawn_local(async move {
      let refs: Vec<(&str, &str)> = extra
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
      send_signed(
        (addr, &host),
        m,
        &target,
        (&ak, sk.as_slice()),
        &refs,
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
      ex_key: extra_meta_key(bucket_id, key),
    });
  }

  fn reset_counts(&self) {
    self.kv.cur_get_cnt.set(0);
    self.kv.ex_get_cnt.set(0);
    self.kv.pair_batch_cnt.set(0);
    self.kv.torn_hit_cnt.set(0);
  }

  fn assert_inline_single_get(&self, label: &str) {
    assert!(self.kv.cur_get_cnt.get() > 0, "{label}: no cur get()");
    assert_eq!(self.kv.ex_get_cnt.get(), 0, "{label}: unexpected ex get()");
    assert_eq!(
      self.kv.pair_batch_cnt.get(),
      0,
      "{label}: unexpected ex batch_get()"
    );
  }

  fn assert_batch_only(&self, label: &str) {
    assert_eq!(self.kv.ex_get_cnt.get(), 0, "{label}: split ex get()");
    assert!(self.kv.pair_batch_cnt.get() > 0, "{label}: no batch_get");
  }

  async fn demote_to_legacy_dual_key(&self, bid: u64, key: &str) -> (Vec<u8>, Vec<u8>) {
    let cur_key = object_current_key(bid, key);
    let ex_key = extra_meta_key(bid, key);
    let raw = self
      .kv
      .inner
      .get(&cur_key, None, None)
      .await
      .expect("get cur")
      .expect("cur");
    let mut cur: ObjectCurrentRecord = icode::decode(&raw).expect("decode cur");
    cur.flags &= !ObjectCurrentRecord::OBJECT_FLAG_INLINE_EXTRA;
    let ex_raw = core::mem::take(&mut cur.http_meta_raw);
    let cur_raw = icode::encode(&cur);
    let mut fences = Vec::new();
    push_unique_fence(&self.kv.inner, &mut fences, &cur_key).expect("f cur");
    push_unique_fence(&self.kv.inner, &mut fences, &ex_key).expect("f ex");
    let mut txn = self.kv.inner.begin(None).await.expect("txn");
    txn.put(cur_key, cur_raw.clone()).expect("put cur");
    txn.put(ex_key, ex_raw.clone()).expect("put ex");
    txn.commit(&fences, None).await.expect("commit legacy");
    (cur_raw, ex_raw)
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

struct ReadCase<'a> {
  label: &'a str,
  etags: (&'a str, &'a str),
  uncond: &'a [VerSpec<'a>],
  if_a_ver: Option<&'a [VerSpec<'a>]>,
  if_b_ver: Option<&'a [VerSpec<'a>]>,
  allow_412: bool,
}

async fn check_round_reads(h: &Harness, path: &str, case: ReadCase<'_>) {
  let ReadCase {
    label,
    etags,
    uncond,
    if_a_ver,
    if_b_ver,
    allow_412,
  } = case;
  let get = h.call("GET", path, &[], b"").await;
  let range = h.call("GET", path, &[("Range", "bytes=3-10")], b"").await;
  let head = h.call("HEAD", path, &[], b"").await;
  let (if_a_hdr, if_b_hdr) = (format!("\"{}\"", etags.0), format!("\"{}\"", etags.1));
  let if_a = h
    .call("GET", path, &[("If-Match", if_a_hdr.as_str())], b"")
    .await;
  let if_b = h
    .call("GET", path, &[("If-Match", if_b_hdr.as_str())], b"")
    .await;
  check_body(&get, &format!("{label} GET"), uncond, false, None);
  let r = Some((3, 10));
  check_body(&range, &format!("{label} Range"), uncond, false, r);
  check_head(&head, &format!("{label} HEAD"), uncond);
  match if_a_ver {
    Some(v) => check_body(&if_a, &format!("{label} If-Match A"), v, allow_412, None),
    None => assert_eq!(if_a.status, 412, "{label}: If-Match A must 412"),
  }
  match if_b_ver {
    Some(v) => check_body(&if_b, &format!("{label} If-Match B"), v, allow_412, None),
    None => assert_eq!(if_b.status, 412, "{label}: If-Match B must 412"),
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

    let a_ver = [VerSpec {
      etag: &etag_a,
      body: &body_a,
    }];
    let b_ver = [VerSpec {
      etag: &etag_b,
      body: &body_b,
    }];
    let ab_ver = [a_ver[0], b_ver[0]];
    let etags = (etag_a.as_str(), etag_b.as_str());

    let put_a = h.call("PUT", &path, &[], &body_a).await;
    assert_eq!(put_a.status, 200, "round {round}: put A");
    assert_eq!(resp_etag(&put_a), etag_a, "round {round}: A ETag mismatch");
    let (lbl_a, lbl_m, lbl_b) = (
      format!("r{round} A"),
      format!("r{round} mid"),
      format!("r{round} B"),
    );
    check_round_reads(
      &h,
      &path,
      ReadCase {
        label: &lbl_a,
        etags,
        uncond: &a_ver,
        if_a_ver: Some(&a_ver),
        if_b_ver: None,
        allow_412: false,
      },
    )
    .await;

    let writer = h.spawn_call("PUT", path.clone(), Vec::new(), body_b.clone());
    check_round_reads(
      &h,
      &path,
      ReadCase {
        label: &lbl_m,
        etags,
        uncond: &ab_ver,
        if_a_ver: Some(&a_ver),
        if_b_ver: Some(&b_ver),
        allow_412: true,
      },
    )
    .await;

    let put_b = writer.await.expect("join put B");
    assert_eq!(put_b.status, 200, "round {round}: put B");
    assert_eq!(resp_etag(&put_b), etag_b, "round {round}: B ETag mismatch");
    check_round_reads(
      &h,
      &path,
      ReadCase {
        label: &lbl_b,
        etags,
        uncond: &b_ver,
        if_a_ver: None,
        if_b_ver: Some(&b_ver),
        allow_412: false,
      },
    )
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
  let ex_key = extra_meta_key(bid, key);

  let body_a = vec![0xAAu8; 64 * 1024];
  let body_b = vec![0xBBu8; 32 * 1024];
  let etag_b = payload_etag(&body_b);
  assert_eq!(h.call("PUT", &path, &[], &body_a).await.status, 200);
  let (cur_a, _ex_a) = h.demote_to_legacy_dual_key(bid, key).await;

  assert_eq!(h.call("PUT", &path, &[], &body_b).await.status, 200);
  let (_cur_b, ex_b) = h.demote_to_legacy_dual_key(bid, key).await;

  *h.kv.torn.borrow_mut() = Some(TornPair {
    cur_key,
    ex_key,
    val_li: vec![Some(cur_a), Some(ex_b)],
  });
  let torn_get = h.call("GET", &path, &[], b"").await;
  assert!(torn_get.status >= 500, "torn GET: {}", torn_get.status);
  let torn_range = h.call("GET", &path, &[("Range", "bytes=3-10")], b"").await;
  assert!(
    torn_range.status >= 500,
    "torn Range: {}",
    torn_range.status
  );
  let torn_head = h.call("HEAD", &path, &[], b"").await;
  assert!(torn_head.status >= 500, "torn HEAD: {}", torn_head.status);
  assert!(h.kv.torn_hit_cnt.get() >= 3, "torn hits < 3");

  *h.kv.torn.borrow_mut() = None;
  let ok = h.call("GET", &path, &[], b"").await;
  assert_eq!(ok.status, 200);
  assert_eq!(resp_etag(&ok), etag_b);
  assert_eq!(ok.body, body_b);
  h.stop().await;
}

#[hio::test]
async fn st1_23_tag_only_update_keeps_object_reads_intact() {
  let h = Harness::start("st123tag", b"st123-tag-secret").await;
  let bucket = "st123-tag-bkt";
  let key = "tagged.bin";
  let path = format!("/{bucket}/{key}");
  h.make_bucket(bucket).await;
  let bid = h.bucket_id(bucket).await;
  h.watch_key(bid, key);

  let body: Vec<u8> = (0..64 * 1024).map(|i| ((i * 7 + 3) & 0xFF) as u8).collect();
  let etag = payload_etag(&body);
  let put = h.call("PUT", &path, &[], &body).await;
  assert_eq!(put.status, 200);
  assert_eq!(resp_etag(&put), etag);

  let tagging = "<Tagging><TagSet><Tag><Key>env</Key><Value>prod</Value></Tag></TagSet></Tagging>";
  let tagged = h
    .call("PUT", &format!("{path}?tagging"), &[], tagging.as_bytes())
    .await;
  assert_eq!(tagged.status, 200, "tagging update: {}", tagged.body_str());
  let read_tagging = h.call("GET", &format!("{path}?tagging"), &[], b"").await;
  assert_eq!(read_tagging.status, 200);
  assert!(read_tagging.body_str().contains("<Value>prod</Value>"));

  h.reset_counts();
  let ver = [VerSpec {
    etag: &etag,
    body: &body,
  }];
  let get = h.call("GET", &path, &[], b"").await;
  check_body(&get, "tag-only GET", &ver, false, None);
  let range = h.call("GET", &path, &[("Range", "bytes=3-10")], b"").await;
  check_body(&range, "tag-only Range", &ver, false, Some((3, 10)));
  let if_match = format!("\"{etag}\"");
  let cond = h
    .call("GET", &path, &[("If-Match", if_match.as_str())], b"")
    .await;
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
  let ver_resp = h
    .call("PUT", &format!("/{bucket}?versioning"), &[], ver_xml)
    .await;
  assert_eq!(
    ver_resp.status,
    200,
    "enable versioning: {}",
    ver_resp.body_str()
  );
  let bid = h.bucket_id(bucket).await;

  let body_a = pattern_buf(64 * 1024, 7, 1);
  let body_b = pattern_buf(64 * 1024, 13, 9);
  let etag_a = payload_etag(&body_a);
  let etag_b = payload_etag(&body_b);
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
    let extra: Vec<(String, String)> = hdr
      .map(|(k, v)| vec![(k.to_owned(), v.to_owned())])
      .unwrap_or_default();
    for (mtag, mode) in [
      ("pin", LateShardMode::PinnedTs),
      ("unpin", LateShardMode::UnpinnedNone),
    ] {
      let key = format!("cross-{tag}-{mtag}-{idx}.bin");
      let path = format!("/{bucket}/{key}");
      h.watch_key(bid, &key);
      h.reset_counts();

      assert_eq!(h.call("PUT", &path, &[], &body_a).await.status, 200);
      let _ = h.demote_to_legacy_dual_key(bid, &key).await;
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
          match reader.await {
            Ok(early) => panic!(
              "{tag}/{mtag}: reader exited before barrier: status={} body={}",
              early.status,
              early.body_str()
            ),
            Err(err) => panic!("{tag}/{mtag}: reader task failed before barrier: {err:?}"),
          }
        }
        panic!("{tag}/{mtag}: reader timed out before entering barrier");
      }

      let put_b = h.call("PUT", &path, &[], &body_b).await;
      assert_eq!(put_b.status, 200, "{tag}/{mtag}: put B");
      assert_eq!(resp_etag(&put_b), etag_b);
      if let Some(b) = h.kv.barrier.borrow_mut().as_mut() {
        b.writer_done = true;
      }
      let resp = reader.await.expect("join delayed reader");
      *h.kv.barrier.borrow_mut() = None;

      if mode == LateShardMode::PinnedTs {
        check_body(&resp, &format!("{tag} pinned"), &a_ver, false, range);
        let stale = h
          .call("GET", &path, &[("If-Match", if_a_val.as_str())], b"")
          .await;
        assert_eq!(stale.status, 412, "{tag}: post-B If-Match A must 412");
      } else {
        assert!(resp.status >= 500, "{tag} unpinned status={}", resp.status);
      }
      let latest = h.call("GET", &path, &[], b"").await;
      check_body(
        &latest,
        &format!("{tag}/{mtag} latest"),
        &b_ver,
        false,
        None,
      );
      let legacy_ex = h
        .kv
        .inner
        .get(&extra_meta_key(bid, &key), None, None)
        .await
        .expect("check ex");
      assert!(
        legacy_ex.is_none(),
        "{tag}/{mtag}: overwriting legacy object must delete extra_meta_key"
      );
      h.assert_batch_only(&format!("{tag}/{mtag}"));
    }
  }
  h.stop().await;
}
