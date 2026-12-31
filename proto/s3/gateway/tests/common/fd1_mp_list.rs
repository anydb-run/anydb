//! FD1_01 regression scenario for `ListMultipartUploads` prefix/cursor bound intersection.

use core::cell::Cell;
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::key::OBJ_PREFIX;
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway, meta::parse_upload_id, uri_encode};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus,
  ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, HlcTs};
use anydb_tenant::TenantPlane;
use hio::spawn_local;

use crate::common::{HttpResp, send_signed, setup_tenant_owner, xml_tag};

#[derive(Debug, Clone, PartialEq, Eq)]
struct UploadRow {
  key: String,
  upload_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MpToken {
  Upload(String, String),
  Common(String),
}

fn tag_block_slice<'a>(xml: &'a str, open: &str, close: &str) -> Vec<&'a str> {
  let mut block_li = Vec::new();
  let mut pos = 0usize;
  while let Some(rel) = xml[pos..].find(open) {
    let start = pos + rel + open.len();
    let Some(end_rel) = xml[start..].find(close) else {
      break;
    };
    block_li.push(&xml[start..start + end_rel]);
    pos = start + end_rel + close.len();
  }
  block_li
}

fn parse_upload_list(xml: &str) -> Vec<UploadRow> {
  tag_block_slice(xml, "<Upload>", "</Upload>")
    .into_iter()
    .map(|block| UploadRow {
      key: xml_tag(block, "Key").expect("Upload key"),
      upload_id: xml_tag(block, "UploadId").expect("Upload id"),
    })
    .collect()
}

fn parse_common_prefix(xml: &str) -> Vec<String> {
  tag_block_slice(xml, "<CommonPrefixes>", "</CommonPrefixes>")
    .into_iter()
    .filter_map(|block| xml_tag(block, "Prefix"))
    .collect()
}

async fn init_upload(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  key: &str,
  creds: (&str, &[u8]),
) -> String {
  let target = format!("/{bucket}/{}?uploads", uri_encode(key, false));
  let resp = send_signed((addr, host), "POST", &target, creds, &[], b"").await;
  assert_eq!(resp.status, 200, "init upload {key}: {}", resp.body_str());
  xml_tag(resp.body_str(), "UploadId").expect("UploadId")
}

async fn list_uploads_ok(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  query: &str,
  creds: (&str, &[u8]),
) -> HttpResp {
  let target = format!("/{bucket}?{query}");
  let resp = send_signed((addr, host), "GET", &target, creds, &[], b"").await;
  assert_eq!(resp.status, 200, "GET {target}: {}", resp.body_str());
  resp
}

/// KV wrapper counting `KvStore::scan` calls issued on the S3 object key space.
///
/// Auth and tenant control-plane lookups run inside `KvTxn::scan`, so the
/// transaction type is reused unchanged and never counted.
#[derive(Clone)]
struct ListScanKv {
  inner: MemKvStore,
  list_scan: Rc<Cell<usize>>,
}

impl ListScanKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      list_scan: Rc::new(Cell::new(0)),
    }
  }

  /// Observed `KvStore::scan` call count on S3 object key ranges.
  fn list_scan_cnt(&self) -> usize {
    self.list_scan.get()
  }
}

macro_rules! fwd_kv_store {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvStore for ListScanKv {
  type Txn = <MemKvStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if range.start.first() == Some(&OBJ_PREFIX) {
      self.list_scan.set(self.list_scan.get().saturating_add(1));
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  fwd_kv_store! {
    get(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    write_batch(f: &[ShardFence], i: &[WriteItem], dl: Option<DeadlineMs>) -> KvResult<HlcTs>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
    begin(dl: Option<DeadlineMs>) -> KvResult<Self::Txn>;
  }
}

impl CdcSource for ListScanKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

pub(crate) async fn run() {
  let raw_kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(raw_kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "fd1-mp", "fd1mp", b"secret-fd1-mp").await;
  let kv = ListScanKv::new(raw_kv);

  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    cleanup_sweep_interval: None,
    max_skew_secs: None,
    ..S3GatewayCfg::default()
  };
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj,
    cfg,
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local_addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());

  let bucket = "fd1-uploads";
  let create = send_signed((addr, &host), "PUT", &format!("/{bucket}"), creds, &[], b"").await;
  assert_eq!(create.status, 200, "create bucket");

  let _u_a = init_upload(addr, &host, bucket, "a", creds).await;
  let _u_b = init_upload(addr, &host, bucket, "b", creds).await;
  let u_z_1 = init_upload(addr, &host, bucket, "z", creds).await;
  let u_z_2 = init_upload(addr, &host, bucket, "z", creds).await;
  let u_z_sub = init_upload(addr, &host, bucket, "z/sub/c", creds).await;
  let u_z_one = init_upload(addr, &host, bucket, "z1", creds).await;
  let u_zz = init_upload(addr, &host, bucket, "zz", creds).await;
  let _u_after = init_upload(addr, &host, bucket, "{after", creds).await;
  let u_z_1_id = parse_upload_id(&u_z_1).expect("z upload 1 id");
  let u_z_2_id = parse_upload_id(&u_z_2).expect("z upload 2 id");
  assert!(
    u_z_1_id < u_z_2_id,
    "same-key uploads must order by ascending upload id"
  );

  let all = list_uploads_ok(addr, &host, bucket, "uploads&prefix=z&key-marker=a", creds).await;
  assert_eq!(
    parse_upload_list(all.body_str()),
    vec![
      UploadRow {
        key: "z".into(),
        upload_id: u_z_1.clone(),
      },
      UploadRow {
        key: "z".into(),
        upload_id: u_z_2.clone(),
      },
      UploadRow {
        key: "z/sub/c".into(),
        upload_id: u_z_sub.clone(),
      },
      UploadRow {
        key: "z1".into(),
        upload_id: u_z_one.clone(),
      },
      UploadRow {
        key: "zz".into(),
        upload_id: u_zz.clone(),
      },
    ]
  );
  assert!(parse_common_prefix(all.body_str()).is_empty());

  let after_first = list_uploads_ok(
    addr,
    &host,
    bucket,
    &format!("uploads&prefix=z&key-marker=z&upload-id-marker={u_z_1}"),
    creds,
  )
  .await;
  assert_eq!(
    parse_upload_list(after_first.body_str()),
    vec![
      UploadRow {
        key: "z".into(),
        upload_id: u_z_2.clone(),
      },
      UploadRow {
        key: "z/sub/c".into(),
        upload_id: u_z_sub.clone(),
      },
      UploadRow {
        key: "z1".into(),
        upload_id: u_z_one.clone(),
      },
      UploadRow {
        key: "zz".into(),
        upload_id: u_zz.clone(),
      },
    ]
  );

  let skip_z = list_uploads_ok(addr, &host, bucket, "uploads&prefix=z&key-marker=z", creds).await;
  assert_eq!(
    parse_upload_list(skip_z.body_str()),
    vec![
      UploadRow {
        key: "z/sub/c".into(),
        upload_id: u_z_sub.clone(),
      },
      UploadRow {
        key: "z1".into(),
        upload_id: u_z_one.clone(),
      },
      UploadRow {
        key: "zz".into(),
        upload_id: u_zz.clone(),
      },
    ]
  );

  let mut key_marker = Some(String::from("a"));
  let mut upload_marker: Option<String> = None;
  let mut token_li = Vec::new();
  let mut page_cnt = 0usize;
  for _ in 0..16usize {
    let mut query = String::from("uploads&prefix=z&delimiter=%2F&max-uploads=1");
    if let Some(km) = &key_marker {
      query.push_str("&key-marker=");
      query.push_str(&uri_encode(km, true));
    }
    if let Some(um) = &upload_marker {
      query.push_str("&upload-id-marker=");
      query.push_str(&uri_encode(um, true));
    }
    let page = list_uploads_ok(addr, &host, bucket, &query, creds).await;
    let body = page.body_str();
    let upload_li = parse_upload_list(body);
    let prefix_li = parse_common_prefix(body);
    assert_eq!(
      upload_li.len() + prefix_li.len(),
      1,
      "max-uploads=1 page must carry one item: {body}"
    );
    token_li.extend(
      upload_li
        .into_iter()
        .map(|row| MpToken::Upload(row.key, row.upload_id)),
    );
    token_li.extend(prefix_li.into_iter().map(MpToken::Common));
    page_cnt += 1;
    if xml_tag(body, "IsTruncated").as_deref() != Some("true") {
      break;
    }
    key_marker = xml_tag(body, "NextKeyMarker");
    upload_marker = xml_tag(body, "NextUploadIdMarker");
  }
  assert_eq!(page_cnt, 5);
  assert_eq!(
    token_li,
    vec![
      MpToken::Upload("z".into(), u_z_1.clone()),
      MpToken::Upload("z".into(), u_z_2.clone()),
      MpToken::Common("z/".into()),
      MpToken::Upload("z1".into(), u_z_one.clone()),
      MpToken::Upload("zz".into(), u_zz.clone()),
    ]
  );

  let calls_before = kv.list_scan_cnt();
  let empty = list_uploads_ok(
    addr,
    &host,
    bucket,
    "uploads&prefix=z&key-marker=%7B",
    creds,
  )
  .await;
  assert!(parse_upload_list(empty.body_str()).is_empty());
  assert_eq!(
    kv.list_scan_cnt() - calls_before,
    0,
    "key-marker={{ lies beyond prefix z upper bound and must not scan"
  );

  let missing_key = send_signed(
    (addr, &host),
    "GET",
    &format!("/{bucket}?uploads&prefix=z&upload-id-marker={u_z_1}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(missing_key.status, 400);
  assert_eq!(
    xml_tag(missing_key.body_str(), "Code").as_deref(),
    Some("InvalidArgument")
  );

  stop.trigger();
  let _ = srv.await;
}
