//! LA5_35 regressions for filtering common prefixes not greater than the listing cursor.

use anydb_spi_type::EngineId;
mod common;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{
  S3GatewayCfg, bind_s3_gateway,
  meta::{DEFAULT_BUCKET_NS, VersionListEntry, mp_upload_index_key, version_list_key},
  uri_encode,
};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::spawn_local;

fn tag_blocks<'a>(xml: &'a str, open: &str, close: &str) -> Vec<&'a str> {
  let mut out = Vec::new();
  let mut pos = 0usize;
  while let Some(rel) = xml[pos..].find(open) {
    let start = pos + rel + open.len();
    let Some(end_rel) = xml[start..].find(close) else {
      break;
    };
    out.push(&xml[start..start + end_rel]);
    pos = start + end_rel + close.len();
  }
  out
}

fn listed_keys(xml: &str, open: &str, close: &str) -> Vec<String> {
  tag_blocks(xml, open, close)
    .into_iter()
    .filter_map(|block| xml_tag(block, "Key"))
    .collect()
}

fn common_prefixes(xml: &str) -> Vec<String> {
  tag_blocks(xml, "<CommonPrefixes>", "</CommonPrefixes>")
    .into_iter()
    .filter_map(|block| xml_tag(block, "Prefix"))
    .collect()
}

async fn seed_version_list_rows(kv: &MemKvStore, bucket_id: u64, key_li: &[String]) {
  let entry = VersionListEntry {
    size_byte: 1,
    etag: [0u8; 16],
    multipart_parts: 0,
    flags: VersionListEntry::pack_flags(false, true),
  };
  let val = icode::encode(&entry);
  for chunk in key_li.chunks(256) {
    let mut fences = Vec::new();
    let mut items = Vec::with_capacity(chunk.len());
    for (idx, key) in chunk.iter().enumerate() {
      let vl_key = version_list_key(bucket_id, key, idx as u64, 0, 1);
      push_unique_fence(kv, &mut fences, &vl_key).expect("fence version");
      items.push(WriteItem {
        key: vl_key,
        op: WriteOp::Put(val.clone()),
        cond: WriteCond::None,
      });
    }
    kv.write_batch(&fences, &items, None)
      .await
      .expect("seed version list");
  }
}

async fn seed_upload_index_rows(kv: &MemKvStore, bucket_id: u64, key_li: &[String]) {
  for chunk in key_li.chunks(256) {
    let mut fences = Vec::new();
    let mut items = Vec::with_capacity(chunk.len());
    for (idx, key) in chunk.iter().enumerate() {
      let index_key = mp_upload_index_key(bucket_id, key, idx as u64 + 1);
      push_unique_fence(kv, &mut fences, &index_key).expect("fence upload index");
      items.push(WriteItem {
        key: index_key,
        op: WriteOp::Put(0u64.to_be_bytes().to_vec()),
        cond: WriteCond::None,
      });
    }
    kv.write_batch(&fences, &items, None)
      .await
      .expect("seed upload index");
  }
}

#[hio::test]
async fn la5_35_common_prefix_not_greater_than_cursor_is_filtered() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "la5-35", "la535", b"secret-la5-35").await;

  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj,
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local_addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let bucket = "la5-35-bkt";

  assert_eq!(
    send_signed(addr, &host, "PUT", &format!("/{bucket}"), creds, &[], b"")
      .await
      .status,
    200
  );
  assert_eq!(
    send_signed(
      addr,
      &host,
      "PUT",
      &format!("/{bucket}?versioning"),
      creds,
      &[],
      b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
    )
    .await
    .status,
    200
  );
  for key in ["a/1", "a/2", "b"] {
    let target = format!("/{bucket}/{}", uri_encode(key, true));
    let put = send_signed(addr, &host, "PUT", &target, creds, &[], b"payload").await;
    assert_eq!(put.status, 200, "put {key}: {}", put.body_str());
    let init = send_signed(
      addr,
      &host,
      "POST",
      &format!("{target}?uploads"),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(init.status, 200, "init {key}: {}", init.body_str());
  }

  for cursor in ["a/", "a/1", "a/1/x"] {
    let enc = uri_encode(cursor, true);
    let v1_target = format!("/{bucket}?delimiter=%2F&max-keys=1&marker={enc}");
    let v1 = send_signed(addr, &host, "GET", &v1_target, creds, &[], b"").await;
    assert_eq!(v1.status, 200, "v1 {cursor}: {}", v1.body_str());
    let v1_body = v1.body_str();
    assert_eq!(
      listed_keys(v1_body, "<Contents>", "</Contents>"),
      vec!["b"],
      "v1 key-list for cursor {cursor}: {v1_body}"
    );
    assert!(
      common_prefixes(v1_body).is_empty(),
      "v1 common prefixes for cursor {cursor}: {v1_body}"
    );
    assert_eq!(xml_tag(v1_body, "IsTruncated").as_deref(), Some("false"));
    assert!(xml_tag(v1_body, "NextMarker").is_none());

    let v2_target = format!("/{bucket}?list-type=2&delimiter=%2F&max-keys=1&start-after={enc}");
    let v2 = send_signed(addr, &host, "GET", &v2_target, creds, &[], b"").await;
    assert_eq!(v2.status, 200, "v2 {cursor}: {}", v2.body_str());
    let v2_body = v2.body_str();
    assert_eq!(
      listed_keys(v2_body, "<Contents>", "</Contents>"),
      vec!["b"],
      "v2 key-list for cursor {cursor}: {v2_body}"
    );
    assert!(
      common_prefixes(v2_body).is_empty(),
      "v2 common prefixes for cursor {cursor}: {v2_body}"
    );
    assert_eq!(xml_tag(v2_body, "IsTruncated").as_deref(), Some("false"));
    assert!(xml_tag(v2_body, "NextContinuationToken").is_none());

    let ver_target = format!("/{bucket}?versions&delimiter=%2F&max-keys=1&key-marker={enc}");
    let ver = send_signed(addr, &host, "GET", &ver_target, creds, &[], b"").await;
    assert_eq!(ver.status, 200, "versions {cursor}: {}", ver.body_str());
    let ver_body = ver.body_str();
    assert_eq!(
      listed_keys(ver_body, "<Version>", "</Version>"),
      vec!["b"],
      "version key-list for cursor {cursor}: {ver_body}"
    );
    assert!(
      common_prefixes(ver_body).is_empty(),
      "version common prefixes for cursor {cursor}: {ver_body}"
    );
    assert_eq!(xml_tag(ver_body, "IsTruncated").as_deref(), Some("false"));
    assert!(xml_tag(ver_body, "NextKeyMarker").is_none());

    let upload_target = format!("/{bucket}?uploads&delimiter=%2F&max-uploads=1&key-marker={enc}");
    let upload = send_signed(addr, &host, "GET", &upload_target, creds, &[], b"").await;
    assert_eq!(
      upload.status,
      200,
      "uploads {cursor}: {}",
      upload.body_str()
    );
    let upload_body = upload.body_str();
    assert_eq!(
      listed_keys(upload_body, "<Upload>", "</Upload>"),
      vec!["b"],
      "upload key-list for cursor {cursor}: {upload_body}"
    );
    assert!(
      common_prefixes(upload_body).is_empty(),
      "upload common prefixes for cursor {cursor}: {upload_body}"
    );
    assert_eq!(
      xml_tag(upload_body, "IsTruncated").as_deref(),
      Some("false")
    );
    assert!(xml_tag(upload_body, "NextKeyMarker").is_none());
  }

  // A cursor before the group still yields the common prefix exactly once.
  let enc = uri_encode("a", true);
  for target in [
    format!("/{bucket}?delimiter=%2F&max-keys=10&marker={enc}"),
    format!("/{bucket}?list-type=2&delimiter=%2F&max-keys=10&start-after={enc}"),
  ] {
    let resp = send_signed(addr, &host, "GET", &target, creds, &[], b"").await;
    assert_eq!(
      resp.status,
      200,
      "before-group {target}: {}",
      resp.body_str()
    );
    let body = resp.body_str();
    assert_eq!(listed_keys(body, "<Contents>", "</Contents>"), vec!["b"]);
    assert_eq!(common_prefixes(body), vec!["a/"]);
  }
  let ver = send_signed(
    addr,
    &host,
    "GET",
    &format!("/{bucket}?versions&delimiter=%2F&max-keys=10&key-marker={enc}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(ver.status, 200, "before-group versions: {}", ver.body_str());
  assert_eq!(
    listed_keys(ver.body_str(), "<Version>", "</Version>"),
    vec!["b"]
  );
  assert_eq!(common_prefixes(ver.body_str()), vec!["a/"]);
  let upload = send_signed(
    addr,
    &host,
    "GET",
    &format!("/{bucket}?uploads&delimiter=%2F&max-uploads=10&key-marker={enc}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(
    upload.status,
    200,
    "before-group uploads: {}",
    upload.body_str()
  );
  assert_eq!(
    listed_keys(upload.body_str(), "<Upload>", "</Upload>"),
    vec!["b"]
  );
  assert_eq!(common_prefixes(upload.body_str()), vec!["a/"]);

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn la5_35_large_group_scan_count_stays_bounded() {
  const GROUP_ROWS: usize = 100_000;

  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "la5-35s", "la535s", b"secret-la5-35s").await;

  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj,
    S3GatewayCfg {
      max_skew_secs: None,
      cleanup_sweep_interval: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local_addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());
  let bucket = "la5-35-scan";

  assert_eq!(
    send_signed(addr, &host, "PUT", &format!("/{bucket}"), creds, &[], b"")
      .await
      .status,
    200
  );
  let bucket_id = plane
    .resource_by_name(tid, DEFAULT_BUCKET_NS, EngineId::S3.get(), bucket)
    .await
    .expect("lookup bucket")
    .expect("bucket")
    .resource_id;

  let mut key_li = Vec::with_capacity(GROUP_ROWS + 1);
  for idx in 0..GROUP_ROWS {
    key_li.push(format!("a/{idx:06}"));
  }
  key_li.push(String::from("b"));
  seed_version_list_rows(&kv, bucket_id, &key_li).await;
  seed_upload_index_rows(&kv, bucket_id, &key_li).await;

  let check_scan = |scans: u64, kind: &str| {
    assert!(
      scans <= 16,
      "{kind} scan count must not scale with group rows, used {scans}"
    );
  };

  let before = kv.scan_call_cnt();
  let v2 = send_signed(
    addr,
    &host,
    "GET",
    &format!("/{bucket}?list-type=2&delimiter=%2F&max-keys=1&start-after=a%2F"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(v2.status, 200, "{}", v2.body_str());
  assert_eq!(
    listed_keys(v2.body_str(), "<Contents>", "</Contents>"),
    vec!["b"]
  );
  assert!(common_prefixes(v2.body_str()).is_empty());
  check_scan(kv.scan_call_cnt() - before, "ListObjectsV2");

  let before = kv.scan_call_cnt();
  let ver = send_signed(
    addr,
    &host,
    "GET",
    &format!("/{bucket}?versions&delimiter=%2F&max-keys=1&key-marker=a%2F"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(ver.status, 200, "{}", ver.body_str());
  assert_eq!(
    listed_keys(ver.body_str(), "<Version>", "</Version>"),
    vec!["b"]
  );
  assert!(common_prefixes(ver.body_str()).is_empty());
  check_scan(kv.scan_call_cnt() - before, "ListObjectVersions");

  let before = kv.scan_call_cnt();
  let upload = send_signed(
    addr,
    &host,
    "GET",
    &format!("/{bucket}?uploads&delimiter=%2F&max-uploads=1&key-marker=a%2F"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(upload.status, 200, "{}", upload.body_str());
  assert_eq!(
    listed_keys(upload.body_str(), "<Upload>", "</Upload>"),
    vec!["b"]
  );
  assert!(common_prefixes(upload.body_str()).is_empty());
  check_scan(kv.scan_call_cnt() - before, "ListMultipartUploads");

  stop.trigger();
  let _ = srv.await;
}
