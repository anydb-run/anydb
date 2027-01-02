//! Regression tests for FD1_01 (prefix/cursor bound intersection across lists) and
//! FD1_02 (direct version seek by full ordering coordinates with linear paging scans).

use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{
  S3GatewayCfg, bind_s3_gateway, meta::parse_version_id, provision_s3_credential, uri_encode,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use hio::{spawn_local, time::set_wall_clock_us};

use super::{
  count_kv::CountKv,
  fd1_support::{
    ListToken, PagedVersionList, VersionRow, parse_common_prefix, parse_content_key,
    parse_version_list,
  },
};
use crate::common::{HttpResp, send_signed, xml_tag};

const MS_HOT: u64 = 1_700_000_000_000;
const MS_MUT: u64 = 1_700_000_100_000;
const MS_NULL: u64 = 1_700_000_200_000;
const MAX_PAIR_PER_PAGE: u64 = 32;
const MAX_CALL_PER_PAGE: u64 = 8;
const MAX_PAIR_PER_ENTRY: u64 = 24;
const MAX_CALL_PER_ENTRY: u64 = 6;

fn pin_ms(ms: u64) {
  set_wall_clock_us(ms.saturating_mul(1_000));
}

async fn bucket_put(addr: SocketAddr, host: &str, bucket: &str, creds: (&str, &[u8])) {
  let resp = send_signed((addr, host), "PUT", &format!("/{bucket}"), creds, &[], b"").await;
  assert_eq!(resp.status, 200, "create bucket {bucket}");
}

async fn versioning_put(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  creds: (&str, &[u8]),
  status: &str,
) {
  let body =
    format!("<VersioningConfiguration><Status>{status}</Status></VersioningConfiguration>");
  let resp = send_signed(
    (addr, host),
    "PUT",
    &format!("/{bucket}?versioning"),
    creds,
    &[],
    body.as_bytes(),
  )
  .await;
  assert_eq!(resp.status, 200, "versioning {status} on {bucket}");
}

async fn get_ok(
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

async fn put_object_ok(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  key: &str,
  creds: (&str, &[u8]),
  body: &[u8],
) -> HttpResp {
  let target = format!("/{bucket}/{}", uri_encode(key, false));
  let resp = send_signed((addr, host), "PUT", &target, creds, &[], body).await;
  assert_eq!(resp.status, 200, "PUT {target}");
  resp
}

fn assert_invalid_argument(resp: &HttpResp, label: &str) {
  assert_eq!(resp.status, 400, "{label}: {}", resp.body_str());
  assert_eq!(
    xml_tag(resp.body_str(), "Code").as_deref(),
    Some("InvalidArgument"),
    "{label}: {}",
    resp.body_str()
  );
}

async fn version_page_row(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  query: &str,
  creds: (&str, &[u8]),
) -> VersionRow {
  let resp = get_ok(addr, host, bucket, query, creds).await;
  let mut row_li = parse_version_list(resp.body_str());
  assert_eq!(
    row_li.len(),
    1,
    "expected one version row: {}",
    resp.body_str()
  );
  row_li.remove(0)
}

async fn setup_owner<S: KvStore + Clone + 'static>(
  plane: &TenantPlane<S>,
  name: &str,
  slug: &str,
  secret: &[u8],
) -> (TenantId, String, Vec<u8>) {
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(slug))
    .await
    .expect("create tenant");
  let tid = TenantId::new(meta.tenant_id).expect("tid");
  let admin = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p1"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let principal = plane
    .create_principal(&admin, &format!("{name}-owner"), CapMask::ALL)
    .await
    .expect("create principal");
  let (ak, _) = provision_s3_credential(plane, &admin, principal.principal_id, secret)
    .await
    .expect("provision s3 cred");
  (tid, ak, secret.to_vec())
}

async fn page_version_list(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  creds: (&str, &[u8]),
  max_keys: usize,
  kv: &CountKv,
) -> PagedVersionList {
  let total_pair_before = kv.scan_pair_cnt();
  let total_call_before = kv.scan_call_cnt();
  let mut row_li = Vec::new();
  let mut key_marker = String::new();
  let mut vid_marker = String::new();
  let mut max_page_pairs = 0u64;
  let mut max_page_calls = 0u64;
  for page_idx in 0..2_000usize {
    let pair_before = kv.scan_pair_cnt();
    let call_before = kv.scan_call_cnt();
    let query = if key_marker.is_empty() {
      format!("versions&max-keys={max_keys}")
    } else {
      format!(
        "versions&max-keys={max_keys}&key-marker={}&version-id-marker={}",
        uri_encode(&key_marker, true),
        uri_encode(&vid_marker, true)
      )
    };
    let resp = get_ok(addr, host, bucket, &query, creds).await;
    let body = resp.body_str();
    let page_row_li = parse_version_list(body);
    assert!(
      page_row_li.len() <= max_keys,
      "page {page_idx} exceeded max-keys"
    );
    row_li.extend(page_row_li);
    max_page_pairs = max_page_pairs.max(kv.scan_pair_cnt() - pair_before);
    max_page_calls = max_page_calls.max(kv.scan_call_cnt() - call_before);
    if xml_tag(body, "IsTruncated").as_deref() != Some("true") {
      return PagedVersionList {
        row_li,
        max_page_pairs,
        max_page_calls,
        total_pairs: kv.scan_pair_cnt() - total_pair_before,
        total_calls: kv.scan_call_cnt() - total_call_before,
      };
    }
    key_marker = xml_tag(body, "NextKeyMarker").expect("next key marker");
    vid_marker = xml_tag(body, "NextVersionIdMarker").expect("next version id marker");
  }
  panic!("version paging did not terminate");
}

#[hio::test]
async fn fd1_01_list_v2_v1_versions_prefix_cursor_intersection() {
  let kv = CountKv::new(MemKvStore::new());
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, ak, sk) = setup_owner(&plane, "fd1-01", "fd101", b"secret-fd1-01").await;

  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    cleanup_sweep_interval: None,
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

  let bucket = "fd1-list";
  bucket_put(addr, &host, bucket, creds).await;
  for key in ["a", "b", "z", "z1", "zz", "z/sub/c", "z/sub/d", "{after"] {
    put_object_ok(addr, &host, bucket, key, creds, b"x").await;
  }

  // Raw UTF-8 byte order places "z/sub/*" before "z1" and "zz".
  let full_z: Vec<String> = ["z", "z/sub/c", "z/sub/d", "z1", "zz"]
    .into_iter()
    .map(String::from)
    .collect();
  let v2_all = get_ok(
    addr,
    &host,
    bucket,
    "list-type=2&prefix=z&start-after=a",
    creds,
  )
  .await;
  assert_eq!(parse_content_key(v2_all.body_str()), full_z);
  let v2_skip_z = get_ok(
    addr,
    &host,
    bucket,
    "list-type=2&prefix=z&start-after=z",
    creds,
  )
  .await;
  assert_eq!(
    parse_content_key(v2_skip_z.body_str()),
    full_z[1..].to_vec()
  );
  let v1_all = get_ok(addr, &host, bucket, "prefix=z&marker=a", creds).await;
  assert_eq!(parse_content_key(v1_all.body_str()), full_z);

  let delim = get_ok(
    addr,
    &host,
    bucket,
    "list-type=2&prefix=z&delimiter=%2F&start-after=a",
    creds,
  )
  .await;
  assert_eq!(
    parse_content_key(delim.body_str()),
    vec![String::from("z"), String::from("z1"), String::from("zz")]
  );
  assert_eq!(
    parse_common_prefix(delim.body_str()),
    vec![String::from("z/")]
  );

  let mut token: Option<String> = None;
  let mut token_li = Vec::new();
  for _ in 0..8usize {
    let target = match &token {
      None => format!("/{bucket}?list-type=2&prefix=z&delimiter=%2F&start-after=a&max-keys=1"),
      Some(tok) => format!(
        "/{bucket}?list-type=2&prefix=z&delimiter=%2F&max-keys=1&continuation-token={}",
        uri_encode(tok, true)
      ),
    };
    let page = send_signed((addr, &host), "GET", &target, creds, &[], b"").await;
    assert_eq!(page.status, 200, "page {target}: {}", page.body_str());
    token_li.extend(
      parse_content_key(page.body_str())
        .into_iter()
        .map(ListToken::Key),
    );
    token_li.extend(
      parse_common_prefix(page.body_str())
        .into_iter()
        .map(ListToken::Common),
    );
    if xml_tag(page.body_str(), "IsTruncated").as_deref() != Some("true") {
      break;
    }
    token = xml_tag(page.body_str(), "NextContinuationToken");
    assert!(token.is_some(), "truncated page requires a next token");
  }
  assert_eq!(
    token_li,
    vec![
      ListToken::Key("z".into()),
      ListToken::Common("z/".into()),
      ListToken::Key("z1".into()),
      ListToken::Key("zz".into()),
    ]
  );

  let calls_before = kv.scan_call_cnt();
  let empty_open = get_ok(
    addr,
    &host,
    bucket,
    "list-type=2&prefix=z&start-after=%7B",
    creds,
  )
  .await;
  assert!(parse_content_key(empty_open.body_str()).is_empty());
  assert_eq!(
    kv.scan_call_cnt() - calls_before,
    0,
    "start-after={{ lies beyond prefix z upper bound and must not scan"
  );
  let calls_before = kv.scan_call_cnt();
  let empty_zz = get_ok(
    addr,
    &host,
    bucket,
    "list-type=2&prefix=z&start-after=zz",
    creds,
  )
  .await;
  assert!(parse_content_key(empty_zz.body_str()).is_empty());
  // "zz" still lies below the "z" prefix upper bound "{", so the intersection is
  // non-empty and only one bounded scan returning zero rows is expected.
  assert!(
    kv.scan_call_cnt() - calls_before <= 1,
    "start-after=zz stays below the prefix z upper bound and allows one bounded scan"
  );

  let vbucket = "fd1-ver";
  bucket_put(addr, &host, vbucket, creds).await;
  versioning_put(addr, &host, vbucket, creds, "Enabled").await;
  for key in ["a", "b", "z", "z1", "z/sub/c"] {
    put_object_ok(addr, &host, vbucket, key, creds, b"v").await;
  }

  let vers_a = get_ok(
    addr,
    &host,
    vbucket,
    "versions&prefix=z&key-marker=a",
    creds,
  )
  .await;
  assert_eq!(
    parse_version_list(vers_a.body_str())
      .into_iter()
      .map(|row| row.key)
      .collect::<Vec<_>>(),
    vec![
      String::from("z"),
      String::from("z/sub/c"),
      String::from("z1")
    ]
  );
  let vers_z = get_ok(
    addr,
    &host,
    vbucket,
    "versions&prefix=z&key-marker=z",
    creds,
  )
  .await;
  assert_eq!(
    parse_version_list(vers_z.body_str())
      .into_iter()
      .map(|row| row.key)
      .collect::<Vec<_>>(),
    vec![String::from("z/sub/c"), String::from("z1")]
  );
  let calls_before = kv.scan_call_cnt();
  let vers_empty = get_ok(
    addr,
    &host,
    vbucket,
    "versions&prefix=z&key-marker=%7B",
    creds,
  )
  .await;
  assert!(parse_version_list(vers_empty.body_str()).is_empty());
  assert_eq!(
    kv.scan_call_cnt() - calls_before,
    0,
    "versions key-marker={{ lies beyond prefix z upper bound and must not scan"
  );

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn fd1_02_direct_version_seek_linear_scan_and_interpage_delete() {
  let kv = CountKv::new(MemKvStore::new());
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, ak, sk) = setup_owner(&plane, "fd1-02", "fd102", b"secret-fd1-02").await;

  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    cleanup_sweep_interval: None,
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

  let bucket = "fd1-scan";
  bucket_put(addr, &host, bucket, creds).await;
  versioning_put(addr, &host, bucket, creds, "Enabled").await;

  // 150 same-ms versions exercise hlc_logical 0..149 on hot.txt. The first PUT pins
  // MS_HOT and captures the assigned hot_ms; later PUTs pin one second below hot_ms
  // so monotonic wall-clock drift during slow debug HTTP roundtrips never pushes
  // now_ms() past hot_ms and the HLC keeps hot_ms with increasing logicals.
  let mut hot_ms = MS_HOT;
  for idx in 0..150u32 {
    pin_ms(if idx == 0 {
      MS_HOT
    } else {
      hot_ms.saturating_sub(1_000)
    });
    let body = format!("same-ms-{idx}");
    let resp = put_object_ok(addr, &host, bucket, "hot.txt", creds, body.as_bytes()).await;
    if idx == 0 {
      let vid = resp.header("x-amz-version-id").expect("hot version id");
      hot_ms = u64::from_str_radix(&vid[1..17], 16).expect("hot ms");
    }
  }
  // 50 cross-ms versions including one delete marker.
  for step in 0..50u32 {
    pin_ms(hot_ms + 10 + u64::from(step) * 10);
    if step == 49 {
      let resp = send_signed(
        (addr, &host),
        "DELETE",
        &format!("/{bucket}/hot.txt"),
        creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(resp.status, 204, "delete marker");
    } else {
      let body = format!("cross-ms-{step}");
      put_object_ok(addr, &host, bucket, "hot.txt", creds, body.as_bytes()).await;
    }
  }
  pin_ms(hot_ms + 1_000);
  put_object_ok(addr, &host, bucket, "tail.txt", creds, b"tail").await;

  let full = get_ok(addr, &host, bucket, "versions&max-keys=1000", creds).await;
  assert_eq!(
    xml_tag(full.body_str(), "IsTruncated").as_deref(),
    Some("false")
  );
  let ref_row_li = parse_version_list(full.body_str());
  assert_eq!(ref_row_li.len(), 201);
  assert_eq!(
    ref_row_li.iter().filter(|row| row.key == "hot.txt").count(),
    200
  );
  assert_eq!(
    ref_row_li
      .iter()
      .filter(|row| row.key == "tail.txt")
      .count(),
    1
  );
  let mut latest_hot_cnt = 0usize;
  let mut latest_tail_cnt = 0usize;
  let mut delete_marker_cnt = 0usize;
  for row in &ref_row_li {
    let bytes = row.version_id.as_bytes();
    assert_eq!(bytes.len(), 29, "version id length: {}", row.version_id);
    assert_eq!(bytes[0], b'v', "version id prefix: {}", row.version_id);
    assert!(
      parse_version_id(&row.version_id).is_some(),
      "version id must decode as v2 base64url: {}",
      row.version_id
    );
    match row.key.as_str() {
      "hot.txt" => {
        latest_hot_cnt += usize::from(row.is_latest);
        delete_marker_cnt += usize::from(row.is_delete_marker);
      }
      "tail.txt" => {
        latest_tail_cnt += usize::from(row.is_latest);
      }
      _ => {}
    }
  }
  assert_eq!(latest_hot_cnt, 1);
  assert_eq!(latest_tail_cnt, 1);
  assert_eq!(delete_marker_cnt, 1);

  let mut logical_li: Vec<u32> = ref_row_li
    .iter()
    .filter(|row| row.key == "hot.txt")
    .filter_map(|row| {
      let ms = u64::from_str_radix(&row.version_id[1..17], 16).ok()?;
      let logical = u32::from_str_radix(&row.version_id[17..25], 16).ok()?;
      (ms == hot_ms).then_some(logical)
    })
    .collect();
  logical_li.sort_unstable();
  assert_eq!(logical_li, (0..150u32).collect::<Vec<_>>());

  let entry_cnt = ref_row_li.len() as u64;
  // A min batch of 16 rows plus the resume probe keeps every max-keys=1 page at
  // O(1) pairs while the whole pass stays linear, far below the V^2/4 quadratic floor.
  let paged_one = page_version_list(addr, &host, bucket, creds, 1, &kv).await;
  assert_eq!(paged_one.row_li, ref_row_li);
  assert!(
    paged_one.max_page_pairs <= MAX_PAIR_PER_PAGE,
    "max-keys=1 page scanned {} pairs",
    paged_one.max_page_pairs
  );
  assert!(
    paged_one.max_page_calls <= MAX_CALL_PER_PAGE,
    "max-keys=1 page issued {} scans",
    paged_one.max_page_calls
  );
  assert!(
    paged_one.total_pairs <= MAX_PAIR_PER_ENTRY * entry_cnt,
    "max-keys=1 total scanned pairs {} exceeds linear bound",
    paged_one.total_pairs
  );
  assert!(
    paged_one.total_calls <= MAX_CALL_PER_ENTRY * entry_cnt,
    "max-keys=1 total scans {} exceeds linear bound",
    paged_one.total_calls
  );
  assert!(
    paged_one.total_pairs < entry_cnt * entry_cnt / 4,
    "max-keys=1 paging rescanned quadratically"
  );
  assert!(
    paged_one.total_calls >= entry_cnt,
    "scan counter must observe the per-page seek scans"
  );
  assert!(
    paged_one.total_pairs >= entry_cnt,
    "pair counter must observe every returned version row"
  );
  let paged_sixteen = page_version_list(addr, &host, bucket, creds, 16, &kv).await;
  assert_eq!(paged_sixteen.row_li, ref_row_li);
  assert!(paged_sixteen.max_page_pairs <= MAX_PAIR_PER_PAGE);
  assert!(paged_sixteen.total_pairs <= MAX_PAIR_PER_ENTRY * entry_cnt);
  assert!(paged_sixteen.total_pairs >= entry_cnt);

  // Inter-page deletions keep direct full-coordinate resume stable.
  let mbucket = "fd1-mut";
  bucket_put(addr, &host, mbucket, creds).await;
  versioning_put(addr, &host, mbucket, creds, "Enabled").await;
  let mut mut_vid_li = Vec::new();
  for idx in 0..4u32 {
    pin_ms(MS_MUT);
    let body = format!("mut-{idx}");
    let resp = put_object_ok(addr, &host, mbucket, "mut.txt", creds, body.as_bytes()).await;
    mut_vid_li.push(
      resp
        .header("x-amz-version-id")
        .expect("mut version id")
        .to_owned(),
    );
  }
  let v1 = mut_vid_li[0].clone();
  let v2 = mut_vid_li[1].clone();
  let v3 = mut_vid_li[2].clone();
  let v4 = mut_vid_li[3].clone();
  let page1 = version_page_row(
    addr,
    &host,
    mbucket,
    "versions&prefix=mut.txt&max-keys=1",
    creds,
  )
  .await;
  assert_eq!(page1.version_id, v4);
  assert!(page1.is_latest);
  let del4 = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/{mbucket}/mut.txt?versionId={v4}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del4.status, 204);
  let page2 = version_page_row(
    addr,
    &host,
    mbucket,
    &format!("versions&prefix=mut.txt&max-keys=1&key-marker=mut.txt&version-id-marker={v4}"),
    creds,
  )
  .await;
  assert_eq!(page2.version_id, v3);
  assert!(page2.is_latest);
  let page3 = version_page_row(
    addr,
    &host,
    mbucket,
    &format!("versions&prefix=mut.txt&max-keys=1&key-marker=mut.txt&version-id-marker={v3}"),
    creds,
  )
  .await;
  assert_eq!(page3.version_id, v2);
  assert!(!page3.is_latest);
  let del2 = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/{mbucket}/mut.txt?versionId={v2}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del2.status, 204);
  let page4 = version_page_row(
    addr,
    &host,
    mbucket,
    &format!("versions&prefix=mut.txt&max-keys=1&key-marker=mut.txt&version-id-marker={v2}"),
    creds,
  )
  .await;
  assert_eq!(page4.version_id, v1);
  assert!(!page4.is_latest);

  // Suspended "null" version after an enabled version.
  let nbucket = "fd1-null";
  bucket_put(addr, &host, nbucket, creds).await;
  versioning_put(addr, &host, nbucket, creds, "Suspended").await;
  pin_ms(MS_NULL);
  let null_put = put_object_ok(addr, &host, nbucket, "nulltest.txt", creds, b"null").await;
  assert_eq!(null_put.header("x-amz-version-id"), None);
  let null_copy = send_signed(
    (addr, &host),
    "PUT",
    &format!("/{nbucket}/nullcopy.txt"),
    creds,
    &[("x-amz-copy-source", "/fd1-null/nulltest.txt")],
    b"",
  )
  .await;
  assert_eq!(null_copy.status, 200);
  assert_eq!(null_copy.header("x-amz-version-id"), None);
  assert_eq!(
    null_copy.header("x-amz-copy-source-version-id"),
    Some("null")
  );
  versioning_put(addr, &host, nbucket, creds, "Enabled").await;
  pin_ms(MS_NULL + 1);
  let en_put = put_object_ok(addr, &host, nbucket, "nulltest.txt", creds, b"enabled").await;
  let v_en = en_put
    .header("x-amz-version-id")
    .expect("enabled version id")
    .to_owned();
  assert_eq!(v_en.len(), 29);
  assert!(parse_version_id(&v_en).is_some());
  let page_en = version_page_row(
    addr,
    &host,
    nbucket,
    "versions&prefix=nulltest.txt&max-keys=1",
    creds,
  )
  .await;
  assert_eq!(page_en.version_id, v_en);
  assert!(page_en.is_latest);
  let page_null = version_page_row(
    addr,
    &host,
    nbucket,
    &format!("versions&prefix=nulltest.txt&key-marker=nulltest.txt&version-id-marker={v_en}"),
    creds,
  )
  .await;
  assert_eq!(page_null.version_id, "null");
  assert!(!page_null.is_latest);
  let del_null = send_signed(
    (addr, &host),
    "DELETE",
    &format!("/{nbucket}/nulltest.txt?versionId=null"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(del_null.status, 204);
  let missing_null = send_signed(
    (addr, &host),
    "GET",
    &format!(
      "/{nbucket}?versions&prefix=nulltest.txt&key-marker=nulltest.txt&version-id-marker=null"
    ),
    creds,
    &[],
    b"",
  )
  .await;
  assert_invalid_argument(&missing_null, "deleted null marker");
  let malformed = send_signed(
    (addr, &host),
    "GET",
    &format!(
      "/{nbucket}?versions&prefix=nulltest.txt&key-marker=nulltest.txt&version-id-marker=bad"
    ),
    creds,
    &[],
    b"",
  )
  .await;
  assert_invalid_argument(&malformed, "malformed version-id-marker");
  let no_key_marker = send_signed(
    (addr, &host),
    "GET",
    &format!("/{nbucket}?versions&prefix=nulltest.txt&version-id-marker={v_en}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_invalid_argument(&no_key_marker, "version-id-marker without key-marker");

  stop.trigger();
  let _ = srv.await;
}
