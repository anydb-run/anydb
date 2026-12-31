//! LA5_34 regressions for object list continuation tokens surviving query decoding.

mod common;

use std::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway, uri_encode};
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::spawn_local;

/// Keys mixing literal percent signs, percent-escape lookalikes, plus signs, and CJK text.
const KEYS: &[&str] = &[
  "a%", "a%2F", "a%2f", "a+b", "a-", "a/", "b 中文", "中文/x", "中文-y",
];

/// Extracts listed `<Key>` and `<CommonPrefixes>` values separately in document order.
fn listed_entries(xml: &str) -> (Vec<String>, Vec<String>) {
  let mut keys = Vec::new();
  let mut rest = xml;
  while let Some(start) = rest.find("<Key>") {
    let val_start = start + "<Key>".len();
    let val_end = rest[val_start..].find("</Key>").expect("</Key>") + val_start;
    keys.push(rest[val_start..val_end].to_owned());
    rest = &rest[val_end..];
  }
  let mut prefixes = Vec::new();
  let mut rest = xml;
  let tag = "<CommonPrefixes><Prefix>";
  while let Some(start) = rest.find(tag) {
    let val_start = start + tag.len();
    let val_end = rest[val_start..].find("</Prefix>").expect("</Prefix>") + val_start;
    prefixes.push(rest[val_start..val_end].to_owned());
    rest = &rest[val_end..];
  }
  (keys, prefixes)
}

struct ListCase<'a> {
  prefix: Option<&'a str>,
  delimiter: Option<&'a str>,
  url_encode: bool,
}

impl ListCase<'_> {
  fn query(&self, max_keys: usize, token: Option<&str>) -> String {
    let mut query = format!("list-type=2&max-keys={max_keys}");
    if let Some(prefix) = self.prefix {
      query.push_str("&prefix=");
      query.push_str(&uri_encode(prefix, true));
    }
    if let Some(delimiter) = self.delimiter {
      query.push_str("&delimiter=");
      query.push_str(&uri_encode(delimiter, true));
    }
    if self.url_encode {
      query.push_str("&encoding-type=url");
    }
    if let Some(tok) = token {
      // A real client percent-encodes the opaque token exactly once for transport.
      query.push_str("&continuation-token=");
      query.push_str(&uri_encode(tok, true));
    }
    query
  }
}

/// Pages through `ListObjectsV2` one key per page and returns every listed entry.
async fn list_one_per_page(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  case: &ListCase<'_>,
  creds: (&str, &[u8]),
) -> (Vec<String>, Vec<String>) {
  let mut keys = Vec::new();
  let mut prefixes = Vec::new();
  let mut token: Option<String> = None;
  let mut seen_tokens: Vec<String> = Vec::new();
  for _page in 0..KEYS.len() + 4 {
    let target = format!("/{bucket}?{}", case.query(1, token.as_deref()));
    let page = send_signed(addr, host, "GET", &target, creds, &[], b"").await;
    assert_eq!(page.status, 200, "page {target}: {}", page.body_str());
    let body = page.body_str().to_owned();
    if let Some(sent) = token.as_deref() {
      assert_eq!(
        xml_tag(&body, "ContinuationToken").as_deref(),
        Some(sent),
        "echoed token must be the transported token, not a re-encoded cursor: {body}"
      );
    }
    let (got_keys, got_prefixes) = listed_entries(&body);
    let got_len = got_keys.len() + got_prefixes.len();
    keys.extend(got_keys);
    prefixes.extend(got_prefixes);
    if xml_tag(&body, "IsTruncated").as_deref() != Some("true") {
      return (keys, prefixes);
    }
    assert_eq!(got_len, 1, "truncated page must carry one entry: {body}");
    let next = xml_tag(&body, "NextContinuationToken").expect("next token");
    assert!(
      !seen_tokens.contains(&next),
      "continuation token must advance: {body}"
    );
    seen_tokens.push(next.clone());
    token = Some(next);
  }
  panic!("list pagination did not terminate");
}

#[hio::test]
async fn la5_34_continuation_token_round_trip_matches_full_listing() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "la5-34", "la534", b"secret-la5-34").await;

  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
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
  let bucket = "la5-34-bkt";

  assert_eq!(
    send_signed(addr, &host, "PUT", &format!("/{bucket}"), creds, &[], b"")
      .await
      .status,
    200
  );
  for key in KEYS {
    let target = format!("/{bucket}/{}", uri_encode(key, true));
    let put = send_signed(addr, &host, "PUT", &target, creds, &[], b"payload").await;
    assert_eq!(put.status, 200, "put {key}: {}", put.body_str());
  }

  for url_encode in [false, true] {
    for (prefix, delimiter) in [
      (None, None),
      (None, Some("/")),
      (Some("中文"), None),
      (Some("a"), Some("/")),
    ] {
      let case = ListCase {
        prefix,
        delimiter,
        url_encode,
      };
      let full = send_signed(
        addr,
        &host,
        "GET",
        &format!("/{bucket}?{}", case.query(1_000, None)),
        creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(full.status, 200, "full list: {}", full.body_str());
      assert_eq!(
        xml_tag(full.body_str(), "IsTruncated").as_deref(),
        Some("false")
      );
      let expected = listed_entries(full.body_str());
      assert!(
        !expected.0.is_empty() || !expected.1.is_empty(),
        "seed listing for case must not be empty"
      );

      let paged = list_one_per_page(addr, &host, bucket, &case, creds).await;
      assert_eq!(
        paged, expected,
        "paged listing must equal full listing (encoding-type=url={url_encode}, prefix={prefix:?}, delimiter={delimiter:?})"
      );
    }
  }

  // V1 `ListObjects` returns the raw last key as `NextMarker`, independent of `encoding-type`.
  for url_encode in [false, true] {
    let encoding = if url_encode { "&encoding-type=url" } else { "" };
    let mut marker: Option<String> = None;
    let mut entries = Vec::new();
    for _page in 0..KEYS.len() + 4 {
      let mut query = format!("max-keys=1{encoding}");
      if let Some(m) = marker.as_deref() {
        query.push_str("&marker=");
        query.push_str(&uri_encode(m, true));
      }
      let page = send_signed(
        addr,
        &host,
        "GET",
        &format!("/{bucket}?{query}"),
        creds,
        &[],
        b"",
      )
      .await;
      assert_eq!(page.status, 200, "v1 page: {}", page.body_str());
      let body = page.body_str().to_owned();
      let (got_keys, got_prefixes) = listed_entries(&body);
      let got_len = got_keys.len() + got_prefixes.len();
      entries.extend(got_keys);
      if xml_tag(&body, "IsTruncated").as_deref() != Some("true") {
        break;
      }
      assert_eq!(got_len, 1, "v1 truncated page must carry one entry: {body}");
      marker = Some(xml_tag(&body, "NextMarker").expect("next marker"));
    }
    let full = send_signed(
      addr,
      &host,
      "GET",
      &format!("/{bucket}?max-keys=1000{encoding}"),
      creds,
      &[],
      b"",
    )
    .await;
    assert_eq!(full.status, 200);
    assert_eq!(
      entries,
      listed_entries(full.body_str()).0,
      "v1 paged listing must equal full listing (encoding-type=url={url_encode})"
    );
  }

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn la5_34_invalid_continuation_token_is_rejected() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "la5-34b", "la534b", b"secret-la5-34b").await;

  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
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

  assert_eq!(
    send_signed(addr, &host, "PUT", "/invalid-tok", creds, &[], b"")
      .await
      .status,
    200
  );
  // A token is an opaque base64url cursor: an unencoded key is not a valid token.
  let bad = send_signed(
    addr,
    &host,
    "GET",
    "/invalid-tok?list-type=2&continuation-token=a%252F",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(bad.status, 400, "{}", bad.body_str());
  assert_eq!(
    xml_tag(bad.body_str(), "Code").as_deref(),
    Some("InvalidArgument")
  );

  stop.trigger();
  let _ = srv.await;
}
