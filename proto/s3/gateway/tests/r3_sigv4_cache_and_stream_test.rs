//! Regression and correctness tests for R3 SigV4 `!Send` `SigningKeyCache`,
//! streaming canonical verification, single-pass `x-amz-content-sha256`, and
//! direct pull-based `PutObject` streaming without `spawn_local + mpsc`.

mod common;
#[path = "common/gw_base.rs"]
mod gw;

use core::{net::SocketAddr, time::Duration};

use anydb_base::crypto::md5;
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_s3_gateway::{
  SigV4SignReq, SigningKeyCache, presign_sigv4_query, presign_sigv4_query_with, sign_sigv4_headers,
  verify_request_with_cache,
};
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_type::TenantId;
use aws_sigv4::{
  CanonicalInput, Error as SigV4Error, UNSIGNED_PAYLOAD, derive_signing_key, parse_amz_date,
  parse_request, sha256_hex, split_raw_query, verify_request,
};
use byte_b64::encode as b64_encode;
use common::{read_http_resp, send_raw_http, send_signed, setup_tenant_owner, write_all};
use gw::{assert_s3_err, init_plane, ok_or_fail, start_gateway_with_obj};
use hio::{current_net_core, tcp::TcpStream};
use hio_exec::sleep;

#[test]
fn signing_key_cache_hits_rollover_and_wrong_secret_isolation() {
  let mut cache = SigningKeyCache::new(4);
  let sec_a = b"wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
  let sec_b = b"wJalrXUtnFEMI/K7MDENG/bPxRfiCYWRONGKEY!!";

  let k1 = cache.get_or_derive(sec_a, "20270102", "us-east-1", "s3");
  assert_eq!(k1, derive_signing_key(sec_a, "20270102", "us-east-1", "s3"));
  assert_eq!(cache.stats(), (0, 1));

  // Repeated lookup with identical tuple hits cache without recomputing 4 HMACs.
  let k2 = cache.get_or_derive(sec_a, "20270102", "us-east-1", "s3");
  assert_eq!(k2, k1);
  assert_eq!(cache.stats(), (1, 1));

  // Day rollover must miss and derive a fresh key.
  let k_next_day = cache.get_or_derive(sec_a, "20270103", "us-east-1", "s3");
  assert_ne!(k_next_day, k1);
  assert_eq!(
    k_next_day,
    derive_signing_key(sec_a, "20270103", "us-east-1", "s3")
  );
  assert_eq!(cache.stats(), (1, 2));

  // Different secret on the same date/region/service must never false-hit.
  let k_wrong_sec = cache.get_or_derive(sec_b, "20270102", "us-east-1", "s3");
  assert_ne!(k_wrong_sec, k1);
  assert_eq!(
    k_wrong_sec,
    derive_signing_key(sec_b, "20270102", "us-east-1", "s3")
  );
  assert_eq!(cache.stats(), (1, 3));

  // Different region or service must also isolate cleanly.
  let k_other_reg = cache.get_or_derive(sec_a, "20270102", "eu-west-1", "s3");
  assert_ne!(k_other_reg, k1);
  assert_eq!(cache.stats(), (1, 4));

  // Subsequent lookups for prior entries still within capacity=4 hit the cache.
  let _ = cache.get_or_derive(sec_a, "20270102", "us-east-1", "s3");
  assert_eq!(cache.stats(), (2, 4));
}

#[test]
fn streaming_sigv4_verifier_matches_reference_and_rejects_wrong_secret() {
  let secret = b"sigv4-stream-verify-secret";
  let wrong = b"sigv4-stream-wrong-secret!";
  let host = "s3.local:9000";
  let path = "/bkt-a/dir/obj name.txt";
  let query = "partNumber=1&uploadId=abc-123";
  let body = b"hello-sigv4-streaming-canon";
  let body_hash = sha256_hex(body);

  let (auth, amz_date, _) = ok_or_fail(
    sign_sigv4_headers(&SigV4SignReq {
      method: "PUT",
      host,
      path: "/bkt-a/dir/obj%20name.txt",
      raw_query: query,
      access_key: "dummy_ak_01",
      secret,
      region: "us-east-1",
      body,
    }),
    "sign headers",
  );
  let date_str = &amz_date[..8];
  let mut cache = SigningKeyCache::new(8);
  let q_pairs = split_raw_query(query);
  let hdrs: Vec<(&str, &str)> = vec![
    ("Host", host),
    ("Authorization", &auth),
    ("X-Amz-Date", &amz_date),
    ("x-amz-content-sha256", &body_hash),
  ];
  let parsed = ok_or_fail(parse_request(&q_pairs, &hdrs), "parse request");
  let canon = CanonicalInput {
    method: "PUT",
    raw_path: "/bkt-a/dir/obj%20name.txt",
    query_pairs: &q_pairs,
    headers: &hdrs,
    payload_sha256: &body_hash,
  };
  let now_sec = ok_or_fail(parse_amz_date(&amz_date), "parse amz date");

  let ref_sig = ok_or_fail(
    verify_request(&parsed, &canon, secret, now_sec, Some(900)),
    "ref verify",
  );
  let (cached_sig, k_sig) = ok_or_fail(
    verify_request_with_cache(&parsed, &canon, secret, now_sec, Some(900), &mut cache),
    "cached verify 1",
  );
  assert_eq!(cached_sig, ref_sig);
  assert_eq!(
    k_sig,
    derive_signing_key(secret, date_str, "us-east-1", "s3")
  );
  assert_eq!(cache.stats(), (0, 1));

  // Second verification hits SigningKeyCache.
  let (cached_sig_2, _) = ok_or_fail(
    verify_request_with_cache(&parsed, &canon, secret, now_sec, Some(900), &mut cache),
    "cached verify 2",
  );
  assert_eq!(cached_sig_2, ref_sig);
  assert_eq!(cache.stats(), (1, 1));

  // Wrong secret must fail even after the valid secret populated the cache.
  let err = verify_request_with_cache(&parsed, &canon, wrong, now_sec, Some(900), &mut cache);
  assert!(matches!(err, Err(SigV4Error::SignatureDoesNotMatch(_))));
  assert_eq!(cache.stats(), (1, 2));

  // Presigned URL verification also matches reference.
  let presigned_q = ok_or_fail(
    presign_sigv4_query_with(
      &SigV4SignReq {
        method: "GET",
        host,
        path,
        raw_query: "list-type=2",
        access_key: "dummy_ak_01",
        secret,
        region: "us-east-1",
        body: b"",
      },
      300,
      &Default::default(),
    ),
    "presign query",
  );
  let pq_pairs = split_raw_query(&presigned_q);
  let phdrs: Vec<(&str, &str)> = vec![("Host", host)];
  let pparsed = ok_or_fail(parse_request(&pq_pairs, &phdrs), "parse presigned");
  let pcanon = CanonicalInput {
    method: "GET",
    raw_path: path,
    query_pairs: &pq_pairs,
    headers: &phdrs,
    payload_sha256: UNSIGNED_PAYLOAD,
  };
  let p_ref = ok_or_fail(
    verify_request(&pparsed, &pcanon, secret, now_sec, Some(900)),
    "presign ref",
  );
  let (p_cached, _) = ok_or_fail(
    verify_request_with_cache(&pparsed, &pcanon, secret, now_sec, Some(900), &mut cache),
    "presign cached",
  );
  assert_eq!(p_cached, p_ref);
}

#[hio::test]
async fn gateway_single_pass_sha256_and_direct_large_put_without_mpsc() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (_tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "r3s3-t", "r3s3", b"r3s3-secret-key").await;
  let creds = (ak.as_str(), sk.as_slice());

  let (addr, host, stop, srv) = start_gateway_with_obj(kv, obj.clone(), None).await;
  let ep = (addr, host.as_str());
  assert_eq!(
    send_signed(ep, "PUT", "/r3-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  // Large payload (> 256 KiB) exercising direct pull-based PlainChunkCoalescer + single-pass SHA-256.
  let large = vec![0x5A_u8; 640 * 1024 + 137];
  let put_ok = send_signed(ep, "PUT", "/r3-bkt/large.bin", creds, &[], &large).await;
  assert_eq!(put_ok.status, 200, "large put: {}", put_ok.body_str());

  let get_ok = send_signed(ep, "GET", "/r3-bkt/large.bin", creds, &[], b"").await;
  assert_eq!(get_ok.status, 200);
  assert_eq!(get_ok.body.len(), large.len());
  assert_eq!(get_ok.body, large);

  // SSE-C large payload (> 256 KiB) exercising direct pull-based encrypted coalescer.
  let ssec_key = "0123456789abcdef0123456789abcdef";
  let ssec_b64 = b64_encode(ssec_key.as_bytes());
  let ssec_md5 = b64_encode(&md5(ssec_key.as_bytes()));
  let ssec_hdrs = [
    ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
    (
      "x-amz-server-side-encryption-customer-key",
      ssec_b64.as_str(),
    ),
    (
      "x-amz-server-side-encryption-customer-key-MD5",
      ssec_md5.as_str(),
    ),
  ];
  let ssec_body = vec![0xC3_u8; 512 * 1024 + 99];
  let put_ssec = send_signed(
    ep,
    "PUT",
    "/r3-bkt/large-ssec.bin",
    creds,
    &ssec_hdrs,
    &ssec_body,
  )
  .await;
  assert_eq!(put_ssec.status, 200, "ssec put: {}", put_ssec.body_str());
  let get_ssec = send_signed(ep, "GET", "/r3-bkt/large-ssec.bin", creds, &ssec_hdrs, b"").await;
  assert_eq!(get_ssec.status, 200);
  assert_eq!(get_ssec.body, ssec_body);

  // Large upload (> 64 KiB) with wrong x-amz-content-sha256 must fail streaming verification and leave no orphan blobs.
  let bad_payload = vec![0x7E_u8; 300 * 1024];
  let wrong_sha = sha256_hex(b"not-the-payload");
  let (auth, amz_date, _) = ok_or_fail(
    sign_sigv4_headers(&SigV4SignReq {
      method: "PUT",
      host: &host,
      path: "/r3-bkt/bad-sha.bin",
      raw_query: "",
      access_key: creds.0,
      secret: creds.1,
      region: "us-east-1",
      body: b"not-the-payload",
    }),
    "sign bad sha",
  );
  let mut raw_req = format!(
    "PUT /r3-bkt/bad-sha.bin HTTP/1.1\r\nHost: {host}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {wrong_sha}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    bad_payload.len()
  )
  .into_bytes();
  raw_req.extend_from_slice(&bad_payload);
  let bad_resp = send_raw_http(addr, &raw_req, false).await;
  assert_s3_err(
    &bad_resp,
    400,
    "XAmzContentSHA256Mismatch",
    "streaming x-amz-content-sha256 mismatch must reject",
  );
  assert_eq!(
    send_signed(ep, "GET", "/r3-bkt/bad-sha.bin", creds, &[], b"")
      .await
      .status,
    404
  );

  // Only the two committed large objects remain in ObjStore.
  let blobs = ok_or_fail(
    obj.list_page(&ListPageReq::prefix("", 64)).await,
    "list obj",
  );
  assert_eq!(blobs.item_li.len(), 2);

  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn slow_pack_and_inline_puts_crossing_cdc_window_refresh_stale_write_gate() {
  async fn run_slow_put(
    addr: SocketAddr,
    host: &str,
    ak: &str,
    sk: &[u8],
    path: &str,
    payload: &[u8],
    mutate_fn: impl AsyncFnOnce(),
  ) -> common::HttpResp {
    let query = ok_or_fail(
      presign_sigv4_query(
        &SigV4SignReq {
          method: "PUT",
          host,
          path,
          raw_query: "",
          access_key: ak,
          secret: sk,
          region: "us-east-1",
          body: b"",
        },
        900,
      ),
      "presign slow put",
    );
    let mut stream = ok_or_fail(
      TcpStream::connect(current_net_core(), addr).await,
      "connect",
    );
    let head = format!(
      "PUT {path}?{query} HTTP/1.1\r\nHost: {host}\r\nContent-Length: {}\r\nx-amz-content-sha256: UNSIGNED-PAYLOAD\r\nConnection: close\r\n\r\n",
      payload.len()
    );
    write_all(&mut stream, head.as_bytes()).await;

    let mid = payload.len() / 2;
    write_all(&mut stream, &payload[..mid]).await;

    // Wait 15ms so preflight auth + quota reservation pass cleanly before flipping the tenant gate,
    // then wait 65ms so the 50ms CDC freshness window expires before the final bytes arrive.
    sleep(Duration::from_millis(15)).await;
    mutate_fn().await;
    sleep(Duration::from_millis(65)).await;

    write_all(&mut stream, &payload[mid..]).await;
    read_http_resp(&mut stream, false).await
  }

  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = init_plane(kv.clone()).await;
  let (tid, _sess, ak, sk) =
    setup_tenant_owner(&plane, "r3pack-t", "r3pack", b"r3pack-secret-key").await;
  let creds = (ak.as_str(), sk.as_slice());

  let (addr, host, stop, srv) = start_gateway_with_obj(kv, obj.clone(), None).await;
  let ep = (addr, host.as_str());
  assert_eq!(
    send_signed(ep, "PUT", "/r3p-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  // 2x2 matrix across (Placement::Pack, Placement::Inline) x (quota_exceeded -> 507, suspended -> 403).
  let cases: [(&str, usize, bool, u16, &str); 4] = [
    (
      "/r3p-bkt/slow-pack-quota.bin",
      128 * 1024,
      true,
      507,
      "QuotaExceeded",
    ),
    (
      "/r3p-bkt/slow-pack-susp.bin",
      128 * 1024,
      false,
      403,
      "AccessDenied",
    ),
    (
      "/r3p-bkt/slow-inline-quota.bin",
      8 * 1024,
      true,
      507,
      "QuotaExceeded",
    ),
    (
      "/r3p-bkt/slow-inline-susp.bin",
      8 * 1024,
      false,
      403,
      "AccessDenied",
    ),
  ];

  for (path, size, is_quota, expect_status, expect_code) in cases {
    let payload = vec![0x4B_u8; size];
    let resp = run_slow_put(addr, &host, &ak, &sk, path, &payload, || async {
      ok_or_fail(
        plane
          .mutate_tenant(TenantId::ROOT, tid, |m| {
            if is_quota {
              m.quota_exceeded = true;
            } else {
              m.suspended = true;
            }
          })
          .await,
        "mutate tenant gate",
      );
    })
    .await;
    assert_s3_err(
      &resp,
      expect_status,
      expect_code,
      "slow Content-Length PUT crossing 50ms CDC window must refresh write gate",
    );
    let blobs = ok_or_fail(
      obj.list_page(&ListPageReq::prefix("", 64)).await,
      "list obj",
    );
    assert_eq!(
      blobs.item_li.len(),
      0,
      "rejected slow PUT ({path}) must leave no orphan blobs"
    );
    ok_or_fail(
      plane
        .mutate_tenant(TenantId::ROOT, tid, |m| {
          m.quota_exceeded = false;
          m.suspended = false;
        })
        .await,
      "reset tenant gate",
    );
    // Let the 50ms CDC freshness window expire so subsequent GET/PUT re-syncs the cleared gate.
    sleep(Duration::from_millis(60)).await;
    let get_resp = send_signed(ep, "GET", path, creds, &[], b"").await;
    assert_eq!(
      get_resp.status,
      404,
      "rejected slow PUT ({path}) must not commit metadata: {}",
      get_resp.body_str()
    );
  }

  stop.trigger();
  let _ = srv.await;
}
