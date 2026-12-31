//! GV4_73 regressions: corrupt CORS route index rows must surface as HTTP 500
//! InternalError instead of being silently skipped during preflight routing.

#[path = "common/raw_http.rs"]
mod common;
#[path = "common/gw.rs"]
mod gw;

use core::net::SocketAddr;

use anydb_mock_kv::MemKvStore;
use anydb_s3_gateway::meta::cors_route_key;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp, push_unique_fence};
use common::{HttpResp, send_raw_http};
use gw::{assert_s3_err, init_plane, ok_or_fail, start_gateway};

async fn seed_route_row(kv: &MemKvStore, key: Vec<u8>, val: Vec<u8>) {
  let mut fences = Vec::new();
  ok_or_fail(
    push_unique_fence(kv, &mut fences, &key),
    "fence corrupt CORS route",
  );
  let items = [WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  }];
  ok_or_fail(
    kv.write_batch(&fences, &items, None).await,
    "seed corrupt CORS route",
  );
}

async fn send_preflight(addr: SocketAddr, host: &str, bucket: &str) -> HttpResp {
  let req = format!(
    "OPTIONS /{bucket} HTTP/1.1\r\nHost: {host}\r\nOrigin: https://app.example\r\n\
     Access-Control-Request-Method: GET\r\nConnection: close\r\n\r\n"
  );
  send_raw_http(addr, req.as_bytes(), false).await
}

async fn assert_corrupt_route_returns_internal_error(bucket: &str, key: Vec<u8>, val: Vec<u8>) {
  let raw_kv = MemKvStore::new();
  let _plane = init_plane(raw_kv.clone()).await;
  seed_route_row(&raw_kv, key, val).await;
  let (addr, host, stop, srv) = start_gateway(raw_kv, None).await;
  let resp = send_preflight(addr, &host, bucket).await;
  assert_s3_err(&resp, 500, "InternalError", "corrupt CORS route");
  stop.trigger();
  let _ = srv.await;
}

#[hio::test]
async fn gv4_73_corrupt_cors_route_tenant_key_returns_internal_error() {
  let bucket = "corrupt-key-bucket";
  let mut key = cors_route_key(bucket, 7);
  key.push(0xFF);
  assert_corrupt_route_returns_internal_error(bucket, key, 1u64.to_be_bytes().to_vec()).await;
}

#[hio::test]
async fn gv4_73_zero_cors_route_tenant_id_returns_internal_error() {
  let bucket = "zero-tenant-bucket";
  let key = cors_route_key(bucket, 0);
  assert_corrupt_route_returns_internal_error(bucket, key, 1u64.to_be_bytes().to_vec()).await;
}

#[hio::test]
async fn gv4_73_corrupt_cors_route_resource_id_returns_internal_error() {
  let bucket = "corrupt-val-bucket";
  let key = cors_route_key(bucket, 7);
  assert_corrupt_route_returns_internal_error(bucket, key, vec![0x01, 0x02]).await;
}
