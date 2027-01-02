//! End-to-end test verifying binary `S3ObjectEventV2` S3 bucket notification outbox payloads (`FD2_43`).

use anydb_obj_s3::S3ObjectEventV2;
use anydb_spi_rel::RowKeyAad;
use anydb_spi_type::KeyspaceId;
mod common;

use core::{
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::OutboxEntry;
use anydb_s3_gateway::{S3GatewayCfg, bind_s3_gateway};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{RelRow, SpiRowCodec};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, EngineMask, RowScratch};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner};
use hio::spawn_local;

#[hio::test]
async fn event_payload_preserves_special_chars_in_v2_binary_end_to_end() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_tid, _owner_session, ak, sk) =
    setup_tenant_owner(&plane, "acme", "acme", b"secret-key").await;

  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse().expect("addr"),
    kv.clone(),
    obj,
    S3GatewayCfg::default(),
    stop.clone(),
  )
  .expect("bind");
  let addr = bound.local_addr().expect("local addr");
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  let host = addr.to_string();

  let creds = (ak.as_str(), sk.as_slice());
  assert_eq!(
    send_signed((addr, &host), "PUT", "/bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let notify_xml = br#"<NotificationConfiguration><CloudFunctionConfiguration><Id>n1</Id><Event>s3:ObjectCreated:*</Event><CloudFunction>/ops/handle</CloudFunction></CloudFunctionConfiguration></NotificationConfiguration>"#;
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/bkt?notification",
      creds,
      &[],
      notify_xml
    )
    .await
    .status,
    200
  );
  let put_resp = send_signed(
    (addr, &host),
    "PUT",
    "/bkt/dir%2Fa%22b%5Cc%0Ad.txt",
    creds,
    &[],
    b"hello",
  )
  .await;
  assert_eq!(put_resp.status, 200);
  assert!(put_resp.body_str().is_empty());
  let etag = put_resp
    .header("etag")
    .expect("put etag")
    .trim_matches('"')
    .to_owned();

  let mut prefix = Vec::with_capacity(18);
  prefix.push(b's');
  prefix.push(8);
  prefix.extend_from_slice(&_tid.get().to_be_bytes());
  prefix.extend_from_slice(&sys_table_id::OUTBOX.get().to_be_bytes());
  let end = ordkey::prefix_end(&prefix).expect("end");
  let range = KeyRange::forward(prefix, end, 16);
  let mut fut = pin!(kv.scan(&range, None, None));
  let mut cx = Context::from_waker(Waker::noop());
  let pairs = match fut.as_mut().poll(&mut cx) {
    Poll::Ready(Ok(v)) => v,
    _ => panic!("unexpected pending kv scan"),
  };
  let mut scratch = RowScratch::new();
  let mut found = None;
  for pair in pairs {
    let aad = RowKeyAad::new(KeyspaceId::default(), &pair.key);
    let decoded = SpiRowCodec
      .decode_row_with_aad(&[], &pair.val, &[], &mut scratch, aad)
      .expect("decode row");
    let entry = OutboxEntry::decode(&decoded).expect("decode outbox");
    let env = entry.decode_envelope().expect("decode envelope");
    if env.event_kind == "put" {
      found = Some(env.inline_payload);
      break;
    }
  }
  let payload = found.expect("missing put outbox entry");
  let ev = S3ObjectEventV2::decode_bytes(&payload).expect("decode v2 event");
  let res = plane
    .resource_by_name(_tid, "default", EngineId::S3.get(), "bkt")
    .await
    .expect("lookup")
    .expect("bucket");
  assert_eq!(
    ev,
    S3ObjectEventV2 {
      version: S3ObjectEventV2::VERSION_V2,
      bucket_id: res.resource_id,
      bucket: String::from("bkt"),
      key: String::from("dir/a\"b\\c\nd.txt"),
      etag,
      size_byte: 5,
      version_id: None,
    }
  );

  stop.trigger();
  let _ = srv.await;
}
