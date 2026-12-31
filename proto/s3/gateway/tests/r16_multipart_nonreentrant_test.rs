//! Regression suite for non-reentrant ObjStore streaming assembly
//! (compat/s3/multipart.js 5 MiB + 14 B and >8 MiB temp-file spill).

mod common;

use core::{cell::Cell, future::Future};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_s3_gateway::{DirectFileBody, DirectFileDuplicate, S3GatewayCfg, bind_s3_gateway};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::EngineMask;
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use hio::spawn_local;

struct ActiveStreamGuard {
  depth: Rc<Cell<u32>>,
}

impl Drop for ActiveStreamGuard {
  fn drop(&mut self) {
    self.depth.set(self.depth.get().saturating_sub(1));
  }
}

/// Simulates DiskObjStore's catalog_gate lock held across `put_stream`'s chunk
/// pull callback: any re-entrant read/head on the same store fails immediately.
#[derive(Clone, Default)]
struct NonReentrantObjStore {
  inner: MemObjStore,
  in_put_stream: Rc<Cell<u32>>,
}

impl ObjStore for NonReentrantObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.in_put_stream.get() > 0 {
      return Err(ObjErr::Backend(
        "re-entrant get during put_stream deadlocks catalog_gate".into(),
      ));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.in_put_stream.get() > 0 {
      return Err(ObjErr::Backend(
        "re-entrant range_read during put_stream deadlocks catalog_gate".into(),
      ));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    if self.in_put_stream.get() > 0 {
      return Err(ObjErr::Backend(
        "re-entrant head during put_stream deadlocks catalog_gate".into(),
      ));
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(
    &self,
    scope: &str,
    epoch: anydb_spi_type::Epoch,
  ) -> ObjResult<anydb_spi_type::Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for NonReentrantObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.in_put_stream.set(self.in_put_stream.get() + 1);
    let _guard = ActiveStreamGuard {
      depth: self.in_put_stream.clone(),
    };
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    if self.in_put_stream.get() > 0 {
      return Err(ObjErr::Backend(
        "re-entrant get_stream during put_stream deadlocks catalog_gate".into(),
      ));
    }
    self.inner.get_stream(req, on_chunk).await
  }
}

fn start_gateway<K, O>(kv: K, obj: O) -> (SocketAddr, String, Shutdown, hio::JoinHandle<()>)
where
  K: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  DirectFileDuplicate<O>: DirectFileBody,
{
  let stop = Shutdown::new();
  let addr: SocketAddr = "127.0.0.1:0".parse().expect("parse addr");
  let bound =
    bind_s3_gateway(addr, kv, obj, S3GatewayCfg::default(), stop.clone()).expect("bind gateway");
  let local = bound.local_addr().expect("local addr");
  let host = local.to_string();
  let srv = spawn_local(async move {
    let _ = bound.serve().await;
  });
  (local, host, stop, srv)
}

#[hio::test]
async fn r16_complete_multipart_5mib_plus_14b_non_reentrant_and_spill() {
  let kv = MemKvStore::new();
  let obj = NonReentrantObjStore::default();
  let plane = TenantPlane::new(kv.clone()).expect("tenant plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let (_, _sess, ak, sk) = setup_tenant_owner(&plane, "r16-mp", "r16mp", b"sec-r16-mp").await;
  let creds = (ak.as_str(), sk.as_slice());

  let (addr, host, stop, srv) = start_gateway(kv, obj);
  assert_eq!(
    send_signed(addr, &host, "PUT", "/mp-bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  // Case A: compat/s3/multipart.js shape (5 MiB part 1 + 14 B part 2) via non-reentrant ObjStore.
  let init = send_signed(
    addr,
    &host,
    "POST",
    "/mp-bkt/small.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");

  let part1 = vec![b'A'; 5 * 1024 * 1024];
  let part2 = b"tail-part-data".to_vec();
  let r1 = send_signed(
    addr,
    &host,
    "PUT",
    &format!("/mp-bkt/small.bin?partNumber=1&uploadId={uid}"),
    creds,
    &[],
    &part1,
  )
  .await;
  assert_eq!(r1.status, 200);
  let etag1 = r1.header("etag").expect("etag1").to_owned();

  let r2 = send_signed(
    addr,
    &host,
    "PUT",
    &format!("/mp-bkt/small.bin?partNumber=2&uploadId={uid}"),
    creds,
    &[],
    &part2,
  )
  .await;
  assert_eq!(r2.status, 200);
  let etag2 = r2.header("etag").expect("etag2").to_owned();

  let complete_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
  );
  let done = send_signed(
    addr,
    &host,
    "POST",
    &format!("/mp-bkt/small.bin?uploadId={uid}"),
    creds,
    &[],
    complete_xml.as_bytes(),
  )
  .await;
  assert_eq!(
    done.status, 200,
    "CompleteMultipartUpload must pre-stage without re-entering ObjStore"
  );
  let done_etag = xml_tag(done.body_str(), "ETag").expect("done etag");
  let done_etag_unescaped = done_etag.replace("&quot;", "\"");
  assert!(done_etag_unescaped.ends_with("-2\"") || done_etag_unescaped.ends_with("-2"));

  let expected_len = part1.len() + part2.len();
  let head = send_signed(addr, &host, "HEAD", "/mp-bkt/small.bin", creds, &[], b"").await;
  assert_eq!(head.status, 200);
  assert_eq!(
    head.header("content-length"),
    Some(expected_len.to_string().as_str())
  );

  let range_req = send_signed(
    addr,
    &host,
    "GET",
    "/mp-bkt/small.bin",
    creds,
    &[(
      "Range",
      &format!("bytes={}-{}", part1.len(), expected_len - 1),
    )],
    b"",
  )
  .await;
  assert_eq!(range_req.status, 206);
  assert_eq!(range_req.body, part2);

  // Case B: >8 MiB multipart (5 MiB + 4 MiB = 9 MiB) exercises StagedChunkStream temp-file spill.
  let init_big = send_signed(
    addr,
    &host,
    "POST",
    "/mp-bkt/big.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init_big.status, 200);
  let uid_big = xml_tag(init_big.body_str(), "UploadId").expect("big uid");

  let big_p1 = vec![0x3C_u8; 5 * 1024 * 1024];
  let big_p2 = vec![0x5A_u8; 4 * 1024 * 1024];
  let br1 = send_signed(
    addr,
    &host,
    "PUT",
    &format!("/mp-bkt/big.bin?partNumber=1&uploadId={uid_big}"),
    creds,
    &[],
    &big_p1,
  )
  .await;
  assert_eq!(br1.status, 200);
  let be1 = br1.header("etag").expect("be1").to_owned();

  let br2 = send_signed(
    addr,
    &host,
    "PUT",
    &format!("/mp-bkt/big.bin?partNumber=2&uploadId={uid_big}"),
    creds,
    &[],
    &big_p2,
  )
  .await;
  assert_eq!(br2.status, 200);
  let be2 = br2.header("etag").expect("be2").to_owned();

  let big_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{be1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{be2}</ETag></Part></CompleteMultipartUpload>"
  );
  let big_done = send_signed(
    addr,
    &host,
    "POST",
    &format!("/mp-bkt/big.bin?uploadId={uid_big}"),
    creds,
    &[],
    big_xml.as_bytes(),
  )
  .await;
  assert_eq!(big_done.status, 200);

  let got_big = send_signed(addr, &host, "GET", "/mp-bkt/big.bin", creds, &[], b"").await;
  assert_eq!(got_big.status, 200);
  assert_eq!(got_big.body.len(), big_p1.len() + big_p2.len());
  assert!(got_big.body[..big_p1.len()].iter().all(|&b| b == 0x3C));
  assert!(got_big.body[big_p1.len()..].iter().all(|&b| b == 0x5A));

  stop.trigger();
  srv.await.expect("srv shutdown");
}
