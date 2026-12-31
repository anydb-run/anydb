//! Tests for OS2_02 packed batch descriptors and default `ObjStore` unsupported behavior.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_spi_obj::{
  Checksum, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec,
  StreamClass,
};
use anydb_spi_type::Epoch;

struct StubStore;

impl ObjStore for StubStore {
  async fn put(&self, _key: &ObjKey, _data: &[u8], _cond: PutCond) -> ObjResult<ObjMeta> {
    Err(ObjErr::NotFound)
  }

  async fn get(&self, _key: &ObjKey) -> ObjResult<ObjData> {
    Err(ObjErr::NotFound)
  }

  async fn range_read(&self, _key: &ObjKey, _range: RangeSpec) -> ObjResult<Vec<u8>> {
    Err(ObjErr::NotFound)
  }

  async fn head(&self, _key: &ObjKey) -> ObjResult<ObjMeta> {
    Err(ObjErr::NotFound)
  }

  async fn delete(&self, _key: &ObjKey, _cond: DeleteCond) -> ObjResult<bool> {
    Ok(false)
  }

  async fn list_page(&self, _req: &ListPageReq) -> ObjResult<ListPage> {
    Ok(ListPage {
      item_li: Vec::new(),
      next_cursor: None,
      truncated: false,
    })
  }

  async fn fence_epoch(&self, _scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    Ok(epoch)
  }
}

fn poll_ready<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("stub future must resolve immediately"),
  }
}

#[test]
fn packed_types_and_default_obj_store_methods_reject_cleanly() {
  let key = ObjKey::parse("pack/vol-1").unwrap();
  let needle = PackedNeedleRef {
    blob_id: 42,
    pack_id: 7,
    offset: 128,
    len: 65_536,
  };
  let items = [PackWriteItem {
    blob_id: 42,
    data: b"needle-bytes",
  }];
  let seal = PackSealResult {
    meta: ObjMeta {
      key: key.clone(),
      size_byte: 4096,
      version: 1,
      epoch: Epoch(1),
      etag: 99,
      checksum: Checksum::crc32c(b"pack/vol-1"),
      codec: CodecKind::Raw,
      high_entropy_hint: false,
      stream_class: StreamClass::Fresh,
    },
    pack_id: 7,
    live_bytes: 65_536,
    needles: vec![needle],
  };
  assert_eq!(seal.needles[0], needle);
  assert_eq!(items[0].blob_id, 42);

  let store = StubStore;
  assert!(matches!(
    poll_ready(store.put_packed_batch(&key, 7, &items, PutCond::if_absent())),
    Err(ObjErr::Protocol(_))
  ));
  assert!(matches!(
    poll_ready(store.get_packed_needle_at(&key, needle)),
    Err(ObjErr::Protocol(_))
  ));
  assert!(matches!(
    poll_ready(store.range_read_packed_needle_at(&key, needle, RangeSpec { off: 0, len: 64 })),
    Err(ObjErr::Protocol(_))
  ));
  let dst = ObjKey::parse("pack/vol-2").unwrap();
  assert!(matches!(
    poll_ready(store.compact_packed_volume(&key, &dst, 8, &[42], PutCond::if_absent())),
    Err(ObjErr::Protocol(_))
  ));
}
