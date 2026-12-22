use std::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  thread,
};

use anydb_mock_obj::{MemObjStore, conformance};
use anydb_spi_obj::{
  Epoch, ListPage, ListPageReq, ObjAlignedStore, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutMode, RangeSpec,
};
use hio_trait::{IoBuf, IoBufMut};

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => thread::yield_now(),
    }
  }
}

struct AlignedMemStore(MemObjStore);

impl ObjStore for AlignedMemStore {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    self.0.put(key, data, mode).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

impl ObjAlignedStore for AlignedMemStore {
  async fn range_read_into<B: IoBufMut>(
    &self,
    key: &ObjKey,
    range: RangeSpec,
    mut buf: B,
  ) -> (ObjResult<usize>, B) {
    let data = match self.0.range_read(key, range).await {
      Ok(data) => data,
      Err(err) => return (Err(err), buf),
    };
    if buf.buf_cap() < data.len() {
      return (Err(ObjErr::InvalidRange), buf);
    }
    // SAFETY: `buf_cap() >= data.len()`, we copy initialized bytes into `0..data.len()`
    // and immediately publish `data.len()` when extending the visible length.
    unsafe {
      let uninit = buf.as_uninit();
      for (slot, byte) in uninit.iter_mut().zip(data.iter().copied()) {
        slot.write(byte);
      }
      if data.len() > buf.buf_len() {
        buf.set_len(data.len());
      }
    }
    (Ok(data.len()), buf)
  }

  async fn put_buf<B: IoBuf>(
    &self,
    key: &ObjKey,
    buf: B,
    mode: PutMode,
  ) -> (ObjResult<ObjMeta>, B) {
    let res = self.0.put(key, buf.as_init(), mode).await;
    (res, buf)
  }
}

#[test]
fn obj_key_validation() {
  assert!(ObjKey::parse("shard/01/sst/0001.sst").is_ok());
  assert!(ObjKey::parse("").is_err());
  assert!(ObjKey::parse("/leading").is_err());
  assert!(ObjKey::parse("trailing/").is_err());
  assert!(ObjKey::parse("a//b").is_err());
  assert!(ObjKey::parse("a/../b").is_err());
  assert!(ObjKey::parse("a/./b").is_err());
  assert!(ObjKey::parse("a\\b").is_err());
  assert!(ObjKey::parse("a\0b").is_err());
}

#[test]
fn mem_store_crud_and_range() {
  block_on(async {
    let store = MemObjStore::new();
    let k1 = ObjKey::parse("sst/a").unwrap();
    let payload = b"0123456789abcdef".to_vec();

    let meta = store.put(&k1, &payload, PutMode::IfAbsent).await.unwrap();
    assert_eq!(meta.size_byte, payload.len() as u64);
    assert!(matches!(
      store.put(&k1, b"dup", PutMode::IfAbsent).await,
      Err(ObjErr::AlreadyExists)
    ));

    let head = store.head(&k1).await.unwrap();
    assert_eq!(head, meta);
    assert_eq!(store.get(&k1).await.unwrap(), payload);

    let slice = store
      .range_read(&k1, RangeSpec { off: 4, len: 6 })
      .await
      .unwrap();
    assert_eq!(slice, b"456789");

    assert!(matches!(
      store.range_read(&k1, RangeSpec { off: 12, len: 8 }).await,
      Err(ObjErr::InvalidRange)
    ));
    assert!(matches!(
      store.range_read(&k1, RangeSpec { off: 0, len: 0 }).await,
      Err(ObjErr::InvalidRange)
    ));

    assert!(store.delete(&k1).await.unwrap());
    assert!(!store.delete(&k1).await.unwrap());
    assert!(matches!(store.get(&k1).await, Err(ObjErr::NotFound)));
  });
}

#[test]
fn mem_store_epoch_fence_and_prefix() {
  block_on(async {
    let store = MemObjStore::new();
    assert_eq!(store.fence_epoch("shard-7", Epoch(3)).await.unwrap(), Epoch(3));
    assert!(matches!(
      store.fence_epoch("shard-7", Epoch(3)).await,
      Err(ObjErr::StaleEpoch { .. })
    ));
    assert!(matches!(
      store.fence_epoch("shard-7", Epoch(2)).await,
      Err(ObjErr::StaleEpoch { .. })
    ));

    let wal = ObjKey::parse("wal/shard-7/001").unwrap();
    assert!(matches!(
      store
        .put(
          &wal,
          b"stale",
          PutMode::Fence {
            scope: "shard-7".into(),
            epoch: Epoch(2),
          },
        )
        .await,
      Err(ObjErr::StaleEpoch { .. })
    ));

    let meta = store
      .put(
        &wal,
        b"fresh",
        PutMode::Fence {
          scope: "shard-7".into(),
          epoch: Epoch(3),
        },
      )
      .await
      .unwrap();
    assert_eq!(meta.epoch, Epoch(3));

    for name in ["p/01", "p/02", "p/03", "q/01"] {
      let key = ObjKey::parse(name).unwrap();
      store.put(&key, name.as_bytes(), PutMode::Overwrite).await.unwrap();
    }
    let li = store.list_page(&ListPageReq::prefix("p/", 2)).await.unwrap().item_li;
    assert_eq!(li.len(), 2);
    assert_eq!(li[0].key.as_str(), "p/01");
    assert_eq!(li[1].key.as_str(), "p/02");
  });
}

#[test]
fn obj_store_and_aligned_conformance_pass() {
  block_on(async {
    let store = MemObjStore::new();
    conformance::verify_obj_store(&store).await.unwrap();
    let aligned = AlignedMemStore(store);
    conformance::verify_obj_aligned_store(&aligned)
      .await
      .unwrap();
  });
}
