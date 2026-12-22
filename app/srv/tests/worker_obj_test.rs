#![cfg(any(feature = "worker_workerd", feature = "worker_mock"))]

use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjListPaginated, ObjStore, PutMode};
use anydb_srv::worker_obj::KvObjStore;

#[test]
fn kv_object_roundtrip_and_page() {
  let runtime = hio::RuntimeBuilder::new()
    .backend(hio::Backend::Epoll)
    .build()
    .expect("runtime");
  runtime.block_on(async {
    let store = KvObjStore::new(MemKvStore::new());
    let key = ObjKey::parse("a/one").unwrap();
    store.put(&key, b"hello", PutMode::Overwrite).await.unwrap();
    assert_eq!(store.get(&key).await.unwrap(), b"hello");
    assert_eq!(store.head(&key).await.unwrap().size_byte, 5);
    let key2 = ObjKey::parse("a/two").unwrap();
    store
      .put(&key2, b"world", PutMode::Overwrite)
      .await
      .unwrap();
    let page = store
      .list_page(&ListPageReq {
        prefix: Box::from("a/"),
        start_after: None,
        limit: 1,
      })
      .await
      .unwrap();
    assert_eq!(page.item_li.len(), 1);
    assert!(page.truncated);
    let page2 = store
      .list_page(&ListPageReq {
        prefix: Box::from("a/"),
        start_after: page.next_cursor,
        limit: 1,
      })
      .await
      .unwrap();
    assert_eq!(page2.item_li[0].key.as_str(), "a/two");
    assert!(store.delete(&key).await.unwrap());
    assert!(!store.delete(&key).await.unwrap());
  });
}
