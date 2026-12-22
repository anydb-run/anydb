use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{Epoch, ObjErr, ObjKey, ObjStore, PutMode, RangeSpec};
use hio::Runtime;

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
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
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
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let store = MemObjStore::new();
    assert_eq!(
      store.fence_epoch("shard-7", Epoch(3)).await.unwrap(),
      Epoch(3)
    );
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
      store
        .put(&key, name.as_bytes(), PutMode::Overwrite)
        .await
        .unwrap();
    }
    let li = store.list_prefix("p/", 2).await.unwrap();
    assert_eq!(li.len(), 2);
    assert_eq!(li[0].key.as_str(), "p/01");
    assert_eq!(li[1].key.as_str(), "p/02");
  });
}
