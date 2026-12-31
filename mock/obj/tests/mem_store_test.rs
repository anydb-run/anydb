use std::cell::Cell;

use anydb_mock_obj::{MemObjStore, MemVolStore, conformance, vol_conformance};
use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, ListPageReq, MAX_INFLIGHT_CHUNKS,
  MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamClass,
  StreamGetReq, StreamPutInit, VolKind, VolStore,
};
use anydb_spi_type::Epoch;
use hio_test_support::block_on;

#[test]
fn obj_key_validation() {
  assert_eq!(
    ObjKey::parse("shard/01/sst/0001.sst").unwrap().as_str(),
    "shard/01/sst/0001.sst"
  );
  for bad in [
    "",
    "/leading",
    "trailing/",
    "a//b",
    "a/../b",
    "a/./b",
    "a\\b",
    "a\0b",
  ] {
    assert!(
      matches!(ObjKey::parse(bad), Err(ObjErr::InvalidKey)),
      "bad={bad:?}"
    );
  }
}

#[test]
fn mem_store_crud_and_range() {
  block_on(Box::pin(async {
    let store = MemObjStore::new();
    let k1 = ObjKey::parse("sst/a").unwrap();
    let payload = b"0123456789abcdef".to_vec();

    let meta = store
      .put(&k1, &payload, PutCond::if_absent())
      .await
      .unwrap();
    assert_eq!(meta.size_byte, payload.len() as u64);
    assert_eq!(meta.codec, CodecKind::Raw);
    assert!(matches!(
      store.put(&k1, b"dup", PutCond::if_absent()).await,
      Err(ObjErr::AlreadyExists)
    ));

    let head = store.head(&k1).await.unwrap();
    assert_eq!(head, meta);
    let got = store.get(&k1).await.unwrap();
    assert_eq!(got.meta, meta);
    assert_eq!(got.data, payload);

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

    // Overwrite bumps generation; get returns new meta + payload atomically.
    let v2_payload = b"updated-gen-v2";
    let m2 = store
      .put(&k1, v2_payload, PutCond::overwrite())
      .await
      .unwrap();
    assert_eq!(m2.codec, CodecKind::Raw);
    let got2 = store.get(&k1).await.unwrap();
    assert_eq!(got2.meta, m2);
    assert_eq!(got2.data, v2_payload);
    assert!(got2.meta.version > meta.version);

    let cold_key = ObjKey::parse("sst/cold").unwrap();
    let cold_meta = store
      .put(
        &cold_key,
        v2_payload,
        PutCond::overwrite().with_stream_class(StreamClass::ColdRepack),
      )
      .await
      .unwrap();
    assert_eq!(cold_meta.codec, CodecKind::Raw);
    assert_eq!(cold_meta.stream_class, StreamClass::ColdRepack);

    let cold_lz4_key = ObjKey::parse("sst/cold_lz4").unwrap();
    let cold_lz4_meta = store
      .put(
        &cold_lz4_key,
        v2_payload,
        PutCond::overwrite()
          .with_codec(CodecKind::Lz4Fast)
          .with_stream_class(StreamClass::ColdRepack),
      )
      .await
      .unwrap();
    assert_eq!(cold_lz4_meta.codec, CodecKind::MzstdFrame);
    assert_eq!(cold_lz4_meta.stream_class, StreamClass::ColdRepack);

    let raw_key = ObjKey::parse("sst/raw").unwrap();
    let raw_meta = store
      .put(
        &raw_key,
        v2_payload,
        PutCond::if_absent()
          .with_codec(CodecKind::Raw)
          .with_stream_class(StreamClass::ColdRepack),
      )
      .await
      .unwrap();
    assert_eq!(raw_meta.codec, CodecKind::Raw);
    assert_eq!(raw_meta.stream_class, StreamClass::ColdRepack);

    assert!(store.delete(&k1, DeleteCond::any()).await.unwrap());
    assert!(!store.delete(&k1, DeleteCond::any()).await.unwrap());
    assert!(matches!(store.get(&k1).await, Err(ObjErr::NotFound)));
  }));
}

#[test]
fn mem_store_epoch_fence_and_prefix() {
  block_on(Box::pin(async {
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
        .put(&wal, b"stale", PutCond::fence("shard-7", Epoch(2)))
        .await,
      Err(ObjErr::StaleEpoch { .. })
    ));

    let meta = store
      .put(&wal, b"fresh", PutCond::fence("shard-7", Epoch(3)))
      .await
      .unwrap();
    assert_eq!(meta.epoch, Epoch(3));

    for name in ["p/01", "p/02", "p/03", "q/01"] {
      let key = ObjKey::parse(name).unwrap();
      store
        .put(&key, name.as_bytes(), PutCond::overwrite())
        .await
        .unwrap();
    }
    let li = store
      .list_page(&ListPageReq::prefix("p/", 2))
      .await
      .unwrap()
      .item_li;
    assert_eq!(li.len(), 2);
    assert_eq!(li[0].key.as_str(), "p/01");
    assert_eq!(li[1].key.as_str(), "p/02");
  }));
}

#[test]
fn obj_store_conformance_passes() {
  block_on(Box::pin(async {
    let store = MemObjStore::new();
    conformance::verify_obj_store(&store).await.unwrap();
    conformance::verify_small_obj_limit(&store).await.unwrap();
    conformance::verify_obj_stream_store(&store).await.unwrap();
  }));
}

#[test]
fn mem_store_rejects_swapped_checksum_before_publish() {
  const STD_VEC: &[u8] = b"123456789";
  const EXPECTED_CRC32: u32 = 0xcbf4_3926;
  const EXPECTED_CRC32C: u32 = 0xe306_9283;

  block_on(Box::pin(async {
    let store = MemObjStore::new();
    let bad_key = ObjKey::parse("vec/swapped").unwrap();
    let swapped = Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32);
    assert!(matches!(
      store
        .put_verified(&bad_key, STD_VEC, PutCond::if_absent(), swapped)
        .await,
      Err(ObjErr::Corrupt { .. })
    ));
    assert!(matches!(store.head(&bad_key).await, Err(ObjErr::NotFound)));

    let k32c = ObjKey::parse("vec/crc32c").unwrap();
    let m32c = store
      .put_verified(
        &k32c,
        STD_VEC,
        PutCond::if_absent(),
        Checksum::crc32c(STD_VEC),
      )
      .await
      .unwrap();
    assert_eq!(
      m32c.checksum,
      Checksum::new(ChecksumAlg::Crc32c, EXPECTED_CRC32C)
    );
    assert_eq!(store.get(&k32c).await.unwrap().data, STD_VEC);

    let k32 = ObjKey::parse("vec/crc32").unwrap();
    let m32 = store
      .put_stream(
        StreamPutInit::new(k32.clone(), PutCond::if_absent()).with_checksum_alg(ChecksumAlg::Crc32),
        {
          let mut done = false;
          move || {
            let out = if done {
              None
            } else {
              done = true;
              Some(STD_VEC.to_vec())
            };
            async move { Ok(out) }
          }
        },
      )
      .await
      .unwrap();
    assert_eq!(
      m32.checksum,
      Checksum::new(ChecksumAlg::Crc32, EXPECTED_CRC32)
    );
    assert_eq!(store.get(&k32).await.unwrap().data, STD_VEC);
  }));
}

#[test]
fn paginated_listing_matches_reference_across_page_sizes() {
  block_on(Box::pin(async {
    let store = MemObjStore::new();
    let mut expected = Vec::new();
    for i in 0..23_u32 {
      let name = format!("logs/2026/{i:02}.seg");
      let key = ObjKey::parse(&name).unwrap();
      store
        .put(&key, name.as_bytes(), PutCond::if_absent())
        .await
        .unwrap();
      expected.push(name);
    }
    for extra in ["log/00", "logs/2025/99", "meta/01"] {
      let key = ObjKey::parse(extra).unwrap();
      store
        .put(&key, extra.as_bytes(), PutCond::if_absent())
        .await
        .unwrap();
    }
    expected.sort();

    // limit == 0 yields empty non-truncated page.
    let zero = store
      .list_page(&ListPageReq {
        prefix: "logs/2026/".into(),
        start_after: None,
        limit: 0,
      })
      .await
      .unwrap();
    assert!(zero.item_li.is_empty());
    assert!(!zero.truncated);
    assert!(zero.next_cursor.is_none());

    for page_size in [1, 2, 3, 7, 23, 100] {
      let mut collected = Vec::new();
      let mut cursor = None;
      loop {
        let page = store
          .list_page(&ListPageReq {
            prefix: "logs/2026/".into(),
            start_after: cursor.clone(),
            limit: page_size,
          })
          .await
          .unwrap();
        assert!(page.item_li.len() <= page_size);
        for item in &page.item_li {
          collected.push(item.key.as_str().to_owned());
        }
        if !page.truncated {
          assert!(page.next_cursor.is_none());
          break;
        }
        let last_key = page
          .item_li
          .last()
          .expect("truncated page has at least one item")
          .key
          .as_str();
        assert_eq!(
          page.next_cursor.as_ref().map(|c| c.as_str()),
          Some(last_key)
        );
        cursor = page.next_cursor;
      }
      assert_eq!(collected, expected, "page_size={page_size}");
    }
  }));
}

#[test]
fn small_object_limit_and_stream_cancel_leave_zero_write() {
  block_on(Box::pin(async {
    let store = MemObjStore::new();
    let big_key = ObjKey::parse("big/unary").unwrap();
    let oversized = vec![0xAB_u8; MAX_SMALL_OBJ_BYTE + 1];
    assert!(matches!(
      store.put(&big_key, &oversized, PutCond::overwrite()).await,
      Err(ObjErr::PayloadTooLarge { .. })
    ));
    assert!(matches!(store.head(&big_key).await, Err(ObjErr::NotFound)));

    // Streaming upload cancelled mid-flight leaves no committed object.
    let cancel_key = ObjKey::parse("stream/cancelled").unwrap();
    let step = Cell::new(0_u8);
    let init = StreamPutInit::new(cancel_key.clone(), PutCond::if_absent());
    let res = store
      .put_stream(init, || {
        let s = step.get();
        step.set(s + 1);
        async move {
          match s {
            0 => Ok(Some(vec![1_u8; 64])),
            1 => Err(ObjErr::Cancelled),
            _ => Ok(None),
          }
        }
      })
      .await;
    assert!(matches!(res, Err(ObjErr::Cancelled)));
    assert!(matches!(
      store.head(&cancel_key).await,
      Err(ObjErr::NotFound)
    ));

    // Invalid window > MAX_INFLIGHT_CHUNKS rejected.
    let bad_init = StreamPutInit {
      key: cancel_key.clone(),
      cond: PutCond::overwrite(),
      chunk_byte: 1024,
      max_inflight: MAX_INFLIGHT_CHUNKS + 1,
      checksum_alg: ChecksumAlg::Crc32c,
    };
    assert!(matches!(
      store.put_stream(bad_init, || async { Ok(None) }).await,
      Err(ObjErr::InvalidArg(_))
    ));

    // Successful stream upload + ranged stream download roundtrip.
    let ok_key = ObjKey::parse("stream/ok").unwrap();
    let mut parts = vec![vec![b'a'; 1024], vec![b'b'; 1024], vec![b'c'; 512]].into_iter();
    let meta = store
      .put_stream(
        StreamPutInit {
          key: ok_key.clone(),
          cond: PutCond::if_absent(),
          chunk_byte: 1024,
          max_inflight: 4,
          checksum_alg: ChecksumAlg::Crc32c,
        },
        || {
          let next = parts.next();
          async move { Ok(next) }
        },
      )
      .await
      .unwrap();
    assert_eq!(meta.size_byte, 2560);

    let mut got = Vec::new();
    let total = store
      .get_stream(
        StreamGetReq {
          key: ok_key,
          range: Some(RangeSpec { off: 1020, len: 12 }),
          chunk_byte: 5,
          max_inflight: 4,
        },
        |chunk| {
          got.extend_from_slice(&chunk);
          async { Ok(()) }
        },
      )
      .await
      .unwrap();
    assert_eq!(total, 12);
    assert_eq!(got, b"aaaabbbbbbbb");
  }));
}

#[test]
fn mem_vol_store_conformance_grow_discard_and_crash_durability() {
  block_on(Box::pin(async {
    let vol = MemVolStore::new(64 * 1024, 4096).unwrap();
    assert_eq!(vol.vol_kind(), VolKind::Mem);
    assert_eq!(vol.align_byte(), 4096);
    assert_eq!(vol.capacity_byte(), 64 * 1024);

    vol_conformance::verify_vol_store(&vol).await.unwrap();
    assert_eq!(vol.discard_li(), vec![(4096, 4096)]);

    let v_grow = vol.clone();
    vol_conformance::verify_vol_grow(&vol, |new_cap| {
      let v = v_grow.clone();
      async move { v.grow_to(new_cap) }
    })
    .await
    .unwrap();

    // Unflushed writes are lost on simulated crash while flushed writes survive.
    let durable_buf = vec![0x11_u8; 4096];
    let volatile_buf = vec![0x99_u8; 4096];
    vol.write_at(12288, &durable_buf).await.unwrap();
    vol.flush().await.unwrap();
    vol.write_at(16384, &volatile_buf).await.unwrap();
    assert!(vol.is_dirty());
    vol.simulate_crash();
    assert!(!vol.is_dirty());

    let mut check = vec![0_u8; 4096];
    vol.read_at(12288, &mut check).await.unwrap();
    assert_eq!(check, durable_buf);
    vol.read_at(16384, &mut check).await.unwrap();
    assert!(check.iter().all(|b| *b == 0));

    // Discard without flush leaves durable intact and revives on crash; after flush zeroes persist.
    vol.discard(12288, 4096).await.unwrap();
    assert!(vol.is_dirty());
    assert_eq!(vol.read_durable(12288, 4096).unwrap(), durable_buf);
    vol.simulate_crash();
    assert!(!vol.is_dirty());
    vol.read_at(12288, &mut check).await.unwrap();
    assert_eq!(check, durable_buf);

    vol.discard(12288, 4096).await.unwrap();
    assert!(vol.is_dirty());
    vol.flush().await.unwrap();
    assert!(!vol.is_dirty());
    assert!(
      vol
        .read_durable(12288, 4096)
        .unwrap()
        .iter()
        .all(|b| *b == 0)
    );
    vol.simulate_crash();
    vol.read_at(12288, &mut check).await.unwrap();
    assert!(check.iter().all(|b| *b == 0));
  }));
}

#[test]
fn rl3_04_get_stream_isolates_snapshot_across_concurrent_delete() {
  block_on(Box::pin(async {
    let store = MemObjStore::new();
    let key = ObjKey::parse("snap/delete-during-stream").unwrap();
    let payload = b"alpha-beta-gamma-delta-epsilon".to_vec();
    store.put(&key, &payload, PutCond::default()).await.unwrap();

    let mut received = Vec::new();
    let mut first = true;
    let total = store
      .get_stream(
        StreamGetReq {
          key: key.clone(),
          range: None,
          chunk_byte: 8,
          max_inflight: 2,
        },
        |chunk| {
          received.extend_from_slice(&chunk);
          let del_now = first;
          first = false;
          let st = store.clone();
          let k = key.clone();
          async move {
            if del_now {
              assert!(st.delete(&k, DeleteCond::any()).await.unwrap());
            }
            Ok(())
          }
        },
      )
      .await
      .unwrap();
    assert_eq!(total as usize, payload.len());
    assert_eq!(received, payload);
    assert!(matches!(store.get(&key).await, Err(ObjErr::NotFound)));
  }));
}
