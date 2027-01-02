//! Read-only inspection of real replica slots before rebuilding a quorum.

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{INLINE_META_MAX, ReplicaProbe, WriteVer, probe_replica};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjResult, ObjStore, PutCond};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;

use super::common::{AsyncGate, HookReplica, WriterHooks, cancel_on_gate_entered, make_writer};

const KEY: &str = "sys/node/pool_layout";
const DATA: &[u8] = b"persisted-layout";

async fn inspect(
  store: &MemObjStore,
  key: &ObjKey,
  fail_get_prefix: Option<&'static str>,
) -> ObjResult<ReplicaProbe> {
  let req = ListPageReq::prefix("", 16);
  let before = store.list_page(&req).await.unwrap();
  assert!(!before.truncated);
  let mut hooks = WriterHooks::none();
  hooks.fail_get_prefix = fail_get_prefix;
  let replica = HookReplica {
    rep_idx: 0,
    inner: store.clone(),
    hooks,
  };
  let result = probe_replica(&replica, key).await;
  assert_eq!(store.list_page(&req).await.unwrap(), before);
  result
}

#[hio::test]
async fn reads_only_the_local_commit_and_propagates_get_errors() {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let wal = make_writer(&backing, WriterHooks::none(), 71);
  assert!(wal.set_online("r2", false));
  let key = ObjKey::parse(KEY).unwrap();
  let cond = PutCond::overwrite().with_fence("pool", Epoch(9));
  wal.put(&key, b"old", cond.clone()).await.unwrap();
  wal.put(&key, DATA, cond).await.unwrap();

  let expected = ReplicaProbe::Committed {
    ver: WriteVer {
      epoch: Epoch(9),
      seq: 2,
      writer_id: 71,
      attempt_seq: 1,
    },
    data: DATA.to_vec(),
  };
  for store in &backing[..2] {
    assert_eq!(inspect(store, &key, None).await.unwrap(), expected);
  }
  assert_eq!(
    inspect(&backing[2], &key, None).await.unwrap(),
    ReplicaProbe::Empty
  );
  assert!(matches!(
    inspect(&backing[0], &key, Some("m/")).await,
    Err(ObjErr::Cancelled)
  ));
  assert!(wal.delete(&key, DeleteCond::any()).await.unwrap());
  assert_eq!(
    inspect(&backing[0], &key, None).await.unwrap(),
    ReplicaProbe::Unresolved
  );

  // External (> INLINE_META_MAX) payload reads both m/ and d/ and propagates get errors from each.
  let ext_key = ObjKey::parse("sys/node/pool_layout_ext").unwrap();
  let ext_data = vec![0x42_u8; INLINE_META_MAX + 1];
  wal
    .put(&ext_key, &ext_data, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(
    inspect(&backing[0], &ext_key, None).await.unwrap(),
    ReplicaProbe::Committed {
      ver: WriteVer {
        epoch: Epoch(0),
        seq: 1,
        writer_id: 71,
        attempt_seq: 3,
      },
      data: ext_data,
    }
  );
  assert_eq!(
    inspect(&backing[2], &ext_key, None).await.unwrap(),
    ReplicaProbe::Empty
  );
  for prefix in ["m/", "d/"] {
    assert!(matches!(
      inspect(&backing[0], &ext_key, Some(prefix)).await,
      Err(ObjErr::Cancelled)
    ));
  }
}

#[hio::test]
async fn interrupted_prepare_with_or_without_an_old_commit_cannot_vote() {
  let key = ObjKey::parse(KEY).unwrap();
  for existing in [false, true] {
    let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
    if existing {
      let seed = make_writer(&backing, WriterHooks::none(), 71);
      assert!(seed.set_online("r2", false));
      seed.put(&key, b"old", PutCond::if_absent()).await.unwrap();
    }
    let gate = AsyncGate::closed();
    let mut hooks = WriterHooks::none();
    hooks.hold_commit_gate = Some(gate.clone());
    let wal = make_writer(&backing, hooks, 72);
    assert!(wal.set_online("r2", false));
    cancel_on_gate_entered(wal.put(&key, DATA, PutCond::overwrite()), &gate).await;
    assert!(gate.is_entered());
    for store in &backing[..2] {
      assert_eq!(
        inspect(store, &key, None).await.unwrap(),
        ReplicaProbe::Unresolved
      );
    }
  }
}

#[hio::test]
async fn bad_slot_and_missing_or_inconsistent_payload_never_look_empty() {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let wal = make_writer(&backing, WriterHooks::none(), 71);
  assert!(wal.set_online("r2", false));
  let key = ObjKey::parse(KEY).unwrap();
  let ext_data = vec![0x42_u8; INLINE_META_MAX + 1];
  wal
    .put(&key, &ext_data, PutCond::if_absent())
    .await
    .unwrap();
  let store = &backing[0];
  let page = store
    .list_page(&ListPageReq::prefix("d/", 2))
    .await
    .unwrap();
  assert_eq!(page.item_li.len(), 1);
  let blob = &page.item_li[0].key;
  let mkey = ObjKey::parse(&format!("m/{KEY}")).unwrap();
  let mut slot = store.get(&mkey).await.unwrap().data;

  // Change only the unary ETag in the WRS2 slot entry, updating entry_crc32c so CRC remains valid.
  const ETAG_OFFSET: usize = 16 + 5 * size_of::<u64>();
  slot[ETAG_OFFSET] ^= 1;
  let new_entry_crc = crc32c(&slot[16..16 + 76]);
  slot[16 + 76..16 + 80].copy_from_slice(&new_entry_crc.to_le_bytes());
  store.put(&mkey, &slot, PutCond::overwrite()).await.unwrap();
  assert!(matches!(
    inspect(store, &key, None).await,
    Err(ObjErr::Protocol(_))
  ));
  slot[ETAG_OFFSET] ^= 1;
  let restored_entry_crc = crc32c(&slot[16..16 + 76]);
  slot[16 + 76..16 + 80].copy_from_slice(&restored_entry_crc.to_le_bytes());
  store.put(&mkey, &slot, PutCond::overwrite()).await.unwrap();
  let mut bad = ext_data.clone();
  bad[0] ^= 1;
  store.put(blob, &bad, PutCond::overwrite()).await.unwrap();
  assert!(matches!(
    inspect(store, &key, None).await,
    Err(ObjErr::Corrupt { .. })
  ));
  store
    .put(blob, b"short", PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    inspect(store, &key, None).await,
    Err(ObjErr::Protocol(_))
  ));
  assert!(store.delete(blob, DeleteCond::any()).await.unwrap());
  assert_eq!(
    inspect(store, &key, None).await.unwrap(),
    ReplicaProbe::Unresolved
  );
  let mut empty_wrs2 = [0_u8; 16];
  empty_wrs2[0..4].copy_from_slice(b"WRS2");
  empty_wrs2[4..6].copy_from_slice(&2_u16.to_le_bytes());
  let empty_crc = crc32c(&empty_wrs2[..12]);
  empty_wrs2[12..16].copy_from_slice(&empty_crc.to_le_bytes());
  store
    .put(&mkey, &empty_wrs2, PutCond::overwrite())
    .await
    .unwrap();
  assert_eq!(
    inspect(store, &key, None).await.unwrap(),
    ReplicaProbe::Unresolved
  );
  store
    .put(&mkey, &slot[..1], PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    inspect(store, &key, None).await,
    Err(ObjErr::Corrupt { .. })
  ));

  // Verify inline slot payload corruption and ETag tamper are also detected.
  let inline_key = ObjKey::parse("sys/node/pool_layout_inline").unwrap();
  wal
    .put(&inline_key, DATA, PutCond::if_absent())
    .await
    .unwrap();
  let inline_mkey = ObjKey::parse("m/sys/node/pool_layout_inline").unwrap();
  let mut inline_slot = store.get(&inline_mkey).await.unwrap().data;
  inline_slot[ETAG_OFFSET] ^= 1;
  let new_inline_crc = crc32c(&inline_slot[16..16 + 76]);
  inline_slot[16 + 76..16 + 80].copy_from_slice(&new_inline_crc.to_le_bytes());
  store
    .put(&inline_mkey, &inline_slot, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    inspect(store, &inline_key, None).await,
    Err(ObjErr::Protocol(_))
  ));
  inline_slot[ETAG_OFFSET] ^= 1;
  let restored_inline_crc = crc32c(&inline_slot[16..16 + 76]);
  inline_slot[16 + 76..16 + 80].copy_from_slice(&restored_inline_crc.to_le_bytes());
  let last = inline_slot.len() - 1;
  inline_slot[last] ^= 1;
  store
    .put(&inline_mkey, &inline_slot, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    inspect(store, &inline_key, None).await,
    Err(ObjErr::Corrupt { .. })
  ));
}
