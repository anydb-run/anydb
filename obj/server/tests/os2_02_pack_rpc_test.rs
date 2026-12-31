//! OS2_02 RPC forwarding tests for `PeerObjClient`, `SlotStore`, and `ObjRpcHandler`
//! across `Target::Local`, `Target::Remote` (`POOL_DRIVE_ID`), `> 4 MiB` streamed batches,
//! and mutation idempotency.

mod support;

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{
  CompactVolumeArgs, IDEM_DONE_OK, ObjRpcServer, POOL_DRIVE_ID, PeerObjClient, PoolSlotHandle,
};
use anydb_spi_obj::{
  Checksum, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PackSealResult, PackWriteItem, PackedNeedleRef, PutCond,
  PutMatch, RangeSpec, StreamClass, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use support::bulk_peer;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone)]
struct StoredPack {
  pack_id: u64,
  version: u64,
  needles: Vec<(PackedNeedleRef, Vec<u8>)>,
}

#[derive(Clone)]
struct PackMemStore {
  inner: MemObjStore,
  packs: Rc<RefCell<BTreeMap<String, StoredPack>>>,
  next_ver: Rc<Cell<u64>>,
  put_batch_cnt: Rc<Cell<u64>>,
  compact_cnt: Rc<Cell<u64>>,
}

impl PackMemStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      packs: Rc::new(RefCell::new(BTreeMap::new())),
      next_ver: Rc::new(Cell::new(1)),
      put_batch_cnt: Rc::new(Cell::new(0)),
      compact_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn alloc_ver(&self) -> u64 {
    let v = self.next_ver.get();
    self.next_ver.set(v + 1);
    v
  }

  fn make_meta(key: &ObjKey, size_byte: u64, ver: u64) -> ObjMeta {
    ObjMeta {
      key: key.clone(),
      size_byte,
      etag: ver ^ 0x55aa_1234,
      checksum: Checksum::crc32c(&size_byte.to_le_bytes()),
      epoch: Epoch(1),
      version: ver,
      codec: CodecKind::Raw,
      high_entropy_hint: false,
      stream_class: StreamClass::Fresh,
    }
  }
}

impl ObjStore for PackMemStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn put_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    self.put_batch_cnt.set(self.put_batch_cnt.get() + 1);
    let mut packs = self.packs.borrow_mut();
    if matches!(cond.match_cond, PutMatch::IfAbsent) && packs.contains_key(pack_key.as_str()) {
      return Err(ObjErr::AlreadyExists);
    }
    let mut off = 64_u64;
    let mut live_bytes = 0_u64;
    let mut needles = Vec::with_capacity(items.len());
    let mut stored = Vec::with_capacity(items.len());
    for it in items {
      let len = u32::try_from(it.data.len())
        .map_err(|_| ObjErr::InvalidArg("needle length overflow".into()))?;
      let nref = PackedNeedleRef {
        blob_id: it.blob_id,
        pack_id,
        offset: off,
        len,
      };
      off = off.saturating_add(u64::from(len) + 32);
      live_bytes = live_bytes.saturating_add(u64::from(len));
      needles.push(nref);
      stored.push((nref, it.data.to_vec()));
    }
    let ver = self.alloc_ver();
    packs.insert(
      pack_key.as_str().to_owned(),
      StoredPack {
        pack_id,
        version: ver,
        needles: stored,
      },
    );
    Ok(PackSealResult {
      meta: Self::make_meta(pack_key, off, ver),
      pack_id,
      live_bytes,
      needles,
    })
  }

  async fn get_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    let packs = self.packs.borrow();
    let pack = packs.get(pack_key.as_str()).ok_or(ObjErr::NotFound)?;
    if pack.pack_id != needle.pack_id {
      return Err(ObjErr::Corrupt {
        expected: 1,
        actual: 0,
      });
    }
    for (nref, data) in &pack.needles {
      if *nref == needle {
        return Ok(data.clone());
      }
    }
    Err(ObjErr::NotFound)
  }

  async fn range_read_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let data = self.get_packed_needle_at(pack_key, needle).await?;
    let (start, end) = range.resolve(data.len() as u64)?;
    Ok(data[start as usize..end as usize].to_vec())
  }

  async fn compact_packed_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    self.compact_cnt.set(self.compact_cnt.get() + 1);
    let kept: Vec<(u64, Vec<u8>)> = {
      let packs = self.packs.borrow();
      let old = packs.get(old_pack_key.as_str()).ok_or(ObjErr::NotFound)?;
      if let PutMatch::IfVersion(exp) = cond.match_cond
        && old.version != exp
      {
        return Err(ObjErr::VersionConflict {
          expected: exp,
          actual: old.version,
        });
      }
      let mut out = Vec::with_capacity(live_blob_ids.len());
      for &id in live_blob_ids {
        let (_, payload) = old
          .needles
          .iter()
          .find(|(nref, _)| nref.blob_id == id)
          .ok_or(ObjErr::NotFound)?;
        out.push((id, payload.clone()));
      }
      out
    };
    let sealed = if kept.is_empty() {
      None
    } else {
      let refs: Vec<PackWriteItem<'_>> = kept
        .iter()
        .map(|(id, buf)| PackWriteItem {
          blob_id: *id,
          data: buf.as_slice(),
        })
        .collect();
      Some(
        self
          .put_packed_batch(new_pack_key, new_pack_id, &refs, PutCond::overwrite())
          .await?,
      )
    };
    self.packs.borrow_mut().remove(old_pack_key.as_str());
    Ok(sealed)
  }
}

impl ObjStreamStore for PackMemStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

fn make_payload(seed: u8, len: usize) -> Vec<u8> {
  (0..len)
    .map(|i| seed.wrapping_add((i % 251) as u8).wrapping_mul(17))
    .collect()
}

#[hio::test]
async fn os2_02_local_short_circuit_pack_roundtrip() {
  let store = PackMemStore::new();
  let client: PeerObjClient<PlatDriver, PackMemStore> = PeerObjClient::local(store);
  let p1 = make_payload(3, 32 * 1024);
  let p2 = make_payload(9, 48 * 1024);
  let pack_key = ObjKey::parse("os2/local/pack-1").unwrap();
  let sealed = client
    .put_packed_batch(
      &pack_key,
      11,
      &[
        PackWriteItem {
          blob_id: 1,
          data: &p1,
        },
        PackWriteItem {
          blob_id: 2,
          data: &p2,
        },
      ],
      PutCond::if_absent(),
    )
    .await
    .unwrap();
  assert_eq!(sealed.needles.len(), 2);
  assert_eq!(
    client
      .get_packed_needle_at(&pack_key, sealed.needles[0])
      .await
      .unwrap(),
    p1
  );
  assert_eq!(
    client
      .range_read_packed_needle_at(
        &pack_key,
        sealed.needles[1],
        RangeSpec { off: 128, len: 512 }
      )
      .await
      .unwrap(),
    p2[128..640].to_vec()
  );

  let next_key = ObjKey::parse("os2/local/pack-2").unwrap();
  let compacted = client
    .compact_packed_volume(&pack_key, &next_key, 12, &[2], PutCond::overwrite())
    .await
    .unwrap()
    .expect("surviving needle compacted");
  assert_eq!(compacted.needles.len(), 1);
  assert_eq!(
    client
      .get_packed_needle_at(&next_key, compacted.needles[0])
      .await
      .unwrap(),
    p2
  );
  assert_eq!(client.remote_rpc_cnt(), 0);
  assert_eq!(client.short_circuit_cnt(), 5);
}

#[hio::test]
async fn os2_02_remote_pool_pack_unary_stream_and_idem() {
  let pool_store = PackMemStore::new();
  let put_batch_cnt = Rc::clone(&pool_store.put_batch_cnt);
  let compact_cnt = Rc::clone(&pool_store.compact_cnt);
  let pool_handle = PoolSlotHandle::new();
  pool_handle.set_pool(pool_store);

  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = srv_ep.local_addr().unwrap();
  let srv = ObjRpcServer::new_multi_with_pool_handle(
    srv_ep,
    vec![(PackMemStore::new(), [1_u8; 16])],
    pool_handle,
  )
  .unwrap();
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let remote: PeerObjClient<PlatDriver> = bulk_peer(conn, POOL_DRIVE_ID, Duration::from_secs(5));

  // 1) Unary put_packed_batch (<= 4 MiB) + idem deduplication.
  let a = make_payload(1, 32 * 1024);
  let b = make_payload(2, 64 * 1024);
  let key1 = ObjKey::parse("os2/remote/pack-1").unwrap();
  let unary_idem = 0xfeed_beef_0001;
  let sealed1 = remote
    .put_packed_batch_with_idem(
      &key1,
      101,
      &[
        PackWriteItem {
          blob_id: 10,
          data: &a,
        },
        PackWriteItem {
          blob_id: 20,
          data: &b,
        },
      ],
      PutCond::if_absent(),
      unary_idem,
    )
    .await
    .unwrap();
  let sealed1_dup = remote
    .put_packed_batch_with_idem(
      &key1,
      101,
      &[
        PackWriteItem {
          blob_id: 10,
          data: &a,
        },
        PackWriteItem {
          blob_id: 20,
          data: &b,
        },
      ],
      PutCond::if_absent(),
      unary_idem,
    )
    .await
    .unwrap();
  assert_eq!(sealed1, sealed1_dup);
  assert_eq!(put_batch_cnt.get(), 1);
  assert_eq!(
    remote.query_idem(unary_idem).await.unwrap().state,
    IDEM_DONE_OK
  );

  // 2) Remote 1-hop needle read & sub-range needle read.
  assert_eq!(
    remote
      .get_packed_needle_at(&key1, sealed1.needles[0])
      .await
      .unwrap(),
    a
  );
  assert_eq!(
    remote
      .range_read_packed_needle_at(
        &key1,
        sealed1.needles[1],
        RangeSpec {
          off: 1000,
          len: 2048
        }
      )
      .await
      .unwrap(),
    b[1000..3048].to_vec()
  );

  // 3) Streamed put_packed_batch (> 4 MiB total payload) + stream idem deduplication.
  let big_bufs: Vec<Vec<u8>> = (0..5_u8)
    .map(|i| make_payload(50 + i, 1024 * 1024))
    .collect();
  let big_items: Vec<PackWriteItem<'_>> = big_bufs
    .iter()
    .enumerate()
    .map(|(i, buf)| PackWriteItem {
      blob_id: 100 + i as u64,
      data: buf.as_slice(),
    })
    .collect();
  let big_key = ObjKey::parse("os2/remote/pack-big").unwrap();
  let stream_idem = 0xfeed_beef_0002;
  let big_sealed = remote
    .put_packed_batch_with_idem(&big_key, 202, &big_items, PutCond::if_absent(), stream_idem)
    .await
    .unwrap();
  let big_sealed_dup = remote
    .put_packed_batch_with_idem(&big_key, 202, &big_items, PutCond::if_absent(), stream_idem)
    .await
    .unwrap();
  assert_eq!(big_sealed, big_sealed_dup);
  assert_eq!(put_batch_cnt.get(), 2);
  assert_eq!(big_sealed.needles.len(), 5);
  assert_eq!(
    remote
      .get_packed_needle_at(&big_key, big_sealed.needles[4])
      .await
      .unwrap(),
    big_bufs[4]
  );
  assert_eq!(
    remote
      .range_read_packed_needle_at(
        &big_key,
        big_sealed.needles[2],
        RangeSpec {
          off: 512 * 1024,
          len: 4096,
        },
      )
      .await
      .unwrap(),
    big_bufs[2][512 * 1024..512 * 1024 + 4096].to_vec()
  );

  // 4) Remote compaction + idem deduplication + empty-pack retirement.
  let key2 = ObjKey::parse("os2/remote/pack-2").unwrap();
  let compact_idem = 0xfeed_beef_0003;
  let compacted = remote
    .compact_packed_volume_with_idem(CompactVolumeArgs {
      old_pack_key: &key1,
      new_pack_key: &key2,
      new_pack_id: 303,
      live_blob_ids: &[20],
      cond: PutCond::overwrite(),
      idem_key: compact_idem,
    })
    .await
    .unwrap()
    .expect("surviving needle remains");
  let compacted_dup = remote
    .compact_packed_volume_with_idem(CompactVolumeArgs {
      old_pack_key: &key1,
      new_pack_key: &key2,
      new_pack_id: 303,
      live_blob_ids: &[20],
      cond: PutCond::overwrite(),
      idem_key: compact_idem,
    })
    .await
    .unwrap()
    .expect("cached compact outcome");
  assert_eq!(compacted, compacted_dup);
  assert_eq!(compact_cnt.get(), 1);
  assert_eq!(
    remote
      .get_packed_needle_at(&key2, compacted.needles[0])
      .await
      .unwrap(),
    b
  );
  assert!(matches!(
    remote.get_packed_needle_at(&key1, sealed1.needles[0]).await,
    Err(ObjErr::NotFound)
  ));

  let empty_key = ObjKey::parse("os2/remote/pack-empty").unwrap();
  assert!(
    remote
      .compact_packed_volume(&key2, &empty_key, 304, &[], PutCond::overwrite())
      .await
      .unwrap()
      .is_none()
  );
  assert!(matches!(
    remote
      .get_packed_needle_at(&key2, compacted.needles[0])
      .await,
    Err(ObjErr::NotFound)
  ));
}
