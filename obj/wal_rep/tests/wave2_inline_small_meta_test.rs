//! Wave 2 integration tests: inline small metadata in `WalRepStore` `m/` slots,
//! exact 1/3 put/get I/O reduction, >4 KiB external fallback, and legacy `bkey` compatibility.

use core::{error::Error, future::Future, str::from_utf8};
use std::{cell::Cell, rc::Rc, time::Duration};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{
  INLINE_META_MAX, ReplicaNode, ReplicaProbe, WalGcCfg, WalRepStore, WriteVer, probe_replica,
};
use anydb_spi_obj::{
  Checksum, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, ReadPage, ReadPageReq, StreamClass,
  StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;
use ihash::{hash64, hash128};

type TestResult = Result<(), Box<dyn Error>>;

const B64_ORD: &[u8; 64] = b"-0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz";

#[derive(Clone, Default)]
struct CountingReplica {
  inner: MemObjStore,
  m_put_cnt: Rc<Cell<usize>>,
  d_put_cnt: Rc<Cell<usize>>,
  m_get_cnt: Rc<Cell<usize>>,
  d_get_cnt: Rc<Cell<usize>>,
  d_range_cnt: Rc<Cell<usize>>,
  d_stream_get_cnt: Rc<Cell<usize>>,
  batch_keylist_cnt: Rc<Cell<usize>>,
  d_del_cnt: Rc<Cell<usize>>,
}

impl CountingReplica {
  fn reset_counts(&self) {
    self.m_put_cnt.set(0);
    self.d_put_cnt.set(0);
    self.m_get_cnt.set(0);
    self.d_get_cnt.set(0);
    self.d_range_cnt.set(0);
    self.d_stream_get_cnt.set(0);
    self.batch_keylist_cnt.set(0);
    self.d_del_cnt.set(0);
  }
}

impl ObjStore for CountingReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("m/") {
      self.m_put_cnt.set(self.m_put_cnt.get() + 1);
    } else if key.as_str().starts_with("d/") {
      self.d_put_cnt.set(self.d_put_cnt.get() + 1);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().starts_with("m/") {
      self.m_get_cnt.set(self.m_get_cnt.get() + 1);
    } else if key.as_str().starts_with("d/") {
      self.d_get_cnt.set(self.d_get_cnt.get() + 1);
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().starts_with("d/") {
      self.d_range_cnt.set(self.d_range_cnt.get() + 1);
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    if key.as_str().starts_with("d/") {
      self.d_del_cnt.set(self.d_del_cnt.get() + 1);
    }
    self.inner.delete(key, cond).await
  }

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    if matches!(req, ReadPageReq::KeyList(_)) {
      self.batch_keylist_cnt.set(self.batch_keylist_cnt.get() + 1);
    }
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for CountingReplica {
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
    if req.key.as_str().starts_with("d/") {
      self.d_stream_get_cnt.set(self.d_stream_get_cnt.get() + 1);
    }
    self.inner.get_stream(req, on_chunk).await
  }
}

fn make_group(writer_id: u64) -> (WalRepStore<CountingReplica>, [CountingReplica; 3]) {
  let reps = [
    CountingReplica::default(),
    CountingReplica::default(),
    CountingReplica::default(),
  ];
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  (WalRepStore::with_writer_id(nodes, writer_id).unwrap(), reps)
}

fn make_wal_for(reps: &[CountingReplica; 3], writer_id: u64) -> WalRepStore<CountingReplica> {
  let nodes = reps
    .iter()
    .enumerate()
    .map(|(i, s)| ReplicaNode::new(format!("r{i}"), s.clone()))
    .collect();
  WalRepStore::with_writer_id(nodes, writer_id).unwrap()
}

fn reset_all(reps: &[CountingReplica; 3]) {
  for r in reps {
    r.reset_counts();
  }
}

fn sum_counts(reps: &[CountingReplica; 3], f: impl Fn(&CountingReplica) -> usize) -> usize {
  reps.iter().map(f).sum()
}

fn push_ord_u64(v: u64, dst: &mut Vec<u8>) {
  if v <= 240 {
    dst.push(v as u8);
  } else if v <= 2288 {
    let d = v - 241;
    dst.push(241 + (d >> 8) as u8);
    dst.push((d & 0xFF) as u8);
  } else if v <= 67_824 {
    let d = v - 2289;
    dst.push(249);
    dst.push((d >> 8) as u8);
    dst.push((d & 0xFF) as u8);
  } else {
    let len = (64_usize.saturating_sub(v.leading_zeros() as usize)).div_ceil(8);
    dst.push(247 + len as u8);
    let be = v.to_be_bytes();
    dst.extend_from_slice(&be[8 - len..]);
  }
}

fn encode_legacy_blob_key(logical_key: &ObjKey, ver: WriteVer) -> ObjResult<ObjKey> {
  let mut raw = Vec::new();
  push_ord_u64(ver.epoch.0, &mut raw);
  push_ord_u64(ver.seq, &mut raw);
  push_ord_u64(ver.writer_id, &mut raw);
  push_ord_u64(ver.attempt_seq, &mut raw);

  let mut tok = Vec::with_capacity(raw.len().div_ceil(3) * 4);
  let (chunks, rem) = raw.as_chunks::<3>();
  for &[b0, b1, b2] in chunks {
    tok.push(B64_ORD[usize::from(b0 >> 2)]);
    tok.push(B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))]);
    tok.push(B64_ORD[usize::from(((b1 & 0x0F) << 2) | (b2 >> 6))]);
    tok.push(B64_ORD[usize::from(b2 & 0x3F)]);
  }
  match *rem {
    [b0] => {
      tok.push(B64_ORD[usize::from(b0 >> 2)]);
      tok.push(B64_ORD[usize::from((b0 & 0x03) << 4)]);
    }
    [b0, b1] => {
      tok.push(B64_ORD[usize::from(b0 >> 2)]);
      tok.push(B64_ORD[usize::from(((b0 & 0x03) << 4) | (b1 >> 4))]);
      tok.push(B64_ORD[usize::from((b1 & 0x0F) << 2)]);
    }
    _ => {}
  }
  let tok_str = from_utf8(&tok).unwrap();
  ObjKey::parse(&format!("d/{tok_str}/{}", logical_key.as_str()))
}

fn encode_legacy_external_slot(ver: WriteVer, data: &[u8], codec: CodecKind) -> Vec<u8> {
  let checksum = Checksum::crc32c(data);
  let etag = hash64(data) ^ ver.seq;
  let flags = (codec.tag() & 0x03)
    | ((StreamClass::Fresh.tag() & 0x03) << 2)
    | ((checksum.alg.tag() & 0x03) << 6);

  let mut hdr = [0_u8; 16];
  hdr[0..4].copy_from_slice(b"WRS2");
  hdr[4..6].copy_from_slice(&2_u16.to_le_bytes());
  hdr[6] = 0x01; // FLAG_COMMITTED only (no inline bit).
  let hdr_crc = crc32c(&hdr[..12]);
  hdr[12..16].copy_from_slice(&hdr_crc.to_le_bytes());

  let mut seed = [0_u8; 20];
  seed[0..8].copy_from_slice(&etag.to_le_bytes());
  seed[8..16].copy_from_slice(&(data.len() as u64).to_le_bytes());
  seed[16..20].copy_from_slice(&checksum.value.to_le_bytes());
  let digest = hash128(&seed).to_le_bytes();

  let mut entry = [0_u8; 80];
  entry[0..8].copy_from_slice(&ver.epoch.0.to_le_bytes());
  entry[8..16].copy_from_slice(&ver.seq.to_le_bytes());
  entry[16..24].copy_from_slice(&ver.writer_id.to_le_bytes());
  entry[24..32].copy_from_slice(&ver.attempt_seq.to_le_bytes());
  entry[32..40].copy_from_slice(&(data.len() as u64).to_le_bytes());
  entry[40..48].copy_from_slice(&etag.to_le_bytes());
  entry[48..64].copy_from_slice(&digest);
  entry[64..68].copy_from_slice(&checksum.value.to_le_bytes());
  entry[68] = flags;
  entry[69] = 1; // DIGEST_ALG_IHASH128
  let entry_crc = crc32c(&entry[..76]);
  entry[76..80].copy_from_slice(&entry_crc.to_le_bytes());

  let mut out = Vec::with_capacity(96);
  out.extend_from_slice(&hdr);
  out.extend_from_slice(&entry);
  out
}

#[hio::test]
async fn wave2_small_inline_roundtrip_and_exact_one_third_io_reduction() -> TestResult {
  assert_eq!(INLINE_META_MAX, 4096);
  let (wal, reps) = make_group(11);

  let sizes = [0_usize, 56, 512, INLINE_META_MAX];
  for (idx, &sz) in sizes.iter().enumerate() {
    let key = ObjKey::parse(&format!("w2/inline/s-{sz}"))?;
    let payload: Vec<u8> = (0..sz).map(|i| ((i * 31 + idx) & 0xff) as u8).collect();

    // 1. Put on 2-of-3 quorum (r2 offline so put count across replicas is deterministic).
    assert!(wal.set_online("r2", false));
    reset_all(&reps);
    let cond = PutCond::if_absent()
      .with_codec(CodecKind::Lz4Fast)
      .with_stream_class(StreamClass::Journal);
    let meta = wal.put(&key, &payload, cond).await?;
    assert_eq!(meta.size_byte, sz as u64);
    assert_eq!(meta.checksum, Checksum::crc32c(&payload));
    assert_eq!(meta.codec, CodecKind::Lz4Fast);
    assert_eq!(meta.stream_class, StreamClass::Journal);

    // Exact 1/3 write reduction: 2 puts per quorum replica (prepare + commit), 0 d/ puts.
    assert_eq!(sum_counts(&reps, |r| r.d_put_cnt.get()), 0);
    assert_eq!(sum_counts(&reps, |r| r.m_put_cnt.get()), 4);
    assert!(wal.set_online("r2", true));

    // Confirm no d/ blobs exist on any backing store.
    for rep in &reps {
      let d_page = rep.inner.list_page(&ListPageReq::prefix("d/", 64)).await?;
      assert!(d_page.item_li.is_empty());
    }

    // 2. Get on healthy quorum (r0, r1) issues 2 m/ gets and 0 d/ gets (1/3 read reduction).
    assert!(wal.set_online("r2", false));
    reset_all(&reps);
    let got = wal.get(&key).await?;
    assert_eq!(got.meta, meta);
    assert_eq!(got.data, payload);
    assert_eq!(sum_counts(&reps, |r| r.d_get_cnt.get()), 0);
    assert_eq!(sum_counts(&reps, |r| r.m_get_cnt.get()), 2);

    // 3. Head, range_read, get_stream, and probe_replica all work with zero d/ accesses.
    reset_all(&reps);
    assert_eq!(wal.head(&key).await?, meta);
    if sz >= 16 {
      let sub = wal.range_read(&key, RangeSpec { off: 4, len: 12 }).await?;
      assert_eq!(sub, &payload[4..16]);
    }
    let mut streamed = Vec::new();
    let streamed_n = wal
      .get_stream(StreamGetReq::new(key.clone()), |chunk| {
        streamed.extend_from_slice(&chunk);
        async { Ok(()) }
      })
      .await?;
    assert_eq!(streamed_n, sz as u64);
    assert_eq!(streamed, payload);
    assert_eq!(sum_counts(&reps, |r| r.d_get_cnt.get()), 0);
    assert_eq!(sum_counts(&reps, |r| r.d_range_cnt.get()), 0);
    assert_eq!(sum_counts(&reps, |r| r.d_stream_get_cnt.get()), 0);

    // Each iteration executes 3 mutating ops (initial put, v2 overwrite, delete).
    let expected_attempt = (idx * 3) as u64;
    assert_eq!(
      probe_replica(&reps[0], &key).await?,
      ReplicaProbe::Committed {
        ver: WriteVer {
          epoch: Epoch(0),
          seq: 1,
          writer_id: 11,
          attempt_seq: expected_attempt,
        },
        data: payload.clone(),
      }
    );

    // 4. Bring lagging r2 online and r1 offline -> repair heals r2 via m/ slot only (0 d/ puts).
    assert!(wal.set_online("r2", true));
    assert!(wal.set_online("r1", false));
    reset_all(&reps);
    let repaired_get = wal.get(&key).await?;
    assert_eq!(repaired_get.data, payload);
    assert_eq!(sum_counts(&reps, |r| r.d_put_cnt.get()), 0);
    assert_eq!(sum_counts(&reps, |r| r.d_get_cnt.get()), 0);
    assert!(reps[2].m_put_cnt.get() >= 1);
    assert_eq!(
      probe_replica(&reps[2], &key).await?,
      ReplicaProbe::Committed {
        ver: WriteVer {
          epoch: Epoch(0),
          seq: 1,
          writer_id: 11,
          attempt_seq: expected_attempt,
        },
        data: payload.clone(),
      }
    );
    assert!(wal.set_online("r1", true));

    // 5. Overwrite + delete round-trip also uses zero d/ puts/deletes.
    let v2_payload = format!("v2-inline-{sz}").into_bytes();
    reset_all(&reps);
    let m2 = wal
      .put(&key, &v2_payload, PutCond::if_version(meta.version))
      .await?;
    assert_eq!(m2.version, 2);
    assert_eq!(sum_counts(&reps, |r| r.d_put_cnt.get()), 0);
    assert_eq!(wal.get(&key).await?.data, v2_payload);

    assert!(wal.delete(&key, DeleteCond::if_version(m2.version)).await?);
    assert_eq!(sum_counts(&reps, |r| r.d_put_cnt.get()), 0);
    assert_eq!(sum_counts(&reps, |r| r.d_del_cnt.get()), 0);
    assert!(matches!(wal.get(&key).await, Err(ObjErr::NotFound)));
    assert!(matches!(wal.head(&key).await, Err(ObjErr::NotFound)));
    assert_eq!(
      probe_replica(&reps[0], &key).await?,
      ReplicaProbe::Unresolved
    );

    let gc = wal
      .gc_stale_blobs(WalGcCfg {
        superseded_grace: Duration::ZERO,
        orphan_grace: Duration::ZERO,
        ..WalGcCfg::default()
      })
      .await?;
    assert_eq!(gc.scanned, 0);
    assert_eq!(gc.deleted_superseded, 0);
    assert_eq!(gc.deleted_orphan, 0);
  }
  Ok(())
}

#[hio::test]
async fn wave2_over_threshold_uses_external_bkey_and_mixed_scan_batches_cleanly() -> TestResult {
  let (wal, reps) = make_group(22);

  // Small inline key (56B read.guard) + large external key (4097B > INLINE_META_MAX).
  let k_small = ObjKey::parse("w2/mix/01-read.guard")?;
  let k_large = ObjKey::parse("w2/mix/02-large.seg")?;
  let small_payload = vec![0xA1_u8; 56];
  let large_payload: Vec<u8> = (0..(INLINE_META_MAX + 1))
    .map(|i| ((i * 13 + 7) & 0xff) as u8)
    .collect();

  assert!(wal.set_online("r2", false));
  reset_all(&reps);
  let m_small = wal
    .put(&k_small, &small_payload, PutCond::if_absent())
    .await?;
  assert_eq!(sum_counts(&reps, |r| r.d_put_cnt.get()), 0);
  assert_eq!(sum_counts(&reps, |r| r.m_put_cnt.get()), 4);

  reset_all(&reps);
  let m_large = wal
    .put(&k_large, &large_payload, PutCond::if_absent())
    .await?;
  // Over-threshold payload uses 3 puts per quorum replica: 1 d/ + 2 m/ = 6 puts total.
  assert_eq!(sum_counts(&reps, |r| r.d_put_cnt.get()), 2);
  assert_eq!(sum_counts(&reps, |r| r.m_put_cnt.get()), 4);
  assert!(wal.set_online("r2", true));

  // Verify external get reads d/ blob and heals r2.
  assert!(wal.set_online("r1", false));
  reset_all(&reps);
  let got_large = wal.get(&k_large).await?;
  assert_eq!(got_large.meta, m_large);
  assert_eq!(got_large.data, large_payload);
  assert!(sum_counts(&reps, |r| r.d_get_cnt.get()) >= 1);
  assert!(reps[2].d_put_cnt.get() >= 1);
  assert!(wal.set_online("r1", true));

  // Mixed catalog scan: inline key needs 0 KeyList fetches; only k_large is fetched via KeyList.
  reset_all(&reps);
  let page = wal
    .read_page(ReadPageReq::Scan(&ListPageReq::prefix("w2/mix/", 16)))
    .await?;
  assert_eq!(page.item_li.len(), 2);
  assert_eq!(page.item_li[0].meta, m_small);
  assert_eq!(page.item_li[0].data, small_payload);
  assert_eq!(page.item_li[1].meta, m_large);
  assert_eq!(page.item_li[1].data, large_payload);
  assert_eq!(sum_counts(&reps, |r| r.batch_keylist_cnt.get()), 1);

  // Pure inline catalog scan triggers zero KeyList fetches.
  let k_small_2 = ObjKey::parse("w2/only-inline/01")?;
  let p2_data = vec![0x55_u8; 128];
  let m2 = wal.put(&k_small_2, &p2_data, PutCond::if_absent()).await?;
  reset_all(&reps);
  let inline_page = wal
    .read_page(ReadPageReq::Scan(&ListPageReq::prefix(
      "w2/only-inline/",
      16,
    )))
    .await?;
  assert_eq!(inline_page.item_li.len(), 1);
  assert_eq!(inline_page.item_li[0].meta, m2);
  assert_eq!(inline_page.item_li[0].data, p2_data);
  assert_eq!(sum_counts(&reps, |r| r.batch_keylist_cnt.get()), 0);
  Ok(())
}

#[hio::test]
async fn wave2_legacy_external_small_bkey_compat_read_repair_and_gc_upgrade() -> TestResult {
  let (wal, reps) = make_group(33);
  let key = ObjKey::parse("w2/legacy/read.guard")?;
  let payload = vec![0x4C_u8; 56];
  let legacy_ver = WriteVer {
    epoch: Epoch(2),
    seq: 7,
    writer_id: 99,
    attempt_seq: 3,
  };
  let mkey = ObjKey::parse(&format!("m/{}", key.as_str()))?;
  let bkey = encode_legacy_blob_key(&key, legacy_ver)?;
  let legacy_slot = encode_legacy_external_slot(legacy_ver, &payload, CodecKind::Raw);

  // Seed legacy external format only on r0 (1-of-3) to test both backward-compatible read and repair.
  reps[0]
    .inner
    .put(&bkey, &payload, PutCond::if_absent())
    .await?;
  reps[0]
    .inner
    .put(&mkey, &legacy_slot, PutCond::if_absent())
    .await?;

  assert_eq!(
    probe_replica(&reps[0], &key).await?,
    ReplicaProbe::Committed {
      ver: legacy_ver,
      data: payload.clone(),
    }
  );

  // Read with r2 offline -> repairs legacy external slot+blob onto r1 while preserving exact checksum/meta.
  assert!(wal.set_online("r2", false));
  let got = wal.get(&key).await?;
  assert_eq!(got.data, payload);
  assert_eq!(got.meta.version, 7);
  assert_eq!(got.meta.epoch, Epoch(2));
  assert_eq!(got.meta.checksum, Checksum::crc32c(&payload));
  assert_eq!(got.meta.etag, hash64(&payload) ^ 7);
  assert_eq!(wal.head(&key).await?, got.meta);
  assert_eq!(
    wal.range_read(&key, RangeSpec { off: 8, len: 16 }).await?,
    &payload[8..24]
  );
  let mut stream_out = Vec::new();
  wal
    .get_stream(StreamGetReq::new(key.clone()), |c| {
      stream_out.extend_from_slice(&c);
      async { Ok(()) }
    })
    .await?;
  assert_eq!(stream_out, payload);

  // Confirm r1 was repaired in legacy external format and matches r0.
  assert_eq!(
    probe_replica(&reps[1], &key).await?,
    ReplicaProbe::Committed {
      ver: legacy_ver,
      data: payload.clone(),
    }
  );
  assert!(reps[1].inner.head(&bkey).await.is_ok());
  assert!(wal.set_online("r2", true));

  // Overwrite legacy external key with new inline payload -> 0 new d/ puts, and GC drops old legacy bkey.
  let new_payload = vec![0x7E_u8; 56];
  reset_all(&reps);
  let new_meta = wal
    .put(
      &key,
      &new_payload,
      PutCond::if_version(7).with_fence("legacy", Epoch(2)),
    )
    .await?;
  assert_eq!(new_meta.version, 8);
  assert_eq!(sum_counts(&reps, |r| r.d_put_cnt.get()), 0);
  assert_eq!(wal.get(&key).await?.data, new_payload);

  let gc = wal
    .gc_stale_blobs(WalGcCfg {
      superseded_grace: Duration::ZERO,
      orphan_grace: Duration::ZERO,
      ..WalGcCfg::default()
    })
    .await?;
  assert!(gc.deleted_superseded >= 2);
  for rep in &reps {
    let d_page = rep.inner.list_page(&ListPageReq::prefix("d/", 64)).await?;
    assert!(d_page.item_li.is_empty());
  }

  // Corrupting 1 replica's inline payload fails over to healthy peers seamlessly.
  let mut bad_slot = reps[0].inner.get(&mkey).await?.data;
  let last = bad_slot.len() - 1;
  bad_slot[last] ^= 0xFF;
  reps[0]
    .inner
    .put(&mkey, &bad_slot, PutCond::overwrite())
    .await?;
  let reader = make_wal_for(&reps, 44);
  assert_eq!(reader.get(&key).await?.data, new_payload);
  assert!(matches!(
    probe_replica(&reps[0], &key).await,
    Err(ObjErr::Corrupt { .. })
  ));
  Ok(())
}
