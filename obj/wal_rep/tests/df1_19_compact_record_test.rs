//! Regression tests for `DF1_19`: compact 53B `StateEntry` slot encoding and strictly
//! lexicographic order-preserving `blob_key` version tokens.

use core::error::Error;
use std::{cell::RefCell, rc::Rc, time::Duration};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{INLINE_META_MAX, ReplicaNode, WalGcCfg, WalRepStore, wire::SlotState};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec, StreamClass,
};
use anydb_spi_type::Epoch;

type TestResult<T> = Result<T, Box<dyn Error>>;

#[derive(Clone, Default)]
struct RecordingReplica {
  inner: MemObjStore,
  put_keys: Rc<RefCell<Vec<String>>>,
}

impl ObjStore for RecordingReplica {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("d/") {
      self.put_keys.borrow_mut().push(key.as_str().to_owned());
    }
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

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn run_compact_slot_and_flags() -> TestResult<Vec<(u64, u64)>> {
  let backing = [MemObjStore::new(), MemObjStore::new(), MemObjStore::new()];
  let make_nodes = || {
    backing
      .iter()
      .enumerate()
      .map(|(i, store)| ReplicaNode::new(format!("r{i}"), store.clone()))
      .collect::<Vec<_>>()
  };

  let codecs = [
    CodecKind::Raw,
    CodecKind::Lz4Fast,
    CodecKind::MzstdFrame,
    CodecKind::MzstdSolidSubBlock,
  ];
  let streams = [
    StreamClass::Journal,
    StreamClass::Fresh,
    StreamClass::GcRewrite,
    StreamClass::ColdRepack,
  ];
  let algs = [ChecksumAlg::Crc32, ChecksumAlg::Crc32c];
  let mut slot_sizes = Vec::with_capacity(codecs.len());

  for (idx, (&codec, &stream_class)) in codecs.iter().zip(streams.iter()).enumerate() {
    let alg = algs[idx % algs.len()];
    let high_entropy = idx % 2 == 1;
    let wal = WalRepStore::with_writer_id(make_nodes(), (idx as u64) + 1)?.with_checksum_alg(alg);
    let key = ObjKey::parse(&format!("df1_19/flags/{idx}"))?;
    let mut cond = PutCond::overwrite()
      .with_codec(codec)
      .with_stream_class(stream_class);
    cond.high_entropy_hint = high_entropy;

    let payload = format!("payload-{idx}");
    let meta = wal.put(&key, payload.as_bytes(), cond.clone()).await?;
    assert_eq!(meta.codec, codec);
    assert_eq!(meta.stream_class, stream_class);
    assert_eq!(meta.high_entropy_hint, high_entropy);
    assert_eq!(meta.checksum.alg, alg);

    let head_meta = wal.head(&key).await?;
    assert_eq!(head_meta.codec, codec);
    assert_eq!(head_meta.stream_class, stream_class);
    assert_eq!(head_meta.high_entropy_hint, high_entropy);
    assert_eq!(head_meta.checksum.alg, alg);

    // Inline small payload sits directly in m/{key}: 16B WRS2 header + 80B entry + payload.
    let mkey = ObjKey::parse(&format!("m/{}", key.as_str()))?;
    let raw_meta = backing[0].head(&mkey).await?;
    assert_eq!(
      raw_meta.size_byte,
      96 + payload.len() as u64,
      "single inline committed WRS2 slot must be exactly {}B, got {}B",
      96 + payload.len(),
      raw_meta.size_byte
    );

    // External (> INLINE_META_MAX) StateEntry fits inside 16B WRS2 header + 80B aligned entry = 96B.
    let ext_payload = vec![0x33_u8; INLINE_META_MAX + 1];
    let ext_meta = wal.put(&key, &ext_payload, cond).await?;
    assert_eq!(ext_meta.codec, codec);
    assert_eq!(ext_meta.stream_class, stream_class);
    assert_eq!(ext_meta.high_entropy_hint, high_entropy);
    assert_eq!(ext_meta.checksum.alg, alg);
    let ext_slot_meta = backing[0].head(&mkey).await?;
    assert_eq!(
      ext_slot_meta.size_byte, 96,
      "single external committed WRS2 slot must be 96B (16B hdr + 80B entry), got {}B",
      ext_slot_meta.size_byte
    );

    // Tombstone round-trip preserves packed Tombstone bit cleanly.
    assert!(wal.delete(&key, DeleteCond::any()).await?);
    assert!(matches!(wal.head(&key).await, Err(ObjErr::NotFound)));
    let tomb_meta = backing[0].head(&mkey).await?;
    assert_eq!(
      tomb_meta.size_byte, 96,
      "tombstone WRS2 slot must be 96B, got {}B",
      tomb_meta.size_byte
    );
    slot_sizes.push((ext_slot_meta.size_byte, tomb_meta.size_byte));
  }
  Ok(slot_sizes)
}

async fn run_monotonic_blob_key_order() -> TestResult<Vec<String>> {
  let backing = [
    RecordingReplica::default(),
    RecordingReplica::default(),
    RecordingReplica::default(),
  ];
  let nodes = backing
    .iter()
    .enumerate()
    .map(|(i, store)| ReplicaNode::new(format!("r{i}"), store.clone()))
    .collect::<Vec<_>>();
  let wal = WalRepStore::with_writer_id(nodes, 7)?;
  let key = ObjKey::parse("df1_19/order/obj")?;

  // Exercise all big-endian order-preserving varint tag boundaries across monotonic (epoch, seq).
  let epochs = [
    0_u64,
    1,
    240,
    241,
    242,
    2288,
    2289,
    2290,
    67_824,
    67_825,
    16_777_215,
    16_777_216,
    u64::from(u32::MAX),
    u64::from(u32::MAX) + 1,
    1_u64 << 48,
    u64::MAX - 1,
    u64::MAX,
  ];

  let make_ext_body = |ep: u64, sub: usize| -> Vec<u8> {
    let mut body = vec![b'x'; INLINE_META_MAX + 1];
    let hdr = format!("ep-{ep}-sub-{sub}");
    body[..hdr.len()].copy_from_slice(hdr.as_bytes());
    body
  };

  for &ep in &epochs {
    // Write two consecutive sequences inside each epoch to exercise both epoch and seq increments.
    for sub in 0..2 {
      let body = make_ext_body(ep, sub);
      let cond = if ep == 0 {
        PutCond::overwrite()
      } else {
        PutCond::fence("df1_19", Epoch(ep))
      };
      wal.put(&key, &body, cond).await?;
    }
  }

  let recorded = backing[0].put_keys.borrow().clone();
  assert_eq!(recorded.len(), epochs.len() * 2);
  for pair in recorded.windows(2) {
    assert!(
      pair[0] < pair[1],
      "compact version blob_key must strictly increase lexicographically: `{}` vs `{}`",
      pair[0],
      pair[1]
    );
  }

  let listed = backing[0]
    .list_page(&ListPageReq::prefix("d/", 256))
    .await?;
  let listed_keys: Vec<String> = listed
    .item_li
    .iter()
    .map(|item| item.key.as_str().to_owned())
    .collect();
  assert_eq!(recorded, listed_keys);
  let zero_grace = WalGcCfg {
    superseded_grace: Duration::ZERO,
    orphan_grace: Duration::ZERO,
    ..WalGcCfg::default()
  };
  let gc_stats = wal.gc_stale_blobs(zero_grace).await?;
  assert!(gc_stats.deleted_superseded >= listed_keys.len() - 1);
  let latest_key = &listed_keys[listed_keys.len() - 1];
  let remaining = backing[0]
    .list_page(&ListPageReq::prefix("d/", 256))
    .await?;
  assert_eq!(remaining.item_li.len(), 1);
  assert_eq!(remaining.item_li[0].key.as_str(), latest_key.as_str());
  for store in &backing {
    let page = store.list_page(&ListPageReq::prefix("d/", 256)).await?;
    assert!(
      page
        .item_li
        .iter()
        .all(|m| m.key.as_str() == latest_key.as_str())
    );
  }
  assert_eq!(wal.get(&key).await?.data, make_ext_body(u64::MAX, 1));
  Ok(listed_keys)
}

#[hio::test]
async fn df1_19_state_entry_is_at_most_53_bytes_and_preserves_flags() {
  let slot_sizes = match run_compact_slot_and_flags().await {
    Ok(sizes) => sizes,
    Err(err) => panic!("unexpected error: {err}"),
  };
  assert_eq!(slot_sizes.len(), 4);
  for (idx, (live_bytes, tomb_bytes)) in slot_sizes.into_iter().enumerate() {
    assert_eq!(
      live_bytes, 96,
      "case {idx} WRS2 live slot must be 96B, got {live_bytes}B"
    );
    assert_eq!(
      tomb_bytes, 96,
      "case {idx} WRS2 tombstone slot must be 96B, got {tomb_bytes}B"
    );
  }
}

#[hio::test]
async fn df1_19_wrs2_rejects_legacy_53b_and_corruption() {
  let backing = [
    RecordingReplica::default(),
    RecordingReplica::default(),
    RecordingReplica::default(),
  ];
  let nodes = backing
    .iter()
    .enumerate()
    .map(|(i, store)| ReplicaNode::new(format!("r{i}"), store.clone()))
    .collect::<Vec<_>>();
  let wal = WalRepStore::with_writer_id(nodes, 9).unwrap();
  let key = ObjKey::parse("df1_19/wrs2-neg").unwrap();
  wal
    .put(&key, b"wrs2-check", PutCond::if_absent())
    .await
    .unwrap();
  let mkey = ObjKey::parse("m/df1_19/wrs2-neg").unwrap();
  let raw = backing[0].inner.get(&mkey).await.unwrap().data;
  assert_eq!(&raw[..4], b"WRS2");
  assert_eq!(u16::from_le_bytes([raw[4], raw[5]]), 2);

  // Legacy 54B (1B + 53B) slot must fail cleanly without fallback.
  assert!(SlotState::decode(&[0x01; 54]).is_err());

  // Header CRC flip, entry CRC flip, unknown incompat_flags, and trailing byte must reject.
  let mut bad_hdr = raw.clone();
  bad_hdr[8] ^= 0x01;
  assert!(matches!(
    SlotState::decode(&bad_hdr),
    Err(ObjErr::Corrupt { .. })
  ));

  let mut bad_entry = raw.clone();
  bad_entry[20] ^= 0x80;
  assert!(matches!(
    SlotState::decode(&bad_entry),
    Err(ObjErr::Corrupt { .. })
  ));

  let mut bad_incompat = raw.clone();
  bad_incompat[8] = 0x01;
  let hdr_crc = crc32c_simd::crc32c(&bad_incompat[..12]);
  bad_incompat[12..16].copy_from_slice(&hdr_crc.to_le_bytes());
  assert!(matches!(
    SlotState::decode(&bad_incompat),
    Err(ObjErr::Protocol(_))
  ));

  let mut trailing = raw.clone();
  trailing.push(0x42);
  assert!(matches!(
    SlotState::decode(&trailing),
    Err(ObjErr::Corrupt { .. })
  ));

  // GV9_28: Live entry with digest_alg = 0 (offset 16 + 69) must fail closed.
  let mut live_bad_alg = raw;
  live_bad_alg[16 + 69] = 0;
  let ecrc = crc32c_simd::crc32c(&live_bad_alg[16..16 + 76]);
  live_bad_alg[16 + 76..16 + 80].copy_from_slice(&ecrc.to_le_bytes());
  assert!(matches!(
    SlotState::decode(&live_bad_alg),
    Err(ObjErr::Corrupt {
      expected: 1,
      actual: 0
    })
  ));

  // GV9_28: Tombstone entry with digest_alg = 1 or non-zero size_byte must fail closed.
  wal.delete(&key, DeleteCond::any()).await.unwrap();
  let tomb_raw = backing[0].inner.get(&mkey).await.unwrap().data;
  let mut tomb_bad_alg = tomb_raw.clone();
  tomb_bad_alg[16 + 69] = 1;
  let ecrc = crc32c_simd::crc32c(&tomb_bad_alg[16..16 + 76]);
  tomb_bad_alg[16 + 76..16 + 80].copy_from_slice(&ecrc.to_le_bytes());
  assert!(matches!(
    SlotState::decode(&tomb_bad_alg),
    Err(ObjErr::Corrupt { .. })
  ));

  let mut tomb_nonzero_size = tomb_raw;
  tomb_nonzero_size[16 + 32..16 + 40].copy_from_slice(&64_u64.to_le_bytes());
  let ecrc = crc32c_simd::crc32c(&tomb_nonzero_size[16..16 + 76]);
  tomb_nonzero_size[16 + 76..16 + 80].copy_from_slice(&ecrc.to_le_bytes());
  assert!(matches!(
    SlotState::decode(&tomb_nonzero_size),
    Err(ObjErr::Corrupt { .. })
  ));
}

#[hio::test]
async fn df1_19_compact_blob_key_preserves_strict_lexicographic_order() {
  let listed_keys = match run_monotonic_blob_key_order().await {
    Ok(keys) => keys,
    Err(err) => panic!("unexpected error: {err}"),
  };
  assert_eq!(listed_keys.len(), 34);
  for pair in listed_keys.windows(2) {
    assert!(
      pair[0] < pair[1],
      "compact version blob_key must strictly increase lexicographically: `{}` vs `{}`",
      pair[0],
      pair[1]
    );
  }
}

#[test]
fn gv11_36_blob_key_ord_roundtrip_and_strict_rejections() -> TestResult<()> {
  use anydb_obj_wal_rep::{
    WriteVer,
    wire::{blob_key_str, parse_blob_key},
  };

  let boundary_vals = [0_u64, 240, 241, 2288, 2289, 67_824, 67_825, u64::MAX];
  let mut keys = Vec::with_capacity(boundary_vals.len());
  for &v in &boundary_vals {
    let ver = WriteVer {
      epoch: Epoch(v),
      seq: v,
      writer_id: v,
      attempt_seq: v,
    };
    let bk = blob_key_str("k/boundary", ver)?;
    let (parsed_ver, parsed_key) = parse_blob_key(bk.as_str()).ok_or("parse_blob_key failed")?;
    assert_eq!(parsed_ver, ver);
    assert_eq!(parsed_key, "k/boundary");
    keys.push(bk.as_str().to_owned());
  }
  for pair in keys.windows(2) {
    assert!(pair[0] < pair[1]);
  }

  // Non-zero trailing bits in final base64 quantum:
  // `[0, 0, 0, 0]` encodes as `"------"` (6 chars); flipping the trailing char to `'0'` (`v1=1`)
  // yields non-zero low 4 trailing bits (`"-----0"`), and 7 chars `"------0"` has non-zero low 2 bits.
  assert!(parse_blob_key("d/-----0/k").is_none());
  assert!(parse_blob_key("d/------0/k").is_none());
  // Invalid base64 lengths (`len % 4 == 1`) must also be rejected.
  assert!(parse_blob_key("d/----0/k").is_none());
  assert!(parse_blob_key("d/0/k").is_none());
  // Overlong token (> 48 base64 bytes) and trailing extra varint byte must be rejected.
  let too_long = format!("d/{}/k", "-".repeat(49));
  assert!(parse_blob_key(&too_long).is_none());
  // Non-canonical multi-byte varint for small value (tag 251 = 4 bytes encoding 0) must be rejected.
  let non_canon = byte_b64::encode_ord(&[251, 0, 0, 0, 0, 0, 0, 0]);
  assert!(parse_blob_key(&format!("d/{non_canon}/k")).is_none());
  Ok(())
}
