//! Regression tests for `DF1_19`: compact 53B `StateEntry` slot encoding and strictly
//! lexicographic order-preserving `blob_key` version tokens.

use core::error::Error;
use std::{cell::RefCell, rc::Rc};

use anydb_mock_obj::MemObjStore;
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec, StreamClass,
};
use anydb_spi_type::Epoch;

type TestResult = Result<(), Box<dyn Error>>;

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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn run_compact_slot_and_flags() -> TestResult {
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
    let meta = wal.put(&key, payload.as_bytes(), cond).await?;
    assert_eq!(meta.codec, codec);
    assert_eq!(meta.stream_class, stream_class);
    assert_eq!(meta.high_entropy_hint, high_entropy);
    assert_eq!(meta.checksum.alg, alg);

    let head_meta = wal.head(&key).await?;
    assert_eq!(head_meta.codec, codec);
    assert_eq!(head_meta.stream_class, stream_class);
    assert_eq!(head_meta.high_entropy_hint, high_entropy);
    assert_eq!(head_meta.checksum.alg, alg);

    // Single committed StateEntry fits inside 1B slot header + <= 53B wire entry = <= 54B.
    let mkey = ObjKey::parse(&format!("m/{}", key.as_str()))?;
    let raw_meta = backing[0].head(&mkey).await?;
    assert!(
      raw_meta.size_byte <= 54,
      "single committed slot must stay <= 54B (1B header + <= 53B entry), got {}B",
      raw_meta.size_byte
    );

    // Tombstone round-trip preserves packed Tombstone bit cleanly.
    assert!(wal.delete(&key).await?);
    assert!(matches!(wal.head(&key).await, Err(ObjErr::NotFound)));
    let tomb_meta = backing[0].head(&mkey).await?;
    assert!(
      tomb_meta.size_byte <= 54,
      "tombstone slot must stay <= 54B, got {}B",
      tomb_meta.size_byte
    );
  }
  Ok(())
}

async fn run_monotonic_blob_key_order() -> TestResult {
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

  for &ep in &epochs {
    // Write two consecutive sequences inside each epoch to exercise both epoch and seq increments.
    for sub in 0..2 {
      let body = format!("ep-{ep}-sub-{sub}");
      let cond = if ep == 0 {
        PutCond::overwrite()
      } else {
        PutCond::fence("df1_19", Epoch(ep))
      };
      wal.put(&key, body.as_bytes(), cond).await?;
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
  Ok(())
}

#[hio::test]
async fn df1_19_state_entry_is_at_most_53_bytes_and_preserves_flags() {
  let res = run_compact_slot_and_flags().await;
  assert!(res.is_ok(), "unexpected error: {:?}", res.err());
}

#[hio::test]
async fn df1_19_compact_blob_key_preserves_strict_lexicographic_order() {
  let res = run_monotonic_blob_key_order().await;
  assert!(res.is_ok(), "unexpected error: {:?}", res.err());
}
