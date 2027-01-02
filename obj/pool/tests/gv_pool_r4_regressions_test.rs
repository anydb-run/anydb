//! Regression tests for `GV9_13`, `GV9_28`, and `GV10_05` in `anydb_obj_pool`.

use core::{cell::Cell, error::Error as StdError, future::Future};
use std::rc::Rc;

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster, PoolErr,
  single_drive_profile,
};
use anydb_spi_obj::{
  ChecksumAlg, CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
  UnsupportedPinned,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use anyframe::{FrameSpec, encode_frame};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use hio::Runtime;
use icode::Encode;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

#[derive(Clone, Default)]
struct TamperDrive {
  inner: MemObjStore,
  corrupt_range_reads: Rc<Cell<bool>>,
  offline: Rc<Cell<bool>>,
}

impl ObjStore for TamperDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.offline.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.offline.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    let mut obj = self.inner.get(key).await?;
    if self.corrupt_range_reads.get() && !obj.data.is_empty() {
      obj.data[0] ^= 0xff;
    }
    Ok(obj)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if self.offline.get() {
      return Err(ObjErr::Backend("drive offline".into()));
    }
    let mut buf = self.inner.range_read(key, range).await?;
    if self.corrupt_range_reads.get() && !buf.is_empty() {
      buf[0] ^= 0xff;
    }
    Ok(buf)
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

impl ObjStreamStore for TamperDrive {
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

fn make_4p2_drives() -> (Vec<TamperDrive>, PoolCfg<TamperDrive>) {
  let drives: Vec<TamperDrive> = (0..6).map(|_| TamperDrive::default()).collect();
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("gv-r4-d{i}"), d.clone()))
    .collect();
  let cfg = PoolCfg::new(
    PoolId(1),
    EcProfile::new(4, 2, 1024).unwrap(),
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  );
  (drives, cfg)
}

#[derive(Encode)]
struct WireLocator<'a> {
  vol_uuid: [u8; 16],
  node_id: &'a str,
  local_path: &'a str,
  remote_addr: &'a str,
}

#[derive(Encode)]
struct WireSet<'a> {
  set_id: u32,
  endpoints: &'a [Box<str>],
  online_li: &'a [bool],
  locators: Vec<WireLocator<'a>>,
}

#[derive(Encode)]
struct WirePool<'a> {
  pool_id: u32,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  weight: u32,
  state: u8,
  tier: &'a str,
  sets: Vec<WireSet<'a>>,
}

#[derive(Encode)]
struct WireTopo<'a> {
  alg_id: u8,
  incompat_flags: u32,
  cluster_gen: u64,
  max_ec_width: u16,
  pools: Vec<WirePool<'a>>,
}

#[test]
fn gv9_13_ptop_incompat_flags_encoded_in_payload_and_rejected_fail_closed() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let eps: Vec<Box<str>> = (0..3).map(|i| format!("d{i}").into()).collect();
    let online = [true, true, true];
    // Bit 0 collides with AnyFrame INCOMPAT_COMPRESSED, bit 6 is unknown in AnyFrame, and 1<<20 exceeds u16.
    for flags in [1_u32 << 0, 1_u32 << 6, 1_u32 << 20] {
      let wire = WireTopo {
        alg_id: 1,
        incompat_flags: flags,
        cluster_gen: 1,
        max_ec_width: 8,
        pools: vec![WirePool {
          pool_id: 1,
          data_cnt: 2,
          parity_cnt: 1,
          stripe_byte: 256,
          weight: 1,
          state: 1,
          tier: "standard",
          sets: vec![WireSet {
            set_id: 0,
            endpoints: &eps,
            online_li: &online,
            locators: eps
              .iter()
              .map(|_| WireLocator {
                vol_uuid: [1; 16],
                node_id: "",
                local_path: "",
                remote_addr: "",
              })
              .collect(),
          }],
        }],
      };
      let raw = encode_frame(FrameSpec::raw(*b"PTOP", 5), &icode::encode(&wire))?;
      // AnyFrame header incompat_flags (bytes 10..12) stays 0 while payload incompat_flags rejects cleanly.
      assert_eq!(&raw[10..12], &[0, 0]);
      let err = PoolCluster::<MemObjStore, MemObjStore>::decode_topo_pools(&raw)
        .err()
        .ok_or("non-zero payload incompat_flags must reject")?;
      assert!(
        matches!(err, PoolErr::Obj(ObjErr::Protocol(_))),
        "expected Protocol error for incompat_flags={flags:#x}, got {err:?}"
      );
    }
    Ok(())
  }))
}

#[test]
fn gv9_28_obj_head_v5_rejects_kind_digest_and_tombstone_presence_mismatches() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (_drives, cfg) = make_4p2_drives();
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;

    let key = ObjKey::parse("gv9_28/obj-head")?;
    cluster
      .put_ec(
        &key,
        &vec![0xAB_u8; 32 * 1024],
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    let ekey = ObjKey::parse("sys/pool/obj/gv9_28/obj-head")?;
    let orig = meta.get(&ekey).await?.data;

    // 1. Live entry (kind = 1) with digest_alg = 0 must fail closed.
    let mut live_none = orig.clone();
    live_none[7] = 0; // digest_alg
    let hcrc = crc32c(&live_none[..108]);
    live_none[108..112].copy_from_slice(&hcrc.to_le_bytes());
    meta.put(&ekey, &live_none, PutCond::overwrite()).await?;
    assert!(matches!(
      cluster.get_ec(&key).await,
      Err(PoolErr::Obj(ObjErr::Corrupt {
        expected: 1,
        actual: 0
      }))
    ));

    // 2. Tombstone entry (kind = 2) with digest_alg = 1 or PRESENCE_INLINE / PRESENCE_PACK_NEEDLE must fail closed.
    for (off, val) in [(7_usize, 1_u8), (17_usize, 0x01_u8), (17_usize, 0x02_u8)] {
      let mut bad_tomb = orig.clone();
      bad_tomb[13] = 2; // kind = EntryKind::Tombstone
      bad_tomb[7] = 0;
      bad_tomb[17] = 0;
      bad_tomb[24..32].fill(0); // orig_len = 0
      bad_tomb[40..72].fill(0); // inline_len, pack_needle, stored_bytes, phys_bytes, content_digest
      bad_tomb[72..88].fill(0);
      bad_tomb[off] = val;
      if off == 17 && val == 0x01 {
        bad_tomb[40..48].copy_from_slice(&4_u64.to_le_bytes());
      }
      let hcrc = crc32c(&bad_tomb[..108]);
      bad_tomb[108..112].copy_from_slice(&hcrc.to_le_bytes());
      meta.put(&ekey, &bad_tomb, PutCond::overwrite()).await?;
      assert!(
        matches!(
          cluster.head_ec(&key).await,
          Err(PoolErr::Obj(ObjErr::Corrupt { .. }))
        ),
        "tombstone tamper at offset {off}={val:#x} must fail closed"
      );
    }
    Ok(())
  }))
}

#[test]
fn gv10_05_read_budget_and_k_surviving_range_read_corruption_guards() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // 1. Unary read ceiling & per-cluster read budget enforcement.
    let (drives, cfg) = make_4p2_drives();
    let budgeted_cfg = ClusterCfg {
      max_unary_read_bytes: DEFAULT_HOT_CHUNK_BYTE * 2,
      read_budget_bytes: Some(DEFAULT_HOT_CHUNK_BYTE * 2 + 256 * 1024),
      ..ClusterCfg::default()
    };
    let cluster = PoolCluster::open(MemObjStore::new(), budgeted_cfg, vec![cfg]).await?;
    let big_key = ObjKey::parse("gv10_05/big")?;
    let big_payload = vec![0x5E_u8; DEFAULT_HOT_CHUNK_BYTE * 3];
    cluster
      .put_ec(
        &big_key,
        &big_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;

    let err = cluster
      .get_ec_versioned(&big_key)
      .await
      .err()
      .ok_or("get_ec_versioned above max_unary_read_bytes must reject")?;
    assert!(
      matches!(err, PoolErr::Obj(ObjErr::PayloadTooLarge { .. })),
      "expected PayloadTooLarge, got {err:?}"
    );
    assert_eq!(cluster.read_budget_usage().0, 0);

    // Streaming read succeeds even when unary get_ec_versioned exceeds max_unary_read_bytes.
    let mut streamed = Vec::new();
    let got_n = cluster
      .get_stream(StreamGetReq::new(big_key.clone()), |chunk| {
        streamed.extend_from_slice(&chunk);
        async { Ok(()) }
      })
      .await?;
    assert_eq!(got_n, big_payload.len() as u64);
    assert_eq!(streamed, big_payload);
    assert_eq!(cluster.read_budget_usage().0, 0);

    // Within max_unary_read_bytes, multi-chunk wave decode succeeds and releases budget permit.
    let mid_key = ObjKey::parse("gv10_05/mid")?;
    let mid_payload: Vec<u8> = (0..DEFAULT_HOT_CHUNK_BYTE + 8192)
      .map(|i| ((i * 13 + 7) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &mid_key,
        &mid_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    assert_eq!(cluster.get_ec(&mid_key).await?, mid_payload);
    assert_eq!(cluster.read_budget_usage().0, 0);

    // 2. Degraded range_read_raw_chunk with only K=4 surviving drives must NOT return silent corruption.
    let ec_key = ObjKey::parse("gv10_05/degraded-k")?;
    let ec_payload: Vec<u8> = (0..32 * 1024)
      .map(|i| ((i * 37 + 3) & 0xff) as u8)
      .collect();
    cluster
      .put_ec(
        &ec_key,
        &ec_payload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    // Take 2 drives offline (leaving K=4 surviving) and corrupt one surviving data shard.
    drives[0].offline.set(true);
    drives[5].offline.set(true);
    drives[1].corrupt_range_reads.set(true);
    let range_err = cluster
      .range_read_ec(&ec_key, RangeSpec { off: 0, len: 512 })
      .await
      .err()
      .ok_or("k-surviving corrupt range read must fail closed instead of returning garbage")?;
    assert!(
      matches!(
        range_err,
        PoolErr::Obj(ObjErr::Corrupt { .. }) | PoolErr::Ec(_)
      ),
      "expected Corrupt or Ec error, got {range_err:?}"
    );

    // 3. Direct 1+0 full-chunk range read rejects silent corruption and out-of-bounds range.
    let direct_drive = TamperDrive::default();
    let direct_cfg = PoolCfg::new(
      PoolId(2),
      single_drive_profile(1024),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: vec![DriveSpec::new("direct-d0", direct_drive.clone())],
      }],
    );
    let direct_cluster =
      PoolCluster::open(MemObjStore::new(), ClusterCfg::default(), vec![direct_cfg]).await?;
    let dkey = ObjKey::parse("gv10_05/direct")?;
    let dpayload = vec![0x7C_u8; 20 * 1024];
    direct_cluster
      .put_ec(
        &dkey,
        &dpayload,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    assert!(
      direct_cluster
        .range_read_ec(
          &dkey,
          RangeSpec {
            off: dpayload.len() as u64,
            len: 64
          }
        )
        .await
        .is_err()
    );
    direct_drive.corrupt_range_reads.set(true);
    let derr = direct_cluster
      .range_read_ec(
        &dkey,
        RangeSpec {
          off: 0,
          len: dpayload.len() as u32,
        },
      )
      .await
      .err()
      .ok_or("direct full-chunk range read corruption must fail closed")?;
    assert!(
      matches!(derr, PoolErr::Obj(ObjErr::Corrupt { .. })),
      "expected Corrupt, got {derr:?}"
    );
    let _ = ChecksumAlg::Crc32c;
    Ok(())
  }))
}
