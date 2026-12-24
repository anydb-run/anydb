//! Targeted I/O counting tests proving zero-RMW sequential appends and 1-IOPS frame reads.

use std::{
  cell::{Cell, RefCell},
  env::temp_dir,
  fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore, SyncPolicy, seg_proto::SUPERBLOCK_GUARD_SIZE};
use anydb_spi_obj::{CodecKind, ObjKey, ObjStore, PutCond, RangeSpec, VolKind, VolResult, VolStore};
use hio::Runtime;

fn temp_root(tag: &str) -> PathBuf {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_nanos())
    .unwrap_or_default();
  temp_dir().join(format!("anydb-zero-rmw-{tag}-{}-{nanos}", process::id()))
}

struct CleanDir(PathBuf);

impl Drop for CleanDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

type ReadSpanList = Rc<RefCell<Vec<(u64, usize)>>>;

#[derive(Clone)]
struct CountingVol {
  inner: MemVolStore,
  reads: Rc<Cell<usize>>,
  writes: Rc<Cell<usize>>,
  read_spans: ReadSpanList,
}

impl CountingVol {
  fn new(inner: MemVolStore) -> Self {
    Self {
      inner,
      reads: Rc::new(Cell::new(0)),
      writes: Rc::new(Cell::new(0)),
      read_spans: Rc::new(RefCell::new(Vec::new())),
    }
  }

  fn reset_counts(&self) {
    self.reads.set(0);
    self.writes.set(0);
    self.read_spans.borrow_mut().clear();
  }

  fn read_cnt(&self) -> usize {
    self.reads.get()
  }

  fn write_cnt(&self) -> usize {
    self.writes.get()
  }
}

impl VolStore for CountingVol {
  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    self.reads.set(self.reads.get() + 1);
    self.read_spans.borrow_mut().push((offset, buf.len()));
    self.inner.read_at(offset, buf).await
  }

  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    self.writes.set(self.writes.get() + 1);
    self.inner.write_at(offset, data).await
  }

  async fn flush(&self) -> VolResult<()> {
    self.inner.flush().await
  }

  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }

  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }

  async fn refresh_capacity(&self) -> VolResult<u64> {
    self.inner.refresh_capacity().await
  }

  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }

  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[test]
fn sequential_appends_issue_zero_rmw_reads_and_get_issues_one_aligned_read() {
  let dir = CleanDir(temp_root("seq-1iops"));
  let rt = Runtime::new().unwrap();
  rt.block_on(async {
    let seg_bytes = 64 * 1024_u64;
    let mem = MemVolStore::new(SUPERBLOCK_GUARD_SIZE as u64 + 4 * seg_bytes, 4096).unwrap();
    let vol = CountingVol::new(mem);
    let cfg = DiskCfg {
      root: dir.0.clone(),
      block_byte: 4096,
      sync_policy: SyncPolicy::Buffered,
      checksum_alg: anydb_spi_obj::ChecksumAlg::Crc32c,
    };

    let store = DiskObjStore::open_with_vol_and_seg(cfg.clone(), vol.clone(), seg_bytes)
      .await
      .unwrap();

    // Sequential unaligned appends across multiple 4 KiB pages (Raw + Lz4Fast) must do 0 read_at.
    vol.reset_counts();
    let mut keys = Vec::new();
    let mut payloads = Vec::new();
    for i in 0..16_usize {
      let key = ObjKey::parse(&format!("seq/obj-{i:02}")).unwrap();
      let payload: Vec<u8> = if i % 4 == 0 {
        vec![b'A' + (i as u8); 10 * 1024 + i * 37]
      } else {
        (0..(300 + i * 193))
          .map(|j| ((j * 17 + i * 31) & 0xff) as u8)
          .collect()
      };
      let cond = if i % 4 == 0 {
        PutCond::if_absent().with_codec(CodecKind::Lz4Fast)
      } else {
        PutCond::if_absent()
      };
      store.put(&key, &payload, cond).await.unwrap();
      keys.push(key);
      payloads.push(payload);
    }
    assert_eq!(vol.read_cnt(), 0, "sequential appends must perform 0 RMW reads");
    assert_eq!(vol.write_cnt(), 16, "each append must perform exactly 1 aligned write");

    // Rotate to fresh segment and verify subsequent appends also perform 0 RMW reads.
    store.seal_active_segment().await.unwrap();
    vol.reset_counts();
    for i in 0..6_usize {
      let key = ObjKey::parse(&format!("seq/seg1-{i:02}")).unwrap();
      let payload = vec![0x55_u8.wrapping_add(i as u8); 1500 + i * 111];
      store.put(&key, &payload, PutCond::if_absent()).await.unwrap();
      keys.push(key);
      payloads.push(payload);
    }
    assert_eq!(vol.read_cnt(), 0, "appends on rotated segment must perform 0 RMW reads");
    assert_eq!(vol.write_cnt(), 6);

    // Every single get and range_read must fetch header + key + payload in exactly 1 aligned read_at.
    let align = u64::from(vol.align_byte());
    for (idx, (key, expected)) in keys.iter().zip(payloads.iter()).enumerate() {
      vol.reset_counts();
      let got = store.get(key).await.unwrap();
      assert_eq!(got.data, *expected);
      assert_eq!(vol.read_cnt(), 1, "get for {idx} must issue 1 read_at IOPS");
      {
        let spans = vol.read_spans.borrow();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].0 % align, 0);
        assert_eq!(spans[0].1 as u64 % align, 0);
      }

      vol.reset_counts();
      let sub = store
        .range_read(key, RangeSpec { off: 17, len: 123 })
        .await
        .unwrap();
      assert_eq!(sub, expected[17..140]);
      assert_eq!(vol.read_cnt(), 1, "range_read for {idx} must issue 1 read_at IOPS");
    }

    // Reopen store: get remains 1 IOPS, first unaligned append warms tail (<=1 read), then 0 reads.
    drop(store);
    let reopened = DiskObjStore::open_with_vol_and_seg(cfg, vol.clone(), seg_bytes)
      .await
      .unwrap();

    vol.reset_counts();
    assert_eq!(reopened.get(&keys[0]).await.unwrap().data, payloads[0]);
    assert_eq!(vol.read_cnt(), 1, "reopened get must issue 1 read_at IOPS");

    vol.reset_counts();
    let k_after = ObjKey::parse("seq/after-reopen-0").unwrap();
    reopened
      .put(&k_after, b"warm-tail-once", PutCond::if_absent())
      .await
      .unwrap();
    assert!(vol.read_cnt() <= 1, "first append after reopen reads at most 1 tail page");

    vol.reset_counts();
    for i in 1..=5_usize {
      let k = ObjKey::parse(&format!("seq/after-reopen-{i}")).unwrap();
      let v = vec![0xA0_u8 + i as u8; 700 * i];
      reopened.put(&k, &v, PutCond::if_absent()).await.unwrap();
      assert_eq!(reopened.get(&k).await.unwrap().data, v);
    }
    // 5 gets = 5 reads, 5 appends = 0 reads -> exact total 5 reads.
    assert_eq!(vol.read_cnt(), 5);
  });
}
