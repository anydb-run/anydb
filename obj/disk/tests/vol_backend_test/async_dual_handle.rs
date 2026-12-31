use std::{cell::Cell, fs::File, rc::Rc, time::Duration};

use anydb_mock_obj::MemVolStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ObjKey, ObjStore, PutCond, UnsupportedPinned, VolKind, VolResult, VolStore,
};
use hio::{spawn_local, time::sleep};

use super::TempDir;

#[derive(Clone)]
struct DelayedVol {
  inner: MemVolStore,
  delay_ms: u64,
}

impl VolStore for DelayedVol {
  type PinnedFile = UnsupportedPinned;

  async fn read_at(&self, offset: u64, buf: &mut [u8]) -> VolResult<usize> {
    sleep(Duration::from_millis(self.delay_ms)).await;
    self.inner.read_at(offset, buf).await
  }
  async fn write_at(&self, offset: u64, data: &[u8]) -> VolResult<usize> {
    sleep(Duration::from_millis(self.delay_ms)).await;
    self.inner.write_at(offset, data).await
  }
  async fn flush(&self) -> VolResult<()> {
    sleep(Duration::from_millis(self.delay_ms)).await;
    self.inner.flush().await
  }
  async fn discard(&self, offset: u64, len: u64) -> VolResult<()> {
    self.inner.discard(offset, len).await
  }
  fn capacity_byte(&self) -> u64 {
    self.inner.capacity_byte()
  }
  async fn refresh_capacity(&self) -> VolResult<u64> {
    sleep(Duration::from_millis(self.delay_ms)).await;
    self.inner.refresh_capacity().await
  }
  fn align_byte(&self) -> u32 {
    self.inner.align_byte()
  }
  fn vol_kind(&self) -> VolKind {
    self.inner.vol_kind()
  }
}

#[hio::test]
async fn if194_dual_handle_rotation_and_nonblocking_async_writes() {
  let tmp = TempDir::new("if194_wal_sb_sync");
  let seg_bytes = 32 * 1024_u64;
  let img = tmp.0.join("shared.img");
  let f = File::create(&img).unwrap();
  f.set_len(1024 * 1024).unwrap();
  drop(f);

  let root = tmp.0.join("store");
  let s1 = DiskObjStore::open_with_raw_probe(DiskCfg::new(&root), Some(&img), seg_bytes)
    .await
    .unwrap();
  let s2 = DiskObjStore::open_with_raw_probe(DiskCfg::new(&root), Some(&img), seg_bytes)
    .await
    .unwrap();

  let mut written = Vec::new();
  // Alternate writes across s1/s2 and trigger at least 2 segment rotations (1 explicit seal + 1 auto).
  for i in 0..8_u32 {
    let k = ObjKey::parse(&format!("if194/k{i:02}")).unwrap();
    let v = vec![0x40_u8.wrapping_add(i as u8); 6000];
    let cond = PutCond::if_absent().with_codec(CodecKind::Raw);
    if i % 2 == 0 {
      s1.put(&k, &v, cond).await.unwrap();
    } else {
      s2.put(&k, &v, cond).await.unwrap();
    }
    written.push((k, v));
    if i == 1 {
      s1.seal_active_segment().await.unwrap();
    }
  }
  assert!(s1.active_seg_id() >= 2 || s2.active_seg_id() >= 2);
  assert!(!root.join("catalog").join("sb.seq").exists());
  drop(s1);
  drop(s2);

  let reopened = DiskObjStore::open(DiskCfg::new(&root)).await.unwrap();
  for (k, v) in &written {
    assert_eq!(reopened.get(k).await.unwrap().data, *v);
  }

  // Same-core timer task must advance while 100ms async I/O delay runs on put/delete/seal.
  let async_root = tmp.0.join("async_store");
  let mem = MemVolStore::new(640 * 1024, 4096).unwrap();
  let delayed = DelayedVol {
    inner: mem,
    delay_ms: 100,
  };
  let ds = DiskObjStore::open_with_vol_and_seg(DiskCfg::new(&async_root), delayed, 64 * 1024)
    .await
    .unwrap();
  let ticks = Rc::new(Cell::new(0_u32));
  let stop = Rc::new(Cell::new(false));
  let t_ticks = Rc::clone(&ticks);
  let t_stop = Rc::clone(&stop);
  let timer_task = spawn_local(async move {
    while !t_stop.get() {
      sleep(Duration::from_millis(10)).await;
      t_ticks.set(t_ticks.get() + 1);
    }
  });
  let k_delay = ObjKey::parse("if194/delayed").unwrap();
  ds.put(&k_delay, b"async-ok", PutCond::if_absent())
    .await
    .unwrap();
  ds.delete(&k_delay, DeleteCond::any()).await.unwrap();
  stop.set(true);
  timer_task.await.unwrap();
  assert!(
    ticks.get() >= 5,
    "same-core timer ticks={} blocked",
    ticks.get()
  );
}
