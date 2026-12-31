//! `hio_fs` implementation of the file scenes, plus 4 KiB Direct I/O and vectored batch scenes.

use std::{
  env::temp_dir,
  fs,
  hint::black_box,
  mem::take,
  path::{Path, PathBuf},
  process::id,
  rc::Rc,
};

use fastrand::Rng;
use hio::{
  buf::{ALIGN_4K, AlignedBuf, IoBuf},
  fs::IoClass,
};
use hio_fs::{IoSched, OpenOpt};

use super::{
  CHUNK, FILE_BYTE, RAND, RAND_CNT, TempFile, VEC_BATCH_BYTES, VEC_SEG_CNT, VEC_SEG_LEN, data_path,
  direct_data_path, direct_dir, ensure_data, ensure_direct_data, offset_li, reset_write_target,
  rolling_vec_off,
};
use crate::{
  ProfileMeta, Registry, RowMeta,
  base::{SyncCase, Work},
  rt::{hio_reactor, hio_rt::HioRt},
};

/// Meta tag of a page-cache buffered `hio_fs` row.
fn meta_buf() -> RowMeta {
  RowMeta::new("hio_fs 0.1", "bench", 1, hio_reactor(), false)
}

/// Meta tag of a Direct I/O `hio_fs` row.
fn meta_direct() -> RowMeta {
  RowMeta::new("hio_fs 0.1", "bench", 1, hio_reactor(), true)
}

/// Sequential 1 MiB sweep of the shared data file reusing one caller buffer.
struct SeqRead {
  /// Runtime of the scene.
  rt: HioRt,
  /// Buffer allocated once and recycled across batches.
  buf: Vec<u8>,
}

impl SeqRead {
  /// Builds the case with its pre-allocated buffer.
  fn new() -> Self {
    Self {
      rt: HioRt::new(),
      buf: vec![0_u8; CHUNK],
    }
  }
}

impl SyncCase for SeqRead {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn run(&mut self, _iter: u64) -> u64 {
    let driver = Rc::clone(self.rt.driver());
    let buf = take(&mut self.buf);
    let (buf, moved) = self.rt.drive(async move {
      ensure_data();
      let f = OpenOpt::new(driver)
        .read(true)
        .open(&data_path())
        .await
        .expect("hio open read");
      let mut moved = 0_u64;
      let mut buf = buf;
      while moved < FILE_BYTE {
        let (res, back) = f.read_at(buf, moved).await;
        let got = res.expect("hio seq read");
        buf = back;
        black_box(&buf[..got]);
        if got == 0 {
          break;
        }
        moved += got as u64;
      }
      f.close().await.expect("close");
      (buf, moved)
    });
    self.buf = buf;
    moved
  }
}

/// 4 KiB random reads over the hot page cache reusing one caller buffer.
struct RandRead {
  /// Runtime of the scene.
  rt: HioRt,
  /// Deterministic offset pattern.
  off_li: Rc<Vec<u64>>,
  /// Buffer allocated once and recycled across batches.
  buf: Vec<u8>,
}

impl RandRead {
  /// Builds the case with its pre-allocated buffer.
  fn new(off_li: Rc<Vec<u64>>) -> Self {
    Self {
      rt: HioRt::new(),
      off_li,
      buf: vec![0_u8; RAND],
    }
  }
}

impl SyncCase for RandRead {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn run(&mut self, iter: u64) -> u64 {
    let driver = Rc::clone(self.rt.driver());
    let off_li = Rc::clone(&self.off_li);
    let buf = take(&mut self.buf);
    let (buf, checksum) = self.rt.drive(async move {
      ensure_data();
      let f = OpenOpt::new(driver)
        .read(true)
        .open(&data_path())
        .await
        .expect("hio open rand");
      let mut buf = buf;
      let mut checksum = 0_usize;
      for i in 0..iter {
        let off = off_li[(i % RAND_CNT as u64) as usize];
        let (res, back) = f.read_exact_at(buf, off).await;
        res.expect("hio rand read");
        buf = back;
        checksum += usize::from(buf[0]);
      }
      f.close().await.expect("close");
      (buf, checksum)
    });
    black_box(checksum);
    self.buf = buf;
    iter * RAND as u64
  }
}

/// 4 KiB random Direct I/O reads bypassing the kernel page cache.
///
/// The scene only registers when the registration-time probe found a
/// filesystem that honours `O_DIRECT`/`F_NOCACHE`; there is no silent buffered
/// fallback, so the row always carries `direct = true` truthfully.
struct DirectRandRead {
  /// Runtime of the scene.
  rt: HioRt,
  /// Deterministic offset pattern.
  off_li: Rc<Vec<u64>>,
  /// Aligned buffer allocated once and recycled across batches.
  abuf: Option<AlignedBuf>,
}

impl DirectRandRead {
  /// Builds the case with its pre-allocated aligned buffer.
  fn new(off_li: Rc<Vec<u64>>) -> Self {
    Self {
      rt: HioRt::new(),
      off_li,
      abuf: Some(AlignedBuf::with_zeroed(ALIGN_4K)),
    }
  }
}

impl SyncCase for DirectRandRead {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn run(&mut self, iter: u64) -> u64 {
    let driver = Rc::clone(self.rt.driver());
    let off_li = Rc::clone(&self.off_li);
    let abuf = self.abuf.take().expect("direct read buffer");
    let (abuf, checksum) = self.rt.drive(async move {
      ensure_direct_data();
      let f = OpenOpt::new(driver)
        .read(true)
        .direct(true)
        .open(direct_data_path())
        .await
        .expect("hio direct read open");
      let mut abuf = abuf;
      let mut checksum = 0_usize;
      for i in 0..iter {
        let off = off_li[(i % RAND_CNT as u64) as usize];
        let (res, back) = f.read_exact_at(abuf, off).await;
        res.expect("hio direct rand read");
        abuf = back;
        checksum += usize::from(abuf.as_init()[0]);
      }
      f.close().await.expect("close");
      (abuf, checksum)
    });
    black_box(checksum);
    self.abuf = Some(abuf);
    iter * ALIGN_4K as u64
  }
}

/// Queue depth of the high-depth Direct I/O scene.
const DIRECT_QD: usize = 16;

/// Sixteen concurrent 4 KiB Direct I/O reads dispatched per round.
struct DirectQd16 {
  /// Runtime of the scene.
  rt: HioRt,
  /// Deterministic offset pattern.
  off_li: Rc<Vec<u64>>,
}

impl DirectQd16 {
  /// Builds the case over the shared offset pattern.
  fn new(off_li: Rc<Vec<u64>>) -> Self {
    Self {
      rt: HioRt::new(),
      off_li,
    }
  }
}

impl SyncCase for DirectQd16 {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn run(&mut self, iter: u64) -> u64 {
    let driver = Rc::clone(self.rt.driver());
    let off_li = Rc::clone(&self.off_li);
    self.rt.drive(async move {
      ensure_direct_data();
      let f = Rc::new(
        OpenOpt::new(driver)
          .read(true)
          .direct(true)
          .open(direct_data_path())
          .await
          .expect("hio direct qd16 open"),
      );
      // One aligned buffer per queue slot, allocated before the timed rounds
      // and recycled through every completion.
      let mut abuf_li: Vec<Option<AlignedBuf>> = (0..DIRECT_QD)
        .map(|_| Some(AlignedBuf::with_zeroed(ALIGN_4K)))
        .collect();
      for round in 0..iter {
        let mut join_li = Vec::with_capacity(DIRECT_QD);
        for slot in 0..DIRECT_QD {
          let f = Rc::clone(&f);
          let abuf = abuf_li[slot].take().expect("qd16 buffer slot");
          let off = off_li[((round * DIRECT_QD as u64 + slot as u64) % RAND_CNT as u64) as usize];
          join_li.push(hio::spawn_local(async move {
            let (res, abuf) = f.read_exact_at(abuf, off).await;
            res.expect("hio direct qd16 read");
            black_box(abuf.as_init()[0]);
            abuf
          }));
        }
        for (slot, join) in join_li.into_iter().enumerate() {
          abuf_li[slot] = Some(join.await.expect("hio direct qd16 task"));
        }
      }
      let f = Rc::try_unwrap(f).expect("direct qd16 file exclusive");
      f.close().await.expect("close");
      iter * DIRECT_QD as u64 * ALIGN_4K as u64
    })
  }
}

/// Seed of the pseudo-random Direct I/O write page payload.
const WRITE_SEED: u64 = 0x5eed_f00d;

/// Skip reason shared by the Direct I/O rows.
const DIRECT_SKIP: &str = "O_DIRECT/F_NOCACHE unavailable on the probed directory";

/// 4 KiB random Direct I/O writes bypassing the kernel page cache.
///
/// The page carries a deterministic pseudo-random payload instead of zeros:
/// some file systems short-circuit an all-zero page, which would hide the
/// device write cost from the row. The offset pattern comes from the same
/// generator as the read scenes, so both probe identical locations.
struct DirectRandWrite {
  /// Runtime of the scene.
  rt: HioRt,
  /// Deterministic offset pattern.
  off_li: Rc<Vec<u64>>,
  /// Filled aligned page rewritten at every offset.
  abuf: Option<AlignedBuf>,
}

impl DirectRandWrite {
  /// Builds the case with its pre-filled aligned page.
  fn new(off_li: Rc<Vec<u64>>) -> Self {
    let mut abuf = AlignedBuf::with_zeroed(ALIGN_4K);
    Rng::with_seed(WRITE_SEED).fill(abuf.as_mut_slice());
    Self {
      rt: HioRt::new(),
      off_li,
      abuf: Some(abuf),
    }
  }
}

impl SyncCase for DirectRandWrite {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn run(&mut self, iter: u64) -> u64 {
    let driver = Rc::clone(self.rt.driver());
    let off_li = Rc::clone(&self.off_li);
    let abuf = self.abuf.take().expect("direct write buffer");
    let abuf = self.rt.drive(async move {
      ensure_direct_data();
      let f = OpenOpt::new(driver)
        .write(true)
        .direct(true)
        .open(direct_data_path())
        .await
        .expect("hio direct write open");
      let mut abuf = abuf;
      for i in 0..iter {
        let off = off_li[(i % RAND_CNT as u64) as usize];
        let (res, back) = f.write_all_at(abuf, off).await;
        res.expect("hio direct rand write");
        abuf = back;
      }
      f.close().await.expect("close");
      abuf
    });
    self.abuf = Some(abuf);
    iter * ALIGN_4K as u64
  }
}

/// Sequential 1 MiB write sweep into a fresh target reusing one caller buffer.
struct SeqWrite {
  /// Runtime of the scene.
  rt: HioRt,
  /// Write target removed when the case drops.
  _guard: TempFile,
  /// Buffer allocated once and recycled across batches.
  buf: Vec<u8>,
}

impl SeqWrite {
  /// Builds the case and its cleanup guard.
  fn new() -> Self {
    Self {
      rt: HioRt::new(),
      _guard: TempFile(data_path().with_extension("out")),
      buf: vec![0x77_u8; CHUNK],
    }
  }
}

impl SyncCase for SeqWrite {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn run(&mut self, _iter: u64) -> u64 {
    let driver = Rc::clone(self.rt.driver());
    let buf = take(&mut self.buf);
    let (buf, moved) = self.rt.drive(async move {
      let path = data_path().with_extension("out");
      reset_write_target(&path);
      let f = OpenOpt::new(driver)
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path)
        .await
        .expect("hio create seq write");
      let mut buf = buf;
      for off in (0..FILE_BYTE).step_by(CHUNK) {
        let (res, back) = f.write_all_at(buf, off).await;
        res.expect("hio seq write");
        buf = back;
      }
      f.close().await.expect("close");
      (buf, FILE_BYTE)
    });
    self.buf = buf;
    moved
  }
}

/// Vectored 4x4 KiB write batch scheduled through `IoSched`.
struct WritevBatch {
  rt: HioRt,
  sched: Rc<IoSched>,
  path: PathBuf,
  /// Segment buffers allocated once and recycled across batches.
  seg_li: Vec<Vec<u8>>,
}

impl WritevBatch {
  fn new() -> Self {
    let path = temp_dir().join(format!("hio_bench_vec_{}.bin", id()));
    Self {
      rt: HioRt::new(),
      sched: Rc::new(IoSched::with_default()),
      path,
      seg_li: (0..VEC_SEG_CNT)
        .map(|_| vec![0x5a_u8; VEC_SEG_LEN])
        .collect(),
    }
  }
}

impl Drop for WritevBatch {
  fn drop(&mut self) {
    let _ = fs::remove_file(&self.path);
  }
}

impl SyncCase for WritevBatch {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn run(&mut self, iter: u64) -> u64 {
    let driver = Rc::clone(self.rt.driver());
    let sched = Rc::clone(&self.sched);
    let path: &Path = &self.path;
    let path_owned = path.to_path_buf();
    let seg_li = take(&mut self.seg_li);
    let (seg_li, work) = self.rt.drive(async move {
      let f = OpenOpt::new(driver)
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .open(&path_owned)
        .await
        .expect("open vec batch target");
      let mut seg_li = seg_li;
      for i in 0..iter {
        let off = rolling_vec_off(i);
        let (res, back) = sched.writev_at(IoClass::LATENCY, &f, seg_li, off).await;
        assert_eq!(res.expect("writev_at"), VEC_BATCH_BYTES as usize);
        seg_li = back;
      }
      f.close().await.expect("close vec batch");
      (seg_li, iter * VEC_BATCH_BYTES)
    });
    self.seg_li = seg_li;
    work
  }
}

/// Open and close of the shared data file.
struct OpenClose(HioRt);

impl SyncCase for OpenClose {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.0.profile_meta())
  }
  fn run(&mut self, iter: u64) -> u64 {
    let driver = Rc::clone(self.0.driver());
    self.0.drive(async move {
      ensure_data();
      let path = data_path();
      for _ in 0..iter {
        let f = OpenOpt::new(Rc::clone(&driver))
          .read(true)
          .open(&path)
          .await
          .expect("hio open");
        // The value closes the handle synchronously when it drops, exactly as
        // the `std`, `tokio` and `compio` seats do; an explicit `close().await`
        // would add a second scheduler round trip the rivals never pay.
        black_box(f);
      }
      iter
    })
  }
}

/// Registers the `hio_fs` scenes.
pub fn reg(reg: &mut Registry) {
  reg.set_meta(meta_buf());
  reg.sync_once(
    "fs/seq_read_1m",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", CHUNK as u64)],
    SeqRead::new,
  );
  reg.sync(
    "fs/rand_read_4k",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", RAND as u64)],
    || RandRead::new(Rc::new(offset_li())),
  );
  reg.sync_once(
    "fs/seq_write_1m",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", CHUNK as u64)],
    SeqWrite::new,
  );
  reg.sync("fs/open_close", Work::Op, Vec::new(), || {
    OpenClose(HioRt::new())
  });
  reg.set_meta(meta_direct());
  let direct_unit = vec![("file_b", FILE_BYTE), ("chunk_b", ALIGN_4K as u64)];
  if direct_dir().is_some() {
    reg.sync("fs/direct_rand_4k", Work::Byte, direct_unit.clone(), || {
      DirectRandRead::new(Rc::new(offset_li()))
    });
    reg.sync(
      "fs/direct_rand_4k_qd16",
      Work::Byte,
      vec![
        ("file_b", FILE_BYTE),
        ("chunk_b", ALIGN_4K as u64),
        ("qd", DIRECT_QD as u64),
      ],
      || DirectQd16::new(Rc::new(offset_li())),
    );
    reg.sync("fs/direct_rand_write_4k", Work::Byte, direct_unit, || {
      DirectRandWrite::new(Rc::new(offset_li()))
    });
  } else {
    reg.skip(
      "fs/direct_rand_4k",
      DirectRandRead::NAME,
      Work::Byte,
      direct_unit.clone(),
      DIRECT_SKIP,
    );
    reg.skip(
      "fs/direct_rand_4k_qd16",
      DirectQd16::NAME,
      Work::Byte,
      vec![
        ("file_b", FILE_BYTE),
        ("chunk_b", ALIGN_4K as u64),
        ("qd", DIRECT_QD as u64),
      ],
      DIRECT_SKIP,
    );
    reg.skip(
      "fs/direct_rand_write_4k",
      DirectRandWrite::NAME,
      Work::Byte,
      direct_unit,
      DIRECT_SKIP,
    );
  }
  reg.set_meta(meta_buf());
  reg.sync(
    "fs/writev_batch",
    Work::Byte,
    vec![
      ("seg_cnt", VEC_SEG_CNT as u64),
      ("batch_b", VEC_BATCH_BYTES),
    ],
    WritevBatch::new,
  );
}
