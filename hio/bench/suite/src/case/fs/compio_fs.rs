//! `compio::fs` implementation of the file scenes.

use std::{env::temp_dir, fs, hint::black_box, mem::take, path::PathBuf, process::id, rc::Rc};

use compio::{
  BufResult,
  fs::{File, OpenOptions},
  io::{AsyncReadAt, AsyncReadAtExt, AsyncWriteAt, AsyncWriteAtExt},
};

use super::{
  CHUNK, FILE_BYTE, RAND, RAND_CNT, TempFile, VEC_BATCH_BYTES, VEC_SEG_CNT, VEC_SEG_LEN, data_path,
  ensure_data, offset_li, reset_write_target, rolling_vec_off,
};
use crate::{
  Registry,
  base::{Drive, SyncCase, Work},
  rt::compio_rt::CompioRt,
};

/// Sequential 1 MiB sweep of the shared data file at growing offsets.
struct SeqRead(CompioRt, Vec<u8>);

impl SyncCase for SeqRead {
  const NAME: &'static str = "compio";
  fn run(&mut self, _iter: u64) -> u64 {
    let buf = take(&mut self.1);
    let (buf, moved) = self.0.drive(async move {
      ensure_data();
      let f = File::open(data_path()).await.unwrap();
      // Reuse the buffer `compio` hands back so the sweep measures the file
      // system path instead of one allocation per chunk.
      let mut buf = buf;
      let mut moved = 0_u64;
      while moved < FILE_BYTE {
        let BufResult(res, back) = f.read_at(buf, moved).await;
        let got = res.unwrap();
        black_box(back.as_slice());
        buf = back;
        if got == 0 {
          break;
        }
        moved += got as u64;
      }
      (buf, moved)
    });
    self.1 = buf;
    moved
  }
}

/// 4 KiB random reads over the hot page cache.
struct RandRead(CompioRt, Rc<Vec<u64>>, Vec<u8>);

impl SyncCase for RandRead {
  const NAME: &'static str = "compio";
  fn run(&mut self, iter: u64) -> u64 {
    let off_li = Rc::clone(&self.1);
    let buf = take(&mut self.2);
    let (buf, checksum) = self.0.drive(async move {
      ensure_data();
      let f = File::open(data_path()).await.unwrap();
      let mut buf = buf;
      let mut checksum = 0_usize;
      for i in 0..iter {
        let off = off_li[(i % RAND_CNT as u64) as usize];
        let BufResult(res, back) = f.read_exact_at(buf, off).await;
        checksum += usize::from(back.as_slice()[0]);
        res.unwrap();
        buf = back;
      }
      (buf, checksum)
    });
    black_box(checksum);
    self.2 = buf;
    iter * RAND as u64
  }
}

/// Sequential 1 MiB write sweep into a fresh target.
struct SeqWrite(CompioRt, TempFile, Vec<u8>);

impl SyncCase for SeqWrite {
  const NAME: &'static str = "compio";
  fn run(&mut self, _iter: u64) -> u64 {
    let path = self.1.0.clone();
    let buf = take(&mut self.2);
    let (buf, moved) = self.0.drive(async move {
      reset_write_target(&path);
      let mut f = File::create(&path).await.unwrap();
      let mut buf = buf;
      for off in (0..FILE_BYTE).step_by(CHUNK) {
        let BufResult(res, back) = f.write_at(buf, off).await;
        res.unwrap();
        buf = back;
      }
      f.close().await.unwrap();
      (buf, FILE_BYTE)
    });
    self.2 = buf;
    moved
  }
}

/// Vectored 4x4 KiB write batch at rolling offsets.
struct WritevBatch {
  rt: CompioRt,
  path: PathBuf,
  /// Segment buffers allocated once and recycled across batches.
  seg_li: Vec<Vec<u8>>,
}

impl WritevBatch {
  fn new() -> Self {
    Self {
      rt: CompioRt::new(),
      path: temp_dir().join(format!("hio_bench_compio_vec_{}.bin", id())),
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
  const NAME: &'static str = "compio";
  fn run(&mut self, iter: u64) -> u64 {
    // The compio adapter only drives `'static` bodies, so the target path is
    // cloned once per batch instead of borrowed.
    let path = self.path.clone();
    let seg_li = take(&mut self.seg_li);
    let (seg_li, work) = self.rt.drive(async move {
      let mut opt = OpenOptions::new();
      opt.read(true).write(true).create(true).truncate(true);
      let mut f = opt.open(&path).await.unwrap();
      // `Vec<Vec<u8>>` implements compio's `IoVectoredBuf`, so the batch keeps
      // the same four 4 KiB segments as the `hio` and `std` seats.
      let mut seg_li = seg_li;
      for i in 0..iter {
        let off = rolling_vec_off(i);
        let BufResult(res, back) = f.write_vectored_all_at(seg_li, off).await;
        res.expect("compio write_vectored_all_at");
        seg_li = back;
      }
      f.close().await.unwrap();
      (seg_li, iter * VEC_BATCH_BYTES)
    });
    self.seg_li = seg_li;
    work
  }
}

/// Open and close of the shared data file.
struct OpenClose(CompioRt);

impl SyncCase for OpenClose {
  const NAME: &'static str = "compio";
  fn run(&mut self, iter: u64) -> u64 {
    self.0.drive(async move {
      ensure_data();
      let path = data_path();
      for _ in 0..iter {
        black_box(File::open(&path).await.unwrap());
      }
      iter
    })
  }
}

/// Registers the `compio::fs` scenes.
pub fn reg(reg: &mut Registry) {
  reg.sync_once(
    "fs/seq_read_1m",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", CHUNK as u64)],
    || SeqRead(CompioRt::new(), vec![0_u8; CHUNK]),
  );
  reg.sync(
    "fs/rand_read_4k",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", RAND as u64)],
    || RandRead(CompioRt::new(), Rc::new(offset_li()), vec![0_u8; RAND]),
  );
  reg.sync_once(
    "fs/seq_write_1m",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", CHUNK as u64)],
    || {
      SeqWrite(
        CompioRt::new(),
        TempFile(data_path().with_extension("out")),
        vec![0x77_u8; CHUNK],
      )
    },
  );
  reg.sync("fs/open_close", Work::Op, Vec::new(), || {
    OpenClose(CompioRt::new())
  });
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
