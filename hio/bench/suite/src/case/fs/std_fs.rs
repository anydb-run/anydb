//! Blocking `std::fs` baseline of the file scenes.

use std::{
  array::from_fn,
  env::temp_dir,
  fs,
  hint::black_box,
  io::{IoSlice, Read, Seek, SeekFrom, Write},
  path::PathBuf,
  process::id,
};

use fs::{File, OpenOptions};

use super::{
  CHUNK, FILE_BYTE, RAND, RAND_CNT, TempFile, VEC_BATCH_BYTES, VEC_SEG_CNT, VEC_SEG_LEN, data_path,
  ensure_data, offset_li, reset_write_target, rolling_vec_off,
};
use crate::{
  Registry,
  base::{SyncCase, Work},
};

/// Sequential 1 MiB sweep of the shared data file.
struct SeqRead(Vec<u8>);

impl SyncCase for SeqRead {
  const NAME: &'static str = "std";
  fn run(&mut self, _iter: u64) -> u64 {
    ensure_data();
    let mut f = File::open(data_path()).unwrap();
    let mut moved = 0_u64;
    loop {
      let got = f.read(&mut self.0).unwrap();
      if got == 0 {
        break;
      }
      black_box(&self.0[..got]);
      moved += got as u64;
    }
    moved
  }
}

/// 4 KiB random reads over the hot page cache.
struct RandRead(Vec<u8>, Vec<u64>);

impl SyncCase for RandRead {
  const NAME: &'static str = "std";
  fn run(&mut self, iter: u64) -> u64 {
    ensure_data();
    let mut f = File::open(data_path()).unwrap();
    let mut checksum = 0_usize;
    for i in 0..iter {
      let off = self.1[(i % RAND_CNT as u64) as usize];
      f.seek(SeekFrom::Start(off)).unwrap();
      let mut filled = 0;
      while filled < RAND {
        let got = f.read(&mut self.0[filled..]).unwrap();
        assert!(got > 0, "unexpected EOF in std rand read");
        filled += got;
      }
      checksum += usize::from(self.0[0]);
    }
    black_box(checksum);
    iter * RAND as u64
  }
}

/// Sequential 1 MiB write sweep into a fresh target.
struct SeqWrite(Vec<u8>, TempFile);

impl SyncCase for SeqWrite {
  const NAME: &'static str = "std";
  fn run(&mut self, _iter: u64) -> u64 {
    let path = data_path().with_extension("out");
    reset_write_target(&path);
    let mut f = File::create(&self.1.0).unwrap();
    for _ in 0..FILE_BYTE / CHUNK as u64 {
      f.write_all(&self.0).unwrap();
    }
    FILE_BYTE
  }
}

/// Open and close of the shared data file.
struct OpenClose;

impl SyncCase for OpenClose {
  const NAME: &'static str = "std";
  fn run(&mut self, iter: u64) -> u64 {
    ensure_data();
    let path = data_path();
    for _ in 0..iter {
      black_box(File::open(&path).unwrap());
    }
    iter
  }
}

/// Vectored 4x4 KiB write batch via `std::io::Write::write_vectored`.
struct WritevBatch {
  path: PathBuf,
  buf_li: [Vec<u8>; VEC_SEG_CNT],
}

impl WritevBatch {
  fn new() -> Self {
    Self {
      path: temp_dir().join(format!("hio_bench_std_vec_{}.bin", id())),
      buf_li: from_fn(|_| vec![0x5a_u8; VEC_SEG_LEN]),
    }
  }
}

impl Drop for WritevBatch {
  fn drop(&mut self) {
    let _ = fs::remove_file(&self.path);
  }
}

impl SyncCase for WritevBatch {
  const NAME: &'static str = "std";
  fn run(&mut self, iter: u64) -> u64 {
    let mut f = OpenOptions::new()
      .read(true)
      .write(true)
      .create(true)
      .truncate(true)
      .open(&self.path)
      .unwrap();
    let slice_li: [IoSlice<'_>; VEC_SEG_CNT] = [
      IoSlice::new(&self.buf_li[0]),
      IoSlice::new(&self.buf_li[1]),
      IoSlice::new(&self.buf_li[2]),
      IoSlice::new(&self.buf_li[3]),
    ];
    for i in 0..iter {
      f.seek(SeekFrom::Start(rolling_vec_off(i))).unwrap();
      let mut off = 0_usize;
      while off < VEC_BATCH_BYTES as usize {
        // Fallback sequentially after short write_vectored if kernel returns partial.
        if off == 0 {
          let n = f.write_vectored(&slice_li).unwrap();
          assert!(n > 0);
          off += n;
        } else {
          let seg_idx = off / VEC_SEG_LEN;
          let seg_off = off % VEC_SEG_LEN;
          let n = f.write(&self.buf_li[seg_idx][seg_off..]).unwrap();
          assert!(n > 0);
          off += n;
        }
      }
    }
    iter * VEC_BATCH_BYTES
  }
}

/// Registers the `std::fs` scenes.
pub fn reg(reg: &mut Registry) {
  reg.sync_once(
    "fs/seq_read_1m",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", CHUNK as u64)],
    || SeqRead(vec![0; CHUNK]),
  );
  reg.sync(
    "fs/rand_read_4k",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", RAND as u64)],
    || RandRead(vec![0; RAND], offset_li()),
  );
  reg.sync_once(
    "fs/seq_write_1m",
    Work::Byte,
    vec![("file_b", FILE_BYTE), ("chunk_b", CHUNK as u64)],
    || {
      SeqWrite(
        vec![0x77; CHUNK],
        TempFile(data_path().with_extension("out")),
      )
    },
  );
  reg.sync("fs/open_close", Work::Op, Vec::new(), || OpenClose);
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
