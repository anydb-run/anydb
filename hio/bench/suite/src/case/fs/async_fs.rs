//! Shared buffered file scenes of `tokio::fs` and `smol::fs`.
//!
//! Both backends expose the same async file surface, so the four scene cases
//! and their registration are written once and instantiated twice. The macro
//! keeps every implementation tag and scene id unchanged.

/// Emits the four buffered file scenes of one async backend.
///
/// `$fs` and `$io` alias the backend modules, `$rt` names its runtime adapter,
/// `$mk` builds that adapter, and `$name` is the implementation tag.
macro_rules! async_fs_case {
  ($fs:ident, $io:ident, $rt:ident, $mk:expr, $name:literal) => {
    use std::{hint::black_box, io::SeekFrom, mem::take};

    use $fs::File;
    use $io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

    use crate::{
      Registry,
      base::{Drive, SyncCase, Work},
      case::fs::{
        CHUNK, FILE_BYTE, RAND, RAND_CNT, TempFile, data_path, ensure_data, offset_li,
        reset_write_target,
      },
    };

    /// Sequential 1 MiB sweep of the shared data file.
    struct SeqRead($rt, Vec<u8>);

    impl SyncCase for SeqRead {
      const NAME: &'static str = $name;
      fn run(&mut self, _iter: u64) -> u64 {
        let buf = take(&mut self.1);
        let (buf, moved) = self.0.drive(async move {
          ensure_data();
          let mut f = File::open(data_path()).await.unwrap();
          let mut buf = buf;
          let mut moved = 0_u64;
          loop {
            let got = f.read(&mut buf).await.unwrap();
            if got == 0 {
              break;
            }
            black_box(&buf[..got]);
            moved += got as u64;
          }
          (buf, moved)
        });
        self.1 = buf;
        moved
      }
    }

    /// 4 KiB random reads over the hot page cache.
    struct RandRead($rt, std::rc::Rc<Vec<u64>>, Vec<u8>);

    impl SyncCase for RandRead {
      const NAME: &'static str = $name;
      fn run(&mut self, iter: u64) -> u64 {
        let off_li = std::rc::Rc::clone(&self.1);
        let buf = take(&mut self.2);
        let (buf, checksum) = self.0.drive(async move {
          ensure_data();
          let mut f = File::open(data_path()).await.unwrap();
          let mut buf = buf;
          let mut checksum = 0_usize;
          for i in 0..iter {
            let off = off_li[(i % RAND_CNT as u64) as usize];
            f.seek(SeekFrom::Start(off)).await.unwrap();
            let mut filled = 0;
            while filled < RAND {
              let got = f.read(&mut buf[filled..]).await.unwrap();
              assert!(got > 0, "unexpected EOF in rand read");
              filled += got;
            }
            checksum += usize::from(buf[0]);
          }
          (buf, checksum)
        });
        black_box(checksum);
        self.2 = buf;
        iter * RAND as u64
      }
    }

    /// Sequential 1 MiB write sweep into a fresh target.
    struct SeqWrite($rt, TempFile, Vec<u8>);

    impl SyncCase for SeqWrite {
      const NAME: &'static str = $name;
      fn run(&mut self, _iter: u64) -> u64 {
        let path = self.1.0.clone();
        let buf = take(&mut self.2);
        let (buf, moved) = self.0.drive(async move {
          reset_write_target(&path);
          let mut f = File::create(&path).await.unwrap();
          for _ in 0..FILE_BYTE / CHUNK as u64 {
            f.write_all(&buf).await.unwrap();
          }
          (buf, FILE_BYTE)
        });
        self.2 = buf;
        moved
      }
    }

    /// Open and close of the shared data file.
    struct OpenClose($rt);

    impl SyncCase for OpenClose {
      const NAME: &'static str = $name;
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

    /// Registers the buffered file scenes of this backend.
    pub fn reg(reg: &mut Registry) {
      reg.sync_once(
        "fs/seq_read_1m",
        Work::Byte,
        vec![("file_b", FILE_BYTE), ("chunk_b", CHUNK as u64)],
        || SeqRead($mk(), vec![0_u8; CHUNK]),
      );
      reg.sync(
        "fs/rand_read_4k",
        Work::Byte,
        vec![("file_b", FILE_BYTE), ("chunk_b", RAND as u64)],
        || RandRead($mk(), std::rc::Rc::new(offset_li()), vec![0_u8; RAND]),
      );
      reg.sync_once(
        "fs/seq_write_1m",
        Work::Byte,
        vec![("file_b", FILE_BYTE), ("chunk_b", CHUNK as u64)],
        || {
          SeqWrite(
            $mk(),
            TempFile(data_path().with_extension("out")),
            vec![0x77_u8; CHUNK],
          )
        },
      );
      reg.sync("fs/open_close", Work::Op, Vec::new(), || OpenClose($mk()));
    }
  };
}

pub(crate) use async_fs_case;
