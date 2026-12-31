//! Scatter reads and writes with a vector wider than the inline table.
#![cfg(unix)]

use std::{
  cell::OnceCell,
  env,
  fs::{self, File, OpenOptions},
  future::Future,
  io::{Read, Write},
  os::fd::OwnedFd,
  path::{Path, PathBuf},
  pin::pin,
  process,
  rc::Rc,
  sync::atomic::{AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
  thread,
};

use hio_fsblock::{
  BlockFile, FsBlockHost, FsPool,
  op::{file_readv_at, file_writev_at},
};
use hio_trait::{AuxDrain, IoResult, RemoteWake};

/// Segments in the vector, chosen above the pool's inline table.
const SEG_CNT: usize = 12;

/// Segment length.
const SEG_LEN: usize = 4;

/// Wake handle of a pool whose future is re-polled by a test loop.
#[derive(Clone, Copy)]
struct NopWake;

impl RemoteWake for NopWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Loop state the generic file operations reach through [`FsBlockHost`].
struct TestHost {
  /// Owner shared with the adopted file handles.
  owner: Rc<()>,
  /// Disk pool started on the first operation.
  pool: OnceCell<Rc<FsPool>>,
}

impl FsBlockHost for TestHost {
  type Owner = ();

  fn owner(&self) -> &Rc<Self::Owner> {
    &self.owner
  }

  fn fs_pool_started(&self) -> bool {
    self.pool.get().is_some()
  }

  fn fs_pool(&self) -> IoResult<&Rc<FsPool>> {
    if self.pool.get().is_none() {
      let pool = FsPool::start(NopWake, "hio-fsblock-scatter-test")?;
      let _ = self.pool.set(pool);
    }
    Ok(self.pool.get().expect("the pool was just stored"))
  }
}

/// Drives one future to completion, draining the pool on every pending poll.
fn block_on<F: Future>(future: F, tick: impl Fn()) -> F::Output {
  let mut future = pin!(future);
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..10_000_000 {
    match future.as_mut().poll(&mut cx) {
      Poll::Ready(out) => return out,
      Poll::Pending => {
        tick();
        thread::yield_now();
      }
    }
  }
  panic!("the disk worker did not finish in time");
}

/// Creates one uniquely named temporary file with `content`.
fn temp_file(tag: &str, content: &[u8]) -> PathBuf {
  static SEQ: AtomicUsize = AtomicUsize::new(0);
  let stamp = SEQ.fetch_add(1, Ordering::Relaxed);
  let path = env::temp_dir().join(format!("hio-fsblock-{tag}-{}-{stamp}.tmp", process::id()));
  let mut file = OpenOptions::new()
    .create(true)
    .write(true)
    .truncate(true)
    .open(&path)
    .expect("the temporary file is creatable");
  file.write_all(content).expect("the prefix is writable");
  path
}

/// Builds a host and one handle over `path` opened as `read`.
fn read_handle(path: &Path) -> (TestHost, BlockFile<()>) {
  let owner = Rc::new(());
  let host = TestHost {
    owner: Rc::clone(&owner),
    pool: OnceCell::new(),
  };
  let fd: OwnedFd = File::open(path)
    .expect("the temporary file is readable")
    .into();
  let handle = BlockFile::from_owned_fd(fd, false, Rc::downgrade(&owner));
  (host, handle)
}

#[test]
fn readv_spills_above_the_inline_table() {
  if cfg!(miri) {
    return;
  }
  let content: Vec<u8> = (0..SEG_CNT * SEG_LEN).map(|i| i as u8).collect();
  let path = temp_file("readv", &content);
  let (host, handle) = read_handle(&path);

  let buf_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0u8; SEG_LEN]).collect();
  let (res, buf_li) = block_on(file_readv_at(&host, &handle, buf_li, 0), || {
    let _ = host.fs_pool().map(|pool| pool.drain());
  });
  assert_eq!(res.expect("the scatter read succeeds"), content.len());
  for (idx, seg) in buf_li.iter().enumerate() {
    assert_eq!(seg.as_slice(), &content[idx * SEG_LEN..(idx + 1) * SEG_LEN]);
  }
  let _ = fs::remove_file(&path);
}

#[test]
fn writev_spills_above_the_inline_table() {
  if cfg!(miri) {
    return;
  }
  let content: Vec<u8> = (0..SEG_CNT * SEG_LEN)
    .map(|i| (i as u8).wrapping_mul(3))
    .collect();
  let path = temp_file("writev", b"");
  let owner = Rc::new(());
  let host = TestHost {
    owner: Rc::clone(&owner),
    pool: OnceCell::new(),
  };
  let fd: OwnedFd = OpenOptions::new()
    .write(true)
    .open(&path)
    .expect("the temporary file is writable")
    .into();
  let handle = BlockFile::from_owned_fd(fd, false, Rc::downgrade(&owner));

  let seg_li: Vec<Vec<u8>> = content.chunks(SEG_LEN).map(<[u8]>::to_vec).collect();
  let (res, _) = block_on(file_writev_at(&host, &handle, seg_li, 0), || {
    let _ = host.fs_pool().map(|pool| pool.drain());
  });
  assert_eq!(res.expect("the scatter write succeeds"), content.len());

  let mut got = Vec::new();
  File::open(&path)
    .expect("the temporary file is readable")
    .read_to_end(&mut got)
    .expect("the temporary file is readable");
  assert_eq!(got, content);
  let _ = fs::remove_file(&path);
}
