//! A scatter write on an appending handle must append instead of overwriting.
#![cfg(unix)]

use std::{
  cell::OnceCell,
  env,
  fs::{self, File, OpenOptions},
  future::Future,
  io::{Read, Write},
  os::fd::OwnedFd,
  pin::pin,
  process,
  rc::Rc,
  sync::atomic::{AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
  thread,
};

use hio_fsblock::{BlockFile, FsBlockHost, FsPool, op::file_writev_at};
use hio_trait::{AuxDrain, IoResult, RemoteWake};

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
      let pool = FsPool::start(NopWake, "hio-fsblock-append-test")?;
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

#[test]
fn writev_on_append_handle_appends() {
  if cfg!(miri) {
    // Miri isolation rejects opening a host file, so the append path itself is
    // covered by the native test and Miri still checks the pool and slab types.
    return;
  }
  // A per-process counter keeps the name unique without a wall clock, which
  // Miri isolation would reject.
  static SEQ: AtomicUsize = AtomicUsize::new(0);
  let stamp = SEQ.fetch_add(1, Ordering::Relaxed);
  let path = env::temp_dir().join(format!("hio-fsblock-append-{}-{stamp}.tmp", process::id()));
  {
    let mut file = OpenOptions::new()
      .create(true)
      .write(true)
      .truncate(true)
      .open(&path)
      .expect("the temporary file is creatable");
    file.write_all(b"head").expect("the prefix is writable");
  }

  let owner = Rc::new(());
  let host = TestHost {
    owner: Rc::clone(&owner),
    pool: OnceCell::new(),
  };
  let file = OpenOptions::new()
    .append(true)
    .open(&path)
    .expect("the temporary file reopens for appending");
  let fd: OwnedFd = file.into();
  let handle = BlockFile::from_owned_fd(fd, true, Rc::downgrade(&owner));

  // Offset zero on a non-appending handle would overwrite `head`; an appending
  // handle must place both segments at the end of the file instead.
  let (res, _buf) = block_on(
    file_writev_at(
      &host,
      &handle,
      [Vec::from(&b"one"[..]), Vec::from(&b"two"[..])],
      0,
    ),
    || {
      if let Ok(pool) = host.fs_pool() {
        let _ = pool.drain();
      }
    },
  );
  assert_eq!(res.expect("the scatter write succeeds"), 6);

  let mut got = Vec::new();
  File::open(&path)
    .expect("the temporary file is readable")
    .read_to_end(&mut got)
    .expect("the temporary file is readable");
  assert_eq!(got, b"headonetwo", "the vector must append to the file");
  let _ = fs::remove_file(&path);
}
