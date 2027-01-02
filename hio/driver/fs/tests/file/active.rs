use std::{
  future::Future,
  path::PathBuf,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use hio_fs::{
  ActiveOpenOpt, bind_active_driver, swap_active_driver, try_active_concrete_driver,
  try_active_driver,
};
use hio_mock::MockDriver;
use hio_trait::{ErrorKind, IoError};

use super::{block_on_mock, new_driver};

#[test]
fn active_driver_exposes_concrete_rename_sync_and_set_len() {
  let (driver, _wake) = new_driver();
  let prev = swap_active_driver(Some(bind_active_driver(Rc::clone(&driver))));
  struct Restore(Option<Rc<dyn hio_fs::ActiveDriver>>);
  impl Drop for Restore {
    fn drop(&mut self) {
      let _ = swap_active_driver(self.0.take());
    }
  }
  let _restore = Restore(prev);

  let resolved = try_active_concrete_driver::<MockDriver>().expect("concrete MockDriver recovers");
  assert!(Rc::ptr_eq(&resolved, &driver));
  let active = try_active_driver().expect("active driver installed");

  let path_a = PathBuf::from("/w/active_a.bin");
  let path_b = PathBuf::from("/w/active_b.bin");
  let handle = block_on_mock(
    &driver,
    active.open(
      path_a.clone(),
      ActiveOpenOpt {
        read: true,
        write: true,
        create: true,
        truncate: true,
      },
    ),
  )
  .expect("open active file");

  let (res, _) = block_on_mock(&driver, handle.write_all_at(b"hello world".to_vec(), 0));
  res.expect("write_all_at succeeds");
  block_on_mock(&driver, handle.sync_data()).expect("sync_data succeeds");
  block_on_mock(&driver, handle.set_len(5)).expect("set_len truncates cleanly");
  let got = block_on_mock(&driver, handle.read_to_end(0, 64)).expect("read_to_end succeeds");
  assert_eq!(got, b"hello");

  // An in-flight ActiveFile operation blocks close() with WouldBlock and
  // releases the guard cleanly once cancelled or completed.
  {
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    let mut pending_read = pin!(handle.read_to_end(0, 64));
    if pending_read.as_mut().poll(&mut cx).is_pending() {
      let close_err = block_on_mock(&driver, handle.close()).expect_err("close while active fails");
      assert_eq!(close_err.kind(), ErrorKind::WouldBlock);
    }
  }

  block_on_mock(&driver, handle.close()).expect("close succeeds once active op drops");
  let after_close = block_on_mock(&driver, handle.sync_data()).expect_err("sync after close");
  assert_eq!(after_close, IoError::closed());

  block_on_mock(&driver, active.rename(path_a.clone(), path_b.clone())).expect("rename succeeds");
  block_on_mock(&driver, active.sync_dir(PathBuf::from("/w"))).expect("sync_dir succeeds");
  let st = block_on_mock(&driver, active.metadata(path_b.clone())).expect("metadata succeeds");
  assert_eq!(st.size, 5);
  block_on_mock(&driver, active.remove_file_if_exists(path_b.clone()))
    .expect("remove existing succeeds");
  block_on_mock(&driver, active.remove_file_if_exists(path_b))
    .expect("remove missing is idempotent Ok");
}
