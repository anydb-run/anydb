#![cfg(all(target_os = "linux", feature = "fs"))]
#![cfg(not(miri))]

//! Integration tests of the Linux `epoll` file-system layer.
//!
//! The disk pool runs every call on its worker thread, so the tests drive the
//! whole operation through `hio_exec` and never poll a future by hand.

use std::rc::Rc;

use hio_epoll::EpollPlatform;
use hio_exec::Executor;
use hio_test_support::tmp_path;
use hio_trait::{Advise, DriverCfg, FsDriver, FsExtDriver, OpenOpt, PathView, Platform, SyncMode};

#[test]
fn file_lifecycle_round_trip() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  let dir = tmp_path("fs");
  let path = dir.join("data.bin");
  let view = PathView::from(path.as_path());
  exec.block_on(async {
    driver
      .fs_mkdir_all(PathView::from(dir.as_path()))
      .await
      .expect("create the directory");
    let opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create(true)
      .with_truncate(true);
    let file = driver.file_open(view, opt).await.expect("open the file");
    let (res, _buf) = driver.file_write_at(&file, b"hello".to_vec(), 0).await;
    assert_eq!(res.expect("write the payload"), 5);
    driver
      .file_sync(&file, SyncMode::Full)
      .await
      .expect("flush the file");
    let st = driver.file_stat(&file).await.expect("read the file stat");
    assert_eq!(st.size, 5);
    assert!(st.is_file);
    let (res, buf) = driver.file_read_at(&file, vec![0u8; 8], 0).await;
    assert_eq!(res.expect("read the payload"), 5);
    assert_eq!(&buf[..5], b"hello");
    driver.file_set_len(&file, 2).await.expect("truncate");
    driver
      .file_advise(&file, 0, 4096, Advise::Sequential)
      .await
      .expect("advise the range");
    driver
      .file_alloc(&file, 0, 4096)
      .await
      .expect("reserve the range");
    driver.file_close(file).await.expect("close the file");
    let st = driver.fs_stat(view).await.expect("stat by path");
    assert_eq!(st.size, 2);
    let renamed = dir.join("renamed.bin");
    driver
      .fs_rename(view, PathView::from(renamed.as_path()))
      .await
      .expect("rename the file");
    let entry_li = driver
      .fs_read_dir(PathView::from(dir.as_path()))
      .await
      .expect("list the directory");
    assert!(
      entry_li
        .iter()
        .any(|entry| entry.name_str() == Some("renamed.bin"))
    );
    driver
      .fs_sync_dir(PathView::from(dir.as_path()))
      .await
      .expect("flush the directory");
    driver
      .fs_unlink(PathView::from(renamed.as_path()))
      .await
      .expect("remove the file");
    driver
      .fs_rmdir(PathView::from(dir.as_path()))
      .await
      .expect("remove the directory");
  });
}

#[test]
fn ext_lock_link_and_time_round_trip() {
  let (driver, _wake) = EpollPlatform::new_driver(&DriverCfg::new()).expect("create the driver");
  let exec = Executor::new(Rc::clone(&driver));
  let dir = tmp_path("fs_ext");
  let path = dir.join("ext.bin");
  let link = dir.join("ext.link");
  let hard = dir.join("ext.hard");
  exec.block_on(async {
    driver
      .fs_mkdir_all(PathView::from(dir.as_path()))
      .await
      .expect("create the directory");
    let opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create(true);
    let file = driver
      .file_open(PathView::from(path.as_path()), opt)
      .await
      .expect("open the file");
    let (res, _buf) = driver.file_write_at(&file, b"payload".to_vec(), 0).await;
    assert_eq!(res.expect("write the payload"), 7);
    assert!(
      driver
        .file_try_lock_range(&file, 0, 7, true)
        .await
        .expect("take the lock")
    );
    driver
      .file_unlock_range(&file, 0, 7)
      .await
      .expect("release the lock");
    driver
      .fs_symlink(
        PathView::from(path.as_path()),
        PathView::from(link.as_path()),
      )
      .await
      .expect("create the symlink");
    let target = driver
      .fs_read_link(PathView::from(link.as_path()))
      .await
      .expect("read the symlink");
    assert_eq!(target.as_view().as_path(), path.as_path());
    driver
      .fs_hard_link(
        PathView::from(path.as_path()),
        PathView::from(hard.as_path()),
      )
      .await
      .expect("create the hard link");
    let st = driver
      .fs_stat(PathView::from(path.as_path()))
      .await
      .expect("stat the linked file");
    assert!(st.nlink >= 2, "the hard link must raise the link count");
    let atime = 1_000_000_000_000_000_000i64;
    let mtime = 1_500_000_000_000_000_000i64;
    driver
      .fs_set_time(PathView::from(path.as_path()), Some(atime), Some(mtime))
      .await
      .expect("set the timestamps");
    let st = driver
      .fs_stat(PathView::from(path.as_path()))
      .await
      .expect("stat after the update");
    assert_eq!(st.mtime_ns / 1_000_000_000, 1_500_000_000);
    let (res, buf) = driver.file_read_at(&file, vec![0u8; 8], 0).await;
    assert_eq!(res.expect("read the payload"), 7);
    assert_eq!(&buf[..7], b"payload");
    driver.file_close(file).await.expect("close the file");
    driver
      .fs_unlink(PathView::from(link.as_path()))
      .await
      .expect("remove the symlink");
    driver
      .fs_unlink(PathView::from(hard.as_path()))
      .await
      .expect("remove the hard link");
    driver
      .fs_unlink(PathView::from(path.as_path()))
      .await
      .expect("remove the file");
    driver
      .fs_rmdir(PathView::from(dir.as_path()))
      .await
      .expect("remove the directory");
  });
}

#[test]
fn inline_open_false_disables_pool_inline_arming() {
  let (driver, _wake) =
    EpollPlatform::new_driver(&DriverCfg::new().with_inline_open(false)).expect("create driver");
  let exec = Executor::new(Rc::clone(&driver));
  let dir = tmp_path("fs_inline_off");
  let path = dir.join("data.bin");
  exec.block_on(Box::pin(async {
    driver
      .fs_mkdir_all(PathView::from(dir.as_path()))
      .await
      .expect("create the directory");
    let opt = OpenOpt::new()
      .with_read(true)
      .with_write(true)
      .with_create(true)
      .with_truncate(true);
    let file = driver
      .file_open(PathView::from(path.as_path()), opt)
      .await
      .expect("open the file with inline_open=false");
    assert!(
      !driver.fs_pool().expect("pool started").open_inline_now(),
      "inline_open=false must prevent arming core-thread inline opens"
    );
    driver.file_close(file).await.expect("close the file");
    driver
      .fs_unlink(PathView::from(path.as_path()))
      .await
      .expect("remove the file");
    driver
      .fs_rmdir(PathView::from(dir.as_path()))
      .await
      .expect("remove the directory");
  }));
}
