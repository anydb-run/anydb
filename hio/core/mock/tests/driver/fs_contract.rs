//! File system coverage of the mock backend: file handles, directories,
//! renames and send-file transfers.

use std::{io::ErrorKind, path::Path, time::Duration};

use hio_mock::MockDriver;
use hio_trait::{
  Advise, DriverCfg, FsDriver, FsExtDriver, IntoPathView, IoDriver, OpenOpt, SendFileDriver,
  SyncMode, TcpDriver,
};

use super::block_on;

#[test]
fn fs_direct_gate() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  driver.set_direct_io(false);
  assert!(!driver.cap().direct_io);
  let path = Path::new("/direct.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true)
    .with_direct(true);
  let err =
    block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect_err("direct refused");
  assert_eq!(err.kind(), ErrorKind::Unsupported);

  driver.set_direct_io(true);
  assert!(driver.cap().direct_io);
  block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("direct accepted");
}

#[test]
fn fs_file_lifecycle() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  block_on(
    &driver,
    driver.fs_mkdir(Path::new("/data").into_path_view()),
  )
  .expect("mkdir");
  block_on(
    &driver,
    driver.fs_mkdir_all(Path::new("/data/sub/deep").into_path_view()),
  )
  .expect("mkdir all");

  let path = Path::new("/data/sub/deep/file.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  let file = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open");

  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"hello".to_vec(), 0));
  assert_eq!(res.expect("write"), 5);
  let stat = block_on(&driver, driver.file_stat(&file)).expect("stat");
  assert_eq!(stat.size, 5);
  assert!(stat.is_file);
  assert!(!stat.is_dir);

  block_on(&driver, driver.file_sync(&file, SyncMode::Full)).expect("sync");
  block_on(&driver, driver.file_alloc(&file, 0, 4096)).expect("alloc");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat after alloc")
      .size,
    5
  );

  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 16], 0));
  assert_eq!(res.expect("read"), 5);
  assert_eq!(&buf[..5], b"hello");

  block_on(&driver, driver.file_set_len(&file, 8)).expect("set len");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat after set len")
      .size,
    8
  );
  block_on(&driver, driver.file_advise(&file, 0, 8, Advise::Sequential)).expect("advise");

  let err = block_on(
    &driver,
    driver.file_open(
      path.into_path_view(),
      OpenOpt::new().with_write(true).with_create_new(true),
    ),
  )
  .expect_err("existing file");
  assert_eq!(err.kind(), ErrorKind::AlreadyExists);

  block_on(&driver, driver.file_close(file)).expect("close");
  let err = block_on(
    &driver,
    driver.file_open(
      Path::new("/data/sub/deep/none.bin").into_path_view(),
      OpenOpt::new().with_read(true),
    ),
  )
  .expect_err("missing file");
  assert_eq!(err.kind(), ErrorKind::NotFound);
}

#[test]
fn fs_empty_write_keeps_size_and_mtime() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/empty.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  let file = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open");
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"abc".to_vec(), 0));
  assert_eq!(res.expect("seed write"), 3);
  driver.advance_clock(Duration::from_millis(5));
  let before = block_on(&driver, driver.file_stat(&file)).expect("stat before");

  let (res, buf) = block_on(&driver, driver.file_write_at(&file, Vec::new(), 8));
  assert_eq!(res.expect("empty write"), 0);
  assert!(
    buf.is_empty(),
    "empty write hands the buffer back untouched"
  );
  let (res, _buf) = block_on(&driver, driver.file_writev_at(&file, [b"".as_slice()], 8));
  assert_eq!(res.expect("empty vector write"), 0);

  let after = block_on(&driver, driver.file_stat(&file)).expect("stat after");
  assert_eq!(after.size, 3, "an empty write must not extend the file");
  assert_eq!(after.mtime_ns, before.mtime_ns, "mtime must not move");
  assert_eq!(after.ctime_ns, before.ctime_ns, "ctime must not move");
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 4], 0));
  assert_eq!(res.expect("read back"), 3);
  assert_eq!(&buf[..3], b"abc");

  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"z".to_vec(), 8));
  assert_eq!(res.expect("write past the tail"), 1);
  let stat = block_on(&driver, driver.file_stat(&file)).expect("stat after gap write");
  assert_eq!(stat.size, 9);
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 9], 0));
  assert_eq!(res.expect("read gap"), 9);
  assert_eq!(&buf[..3], b"abc");
  assert!(
    buf[3..8].iter().all(|&byte| byte == 0),
    "gap is zero filled"
  );
  assert_eq!(buf[8], b'z');
}

#[test]
fn fs_length_overflow_is_rejected() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/limit.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  let file = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open");
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"abc".to_vec(), 0));
  assert_eq!(res.expect("seed write"), 3);
  driver.advance_clock(Duration::from_millis(5));
  let before = block_on(&driver, driver.file_stat(&file)).expect("stat before");

  let over = (isize::MAX as u64) + 1;
  let err = block_on(&driver, driver.file_set_len(&file, over)).expect_err("set len over");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let err = block_on(&driver, driver.file_alloc(&file, 0, over)).expect_err("alloc over");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  let (res, buf) = block_on(
    &driver,
    driver.file_write_at(&file, b"x".to_vec(), isize::MAX as u64),
  );
  let err = res.expect_err("write over");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
  assert_eq!(buf, b"x".to_vec(), "rejected write hands the buffer back");
  let (res, _buf) = block_on(
    &driver,
    driver.file_writev_at(&file, [b"x".as_slice()], isize::MAX as u64),
  );
  let err = res.expect_err("vector write over");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);

  let after = block_on(&driver, driver.file_stat(&file)).expect("stat after");
  assert_eq!(after.size, 3, "rejected writes must not change the size");
  assert_eq!(after.mtime_ns, before.mtime_ns, "mtime must not move");
  assert_eq!(after.ctime_ns, before.ctime_ns, "ctime must not move");
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 4], 0));
  assert_eq!(res.expect("read back"), 3);
  assert_eq!(&buf[..3], b"abc");

  block_on(&driver, driver.file_alloc(&file, 0, 8192)).expect("alloc in range");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat after alloc")
      .size,
    3,
    "preallocation may not change the file length"
  );
}

#[test]
fn fs_append_truncate() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/append.log");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true)
    .with_append(true);
  let file = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open append");
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"ab".to_vec(), 0));
  assert_eq!(res.expect("first append"), 2);
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"cd".to_vec(), 0));
  assert_eq!(res.expect("second append"), 2);
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat")
      .size,
    4
  );
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 8], 0));
  assert_eq!(res.expect("read"), 4);
  assert_eq!(&buf[..4], b"abcd");
  block_on(&driver, driver.file_close(file)).expect("close append");

  let opt = OpenOpt::new().with_write(true).with_truncate(true);
  let file =
    block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open truncate");
  assert_eq!(
    block_on(&driver, driver.file_stat(&file))
      .expect("stat")
      .size,
    0
  );
  let err = block_on(
    &driver,
    driver.file_open(
      path.into_path_view(),
      OpenOpt::new().with_write(true).with_create_new(true),
    ),
  )
  .expect_err("existing file");
  assert_eq!(err.kind(), ErrorKind::AlreadyExists);
  block_on(&driver, driver.file_close(file)).expect("close truncate");
}

#[test]
fn fs_dir_lifecycle() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  block_on(
    &driver,
    driver.fs_mkdir(Path::new("/list").into_path_view()),
  )
  .expect("mkdir");
  let err = block_on(
    &driver,
    driver.fs_mkdir(Path::new("/list").into_path_view()),
  )
  .expect_err("duplicate dir");
  assert_eq!(err.kind(), ErrorKind::AlreadyExists);

  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  for name in ["z.txt", "a.txt", "m.txt"] {
    let path = Path::new("/list").join(name);
    let file =
      block_on(&driver, driver.file_open((&path).into_path_view(), opt)).expect("create entry");
    block_on(&driver, driver.file_close(file)).expect("close entry");
  }

  let entry_li = block_on(
    &driver,
    driver.fs_read_dir(Path::new("/list").into_path_view()),
  )
  .expect("read dir");
  let name_li: Vec<&str> = entry_li
    .iter()
    .map(|entry| entry.name_str().expect("utf-8 name"))
    .collect();
  assert_eq!(name_li, ["a.txt", "m.txt", "z.txt"]);

  block_on(
    &driver,
    driver.fs_rename(
      Path::new("/list/a.txt").into_path_view(),
      Path::new("/list/b.txt").into_path_view(),
    ),
  )
  .expect("rename");
  block_on(
    &driver,
    driver.fs_sync_dir(Path::new("/list").into_path_view()),
  )
  .expect("sync dir");
  let entry_li = block_on(
    &driver,
    driver.fs_read_dir(Path::new("/list").into_path_view()),
  )
  .expect("read dir");
  let name_li: Vec<&str> = entry_li
    .iter()
    .map(|entry| entry.name_str().expect("utf-8 name"))
    .collect();
  assert_eq!(name_li, ["b.txt", "m.txt", "z.txt"]);

  let err = block_on(
    &driver,
    driver.fs_rmdir(Path::new("/list").into_path_view()),
  )
  .expect_err("non-empty dir");
  assert_eq!(err.kind(), ErrorKind::DirectoryNotEmpty);

  block_on(
    &driver,
    driver.fs_unlink(Path::new("/list/b.txt").into_path_view()),
  )
  .expect("unlink");
  let err = block_on(
    &driver,
    driver.fs_unlink(Path::new("/list/b.txt").into_path_view()),
  )
  .expect_err("unlink twice");
  assert_eq!(err.kind(), ErrorKind::NotFound);
  block_on(
    &driver,
    driver.fs_unlink(Path::new("/list/m.txt").into_path_view()),
  )
  .expect("unlink");
  block_on(
    &driver,
    driver.fs_unlink(Path::new("/list/z.txt").into_path_view()),
  )
  .expect("unlink");
  block_on(
    &driver,
    driver.fs_rmdir(Path::new("/list").into_path_view()),
  )
  .expect("rmdir");

  let stat = block_on(&driver, driver.fs_stat(Path::new("/data").into_path_view()))
    .expect_err("missing dir");
  assert_eq!(stat.kind(), ErrorKind::NotFound);
  block_on(
    &driver,
    driver.fs_mkdir(Path::new("/data").into_path_view()),
  )
  .expect("mkdir");
  let stat =
    block_on(&driver, driver.fs_stat(Path::new("/data").into_path_view())).expect("dir stat");
  assert!(stat.is_dir);
  assert!(!stat.is_file);
}

#[test]
fn fs_rename_preserves_hard_links_to_the_same_file() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  block_on(&driver, async {
    let src = Path::new("/src").into_path_view();
    let opt = OpenOpt::new().with_write(true).with_create(true);
    let file = driver.file_open(src, opt).await.expect("open");
    let (res, _) = driver.file_write_at(&file, b"keep".as_slice(), 0).await;
    assert_eq!(res.expect("write"), 4);
    let ino = driver.file_stat(&file).await.expect("stat").ino;
    driver.file_close(file).await.expect("close");
    driver
      .fs_mkdir(Path::new("/dir").into_path_view())
      .await
      .expect("mkdir");

    for name in ["/alias", "/dir/alias"] {
      let dst = Path::new(name).into_path_view();
      driver.fs_hard_link(src, dst).await.expect("link");
      driver.fs_rename(src, dst).await.expect("rename alias");
      for path in [src, dst] {
        let stat = driver.fs_stat(path).await.expect("both names remain");
        assert_eq!((stat.ino, stat.nlink), (ino, 2));
        let file = driver
          .file_open(path, OpenOpt::new().with_read(true))
          .await
          .expect("open alias");
        let (res, data) = driver.file_read_at(&file, vec![0; 4], 0).await;
        assert_eq!(res.expect("read"), 4);
        assert_eq!(data, b"keep");
        driver.file_close(file).await.expect("close alias");
      }
      driver.fs_unlink(dst).await.expect("unlink alias");
    }
    let dst = Path::new("/other").into_path_view();
    let other = driver.file_open(dst, opt).await.expect("other");
    driver.file_close(other).await.expect("close other");
    driver.fs_rename(src, dst).await.expect("replace");
    assert_eq!(
      driver.fs_stat(src).await.expect_err("moved").kind(),
      ErrorKind::NotFound
    );
    assert_eq!(driver.fs_stat(dst).await.expect("replaced").ino, ino);
    assert_eq!(driver.inode_cnt(), 1);
  });
}

#[test]
fn fs_rename_same_path_requires_existing_source() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");

  // A same-path rename of a missing node must report `NotFound` just like the
  // host `rename(2)`, not silently succeed before the existence check.
  let err = block_on(
    &driver,
    driver.fs_rename(
      Path::new("/missing").into_path_view(),
      Path::new("/missing").into_path_view(),
    ),
  )
  .expect_err("same-path rename of a missing source");
  assert_eq!(err.kind(), ErrorKind::NotFound);

  // An existing file keeps its content and size across a same-path rename.
  let file = block_on(
    &driver,
    driver.file_open(
      Path::new("/same.txt").into_path_view(),
      OpenOpt::new()
        .with_read(true)
        .with_write(true)
        .with_create(true),
    ),
  )
  .expect("open file");
  let (n, _) = block_on(&driver, driver.file_write_at(&file, b"keep".to_vec(), 0));
  assert_eq!(n.expect("write"), 4);
  block_on(
    &driver,
    driver.fs_rename(
      Path::new("/same.txt").into_path_view(),
      Path::new("/same.txt").into_path_view(),
    ),
  )
  .expect("same-path rename of a file");
  let st = block_on(
    &driver,
    driver.fs_stat(Path::new("/same.txt").into_path_view()),
  )
  .expect("stat file");
  assert_eq!(st.size, 4);
  let (n, back) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 8], 0));
  assert_eq!(n.expect("read"), 4);
  assert_eq!(back.as_slice(), b"keep");

  // An existing directory stays in place and remains a directory.
  block_on(
    &driver,
    driver.fs_mkdir(Path::new("/same_dir").into_path_view()),
  )
  .expect("mkdir");
  block_on(
    &driver,
    driver.fs_rename(
      Path::new("/same_dir").into_path_view(),
      Path::new("/same_dir").into_path_view(),
    ),
  )
  .expect("same-path rename of a directory");
  let st = block_on(
    &driver,
    driver.fs_stat(Path::new("/same_dir").into_path_view()),
  )
  .expect("stat dir");
  assert!(st.is_dir);

  block_on(&driver, driver.file_close(file)).expect("close file");
}

#[test]
fn send_file_to_sock() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/payload.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  let file = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open");
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"payload".to_vec(), 0));
  assert_eq!(res.expect("write"), 7);
  block_on(&driver, driver.file_close(file)).expect("close");

  // Reopen for reading so the send-file path only sees a read handle.
  let file = block_on(
    &driver,
    driver.file_open(path.into_path_view(), OpenOpt::new().with_read(true)),
  )
  .expect("reopen");
  let (first, second) = driver.tcp_pair().expect("tcp pair");
  let sent = block_on(&driver, driver.send_file_raw(&file, &first, 0, 7)).expect("send file");
  assert_eq!(sent, 7);

  let (res, buf) = block_on(&driver, driver.tcp_recv(&second, vec![0u8; 16]));
  assert_eq!(res.expect("recv payload"), 7);
  assert_eq!(&buf[..7], b"payload");
}

/// A `send_file` length above the host address space is a caller error, never a
/// silently shortened transfer.
///
/// Only a 32-bit host can express a `u64` that does not fit `usize`, so this
/// case exists for 32-bit targets only and the 64-bit suite stays unchanged.
#[cfg(target_pointer_width = "32")]
#[test]
fn send_file_rejects_len_beyond_address_space() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/oversize.bin");
  let file = block_on(
    &driver,
    driver.file_open(
      path.into_path_view(),
      OpenOpt::new()
        .with_read(true)
        .with_write(true)
        .with_create(true),
    ),
  )
  .expect("open");
  let (first, _second) = driver.tcp_pair().expect("tcp pair");
  let err = block_on(&driver, driver.send_file_raw(&file, &first, 0, u64::MAX))
    .expect_err("a length beyond usize::MAX must fail");
  assert_eq!(err.kind(), ErrorKind::InvalidInput);
}

#[test]
fn fs_handle_slots_are_reused() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/reuse.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  // One live handle keeps the inode from being freed between cycles.
  let keep = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open keep");
  // One warmup cycle grows the table to its steady size.
  let warm = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open warmup");
  block_on(&driver, driver.file_close(warm)).expect("close warmup");
  let base = driver.handle_table_len();
  for _ in 0..1_000 {
    let file = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open");
    block_on(&driver, driver.file_close(file)).expect("close");
  }
  assert_eq!(
    driver.handle_table_len(),
    base,
    "closed handle slots are reused"
  );
  block_on(&driver, driver.file_close(keep)).expect("close keep");
}

#[test]
fn fs_unlink_keeps_open_inode_until_last_close() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("new driver");
  let path = Path::new("/gone.bin");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  let file = block_on(&driver, driver.file_open(path.into_path_view(), opt)).expect("open");
  let (res, _buf) = block_on(&driver, driver.file_write_at(&file, b"data".to_vec(), 0));
  res.expect("write");
  let inodes = driver.inode_cnt();

  block_on(&driver, driver.fs_unlink(path.into_path_view())).expect("unlink");
  let err = block_on(
    &driver,
    driver.file_open(path.into_path_view(), OpenOpt::new().with_read(true)),
  )
  .expect_err("unlinked path is gone");
  assert_eq!(err.kind(), ErrorKind::NotFound);

  // POSIX keeps the inode and its data alive through the open handle.
  let (res, buf) = block_on(&driver, driver.file_read_at(&file, vec![0u8; 8], 0));
  assert_eq!(res.expect("read after unlink"), 4);
  assert_eq!(&buf[..4], b"data");
  assert_eq!(driver.inode_cnt(), inodes, "inode survives while open");

  block_on(&driver, driver.file_close(file)).expect("close");
  assert_eq!(
    driver.inode_cnt(),
    inodes - 1,
    "last close frees the unlinked inode"
  );
}
