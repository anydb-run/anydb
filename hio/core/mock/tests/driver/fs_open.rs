//! Open-option semantics of the mock file system: append access, exclusive
//! creation, creation mode and raw-handle ownership.

use std::{io, path::Path};

use hio_mock::MockDriver;
use hio_trait::{
  Advise, DriverCfg, FileStat, FsDriver, FsExtDriver, IntoPathView, IoResult, OpenOpt, PathOwned,
  PathView, SendFileDriver, SyncMode,
};

use super::block_on;

fn path(raw: &str) -> PathView<'_> {
  Path::new(raw).into_path_view()
}

fn stat(drv: &MockDriver, raw: &str) -> FileStat {
  block_on(drv, drv.fs_stat(path(raw))).expect("fs_stat")
}

#[test]
fn append_only_handle_grants_write_at_end() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  block_on(&drv, async {
    let append = drv
      .file_open(
        path("/log"),
        OpenOpt::new().with_create(true).with_append(true),
      )
      .await
      .expect("append open");

    // Writes ignore the supplied offset and always land at the end.
    let (n, _) = drv.file_write_at(&append, &b"ab"[..], 0).await;
    assert_eq!(n.expect("write"), 2);
    let src = [&b"cd"[..], &b"ef"[..]];
    let (n, _) = drv.file_writev_at(&append, src, 0).await;
    assert_eq!(n.expect("writev"), 4);

    // An append handle still holds write access for metadata changes.
    drv.file_set_len(&append, 6).await.expect("set_len");
    drv.file_alloc(&append, 0, 64).await.expect("alloc");

    // Append does not grant read access.
    let (err, _) = drv.file_read_at(&append, vec![0u8; 1], 0).await;
    assert_eq!(
      err.expect_err("append read denied").kind(),
      io::ErrorKind::PermissionDenied
    );

    let read = drv
      .file_open(path("/log"), OpenOpt::new().with_read(true))
      .await
      .expect("read open");
    let (n, back) = drv.file_read_at(&read, vec![0u8; 8], 0).await;
    assert_eq!(n.expect("read"), 6);
    assert_eq!(back.as_slice(), b"abcdef");

    // A read-only handle rejects all four modifying paths.
    let (err, _) = drv.file_write_at(&read, &b"x"[..], 0).await;
    assert_eq!(
      err.expect_err("write denied").kind(),
      io::ErrorKind::PermissionDenied
    );
    let (err, _) = drv.file_writev_at(&read, [&b"x"[..]], 0).await;
    assert_eq!(
      err.expect_err("writev denied").kind(),
      io::ErrorKind::PermissionDenied
    );
    assert_eq!(
      drv
        .file_set_len(&read, 1)
        .await
        .expect_err("set_len denied")
        .kind(),
      io::ErrorKind::PermissionDenied
    );
    assert_eq!(
      drv
        .file_alloc(&read, 0, 8)
        .await
        .expect_err("alloc denied")
        .kind(),
      io::ErrorKind::PermissionDenied
    );
  });
}

#[test]
fn exclusive_create_rejects_an_occupied_dangling_link() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  block_on(&drv, async {
    drv
      .fs_symlink(path("/target"), path("/link"))
      .await
      .expect("symlink");
    let opt = OpenOpt::new().with_write(true).with_create_new(true);
    assert_eq!(
      drv
        .file_open(path("/link"), opt)
        .await
        .expect_err("occupied link must fail")
        .kind(),
      io::ErrorKind::AlreadyExists
    );
    // The link kept its target and no target file was created.
    assert_eq!(
      drv.fs_read_link(path("/link")).await.expect("read_link"),
      PathOwned::from("/target")
    );
    assert_eq!(
      drv
        .fs_stat(path("/target"))
        .await
        .expect_err("no target")
        .kind(),
      io::ErrorKind::NotFound
    );

    // A non-exclusive create still follows the link and creates the target.
    let opt = OpenOpt::new().with_write(true).with_create(true);
    let file = drv
      .file_open(path("/link"), opt)
      .await
      .expect("create through link");
    drv.file_close(file).await.expect("close");

    // The name is still occupied, so exclusive creation keeps failing.
    assert_eq!(
      drv
        .file_open(
          path("/link"),
          OpenOpt::new().with_write(true).with_create_new(true)
        )
        .await
        .expect_err("link still occupies the name")
        .kind(),
      io::ErrorKind::AlreadyExists
    );
    assert!(drv.fs_stat(path("/target")).await.is_ok());
  });
}

#[test]
fn created_file_keeps_the_requested_permission_bits() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  block_on(&drv, async {
    let open = |raw: &'static str, mode: u32, new: bool| {
      let opt = OpenOpt::new()
        .with_write(true)
        .with_create(true)
        .with_create_new(new)
        .with_mode(mode);
      drv.file_open(path(raw), opt)
    };
    let owner = open("/owner", 0o600, false).await.expect("create 0600");
    let group = open("/group", 0o640, true).await.expect("create 0640");

    let owner_stat = drv.file_stat(&owner).await.expect("file_stat");
    assert_eq!(owner_stat.mode, 0o100_600);
    assert_eq!(stat(&drv, "/owner").mode, 0o100_600);
    let group_stat = drv.file_stat(&group).await.expect("file_stat");
    assert_eq!(group_stat.mode, 0o100_640);
    assert_eq!(stat(&drv, "/group").mode, 0o100_640);

    // Reopening never rewrites the existing permission bits.
    let _reopen = open("/owner", 0o777, false).await.expect("reopen");
    assert_eq!(stat(&drv, "/owner").mode, 0o100_600);
  });
}

#[test]
fn raw_handle_keeps_its_open_mode_and_inode() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  block_on(&drv, async {
    // A read-only registration must not become writable on adoption.
    let seed = drv
      .file_open(
        path("/ro"),
        OpenOpt::new().with_write(true).with_create(true),
      )
      .await
      .expect("seed open");
    let (n, _) = drv.file_write_at(&seed, &b"seed"[..], 0).await;
    assert_eq!(n.expect("seed write"), 4);
    drv.file_close(seed).await.expect("seed close");

    let raw = drv
      .register_raw_file(path("/ro"), OpenOpt::new().with_read(true))
      .expect("register read-only");
    // SAFETY: `raw` is a fresh single-use handle from `register_raw_file`.
    let ro = unsafe { drv.file_from_raw(raw) }.expect("adopt read-only");
    let (err, _) = drv.file_write_at(&ro, &b"x"[..], 0).await;
    assert_eq!(
      err
        .expect_err("read-only registration stays read-only")
        .kind(),
      io::ErrorKind::PermissionDenied
    );
    assert_eq!(
      drv
        .file_set_len(&ro, 0)
        .await
        .expect_err("truncate denied")
        .kind(),
      io::ErrorKind::PermissionDenied
    );
    drv.file_close(ro).await.expect("close read-only");

    // Append placement survives registration and adoption.
    let append = OpenOpt::new().with_create(true).with_append(true);
    let raw = drv
      .register_raw_file(path("/app"), append)
      .expect("register append");
    // SAFETY: fresh single-use handle.
    let app = unsafe { drv.file_from_raw(raw) }.expect("adopt append");
    let (n, _) = drv.file_write_at(&app, &b"one"[..], 0).await;
    assert_eq!(n.expect("append write"), 3);
    let (n, _) = drv.file_write_at(&app, &b"two"[..], 0).await;
    assert_eq!(n.expect("second append"), 3);
    let (_, back) = drv.file_read_at(&app, vec![0u8; 8], 0).await;
    // Append still does not grant read access.
    assert!(back.iter().all(|&byte| byte == 0));
    drv.file_close(app).await.expect("close append");

    let check = drv
      .file_open(path("/app"), OpenOpt::new().with_read(true))
      .await
      .expect("read append");
    let (n, back) = drv.file_read_at(&check, vec![0u8; 8], 0).await;
    assert_eq!(n.expect("read"), 6);
    assert_eq!(back.as_slice(), b"onetwo");
    drv.file_close(check).await.expect("close check");

    // A registration holds the inode alive across unlink and name reuse.
    let seed = drv
      .file_open(
        path("/swap"),
        OpenOpt::new().with_write(true).with_create(true),
      )
      .await
      .expect("seed swap");
    let (..) = drv.file_write_at(&seed, &b"old"[..], 0).await;
    drv.file_close(seed).await.expect("seed swap close");
    let ino = stat(&drv, "/swap").ino;
    let raw = drv
      .register_raw_file(path("/swap"), OpenOpt::new().with_read(true))
      .expect("register swap");
    drv.fs_unlink(path("/swap")).await.expect("unlink");

    let replacement = drv
      .file_open(
        path("/swap"),
        OpenOpt::new().with_write(true).with_create(true),
      )
      .await
      .expect("recreate");
    let (..) = drv.file_write_at(&replacement, &b"new"[..], 0).await;
    drv
      .file_close(replacement)
      .await
      .expect("replacement close");

    let inode_before = drv.inode_cnt();
    // SAFETY: fresh single-use handle.
    let old = unsafe { drv.file_from_raw(raw) }.expect("adopt old inode");
    let stat = drv.file_stat(&old).await.expect("stat old");
    assert_eq!(stat.ino, ino, "adopted handle keeps its inode");
    let (n, back) = drv.file_read_at(&old, vec![0u8; 8], 0).await;
    assert_eq!(n.expect("read old"), 3);
    assert_eq!(back.as_slice(), b"old");
    // SAFETY: repeating an already-adopted raw value must fail cleanly.
    assert!(unsafe { drv.file_from_raw(raw) }.is_err());
    drv.file_close(old).await.expect("close old");
    assert_eq!(
      drv.inode_cnt(),
      inode_before - 1,
      "the unlinked inode is freed by the adopted handle's close"
    );
  });
}

#[test]
fn discarding_a_close_future_releases_the_slot_and_lock() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  block_on(&drv, async {
    let name = path("/locked");
    let opt = OpenOpt::new().with_write(true).with_create(true);
    let first = drv.file_open(name, opt).await.expect("open");
    let len = drv.handle_table_len();
    assert!(
      drv
        .file_try_lock_range(&first, 0, 8, true)
        .await
        .expect("lock")
    );

    drop(drv.file_close(first));

    let next = drv.file_open(name, opt).await.expect("reopen");
    assert_eq!(drv.handle_table_len(), len);
    assert!(
      drv
        .file_try_lock_range(&next, 0, 8, true)
        .await
        .expect("relock")
    );
    drv.fs_unlink(name).await.expect("unlink");
    assert_eq!(drv.inode_cnt(), 1);
    drv.file_close(next).await.expect("close reused handle");
    assert_eq!(drv.inode_cnt(), 0);
  });
}

fn assert_foreign<T>(result: IoResult<T>) {
  assert_eq!(
    result.err().expect("foreign file").kind(),
    io::ErrorKind::InvalidInput
  );
}

#[test]
fn foreign_file_never_reaches_the_local_handle_table() {
  let (a, _wake_a) = MockDriver::new(&DriverCfg::new()).expect("driver A");
  let (b, _wake_b) = MockDriver::new(&DriverCfg::new()).expect("driver B");
  let opt = OpenOpt::new()
    .with_read(true)
    .with_write(true)
    .with_create(true);
  let file = block_on(&a, a.file_open(path("/a"), opt)).expect("open A");
  block_on(&a, a.fs_unlink(path("/a"))).expect("unlink A");
  block_on(&b, async {
    let local = b.file_open(path("/b"), opt).await.expect("open B");
    let (res, _) = b.file_write_at(&local, b"keep".as_slice(), 0).await;
    assert_eq!(res.expect("seed B"), 4);

    let (res, buf) = b.file_write_at(&file, vec![1, 2, 3], 0).await;
    assert_foreign(res);
    assert_eq!(buf, [1, 2, 3]);
    let (res, buf) = b.file_read_at(&file, vec![7; 4], 0).await;
    assert_foreign(res);
    assert_eq!(buf, [7; 4]);
    let (res, buf) = b.file_writev_at(&file, [b"bad".as_slice()], 0).await;
    assert_foreign(res);
    assert_eq!(buf, [b"bad".as_slice()]);
    let (res, buf) = b.file_readv_at(&file, [vec![8; 4]], 0).await;
    assert_foreign(res);
    assert_eq!(buf, [vec![8; 4]]);

    assert_foreign(b.file_sync(&file, SyncMode::Full).await);
    assert_foreign(b.file_stat(&file).await);
    assert_foreign(b.file_alloc(&file, 0, 32).await);
    assert_foreign(b.file_set_len(&file, 1).await);
    assert_foreign(b.file_advise(&file, 0, 1, Advise::Sequential).await);
    assert_foreign(b.file_try_lock_range(&file, 0, 1, true).await);
    assert_foreign(b.file_unlock_range(&file, 0, 1).await);
    let (tx, _rx) = b.tcp_pair().expect("tcp pair");
    assert_foreign(b.send_file_raw(&file, &tx, 0, 1).await);
    let (tx_a, _rx_a) = a.tcp_pair().expect("pair A");
    assert_foreign(b.send_file_raw(&local, &tx_a, 0, 1).await);

    assert_eq!(a.inode_cnt(), 1);
    assert_foreign(b.file_close(file).await);
    assert_eq!(a.inode_cnt(), 0);

    let raw = a.register_raw_file(path("/raw"), opt).expect("register A");
    // SAFETY: the handle was freshly registered on A and is adopted once.
    let adopted = unsafe { a.file_from_raw(raw) }.expect("adopt A");
    block_on(&a, a.fs_unlink(path("/raw"))).expect("unlink raw");
    assert_foreign(b.file_stat(&adopted).await);
    b.file_drop(adopted);
    assert_eq!(a.inode_cnt(), 0);

    assert_eq!(b.file_stat(&local).await.expect("stat B").size, 4);
    let (res, buf) = b.file_read_at(&local, vec![0; 4], 0).await;
    assert_eq!(res.expect("read B"), 4);
    assert_eq!(buf, b"keep");
    b.file_close(local).await.expect("close B");
  });
}
