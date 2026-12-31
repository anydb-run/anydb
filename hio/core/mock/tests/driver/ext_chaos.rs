//! Integration and Miri chaos tests for `WatchDriver`, `FsExtDriver`, `NetExtDriver`, and
//! `UdsHandlePassDriver` on [`MockDriver`].

use std::{
  ffi::OsStr,
  future::Future,
  io,
  net::{Ipv4Addr, SocketAddr},
  path::Path,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use hio_mock::{ChaosCfg, ExtChaosCfg, MockDriver, MockFile};
use hio_trait::{
  DirEvent, DirEventKind, Domain, DriverCfg, FsDriver, FsExtDriver, IntoPathView, NetDriver,
  NetExtDriver, OpenOpt, PathOwned, ProcExitStatus, RawPollKind, RawPollReady, SockCfg,
  SockKeepAlive, SockType, TcpDriver, UdpDriver, UdsHandlePassDriver, WatchDriver, WatchFilter,
};

use super::block_on;

#[test]
fn watch_chaos_overflow_reorder_proc_and_raw() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");

  drv.set_ext_chaos(ExtChaosCfg::new().with_watch_reorder_pct(100));
  let watch = drv
    .dir_watch_open(
      Path::new("/work").into_path_view(),
      WatchFilter::CREATE | WatchFilter::WRITE,
    )
    .expect("dir_watch_open");

  drv.push_dir_event(
    Path::new("/work").into_path_view(),
    DirEvent {
      kind: DirEventKind::Create,
      name: "a.txt".into(),
    },
  );
  drv.push_dir_event(
    Path::new("/work").into_path_view(),
    DirEvent {
      kind: DirEventKind::Write,
      name: "b.txt".into(),
    },
  );
  // Attrib event is filtered out because watch only tracks CREATE | WRITE.
  drv.push_dir_event(
    Path::new("/work").into_path_view(),
    DirEvent {
      kind: DirEventKind::Attrib,
      name: "ignored.txt".into(),
    },
  );

  let mut out_li = Vec::new();
  let cnt = block_on(&drv, drv.dir_watch_next(&watch, &mut out_li)).expect("dir_watch_next");
  assert_eq!(cnt, 2);
  assert_eq!(out_li.len(), 2);

  // Overflow chaos clears queue and delivers `Overflow`.
  drv.set_ext_chaos(ExtChaosCfg::new().with_watch_overflow_pct(100));
  drv.push_dir_event(
    Path::new("/work").into_path_view(),
    DirEvent {
      kind: DirEventKind::Create,
      name: "c.txt".into(),
    },
  );
  out_li.clear();
  let ov_cnt = block_on(&drv, drv.dir_watch_next(&watch, &mut out_li)).expect("overflow next");
  assert_eq!(ov_cnt, 1);
  assert_eq!(out_li[0].kind, DirEventKind::Overflow);
  assert_eq!(drv.ext_stat().watch_overflow_cnt, 1);
  drv.dir_watch_close(watch).expect("close watch");

  // Pre-exit PID race + raw descriptor readiness.
  drv.set_proc_exit(777, ProcExitStatus::Exited(42));
  let st = block_on(&drv, drv.proc_wait_exit(777)).expect("proc_wait_exit");
  assert_eq!(st, ProcExitStatus::Exited(42));

  drv.set_raw_fd_ready(
    55,
    RawPollReady {
      readable: true,
      writable: false,
      hup: false,
      err: false,
    },
  );
  let ready = block_on(&drv, drv.raw_fd_wait(55, RawPollKind::Read)).expect("raw_fd_wait");
  assert!(ready.readable);
}

#[test]
fn fs_ext_range_lock_link_vec_and_raw_adopt() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let rw = OpenOpt {
    read: true,
    write: true,
    create: true,
    ..OpenOpt::new()
  };

  block_on(&drv, async {
    let f1 = drv
      .file_open(Path::new("/ext/data.bin").into_path_view(), OpenOpt::new())
      .await;
    assert!(f1.is_err());

    drv
      .fs_mkdir_all(Path::new("/ext").into_path_view())
      .await
      .expect("mkdir");
    let raw = drv
      .register_raw_file(Path::new("/ext/data.bin").into_path_view(), rw)
      .expect("register raw");
    // SAFETY: `raw` is a fresh single-use descriptor handle from `register_raw_file`.
    let file_a = unsafe { drv.file_from_raw(raw) }.expect("adopt raw");
    // Second adoption must fail cleanly without double-closing live handles.
    // SAFETY: verifying invalid/duplicate raw rejection.
    assert!(unsafe { drv.file_from_raw(raw) }.is_err());

    let w_buf = [b"hello ".as_slice(), b"mock fs".as_slice()];
    let (w_res, _) = drv.file_writev_at(&file_a, w_buf, 0).await;
    assert_eq!(w_res.expect("writev"), 13);

    let r_buf = [vec![0u8; 5], vec![0u8; 8]];
    let (r_res, r_back) = drv.file_readv_at(&file_a, r_buf, 0).await;
    assert_eq!(r_res.expect("readv"), 13);
    assert_eq!(r_back[0].as_slice(), b"hello");
    assert_eq!(r_back[1].as_slice(), b" mock fs");

    // Lock contention & unlock retry.
    let file_b = drv
      .file_open(
        Path::new("/ext/data.bin").into_path_view(),
        OpenOpt::new().with_read(true),
      )
      .await
      .expect("open b");
    assert!(
      drv
        .file_try_lock_range(&file_a, 0, 8, true)
        .await
        .expect("lock a")
    );
    assert!(
      !drv
        .file_try_lock_range(&file_b, 4, 8, false)
        .await
        .expect("conflict b")
    );
    assert_eq!(drv.ext_stat().lock_conflict_cnt, 1);

    // Overflow range must return InvalidInput.
    let ov_err = drv
      .file_try_lock_range(&file_a, u64::MAX - 2, 10, true)
      .await;
    assert_eq!(
      ov_err.expect_err("overflow range").kind(),
      io::ErrorKind::InvalidInput
    );

    drv
      .file_unlock_range(&file_a, 0, 8)
      .await
      .expect("unlock a");
    assert!(
      drv
        .file_try_lock_range(&file_b, 4, 8, false)
        .await
        .expect("lock b after unlock")
    );

    // Symlink, hardlink, and set_time.
    drv
      .fs_symlink(
        Path::new("/ext/data.bin").into_path_view(),
        Path::new("/ext/sym").into_path_view(),
      )
      .await
      .expect("symlink");
    assert_eq!(
      drv
        .fs_read_link(Path::new("/ext/sym").into_path_view())
        .await
        .expect("read_link"),
      PathOwned::from(OsStr::new("/ext/data.bin"))
    );
    drv
      .fs_hard_link(
        Path::new("/ext/data.bin").into_path_view(),
        Path::new("/ext/hard.bin").into_path_view(),
      )
      .await
      .expect("hardlink");
    assert_eq!(
      drv
        .fs_stat(Path::new("/ext/hard.bin").into_path_view())
        .await
        .expect("stat hard")
        .nlink,
      2
    );
    drv
      .fs_set_time(
        Path::new("/ext/data.bin").into_path_view(),
        Some(1234),
        Some(5678),
      )
      .await
      .expect("set_time");
    let st = drv.file_stat(&file_a).await.expect("file_stat");
    assert_eq!(st.atime_ns, 1234);
    assert_eq!(st.mtime_ns, 5678);

    drv.file_close(file_a).await.expect("close a");
    drv.file_close(file_b).await.expect("close b");
  });
}

/// Payload shared by the vector transfer fault tests.
const VEC_PAYLOAD: &[u8] = b"abcdefghijklm";

/// Creates a read-write file and stores `data` with a calm configuration.
fn seed_file(drv: &MockDriver, path: &Path, data: &[u8]) -> MockFile {
  block_on(drv, async {
    if let Some(dir) = path.parent() {
      drv
        .fs_mkdir_all(dir.into_path_view())
        .await
        .expect("mkdir seed");
    }
    let opt = OpenOpt {
      read: true,
      write: true,
      create: true,
      ..OpenOpt::new()
    };
    let file = drv
      .file_open(path.into_path_view(), opt)
      .await
      .expect("open seed");
    let (res, _) = drv.file_write_at(&file, data.to_vec(), 0).await;
    assert_eq!(res.expect("seed write"), data.len());
    file
  })
}

#[test]
fn vec_short_read_prefix_and_set_len_exact() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let file = seed_file(&drv, Path::new("/vec/read.bin"), VEC_PAYLOAD);

  block_on(&drv, async {
    drv.set_ext_chaos(
      ExtChaosCfg::new()
        .with_vec_short_read_pct(100)
        .with_vec_short_max_len(7),
    );
    let (res, back) = drv
      .file_readv_at(&file, [vec![0xAAu8; 5], vec![0xAAu8; 8]], 0)
      .await;
    let n = res.expect("short readv");
    assert!((1..=7).contains(&n));

    // `set_vec_len` must distribute the short prefix in order and zero the rest.
    let first = n.min(5);
    assert_eq!(back[0].len(), first);
    assert_eq!(back[1].len(), n - first);
    assert_eq!(back[0].len() + back[1].len(), n);
    let joined: Vec<u8> = back
      .iter()
      .flat_map(|part| part.as_slice())
      .copied()
      .collect();
    assert_eq!(joined, VEC_PAYLOAD[..n]);
    let stat = drv.ext_stat();
    assert_eq!(stat.vec_short_read_cnt, 1);
    assert_eq!(stat.vec_short_write_cnt, 0);
    assert_eq!(stat.torn_write_cnt, 0);

    // A one-byte fault with an empty head slice must land inside the second one.
    drv.set_ext_chaos(
      ExtChaosCfg::new()
        .with_vec_short_read_pct(100)
        .with_vec_short_max_len(1),
    );
    let (res, back) = drv
      .file_readv_at(&file, [Vec::new(), vec![0u8; 8]], 0)
      .await;
    assert_eq!(res.expect("mid-slice readv"), 1);
    assert!(back[0].is_empty());
    assert_eq!(back[1].as_slice(), &VEC_PAYLOAD[..1]);
    assert_eq!(drv.ext_stat().vec_short_read_cnt, 2);

    // A calm read fills every slice again, proving the short read left no state.
    drv.set_ext_chaos(ExtChaosCfg::new());
    let (full, back) = drv
      .file_readv_at(&file, [vec![0u8; 5], vec![0u8; 8]], 0)
      .await;
    assert_eq!(full.expect("full readv"), VEC_PAYLOAD.len());
    assert_eq!(back[0].as_slice(), &VEC_PAYLOAD[..5]);
    assert_eq!(back[1].as_slice(), &VEC_PAYLOAD[5..]);
  });
}

#[test]
fn vec_short_write_and_torn_prefix() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let path = Path::new("/vec/write.bin");
  let file = seed_file(&drv, path, b"");

  block_on(&drv, async {
    // A short gather write persists only the accepted prefix of an empty file.
    drv.set_ext_chaos(
      ExtChaosCfg::new()
        .with_vec_short_write_pct(100)
        .with_vec_short_max_len(3),
    );
    let (res, _) = drv
      .file_writev_at(&file, [b"01234".as_slice(), b"56789abcd".as_slice()], 0)
      .await;
    let n = res.expect("short writev");
    assert!((1..=3).contains(&n));
    assert_eq!(drv.file_stat(&file).await.expect("stat").size, n as u64);
    let (rres, back) = drv.file_readv_at(&file, [vec![0u8; 16]], 0).await;
    assert_eq!(rres.expect("read after short"), n);
    assert_eq!(back[0].as_slice(), &b"01234"[..n]);
    assert_eq!(drv.ext_stat().vec_short_write_cnt, 1);

    // A torn write over existing data keeps the bytes after the lost prefix.
    drv.set_ext_chaos(ExtChaosCfg::new());
    let (res, _) = drv
      .file_writev_at(&file, [b"abcdefghijklm".as_slice()], 0)
      .await;
    assert_eq!(res.expect("restore"), VEC_PAYLOAD.len());

    drv.set_ext_chaos(
      ExtChaosCfg::new()
        .with_torn_write_pct(100)
        .with_vec_short_max_len(1),
    );
    let (res, _) = drv
      .file_writev_at(&file, [b"01234".as_slice(), b"56789abcd".as_slice()], 0)
      .await;
    assert_eq!(res.expect("torn writev"), 1);
    assert_eq!(drv.file_stat(&file).await.expect("stat torn").size, 13);
    let (rres, back) = drv.file_readv_at(&file, [vec![0u8; 13]], 0).await;
    assert_eq!(rres.expect("read torn"), 13);
    assert_eq!(back[0].as_slice(), b"0bcdefghijklm");

    // A torn write past the head leaves the preceding bytes in place.
    let (res, _) = drv.file_writev_at(&file, [b"XYZ".as_slice()], 4).await;
    assert_eq!(res.expect("torn middle"), 1);
    let (rres, back) = drv.file_readv_at(&file, [vec![0u8; 13]], 0).await;
    assert_eq!(rres.expect("read middle"), 13);
    assert_eq!(back[0].as_slice(), b"0bcdXfghijklm");
    let stat = drv.ext_stat();
    assert_eq!(stat.torn_write_cnt, 2);
    assert_eq!(stat.vec_short_write_cnt, 1);
  });
}

#[test]
fn vec_cap_write_keeps_short_io_cnt_honest() {
  // Every gather write exposes exactly one byte through the vector fault cap,
  // so `op.len` must equal that byte. A 13-byte payload measured at its raw
  // length would make the short-I/O chaos count a truncation the driver can no
  // longer apply, inflating `short_io_cnt` on every write.
  const CAP: usize = 1;
  const ROUND: usize = 512;
  let (drv, _wake) = MockDriver::with_chaos(
    &DriverCfg::new(),
    ChaosCfg::new(11)
      .with_short_io_pct(100)
      .with_short_max_len(1024),
  )
  .expect("driver");
  let file = seed_file(&drv, Path::new("/vec/cap.bin"), b"");

  block_on(&drv, async {
    drv.set_ext_chaos(
      ExtChaosCfg::new()
        .with_vec_short_write_pct(100)
        .with_vec_short_max_len(CAP),
    );
    for _ in 0..ROUND {
      let (res, _) = drv
        .file_writev_at(&file, [b"01234".as_slice(), b"56789abcd".as_slice()], 0)
        .await;
      assert_eq!(res.expect("capped writev"), CAP);
    }
    assert_eq!(drv.ext_stat().vec_short_write_cnt, ROUND as u64);
    assert_eq!(drv.chaos_stat().short_io_cnt, 0);
  });
  assert_eq!(
    block_on(
      &drv,
      drv.fs_stat(Path::new("/vec/cap.bin").into_path_view())
    )
    .expect("stat")
    .size,
    CAP as u64
  );
}

#[test]
fn vec_cancel_leaves_file_intact() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let file = seed_file(&drv, Path::new("/vec/cancel.bin"), b"abcdefghij");

  {
    let mut fut = pin!(drv.file_readv_at(&file, [vec![0u8; 4], vec![0u8; 4]], 0));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(drv.live_slot_cnt(), 1);
  }
  for _ in 0..4 {
    let _ = drv.tick();
  }
  assert_eq!(drv.live_slot_cnt(), 0);

  {
    let mut fut = pin!(drv.file_writev_at(&file, [b"ZZZZ".as_slice()], 0));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(drv.live_slot_cnt(), 1);
  }
  for _ in 0..4 {
    let _ = drv.tick();
  }
  assert_eq!(drv.live_slot_cnt(), 0);
  assert_eq!(drv.chaos_stat().cancel_cnt, 2);

  // The cancelled write must never reach the file, and the driver stays usable.
  let (res, back) = block_on(&drv, drv.file_readv_at(&file, [vec![0u8; 16]], 0));
  assert_eq!(res.expect("read after cancel"), 10);
  assert_eq!(back[0].as_slice(), b"abcdefghij");
}

#[test]
fn net_ext_and_uds_pass_quota_trunc_zero_leak() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");

  block_on(&drv, async {
    // 1. Stream options, FIONREAD, and MSG_PEEK.
    let (tx_ep, rx_ep) = drv.tcp_pair().expect("tcp_pair");
    let ka = SockKeepAlive {
      enabled: true,
      idle_sec: 15,
      interval_sec: 5,
      probe_cnt: None,
    };
    drv.set_keepalive(&tx_ep, ka).expect("set_keepalive");
    assert_eq!(drv.sock_keepalive(&tx_ep).expect("keepalive"), ka);
    drv
      .set_linger(&tx_ep, Some(Duration::from_secs(2)))
      .expect("set_linger");
    assert_eq!(
      drv.sock_linger(&tx_ep).expect("linger"),
      Some(Duration::from_secs(2))
    );
    drv.set_broadcast(&tx_ep, true).expect("set_broadcast");
    assert!(drv.sock_broadcast(&tx_ep).expect("broadcast"));
    drv.set_ip_ttl(&tx_ep, 32).expect("set_ip_ttl");
    assert_eq!(drv.sock_ip_ttl(&tx_ep).expect("ttl"), 32);
    drv
      .sock_join_multicast_v4(&tx_ep, Ipv4Addr::new(224, 0, 0, 1), Ipv4Addr::LOCALHOST)
      .expect("join multicast");
    drv
      .sock_leave_multicast_v4(&tx_ep, Ipv4Addr::new(224, 0, 0, 1), Ipv4Addr::LOCALHOST)
      .expect("leave multicast");

    let (sres, _) = drv.tcp_send(&tx_ep, b"abcdef".to_vec()).await;
    assert_eq!(sres.expect("tcp_send"), 6);
    assert_eq!(drv.sock_fionread(&rx_ep).expect("fionread"), 6);
    let (pres, pbuf) = drv.sock_recv_peek(&rx_ep, vec![0u8; 4]).await;
    assert_eq!(pres.expect("peek"), 4);
    assert_eq!(&pbuf[..4], b"abcd");
    assert_eq!(drv.sock_fionread(&rx_ep).expect("fionread after peek"), 6);

    // 2. Vector UDP scatter-gather.
    let u_rx = drv
      .sock_adopt(
        drv
          .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
          .expect("u_rx open"),
      )
      .expect("u_rx adopt");
    drv
      .udp_bind(&u_rx, SocketAddr::from(([127, 0, 0, 1], 0)))
      .expect("udp_bind");
    let dst_addr = drv.udp_local_addr(&u_rx).expect("udp_local_addr");
    let u_tx = drv
      .sock_adopt(
        drv
          .sock_open(Domain::V4, SockType::Dgram, &SockCfg::new())
          .expect("u_tx open"),
      )
      .expect("u_tx adopt");
    let (uw, _) = drv
      .udp_send_vec_to(&u_tx, [b"hi ".as_slice(), b"udp".as_slice()], dst_addr)
      .await;
    assert_eq!(uw.expect("udp_send_vec_to"), 6);
    let (ur, r_back) = drv
      .udp_recv_vec_from(&u_rx, [vec![0u8; 3], vec![0u8; 5]])
      .await;
    let (n, _) = ur.expect("udp_recv_vec_from");
    assert_eq!(n, 6);
    assert_eq!(r_back[0].as_slice(), b"hi ");
    assert_eq!(&r_back[1][..3], b"udp");

    // 3. UDS handle passing quota and MSG_CTRUNC zero-leak check.
    let (u1, u2) = drv.uds_pair().expect("uds_pair");
    drv.set_ext_chaos(ExtChaosCfg::new().with_handle_quota_cap(2));
    let (over_res, _) = drv
      .uds_send_with_handle(&u1, b"nope".to_vec(), &[11, 12, 13])
      .await;
    assert_eq!(
      over_res.expect_err("quota exceeded").kind(),
      io::ErrorKind::OutOfMemory
    );
    assert_eq!(drv.ext_stat().active_pass_handle_cnt, 0);

    let (ok_send, _) = drv
      .uds_send_with_handle(&u1, b"pass".to_vec(), &[21, 22])
      .await;
    assert_eq!(ok_send.expect("send pass"), 4);
    assert_eq!(drv.ext_stat().active_pass_handle_cnt, 2);

    drv.set_ext_chaos(ExtChaosCfg::new().with_cmsg_trunc_pct(100));
    let mut out_handle_li = Vec::new();
    let (trunc_res, _) = drv
      .uds_recv_with_handle(&u2, vec![0u8; 16], &mut out_handle_li)
      .await;
    assert_eq!(
      trunc_res.expect_err("cmsg_trunc").kind(),
      io::ErrorKind::InvalidData
    );
    assert!(out_handle_li.is_empty());
    assert_eq!(drv.ext_stat().cmsg_trunc_cnt, 1);
    assert_eq!(drv.ext_stat().active_pass_handle_cnt, 0);
  });
}

#[test]
fn proc_wait_consumes_the_exit_status_once() {
  let (drv, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  drv.set_proc_exit(4242, ProcExitStatus::Exited(7));
  let first = block_on(&drv, drv.proc_wait_exit(4242)).expect("first wait");
  assert_eq!(first, ProcExitStatus::Exited(7));

  // The consumed zombie status must not replay on the next wait: it parks until
  // a fresh exit is injected for the same pid.
  let mut fut = pin!(drv.proc_wait_exit(4242));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(
    matches!(fut.as_mut().poll(&mut cx), Poll::Pending),
    "a consumed status must not be reported twice"
  );

  drv.set_proc_exit(4242, ProcExitStatus::Signaled(9));
  let second = block_on(&drv, drv.proc_wait_exit(4242)).expect("second wait");
  assert_eq!(second, ProcExitStatus::Signaled(9));
}
