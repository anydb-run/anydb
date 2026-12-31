use super::*;

#[test]
fn new_driver_hands_out_wake_and_cfg() {
  let cfg = DriverCfg::new()
    .with_sq_cap(512)
    .with_cq_mult(4)
    .with_fixed_fd_cap(8)
    .with_submit_all(false);
  let (driver, wake) = MockPlatform::new_driver(&cfg).unwrap();
  assert_eq!(driver.log.cfg.get(), Some(cfg));
  assert_eq!(Rc::strong_count(&driver), 1);
  assert!(
    MockPlatform::probe_topo()
      .unwrap()
      .allowed_cpu_li()
      .is_empty()
  );

  // Both the handle handed out and the one kept by the loop reach the channel.
  wake.wake().unwrap();
  driver.local_wake().wake().unwrap();
  assert_eq!(driver.wake_rx.try_iter().count(), 2);

  assert_eq!(driver.flush_submit().unwrap(), 1);
  assert_eq!(
    driver.submit_wait(Some(Duration::from_millis(5))).unwrap(),
    0
  );
  assert_eq!(driver.log.flush_cnt.get(), 1);
  assert_eq!(driver.log.wait_cnt.get(), 1);
  assert_eq!(
    driver.log.wait_timeout.get(),
    Some(Duration::from_millis(5))
  );
}

#[test]
fn reclaim_idle_default_keeps_log_quiet() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  // The trait default must not reach any backend method, so no counter moves.
  driver.reclaim_idle();
  assert_eq!(driver.log.flush_cnt.get(), 0);
  assert_eq!(driver.log.wait_cnt.get(), 0);
  assert_eq!(driver.log.open_cnt.get(), 0);
  assert_eq!(driver.log.close_cnt.get(), 0);
}

#[test]
fn unbound_sock_crosses_thread_before_adopt() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let cfg = SockCfg::new()
    .with_reuse_addr(true)
    .with_reuse_port(true)
    .with_nodelay(true)
    .with_snd_buf(Some(65_536))
    .with_rcv_buf(Some(131_072))
    .with_v6_only(Some(true));
  let token = driver.sock_open(Domain::V6, SockType::Dgram, &cfg).unwrap();
  assert_eq!(token.domain, Domain::V6);
  assert_eq!(token.ty, SockType::Dgram);
  assert!(token.reuse_addr);

  // The driver stays on this thread; only the plain-data handle crosses.
  let token = thread::spawn(move || token).join().unwrap();
  assert_eq!(driver.log.adopt_domain.get(), None);
  let sock = driver.sock_adopt(token).unwrap();
  assert_eq!(sock.tag, 1);
  assert_eq!(driver.log.adopt_domain.get(), Some(Domain::V6));
  assert_eq!(driver.buf_pool_new(32, 4096).unwrap(), (32, 4096));
}

#[test]
fn sock_close_polls_ready_without_send() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let token = driver
    .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
    .unwrap();
  let sock = driver.sock_adopt(token).unwrap();
  let tag = sock.tag;

  // `MockDriver` is `!Send`, so this future is `!Send` too: the call only
  // compiles because the trait method imposes no `Send` bound.
  let mut close = pin!(driver.sock_close(sock));
  let mut cx = Context::from_waker(Waker::noop());
  let out = match close.as_mut().poll(&mut cx) {
    Poll::Ready(out) => out,
    Poll::Pending => panic!("the mock close must complete at once"),
  };
  out.unwrap();
  assert_eq!(driver.log.close_cnt.get(), 1);
  assert_eq!(driver.log.close_tag.get(), tag);
}

/// Exercise the standard conversions without relying on backend-specific methods.
#[cfg(all(feature = "std", not(miri)))]
fn adopt_std_sock<D: NetStdDriver>(
  driver: &D,
  tcp: TcpStream,
  udp: UdpSocket,
) -> IoResult<[D::Sock; 2]> {
  Ok([
    driver.sock_from_std_tcp(tcp)?,
    driver.sock_from_std_udp(udp)?,
  ])
}

#[cfg(all(feature = "std", not(miri)))]
#[test]
fn std_sock_conversion_adopts_loopback() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();

  let listener = TcpListener::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
  let _peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
  let (accepted, _) = listener.accept().unwrap();
  let tcp_port = u32::from(accepted.local_addr().unwrap().port());

  let udp = UdpSocket::bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)).unwrap();
  let udp_port = u32::from(udp.local_addr().unwrap().port());
  let [tcp_sock, udp_sock] = adopt_std_sock(driver.as_ref(), accepted, udp).unwrap();
  assert_eq!(tcp_sock.tag, tcp_port);
  assert_eq!(udp_sock.tag, udp_port);
}

/// Transfers one file range to a socket through the two bridge traits.
///
/// The helper names neither the driver nor either wrapper, so it proves that a
/// protocol package can compose `SendFileDriver`, `AsDriverFile` and
/// `AsDriverSock` with zero knowledge of the concrete backend. The driver pointer
/// guard rejects a file and a socket that belong to different loops.
async fn send_file<D, F, S>(file: &F, sock: &S, off: u64, len: u64) -> IoResult<u64>
where
  D: SendFileDriver,
  F: AsDriverFile<D>,
  S: AsDriverSock<D>,
{
  let driver = file.driver();
  assert!(
    Rc::ptr_eq(driver, sock.driver()),
    "a file and a socket must share one driver"
  );
  driver
    .send_file_raw(file.driver_file(), sock.driver_sock(), off, len)
    .await
}

/// Key material with distinct marker bytes, so a leak shows up in formatting.
fn ktls_key() -> KtlsKey {
  KtlsKey {
    version: KtlsVersion::Tls13,
    cipher: KtlsCipher::Aes256Gcm,
    key: [0xAB; 32],
    iv: [0xCD; 12],
    salt: [0xEF; 4],
    seq: 7,
  }
}

/// Renames from a long-lived source onto a path local to this function.
///
/// The destination cannot outlive `this` call, so the helper only compiles when
/// `fs_rename` keeps the source and destination lifetimes separate.
fn rename_with_short_dst<D: FsDriver>(driver: &D, src: PathView<'_>) -> IoResult<()> {
  let dst = PathView::new(b"dst-seg");
  block_on_once(driver.fs_rename(src, dst))
}

#[test]
fn send_file_bridge_checks_driver_pointer() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let sock = MockSockHandle {
    driver: Rc::clone(&driver),
    sock: SockHandle { tag: 4 },
  };
  let file = MockFileHandle {
    driver: Rc::clone(&driver),
    file: MockFile,
  };

  let sent = block_on_once(send_file::<MockDriver, _, _>(&file, &sock, 512, 8192)).unwrap();
  assert_eq!(sent, 8192);
  assert_eq!(driver.log.send_file_len.get(), 8192);
}

#[test]
#[should_panic(expected = "must share one driver")]
fn send_file_bridge_reject_foreign_driver() {
  let (file_driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let (sock_driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let sock = MockSockHandle {
    driver: sock_driver,
    sock: SockHandle { tag: 5 },
  };
  let file = MockFileHandle {
    driver: file_driver,
    file: MockFile,
  };
  // The guard must reject handles from two different loops instead of
  // transferring a file through a driver that never opened it.
  let _ = block_on_once(send_file::<MockDriver, _, _>(&file, &sock, 0, 1));
}

#[test]
fn as_ktls_fd_default_is_unsupported() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let handle = MockSockHandle {
    driver: Rc::clone(&driver),
    sock: SockHandle { tag: 6 },
  };
  assert_eq!(handle.ktls_raw_fd(), None);
  assert_eq!(handle.driver_sock().tag, 6);

  let tx = ktls_key();
  let rx = ktls_key();
  let err = handle.install_ktls(&tx, &rx).unwrap_err();
  assert_eq!(err.kind(), ErrorKind::Unsupported);

  // Both blanket impls forward to the wrapped handle.
  let borrowed = &handle;
  assert_eq!(AsKtlsFd::ktls_raw_fd(&borrowed), None);
  let mut owned = handle;
  let borrowed_mut = &mut owned;
  assert_eq!(AsKtlsFd::ktls_raw_fd(&borrowed_mut), None);
  assert!(AsKtlsFd::install_ktls(&borrowed_mut, &tx, &rx).is_err());
}

#[test]
fn as_ktls_fd_forward_reference() {
  let base = MockKtlsFd {
    fd: 42,
    install_cnt: Cell::new(0),
  };
  let tx = ktls_key();
  let rx = ktls_key();

  let shared = &base;
  assert_eq!(AsKtlsFd::ktls_raw_fd(&shared), Some(42));
  AsKtlsFd::install_ktls(&shared, &tx, &rx).unwrap();
  assert_eq!(base.install_cnt.get(), 1);

  let mut owned = base;
  let exclusive = &mut owned;
  assert_eq!(AsKtlsFd::ktls_raw_fd(&exclusive), Some(42));
  AsKtlsFd::install_ktls(&exclusive, &tx, &rx).unwrap();
  assert_eq!(owned.install_cnt.get(), 2);
}

#[test]
fn ktls_key_debug_redact_secret() {
  let text = format!("{:?}", ktls_key());
  assert!(text.contains("version: Tls13"));
  assert!(text.contains("cipher: Aes256Gcm"));
  assert!(text.contains("seq: 7"));
  assert_eq!(text.matches("[redacted]").count(), 3);
  // Decimal renderings of the marker bytes must never reach the output.
  assert!(!text.contains("171"));
  assert!(!text.contains("205"));
  assert!(!text.contains("239"));
}

#[test]
fn ktls_key_secret_slice_len_follows_cipher() {
  let key = ktls_key();
  assert_eq!(key.key_slice(), &[0xAB; 32]);
  assert_eq!(key.iv_slice(), &[0xCD; 8]);

  let aes128 = KtlsKey {
    cipher: KtlsCipher::Aes128Gcm,
    ..ktls_key()
  };
  assert_eq!(aes128.key_slice(), &[0xAB; 16]);
  assert_eq!(aes128.iv_slice(), &[0xCD; 8]);

  let chacha = KtlsKey {
    cipher: KtlsCipher::Chacha20Poly1305,
    ..ktls_key()
  };
  assert_eq!(chacha.key_slice(), &[0xAB; 32]);
  assert_eq!(chacha.iv_slice(), &[0xCD; 12]);
}

/// Reads `len` bytes starting at `offset` in a dropped-but-still-allocated
/// object and reports whether every one of them is zero.
///
/// No reference (`&KtlsKey` or `&[u8]`) is ever formed over the slot, so the
/// inspection stays sound after [`ptr::drop_in_place`].
///
/// # Safety
///
/// `base` must point to a live allocation of at least `offset + len` bytes,
/// the bytes in that range must be initialized, and no reference into the
/// allocation may exist for the duration of the call.
unsafe fn is_zero_field(base: *const u8, offset: usize, len: usize) -> bool {
  (0..len).all(|idx| {
    // SAFETY: the caller guarantees `offset + len` initialized bytes start at
    // `base`, so `offset + idx` stays in bounds for every `idx < len`; `read`
    // copies one `u8` without creating a reference.
    unsafe { base.add(offset + idx).read() == 0 }
  })
}

#[test]
fn ktls_key_drop_wipe() {
  let mut slot = MaybeUninit::new(ktls_key());
  // Run the destructor in place, then inspect the stack slot it just cleared.
  // The slot stays allocated until this function returns, and no reference is
  // formed over it afterwards, so the observation is sound and Miri validates
  // every volatile write of the wipe.
  let base = slot.as_mut_ptr();
  // SAFETY: `slot` holds an initialized `KtlsKey` and its destructor runs
  // exactly once here; `MaybeUninit` suppresses any second drop when the scope
  // ends.
  unsafe { ptr::drop_in_place(base) };
  let base = base.cast::<u8>();
  // SAFETY: `base` covers the whole, still allocated `KtlsKey`; the destructor
  // wiped the three secret arrays to zero, leaving those bytes initialized, and
  // `offset_of!` keeps every read inside the object.
  unsafe {
    assert!(is_zero_field(base, offset_of!(KtlsKey, key), 32));
    assert!(is_zero_field(base, offset_of!(KtlsKey, iv), 12));
    assert!(is_zero_field(base, offset_of!(KtlsKey, salt), 4));
  }
}

#[test]
fn open_opt_default_and_builder() {
  let opt = OpenOpt::new();
  assert_eq!(opt, OpenOpt::default());
  assert_eq!(opt.mode, 0o666);
  assert!(!opt.read);
  assert!(!opt.write);
  assert!(!opt.create);
  assert!(!opt.create_new);
  assert!(!opt.truncate);
  assert!(!opt.append);
  assert!(!opt.direct);
  assert!(!opt.no_cache);

  let full = opt
    .with_read(true)
    .with_write(true)
    .with_create(true)
    .with_create_new(true)
    .with_truncate(true)
    .with_append(true)
    .with_direct(true)
    .with_no_cache(true)
    .with_mode(0o600);
  assert!(full.read);
  assert!(full.write);
  assert!(full.create);
  assert!(full.create_new);
  assert!(full.truncate);
  assert!(full.append);
  assert!(full.direct);
  assert!(full.no_cache);
  assert_eq!(full.mode, 0o600);
  // Builders take `self` by value, so the original keeps its defaults.
  assert_eq!(opt, OpenOpt::new());
}

#[test]
fn fs_rename_accept_distinct_path_lifetime() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let src = PathView::new(b"src-seg");
  rename_with_short_dst(driver.as_ref(), src).unwrap();
  assert_eq!(driver.log.rename_src_len.get(), src.len());
  assert_eq!(
    driver.log.rename_dst_len.get(),
    PathView::new(b"dst-seg").len()
  );
}

#[test]
fn dir_entry_name_str() {
  let entry = DirEntry {
    name: PathOwned::from("seg-0001.log"),
    is_file: true,
    is_dir: false,
  };
  assert_eq!(entry.name_str(), Some("seg-0001.log"));
  assert!(entry.is_file);
  assert!(!entry.is_dir);

  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let entry_li = block_on_once(driver.fs_read_dir(PathView::new(b"data"))).unwrap();
  let first = entry_li.first().unwrap();
  assert_eq!(first.name_str(), Some("seg-0001.log"));
  assert!(first.is_file);
}

#[test]
fn try_send_batch_broadcast_single_addr() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let sock = SockHandle { tag: 9 };
  let pkt_li: [&[u8]; 3] = [b"a", b"bb", b"ccc"];
  let out = driver.try_send_batch(&sock, &pkt_li, &[mock_addr(7_000)]);
  assert!(matches!(out, Some(Ok(3))));
  assert_eq!(driver.log.broadcast_cnt.get(), 1);
  assert_eq!(driver.log.per_packet_cnt.get(), 0);
  assert_eq!(driver.log.pkt_cnt.get(), 3);
}

#[test]
fn try_send_batch_per_packet_addr() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let sock = SockHandle { tag: 10 };
  let pkt_li: [&[u8]; 2] = [b"x", b"yy"];
  let addr_li = [mock_addr(7_000), mock_addr(7_001)];
  let out = driver.try_send_batch(&sock, &pkt_li, &addr_li);
  assert!(matches!(out, Some(Ok(2))));
  assert_eq!(driver.log.broadcast_cnt.get(), 0);
  assert_eq!(driver.log.per_packet_cnt.get(), 1);
  assert_eq!(driver.log.pkt_cnt.get(), 2);
}

#[test]
fn try_send_gso_single_call() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let sock = SockHandle { tag: 12 };
  let seg_li: [&[u8]; 2] = [b"hello", b"world"];
  let out = driver.try_send_gso(&sock, &seg_li, mock_addr(7_001), 1_200);
  // The count is payload bytes, matching the single-datagram send contract.
  assert!(matches!(out, Some(Ok(10))));
  assert_eq!(driver.log.gso_seg.get(), Some(1_200));
  assert_eq!(driver.log.gso_pkt_cnt.get(), 2);
}

#[test]
fn try_send_batch_empty_and_truncated() {
  let (driver, _) = MockPlatform::new_driver(&DriverCfg::new()).unwrap();
  let sock = SockHandle { tag: 11 };
  let pkt_li: [&[u8]; 3] = [b"a", b"bb", b"ccc"];

  // No destination at all: nothing is sent and the count is zero.
  let out = driver.try_send_batch(&sock, &pkt_li, &[]);
  assert!(matches!(out, Some(Ok(0))));

  // Fewer addresses than packets: only the paired prefix is sent.
  let addr_li = [mock_addr(7_000), mock_addr(7_001)];
  let out = driver.try_send_batch(&sock, &pkt_li, &addr_li);
  assert!(matches!(out, Some(Ok(2))));
}
