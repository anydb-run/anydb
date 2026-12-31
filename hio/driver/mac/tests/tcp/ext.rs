//! Extended macOS TCP sendfile, IPv6, managed-tier and vector-cancel tests.

use super::*;

#[cfg(feature = "fs")]
fn checksum(data: &[u8]) -> u64 {
  data.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, byte| {
    (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
  })
}

/// Creates a uniquely named temporary file filled with `data`.
#[cfg(feature = "fs")]
fn write_temp_file(data: &[u8]) -> PathBuf {
  let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
  let path = env::temp_dir().join(format!("hio_mac_sendfile_{}_{seq}.bin", process::id()));
  fs::write(&path, data).expect("write the temporary file");
  path
}

#[cfg(feature = "fs")]
#[test]
fn darwin_sendfile_large_transfer_and_zero_len() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let content: Vec<u8> = (0..FILE_LEN).map(|idx| (idx % 241) as u8).collect();
  let path = write_temp_file(&content);
  let file = fs::File::open(&path).expect("open the temporary file");

  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let listener_cfg = SockCfg::new()
    .with_snd_buf(Some(TIGHT_BUF))
    .with_rcv_buf(Some(TIGHT_BUF));
  let (listener, addr) = listen(&driver, listener_cfg);
  let client_cfg = SockCfg::new().with_rcv_buf(Some(TIGHT_BUF));
  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &client_cfg)
        .expect("open the receiver"),
    )
    .expect("adopt the receiver");
  block_on(&driver, &wake, driver.tcp_connect(&client, addr)).expect("connect the receiver");
  let (unbound, _) =
    block_on(&driver, &wake, driver.tcp_accept_unbound(&listener)).expect("accept the receiver");
  let server = driver.sock_adopt(unbound).expect("adopt the sender");

  let file_fd = file.as_raw_fd();
  let zero = block_on(&driver, &wake, driver.send_file_fd(file_fd, &server, 0, 0))
    .expect("a zero length send-file must succeed");
  assert_eq!(zero, 0, "a zero length send-file must move nothing");

  let len = (FILE_LEN as u64) - FILE_OFF;
  let (sent, received) = block_on(
    &driver,
    &wake,
    join(
      driver.send_file_fd(file_fd, &server, FILE_OFF, len),
      read_exact_len(&driver, &client, len as usize),
    ),
  );
  assert_eq!(sent.expect("send the file range"), len);
  let received = received.expect("receive the file range");
  assert_eq!(received.len(), len as usize);
  let expect = &content[FILE_OFF as usize..];
  assert_eq!(
    checksum(&received),
    checksum(expect),
    "the transferred range must match the file bytes"
  );
  assert_eq!(
    received.as_slice(),
    expect,
    "the transferred range must be byte exact"
  );

  drop(file);
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the sender");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the receiver");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
  fs::remove_file(&path).expect("remove the temporary file");
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[cfg(feature = "fs")]
#[test]
fn darwin_sendfile_clamps_the_range_at_off_t_max() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let content: Vec<u8> = (0..64).map(|idx| (idx % 241) as u8).collect();
  let path = write_temp_file(&content);
  let file = fs::File::open(&path).expect("open the temporary file");

  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let (listener, addr) = listen(&driver, SockCfg::new());
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);
  let file_fd = file.as_raw_fd();

  // A range crossing the `off_t` maximum must stop at the field limit instead
  // of wrapping to a negative offset the kernel would read from elsewhere.
  let off = i64::MAX as u64 - 4;
  let sent = block_on(
    &driver,
    &wake,
    driver.send_file_fd(file_fd, &server, off, 100),
  )
  .expect("the clamped range must not overflow off_t");
  assert_eq!(sent, 0, "an offset past the file end moves nothing");

  // An offset exactly at the limit leaves no representable byte.
  let sent = block_on(
    &driver,
    &wake,
    driver.send_file_fd(file_fd, &server, i64::MAX as u64, 1),
  )
  .expect("an empty clamped range is not an error");
  assert_eq!(sent, 0, "no byte fits past the off_t maximum");

  drop(file);
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the sender");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the receiver");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
  fs::remove_file(&path).expect("remove the temporary file");
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn tcp_ipv6_loopback_roundtrip() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

  let listener = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V6, SockType::Stream, &SockCfg::new())
        .expect("open the ipv6 listener"),
    )
    .expect("adopt the ipv6 listener");
  driver
    .tcp_bind(&listener, "[::1]:0".parse().expect("ipv6 loopback address"))
    .expect("bind the ipv6 listener");
  driver.tcp_listen(&listener, BACKLOG).expect("listen");
  let addr = driver
    .tcp_local_addr(&listener)
    .expect("read the ipv6 listener address");
  assert!(addr.is_ipv6(), "the bound address must be an ipv6 address");
  assert!(
    addr.ip().is_loopback(),
    "the bound address must be loopback"
  );

  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V6, SockType::Stream, &SockCfg::new())
        .expect("open the ipv6 client"),
    )
    .expect("adopt the ipv6 client");
  let first = b"ipv6-connectx-payload".to_vec();
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_connect_with(&client, addr, first.clone()),
  );
  let sent = res.expect("connect the ipv6 client with a first payload");
  assert_eq!(sent, first.len(), "the first payload must be queued whole");
  assert_eq!(back, first, "the first payload must come back unchanged");

  let server = accept(&driver, &wake, &listener);
  let client_addr = driver
    .tcp_local_addr(&client)
    .expect("read the ipv6 client address");
  assert_eq!(
    driver.tcp_peer_addr(&server).expect("ipv6 server peer"),
    client_addr,
    "the accepted peer must be the ipv6 client"
  );
  assert_eq!(
    driver.tcp_peer_addr(&client).expect("ipv6 client peer"),
    addr,
    "the client must peer with the ipv6 listener"
  );
  assert!(client_addr.is_ipv6(), "the client address must be ipv6");

  let got = block_on(
    &driver,
    &wake,
    read_exact_len(&driver, &server, first.len()),
  )
  .expect("read the ipv6 first payload");
  assert_eq!(got, first, "the ipv6 first payload must arrive intact");

  let echo = b"ipv6-echo".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&server, echo.clone()));
  assert_eq!(res.expect("send the ipv6 echo"), echo.len());
  let (res, recv_buf) = block_on(&driver, &wake, driver.tcp_recv(&client, vec![0u8; 32]));
  let n = res.expect("receive the ipv6 echo");
  assert_eq!(&recv_buf[..n], echo.as_slice());

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the ipv6 server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the ipv6 client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the ipv6 listener");
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn tcp_connect_closed_port_and_connectx_edge() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

  // A port bound and then released has no listener, so every handshake is
  // answered with a reset.
  let dead = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the dead listener"),
    )
    .expect("adopt the dead listener");
  driver
    .tcp_bind(&dead, "127.0.0.1:0".parse().expect("loopback address"))
    .expect("bind the dead listener");
  let dead_addr = driver
    .tcp_local_addr(&dead)
    .expect("read the dead listener address");
  block_on(&driver, &wake, driver.sock_close(dead)).expect("close the dead listener");

  let refused = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the refused client"),
    )
    .expect("adopt the refused client");
  let err = block_on(&driver, &wake, driver.tcp_connect(&refused, dead_addr))
    .expect_err("connecting a non-listening port must fail");
  assert_eq!(
    err.kind(),
    io::ErrorKind::ConnectionRefused,
    "a non-listening port must refuse the connect: {err}"
  );
  block_on(&driver, &wake, driver.sock_close(refused)).expect("close the refused client");

  let refusedx = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the refused connectx client"),
    )
    .expect("adopt the refused connectx client");
  let first = b"connectx-refused".to_vec();
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_connect_with(&refusedx, dead_addr, first.clone()),
  );
  let err = res.expect_err("connectx against a non-listening port must fail");
  assert_eq!(
    err.kind(),
    io::ErrorKind::ConnectionRefused,
    "connectx must surface the refusal: {err}"
  );
  assert_eq!(
    back, first,
    "the failed connectx must hand the payload back"
  );
  block_on(&driver, &wake, driver.sock_close(refusedx)).expect("close the refused connectx client");

  let (listener, addr) = listen(&driver, SockCfg::new());

  // An empty first payload still completes the handshake and yields a stream.
  let empty_client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the empty client"),
    )
    .expect("adopt the empty client");
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_connect_with(&empty_client, addr, Vec::new()),
  );
  assert_eq!(
    res.expect("an empty first payload must still connect"),
    0,
    "an empty first payload moves no byte"
  );
  assert!(back.is_empty(), "the empty payload must come back empty");
  let empty_server = accept(&driver, &wake, &listener);
  let ping = b"after-empty".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&empty_client, ping.clone()));
  assert_eq!(res.expect("send after an empty connect"), ping.len());
  let got = block_on(
    &driver,
    &wake,
    read_exact_len(&driver, &empty_server, ping.len()),
  )
  .expect("read after an empty connect");
  assert_eq!(
    got, ping,
    "an empty connectx must still yield a usable stream"
  );

  // A large first payload may be queued only in part; the remainder must
  // follow it with no byte duplicated.
  let payload: Vec<u8> = (0..CONNECTX_LEN).map(|idx| (idx % 251) as u8).collect();
  let big_client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the connectx client"),
    )
    .expect("adopt the connectx client");
  let (res, back) = block_on(
    &driver,
    &wake,
    driver.tcp_connect_with(&big_client, addr, payload.clone()),
  );
  let queued = res.expect("connectx with a large first payload");
  assert!(
    queued <= CONNECTX_LEN,
    "connectx cannot queue more than it was given"
  );
  assert_eq!(back, payload, "the payload must come back unchanged");
  let big_server = accept(&driver, &wake, &listener);
  let (rest, received) = block_on(
    &driver,
    &wake,
    join(
      send_all(&driver, &big_client, &payload[queued..]),
      read_exact_len(&driver, &big_server, CONNECTX_LEN),
    ),
  );
  assert_eq!(
    rest.expect("send the connectx remainder"),
    CONNECTX_LEN - queued
  );
  assert_eq!(
    received.expect("read the connectx payload"),
    payload,
    "the queued prefix plus the remainder must be byte exact"
  );

  block_on(&driver, &wake, driver.sock_close(big_server)).expect("close the connectx server");
  block_on(&driver, &wake, driver.sock_close(big_client)).expect("close the connectx client");
  block_on(&driver, &wake, driver.sock_close(empty_server)).expect("close the empty server");
  block_on(&driver, &wake, driver.sock_close(empty_client)).expect("close the empty client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn tcp_recv_managed_tier_multi_chunk_and_eof() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let (listener, addr) = listen(&driver, SockCfg::new());
  let pool = driver
    .buf_pool_new(16, 65_536)
    .expect("create the managed pool");

  // The 1500-byte hint is the only payload that rents the K2 tier.
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let tier_payload: Vec<u8> = (0..1500).map(|idx| (idx % 251) as u8).collect();
  let sent = block_on(&driver, &wake, send_all(&driver, &client, &tier_payload))
    .expect("send the K2 payload");
  assert_eq!(sent, tier_payload.len());
  let tier_server = accept(&driver, &wake, &listener);
  let buf = block_on(&driver, &wake, driver.tcp_recv_managed(&tier_server, &pool))
    .expect("receive the K2 block");
  assert_eq!(
    buf.class(),
    SizeClass::K2,
    "a 1500-byte hint must rent the K2 class, not {:?}",
    buf.class()
  );
  assert_eq!(buf.buf_len(), tier_payload.len());
  assert_eq!(buf.as_init(), tier_payload.as_slice());
  drop(buf);
  assert_eq!(rented_block_cnt(&pool), 0, "the K2 block must return");
  block_on(&driver, &wake, driver.sock_close(tier_server)).expect("close the K2 server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the K2 client");

  // A stream above the largest block must be reassembled from several chunks.
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let stream_server = accept(&driver, &wake, &listener);
  let stream: Vec<u8> = (0..STREAM_LEN).map(|idx| (idx % 251) as u8).collect();
  let (sent, received) = block_on(
    &driver,
    &wake,
    join(
      send_all(&driver, &client, &stream),
      read_managed_len(&driver, &stream_server, &pool, STREAM_LEN),
    ),
  );
  assert_eq!(sent.expect("stream the payload"), STREAM_LEN);
  assert_eq!(
    received.expect("read the managed stream"),
    stream,
    "the managed blocks must reassemble the whole stream"
  );

  // A half-close surfaces as a zero-length block and releases its rental.
  block_on(
    &driver,
    &wake,
    driver.tcp_shutdown(&client, Shutdown::Write),
  )
  .expect("half-close the stream client");
  let eof = block_on(
    &driver,
    &wake,
    driver.tcp_recv_managed(&stream_server, &pool),
  )
  .expect("read the end of the managed stream");
  assert_eq!(
    eof.buf_len(),
    0,
    "a write half-close must surface as an empty block"
  );
  drop(eof);
  assert_eq!(rented_block_cnt(&pool), 0, "the EOF block must return");
  driver.reclaim_idle();
  assert_eq!(
    rented_block_cnt(&pool),
    0,
    "reclaiming idle state must not keep a block alive"
  );

  block_on(&driver, &wake, driver.sock_close(stream_server)).expect("close the stream server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the stream client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(pool);
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn tcp_vectored_heap_spill_and_cancel_drop() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");
  let (listener, addr) = listen(&driver, SockCfg::new());
  let client = connect(
    &driver,
    &wake,
    addr,
    SockCfg::new().with_snd_buf(Some(TIGHT_BUF)),
  );
  let server = accept(&driver, &wake, &listener);

  // Above the stack table the driver spills into its heap vector.
  let seg_li: Vec<Vec<u8>> = (0..SEG_CNT)
    .map(|seg| {
      (0..SEG_LEN)
        .map(|idx| (seg * SEG_LEN + idx) as u8)
        .collect()
    })
    .collect();
  let (res, back_li) = block_on(&driver, &wake, driver.tcp_send_vec(&client, seg_li.clone()));
  assert_eq!(res.expect("send the spilled vector"), SEG_CNT * SEG_LEN);
  assert_eq!(
    back_li, seg_li,
    "the spilled send vector must come back intact"
  );

  let recv_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0u8; SEG_LEN]).collect();
  let (res, recv_li) = block_on(&driver, &wake, driver.tcp_recv_vec(&server, recv_li));
  assert_eq!(res.expect("receive the spilled vector"), SEG_CNT * SEG_LEN);
  let got: Vec<u8> = recv_li.iter().flatten().copied().collect();
  let expect: Vec<u8> = seg_li.iter().flatten().copied().collect();
  assert_eq!(
    got, expect,
    "the spilled receive vector must reassemble the payload"
  );

  // Cancelling an uncompleted vector receive on an idle peer must restore and
  // drop every segment, leaving the socket usable.
  let idle_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0u8; SEG_LEN]).collect();
  assert!(
    poll_once(&wake, driver.tcp_recv_vec(&server, idle_li)).is_pending(),
    "an idle peer must park the vector receive"
  );
  assert_eq!(
    driver.ready_live_cnt(),
    3,
    "the driver must still own its three sockets"
  );
  let probe = b"probe".to_vec();
  let (res, _) = block_on(&driver, &wake, driver.tcp_send(&client, probe.clone()));
  assert_eq!(
    res.expect("send after a cancelled vector receive"),
    probe.len()
  );
  let probe_li = vec![vec![0u8; 16]];
  let (res, probe_li) = block_on(&driver, &wake, driver.tcp_recv_vec(&server, probe_li));
  assert_eq!(
    res.expect("receive after a cancelled vector receive"),
    probe.len()
  );
  let got: Vec<u8> = probe_li.iter().flatten().copied().collect();
  assert_eq!(
    got, probe,
    "the socket must stay usable after the cancellation"
  );

  // Fill the send buffer, then cancel a vector send parked under backpressure.
  // A partial `writev` may still slip into an ACK window, so keep resending
  // the vector until the kernel refuses it outright.
  assert!(
    fill_send_buf(&driver, &wake, &client),
    "the send buffer must eventually fill"
  );
  let mut blocked_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0x33u8; SEG_LEN]).collect();
  let mut parked = false;
  for _ in 0..FILL_ITER {
    match poll_once(&wake, driver.tcp_send_vec(&client, blocked_li)) {
      Poll::Ready((Ok(n), back)) => {
        assert!(n > 0, "a partial vector send must move bytes");
        blocked_li = back;
      }
      Poll::Ready((Err(err), _back)) => panic!("vector send failed while filling: {err}"),
      Poll::Pending => {
        parked = true;
        break;
      }
    }
  }
  assert!(parked, "a full send buffer must park the vector send");
  assert_eq!(
    driver.ready_live_cnt(),
    3,
    "the driver must still own its three sockets"
  );

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the vector server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the vector client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(
    driver.ready_live_cnt(),
    0,
    "every readiness slot must be released"
  );
  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}

#[test]
fn net_error_and_sendfile_edge() {
  let _guard = process_guard();
  let before_cnt = open_fd_cnt();
  let (driver, wake) = MacDriver::new(&DriverCfg::new()).expect("create the macOS driver");

  // A handle owned by another loop is rejected, and its destructor still
  // releases the descriptor.
  let (foreign_driver, foreign_wake) =
    MacDriver::new(&DriverCfg::new()).expect("create the foreign driver");
  let foreign = foreign_driver
    .sock_adopt(
      foreign_driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the foreign socket"),
    )
    .expect("adopt the foreign socket");
  let err = block_on(&driver, &wake, driver.sock_close(foreign))
    .expect_err("a foreign close must be rejected");
  assert_eq!(
    err.kind(),
    io::ErrorKind::InvalidInput,
    "a foreign close must report InvalidInput: {err}"
  );
  drop(foreign_driver);
  drop(foreign_wake);

  // A standard UDP socket is adopted as a datagram handle and closes cleanly.
  let udp = UdpSocket::bind("127.0.0.1:0").expect("bind the standard udp socket");
  assert!(
    udp
      .local_addr()
      .expect("read the udp address")
      .ip()
      .is_loopback(),
    "the probe socket must bind loopback"
  );
  let udp_sock = driver
    .sock_from_std_udp(udp)
    .expect("adopt the standard udp socket");
  assert_eq!(
    udp_sock.sock_type(),
    SockType::Dgram,
    "the adopted handle must stay a datagram socket"
  );
  assert_eq!(udp_sock.domain(), Domain::V4);
  block_on(&driver, &wake, driver.sock_close(udp_sock)).expect("close the adopted udp socket");

  // A degenerate pool geometry is rejected before any arena is mapped.
  let err = driver
    .buf_pool_new(0, 16)
    .err()
    .expect("a zero capacity pool must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
  let err = driver
    .buf_pool_new(16, 0)
    .err()
    .expect("a zero length pool must be rejected");
  assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

  #[cfg(feature = "fs")]
  {
    let content: Vec<u8> = (0..FILE_LEN).map(|idx| (idx % 241) as u8).collect();
    let path = write_temp_file(&content);
    let file = fs::File::open(&path).expect("open the temporary file");
    let file_fd = file.as_raw_fd();
    let file_len = content.len() as u64;

    let (listener, addr) = listen(&driver, SockCfg::new().with_snd_buf(Some(TIGHT_BUF)));
    let client = connect(&driver, &wake, addr, SockCfg::new());
    let server = accept(&driver, &wake, &listener);

    let err = block_on(
      &driver,
      &wake,
      driver.send_file_fd(file_fd, &server, i64::MAX as u64 + 1, 16),
    )
    .expect_err("an offset beyond off_t must be rejected");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

    // A range that runs past the file end stops at the file EOF.
    let off = FILE_OFF;
    let len = file_len + FILE_OFF;
    let (sent, received) = block_on(
      &driver,
      &wake,
      join(
        driver.send_file_fd(file_fd, &server, off, len),
        read_exact_len(&driver, &client, (file_len - off) as usize),
      ),
    );
    assert_eq!(
      sent.expect("send past the file end"),
      file_len - off,
      "the transfer must stop at the file EOF"
    );
    assert_eq!(
      received.expect("read the truncated range"),
      content[off as usize..].to_vec()
    );

    // Fill the sender buffer, then cancel a sendfile parked on backpressure.
    assert!(
      fill_send_buf(&driver, &wake, &server),
      "the sender buffer must eventually fill"
    );
    let live_cnt = driver.ready_live_cnt();
    assert!(
      poll_once(&wake, driver.send_file_fd(file_fd, &server, 0, file_len)).is_pending(),
      "a full sender buffer must park the sendfile"
    );
    assert_eq!(
      driver.ready_live_cnt(),
      live_cnt,
      "the cancelled sendfile must leave the driver's sockets registered"
    );

    drop(file);
    block_on(&driver, &wake, driver.sock_close(server)).expect("close the sendfile sender");
    block_on(&driver, &wake, driver.sock_close(client)).expect("close the sendfile receiver");
    block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
    fs::remove_file(&path).expect("remove the temporary file");
  }

  drop(driver);
  drop(wake);
  assert_eq!(open_fd_cnt(), before_cnt, "no descriptor may leak");
}
