//! Connect-refused, TransmitFile and concurrent cancel-stress tests.

use super::*;

#[test]
fn tcp_connect_with_cancel_no_leak() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  let mut parked = false;

  // Dropping a handshake that carries the first payload releases its slot.
  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the cancelling client"),
    )
    .expect("adopt the cancelling client");
  let first = vec![0x7bu8; CONNECT_LEN];
  match poll_once(&wake, driver.tcp_connect_with(&client, addr, first)) {
    Poll::Pending => parked = true,
    Poll::Ready((res, _)) => assert!(res.is_ok(), "an inline handshake must succeed"),
  }
  drain_orphan(&driver);
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a dropped handshake must release its slot"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a dropped handshake must drain its orphan"
  );

  // The same holds when no peer answers: the connect parks until the future
  // is dropped, and the abandoned ConnectEx still drains.
  let (dead_listener, dead_addr) = listen(&driver, SockCfg::new());
  block_on(&driver, &wake, driver.sock_close(dead_listener)).expect("close the dead listener");
  let dead = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the refused client"),
    )
    .expect("adopt the refused client");
  match poll_once(
    &wake,
    driver.tcp_connect_with(&dead, dead_addr, vec![0x2eu8; SEG_LEN]),
  ) {
    Poll::Pending => parked = true,
    Poll::Ready((res, _)) => assert!(res.is_err(), "a closed port cannot answer the handshake"),
  }
  drain_orphan(&driver);
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a dropped refused handshake must release its slot"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a dropped refused handshake must drain its orphan"
  );
  assert!(parked, "at least one cancelled handshake must have parked");

  // The listener still serves a fresh handshake after both cancellations.
  let fresh = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);
  assert_eq!(driver.orphan_cnt(), 0, "accepting must create no orphan");

  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(fresh)).expect("close the fresh client");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the cancelling client");
  block_on(&driver, &wake, driver.sock_close(dead)).expect("close the refused client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  assert_eq!(driver.live_slot_cnt(), 0, "no slot may leak");
  assert_eq!(driver.orphan_cnt(), 0, "no orphan may leak");
  drop(driver);
  drop(wake);
}

/// Opens a client, closes the listener that answers its port, and returns the
/// client after its connect failed.
pub(crate) fn connect_refused(driver: &WinDriver, wake: &WinWake) -> Sock {
  let (dead_listener, dead_addr) = listen(driver, SockCfg::new());
  block_on(driver, wake, driver.sock_close(dead_listener)).expect("close the dead listener");
  let client = driver
    .sock_adopt(
      driver
        .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
        .expect("open the refused client"),
    )
    .expect("adopt the refused client");
  let err = block_on(driver, wake, driver.tcp_connect(&client, dead_addr))
    .expect_err("connecting a non-listening port must fail");
  assert_eq!(
    err.kind(),
    ErrorKind::ConnectionRefused,
    "a non-listening port must refuse the connect: {err}"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a refused connect must release its slot"
  );
  client
}

/// FNV-1a checksum of `data`.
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
  let path = env::temp_dir().join(format!("hio_win_transmit_{}_{seq}.bin", process::id()));
  fs::write(&path, data).expect("write the temporary file");
  path
}

#[cfg(feature = "fs")]
#[test]
fn win_send_file_handle() {
  let _guard = process_guard();
  let content: Vec<u8> = (0..FILE_LEN).map(|idx| (idx % 241) as u8).collect();
  let path = write_temp_file(&content);
  let file = fs::File::open(&path).expect("open the temporary file");
  let file_handle = file.as_raw_handle();

  let (driver, wake) = new_driver();
  let listener_cfg = SockCfg::new()
    .with_snd_buf(Some(TIGHT_BUF))
    .with_rcv_buf(Some(TIGHT_BUF));
  let (listener, addr) = listen(&driver, listener_cfg);
  let client = connect(
    &driver,
    &wake,
    addr,
    SockCfg::new().with_rcv_buf(Some(TIGHT_BUF)),
  );
  let server = accept(&driver, &wake, &listener);

  let zero = block_on(
    &driver,
    &wake,
    // SAFETY: `file` stays open for the whole test, and a zero-length range
    // hands nothing to the kernel.
    unsafe { driver.send_file_handle(file_handle, &server, 0, 0) },
  )
  .expect("a zero length transfer must succeed");
  assert_eq!(zero, 0, "a zero length transfer must move nothing");

  let len = (FILE_LEN as u64) - FILE_OFF;
  let (sent, received) = block_on(
    &driver,
    &wake,
    join2(
      // SAFETY: `file` stays open until this transfer completed below.
      unsafe { driver.send_file_handle(file_handle, &server, FILE_OFF, len) },
      read_exact_len(&driver, &client, len as usize),
    ),
  );
  assert_eq!(sent.expect("transfer the file range"), len);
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

  // A range that starts past the tail still moves the bytes the file holds.
  let (sent, received) = block_on(
    &driver,
    &wake,
    join2(
      // SAFETY: `file` stays open until this transfer completed below.
      unsafe { driver.send_file_handle(file_handle, &server, TAIL_OFF, TAIL_REQ) },
      read_exact_len(&driver, &client, TAIL_LEN),
    ),
  );
  assert_eq!(
    sent.expect("transfer the past-EOF range"),
    TAIL_LEN as u64,
    "a past-EOF request must stop at the file end"
  );
  let received = received.expect("receive the past-EOF range");
  assert_eq!(
    received.as_slice(),
    &content[FILE_LEN - TAIL_LEN..],
    "the past-EOF request must deliver exactly the trailing bytes"
  );

  // A transfer that starts at EOF has no byte left to move.
  let at_eof = block_on(
    &driver,
    &wake,
    // SAFETY: `file` stays open for the whole test, and an offset at EOF
    // returns immediately before handing any chunk to the kernel.
    unsafe { driver.send_file_handle(file_handle, &server, FILE_LEN as u64, TAIL_REQ) },
  )
  .expect("a transfer starting at EOF must return zero");
  assert_eq!(at_eof, 0, "a transfer starting at EOF moves nothing");

  // A transfer that parks under backpressure must release every slot when its
  // future is dropped; `file` stays live until the abandonment drains.
  let parked = poll_once(
    &wake,
    // SAFETY: `file` outlives the future and the abandonment drain below.
    unsafe { driver.send_file_handle(file_handle, &server, 0, FILE_LEN as u64) },
  );
  match parked {
    Poll::Pending => {}
    Poll::Ready(Ok(moved)) => assert!(moved > 0, "a completed transfer must move bytes"),
    Poll::Ready(Err(err)) => panic!("the parked transfer failed: {err}"),
  }
  drain_orphan(&driver);
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a dropped transfer must release its slot"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a dropped transfer must drain its orphan"
  );

  // Closing the sender first ends the stream, so the drain below only needs to
  // consume whatever bytes the aborted transfer had already queued.
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the sender");
  // Cancelling an in-flight `TransmitFile` may reset the connection instead of
  // letting the peer reach EOF; either outcome ends the drain.
  match block_on(&driver, &wake, read_exact_len(&driver, &client, FILE_LEN)) {
    Ok(_) => {}
    Err(err)
      if matches!(
        err.kind(),
        ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
      ) => {}
    Err(err) => panic!("unexpected error draining aborted transfer: {err}"),
  }
  drop(file);
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the receiver");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
  fs::remove_file(&path).expect("remove the temporary file");
}

#[test]
fn cancelled_stream_calls_keep_kernel_descriptors_alive() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);

  // Every pending receive is dropped right after its first poll, so the kernel
  // descriptor and the byte-count cell must stay at their addresses until the
  // cancellation completion is harvested.
  for _ in 0..CANCEL_ROUND {
    assert!(
      poll_once(&wake, driver.tcp_recv(&server, vec![0u8; 16])).is_pending(),
      "an empty stream must park the receive"
    );
  }
  drain_orphan(&driver);

  // The readiness probe hands the kernel a static zero-length descriptor and
  // no byte-count word, so dropping it pending must stay sound as well.
  for _ in 0..CANCEL_ROUND {
    let probe = ZeroRecvProbe::arm(&driver, &server).expect("arm the readiness probe");
    assert_eq!(driver.live_slot_cnt(), 1, "the probe owns one slot");
    drop(probe);
    drain_orphan(&driver);
  }

  // A full send buffer parks every send; a cancelled one keeps its descriptor
  // cell alive in the orphan table until the completion arrives.
  assert!(
    fill_send_buf(&driver, &wake, &client),
    "the send buffer must eventually fill"
  );
  for _ in 0..CANCEL_ROUND {
    assert!(
      poll_once(&wake, driver.tcp_send(&client, vec![0x5au8; FILL_CHUNK])).is_pending(),
      "a full send buffer must park the send"
    );
  }
  drain_orphan(&driver);

  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a cancelled stream call leaks no slot"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a cancelled stream call leaks no orphan"
  );
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the accepted socket");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the client socket");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_vec_cancel_stress() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());
  let client = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);

  // The inline table and the spilled heap table each own their byte count at a
  // fixed address, so a pending receive dropped right after its first poll
  // never leaves the kernel writing into a freed frame.
  for _ in 0..CANCEL_ROUND {
    let inline_li: Vec<Vec<u8>> = (0..INLINE_SEG_CNT).map(|_| vec![0u8; SEG_LEN]).collect();
    assert!(
      poll_once(&wake, driver.tcp_recv_vec(&server, inline_li)).is_pending(),
      "an idle peer must park the inline vector receive"
    );
    let spilled_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0u8; SEG_LEN]).collect();
    assert!(
      poll_once(&wake, driver.tcp_recv_vec(&server, spilled_li)).is_pending(),
      "an idle peer must park the spilled vector receive"
    );
  }
  drain_orphan(&driver);

  // A full send buffer parks both table shapes; dropping each one releases its
  // pooled byte-count cell only once the cancellation completion arrives.
  assert!(
    fill_send_buf(&driver, &wake, &client),
    "the send buffer must eventually fill"
  );
  for _ in 0..CANCEL_ROUND {
    let inline_li: Vec<Vec<u8>> = (0..INLINE_SEG_CNT).map(|_| vec![0x44u8; SEG_LEN]).collect();
    assert!(
      poll_once(&wake, driver.tcp_send_vec(&client, inline_li)).is_pending(),
      "a full send buffer must park the inline vector send"
    );
    let spilled_li: Vec<Vec<u8>> = (0..SEG_CNT).map(|_| vec![0x55u8; SEG_LEN]).collect();
    assert!(
      poll_once(&wake, driver.tcp_send_vec(&client, spilled_li)).is_pending(),
      "a full send buffer must park the spilled vector send"
    );
  }
  drain_orphan(&driver);

  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a cancelled vector call leaks no slot"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a cancelled vector call leaks no orphan"
  );
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the vector server");
  block_on(&driver, &wake, driver.sock_close(client)).expect("close the vector client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}

#[test]
fn tcp_accept_connect_cancel_stress() {
  let _guard = process_guard();
  let (driver, wake) = new_driver();
  let (listener, addr) = listen(&driver, SockCfg::new());

  // Every pending accept is dropped right after its first poll, so the pooled
  // address storage and byte count must both survive the cancellation.
  for _ in 0..CANCEL_ROUND {
    assert!(
      poll_once(&wake, driver.tcp_accept_unbound(&listener)).is_pending(),
      "an empty backlog must park the accept"
    );
  }
  drain_orphan(&driver);

  // A connect against a closed port parks or refuses at once; either outcome
  // must let the pooled destination cell go to the releasing completion.
  let (dead_listener, dead_addr) = listen(&driver, SockCfg::new());
  block_on(&driver, &wake, driver.sock_close(dead_listener)).expect("close the dead listener");
  for _ in 0..CANCEL_ROUND {
    let client = driver
      .sock_adopt(
        driver
          .sock_open(Domain::V4, SockType::Stream, &SockCfg::new())
          .expect("open the cancelling client"),
      )
      .expect("adopt the cancelling client");
    if let Poll::Ready(res) = poll_once(&wake, driver.tcp_connect(&client, dead_addr)) {
      assert!(
        res.is_err(),
        "a closed port cannot answer the cancelled connect"
      );
    }
    drain_orphan(&driver);
    block_on(&driver, &wake, driver.sock_close(client)).expect("close the cancelling client");
  }

  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "a cancelled accept or connect leaks no slot"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a cancelled accept or connect leaks no orphan"
  );

  // The listener still serves a fresh handshake after every cancellation.
  let fresh = connect(&driver, &wake, addr, SockCfg::new());
  let server = accept(&driver, &wake, &listener);
  assert_eq!(driver.orphan_cnt(), 0, "accepting must create no orphan");
  block_on(&driver, &wake, driver.sock_close(server)).expect("close the fresh server");
  block_on(&driver, &wake, driver.sock_close(fresh)).expect("close the fresh client");
  block_on(&driver, &wake, driver.sock_close(listener)).expect("close the listener");
  drop(driver);
  drop(wake);
}
