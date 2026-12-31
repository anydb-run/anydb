use super::*;

/// Runs one handshake with the given ALPN offers and checks both sides.
fn assert_alpn(client_proto: &[&[u8]], server_proto: &[&[u8]], expect: Option<&[u8]>) {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg_alpn(client_proto, server_proto);
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

  assert_eq!(client.alpn_protocol(), expect, "client protocol");
  assert_eq!(server.alpn_protocol(), expect, "server protocol");
  // The tag lives in padding next to `broken`, so the userspace machine and
  // the idle stream keep their size.
  assert_eq!(client.user_tls_size(), USER_TLS_SIZE);
  assert_eq!(server.user_tls_size(), USER_TLS_SIZE);
  // Two pointers for the machine slot and one flags word, so the idle stream
  // stays at the transport plus four words even with the protocol tag.
  assert!(size_of::<TlsStream<TcpStream<MockDriver>>>() <= 64);
}

#[test]
fn alpn_reports_h2_on_client_and_server() {
  assert_alpn(
    &[b"h2".as_slice(), b"http/1.1".as_slice()],
    &[b"h2".as_slice()],
    Some(b"h2".as_slice()),
  );
}

#[test]
fn alpn_reports_http11_when_only_http11_is_shared() {
  assert_alpn(
    &[b"h2".as_slice(), b"http/1.1".as_slice()],
    &[b"http/1.1".as_slice()],
    Some(b"http/1.1".as_slice()),
  );
}

#[test]
fn alpn_reads_none_without_a_negotiation() {
  assert_alpn(&[], &[], None);
}

#[test]
fn split_transfer_moves_full_duplex_payload() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg_alpn(&[b"h2".as_slice()], &[b"h2".as_slice()]);
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let acceptor = TlsAcceptor::new(server_cfg, Rc::clone(&pool));
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

  let (client_rd, client_wr) = client.into_split_with(TcpStream::into_split);
  let (server_rd, server_wr) = server.into_split_with(TcpStream::into_split);
  // The one-byte tag answers on each half, including after a kernel offload
  // would have dropped the rustls machine.
  for half_alpn in [
    client_rd.alpn_protocol(),
    client_wr.alpn_protocol(),
    server_rd.alpn_protocol(),
    server_wr.alpn_protocol(),
  ] {
    assert_eq!(half_alpn, Some(b"h2".as_slice()));
  }
  assert!(!client_rd.is_ktls_offloaded());
  assert!(!client_wr.is_ktls_offloaded());
  assert_eq!(client_rd.user_tls_size(), USER_TLS_SIZE);
  assert_eq!(client_wr.user_tls_size(), USER_TLS_SIZE);

  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let up = payload(BULK_LEN, 0x21);
  let down = payload(BULK_LEN, 0x8c);

  let client_wr_task = exec.spawn({
    let mut wr = client_wr;
    let up = up.clone();
    async move {
      send(&mut wr, &up).await?;
      wr.shutdown().await?;
      Ok::<_, IoError>(())
    }
  });
  let client_rd_task = exec.spawn({
    let mut rd = client_rd;
    let down = down.clone();
    async move {
      let mut got = vec![0u8; down.len()];
      recv(&mut rd, &mut got).await?;
      let (res, _buf) = rd.read(vec![0u8; 1]).await;
      if res? != 0 {
        return Err(io::ErrorKind::InvalidData.into());
      }
      Ok::<_, IoError>(got)
    }
  });
  let server_wr_task = exec.spawn({
    let mut wr = server_wr;
    let down = down.clone();
    async move {
      send(&mut wr, &down).await?;
      wr.shutdown().await?;
      Ok::<_, IoError>(())
    }
  });
  let server_rd_task = exec.spawn({
    let mut rd = server_rd;
    let up = up.clone();
    async move {
      let mut got = vec![0u8; up.len()];
      recv(&mut rd, &mut got).await?;
      let (res, _buf) = rd.read(vec![0u8; 1]).await;
      if res? != 0 {
        return Err(io::ErrorKind::InvalidData.into());
      }
      Ok::<_, IoError>(got)
    }
  });

  let (client_got, server_got) = exec
    .block_on(async {
      client_wr_task.await.expect("client writer")?;
      let client_got = client_rd_task.await.expect("client reader")?;
      server_wr_task.await.expect("server writer")?;
      let server_got = server_rd_task.await.expect("server reader")?;
      Ok::<_, IoError>((client_got, server_got))
    })
    .expect("split full-duplex transfer");

  assert_eq!(client_got, down);
  assert_eq!(server_got, up);
  for class in CLASS_LI {
    assert_eq!(pool.live_block_cnt(class), 0, "no idle block may remain");
  }
}

#[test]
fn split_abort_poisons_the_other_half() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

  let (mut client_rd, mut client_wr) = client.into_split_with(TcpStream::into_split);
  // Both peer halves stay alive so only the local cancellation can abort the
  // shared machine.
  let (_server_rd, _server_wr) = server.into_split_with(TcpStream::into_split);

  // A read parked on the empty transport carries an abort guard, so dropping
  // the future desynchronises the machine shared with the write half.
  {
    let mut fut = pin!(client_rd.read(vec![0u8; 16]));
    assert!(
      poll_once(fut.as_mut()).is_pending(),
      "the read is in flight"
    );
  }

  // The sibling half must fail on its first poll, without touching the
  // transport or waiting for the peer.
  let mut fut = pin!(client_wr.write(vec![0u8; 4]));
  match poll_once(fut.as_mut()) {
    Poll::Ready((res, _buf)) => assert_eq!(
      res
        .expect_err("the poisoned stream refuses the write")
        .kind(),
      io::ErrorKind::ConnectionAborted
    ),
    Poll::Pending => panic!("the sibling half must fail without the transport"),
  }
}

/// Reads exactly `dst.len()` bytes through buffers far smaller than one
/// record, so every record keeps a parked tail between calls.
async fn recv_tiny<S: AsyncReadRent>(stream: &mut S, dst: &mut [u8]) -> IoResult<()> {
  const TINY: usize = 7;
  let mut off = 0;
  while off < dst.len() {
    let want = TINY.min(dst.len() - off);
    let mut buf = vec![0u8; want];
    let (res, back) = stream.read(buf).await;
    let cnt = res?;
    buf = back;
    match cnt {
      0 => return Err(io::ErrorKind::UnexpectedEof.into()),
      // A read never reports more than the offered capacity.
      _ if cnt > want => return Err(io::ErrorKind::InvalidData.into()),
      _ => {}
    }
    dst[off..off + cnt].copy_from_slice(&buf[..cnt]);
    off += cnt;
  }
  Ok(())
}

#[test]
fn split_tiny_reads_keep_order_under_concurrent_sends() {
  // A reader that offers less than one record parks the tail of each record.
  // The sibling write half steps the same machine between the reader's
  // awaits, so it may park inbound plaintext first; the reader must deliver
  // that parked plaintext in order instead of consuming a later record or
  // waiting for more ciphertext.
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg_alpn(&[b"h2".as_slice()], &[b"h2".as_slice()]);
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let acceptor = TlsAcceptor::new(server_cfg, Rc::clone(&pool));
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

  let (client_rd, client_wr) = client.into_split_with(TcpStream::into_split);
  let (server_rd, server_wr) = server.into_split_with(TcpStream::into_split);

  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  let up = payload(BULK_LEN, 0x21);
  let down = payload(BULK_LEN, 0x8c);

  let client_wr_task = exec.spawn({
    let mut wr = client_wr;
    let up = up.clone();
    async move {
      send(&mut wr, &up).await?;
      wr.shutdown().await?;
      Ok::<_, IoError>(())
    }
  });
  let client_rd_task = exec.spawn({
    let mut rd = client_rd;
    let down = down.clone();
    async move {
      let mut got = vec![0u8; down.len()];
      recv_tiny(&mut rd, &mut got).await?;
      Ok::<_, IoError>(got)
    }
  });
  let server_wr_task = exec.spawn({
    let mut wr = server_wr;
    let down = down.clone();
    async move {
      send(&mut wr, &down).await?;
      wr.shutdown().await?;
      Ok::<_, IoError>(())
    }
  });
  let server_rd_task = exec.spawn({
    let mut rd = server_rd;
    let up = up.clone();
    async move {
      let mut got = vec![0u8; up.len()];
      recv_tiny(&mut rd, &mut got).await?;
      Ok::<_, IoError>(got)
    }
  });

  let (client_got, server_got) = exec
    .block_on(async {
      client_wr_task.await.expect("client writer")?;
      let client_got = client_rd_task.await.expect("client reader")?;
      server_wr_task.await.expect("server writer")?;
      let server_got = server_rd_task.await.expect("server reader")?;
      Ok::<_, IoError>((client_got, server_got))
    })
    .expect("split tiny-buffer transfer");

  assert_eq!(client_got, down);
  assert_eq!(server_got, up);
  for class in CLASS_LI {
    assert_eq!(pool.live_block_cnt(class), 0, "no idle block may remain");
  }
}

#[test]
fn write_batches_multiple_record_up_to_batch_ceiling() {
  for len in BATCH_LEN_LI {
    let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    let (client_cfg, server_cfg) = pair_cfg();
    let pool = Rc::new(BufPool::new());
    let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
    let acceptor = TlsAcceptor::new(server_cfg, Rc::clone(&pool));
    let (client, server) = open_pair(&driver);
    let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

    assert_batched_write(&driver, &mut client, &mut server, &pool, len);
  }
}

#[test]
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
fn write_batches_records_under_a_small_fragment_size() {
  // rustls splits one chunk into several records at these sizes; the batch
  // must offer each chunk the whole remaining block instead of one record's
  // window.
  for frag in [512, 4096] {
    let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    let (mut client_cfg, mut server_cfg) = base_cfg(true);
    client_cfg.max_fragment_size = Some(frag);
    server_cfg.max_fragment_size = Some(frag);
    let pool = Rc::new(BufPool::new());
    let connector = TlsConnector::new(Arc::new(client_cfg), Rc::clone(&pool));
    let acceptor = TlsAcceptor::new(Arc::new(server_cfg), Rc::clone(&pool));
    let (client, server) = open_pair(&driver);
    let (mut client, mut server) = handshake(&driver, &connector, &acceptor, client, server);

    let data = payload(WRITE_BATCH_MAX, 0x5d);
    let cnt = block_on(&driver, write_batched(&mut client, &data)).expect("batched write");
    assert!(
      cnt > 16 * 1024,
      "fragment {frag} must still pack several records into one write: {cnt}"
    );
    assert!(cnt <= data.len(), "a write never claims more than offered");
    let mut got = vec![0u8; data.len()];
    block_on(&driver, read_filled(&mut server, &mut got)).expect("exact read");
    assert_eq!(got, data, "the peer must observe every byte in order");
  }
}

#[test]
fn split_half_write_batches_multiple_records() {
  for len in BATCH_LEN_LI {
    let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
    let (client_cfg, server_cfg) = pair_cfg();
    let pool = Rc::new(BufPool::new());
    let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
    let acceptor = TlsAcceptor::new(server_cfg, Rc::clone(&pool));
    let (client, server) = open_pair(&driver);
    let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

    let (client_rd, mut client_wr) = client.into_split_with(TcpStream::into_split);
    let (mut server_rd, server_wr) = server.into_split_with(TcpStream::into_split);

    assert_batched_write(&driver, &mut client_wr, &mut server_rd, &pool, len);
    drop((client_rd, server_wr));
  }
}

#[test]
fn an_invalid_name_is_refused_before_the_handshake() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, _server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let (client, _server) = open_pair(&driver);
  let err = block_on(&driver, connector.connect("not a name", client))
    .err()
    .expect("invalid name is refused");
  assert!(matches!(err, HioTlsTlsError::InvalidDnsName));
}

/// Runs one handshake pair and hands back the two TLS streams.
fn handshake_pair(driver: &Rc<MockDriver>) -> (MockTls, MockTls) {
  let (client_cfg, server_cfg) = pair_cfg();
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(driver);
  handshake(driver, &connector, &acceptor, client, server)
}

#[test]
fn state_parts_round_trip_keeps_the_stream_usable() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (mut client, server) = handshake_pair(&driver);

  let (io, state) = server.into_parts();
  assert!(!state.is_ktls_offloaded(), "the mock never offloads");
  assert!(state.user_tls_size() > 0, "userspace machine is alive");
  assert!(!state.has_buffered_read(), "nothing is parked yet");

  let mut server = TlsStream::from_parts(io, state);
  block_on(&driver, send(&mut client, b"ping")).expect("send plaintext");
  let (res, buf) = block_on(&driver, server.read(vec![0u8; 4]));
  let read = res.expect("read plaintext");
  assert_eq!(read, 4);
  assert_eq!(&buf[..read], b"ping");
}

#[test]
fn readable_answers_once_the_peer_sent_plaintext() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (mut client, mut server) = handshake_pair(&driver);

  block_on(&driver, send(&mut client, b"x")).expect("send plaintext");
  assert!(block_on(&driver, server.readable()).is_ok());
  assert!(block_on(&driver, <MockTls as AsyncReadable>::readable(&server)).is_ok());
  let (res, buf) = block_on(&driver, server.read(vec![0u8; 1]));
  assert!(
    matches!(res, Ok(1)),
    "readable must hand out the plaintext byte"
  );
  assert_eq!(&buf[..1], b"x");
}

#[test]
fn into_inner_ktls_refuses_a_userspace_stream() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (_client, server) = handshake_pair(&driver);
  assert!(
    matches!(
      server.into_inner_ktls(),
      Err(stream) if stream.user_tls_size() == USER_TLS_SIZE
    ),
    "a userspace stream keeps its state machine"
  );
}

#[test]
fn async_readable_reports_buffered_bytes_on_the_transport() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (mut client, server) = handshake_pair(&driver);

  let (mut io, state) = server.into_parts();
  block_on(&driver, send(&mut client, b"hello")).expect("send record");
  {
    let pending = block_on(&driver, io.fill_buf()).expect("fill transport window");
    assert!(
      !pending.is_empty(),
      "the underlying TCP window holds ciphertext"
    );
  }

  let mut server = TlsStream::from_parts(io, state);
  assert!(
    <MockTls as AsyncReadable>::has_buffered_read(&server),
    "AsyncReadable must observe bytes buffered in the inner transport"
  );
  assert!(block_on(&driver, <MockTls as AsyncReadable>::readable(&server)).is_ok());
  // Ciphertext parked in the transport must keep the userspace machine alive:
  // a kernel offload here would hand those bytes back as plaintext.
  assert!(
    !server.is_ktls_offloaded(),
    "a buffered transport defers the hand-off"
  );
  let (res, buf) = block_on(&driver, server.read(vec![0u8; 5]));
  assert_eq!(res.expect("read plaintext"), 5);
  assert_eq!(&buf[..5], b"hello");
}

#[test]
fn server_accept_with_sni_reports_client_hostname() {
  let (client_cfg, server_cfg) = pair_cfg();
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let connector = TlsConnector::new(client_cfg, test_pool());
  let acceptor = TlsAcceptor::new(server_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (client, server) = block_on2(
    &driver,
    connector.connect("tenant-a.example.com", client),
    acceptor.accept_with_sni(server),
  );
  let _client = client.expect("client handshake");
  let (_server, sni) = server.expect("server handshake");
  assert_eq!(sni.as_deref(), Some("tenant-a.example.com"));
}

#[test]
fn accept_with_resolver_picks_the_config_from_the_presented_sni() {
  let (client_cfg, server_cfg) = pair_cfg();
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let seen = RefCell::new(None);
  let (client, server) = open_pair(&driver);
  let (client, server) = block_on2(
    &driver,
    connector.connect("tenant-b.example.com", client),
    TlsAcceptor::accept_with_resolver(&pool, server, |sni: Option<&str>| {
      seen.replace(sni.map(str::to_owned));
      let cfg = server_cfg.clone();
      async move { Some(cfg) }
    }),
  );
  let mut client = client.expect("client handshake");
  let mut server = server.expect("server handshake");
  assert_eq!(seen.borrow().as_deref(), Some("tenant-b.example.com"));

  block_on(&driver, send(&mut client, b"ping")).expect("send payload");
  let mut got = vec![0u8; 4];
  block_on(&driver, recv(&mut server, &mut got)).expect("receive payload");
  assert_eq!(got, b"ping");
  for class in CLASS_LI {
    assert_eq!(pool.live_block_cnt(class), 0, "no idle block may remain");
  }
}

/// Resolver that records the SNI and always returns one static config.
#[expect(
  clippy::disallowed_types,
  reason = "rustls requires Arc for shared TLS config"
)]
struct RecordingResolver {
  cfg: Arc<ServerConfig>,
  seen: Rc<RefCell<Option<String>>>,
}

impl SniResolve for RecordingResolver {
  #[expect(
    clippy::disallowed_types,
    reason = "rustls requires Arc for shared TLS config"
  )]
  fn resolve<'a>(
    &'a self,
    sni: Option<&'a str>,
  ) -> Pin<Box<dyn Future<Output = Option<Arc<ServerConfig>>> + 'a>> {
    *self.seen.borrow_mut() = sni.map(str::to_owned);
    let cfg = Arc::clone(&self.cfg);
    Box::pin(async move { Some(cfg) })
  }
}

#[test]
fn acceptor_with_resolver_resolves_per_handshake() {
  let (client_cfg, server_cfg) = pair_cfg();
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let seen = Rc::new(RefCell::new(None));
  let acceptor = TlsAcceptor::with_resolver(
    RecordingResolver {
      cfg: server_cfg,
      seen: Rc::clone(&seen),
    },
    test_pool(),
  );
  let connector = TlsConnector::new(client_cfg, test_pool());
  let (client, server) = open_pair(&driver);
  let (client, server) = block_on2(
    &driver,
    connector.connect("tenant-c.example.com", client),
    acceptor.accept(server),
  );
  client.expect("client handshake");
  server.expect("server handshake");
  assert_eq!(
    seen.borrow().as_deref(),
    Some("tenant-c.example.com"),
    "the dynamic acceptor must pass the presented SNI"
  );
}

#[test]
fn accept_with_resolver_refuses_a_host_without_a_config() {
  let (client_cfg, _server_cfg) = pair_cfg();
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let (client, server) = open_pair(&driver);
  let (client, server) = block_on2(
    &driver,
    connector.connect("tenant-c.example.com", client),
    TlsAcceptor::accept_with_resolver(&pool, server, |_sni: Option<&str>| async { None }),
  );
  assert!(
    matches!(
      client,
      Err(
        HioTlsTlsError::Io(_)
          | HioTlsTlsError::Rustls(_)
          | HioTlsTlsError::UnexpectedEof
          | HioTlsTlsError::HandshakeIncomplete
      )
    ),
    "the client cannot complete the handshake when the server rejects SNI"
  );
  let err = server.err().expect("the resolver found no config");
  assert!(matches!(err, HioTlsTlsError::NoCertificate));
}

#[test]
fn accept_with_resolver_reports_no_sni_for_an_ip_client() {
  let (client_cfg, server_cfg) = pair_cfg();
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let seen = RefCell::new(None);
  let (client, server) = open_pair(&driver);
  let (client, server) = block_on2(
    &driver,
    connector.connect("127.0.0.1", client),
    TlsAcceptor::accept_with_resolver(&pool, server, |sni: Option<&str>| {
      seen.replace(sni.map(str::to_owned));
      let cfg = server_cfg.clone();
      async move { Some(cfg) }
    }),
  );
  let mut client = client.expect("client handshake");
  let mut server = server.expect("server handshake");
  assert!(seen.borrow().is_none(), "an IP client sends no SNI");

  block_on(&driver, send(&mut client, b"pong")).expect("send payload");
  let mut got = vec![0u8; 4];
  block_on(&driver, recv(&mut server, &mut got)).expect("receive payload");
  assert_eq!(got, b"pong");
}

#[test]
fn custom_alpn_survives_split_and_idle_parts() {
  let long_proto = b"anydb-custom-wire-protocol-v1";
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let (client_cfg, server_cfg) = pair_cfg_alpn(&[long_proto.as_slice()], &[long_proto.as_slice()]);
  let pool = Rc::new(BufPool::new());
  let connector = TlsConnector::new(client_cfg, Rc::clone(&pool));
  let acceptor = TlsAcceptor::new(server_cfg, Rc::clone(&pool));
  let (client, server) = open_pair(&driver);
  let (client, server) = handshake(&driver, &connector, &acceptor, client, server);

  assert_eq!(client.alpn_protocol(), Some(long_proto.as_slice()));
  assert_eq!(server.alpn_protocol(), Some(long_proto.as_slice()));

  let (raw_client, state) = client.into_parts();
  assert_eq!(state.alpn_protocol(), Some(long_proto.as_slice()));
  let client = TlsStream::from_parts(raw_client, state);
  assert_eq!(client.alpn_protocol(), Some(long_proto.as_slice()));

  let (client_rd, client_wr) = client.into_split_with(TcpStream::into_split);
  assert_eq!(client_rd.alpn_protocol(), Some(long_proto.as_slice()));
  assert_eq!(client_wr.alpn_protocol(), Some(long_proto.as_slice()));
  drop((client_rd, client_wr, server));
}
