//! Network, mesh, UDP batch/GSO, and Unix-domain socket end-to-end tests.

use std::{
  cell::Cell,
  env, fs as std_fs,
  io::{self, ErrorKind},
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  sync::{Barrier, OnceLock},
  time::Duration,
};

#[cfg(all(target_os = "macos", target_arch = "aarch64"))]
use hio::rt::run_each_unpinned_with;
use hio::{
  CoreCtx, PlatDriver, PlatPlatform, Runtime,
  buf::{
    AsyncReadRent, AsyncWriteRent, IoBuf, IoBufMut, PooledBuf, ReadRentExt, SizeClass, WriteRentExt,
  },
  mesh::Sharded,
  net::{Domain, NetCore, NetDriver, SockCfg, SockType, Unbound},
  tcp::{TcpListener, TcpStream},
  time::timeout,
  topo::{Placement, Platform, allowed_cpu_li},
  r#trait::DriverCfg,
  udp::{BATCH_CAP, SegSize, UdpRecvBatch, UdpSendBatch, UdpSock},
  uds::{UnixListener, UnixStream},
};
use hio_trait::IoError;

use super::{TempDir, sock_path};

/// Bytes moved by one symmetric duplex frame.
const DUPLEX_FRAME_LEN: usize = 4096;

/// Deadline of one network wait in the symmetric duplex test.
const DUPLEX_TIMEOUT: Duration = Duration::from_secs(5);

/// Bytes moved by one short local stream frame.
const UDS_SHORT_LEN: usize = 16;

/// Bytes moved by one long local stream frame, above one page.
const UDS_LONG_LEN: usize = 8 * 1024;

/// Payload of one batched datagram.
const UDP_PKT_LEN: usize = 96;

/// Segment size of one coalesced datagram burst.
const UDP_SEG_LEN: u16 = 256;

/// Segments carried by one coalesced send.
const UDP_SEG_CNT: usize = 4;

/// Bound of one datagram batch receive.
const DATAGRAM_TIMEOUT: Duration = Duration::from_secs(5);

/// Writes one big-endian length-prefixed frame.
async fn write_frame<S: AsyncWriteRent>(sink: &mut S, payload: &[u8]) -> io::Result<()> {
  let len = u32::try_from(payload.len()).expect("frame length fits u32");
  let mut framed = Vec::with_capacity(4 + payload.len());
  framed.extend_from_slice(&len.to_be_bytes());
  framed.extend_from_slice(payload);
  let (res, _buf) = sink.write_all(framed).await;
  res?;
  Ok(())
}

/// Reads one big-endian length-prefixed frame.
async fn read_frame<S: AsyncReadRent>(src: &mut S) -> io::Result<Vec<u8>> {
  let (res, head) = src.read_exact(vec![0u8; 4]).await;
  res?;
  let len = usize::try_from(u32::from_be_bytes([head[0], head[1], head[2], head[3]]))
    .expect("frame length fits usize");
  let (res, body) = src.read_exact(vec![0u8; len]).await;
  res?;
  Ok(body)
}

/// Lends one pooled 2 KB block holding `payload`.
fn pooled_block(core: &NetCore, payload: &[u8]) -> PooledBuf {
  let mut buf = core.pool().alloc_class(SizeClass::K2);
  // SAFETY: the loop initializes exactly the first `payload.len()` bytes, which
  // `set_len` publishes.
  for (slot, byte) in unsafe { buf.as_uninit() }.iter_mut().zip(payload) {
    slot.write(*byte);
  }
  // SAFETY: the loop above initialized exactly `payload.len()` bytes, never more
  // than the 2 KB capacity, and `set_len` clamps to the capacity.
  unsafe { buf.set_len(payload.len()) };
  buf
}

/// Drains coalesced datagrams until `want` payload bytes arrived.
async fn drain_datagram(core: &NetCore, sock: &UdpSock, want: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(want);
  let mut batch = UdpRecvBatch::from_net_pool(core.pool(), BATCH_CAP, SizeClass::K2);
  while out.len() < want {
    batch.reset();
    let (res, back) = timeout(DATAGRAM_TIMEOUT, sock.recv_batch(batch))
      .await
      .expect("datagram receive timed out");
    let cnt = res.expect("batched receive");
    assert!(cnt > 0, "batched receive made no progress");
    for idx in 0..cnt {
      out.extend_from_slice(back.pkt(idx).expect("published datagram").0);
    }
    batch = back;
  }
  out
}

/// Symmetric multi-core reuse listeners exchange a duplex frame over split halves.
#[test]
fn sym_core_reuse_listener_duplex_split() -> io::Result<()> {
  const CORE_CNT: usize = 2;
  assert!(
    allowed_cpu_li()?.len() >= CORE_CNT,
    "the symmetry test needs {CORE_CNT} allowed CPUs"
  );
  // Core 0 publishes its bound ephemeral port here, so no probe socket can
  // race another process for the port between a probe bind and the real bind.
  let addr_slot = OnceLock::<SocketAddr>::new();
  // The first barrier proves core 0 published the address; the second proves
  // both reuse listeners are bound at the same time; the third proves the extra
  // reuse listener is closed before the clients dial.
  let barrier_bind = Barrier::new(CORE_CNT);
  let barrier_bound = Barrier::new(CORE_CNT);
  let barrier_ready = Barrier::new(CORE_CNT);

  let run_body = |ctx: CoreCtx<PlatDriver>| {
    let barrier_bind = &barrier_bind;
    let barrier_bound = &barrier_bound;
    let barrier_ready = &barrier_ready;
    let addr_slot = &addr_slot;
    async move {
      let core = NetCore::new(Rc::clone(ctx.driver()));
      let first = ctx.core_idx == 0;
      // Core 0 binds port 0 first and publishes the resulting address before
      // any peer reads it, which removes the probe-bind TOCTOU race.
      let bound = if first {
        let res =
          TcpListener::bind_reused(core.clone(), (Ipv4Addr::LOCALHOST, 0)).and_then(|listener| {
            let addr = listener.local_addr()?;
            addr_slot
              .set(addr)
              .expect("the first core publishes one address");
            Ok((listener, addr))
          });
        barrier_bind.wait();
        res
      } else {
        barrier_bind.wait();
        match addr_slot.get().copied() {
          Some(addr) => {
            TcpListener::bind_reused(core.clone(), addr).map(|listener| (listener, addr))
          }
          None => Err(IoError::from(ErrorKind::AddrNotAvailable)),
        }
      };
      // Both cores hold the shared port before the extra listener closes, so a
      // client never dials a port that is momentarily unbound.
      barrier_bound.wait();
      let (listener, addr, closed) = match bound {
        Ok((listener, addr)) if first => (Some(listener), addr, Ok(())),
        Ok((listener, addr)) => {
          let closed = match timeout(DUPLEX_TIMEOUT, listener.close()).await {
            Ok(res) => res,
            Err(_) => Err(IoError::from(ErrorKind::TimedOut)),
          };
          (None, addr, closed)
        }
        // A failed bind still passes every barrier, so no peer can hang.
        Err(err) => (None, SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), Err(err)),
      };
      barrier_ready.wait();
      closed?;

      let client_core = core.clone();
      let payload = vec![ctx.core_idx as u8 + 1; DUPLEX_FRAME_LEN];
      let client = hio::spawn_local(async move {
        let mut stream = timeout(DUPLEX_TIMEOUT, TcpStream::connect(client_core, addr))
          .await
          .map_err(|_| io::Error::new(ErrorKind::TimedOut, "client connect timed out"))??;
        let (res, _buf) = timeout(DUPLEX_TIMEOUT, stream.write_all(payload))
          .await
          .map_err(|_| io::Error::new(ErrorKind::TimedOut, "client write timed out"))?;
        res?;
        let (res, got) = timeout(
          DUPLEX_TIMEOUT,
          stream.read_exact(vec![0u8; DUPLEX_FRAME_LEN]),
        )
        .await
        .map_err(|_| io::Error::new(ErrorKind::TimedOut, "client read timed out"))?;
        res?;
        Ok::<_, io::Error>(got)
      });

      let handled = match listener {
        Some(listener) => {
          for _ in 0..CORE_CNT {
            let (server, _peer) = timeout(DUPLEX_TIMEOUT, listener.accept())
              .await
              .map_err(|_| io::Error::new(ErrorKind::TimedOut, "server accept timed out"))??;
            let (mut rd, mut wr) = server.into_split();
            let (res, got) = timeout(DUPLEX_TIMEOUT, rd.read_exact(vec![0u8; DUPLEX_FRAME_LEN]))
              .await
              .map_err(|_| io::Error::new(ErrorKind::TimedOut, "server read timed out"))?;
            res?;
            let (res, _buf) = timeout(DUPLEX_TIMEOUT, wr.write_all(got))
              .await
              .map_err(|_| io::Error::new(ErrorKind::TimedOut, "server write timed out"))?;
            res?;
          }
          timeout(DUPLEX_TIMEOUT, listener.close())
            .await
            .map_err(|_| io::Error::new(ErrorKind::TimedOut, "server close timed out"))??;
          CORE_CNT
        }
        None => 0,
      };
      let echoed = client.await.expect("client task")?;
      Ok::<_, IoError>((ctx.core_idx, handled, echoed))
    }
  };
  #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
  let out = run_each_unpinned_with(CORE_CNT, |_, _, b| b, run_body)?;
  #[cfg(not(all(target_os = "macos", target_arch = "aarch64")))]
  let out = hio::run_each(CORE_CNT, Placement::Auto, run_body)?;

  assert_eq!(out.len(), CORE_CNT);
  let mut handled_cnt = 0usize;
  for res in out {
    let (core_idx, handled, echoed) = res?;
    let want = vec![core_idx as u8 + 1; DUPLEX_FRAME_LEN];
    assert_eq!(echoed, want, "core {core_idx} client echo");
    handled_cnt += handled;
  }
  assert_eq!(handled_cnt, CORE_CNT, "every connection is accepted once");
  Ok(())
}

/// One shard owns a `!Send` counter, and the linear unbound socket crosses cores.
struct Shard {
  /// Driver created on the shard thread.
  driver: Rc<PlatDriver>,
}

#[test]
fn mesh_spawn_on_returns_unbound_handle() -> io::Result<()> {
  let cpu_cnt = allowed_cpu_li()?.len();
  assert!(cpu_cnt >= 2, "mesh test needs two allowed CPUs");

  let cfg = DriverCfg::new();
  let sharded = Sharded::start_with_cfg(2, Placement::Auto, Some(cfg), move |_core_idx| {
    let (driver, _wake) = PlatPlatform::new_driver(&cfg)?;
    Ok::<_, io::Error>(Shard { driver })
  })?;

  let rt = Runtime::new()?;
  rt.block_on(async {
    // `invoke_on` is the facade entry over mesh `spawn_on`: the `Rc<Cell>`
    // never leaves the target core, and the socket handle it opens crosses
    // back as a plain linear value.
    let unbound = sharded
      .invoke_on(1, async |shard| {
        let counter = Rc::new(Cell::new(0usize));
        for _ in 0..1024 {
          counter.set(counter.get() + 1);
        }
        assert_eq!(counter.get(), 1024);
        Unbound::open(&shard.driver, Domain::V4, SockType::Stream, &SockCfg::new())
      })
      .await
      .expect("cross-core invoke")
      .expect("open unbound socket");

    let sock = unbound
      .adopt(&**rt.driver())
      .expect("adopt the cross-core handle here");
    rt.driver()
      .sock_close(sock)
      .await
      .expect("close the handle");
    sharded.stop().await.expect("stop shards");
  });
  Ok(())
}

/// A full 64 datagram batch and one coalesced segment burst reach the peer.
#[test]
fn udp_batch_and_coalesced_segment() -> io::Result<()> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let any = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let sender = UdpSock::bind(core.clone(), any)?;
    let receiver = UdpSock::bind(core.clone(), any)?;
    let peer = receiver.local_addr()?;

    let mut batch = UdpSendBatch::<PooledBuf>::new();
    for idx in 0..BATCH_CAP {
      let payload = [idx as u8; UDP_PKT_LEN];
      batch.push(pooled_block(&core, &payload), peer)?;
    }
    let (res, _batch) = sender.send_batch(batch).await;
    assert_eq!(res?, BATCH_CAP, "the whole batch leaves in one call");

    let mut want = Vec::with_capacity(BATCH_CAP * UDP_PKT_LEN);
    for idx in 0..BATCH_CAP {
      want.extend_from_slice(&[idx as u8; UDP_PKT_LEN]);
    }
    let got = drain_datagram(&core, &receiver, want.len()).await;
    assert_eq!(got, want, "every datagram reaches the peer in order");

    // Coalesced segments exercise GSO on Linux and `sendmsg_x` on macOS.
    receiver.set_gro(true)?;
    assert!(receiver.gso_max_seg() >= 1);
    sender.set_tos_ecn(0b10)?;
    let seg_len = usize::from(UDP_SEG_LEN);
    let coalesced: Vec<u8> = (0..seg_len * UDP_SEG_CNT).map(|idx| idx as u8).collect();
    let (res, back) = sender
      .send_gso(
        coalesced,
        peer,
        SegSize::new(UDP_SEG_LEN).expect("non-zero seg"),
      )
      .await;
    assert_eq!(res?, back.buf_len());
    let sent = back.len();
    let got = drain_datagram(&core, &receiver, sent).await;
    assert_eq!(got, back);

    sender.close().await?;
    receiver.close().await?;
    Ok::<_, io::Error>(())
  })
}

/// Short and long frames travel over an echo server on a local socket path.
#[test]
fn uds_short_and_long_frame() -> io::Result<()> {
  let dir = TempDir::new("uds");
  let path = sock_path(&dir.path);
  let rt = Runtime::new()?;
  let got = rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let listener = UnixListener::bind(core.clone(), &path)?;
    let server = hio::spawn_local(async move {
      let mut stream = listener.accept().await?;
      // Echo one frame at a time so a small socket buffer cannot deadlock a
      // client that wrote both frames before reading.
      let short = read_frame(&mut stream).await?;
      write_frame(&mut stream, &short).await?;
      let long = read_frame(&mut stream).await?;
      write_frame(&mut stream, &long).await?;
      Ok::<_, io::Error>((short, long))
    });

    let mut client = UnixStream::connect(core, &path).await?;
    let short = vec![0x11u8; UDS_SHORT_LEN];
    let long = vec![0xa5u8; UDS_LONG_LEN];
    write_frame(&mut client, &short).await?;
    let short_echo = read_frame(&mut client).await?;
    write_frame(&mut client, &long).await?;
    let long_echo = read_frame(&mut client).await?;
    let _peer = server.await.expect("server task")?;
    Ok::<_, io::Error>((short_echo, long_echo))
  })?;
  let _ = std_fs::remove_file(&path);
  let short = vec![0x11u8; UDS_SHORT_LEN];
  let long = vec![0xa5u8; UDS_LONG_LEN];
  assert_eq!(got.0, short);
  assert_eq!(got.1, long);
  Ok(())
}

/// Managed pooled receive drains a burst and re-arms across rounds (issue 198).
///
/// The send side queues `HIO_BURST` datagrams (default meets the entry's
/// ready-queue bound exactly), then each round receives them back through
/// `recv_managed`, whose `io_uring` form is the socket's multishot `recvmsg`
/// entry. A second round proves the entry re-arms after a fully drained queue.
#[test]
fn udp_managed_burst_rounds() -> io::Result<()> {
  // The default stays below the driver pool depth: at that depth the kernel
  // ends its multishot request with `-ENOBUFS` and drops the datagram that
  // found no block, which no receive can wait for.
  let cnt: usize = env::var("HIO_BURST")
    .ok()
    .and_then(|raw| raw.parse().ok())
    .unwrap_or(32);
  let rounds: usize = env::var("HIO_ROUNDS")
    .ok()
    .and_then(|raw| raw.parse().ok())
    .unwrap_or(3);
  let rt = Runtime::new()?;
  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let any = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let sender = UdpSock::bind(core.clone(), any)?;
    let receiver = UdpSock::bind(core.clone(), any)?;
    let peer = receiver.local_addr()?;
    for round in 0..rounds {
      for idx in 0..cnt {
        let mut payload = [0_u8; UDP_PKT_LEN];
        payload[0] = idx as u8;
        payload[1] = (idx >> 8) as u8;
        let (res, _buf) = sender.send_to(payload.to_vec(), peer).await;
        res.map_err(|err| io::Error::other(format!("send of round {round}: {err:?}")))?;
      }
      for idx in 0..cnt {
        let (meta, block) = receiver.recv_managed().await.map_err(|err| {
          io::Error::new(
            ErrorKind::TimedOut,
            format!("managed receive of round {round} datagram {idx}: {err:?}"),
          )
        })?;
        assert_eq!(meta.len, UDP_PKT_LEN, "round {round} datagram {idx} length");
        assert_eq!(
          &block[..2],
          &[idx as u8, (idx >> 8) as u8],
          "order in round {round}"
        );
        drop(block);
      }
    }
    Ok::<(), io::Error>(())
  })
}
