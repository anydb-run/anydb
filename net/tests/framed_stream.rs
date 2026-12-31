//! Generic frame channel tests: coalesced vectored writes, split reads, limits and preludes.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_net::{Error, FrameCodec, FramedStream, NetListener, Result as NetResult};
use hio::{ErrorKind, current_net_core, net::Shutdown, tcp::TcpStream};
use hio_buf::{BufPool, WriteRentExt};
use hio_chan::oneshot;
use hio_conn::{
  Error as ConnError, FRAME_HEAD_MAX, FrameCfg, FrameHead, IoStream, ListenerCfg, RecvBuf,
  decode_be_u32,
};
use hio_exec::{sleep, timeout};
use hio_trait::{AsyncReadRent, AsyncWriteRent, BufResult, IoBufMut};

/// PostgreSQL-shaped typed frame: one tag byte and a four-byte length that
/// includes the length field itself.
struct TagLen;

impl FrameCodec for TagLen {
  const HEAD_LEN: usize = 5;

  fn parse(head: &[u8], max_frame: usize) -> NetResult<FrameHead> {
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    if len < 4 {
      return Err(Error::FrameLength { len, min: 4 });
    }
    let total = len + 1;
    if total > max_frame {
      return Err(Error::FrameTooLarge {
        len: total,
        limit: max_frame,
      });
    }
    Ok(FrameHead {
      tag: head[0],
      total,
      body_at: 5,
    })
  }

  fn encode(tag: u8, body_len: usize, head: &mut [u8; FRAME_HEAD_MAX]) {
    head[0] = tag;
    let len = u32::try_from(body_len.saturating_add(4)).unwrap_or(u32::MAX);
    head[1..5].copy_from_slice(&len.to_be_bytes());
  }
}

fn cfg(read_chunk: usize, flush_threshold: usize, max_frame: usize) -> FrameCfg {
  FrameCfg {
    read_chunk,
    flush_threshold,
    max_frame,
    idle_timeout: None,
  }
}

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}

async fn listener() -> io::Result<(NetListener, SocketAddr)> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  Ok((listener, addr))
}

#[hio::test]
async fn frame_coalesce_into_vectored_write_and_grow_across_read() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(1024, 1 << 20, 1 << 20);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut stream =
      FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, Rc::clone(&conn.pool));
    stream
      .push_frame(b'A', &[1_u8; 40])
      .map_err(io::Error::other)?;
    // The first 1 KiB segment already holds the small frame, so this body opens
    // a second segment and both drain through one vectored submission.
    let big = vec![2_u8; 2048];
    stream.push_frame(b'B', &big).map_err(io::Error::other)?;
    assert_eq!(stream.write_segment_cnt(), 2);
    stream.flush().await.map_err(io::Error::other)?;
    assert_eq!(stream.pending_out(), 0);
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let raw = TcpStream::connect(current_net_core(), addr).await?;
    let mut stream = FramedStream::<_, TagLen>::new(IoStream::Tcp(raw), stream_cfg);
    let first = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing first frame"))?;
    assert_eq!(first.tag, b'A');
    assert_eq!(first.body, &[1_u8; 40]);
    let second = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing second frame"))?;
    assert_eq!(second.tag, b'B');
    assert_eq!(second.body, &vec![2_u8; 2048]);
    assert!(
      stream
        .read_frame()
        .await
        .map_err(io::Error::other)?
        .is_none(),
      "clean half-close must end the stream"
    );
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn batched_frame_stream_round_trip() -> io::Result<()> {
  const FRAME_CNT: usize = 1_000;
  const BODY_SIZE_LI: [usize; 6] = [0, 1, 7, 64, 1024, 2048];

  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(2048, 8192, 64 * 1024);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut stream =
      FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, Rc::clone(&conn.pool));
    for idx in 0..FRAME_CNT {
      let body = vec![idx as u8; BODY_SIZE_LI[idx % BODY_SIZE_LI.len()]];
      stream
        .write_frame((idx % 251) as u8, &body)
        .await
        .map_err(io::Error::other)?;
    }
    stream.flush().await.map_err(io::Error::other)?;
    stream.shutdown().await.map_err(io::Error::other)?;
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let raw = TcpStream::connect(current_net_core(), addr).await?;
    let mut stream = FramedStream::<_, TagLen>::new(IoStream::Tcp(raw), stream_cfg);
    for idx in 0..FRAME_CNT {
      let frame = stream
        .read_frame()
        .await
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other("stream ended before the last frame"))?;
      assert_eq!(frame.tag, (idx % 251) as u8);
      let expected = BODY_SIZE_LI[idx % BODY_SIZE_LI.len()];
      assert_eq!(frame.body.len(), expected);
      assert!(
        frame.body.iter().all(|&byte| byte == idx as u8),
        "frame {idx} body was corrupted"
      );
    }
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(30), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn prelude_and_limit_enforced_without_read() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(64, 256, 64);
  let server = async move {
    let _conn = listener.accept_plain().await.map_err(io::Error::other)?;
    // Hold the transport open until the client finished decoding its prelude.
    sleep(Duration::from_millis(50)).await;
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let raw = TcpStream::connect(current_net_core(), addr).await?;
    let pool = current_net_core().shared_pool();
    let mut prelude = vec![b'P'];
    prelude.extend_from_slice(&(4_u32 + 3).to_be_bytes());
    prelude.extend_from_slice(b"abc");
    let mut stream =
      FramedStream::<_, TagLen>::with_prelude(IoStream::Tcp(raw), stream_cfg, pool, &prelude);
    let frame = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing prelude frame"))?;
    assert_eq!(frame.tag, b'P');
    assert_eq!(frame.body, b"abc");

    let err = stream
      .push_frame(b'X', &[0_u8; 128])
      .err()
      .ok_or_else(|| io::Error::other("oversized frame was accepted"))?;
    assert!(matches!(err, Error::FrameTooLarge { limit: 64, .. }));
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn idle_state_survives_a_park_and_resume() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(1024, 4096, 8192);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let stream = FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, Rc::clone(&conn.pool));
    let idle = stream.into_idle().map_err(io::Error::other)?;
    let mut restored = FramedStream::<_, TagLen>::from_idle(idle);
    let frame = restored
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing restored frame"))?;
    assert_eq!(frame.tag, b'Z');
    assert_eq!(frame.body, b"resumed");
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let mut raw = TcpStream::connect(current_net_core(), addr).await?;
    let mut out = vec![b'Z'];
    out.extend_from_slice(&(4_u32 + 7).to_be_bytes());
    out.extend_from_slice(b"resumed");
    raw.write_all(out).await.0?;
    raw.flush().await?;
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn runtime_max_frame_switch_accepts_a_formerly_rejected_frame() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(1024, 1 << 20, 1 << 20);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut stream =
      FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, Rc::clone(&conn.pool));
    // Lower the ceiling before the peer frames arrive: the authenticated
    // phase starts with the small pre-auth limit and grows afterwards.
    stream.set_max_frame(16);
    let err = stream
      .read_frame()
      .await
      .err()
      .ok_or_else(|| io::Error::other("oversized frame must be rejected"))?;
    assert!(matches!(err, Error::FrameTooLarge { .. }));
    stream.set_max_frame(1 << 20);
    let frame = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing frame after raise"))?;
    assert_eq!(frame.tag, b'C');
    assert_eq!(frame.body, &[9_u8; 64]);
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let raw = TcpStream::connect(current_net_core(), addr).await?;
    let mut stream = FramedStream::<_, TagLen>::new(IoStream::Tcp(raw), stream_cfg);
    stream
      .push_frame(b'C', &[9_u8; 64])
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    Ok::<(), io::Error>(())
  };
  let (server, client) = hio::join(server, client).await;
  server?;
  client
}

#[test]
fn length_field_decoding_reports_a_missing_buffer() {
  // The defensive branch must fail loudly: a silent zero would desynchronize
  // every later length-prefixed field of the same channel.
  let err = decode_be_u32(None, 0).expect_err("no receive block");
  assert!(matches!(err, ConnError::State(_)));
  let err = decode_be_u32(Some(&[0, 1]), 0).expect_err("short field");
  assert!(matches!(err, ConnError::State(_)));
  assert_eq!(
    decode_be_u32(Some(&[0, 0, 1, 2]), 0).expect("four bytes"),
    0x0102
  );
}

#[hio::test]
async fn invalid_windows_keep_the_original_pool_block_or_heap_allocation() {
  struct NoRead;

  impl AsyncReadRent for NoRead {
    async fn read<B: IoBufMut>(&mut self, _: B) -> BufResult<usize, B> {
      panic!("an invalid receive window must not reach the reader")
    }
  }

  let pool = BufPool::new();
  for mut buf in [
    RecvBuf::alloc(&pool, 16),
    RecvBuf::Heap(Vec::with_capacity(16)),
  ] {
    buf.push(b"abc");
    let pooled = matches!(buf, RecvBuf::Pooled(_));
    let ptr = buf.as_slice().as_ptr();
    let cap = buf.cap();
    for (start, end) in [(4, 5), (2, 1), (0, cap + 1), (0, usize::MAX)] {
      let (res, returned) = buf.read_into(&mut NoRead, start, end).await;
      assert_eq!(
        res.expect_err("invalid window").kind(),
        ErrorKind::InvalidInput
      );
      assert_eq!(matches!(returned, RecvBuf::Pooled(_)), pooled);
      assert_eq!(returned.as_slice().as_ptr(), ptr);
      assert_eq!(returned.as_slice(), b"abc");
      assert_eq!(returned.cap(), cap);
      buf = returned;
    }
  }
  assert_eq!(pool.total_live_block_cnt(), 0);
}

#[hio::test]
async fn paired_append_reuses_the_pool_block_and_only_grows_on_overflow() {
  let pool = BufPool::new();
  let mut buf = RecvBuf::alloc(&pool, 32);
  let ptr = buf.as_slice().as_ptr();
  let cap = buf.cap();
  buf.push_pair(b"abc", b"def");
  assert!(matches!(buf, RecvBuf::Pooled(_)));
  assert_eq!(buf.as_slice().as_ptr(), ptr);
  assert_eq!(buf.cap(), cap);
  assert_eq!(buf.as_slice(), b"abcdef");
  buf.push_pair(b"", b"");
  buf.push(b"");
  assert_eq!(buf.as_slice().as_ptr(), ptr);
  assert_eq!(buf.as_slice(), b"abcdef");

  let mut heap = RecvBuf::Heap(Vec::with_capacity(32));
  heap.push_pair(b"ab", b"cd");
  let heap_ptr = heap.as_slice().as_ptr();
  heap.push_pair(b"e", b"f");
  assert_eq!(heap.as_slice().as_ptr(), heap_ptr);
  assert_eq!(heap.as_slice(), b"abcdef");

  let big = vec![b'x'; cap];
  buf.push_pair(b"12", &big);
  assert!(matches!(buf, RecvBuf::Heap(_)));
  assert_eq!(buf.as_slice().len(), 8 + big.len());
  assert_eq!(&buf.as_slice()[..8], b"abcdef12");
  assert!(buf.as_slice()[8..].iter().all(|&byte| byte == b'x'));
  assert_eq!(pool.total_live_block_cnt(), 0);
}

#[hio::test]
async fn managed_read_coalesced_frames_and_deferred_consume_into_idle() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(1024, 4096, 8192);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let pool = Rc::clone(&conn.pool);
    let base_live = pool.total_live_block_cnt();
    let mut stream = FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, Rc::clone(&pool));
    for (idx, expected) in [
      (b'1', b"alpha".as_slice()),
      (b'2', b"beta"),
      (b'3', b"gamma"),
    ] {
      let frame = stream
        .read_frame()
        .await
        .map_err(io::Error::other)?
        .ok_or_else(|| io::Error::other("missing frame"))?;
      assert_eq!(frame.tag, idx);
      assert_eq!(frame.body, expected);
      // Plain TCP reads stay on the managed window without leasing a pool block.
      assert_eq!(pool.total_live_block_cnt(), base_live);
    }
    assert_eq!(stream.buffered_in(), 0);
    // Deferred consume flushes inside `into_idle` so the empty window releases cleanly.
    let _idle = stream.into_idle().map_err(io::Error::other)?;
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let mut raw = TcpStream::connect(current_net_core(), addr).await?;
    let mut out = Vec::new();
    for (tag, body) in [
      (b'1', b"alpha".as_slice()),
      (b'2', b"beta"),
      (b'3', b"gamma"),
    ] {
      out.push(tag);
      out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
      out.extend_from_slice(body);
    }
    raw.write_all(out).await.0?;
    raw.flush().await?;
    sleep(Duration::from_millis(20)).await;
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn managed_read_partial_frame_spills_and_resumes_managed() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(1024, 4096, 8192);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let pool = Rc::clone(&conn.pool);
    let base_live = pool.total_live_block_cnt();
    let mut stream = FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, Rc::clone(&pool));
    let first = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing split frame"))?;
    assert_eq!(first.tag, b'S');
    assert_eq!(first.body, b"split-body");
    let second = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing trailing frame"))?;
    assert_eq!(second.tag, b'T');
    assert_eq!(second.body, b"tail");
    // Once the split frame finishes, the staging block is returned to the pool.
    stream.wait_readable().await.map_err(io::Error::other)?;
    assert_eq!(pool.total_live_block_cnt(), base_live);
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let mut raw = TcpStream::connect(current_net_core(), addr).await?;
    let mut first = vec![b'S'];
    first.extend_from_slice(&(4_u32 + 10).to_be_bytes());
    first.extend_from_slice(b"split-body");
    let mut second = vec![b'T'];
    second.extend_from_slice(&(4_u32 + 4).to_be_bytes());
    second.extend_from_slice(b"tail");
    // First send cuts inside the header so the managed window must spill.
    raw.write_all(first[..3].to_vec()).await.0?;
    raw.flush().await?;
    sleep(Duration::from_millis(20)).await;
    let mut rest = first[3..].to_vec();
    rest.extend_from_slice(&second);
    raw.write_all(rest).await.0?;
    raw.flush().await?;
    raw.shutdown(Shutdown::Write).await?;
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn managed_read_mixed_with_read_slice_preserves_bytes() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(1024, 4096, 8192);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut stream =
      FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, Rc::clone(&conn.pool));
    let frame = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing frame"))?;
    assert_eq!(frame.tag, b'M');
    assert_eq!(frame.body, b"head");
    let tail = stream.read_slice(6).await.map_err(io::Error::other)?;
    assert_eq!(tail, b"rawend");
    assert_eq!(stream.buffered_in(), 0);
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let mut raw = TcpStream::connect(current_net_core(), addr).await?;
    let mut out = vec![b'M'];
    out.extend_from_slice(&(4_u32 + 4).to_be_bytes());
    out.extend_from_slice(b"head");
    out.extend_from_slice(b"rawend");
    raw.write_all(out).await.0?;
    raw.flush().await?;
    sleep(Duration::from_millis(20)).await;
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn managed_read_enforces_idle_timeout() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = FrameCfg {
    read_chunk: 1024,
    flush_threshold: 4096,
    max_frame: 8192,
    idle_timeout: Some(Duration::from_millis(150)),
  };
  let (first_idle_tx, first_idle_rx) = oneshot::channel::<()>();
  let (second_idle_tx, second_idle_rx) = oneshot::channel::<()>();
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut stream =
      FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, Rc::clone(&conn.pool));
    let err = stream
      .read_frame()
      .await
      .err()
      .ok_or_else(|| io::Error::other("expected IdleTimeout"))?;
    assert!(matches!(err, Error::IdleTimeout));
    let _ = first_idle_tx.send(());
    let frame = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing delayed frame"))?;
    assert_eq!(frame.tag, b'D');
    assert_eq!(frame.body, b"late");
    // Repeat after MultiRecv is active to confirm readable() observes queued/new items.
    let err = stream
      .read_frame()
      .await
      .err()
      .ok_or_else(|| io::Error::other("expected second IdleTimeout"))?;
    assert!(matches!(err, Error::IdleTimeout));
    let _ = second_idle_tx.send(());
    let frame = stream
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing second delayed frame"))?;
    assert_eq!(frame.tag, b'E');
    assert_eq!(frame.body, b"after-multi");
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let mut raw = TcpStream::connect(current_net_core(), addr).await?;
    let _ = first_idle_rx.await;
    let mut out = vec![b'D'];
    out.extend_from_slice(&(4_u32 + 4).to_be_bytes());
    out.extend_from_slice(b"late");
    raw.write_all(out).await.0?;
    raw.flush().await?;
    let _ = second_idle_rx.await;
    let mut out = vec![b'E'];
    out.extend_from_slice(&(4_u32 + 11).to_be_bytes());
    out.extend_from_slice(b"after-multi");
    raw.write_all(out).await.0?;
    raw.flush().await?;
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn try_read_buffered_frame_handles_coalesced_partial_and_invalid() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(1024, 4096, 8192);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut stream = FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, conn.pool);
    assert!(stream.peek_buffered_tag().is_none());
    assert!(
      !stream
        .has_complete_buffered_frame()
        .map_err(io::Error::other)?
    );
    assert!(
      stream
        .try_read_buffered_frame()
        .map_err(io::Error::other)?
        .is_none()
    );

    // First call waits for the coalesced pair; second is borrowed synchronously.
    assert!(
      stream
        .wait_buffered_frame()
        .await
        .map_err(io::Error::other)?
    );
    assert_eq!(stream.peek_buffered_tag(), Some(b'B'));
    assert!(
      stream
        .has_complete_buffered_frame()
        .map_err(io::Error::other)?
    );
    let f1 = stream
      .try_read_buffered_frame()
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing B"))?;
    assert_eq!((f1.tag, f1.body), (b'B', b"bind".as_slice()));
    assert_eq!(stream.peek_buffered_tag(), Some(b'E'));
    assert!(
      stream
        .has_complete_buffered_frame()
        .map_err(io::Error::other)?
    );
    let f2 = stream
      .try_read_buffered_frame()
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing E"))?;
    assert_eq!((f2.tag, f2.body), (b'E', b"exec".as_slice()));

    // Wait for the split frame (`S` + "sync").
    assert!(
      stream
        .wait_buffered_frame()
        .await
        .map_err(io::Error::other)?
    );
    assert_eq!(stream.peek_buffered_tag(), Some(b'S'));
    let f3 = stream
      .try_read_buffered_frame()
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing S"))?;
    assert_eq!((f3.tag, f3.body), (b'S', b"sync".as_slice()));

    // Illegal frame header (length 2 < 4) reports an error.
    assert!(matches!(
      stream.wait_buffered_frame().await,
      Err(anydb_net::Error::FrameLength { len: 2, min: 4 })
    ));
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let mut raw = TcpStream::connect(current_net_core(), addr).await?;
    let mut batch = Vec::new();
    for (tag, body) in [(b'B', b"bind".as_slice()), (b'E', b"exec")] {
      batch.push(tag);
      batch.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
      batch.extend_from_slice(body);
    }
    raw.write_all(batch).await.0?;
    raw.flush().await?;
    sleep(Duration::from_millis(20)).await;
    // Split third frame across two writes.
    let mut head = vec![b'S'];
    head.extend_from_slice(&8_u32.to_be_bytes());
    raw.write_all(head[..3].to_vec()).await.0?;
    raw.flush().await?;
    sleep(Duration::from_millis(20)).await;
    let mut tail = head[3..].to_vec();
    tail.extend_from_slice(b"sync");
    raw.write_all(tail).await.0?;
    raw.flush().await?;
    sleep(Duration::from_millis(20)).await;
    // Send invalid frame header (length = 2).
    let mut bad = vec![b'Q'];
    bad.extend_from_slice(&2_u32.to_be_bytes());
    raw.write_all(bad).await.0?;
    raw.flush().await?;
    sleep(Duration::from_millis(20)).await;
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}

#[hio::test]
async fn cancelled_wait_buffered_frame_poisons_rx_only() -> io::Result<()> {
  let (listener, addr) = listener().await?;
  let stream_cfg = cfg(1024, 4096, 8192);
  let server = async move {
    let conn = listener.accept_plain().await.map_err(io::Error::other)?;
    let mut stream = FramedStream::<_, TagLen>::with_pool(conn.io, stream_cfg, conn.pool);
    // Cancel an idle managed read before any bytes arrive.
    let timed = timeout(Duration::from_millis(25), stream.wait_buffered_frame()).await;
    let _ = timed.expect_err("idle buffered wait must time out");
    assert!(stream.is_poisoned());
    assert!(matches!(
      stream.try_read_buffered_frame(),
      Err(anydb_net::Error::Cancelled)
    ));
    assert!(matches!(
      stream.wait_buffered_frame().await,
      Err(anydb_net::Error::Cancelled)
    ));
    // Outbound writes remain live so final FATAL diagnostics still flush.
    stream
      .write_frame(b'E', b"57P01")
      .await
      .map_err(io::Error::other)?;
    stream.flush().await.map_err(io::Error::other)?;
    Ok::<(), io::Error>(())
  };
  let client = async move {
    let mut raw = FramedStream::<_, TagLen>::new(
      TcpStream::connect(current_net_core(), addr).await?,
      stream_cfg,
    );
    let fatal = raw
      .read_frame()
      .await
      .map_err(io::Error::other)?
      .ok_or_else(|| io::Error::other("missing final frame"))?;
    assert_eq!((fatal.tag, fatal.body), (b'E', b"57P01".as_slice()));
    Ok::<(), io::Error>(())
  };
  timeout(Duration::from_secs(10), async {
    hio::try_join(server, client).await
  })
  .await
  .map_err(|_| io::Error::other("timeout"))?
  .map(|_| ())
}
