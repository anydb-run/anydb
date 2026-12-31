//! `mpath` compatibility probe: UDP multipath batching with non-blocking
//! drain, TCP simultaneous-open duplex framing, and the SSH-agent plus `msync`
//! file pipeline over local sockets and positional I/O.
//!
//! The three scenarios mirror the real call shapes of `mpath-hio`,
//! `mpath-link-tcp`, `mpath-link-udp`, `mpath-ssh` and `msync`: port pools,
//! coalesced datagrams, reuse-bound hole punching, split duplex halves, a local
//! agent wire protocol, atomic small-file waves and reused-stage bulk copying.

#![cfg(all(
  feature = "fs",
  feature = "sync",
  feature = "tcp",
  feature = "udp",
  feature = "uds",
  not(miri)
))]
#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
use std::{
  io::{self, ErrorKind},
  net::{Ipv4Addr, SocketAddr, UdpSocket as StdUdpSocket},
  num::NonZeroUsize,
  rc::Rc,
  time::Duration,
};

use hio::{
  IoError, IoResult, Runtime,
  buf::{IoBuf, IoBufMut, PooledBuf, SizeClass},
  current_net_core,
  net::{NetCore, SockCfg},
  time::{sleep, timeout},
  try_current_net_core,
  udp::{BATCH_CAP, SegSize, UdpError, UdpPktMeta, UdpRecvBatch, UdpSendBatch, UdpSock},
};

#[path = "mpath_probe/tcp_and_pipeline.rs"]
mod tcp_and_pipeline;

/// Sockets a bound datagram port pool spans.
const POOL_CNT: usize = 4;
/// Non-zero pool width the batch bind entry point requires.
const POOL_CNT_NZ: NonZeroUsize = match NonZeroUsize::new(POOL_CNT) {
  Some(cnt) => cnt,
  None => panic!("POOL_CNT must be non-zero"),
};

/// Payload bytes of one batched datagram.
const PKT_LEN: usize = 1024;

/// Datagrams sent in the batched burst, above one [`BATCH_CAP`] window.
const PKT_CNT: usize = 70;

/// Receive buffer of the batch socket, large enough for the whole burst.
const RCV_BUF: usize = 256 * 1024;

/// Send buffer of the batch socket.
const SND_BUF: usize = 64 * 1024;

/// Send buffer of the coalescing socket, small enough to expose backpressure.
const GSO_SND_BUF: usize = 4096;

/// Segment payload of one coalesced send.
const GSO_SEG: u16 = 512;

/// Non-blocking coalesced sends attempted before the drain stops.
const GSO_TRY_CNT: usize = 16;

/// Receive slots of the GRO socket, wide enough to hold one coalesced run.
const GSO_SLOT_CNT: usize = 16;

/// Type-of-service byte carrying the ECN capability bits.
const ECN_TOS: u8 = 0b10;

/// Delay that lets the receiver park before the sender wakes it.
const WARMUP_DELAY: Duration = Duration::from_millis(2);

/// Bound of one timed socket operation.
const IO_TIMEOUT: Duration = Duration::from_secs(5);

/// Lends one 2 KB pooled block holding `payload`.
///
/// Every byte of the block is initialized, so a caller may hand the whole block
/// to a coalesced send or a frame writer.
fn pooled_block(core: &NetCore, payload: &[u8]) -> PooledBuf {
  assert!(
    payload.len() <= SizeClass::K2.block_size(),
    "payload exceeds the 2 KB pool class"
  );
  let mut buf = core.pool().alloc_class(SizeClass::K2);
  // SAFETY: the loop initializes exactly the first `payload.len()` bytes, which
  // `set_len` publishes.
  for (slot, byte) in unsafe { buf.as_uninit() }.iter_mut().zip(payload) {
    slot.write(*byte);
  }
  // SAFETY: the loop initialized exactly `payload.len()` bytes, never more than
  // the 2 KB capacity.
  unsafe { buf.set_len(payload.len()) };
  buf
}

/// Checks one datagram batch and appends the sequence number of every payload.
fn collect_pkt(batch: &UdpRecvBatch<PooledBuf>, order_li: &mut Vec<u32>) {
  for idx in 0..batch.recv_cnt() {
    let (pkt, meta) = batch.pkt(idx).expect("published datagram");
    assert_eq!(meta.len, pkt.len(), "metadata matches the published slot");
    assert_eq!(meta.addr.ip(), Ipv4Addr::LOCALHOST);
    assert_eq!(pkt.len(), PKT_LEN);
    order_li.push(u32::from_be_bytes([pkt[0], pkt[1], pkt[2], pkt[3]]));
  }
}

/// Drains one socket through the non-blocking batch path until it reports
/// `None`, appending the sequence number of every payload.
fn drain_order(
  sock: &UdpSock,
  batch: &mut UdpRecvBatch<PooledBuf>,
  order_li: &mut Vec<u32>,
) -> io::Result<()> {
  loop {
    batch.reset();
    match sock.try_recv_batch(batch) {
      None => return Ok(()),
      Some(Ok(0)) => return Ok(()),
      Some(Ok(_)) => collect_pkt(batch, order_li),
      Some(Err(err)) => return Err(err.into()),
    }
  }
}

/// Drains one socket through the non-blocking batch path until it reports
/// `None`, returning the payload bytes received.
fn drain_byte(sock: &UdpSock, batch: &mut UdpRecvBatch<PooledBuf>) -> io::Result<usize> {
  let mut byte_cnt = 0usize;
  loop {
    batch.reset();
    match sock.try_recv_batch(batch) {
      None => break,
      Some(Ok(0)) => break,
      Some(Ok(_)) => {
        for idx in 0..batch.recv_cnt() {
          let (pkt, meta) = batch.pkt(idx).expect("published datagram");
          assert_eq!(pkt.len(), meta.len, "metadata matches the slot");
          byte_cnt += pkt.len();
        }
      }
      Some(Err(err)) => return Err(err.into()),
    }
  }
  Ok(byte_cnt)
}

/// Binds a contiguous datagram port pool with `opt`, retrying when a neighbour
/// port is taken.
fn bind_udp_pool_with_cfg(
  core: &NetCore,
  cnt: NonZeroUsize,
  opt: &SockCfg,
) -> io::Result<Vec<UdpSock>> {
  for _ in 0..8 {
    let probe = StdUdpSocket::bind((Ipv4Addr::LOCALHOST, 0))?;
    let base = probe.local_addr()?.port();
    drop(probe);
    if usize::from(base) + cnt.get().saturating_sub(1) > usize::from(u16::MAX) {
      continue;
    }
    if let Ok(sock_li) =
      UdpSock::bind_pool_with_cfg(core.clone(), (Ipv4Addr::LOCALHOST, base), cnt, opt)
    {
      return Ok(sock_li);
    }
  }
  // Windows hands out ephemeral ports from a randomized block and may reserve
  // most of it, so a random anchor rarely has free neighbours. Scan a private
  // range instead, which no ephemeral allocator touches.
  for base in 20_000..40_000_u16 {
    if let Ok(sock_li) =
      UdpSock::bind_pool_with_cfg(core.clone(), (Ipv4Addr::LOCALHOST, base), cnt, opt)
    {
      return Ok(sock_li);
    }
  }
  Err(io::Error::other("no contiguous UDP port range available"))
}

/// Binds a contiguous datagram port pool with default options.
fn bind_udp_pool(core: &NetCore, cnt: NonZeroUsize) -> io::Result<Vec<UdpSock>> {
  bind_udp_pool_with_cfg(core, cnt, &SockCfg::new())
}

/// Metadata of a slot that holds no datagram.
fn empty_meta() -> UdpPktMeta {
  UdpPktMeta {
    addr: SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
    len: 0,
    gso_seg: 0,
    ecn: 0,
    truncated: false,
  }
}

/// Offers every receive slot to a non-blocking slice batch receive.
fn poll_recv_slice(
  sock: &UdpSock,
  slot_li: &mut [Vec<u8>],
  meta_li: &mut [UdpPktMeta],
) -> Option<IoResult<usize>> {
  let mut buf_li: Vec<&mut [u8]> = slot_li.iter_mut().map(Vec::as_mut_slice).collect();
  sock.try_recv_slice_batch(&mut buf_li, meta_li)
}

/// Drains `want` payload bytes through the non-blocking slice path.
async fn drain_slice(
  sock: &UdpSock,
  slot_li: &mut [Vec<u8>],
  meta_li: &mut [UdpPktMeta],
  want: usize,
) -> io::Result<usize> {
  let mut got = 0usize;
  while got < want {
    match poll_recv_slice(sock, slot_li, meta_li) {
      None | Some(Ok(0)) => sleep(WARMUP_DELAY).await,
      Some(Ok(cnt)) => {
        for meta in &meta_li[..cnt] {
          got += meta.len;
        }
      }
      Some(Err(err)) => return Err(err.into()),
    }
  }
  Ok(got)
}

/// A bound port pool spans consecutive ports, an adopted standard socket reads,
/// and one RX wake drains through the non-blocking batch and GSO fast paths.
#[test]
fn udp_multipath_batch_and_gso_fast_path() -> io::Result<()> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let any = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));

    // A pool anchored on an explicit base binds `base..base + cnt`.
    let pool = bind_udp_pool(&core, POOL_CNT_NZ)?;
    assert_eq!(pool.len(), POOL_CNT);
    for pair in pool.windows(2) {
      let first = pair[0].local_addr()?;
      let next = pair[1].local_addr()?;
      assert_eq!(next.port(), first.port() + 1, "pool ports stay contiguous");
      assert_eq!(next.ip(), Ipv4Addr::LOCALHOST);
    }
    for sock in pool {
      sock.close().await?;
    }

    // Adopting a standard socket keeps the descriptor's bound port and state.
    const ADOPT_MSG: &[u8] = b"mpath-adopt";
    let std_sock = StdUdpSocket::bind(any)?;
    let adopted = UdpSock::from_std(core.clone(), std_sock)?;
    let adopted_addr = adopted.local_addr()?;
    let plain = UdpSock::bind(core.clone(), any)?;
    let (res, _blk) = plain
      .send_to(pooled_block(&core, ADOPT_MSG), adopted_addr)
      .await;
    res.map_err(io::Error::from)?;
    let (res, buf) = timeout(IO_TIMEOUT, adopted.recv_from(vec![0u8; ADOPT_MSG.len()]))
      .await
      .expect("adopted socket receive timed out");
    let (cnt, _from) = res.map_err(io::Error::from)?;
    assert_eq!(&buf[..cnt], ADOPT_MSG);
    adopted.close().await?;
    plain.close().await?;

    // One burst crosses one BATCH_CAP window, so the async wake is followed by a
    // non-blocking drain until the socket reports `None`.
    let rx = UdpSock::bind_with_cfg(
      core.clone(),
      any,
      &SockCfg::new().with_rcv_buf(Some(RCV_BUF)),
    )?;
    let tx = UdpSock::bind_with_cfg(
      core.clone(),
      any,
      &SockCfg::new().with_snd_buf(Some(SND_BUF)),
    )?;
    let peer = rx.local_addr()?;
    // The batch receiver keeps GRO off so one published slot stays one datagram.
    tx.set_tos_ecn(ECN_TOS)?;

    let tx_core = core.clone();
    let tx_task = hio::spawn_local(async move {
      // The receiver registers first, so the burst itself wakes it through RX.
      sleep(WARMUP_DELAY).await;
      let mut sent = 0usize;
      for base in (0..PKT_CNT).step_by(BATCH_CAP) {
        let end = (base + BATCH_CAP).min(PKT_CNT);
        let mut batch = UdpSendBatch::<PooledBuf>::new();
        for idx in base..end {
          let mut pkt = [0u8; PKT_LEN];
          pkt[..4].copy_from_slice(&(idx as u32).to_be_bytes());
          batch.push(pooled_block(&tx_core, &pkt), peer)?;
        }
        let (res, _batch) = tx.send_batch(batch).await;
        sent += res.map_err(io::Error::from)?;
      }
      Ok::<usize, io::Error>(sent)
    });

    let (res, mut batch) = rx
      .recv_batch(UdpRecvBatch::from_net_pool(
        core.pool(),
        BATCH_CAP,
        SizeClass::K2,
      ))
      .await;
    let first = res.map_err(io::Error::from)?;
    assert!(first > 0, "the parked receive wakes with datagrams");
    let mut order_li = Vec::with_capacity(PKT_CNT);
    collect_pkt(&batch, &mut order_li);
    // The sender finishes before the drain, so every datagram the kernel
    // accepted is either published or still queued for the fast path.
    assert_eq!(tx_task.await.expect("udp send task")?, PKT_CNT);
    drain_order(&rx, &mut batch, &mut order_li)?;
    // The tail of the burst may still be queued behind the send completion, so
    // wait for one RX wake and drain again instead of trusting the first empty
    // non-blocking poll.
    while order_li.len() < PKT_CNT {
      let (res, back) = timeout(IO_TIMEOUT, rx.recv_batch(batch))
        .await
        .expect("queued datagram flush timed out");
      batch = back;
      let cnt = res.map_err(io::Error::from)?;
      if cnt == 0 {
        break;
      }
      collect_pkt(&batch, &mut order_li);
      drain_order(&rx, &mut batch, &mut order_li)?;
    }
    assert_eq!(
      order_li.len(),
      PKT_CNT,
      "every datagram of the burst arrives"
    );
    for (idx, &order) in order_li.iter().enumerate() {
      assert_eq!(order, idx as u32, "loopback keeps the send order");
    }

    // A 2 KB pooled block splits into four coalesced segments per non-blocking
    // send; the loop only parks when the send path or the burst ends. A fresh
    // receiver enables GRO, so its slots are the 64 KB class: one coalesced run
    // may carry many segments and must not be truncated to a 2 KB slot.
    let gso_rx = UdpSock::bind_with_cfg(
      core.clone(),
      any,
      &SockCfg::new().with_rcv_buf(Some(RCV_BUF)),
    )?;
    let gso_peer = gso_rx.local_addr()?;
    gso_rx.set_gro(true)?;
    let mut gso_batch = UdpRecvBatch::with_buf_li(
      (0..GSO_SLOT_CNT)
        .map(|_| core.pool().alloc_class(SizeClass::K64))
        .collect(),
    );
    let gso_tx = UdpSock::bind_with_cfg(
      core.clone(),
      any,
      &SockCfg::new().with_snd_buf(Some(GSO_SND_BUF)),
    )?;
    let mut gso = core.pool().alloc_class(SizeClass::K2);
    // SAFETY: the loop initializes the whole block, which `set_len` publishes.
    for (idx, slot) in unsafe { gso.as_uninit() }.iter_mut().enumerate() {
      slot.write((idx as u8).wrapping_mul(7));
    }
    // SAFETY: the loop above initialized the whole 2 KB block.
    unsafe { gso.set_len(SizeClass::K2.block_size()) };
    let mut gso_byte_cnt = 0usize;
    let mut recv_byte_cnt = 0usize;
    let mut gso_blocked = false;
    for _ in 0..GSO_TRY_CNT {
      match gso_tx.try_send_gso(
        gso.as_init(),
        gso_peer,
        SegSize::new(GSO_SEG).expect("non-zero seg"),
      ) {
        None => {
          gso_blocked = true;
          break;
        }
        Some(Ok(0)) => break,
        Some(Ok(cnt)) => gso_byte_cnt += cnt,
        Some(Err(UdpError::Io(err))) if err.kind() == ErrorKind::WouldBlock => {
          gso_blocked = true;
          break;
        }
        Some(Err(err)) => return Err(err.into()),
      }
      // Drain between sends so the loopback queue never overflows.
      recv_byte_cnt += drain_byte(&gso_rx, &mut gso_batch)?;
    }
    recv_byte_cnt += drain_byte(&gso_rx, &mut gso_batch)?;
    // A coalesced run may flush after the last non-blocking poll, so wait for
    // one RX wake per outstanding run instead of dropping the tail.
    while recv_byte_cnt < gso_byte_cnt {
      let (res, back) = timeout(IO_TIMEOUT, gso_rx.recv_batch(gso_batch))
        .await
        .expect("coalesced run flush timed out");
      gso_batch = back;
      let cnt = res.map_err(io::Error::from)?;
      if cnt == 0 {
        break;
      }
      for idx in 0..gso_batch.recv_cnt() {
        let (pkt, meta) = gso_batch.pkt(idx).expect("published segment");
        assert_eq!(pkt.len(), meta.len, "metadata matches the slot");
        recv_byte_cnt += pkt.len();
      }
      recv_byte_cnt += drain_byte(&gso_rx, &mut gso_batch)?;
    }
    assert!(gso_byte_cnt > 0, "the non-blocking GSO path moves segments");
    assert_eq!(gso_byte_cnt % usize::from(GSO_SEG), 0);
    assert_eq!(
      recv_byte_cnt, gso_byte_cnt,
      "the RX fast path drains every coalesced byte"
    );
    if gso_blocked {
      eprintln!("mpath: the coalesced send path reported backpressure");
    }

    gso_tx.close().await?;
    gso_rx.close().await?;
    rx.close().await?;
    Ok::<_, io::Error>(())
  })
}

/// The network context belongs to its runtime driver: sequential and nested
/// runs of one runtime reuse it, while another runtime gets its own.
#[test]
fn net_core_follows_its_driver() -> io::Result<()> {
  assert!(
    try_current_net_core().is_none(),
    "the accessor needs an active runtime"
  );
  let rt = Runtime::new()?;
  let first = rt.block_on(async {
    let head = current_net_core();
    let tail = current_net_core();
    assert!(
      Rc::ptr_eq(head.driver_rc(), tail.driver_rc()),
      "one run shares one driver"
    );
    assert!(
      Rc::ptr_eq(head.pool_rc(), tail.pool_rc()),
      "one run shares one pool"
    );
    assert!(try_current_net_core().is_some(), "the context is active");
    head
  });
  assert!(
    try_current_net_core().is_none(),
    "the accessor does not expose a context outside block_on"
  );
  // A second run of the same runtime keeps the pool the first run built.
  let second = rt.block_on(async {
    let again = current_net_core();
    assert!(
      Rc::ptr_eq(first.pool_rc(), again.pool_rc()),
      "a sequential run reuses the pool of its driver"
    );
    again
  });
  assert!(
    Rc::ptr_eq(first.pool_rc(), second.pool_rc()),
    "both runs share one pool"
  );
  // Another runtime running on the same thread gets its own context.
  let other = Runtime::new()?;
  let third = other.block_on(async { current_net_core() });
  assert!(
    !Rc::ptr_eq(second.pool_rc(), third.pool_rc()),
    "each runtime keeps its own pool"
  );
  Ok(())
}

/// The facade re-exports the portable result pair and the datagram metadata.
#[test]
fn facade_reexports_io_pair_and_udp_meta() {
  fn take_result(res: IoResult<u8>) -> Option<u8> {
    res.ok()
  }
  fn make_error() -> IoError {
    UdpError::EmptyBatch.into()
  }
  assert_eq!(take_result(Ok(7)), Some(7));
  assert_eq!(make_error().kind(), ErrorKind::InvalidInput);
  let meta = empty_meta();
  assert_eq!(meta.len, 0);
  assert_eq!(meta.gso_seg, 0);
}

/// A contiguous pool binds with a per-socket option, and the non-blocking slice
/// and caller-segmented send entry points move datagrams on loopback.
#[test]
fn udp_pool_cfg_slice_batch_and_gso_vec() -> io::Result<()> {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let core = NetCore::new(Rc::clone(rt.driver()));
    let opt = SockCfg::new().with_dont_frag(true);
    let pool = bind_udp_pool_with_cfg(&core, POOL_CNT_NZ, &opt)?;
    assert_eq!(pool.len(), POOL_CNT);
    for pair in pool.windows(2) {
      let first = pair[0].local_addr()?;
      let next = pair[1].local_addr()?;
      assert_eq!(next.port(), first.port() + 1, "pool ports stay contiguous");
    }
    for sock in pool {
      sock.close().await?;
    }

    let any = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
    let rx = UdpSock::bind_with_cfg(
      core.clone(),
      any,
      &SockCfg::new().with_rcv_buf(Some(RCV_BUF)),
    )?;
    let tx = UdpSock::bind_with_cfg(
      core.clone(),
      any,
      &SockCfg::new().with_snd_buf(Some(SND_BUF)),
    )?;
    let peer = rx.local_addr()?;
    let mut slot_li: Vec<Vec<u8>> = (0..BATCH_CAP).map(|_| vec![0u8; PKT_LEN]).collect();
    let mut meta_li = vec![empty_meta(); BATCH_CAP];

    // One destination broadcasts every payload of the batch.
    let pay_li: [&[u8]; 4] = [b"alpha", b"beta", b"gamma", b"delta"];
    let want: usize = pay_li.iter().map(|pay| pay.len()).sum();
    let mut accepted = 0usize;
    let mut try_cnt = 0;
    while accepted == 0 {
      match tx.try_send_slice_batch(&pay_li, &[peer]) {
        Some(Ok(cnt)) => accepted = cnt,
        Some(Err(err)) => return Err(err.into()),
        None => {
          try_cnt += 1;
          assert!(try_cnt < GSO_TRY_CNT, "the batch send never became ready");
          sleep(WARMUP_DELAY).await;
        }
      }
    }
    assert_eq!(accepted, pay_li.len(), "the batch accepts every payload");
    let got = timeout(
      IO_TIMEOUT,
      drain_slice(&rx, &mut slot_li, &mut meta_li, want),
    )
    .await
    .expect("slice batch receive timed out")?;
    assert_eq!(got, want, "every batched payload arrives");

    // Coalesced segments supplied by the caller take the vector entry point.
    let seg_a = vec![0xa5u8; usize::from(GSO_SEG)];
    let seg_b = vec![0x5au8; usize::from(GSO_SEG)];
    let seg_li: [&[u8]; 2] = [&seg_a, &seg_b];
    let gso_want = seg_a.len() + seg_b.len();
    let mut gso_got = 0usize;
    let mut gso_try = 0;
    while gso_got == 0 {
      match tx.try_send_gso_vec(&seg_li, peer, SegSize::new(GSO_SEG).expect("non-zero seg")) {
        Some(Ok(cnt)) => gso_got = cnt,
        Some(Err(UdpError::Io(err))) if err.kind() == ErrorKind::WouldBlock => {
          gso_try += 1;
          assert!(
            gso_try < GSO_TRY_CNT,
            "the coalesced send never became ready"
          );
          sleep(WARMUP_DELAY).await;
        }
        Some(Err(err)) => return Err(err.into()),
        None => {
          gso_try += 1;
          assert!(
            gso_try < GSO_TRY_CNT,
            "the coalesced send never became ready"
          );
          sleep(WARMUP_DELAY).await;
        }
      }
    }
    assert_eq!(gso_got, gso_want, "the coalesced send moves every byte");
    let got = timeout(
      IO_TIMEOUT,
      drain_slice(&rx, &mut slot_li, &mut meta_li, gso_want),
    )
    .await
    .expect("coalesced receive timed out")?;
    assert_eq!(got, gso_want, "every coalesced byte arrives");

    tx.close().await?;
    rx.close().await?;
    Ok::<_, io::Error>(())
  })
}
