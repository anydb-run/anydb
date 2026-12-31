//! UDP ping-pong, managed receive and batch scenes.

use core::{num::NonZeroUsize, ptr::NonNull};

use super::*;

/// Fixed non-zero capacity the batch send tables allocate once.
const BATCH_CAP_NZ: NonZeroUsize = match NonZeroUsize::new(BATCH_PKT) {
  Some(cap) => cap,
  None => panic!("BATCH_PKT must be non-zero"),
};

/// Starts the datagram echo server thread.
fn start_udp() -> Srv {
  start_srv(
    "hio udp server",
    |rt| {
      rt.block_on(async {
        let echo =
          UdpSock::bind(NetCore::new(Rc::clone(rt.driver())), LOOPBACK).expect("bind udp server");
        let addr = echo.local_addr().expect("udp server addr");
        (addr, echo)
      })
    },
    |rt, echo, iter| {
      rt.block_on(async {
        let mut buf = vec![0_u8; MSG];
        for _ in 0..iter {
          let (res, mut back) = echo.recv_from(buf).await;
          let (got, from) = res.expect("udp server recv_from");
          back.truncate(got);
          let (res, mut back) = echo.send_to(back, from).await;
          res.expect("udp server send_to");
          back.resize(MSG, 0);
          buf = back;
        }
      });
    },
    |rt, echo| {
      rt.block_on(async move {
        let _ = echo.close().await;
      });
    },
  )
}

/// UDP request round trip between two bound sockets.
pub(super) struct UdpPing {
  /// Client socket reused across batches.
  probe: Option<UdpSock<PlatDriver>>,
  /// Echo socket reused across batches.
  echo: Option<UdpSock<PlatDriver>>,
  /// Address the probe sends to.
  addr: Option<SocketAddr>,
  /// Runtime that drives both ends.
  rt: HioRt,
}

impl UdpPing {
  /// Builds the case without binding any socket.
  pub(super) fn new() -> Self {
    Self {
      probe: None,
      echo: None,
      addr: None,
      rt: HioRt::new(),
    }
  }
}

impl SyncCase for UdpPing {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn prep(&mut self) {
    if self.probe.is_some() {
      return;
    }
    let driver = Rc::clone(self.rt.driver());
    let (echo, probe, addr) = self.rt.drive(async move {
      let core = NetCore::new(driver);
      let echo = UdpSock::bind(core.clone(), LOOPBACK).expect("bind udp server");
      let addr = echo.local_addr().expect("udp server addr");
      let probe = UdpSock::bind(core, LOOPBACK).expect("bind probe");
      (echo, probe, addr)
    });
    self.probe = Some(probe);
    self.echo = Some(echo);
    self.addr = Some(addr);
  }
  fn run(&mut self, iter: u64) -> u64 {
    let echo = self.echo.take().expect("udp echo built by prep");
    let probe = self.probe.take().expect("udp probe built by prep");
    let addr = self.addr.expect("udp echo addr built by prep");
    let (echo, probe) = self.rt.drive(async move {
      let server = hio::spawn_local(async move {
        let mut buf = vec![0_u8; MSG];
        for _ in 0..iter {
          let (res, mut back) = echo.recv_from(buf).await;
          let (got, from) = res.expect("udp server recv_from");
          back.truncate(got);
          let (res, mut back) = echo.send_to(back, from).await;
          res.expect("udp server send_to");
          back.resize(MSG, 0);
          buf = back;
        }
        echo
      });
      let mut buf = vec![0x33_u8; MSG];
      for _ in 0..iter {
        let (res, back) = probe.send_to(buf, addr).await;
        res.expect("probe send_to");
        let (res, back) = probe.recv_from(back).await;
        let (got, _) = res.expect("probe recv_from");
        assert_eq!(got, MSG, "udp ping length");
        buf = back;
      }
      let echo = server.await.expect("udp server task");
      (echo, probe)
    });
    self.echo = Some(echo);
    self.probe = Some(probe);
    iter
  }
}

/// Scene of the managed receive comparison: pooled blocks against a caller buffer.
pub(super) const SCENE_UDP_MANAGED: &str = "net/udp_managed_64";

/// Datagrams of one managed-receive round.
///
/// The value stays below the driver pool depth: at the depth the kernel ends
/// its multishot request with `-ENOBUFS` and drops the datagram that found no
/// block, so a comparison at that size would measure a loss path instead of the
/// steady receive path (issue 198).
pub(super) const MANAGED_BATCH: usize = 32;

/// Receives one managed burst into pooled blocks.
async fn recv_managed_burst(probe: &UdpSock<PlatDriver>, _buf: &mut Vec<u8>) {
  for _ in 0..MANAGED_BATCH {
    // The pooled block returns to the pool when it drops, so the burst
    // reuses one block instead of allocating per datagram.
    match probe.recv_managed().await {
      Ok((meta, block)) => {
        assert_eq!(meta.len, MSG, "managed udp length");
        drop(block);
      }
      Err(err) => panic!("managed probe recv_managed: {err:?}"),
    }
  }
}

/// Receives one classic burst into the caller buffer.
async fn recv_classic_burst(probe: &UdpSock<PlatDriver>, buf: &mut Vec<u8>) {
  for _ in 0..MANAGED_BATCH {
    let (res, back) = probe.recv_from(take(buf)).await;
    let (got, _) = res.expect("classic probe recv_from");
    assert_eq!(got, MSG, "classic udp length");
    *buf = back;
  }
}

/// Emits one UDP burst case sharing the echo server, send loop and burst size.
macro_rules! udp_burst_case {
  ($(#[$attr:meta])* $ty:ident, $name:literal, $tag:literal, $send_msg:literal, $recv:path) => {
    $(#[$attr])*
    pub(super) struct $ty {
      /// Client socket reused across batches.
      probe: Option<UdpSock<PlatDriver>>,
      /// Client runtime.
      rt: HioRt,
      /// Server thread, started on the first `prep`.
      srv: Option<Srv>,
    }

    impl $ty {
      /// Builds the case without starting the server thread or binding a socket.
      pub(super) fn new() -> Self {
        Self {
          probe: None,
          rt: HioRt::new(),
          srv: None,
        }
      }
    }

    impl SyncCase for $ty {
      const NAME: &'static str = $name;
      fn profile_meta(&self) -> Option<ProfileMeta> {
        Some(self.rt.profile_meta())
      }
      fn prep(&mut self) {
        if self.srv.is_none() {
          self.srv = Some(start_udp());
        }
        if self.probe.is_none() {
          let driver = Rc::clone(self.rt.driver());
          let probe = self.rt.drive(async move {
            UdpSock::bind(NetCore::new(driver), LOOPBACK).expect($tag)
          });
          self.probe = Some(probe);
        }
      }
      fn run(&mut self, iter: u64) -> u64 {
        let srv = self.srv.as_ref().expect("udp server built by prep");
        // The echo server replies once per datagram of every burst.
        srv.dispatch(iter * MANAGED_BATCH as u64);
        let probe = self.probe.take().expect("udp probe built by prep");
        let addr = srv.addr;
        let probe = self.rt.drive(async move {
          let mut buf = vec![0x44_u8; MSG];
          for _ in 0..iter {
            for _ in 0..MANAGED_BATCH {
              let (res, back) = probe.send_to(buf, addr).await;
              res.expect($send_msg);
              buf = back;
            }
            $recv(&probe, &mut buf).await;
          }
          probe
        });
        srv.wait();
        self.probe = Some(probe);
        // One iteration is one burst of `MANAGED_BATCH` datagrams.
        iter * MANAGED_BATCH as u64
      }
    }
  };
}

udp_burst_case!(
  /// Managed receive into pooled blocks over repeated bursts.
  ///
  /// The receive side is what the row measures: on the `io_uring` backend the
  /// managed form is served by the socket's multishot `recvmsg` entry, so one
  /// armed submission keeps delivering while the burst drains, while the
  /// classic row submits one receive per datagram. Both rows share one echo
  /// server, one datagram size and the same burst, so the difference is the
  /// receive cost.
  UdpManaged,
  "hio-managed",
  "bind managed probe",
  "managed probe send_to",
  recv_managed_burst
);

udp_burst_case!(
  /// Classic receive into a caller buffer over repeated bursts.
  UdpClassic,
  "hio-classic",
  "bind classic probe",
  "classic probe send_to",
  recv_classic_burst
);

/// Bytes one echoed batch stages before it is handed to `send_batch`.
const BATCH_BYTE: usize = BATCH_PKT * MSG;

// One batch must fit the receive and send tables the batch API exposes, and a
// receive that would publish past the last slot is a protocol violation rather
// than a truncation.
const _: () = assert!(BATCH_PKT <= BATCH_CAP);

/// Payload every client datagram carries, shared by the whole burst.
///
/// The payload is `'static`, so a round queues slices of it instead of owning
/// one heap buffer per datagram and the send batch allocates nothing.
static BATCH_PAYLOAD: [u8; MSG] = [0x55_u8; MSG];

/// Empty receive polls tolerated before a lockstep handoff declares a lost
/// datagram instead of spinning forever.
const SPIN_LIMIT: usize = 1 << 12;

/// Owned staging slab allocated on the first `prep` and freed only after
/// the batch queues, sockets and runtime have all dropped.
struct StageBuf(NonNull<[u8]>);

impl StageBuf {
  /// Allocates a zeroed staging slice of `BATCH_BYTE` bytes.
  fn new() -> Self {
    let raw = Box::into_raw(vec![0_u8; BATCH_BYTE].into_boxed_slice());
    // SAFETY: `Box::into_raw` returns a non-null pointer to the allocated slice.
    Self(unsafe { NonNull::new_unchecked(raw) })
  }

  /// Mutable base pointer to the staging slab.
  fn as_mut_ptr(&mut self) -> *mut u8 {
    self.0.as_ptr().cast()
  }
}

impl Drop for StageBuf {
  fn drop(&mut self) {
    // SAFETY: `self.0` was allocated via `Box::into_raw` in `StageBuf::new`, and
    // `stage` is the last field of `UdpBatch64`, so `send_echo` (the only holder
    // of slices into this slab) and `rt` (which drains any in-flight `io_uring`
    // completions) have already dropped before this runs.
    drop(unsafe { Box::from_raw(self.0.as_ptr()) });
  }
}

/// Sixty-four-datagram batches exchanged between two bound sockets.
///
/// Both sockets live on the case runtime, so the scene measures one thread
/// against the two threads of the `std` row. One round is one `sendmmsg` plus
/// one `recvmmsg` per side; a dedicated server thread only added a cross-thread
/// handoff per round (issue 206). A side that finds nothing to receive yields to
/// the peer instead of parking on the driver, because the peer runs on this same
/// thread and the protocol is lockstep: a round therefore never enters the ring.
/// The two sockets, both receive batches, both send batches and the echo staging
/// block persist across batches, so a steady round performs no heap allocation:
/// the client queues shared static payloads and the echo copies what it received
/// into the staging block instead of allocating one `Vec` per datagram.
pub(super) struct UdpBatch64 {
  /// Send queue of the echo side, allocated once.
  send_echo: Option<UdpSendBatch<&'static [u8]>>,
  /// Send queue of the probe side, allocated once.
  send_probe: Option<UdpSendBatch<&'static [u8]>>,
  /// Echo socket reused across batches.
  echo: Option<UdpSock<PlatDriver>>,
  /// Client socket reused across batches.
  probe: Option<UdpSock<PlatDriver>>,
  /// Address the probe sends to.
  addr: Option<SocketAddr>,
  /// Receive slots of the echo side, allocated once.
  recv_echo: Option<UdpRecvBatch<Box<[u8]>>>,
  /// Receive slots of the probe side, allocated once.
  recv_probe: Option<UdpRecvBatch<Box<[u8]>>>,
  /// Runtime that drives both ends.
  rt: HioRt,
  /// Staging block the echo copies datagrams into before sending them back.
  /// Must stay the last field so `send_echo`, sockets and `rt` drop before it.
  stage: Option<StageBuf>,
}

impl UdpBatch64 {
  /// Builds the case without binding sockets or allocating batch buffers.
  pub(super) fn new() -> Self {
    Self {
      send_echo: None,
      send_probe: None,
      echo: None,
      probe: None,
      addr: None,
      recv_echo: None,
      recv_probe: None,
      rt: HioRt::new(),
      stage: None,
    }
  }
}

/// Builds one receive table of fixed-length boxed slices.
///
/// `Box<[u8]>` shares its layout with its `(NonNull<u8>, usize)` raw token, so
/// the batch still rebuilds slots in place without a second heap table while
/// avoiding `clippy::vec_box`.
fn batch_slot_li() -> Vec<Box<[u8]>> {
  (0..BATCH_PKT)
    .map(|_| vec![0_u8; MSG].into_boxed_slice())
    .collect()
}

impl SyncCase for UdpBatch64 {
  const NAME: &'static str = "hio";
  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }
  fn prep(&mut self) {
    if self.echo.is_some() {
      return;
    }
    let driver = Rc::clone(self.rt.driver());
    let (echo, probe, addr) = self.rt.drive(async move {
      let core = NetCore::new(driver);
      let echo = UdpSock::bind(core.clone(), LOOPBACK).expect("bind udp batch server");
      let addr = echo.local_addr().expect("udp batch server addr");
      let probe = UdpSock::bind(core, LOOPBACK).expect("bind udp batch probe");
      (echo, probe, addr)
    });
    self.echo = Some(echo);
    self.probe = Some(probe);
    self.addr = Some(addr);
    self.recv_echo = Some(UdpRecvBatch::with_buf_li(batch_slot_li()));
    self.recv_probe = Some(UdpRecvBatch::with_buf_li(batch_slot_li()));
    self.send_echo = Some(UdpSendBatch::with_capacity(BATCH_CAP_NZ));
    self.send_probe = Some(UdpSendBatch::with_capacity(BATCH_CAP_NZ));
    self.stage = Some(StageBuf::new());
  }
  fn run(&mut self, iter: u64) -> u64 {
    let echo = self.echo.take().expect("udp batch echo built by prep");
    let probe = self.probe.take().expect("udp batch probe built by prep");
    let base = self
      .stage
      .as_mut()
      .expect("udp batch stage built by prep")
      .as_mut_ptr();
    let recv_echo = self
      .recv_echo
      .take()
      .expect("udp batch echo slots built by prep");
    let recv_probe = self
      .recv_probe
      .take()
      .expect("udp batch probe slots built by prep");
    let send_echo = self
      .send_echo
      .take()
      .expect("udp batch echo queue built by prep");
    let send_probe = self
      .send_probe
      .take()
      .expect("udp batch probe queue built by prep");
    let addr = self.addr.expect("udp batch addr built by prep");
    let (echo, probe, recv_echo, recv_probe, send_echo, send_probe) = self.rt.drive(async move {
      let srv = async move {
        let mut recv = recv_echo;
        let mut send = send_echo;
        for _ in 0..iter {
          let mut got = 0_usize;
          let mut idle = 0_usize;
          while got < BATCH_PKT {
            match echo.try_recv_batch(&mut recv) {
              Some(Ok(cnt)) => {
                assert!(cnt > 0, "udp batch server received nothing");
                assert!(got + cnt <= BATCH_PKT, "udp batch server overran the round");
                idle = 0;
                for idx in 0..cnt {
                  let (pkt, meta) = recv.pkt(idx).expect("udp batch slot");
                  let off = (got + idx) * MSG;
                  // SAFETY: `got + idx < BATCH_PKT` bounds the staging cell, and
                  // the receive batch owns a distinct allocation from the
                  // staging block, so the copy never overlaps.
                  unsafe { copy_nonoverlapping(pkt.as_ptr(), base.add(off), pkt.len()) };
                  // SAFETY: the cell is initialized by the copy above, lives in
                  // `self.stage` which drops after `send_echo` and `rt`, and is
                  // not written again until the batch that borrows it is
                  // drained or dropped.
                  let echoed = unsafe { from_raw_parts(base.add(off).cast_const(), pkt.len()) };
                  send.push(echoed, meta.addr).expect("udp batch push");
                }
                got += cnt;
              }
              Some(Err(err)) => panic!("udp batch server recv: {err:?}"),
              // The peer runs on this thread; one yield lets it queue the burst
              // instead of parking this side on the driver.
              None => {
                idle += 1;
                assert!(idle < SPIN_LIMIT, "udp batch server made no progress");
                hio::yield_now().await;
              }
            }
          }
          let mut left = BATCH_PKT;
          while left > 0 {
            let (res, batch) = echo.send_batch(send).await;
            send = batch;
            let sent = res.expect("udp batch server send");
            assert!(sent > 0, "udp batch server send made no progress");
            // The kernel accepted the prefix; dropping it keeps only the tail
            // queued, so a partial send is retried instead of panicking.
            send.drain_front(sent);
            left -= sent;
          }
        }
        (echo, recv, send)
      };
      let cli = async move {
        let mut recv = recv_probe;
        let mut send = send_probe;
        for _ in 0..iter {
          for _ in 0..BATCH_PKT {
            send.push(&BATCH_PAYLOAD[..], addr).expect("udp batch push");
          }
          let mut left = BATCH_PKT;
          while left > 0 {
            let (res, batch) = probe.send_batch(send).await;
            send = batch;
            let sent = res.expect("udp batch probe send");
            assert!(sent > 0, "udp batch probe send made no progress");
            send.drain_front(sent);
            left -= sent;
          }
          let mut got = 0_usize;
          let mut byte = 0_usize;
          let mut idle = 0_usize;
          while got < BATCH_PKT {
            match probe.try_recv_batch(&mut recv) {
              Some(Ok(cnt)) => {
                assert!(cnt > 0, "udp batch probe received nothing");
                assert!(got + cnt <= BATCH_PKT, "udp batch probe overran the round");
                idle = 0;
                for idx in 0..cnt {
                  let (pkt, _) = recv.pkt(idx).expect("udp batch slot");
                  byte += pkt.len();
                }
                got += cnt;
              }
              Some(Err(err)) => panic!("udp batch probe recv: {err:?}"),
              // Yield to the echo task instead of parking on the driver; both
              // ends share this runtime, so the reply is queued by the time the
              // task is polled again.
              None => {
                idle += 1;
                assert!(idle < SPIN_LIMIT, "udp batch probe made no progress");
                hio::yield_now().await;
              }
            }
          }
          assert_eq!(byte, BATCH_PKT * MSG, "udp batch payload");
        }
        (probe, recv, send)
      };
      let ((echo, recv_echo, send_echo), (probe, recv_probe, send_probe)) =
        hio::join(srv, cli).await;
      (echo, probe, recv_echo, recv_probe, send_echo, send_probe)
    });
    self.echo = Some(echo);
    self.probe = Some(probe);
    self.recv_echo = Some(recv_echo);
    self.recv_probe = Some(recv_probe);
    self.send_echo = Some(send_echo);
    self.send_probe = Some(send_probe);
    iter * BATCH_PKT as u64
  }
}
