//! Shared constants, parity tracking, snapshots, and warm-up helpers for `hio_bench_mem`.

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  num::NonZeroU64,
  task::{Poll, Waker},
};
use std::{
  io::{BufRead, ErrorKind as StdErrorKind, Result as StdIoResult, Write, stdout},
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use hio::{
  net::NetCore,
  tcp::{TcpListener as HioListener, TcpStream as HioStream},
};
use hio_trait::{AsyncReadRent, AsyncWriteRent, ErrorKind as HioErrorKind, IoError, IoResult};
pub(crate) use ihash::fnv1a64;
use tokio::{
  io::{AsyncReadExt, AsyncWriteExt},
  net::{TcpListener as TokioListener, TcpStream as TokioStream},
  task::{spawn_local as tokio_spawn, yield_now as tokio_yield},
};

use crate::{alloc, rss};

pub(crate) const ECHO_LEN: usize = 64;
pub(crate) const TOKIO_BUF_LEN: usize = 4096;
pub(crate) const DEFAULT_CONN: usize = 2000;
pub(crate) const DEFAULT_PORT_CNT: usize = 8;
pub(crate) const CONNECT_BATCH: usize = 64;
pub(crate) const EVENT_CAP: usize = 64;
pub(crate) const WAKE_STEP: usize = 100;
pub(crate) const SETTLE_MS: u64 = 15;
/// Channels of the idle-resident scene.
pub(crate) const IDLE_CHAN: usize = 10_000;
/// Capacity of one idle channel.
pub(crate) const IDLE_CAP: usize = 32;
/// Messages of the unbounded flood.
pub(crate) const FLOOD: u64 = 1_000_000;

#[derive(Clone, Copy)]
pub(crate) struct Snap {
  pub(crate) heap_live: u64,
  pub(crate) heap_peak: u64,
  pub(crate) rss: u64,
}

impl Snap {
  pub(crate) fn take() -> Self {
    Self {
      heap_live: alloc::live_byte_cnt(),
      heap_peak: alloc::peak_byte_cnt(),
      rss: rss::rss_byte().expect("resident set unavailable"),
    }
  }
}

pub(crate) struct Gate {
  target: usize,
  done: Cell<usize>,
  waker: RefCell<Option<Waker>>,
}

impl Gate {
  pub(crate) fn new(target: usize) -> Rc<Self> {
    Rc::new(Self {
      target,
      done: Cell::new(0),
      waker: RefCell::new(None),
    })
  }

  pub(crate) fn bump(&self) {
    let next = self.done.get() + 1;
    self.done.set(next);
    if next >= self.target
      && let Some(waker) = self.waker.borrow_mut().take()
    {
      waker.wake();
    }
  }

  pub(crate) async fn wait(&self) {
    poll_fn(|cx| {
      if self.done.get() >= self.target {
        return Poll::Ready(());
      }
      *self.waker.borrow_mut() = Some(cx.waker().clone());
      Poll::Pending
    })
    .await;
  }
}

pub(crate) fn fill_payload(idx: usize, phase: u8) -> [u8; ECHO_LEN] {
  let mut buf = [phase; ECHO_LEN];
  let idx_bytes = (idx as u64).to_le_bytes();
  buf[..8].copy_from_slice(&idx_bytes);
  buf[8] = phase;
  buf
}

pub(crate) fn parse_ports(raw: &str) -> Result<Vec<SocketAddr>, String> {
  raw
    .split(',')
    .filter(|item| !item.is_empty())
    .map(|item| {
      let port: u16 = item
        .trim()
        .parse()
        .map_err(|_| format!("invalid port: {item}"))?;
      Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
    })
    .collect()
}

pub(crate) fn format_ports(addr_li: &[SocketAddr]) -> String {
  let mut out = String::new();
  for (idx, addr) in addr_li.iter().enumerate() {
    if idx != 0 {
      out.push(',');
    }
    out.push_str(&addr.port().to_string());
  }
  out
}

pub(crate) fn read_line_trimmed<R: BufRead>(reader: &mut R, label: &str) -> String {
  let mut line = String::new();
  let n = reader
    .read_line(&mut line)
    .unwrap_or_else(|err| panic!("failed reading {label}: {err}"));
  if n == 0 {
    panic!("unexpected EOF waiting for {label}");
  }
  line.trim().to_owned()
}

#[inline]
pub(crate) fn record_parity(parity: &Cell<u64>, frame: &[u8; ECHO_LEN]) {
  parity.set(parity.get() ^ fnv1a64(frame));
}

pub(crate) async fn tokio_warm(listener_li: &[TokioListener]) {
  let addr = listener_li[0].local_addr().expect("listener addr");
  let cli_task = tokio_spawn(TokioStream::connect(addr));
  let (mut srv_stream, _) = listener_li[0].accept().await.expect("warm accept");
  let mut cli_stream = cli_task.await.expect("warm join").expect("warm connect");
  let payload = fill_payload(0, 0);
  cli_stream.write_all(&payload).await.expect("warm write");
  let mut buf = [0u8; ECHO_LEN];
  srv_stream
    .read_exact(&mut buf)
    .await
    .expect("warm srv read");
  srv_stream.write_all(&buf).await.expect("warm srv write");
  cli_stream
    .read_exact(&mut buf)
    .await
    .expect("warm cli read");
  drop(cli_stream);
  drop(srv_stream);
}

pub(crate) async fn hio_warm(core: &NetCore, listener_li: &[HioListener]) {
  let addr = listener_li[0].local_addr().expect("listener addr");
  let conn_fut = HioStream::connect(core.clone(), addr);
  let acc_fut = listener_li[0].accept();
  let (cli_res, acc_res) = hio::join(conn_fut, acc_fut).await;
  let mut cli_stream = cli_res.expect("warm connect");
  let (mut srv_stream, _) = acc_res.expect("warm accept");
  let payload = fill_payload(0, 0);
  let (wres, _) = cli_stream.write(payload.to_vec()).await;
  wres.expect("warm cli write");
  let (got, rbuf) = hio_read_exact(&mut srv_stream)
    .await
    .expect("warm srv read");
  assert_eq!(got, ECHO_LEN, "short warm srv read");
  let (swres, _) = srv_stream.write(rbuf.to_vec()).await;
  swres.expect("warm srv write");
  let (cgot, _) = hio_read_exact(&mut cli_stream)
    .await
    .expect("warm cli read");
  assert_eq!(cgot, ECHO_LEN, "short warm cli read");
  drop(cli_stream);
  drop(srv_stream);
}

pub(crate) async fn hio_read_exact(stream: &mut HioStream) -> IoResult<(usize, [u8; ECHO_LEN])> {
  let mut got = 0usize;
  let mut out = [0u8; ECHO_LEN];
  while got < ECHO_LEN {
    let (res, chunk) = stream.read(vec![0u8; ECHO_LEN - got]).await;
    let n = res?;
    if n == 0 {
      return Ok((got, out));
    }
    out[got..got + n].copy_from_slice(&chunk[..n]);
    got += n;
  }
  Ok((got, out))
}

pub(crate) async fn hio_write_all(stream: &mut HioStream, data: &[u8]) -> IoResult<()> {
  let mut sent = 0usize;
  while sent < data.len() {
    let (res, _) = stream.write(data[sent..].to_vec()).await;
    let n = res?;
    if n == 0 {
      return Err(IoError::new(HioErrorKind::BrokenPipe));
    }
    sent += n;
  }
  Ok(())
}

pub(crate) async fn tokio_try_write_all(stream: &TokioStream, mut data: &[u8]) -> StdIoResult<()> {
  while !data.is_empty() {
    match stream.try_write(data) {
      Ok(0) => return Err(StdErrorKind::WriteZero.into()),
      Ok(n) => data = &data[n..],
      // Yield to the tokio task queue instead of busy-spinning on a full buffer.
      Err(err) if err.kind() == StdErrorKind::WouldBlock => tokio_yield().await,
      Err(err) => return Err(err),
    }
  }
  Ok(())
}

pub(crate) struct ServerReport<'a> {
  pub(crate) rt_name: &'a str,
  pub(crate) conn_cnt: usize,
  pub(crate) t0: Snap,
  pub(crate) t1: Snap,
  pub(crate) t2: Snap,
  pub(crate) t4: Snap,
  pub(crate) reclaimed_cnt: usize,
  pub(crate) page_cnt_t2: usize,
  pub(crate) parity: u64,
}

pub(crate) fn emit_server_result(rep: ServerReport<'_>) {
  let idle_heap = rep.t2.heap_live.saturating_sub(rep.t0.heap_live);
  let peak_heap = rep
    .t1
    .heap_peak
    .max(rep.t2.heap_peak)
    .saturating_sub(rep.t0.heap_live);
  let idle_rss = rep.t2.rss.saturating_sub(rep.t0.rss);
  let after_heap = rep.t4.heap_live.saturating_sub(rep.t0.heap_live);
  let per_conn_heap = idle_heap / rep.conn_cnt as u64;
  let per_conn_rss = idle_rss / rep.conn_cnt as u64;
  let reclaim_pct = NonZeroU64::new(idle_heap).map_or(100, |heap| {
    idle_heap.saturating_sub(after_heap).saturating_mul(100) / heap
  });
  println!(
    "RESULT rt={} conn={} t0_heap={} t1_heap={} t2_heap={} t4_heap={} \
     peak_heap={} t0_rss={} t2_rss={} t4_rss={} per_conn_heap={per_conn_heap} \
     per_conn_rss={per_conn_rss} reclaim_pct={reclaim_pct} reclaimed_pages={} \
     t2_pages={} parity={:#018x}",
    rep.rt_name,
    rep.conn_cnt,
    rep.t0.heap_live,
    rep.t1.heap_live,
    rep.t2.heap_live,
    rep.t4.heap_live,
    peak_heap,
    rep.t0.rss,
    rep.t2.rss,
    rep.t4.rss,
    rep.reclaimed_cnt,
    rep.page_cnt_t2,
    rep.parity
  );
  let _ = stdout().flush();
}
