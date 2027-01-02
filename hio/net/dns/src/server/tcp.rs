//! Length-prefixed DNS-over-TCP server loop and connection framing.

use core::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll},
};
use std::{
  mem,
  net::{SocketAddr, TcpListener as StdTcpListener},
};

use dns_wire::decode_tcp_frame_len;
use hio_buf::{IoBufMutExt, LocalBuf, LocalBufMut, ReadRentExt, WriteRentExt};
use hio_exec::{Either, select, timeout};
use hio_net::{AcceptBackoff, LocalWakeSet, NetCore, WakeSlot};
use hio_sync::AbortToken;
use hio_tcp::{TcpListener, TcpStream};
use hio_trait::{ErrorKind, IoError, IoResult, NetStdDriver, TcpDriver};

use super::{DnsServer, DnsServerCfg, DnsZoneSpi, EDNS_UDP_MAX, ResponseCtx, build_response};
use crate::error::{DnsError, Result};

/// Maximum inbound DNS-over-TCP query frame size accepted per message.
const MAX_TCP_QUERY_LEN: usize = 4096;

/// Returns a `None` slot typed to match the backoff retry future.
#[cfg(feature = "tcp")]
const fn typed_none<A, F>(_: fn(A) -> F) -> Option<F> {
  None
}

/// Wraps one owned backoff and accept error into the retry future.
#[cfg(feature = "tcp")]
async fn retry_accept_for(backoff: (AcceptBackoff, IoError)) -> IoResult<()> {
  let (backoff, err) = backoff;
  backoff.retry(err).await
}

#[cfg(feature = "tcp")]
impl<D: TcpDriver, Z: DnsZoneSpi> DnsServer<D, Z> {
  /// Adopts a pre-bound standard TCP listener (such as a systemd port-53 descriptor).
  ///
  /// # Errors
  ///
  /// Propagates the backend adoption failure as [`DnsError::Io`].
  #[inline]
  pub fn from_std_tcp_listener(core: NetCore<D>, listener: StdTcpListener) -> Result<TcpListener<D>>
  where
    D: NetStdDriver,
  {
    TcpListener::from_std(core, listener).map_err(DnsError::from)
  }

  /// Serves length-prefixed DNS-over-TCP queries on `listener` until `stop` fires.
  ///
  /// Each accepted connection may pipeline multiple length-prefixed requests
  /// until EOF, `stop`, or `cfg.tcp_idle_timeout`. Transient accept errors
  /// back off through one [`AcceptBackoff`] so client RSTs or fd exhaustion do
  /// not terminate the listener.
  ///
  /// # Errors
  ///
  /// Propagates fatal accept or local socket errors as [`DnsError::Io`].
  pub async fn serve_tcp(
    listener: TcpListener<D>,
    zone: &Z,
    cfg: DnsServerCfg,
    stop: &AbortToken,
  ) -> Result<()> {
    drive_tcp_accept(
      listener,
      cfg.max_tcp_conns.max(1),
      stop,
      |stream, client| serve_tcp_conn(stream, client, zone, cfg, stop),
    )
    .await
  }
}

/// Per-connection slot pairing its wakeup guard before the pinned future so
/// dropping an entry disables wakers before releasing connection resources.
#[cfg(feature = "tcp")]
struct ConnSlot<F> {
  slot: WakeSlot,
  fut: Pin<Box<F>>,
}

/// Drives concrete monomorphized per-connection futures without `dyn Future`
/// dispatch while honouring `max_conns`, the accept backoff, and `stop`.
#[cfg(feature = "tcp")]
async fn drive_tcp_accept<D, F, C>(
  listener: TcpListener<D>,
  max_conns: usize,
  stop: &AbortToken,
  mut make_conn: C,
) -> Result<()>
where
  D: TcpDriver,
  F: Future<Output = Result<()>>,
  C: FnMut(TcpStream<D>, SocketAddr) -> F,
{
  let wake_set = LocalWakeSet::new();
  let mut slot_li: Vec<Option<ConnSlot<F>>> = Vec::new();
  let mut free_li: Vec<usize> = Vec::new();
  let mut ready_li: Vec<usize> = Vec::new();
  let mut active_cnt: usize = 0;
  let mut stop_fut = pin!(stop.aborted());
  let mut accept_slot = pin!(None);
  let mut retry_slot = pin!(typed_none(retry_accept_for));
  let accept_backoff = AcceptBackoff::new();
  let mut stopped = stop.is_aborted();
  if stopped {
    return Ok(());
  }

  poll_fn(|cx| {
    if !stopped && (stop.is_aborted() || stop_fut.as_mut().poll(cx).is_ready()) {
      stopped = true;
      accept_slot.set(None);
      retry_slot.set(None);
    }

    wake_set.arm_parent(cx.waker());
    wake_set.drain_ready(&mut ready_li);
    for &idx in &ready_li {
      let Some(entry) = slot_li.get_mut(idx).and_then(Option::as_mut) else {
        continue;
      };
      LocalWakeSet::prepare_poll(&entry.slot);
      let mut slot_cx = Context::from_waker(entry.slot.waker());
      if entry.fut.as_mut().poll(&mut slot_cx).is_ready() {
        slot_li[idx] = None;
        free_li.push(idx);
        active_cnt -= 1;
      }
    }
    if active_cnt == 0 && !slot_li.is_empty() {
      slot_li.clear();
      free_li.clear();
    }

    if !stopped {
      while active_cnt < max_conns {
        if let Some(retry_fut) = retry_slot.as_mut().as_pin_mut() {
          match retry_fut.poll(cx) {
            Poll::Ready(Ok(())) => retry_slot.set(None),
            Poll::Ready(Err(fatal)) => {
              retry_slot.set(None);
              return Poll::Ready(Err(DnsError::from(fatal)));
            }
            Poll::Pending => break,
          }
        }
        if accept_slot.as_ref().get_ref().is_none() {
          accept_slot.set(Some(listener.accept()));
        }
        let Some(accept_fut) = accept_slot.as_mut().as_pin_mut() else {
          break;
        };
        match accept_fut.poll(cx) {
          Poll::Ready(Ok((stream, client))) => {
            accept_slot.set(None);
            accept_backoff.reset();
            let slot_idx = match free_li.pop() {
              Some(idx) => idx,
              None => {
                let idx = slot_li.len();
                slot_li.push(None);
                idx
              }
            };
            let slot = wake_set.alloc_slot(slot_idx);
            let mut fut = Box::pin(make_conn(stream, client));
            let mut slot_cx = Context::from_waker(slot.waker());
            if fut.as_mut().poll(&mut slot_cx).is_pending() {
              slot_li[slot_idx] = Some(ConnSlot { slot, fut });
              active_cnt += 1;
            } else {
              drop(slot);
              free_li.push(slot_idx);
            }
          }
          Poll::Ready(Err(err)) => {
            accept_slot.set(None);
            retry_slot.set(Some(retry_accept_for((accept_backoff.clone(), err))));
          }
          Poll::Pending => break,
        }
      }
    }

    if stopped && active_cnt == 0 {
      return Poll::Ready(Ok(()));
    }
    Poll::Pending
  })
  .await
}

/// Processes pipelined DNS-over-TCP frames on one accepted connection.
#[cfg(feature = "tcp")]
async fn serve_tcp_conn<D: TcpDriver, Z: DnsZoneSpi>(
  mut stream: TcpStream<D>,
  client: SocketAddr,
  zone: &Z,
  cfg: DnsServerCfg,
  stop: &AbortToken,
) -> Result<()> {
  let mut rx_len = LocalBufMut::with_cap(2);
  let mut rx_body = LocalBufMut::with_cap(usize::from(EDNS_UDP_MAX));
  let mut tx_hdr = LocalBufMut::with_cap(2);
  let mut wire = Vec::with_capacity(usize::from(EDNS_UDP_MAX));
  loop {
    if stop.is_aborted() {
      return Ok(());
    }
    rx_len.clear();
    let read_len = timeout(
      cfg.tcp_idle_timeout,
      select(stop.aborted(), stream.read_exact(mem::take(&mut rx_len))),
    )
    .await;
    rx_len = match read_len {
      Err(_) | Ok(Either::Left(_)) => return Ok(()),
      Ok(Either::Right((Err(err), _))) if err.kind() == ErrorKind::UnexpectedEof => {
        return Ok(());
      }
      Ok(Either::Right((res, buf))) => {
        res?;
        buf
      }
    };
    let msg_len = match decode_tcp_frame_len(rx_len.as_slice()) {
      Ok(len) if len <= MAX_TCP_QUERY_LEN => len,
      _ => return Err(DnsError::MalformedPkt),
    };
    rx_body.clear();
    if rx_body.cap() < msg_len {
      rx_body.reserve(msg_len);
    }
    let Ok(body_view) = mem::take(&mut rx_body).try_slice_mut(0..msg_len) else {
      return Err(DnsError::MalformedPkt);
    };
    let read_body = timeout(
      cfg.tcp_idle_timeout,
      select(stop.aborted(), stream.read_exact(body_view)),
    )
    .await;
    rx_body = match read_body {
      Err(_) | Ok(Either::Left(_)) => return Ok(()),
      Ok(Either::Right((res, slice))) => {
        res?;
        slice.into_inner()
      }
    };
    let raw = &rx_body.as_slice()[..msg_len];
    let Some((resp, _)) = build_response(
      raw,
      client,
      true,
      ResponseCtx {
        zone,
        cfg,
        stop,
        rrl: None,
        now_ns: 0,
      },
    )
    .await
    else {
      continue;
    };
    if resp.encode_into(&mut wire).is_err() {
      continue;
    }
    let Ok(frame_len) = u16::try_from(wire.len()) else {
      continue;
    };
    if frame_len == 0 {
      continue;
    }
    tx_hdr.clear();
    tx_hdr.put_slice(&frame_len.to_be_bytes());
    let hdr = mem::take(&mut tx_hdr).freeze();
    let write_out = timeout(
      cfg.tcp_idle_timeout,
      select(
        stop.aborted(),
        stream.write_pair_all(hdr, mem::take(&mut wire)),
      ),
    )
    .await;
    let (res, back_hdr, back_wire) = match write_out {
      Err(_) | Ok(Either::Left(_)) => return Ok(()),
      Ok(Either::Right(tuple)) => tuple,
    };
    wire = back_wire;
    tx_hdr = match LocalBuf::try_into_mut(back_hdr) {
      Ok(buf) => buf,
      Err(_) => LocalBufMut::with_cap(2),
    };
    res?;
  }
}
