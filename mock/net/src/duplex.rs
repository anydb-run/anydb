//! Bounded in-memory duplex stream pair with half-close EOF and abort injection.

use std::{
  cell::RefCell,
  collections::VecDeque,
  future::{Future, poll_fn},
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_spi_net::{NetErr, NetResult};
use hio_sync::AbortToken;

struct PipeHalf {
  buf: VecDeque<u8>,
  cap: usize,
  closed: bool,
  read_waker: Option<Waker>,
  write_waker: Option<Waker>,
}

impl PipeHalf {
  fn new(cap: usize) -> Self {
    let bounded_cap = cap.max(1);
    Self {
      buf: VecDeque::with_capacity(bounded_cap),
      cap: bounded_cap,
      closed: false,
      read_waker: None,
      write_waker: None,
    }
  }
}

/// One endpoint of a deterministic in-memory full-duplex byte stream.
pub struct MemDuplexConn {
  rx: Rc<RefCell<PipeHalf>>,
  tx: Rc<RefCell<PipeHalf>>,
  abort: AbortToken,
}

/// Creates a connected pair of [`MemDuplexConn`] sharing one `abort` token.
pub fn mem_duplex_pair(buf_cap: usize, abort: AbortToken) -> (MemDuplexConn, MemDuplexConn) {
  mem_duplex_pair_with_abort(buf_cap, abort.clone(), abort)
}

/// Creates a connected pair of [`MemDuplexConn`] with distinct abort tokens.
pub fn mem_duplex_pair_with_abort(
  buf_cap: usize,
  left_abort: AbortToken,
  right_abort: AbortToken,
) -> (MemDuplexConn, MemDuplexConn) {
  let left_to_right = Rc::new(RefCell::new(PipeHalf::new(buf_cap)));
  let right_to_left = Rc::new(RefCell::new(PipeHalf::new(buf_cap)));
  let left = MemDuplexConn {
    rx: Rc::clone(&right_to_left),
    tx: Rc::clone(&left_to_right),
    abort: left_abort,
  };
  let right = MemDuplexConn {
    rx: left_to_right,
    tx: right_to_left,
    abort: right_abort,
  };
  (left, right)
}

impl MemDuplexConn {
  /// Returns the number of unread bytes currently buffered in the inbound direction.
  pub fn buffered_rx_len(&self) -> usize {
    self.rx.borrow().buf.len()
  }

  /// Returns `true` if the local write direction has been shut down.
  pub fn is_tx_closed(&self) -> bool {
    self.tx.borrow().closed
  }

  /// Returns `true` if the peer write direction has been shut down.
  pub fn is_rx_closed(&self) -> bool {
    self.rx.borrow().closed
  }

  async fn write_chunk(&self, data: &[u8]) -> NetResult<usize> {
    wait_with_abort(&self.abort, |cx| {
      let mut tx = self.tx.borrow_mut();
      if tx.closed {
        return Poll::Ready(Err(NetErr::Closed));
      }
      let avail = tx.cap.saturating_sub(tx.buf.len());
      if avail == 0 {
        tx.write_waker = Some(cx.waker().clone());
        return Poll::Pending;
      }
      let take = data.len().min(avail);
      tx.buf.extend(&data[..take]);
      let reader = tx.read_waker.take();
      drop(tx);
      if let Some(waker) = reader {
        waker.wake();
      }
      Poll::Ready(Ok(take))
    })
    .await
  }
  /// Reads available bytes into `dst`, returning `0` on clean EOF.
  pub async fn read_into(&mut self, dst: &mut [u8]) -> NetResult<usize> {
    if self.abort.is_aborted() {
      return Err(NetErr::Aborted);
    }
    if dst.is_empty() {
      return Ok(0);
    }
    wait_with_abort(&self.abort, |cx| {
      let mut rx = self.rx.borrow_mut();
      if !rx.buf.is_empty() {
        let take = dst.len().min(rx.buf.len());
        let (front, back) = rx.buf.as_slices();
        let first_len = take.min(front.len());
        dst[..first_len].copy_from_slice(&front[..first_len]);
        let rem_len = take - first_len;
        if rem_len > 0 {
          dst[first_len..take].copy_from_slice(&back[..rem_len]);
        }
        rx.buf.drain(..take);
        let writer = rx.write_waker.take();
        drop(rx);
        if let Some(waker) = writer {
          waker.wake();
        }
        return Poll::Ready(Ok(take));
      }
      if rx.closed {
        return Poll::Ready(Ok(0));
      }
      rx.read_waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
  }

  /// Writes the entire `src` slice to the stream.
  pub async fn write_all(&mut self, src: &[u8]) -> NetResult<()> {
    if self.abort.is_aborted() {
      return Err(NetErr::Aborted);
    }
    if src.is_empty() {
      return if self.tx.borrow().closed {
        Err(NetErr::Closed)
      } else {
        Ok(())
      };
    }
    let mut offset = 0_usize;
    while offset < src.len() {
      let written = self.write_chunk(&src[offset..]).await?;
      offset += written;
    }
    Ok(())
  }

  /// Flushes any buffered outbound bytes to the peer.
  pub async fn flush(&mut self) -> NetResult<()> {
    if self.abort.is_aborted() {
      return Err(NetErr::Aborted);
    }
    if self.tx.borrow().closed {
      return Err(NetErr::Closed);
    }
    Ok(())
  }

  fn close_write(&self) -> Option<Waker> {
    let mut tx = self.tx.borrow_mut();
    tx.closed = true;
    tx.read_waker.take()
  }

  /// Half-closes the outbound write direction so the peer observes EOF.
  pub async fn shutdown(&mut self) -> NetResult<()> {
    if let Some(reader) = self.close_write() {
      reader.wake();
    }
    if self.abort.is_aborted() {
      return Err(NetErr::Aborted);
    }
    Ok(())
  }
}

impl Drop for MemDuplexConn {
  fn drop(&mut self) {
    // Publish both closed directions before waking either side.
    let reader = self.close_write();
    let writer = {
      let mut rx = self.rx.borrow_mut();
      rx.closed = true;
      rx.write_waker.take()
    };
    if let Some(reader) = reader {
      reader.wake();
    }
    if let Some(writer) = writer {
      writer.wake();
    }
  }
}

async fn wait_with_abort<T>(
  abort: &AbortToken,
  mut op: impl FnMut(&mut Context<'_>) -> Poll<NetResult<T>>,
) -> NetResult<T> {
  if abort.is_aborted() {
    return Err(NetErr::Aborted);
  }
  let mut abort_fut = pin!(abort.aborted());
  poll_fn(|cx| {
    if abort.is_aborted() || abort_fut.as_mut().poll(cx).is_ready() {
      return Poll::Ready(Err(NetErr::Aborted));
    }
    op(cx)
  })
  .await
}
