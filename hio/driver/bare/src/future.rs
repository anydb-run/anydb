//! Operation futures driven by the completion rings.
//!
//! Each future owns its slot lifecycle. A future dropped while the descriptor is
//! still in a driver queue releases the slot at once; one dropped after the board
//! took the descriptor leaves an orphan slot that keeps every buffer the device
//! may still touch alive until the completion arrives.
//!
//! [`BareFuture`] drives eager operations whose result is decoded or copied out
//! of the slot output buffer. [`BareBufFuture`] drives deferred transfer
//! operations that dismantle their caller buffer with [`IoBufMut::into_raw_mut`]
//! or [`IoBuf::into_raw`] before the address reaches the descriptor. The owner
//! token stays inside a guard, so no reference over the device's memory is ever
//! formed after submission and a cancellation transfers the guard intact.

#[cfg(any(feature = "fs", feature = "net", feature = "watch"))]
use alloc::boxed::Box;
#[cfg(feature = "fs")]
use core::marker::PhantomData;
use core::{
  any::Any,
  future::Future,
  marker::PhantomPinned,
  mem::replace,
  pin::Pin,
  task::{Context, Poll},
};

#[cfg(feature = "fs")]
use hio_trait::BufRawGuard;
#[cfg(feature = "fs")]
use hio_trait::{IoBuf, IoBufMut, SetLen};
use hio_trait::{IoError, IoResult};

#[cfg(feature = "fs")]
use crate::error::device_err;
use crate::{
  driver::{BareDriver, BareQueue, BareReq},
  error::BareError,
};

/// Completion that turns one kernel result into a decoded value.
pub(crate) struct DecodeKind<T> {
  /// Decoder of the completion result and flag words.
  decode: fn(i32, u32) -> IoResult<T>,
  /// Heap owner the descriptor points at, kept until the completion lands.
  payload: Option<Box<dyn Any>>,
}

/// Completion that copies a fixed-size result out of the slot buffer.
#[cfg(feature = "fs")]
pub(crate) struct OutKind<T: Copy> {
  /// Heap owner the descriptor points at, kept until the completion lands.
  payload: Option<Box<dyn Any>>,
  /// Result type read from the slot buffer.
  _out: PhantomData<T>,
}

/// Operation-specific half of one eager completion future.
pub(crate) trait BareKind {
  /// Value the future resolves to.
  type Output;

  /// Turns one landed completion into the future's value.
  fn finish(&mut self, driver: &BareDriver, key: u64, res: i32, flag: u32) -> Self::Output;

  /// Turns a submission failure into the future's value.
  fn fail(&mut self, err: IoError) -> Self::Output;

  /// Turns a slot the driver no longer knows into the future's value.
  fn stale(&mut self, key: u64) -> Self::Output;

  /// Payload handed to the orphan slot when the future is dropped in flight.
  fn cancel_payload(&mut self) -> Option<Box<dyn Any>>;
}

impl<T> BareKind for DecodeKind<T> {
  type Output = IoResult<T>;

  #[inline]
  fn finish(&mut self, _driver: &BareDriver, _key: u64, res: i32, flag: u32) -> IoResult<T> {
    // The completion proves the board no longer reads the payload.
    self.payload = None;
    (self.decode)(res, flag)
  }

  #[inline]
  fn fail(&mut self, err: IoError) -> IoResult<T> {
    self.payload = None;
    Err(err)
  }

  #[inline]
  fn stale(&mut self, key: u64) -> IoResult<T> {
    self.payload = None;
    Err(BareError::StaleKey(key).into())
  }

  #[inline]
  fn cancel_payload(&mut self) -> Option<Box<dyn Any>> {
    self.payload.take()
  }
}

#[cfg(feature = "fs")]
impl<T: Copy> BareKind for OutKind<T> {
  type Output = IoResult<T>;

  #[inline]
  fn finish(&mut self, driver: &BareDriver, key: u64, res: i32, _flag: u32) -> IoResult<T> {
    let out = if res < 0 {
      Err(device_err(res))
    } else {
      driver
        .read_out::<T>(key)
        .ok_or_else(|| BareError::StaleKey(key).into())
    };
    self.payload = None;
    out
  }

  #[inline]
  fn fail(&mut self, err: IoError) -> IoResult<T> {
    self.payload = None;
    Err(err)
  }

  #[inline]
  fn stale(&mut self, key: u64) -> IoResult<T> {
    self.payload = None;
    Err(BareError::StaleKey(key).into())
  }

  #[inline]
  fn cancel_payload(&mut self) -> Option<Box<dyn Any>> {
    self.payload.take()
  }
}

/// Progress of one eager completion future.
enum BareSlot {
  /// Entry handed to the ring; the slot will carry the completion.
  Submitted(u64),
  /// Submission failed before the entry reached the ring.
  Failed(IoError),
  /// Resolved.
  Done,
}

/// Future backed by one driver slot for an eager operation.
pub(crate) struct BareFuture<'a, K: BareKind> {
  /// Driver the operation is submitted to.
  driver: &'a BareDriver,
  /// Current progress.
  slot: BareSlot,
  /// Operation-specific completion and cancellation behavior.
  kind: K,
  /// Keeps the future from being moved after submission.
  _pin: PhantomPinned,
}

impl<'a, K: BareKind> BareFuture<'a, K> {
  /// Builds a future whose operation already reached the driver.
  #[inline]
  fn eager(driver: &'a BareDriver, queue: BareQueue, req: BareReq, kind: K) -> Self {
    let slot = match driver.submit(queue, req) {
      Ok(key) => BareSlot::Submitted(key),
      Err(err) => BareSlot::Failed(err),
    };
    Self {
      driver,
      slot,
      kind,
      _pin: PhantomPinned,
    }
  }
}

/// Future that turns one completion into a decoded value.
pub(crate) type BareDecodeFuture<'a, T> = BareFuture<'a, DecodeKind<T>>;

impl<'a, T> BareFuture<'a, DecodeKind<T>> {
  /// Submits one decoded operation and keeps `payload` alive while it runs.
  pub(crate) fn new(
    driver: &'a BareDriver,
    queue: BareQueue,
    req: BareReq,
    decode: fn(i32, u32) -> IoResult<T>,
    payload: Option<Box<dyn Any>>,
  ) -> Self {
    Self::eager(driver, queue, req, DecodeKind { decode, payload })
  }
}

/// Future that copies a fixed-size result out of the slot buffer.
#[cfg(feature = "fs")]
pub(crate) type BareOutFuture<'a, T> = BareFuture<'a, OutKind<T>>;

#[cfg(feature = "fs")]
impl<'a, T: Copy> BareFuture<'a, OutKind<T>> {
  /// Submits one fixed-size output operation and keeps `payload` alive.
  pub(crate) fn new(
    driver: &'a BareDriver,
    queue: BareQueue,
    req: BareReq,
    payload: Option<Box<dyn Any>>,
  ) -> Self {
    Self::eager(
      driver,
      queue,
      req,
      OutKind {
        payload,
        _out: PhantomData,
      },
    )
  }
}

impl<K: BareKind> Future for BareFuture<'_, K> {
  type Output = K::Output;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `self` never moves pinned fields after submission.
    let this = unsafe { self.get_unchecked_mut() };
    let key = match replace(&mut this.slot, BareSlot::Done) {
      BareSlot::Failed(err) => return Poll::Ready(this.kind.fail(err)),
      BareSlot::Submitted(key) => key,
      // A completed future already consumed its slot outcome; stay safely pending.
      BareSlot::Done => return Poll::Pending,
    };
    let (poll, displaced) = this.driver.poll_slot(key, cx.waker());
    // The slot borrow ended with the call above; the displaced waker may
    // re-enter this driver, so it only drops once the table is free again.
    drop(displaced);
    match poll {
      Poll::Pending => {
        this.slot = BareSlot::Submitted(key);
        Poll::Pending
      }
      Poll::Ready(Some((res, flag))) => {
        let out = this.kind.finish(this.driver, key, res, flag);
        this.driver.release_slot(key);
        Poll::Ready(out)
      }
      Poll::Ready(None) => Poll::Ready(this.kind.stale(key)),
    }
  }
}

impl<K: BareKind> Drop for BareFuture<'_, K> {
  fn drop(&mut self) {
    let BareSlot::Submitted(key) = replace(&mut self.slot, BareSlot::Done) else {
      return;
    };
    let kind = &mut self.kind;
    self.driver.cancel_slot(key, move || kind.cancel_payload());
  }
}

/// Direction-specific decomposition and completion for [`BareBufFuture`].
#[cfg(feature = "fs")]
pub(crate) trait BareBufDir<B: IoBuf> {
  /// Decomposes `buf` into its raw token, device address and byte capacity/length.
  fn into_raw(buf: B) -> (B::Raw, u64, usize);

  /// Updates `buf` from completion result `res` and returns the transferred length.
  fn finish(buf: &mut B, res: i32) -> IoResult<usize>;
}

/// Read direction for [`BareBufFuture`].
#[cfg(feature = "fs")]
pub(crate) struct ReadDir;

#[cfg(feature = "fs")]
impl<B: IoBufMut> BareBufDir<B> for ReadDir {
  #[inline]
  fn into_raw(buf: B) -> (B::Raw, u64, usize) {
    let (raw, head, cap) = buf.into_raw_mut();
    (raw, head as u64, cap)
  }

  #[inline]
  fn finish(buf: &mut B, res: i32) -> IoResult<usize> {
    if res < 0 {
      return Err(device_err(res));
    }
    let len = res as usize;
    // SAFETY: the device contract guarantees a successful read completion
    // writes and reports no more than the descriptor's registered `len` (equal
    // to `buf_cap`), so every byte below `len` is initialized.
    unsafe { SetLen::set_len(buf, len) };
    Ok(len)
  }
}

/// Write direction for [`BareBufFuture`].
#[cfg(feature = "fs")]
pub(crate) struct WriteDir;

#[cfg(feature = "fs")]
impl<B: IoBuf> BareBufDir<B> for WriteDir {
  #[inline]
  fn into_raw(buf: B) -> (B::Raw, u64, usize) {
    let (raw, head, len) = buf.into_raw();
    (raw, head as u64, len)
  }

  #[inline]
  fn finish(_buf: &mut B, res: i32) -> IoResult<usize> {
    if res < 0 {
      Err(device_err(res))
    } else {
      Ok(res as usize)
    }
  }
}

/// Progress of one deferred buffer transfer future.
#[cfg(feature = "fs")]
enum BareBufSlot<B: IoBuf> {
  /// Buffer still owned intact, before submission.
  Init { req: BareReq, buf: B },
  /// Entry handed to the ring; the guard owns the dismantled buffer until completion.
  Submitted { key: u64, guard: BufRawGuard<B> },
  /// Resolved and buffer returned to the caller.
  Done,
}

/// Future that reads or writes a caller buffer on the block ring.
#[cfg(feature = "fs")]
pub(crate) struct BareBufFuture<'a, B: IoBuf + 'static, D: BareBufDir<B>> {
  /// Driver the operation is submitted to.
  driver: &'a BareDriver,
  /// Current progress and buffer ownership.
  slot: BareBufSlot<B>,
  /// Direction marker.
  _dir: PhantomData<D>,
  /// Keeps the future from being moved after a buffer address is registered.
  _pin: PhantomPinned,
}

/// Future that reads into a caller buffer.
#[cfg(feature = "fs")]
pub(crate) type BareReadFuture<'a, B> = BareBufFuture<'a, B, ReadDir>;

/// Future that writes a caller buffer.
#[cfg(feature = "fs")]
pub(crate) type BareWriteFuture<'a, B> = BareBufFuture<'a, B, WriteDir>;

#[cfg(feature = "fs")]
impl<'a, B: IoBuf + 'static, D: BareBufDir<B>> BareBufFuture<'a, B, D> {
  /// Builds a transfer that submits on its first poll.
  pub(crate) fn new(driver: &'a BareDriver, req: BareReq, buf: B) -> Self {
    Self {
      driver,
      slot: BareBufSlot::Init { req, buf },
      _dir: PhantomData,
      _pin: PhantomPinned,
    }
  }
}

#[cfg(feature = "fs")]
impl<B: IoBuf + 'static, D: BareBufDir<B>> Future for BareBufFuture<'_, B, D> {
  type Output = (IoResult<usize>, B);

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: the buffer is dismantled only before the address reaches the
    // descriptor, and every later poll touches the owner token instead of the
    // allocation, so no pinned field moves after submission.
    let this = unsafe { self.get_unchecked_mut() };
    let (key, guard) = match replace(&mut this.slot, BareBufSlot::Done) {
      BareBufSlot::Init { mut req, buf } => {
        let (raw, addr, byte_len) = D::into_raw(buf);
        // SAFETY: `raw` is the token of the matching decomposition above and is un-restored.
        let guard = unsafe { BufRawGuard::<B>::new(raw) };
        let Ok(len) = u32::try_from(byte_len) else {
          // SAFETY: `guard` owns the token from the split call above and this is its only restore.
          let buf = unsafe { guard.into_buf() };
          return Poll::Ready((Err(IoError::from(BareError::FieldOverflow)), buf));
        };
        req.addr = addr;
        req.len = len;
        match this.driver.submit(BareQueue::Blk, req) {
          Ok(key) => (key, guard),
          Err(err) => {
            // SAFETY: the token was never restored and the driver rejected the descriptor.
            let buf = unsafe { guard.into_buf() };
            return Poll::Ready((Err(err), buf));
          }
        }
      }
      BareBufSlot::Submitted { key, guard } => (key, guard),
      // A completed future already returned its caller buffer `B`; stay safely pending.
      BareBufSlot::Done => return Poll::Pending,
    };
    let (poll, displaced) = this.driver.poll_slot(key, cx.waker());
    drop(displaced);
    match poll {
      Poll::Pending => {
        this.slot = BareBufSlot::Submitted { key, guard };
        Poll::Pending
      }
      Poll::Ready(Some((res, _flag))) => {
        // SAFETY: the completion proves the device finished with the token, and
        // `guard` owns its only un-restored copy.
        let mut buf = unsafe { guard.into_buf() };
        let out = D::finish(&mut buf, res);
        this.driver.release_slot(key);
        Poll::Ready((out, buf))
      }
      Poll::Ready(None) => {
        // SAFETY: `guard` owns the only un-restored token of this buffer.
        let buf = unsafe { guard.into_buf() };
        Poll::Ready((Err(BareError::StaleKey(key).into()), buf))
      }
    }
  }
}

#[cfg(feature = "fs")]
impl<B: IoBuf + 'static, D: BareBufDir<B>> Drop for BareBufFuture<'_, B, D> {
  fn drop(&mut self) {
    let BareBufSlot::Submitted { key, guard } = replace(&mut self.slot, BareBufSlot::Done) else {
      return;
    };
    // Box the owner token lazily only when the slot already left the driver queue.
    let mut slot = Some(guard);
    self.driver.cancel_slot(key, move || {
      slot.take().map(|guard| Box::new(guard) as Box<dyn Any>)
    });
  }
}
