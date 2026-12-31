//! Operation futures of the chaos driver.

use std::{
  future::Future,
  marker::PhantomData,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use hio_slab::SlotKey;
use hio_trait::{
  BatchMutRawGuard, BatchRawGuard, BufRawGuard, BufResult, IoBuf, IoBufMut, IoResult,
  IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut, UdpBatch, UdpBatchMut, UdpPktMeta,
  VecMutRawGuard, VecRawGuard, check_udp_batch_cap,
};

use super::*;
use crate::net;

/// Shared polling and drop state of one operation future.
struct FutCore<'a> {
  driver: &'a MockDriver,
  key: SlotKey,
  done: bool,
}

impl<'a> FutCore<'a> {
  fn new(driver: &'a MockDriver, key: SlotKey) -> Self {
    Self {
      driver,
      key,
      done: false,
    }
  }

  fn poll_done(&mut self, cx: &mut Context<'_>) -> Poll<SideResult> {
    let (poll, displaced) = self
      .driver
      .inner
      .borrow_mut()
      .poll_out(self.key, cx.waker());
    // The borrow ends with the statement above; a displaced waker may re-enter
    // this driver, so it only drops once the cell is free again.
    drop(displaced);
    if poll.is_ready() {
      self.done = true;
    }
    poll
  }
}

/// Narrows a completion to the byte count of a read or write.
fn byte_cnt(done: SideResult) -> IoResult<usize> {
  match done {
    Ok(OpDone::Len(len)) => Ok(len),
    Ok(_) => Err(invalid_data()),
    Err(err) => Err(err),
  }
}

/// Narrows a completion to one datagram metadata record.
fn recv_meta(done: SideResult) -> IoResult<UdpPktMeta> {
  match done {
    Ok(OpDone::RecvFrom(meta)) => Ok(meta),
    Ok(_) => Err(invalid_data()),
    Err(err) => Err(err),
  }
}

/// Narrows a completion to the metadata of a received datagram batch.
fn batch_meta(done: SideResult) -> IoResult<Vec<UdpPktMeta>> {
  match done {
    Ok(OpDone::Batch(meta_li)) => Ok(meta_li),
    Ok(_) => Err(invalid_data()),
    Err(err) => Err(err),
  }
}

/// Ownership and completion shape of one operation future.
///
/// A kind names how the future holds its owner while the operation is in
/// flight, how an abandoned token is released, and what a completion returns.
pub(crate) trait OpKind {
  /// Value the future holds while the operation is in flight.
  type Token;
  /// Owner rebuilt from the token when the operation ends.
  type Owned;
  /// Guard that releases an abandoned token.
  type Guard: 'static;
  /// Value the future resolves to.
  type Output;

  /// Rebuilds the owner from the token it was decomposed into.
  fn restore(token: Self::Token) -> Self::Owned;

  /// Wraps the token so an abandoned future still releases its allocation.
  fn guard(token: Self::Token) -> Self::Guard;

  /// Applies the completion payload and returns the future output.
  fn complete(&mut self, owned: Self::Owned, done: SideResult) -> Self::Output;
}

/// Future of one operation that owns its buffer between submission and completion.
pub(crate) struct MockBufFuture<'a, K: OpKind> {
  core: FutCore<'a>,
  token: Option<K::Token>,
  kind: K,
}

impl<'a, K: OpKind> MockBufFuture<'a, K> {
  fn new(driver: &'a MockDriver, key: SlotKey, token: K::Token, kind: K) -> Self {
    Self {
      core: FutCore::new(driver, key),
      token: Some(token),
      kind,
    }
  }
}

impl<K: OpKind> Unpin for MockBufFuture<'_, K> {}

impl<K: OpKind> Future for MockBufFuture<'_, K> {
  type Output = K::Output;

  /// Polls this mock I/O operation to completion.
  ///
  /// # Panics
  ///
  /// Panics if polled again after returning [`Poll::Ready`].
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let done = match this.core.poll_done(cx) {
      Poll::Pending => return Poll::Pending,
      Poll::Ready(done) => done,
    };
    let token = this.token.take().expect(TXT_POLLED_TWICE);
    Poll::Ready(this.kind.complete(K::restore(token), done))
  }
}

impl<K: OpKind> Drop for MockBufFuture<'_, K> {
  fn drop(&mut self) {
    if self.core.done {
      return;
    }
    let Some(token) = self.token.take() else {
      return;
    };
    let mut wake_li = Vec::new();
    let inner = &self.core.driver.inner;
    let (stale, displaced) =
      inner
        .borrow_mut()
        .abandon(self.core.key, K::guard(token), &mut wake_li);
    // Both destructors run after the driver borrow ends: releasing the buffer
    // may touch user state, and a waker destructor may re-enter the driver.
    drop(stale);
    drop(displaced);
    wake_all(wake_li);
  }
}

/// Generates one zero-sized split-buffer kind and its token handling.
///
/// Every kind differs only in the buffer trait it splits, the restore guard it
/// uses and what a completion returns, so those three points are parameters
/// and the completion body is written once per operation.
macro_rules! raw_kind {
  (
    $(#[$meta:meta])*
    $name:ident<$buf:ident: $bound:ident>,
    from = $from:ident,
    guard = $guard:ident,
    output = $output:ty,
    complete = |$owned:ident, $done:ident| $complete:block
  ) => {
    $(#[$meta])*
    pub(crate) struct $name<$buf: $bound>(PhantomData<$buf>);

    impl<$buf: $bound> OpKind for $name<$buf> {
      type Token = $buf::Raw;
      type Owned = $buf;
      type Guard = $guard<$buf>;
      type Output = $output;

      fn restore(raw: Self::Token) -> $buf {
        // SAFETY: `raw` came from one split call on this buffer and is restored once.
        unsafe { $buf::$from(raw) }
      }

      fn guard(raw: Self::Token) -> Self::Guard {
        // SAFETY: `raw` is the un-restored token owned by this dropped future.
        unsafe { $guard::new(raw) }
      }

      fn complete(&mut self, $owned: $buf, $done: SideResult) -> Self::Output {
        $complete
      }
    }
  };
}

/// Operation that owns no split buffer.
pub(crate) struct PlainKind<B>(PhantomData<B>);

impl<B: 'static> OpKind for PlainKind<B> {
  type Token = B;
  type Owned = B;
  type Guard = B;
  type Output = SideResult;

  fn restore(token: B) -> B {
    token
  }

  fn guard(token: B) -> B {
    token
  }

  fn complete(&mut self, _owned: B, done: SideResult) -> SideResult {
    done
  }
}

raw_kind! {
  /// Read that advances the visible length of a writable buffer.
  ReadKind<B: IoBufMut>,
  from = from_raw,
  guard = BufRawGuard,
  output = BufResult<usize, B>,
  complete = |owned, done| {
    let mut buf = owned;
    match byte_cnt(done) {
      Ok(len) => {
        // SAFETY: the completion initialized `len` bytes inside the capacity.
        unsafe { SetLen::set_len(&mut buf, len) };
        (Ok(len), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

raw_kind! {
  /// Write that hands a readable buffer back unchanged.
  WriteKind<B: IoBuf>,
  from = from_raw,
  guard = BufRawGuard,
  output = BufResult<usize, B>,
  complete = |owned, done| {
    match byte_cnt(done) {
      Ok(len) => (Ok(len), owned),
      Err(err) => (Err(err), owned),
    }
  }
}

raw_kind! {
  /// Datagram receive that reports the packet metadata.
  RecvFromKind<B: IoBufMut>,
  from = from_raw,
  guard = BufRawGuard,
  output = BufResult<UdpPktMeta, B>,
  complete = |owned, done| {
    let mut buf = owned;
    match recv_meta(done) {
      Ok(meta) => {
        // SAFETY: the completion initialized `meta.len` bytes inside the capacity.
        unsafe { SetLen::set_len(&mut buf, meta.len) };
        (Ok(meta), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

raw_kind! {
  /// Scatter/gather read.
  VecReadKind<B: IoVecBufMut>,
  from = from_raw,
  guard = VecMutRawGuard,
  output = BufResult<usize, B>,
  complete = |owned, done| {
    let mut buf = owned;
    match byte_cnt(done) {
      Ok(len) => {
        // SAFETY: the completion filled `len` bytes across the elements and never
        // exceeded their summed capacity.
        unsafe { buf.set_vec_len(len) };
        (Ok(len), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

raw_kind! {
  /// Scatter/gather write.
  VecWriteKind<B: IoVecBuf>,
  from = from_raw,
  guard = VecRawGuard,
  output = BufResult<usize, B>,
  complete = |owned, done| {
    match byte_cnt(done) {
      Ok(len) => (Ok(len), owned),
      Err(err) => (Err(err), owned),
    }
  }
}

raw_kind! {
  /// Batched datagram receive.
  BatchReadKind<B: UdpBatchMut>,
  from = from_raw_mut_batch,
  guard = BatchMutRawGuard,
  output = BufResult<usize, B>,
  complete = |owned, done| {
    let mut buf = owned;
    match batch_meta(done) {
      Ok(meta_li) => {
        let cnt = meta_li.len();
        // SAFETY: one metadata entry per datagram was written, every reported length
        // fits its slot and the bytes below it are initialized.
        unsafe { buf.set_batch_len(&meta_li) };
        (Ok(cnt), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

raw_kind! {
  /// Batched datagram send.
  BatchWriteKind<B: UdpBatch>,
  from = from_raw_batch,
  guard = BatchRawGuard,
  output = BufResult<usize, B>,
  complete = |owned, done| {
    match byte_cnt(done) {
      Ok(len) => (Ok(len), owned),
      Err(err) => (Err(err), owned),
    }
  }
}

raw_kind! {
  /// Scatter/gather datagram receive returning the byte count and peer address.
  VecRecvFromKind<B: IoVecBufMut>,
  from = from_raw,
  guard = VecMutRawGuard,
  output = BufResult<(usize, SocketAddr), B>,
  complete = |owned, done| {
    let mut buf = owned;
    match recv_meta(done) {
      Ok(meta) => {
        // SAFETY: the completion filled `meta.len` bytes within the summed capacity.
        unsafe { buf.set_vec_len(meta.len) };
        (Ok((meta.len, meta.addr)), buf)
      }
      Err(err) => (Err(err), buf),
    }
  }
}

raw_kind! {
  /// Receive into a pooled buffer, returning only the buffer.
  ManagedKind<B: IoBufMut>,
  from = from_raw,
  guard = BufRawGuard,
  output = IoResult<B>,
  complete = |owned, done| {
    let mut buf = owned;
    match byte_cnt(done) {
      Ok(len) => {
        // SAFETY: the completion initialized `len` bytes inside the capacity.
        unsafe { SetLen::set_len(&mut buf, len) };
        Ok(buf)
      }
      Err(err) => Err(err),
    }
  }
}

/// Handle-passing UDS receive appending the received handles into `out_handle_li`.
pub(crate) struct PassRecvKind<'a, B: IoBufMut> {
  out_handle_li: &'a mut Vec<u64>,
  _buf: PhantomData<B>,
}

impl<'a, B: IoBufMut> PassRecvKind<'a, B> {
  fn new(out_handle_li: &'a mut Vec<u64>) -> Self {
    Self {
      out_handle_li,
      _buf: PhantomData,
    }
  }
}

impl<B: IoBufMut> OpKind for PassRecvKind<'_, B> {
  type Token = B::Raw;
  type Owned = B;
  type Guard = BufRawGuard<B>;
  type Output = BufResult<usize, B>;

  fn restore(raw: B::Raw) -> B {
    // SAFETY: `raw` came from one `IoBufMut::into_raw_mut` call and is restored once.
    unsafe { B::from_raw(raw) }
  }

  fn guard(raw: B::Raw) -> BufRawGuard<B> {
    // SAFETY: `raw` is the un-restored token owned by this dropped future.
    unsafe { BufRawGuard::new(raw) }
  }

  fn complete(&mut self, mut buf: B, done: SideResult) -> BufResult<usize, B> {
    match done {
      Ok(OpDone::Pass(len, handle_li)) => {
        // SAFETY: `len` payload bytes were copied within buffer capacity.
        unsafe { SetLen::set_len(&mut buf, len) };
        self.out_handle_li.extend(handle_li);
        (Ok(len), buf)
      }
      Ok(_) => (Err(invalid_data()), buf),
      Err(err) => (Err(err), buf),
    }
  }
}

/// Wake every future that the completed step left ready.
pub(crate) fn wake_all(waker_li: Vec<Waker>) {
  for waker in waker_li {
    waker.wake();
  }
}

/// One signal await that drops the waker it registered when it is cancelled.
pub(super) struct SignalWait<'a> {
  driver: &'a MockDriver,
  sig: &'a MockSignal,
  /// Waker registered by the last poll, compared again on drop.
  waker: Option<Waker>,
}

impl<'a> SignalWait<'a> {
  pub(super) fn new(driver: &'a MockDriver, sig: &'a MockSignal) -> Self {
    Self {
      driver,
      sig,
      waker: None,
    }
  }
}

impl Future for SignalWait<'_> {
  type Output = IoResult<SignalKind>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let (poll, stale) = this.driver.poll_signal_next(this.sig, cx.waker());
    if poll.is_ready() {
      // A finished await leaves nothing for `drop` to clear.
      this.waker = None;
    } else if !this
      .waker
      .as_ref()
      .is_some_and(|own| own.will_wake(cx.waker()))
    {
      this.waker = Some(cx.waker().clone());
    }
    // Dropped outside the shared state borrow, like every other waker here.
    drop(stale);
    poll
  }
}

impl Drop for SignalWait<'_> {
  fn drop(&mut self) {
    let Some(own) = self.waker.take() else {
      return;
    };
    self.driver.clear_signal_waker(self.sig, &own);
  }
}

impl MockDriver {
  /// Creates a bufferless operation future carrying a transfer length.
  pub(super) fn future_bare(&self, data: OpData, len: usize) -> MockBufFuture<'_, PlainKind<()>> {
    let key = self.submit_op(data, ptr::null_mut(), len);
    MockBufFuture::new(self, key, (), PlainKind(PhantomData))
  }

  /// Creates a bufferless operation future.
  pub(crate) fn future_plain(&self, data: OpData) -> MockBufFuture<'_, PlainKind<()>> {
    self.future_bare(data, 0)
  }

  /// Creates a read future over `buf`.
  pub(crate) fn future_read<B: IoBufMut>(
    &self,
    data: OpData,
    buf: B,
  ) -> MockBufFuture<'_, ReadKind<B>> {
    let (raw, ptr, len) = buf.into_raw_mut();
    let key = self.submit_op(data, ptr, len);
    MockBufFuture::new(self, key, raw, ReadKind(PhantomData))
  }

  /// Creates a write future over `buf`.
  pub(crate) fn future_write<B: IoBuf>(
    &self,
    data: OpData,
    buf: B,
  ) -> MockBufFuture<'_, WriteKind<B>> {
    let (raw, ptr, len) = buf.into_raw();
    let key = self.submit_op(data, ptr.cast_mut(), len);
    MockBufFuture::new(self, key, raw, WriteKind(PhantomData))
  }

  /// Creates a datagram receive future over `buf` reporting the packet metadata.
  pub(super) fn future_recv_from<B: IoBufMut>(
    &self,
    data: OpData,
    buf: B,
  ) -> MockBufFuture<'_, RecvFromKind<B>> {
    let (raw, ptr, len) = buf.into_raw_mut();
    let key = self.submit_op(data, ptr, len);
    MockBufFuture::new(self, key, raw, RecvFromKind(PhantomData))
  }

  /// Creates a scatter/gather read future over `buf` with custom [`OpData`].
  pub(crate) fn future_vec_read_with<B: IoVecBufMut>(
    &self,
    buf: B,
    mk: impl FnOnce(Vec<IoSliceMutRaw>) -> OpData,
  ) -> MockBufFuture<'_, VecReadKind<B>> {
    let mut slice_li = vec![IoSliceMutRaw::EMPTY; buf.vec_len()];
    let (raw, wrote) = buf.into_raw_mut_vec(&mut slice_li);
    slice_li.truncate(wrote);
    let cap = slice_li
      .iter()
      .fold(0usize, |acc, entry| acc.saturating_add(entry.len));
    let key = self.submit_op(mk(slice_li), ptr::null_mut(), cap);
    MockBufFuture::new(self, key, raw, VecReadKind(PhantomData))
  }

  /// Creates a scatter/gather write future over `buf` with custom [`OpData`].
  pub(crate) fn future_vec_write_with<B: IoVecBuf>(
    &self,
    buf: B,
    mk: impl FnOnce(Vec<IoSliceRaw>) -> OpData,
  ) -> MockBufFuture<'_, VecWriteKind<B>> {
    let total = buf.total_len();
    let mut slice_li = vec![IoSliceRaw::EMPTY; buf.vec_len()];
    let (raw, wrote) = buf.into_raw_vec(&mut slice_li);
    slice_li.truncate(wrote);
    let key = self.submit_op(mk(slice_li), ptr::null_mut(), total);
    MockBufFuture::new(self, key, raw, VecWriteKind(PhantomData))
  }

  /// Creates a scatter/gather datagram receive future returning `(len, peer_addr)`.
  pub(crate) fn future_vec_recv_from<B: IoVecBufMut>(
    &self,
    buf: B,
    mk: impl FnOnce(Vec<IoSliceMutRaw>) -> OpData,
  ) -> MockBufFuture<'_, VecRecvFromKind<B>> {
    let mut slice_li = vec![IoSliceMutRaw::EMPTY; buf.vec_len()];
    let (raw, wrote) = buf.into_raw_mut_vec(&mut slice_li);
    slice_li.truncate(wrote);
    let cap = slice_li
      .iter()
      .fold(0usize, |acc, entry| acc.saturating_add(entry.len));
    let key = self.submit_op(mk(slice_li), ptr::null_mut(), cap);
    MockBufFuture::new(self, key, raw, VecRecvFromKind(PhantomData))
  }

  /// Creates a scatter/gather read future over `buf`.
  pub(super) fn future_vec_read<B: IoVecBufMut>(
    &self,
    ep_id: u64,
    buf: B,
  ) -> MockBufFuture<'_, VecReadKind<B>> {
    self.future_vec_read_with(buf, |slice_li| OpData::RecvVec { ep_id, slice_li })
  }

  /// Creates a scatter/gather write future over `buf`.
  pub(super) fn future_vec_write<B: IoVecBuf>(
    &self,
    ep_id: u64,
    buf: B,
  ) -> MockBufFuture<'_, VecWriteKind<B>> {
    self.future_vec_write_with(buf, |slice_li| OpData::SendVec { ep_id, slice_li })
  }

  /// Creates a batched datagram receive future over `batch`.
  pub(super) async fn future_batch_read<B: UdpBatchMut>(
    &self,
    ep_id: u64,
    batch: B,
  ) -> BufResult<usize, B> {
    let mut slice_li = vec![IoSliceMutRaw::EMPTY; batch.batch_len()];
    let (raw, wrote) = batch.into_raw_mut_batch(&mut slice_li);
    slice_li.truncate(wrote);
    // One empty slot would consume a datagram without delivering it, so the
    // whole batch is refused before the operation is queued.
    if let Err(err) = check_udp_batch_cap(slice_li.iter().map(|slot| slot.len)) {
      // SAFETY: `raw` came from the decomposition just above and is restored
      // exactly once here.
      let batch = unsafe { B::from_raw_mut_batch(raw) };
      return (Err(err), batch);
    }
    let key = self.submit_op(OpData::UdpRecvBatch { ep_id, slice_li }, ptr::null_mut(), 0);
    MockBufFuture::new(self, key, raw, BatchReadKind(PhantomData)).await
  }

  /// Creates a batched datagram send future over `batch`.
  pub(super) fn future_batch_write<B: UdpBatch>(
    &self,
    ep_id: u64,
    batch: B,
  ) -> MockBufFuture<'_, BatchWriteKind<B>> {
    let len = batch.batch_len();
    let mut slice_li = vec![IoSliceRaw::EMPTY; len];
    let mut addr_li = vec![net::dummy_addr(); len];
    let (raw, wrote) = batch.into_raw_batch(&mut slice_li, &mut addr_li);
    slice_li.truncate(wrote);
    addr_li.truncate(wrote);
    let key = self.submit_op(
      OpData::UdpSendBatch {
        ep_id,
        slice_li,
        addr_li,
      },
      ptr::null_mut(),
      0,
    );
    MockBufFuture::new(self, key, raw, BatchWriteKind(PhantomData))
  }

  /// Creates a receive future that appends passed handles into `out_handle_li`.
  pub(crate) fn future_pass_recv<'a, 'b, B: IoBufMut>(
    &'a self,
    data: OpData,
    buf: B,
    out_handle_li: &'b mut Vec<u64>,
  ) -> MockBufFuture<'a, PassRecvKind<'b, B>> {
    let (raw, ptr, len) = buf.into_raw_mut();
    let key = self.submit_op(data, ptr, len);
    MockBufFuture::new(self, key, raw, PassRecvKind::new(out_handle_li))
  }

  /// Creates a receive future that returns the pooled buffer without a count.
  pub(crate) fn future_managed<B: IoBufMut>(
    &self,
    data: OpData,
    buf: B,
  ) -> MockBufFuture<'_, ManagedKind<B>> {
    let (raw, ptr, len) = buf.into_raw_mut();
    let key = self.submit_op(data, ptr, len);
    MockBufFuture::new(self, key, raw, ManagedKind(PhantomData))
  }
}
