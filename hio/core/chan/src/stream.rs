//! Zero-box timer racing helpers and reusable async stream/sink polling state.

use core::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll},
};

use crate::{
  async_rx::{AsyncRx, RecvFut},
  async_tx::{AsyncTx, SendFut, SendStep, SendWait},
  error::{RecvErr, RecvTimeoutErr, SendErr, SendTimeoutErr, SinkErr},
  flavor::Flavor,
  shared::ChanShared,
};

/// Send progress of one item on a channel endpoint.
type SendPoll<I> = Poll<Result<(), SinkErr<I>>>;

/// Races `fut` against `timer` on one stack frame, without heap allocation.
///
/// `on_done` maps the future's output; `on_timeout` receives the still-pinned
/// future so a caller can inspect or clean up pending state.
pub(crate) async fn race_timer<Fu, TF, O>(
  fut: Fu,
  timer: TF,
  on_done: impl FnOnce(Fu::Output) -> O,
  on_timeout: impl FnOnce(Pin<&mut Fu>) -> O,
) -> O
where
  Fu: Future,
  TF: Future<Output = ()>,
{
  enum RaceOutcome<T> {
    Done(T),
    Timeout,
  }

  let mut fut = pin!(fut);
  let mut timer = pin!(timer);
  let outcome = poll_fn(|cx| {
    if let Poll::Ready(out) = fut.as_mut().poll(cx) {
      return Poll::Ready(RaceOutcome::Done(out));
    }
    if timer.as_mut().poll(cx).is_ready() {
      return Poll::Ready(RaceOutcome::Timeout);
    }
    Poll::Pending
  })
  .await;
  match outcome {
    RaceOutcome::Done(out) => on_done(out),
    RaceOutcome::Timeout => on_timeout(fut.as_mut()),
  }
}

/// Stack-pinned future racing a send wait state against a deadline timer.
#[must_use = "futures do nothing unless polled"]
pub(crate) struct SendTimeoutFut<'a, F: Flavor, TF> {
  wait: SendWait<'a, F>,
  timer: TF,
  item: Option<F::Item>,
}

impl<F: Flavor, TF: Future<Output = ()>> Future for SendTimeoutFut<'_, F, TF> {
  type Output = Result<(), SendTimeoutErr<F::Item>>;

  /// Polls this timed send future to completion.
  ///
  /// # Panics
  ///
  /// Panics if polled again after returning [`Poll::Ready`].
  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // SAFETY: `wait` and `timer` remain pinned in place; `item` is unpinned metadata.
    let this = unsafe { self.get_unchecked_mut() };
    let val = this
      .item
      .take()
      .expect("SendTimeoutFut polled after completion");
    // SAFETY: `this.wait` stays pinned until `Self` drops.
    match unsafe { Pin::new_unchecked(&mut this.wait) }.poll_step(cx, val) {
      SendStep::Ready(res) => {
        this.wait.finish();
        Poll::Ready(res.map_err(|SendErr(v)| SendTimeoutErr::Closed(v)))
      }
      SendStep::Pending(returned) => {
        // SAFETY: `this.timer` stays pinned until `Self` drops.
        if unsafe { Pin::new_unchecked(&mut this.timer) }
          .poll(cx)
          .is_ready()
        {
          this.wait.finish();
          Poll::Ready(Err(SendTimeoutErr::Timeout(returned)))
        } else {
          this.item = Some(returned);
          Poll::Pending
        }
      }
    }
  }
}

/// Races a stack-pinned send operation against `timer`, recovering the payload on timeout.
#[inline]
pub(crate) fn send_fut_with_timer<'a, F, TF>(
  shared: &'a ChanShared<F>,
  item: F::Item,
  timer: TF,
) -> SendTimeoutFut<'a, F, TF>
where
  F: Flavor,
  TF: Future<Output = ()>,
{
  SendTimeoutFut {
    wait: SendWait::new(shared),
    timer,
    item: Some(item),
  }
}

/// Races a stack-pinned `RecvFut` against `timer`.
pub(crate) async fn recv_fut_with_timer<'a, F, TF>(
  recv_fut: RecvFut<'a, F>,
  timer: TF,
) -> Result<F::Item, RecvTimeoutErr>
where
  F: Flavor,
  TF: Future<Output = ()>,
{
  race_timer(
    recv_fut,
    timer,
    |res| res.map_err(|RecvErr::Closed| RecvTimeoutErr::Closed),
    |_| Err(RecvTimeoutErr::Timeout),
  )
  .await
}

/// Reusable zero-box async receive helper implementing stream-style item polling.
///
/// The constructor takes an exclusive `&mut AsyncRx`, so no other pending wait
/// future can exist on that endpoint while the helper lives.
pub struct AsyncStream<'a, F: Flavor> {
  shared: &'a ChanShared<F>,
  fut: Option<RecvFut<'a, F>>,
}

impl<'a, F: Flavor> AsyncStream<'a, F> {
  /// Constructs an idle async stream helper bound to `rx`.
  #[inline]
  pub fn new(rx: &'a mut AsyncRx<F>) -> Self {
    Self {
      shared: &rx.shared,
      fut: None,
    }
  }

  /// Polls next item from the bound receiver without heap boxing, returning `None` on close.
  pub fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<F::Item>> {
    // SAFETY: `RecvFut` field is stored in place and only cleared once ready or dropped.
    let this = unsafe { self.get_unchecked_mut() };
    let fut = this.fut.get_or_insert_with(|| RecvFut::new(this.shared));
    // SAFETY: `self` is pinned so the stored `RecvFut` stays pinned until cleared.
    let res = unsafe { Pin::new_unchecked(fut) }.poll(cx);
    if let Poll::Ready(val) = res {
      this.fut = None;
      Poll::Ready(val.ok())
    } else {
      Poll::Pending
    }
  }
}

/// Reusable zero-box async send helper implementing sink-style item polling.
///
/// The constructor takes an exclusive `&mut AsyncTx`, so no other pending wait
/// future can exist on that endpoint while the helper lives.
pub struct AsyncSink<'a, F: Flavor> {
  shared: &'a ChanShared<F>,
  fut: Option<SendFut<'a, F>>,
}

impl<'a, F: Flavor> AsyncSink<'a, F> {
  /// Constructs an idle async sink helper bound to `tx`.
  #[inline]
  pub fn new(tx: &'a mut AsyncTx<F>) -> Self {
    Self {
      shared: &tx.shared,
      fut: None,
    }
  }

  /// Drives a pending send or starts a new one on the bound sender without heap allocation.
  ///
  /// Polling an idle sink with `None` returns [`SinkErr::Idle`] instead of
  /// panicking, because there is no payload to start a send with. Polling a
  /// sink that already has a send in flight with `Some(item)` returns
  /// [`SinkErr::Busy`] carrying the untouched `item`, and the in-flight send
  /// keeps running: the caller never loses a payload and re-polls with `None`
  /// to keep driving the pending send.
  pub fn poll_send(
    self: Pin<&mut Self>,
    item: Option<F::Item>,
    cx: &mut Context<'_>,
  ) -> SendPoll<F::Item> {
    // SAFETY: `SendFut` lives in place inside pinned `Self` until ready.
    let this = unsafe { self.get_unchecked_mut() };
    let fut = match this.fut.as_mut() {
      Some(fut) => {
        if let Some(val) = item {
          return Poll::Ready(Err(SinkErr::Busy(val)));
        }
        fut
      }
      None => {
        let Some(val) = item else {
          return Poll::Ready(Err(SinkErr::Idle));
        };
        this.fut.insert(SendFut::new(this.shared, val))
      }
    };
    // SAFETY: `self` is pinned so `fut` stays pinned until cleared.
    let res = unsafe { Pin::new_unchecked(fut) }.poll(cx);
    if let Poll::Ready(out) = res {
      this.fut = None;
      Poll::Ready(out.map_err(|SendErr(val)| SinkErr::Closed(val)))
    } else {
      Poll::Pending
    }
  }
}
