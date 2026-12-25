//! Single-threaded `!Send` concurrent future join helper without `'static` or `dyn Future`.

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
};

/// Polls all futures in `fut_li` concurrently on the current task and returns outputs in order.
pub(crate) async fn join_concurrent<F: Future>(fut_li: Vec<F>) -> Vec<F::Output> {
  let len = fut_li.len();
  if len == 0 {
    return Vec::new();
  }
  let mut slot_li: Vec<Option<Pin<Box<F>>>> =
    fut_li.into_iter().map(|f| Some(Box::pin(f))).collect();
  let mut out_li: Vec<Option<F::Output>> = (0..len).map(|_| None).collect();
  let mut done = 0_usize;

  poll_fn(|cx| {
    for (idx, slot) in slot_li.iter_mut().enumerate() {
      let Some(fut) = slot.as_mut() else {
        continue;
      };
      if let Poll::Ready(res) = fut.as_mut().poll(cx) {
        out_li[idx] = Some(res);
        *slot = None;
        done += 1;
      }
    }
    if done == len {
      Poll::Ready(())
    } else {
      Poll::Pending
    }
  })
  .await;

  out_li.into_iter().flatten().collect()
}
