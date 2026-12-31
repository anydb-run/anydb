//! Stackless async recursion trampoline and cooperative replay tests.

use core::{
  cell::Cell,
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, rc::Rc};

use hio_exec::{
  cold_pin, join,
  trampoline::{ReplayBuffer, Trampoline, scoped_key_future},
};
use hio_queue::oneshot;
use hio_test_support::block_on;

struct YieldOnce {
  yielded: bool,
  wake_count: Rc<Cell<usize>>,
}

impl YieldOnce {
  fn new(wake_count: Rc<Cell<usize>>) -> Self {
    Self {
      yielded: false,
      wake_count,
    }
  }
}

impl Future for YieldOnce {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.yielded {
      Poll::Ready(())
    } else {
      self.yielded = true;
      self.wake_count.set(self.wake_count.get() + 1);
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  }
}

async fn deep_step(trampoline: Trampoline, depth: usize, wake_count: Rc<Cell<usize>>) -> usize {
  if depth == 0 {
    YieldOnce::new(wake_count).await;
    return 1;
  }
  let next = trampoline.clone();
  let child = trampoline
    .run_boxed(cold_pin(move || deep_step(next, depth - 1, wake_count)))
    .await;
  child + 1
}

#[test]
fn trampoline_survives_12000_nested_async_frames_without_stack_overflow() {
  let trampoline = Trampoline::new();
  assert!(!trampoline.is_active());
  assert_eq!(trampoline.depth(), 0);

  let wake_count = Rc::new(Cell::new(0));
  let total = block_on(trampoline.run(deep_step(
    trampoline.clone(),
    12_000,
    Rc::clone(&wake_count),
  )));
  assert_eq!(total, 12_001);
  assert_eq!(wake_count.get(), 1);
  assert!(!trampoline.is_active());
  assert_eq!(trampoline.depth(), 0);
}

#[test]
fn trampoline_cancelling_deep_stack_drains_cleanly_and_is_reusable() {
  async fn stall_at_depth(trampoline: Trampoline, depth: usize, leaf_dropped: Rc<Cell<bool>>) {
    if depth == 0 {
      struct DropFlag(Rc<Cell<bool>>);
      impl Drop for DropFlag {
        fn drop(&mut self) {
          self.0.set(true);
        }
      }
      let _guard = DropFlag(leaf_dropped);
      poll_fn(|_cx| Poll::<()>::Pending).await;
      return;
    }
    let next = trampoline.clone();
    trampoline
      .run_boxed(cold_pin(move || {
        stall_at_depth(next, depth - 1, leaf_dropped)
      }))
      .await;
  }

  let trampoline = Trampoline::new();
  let leaf_dropped = Rc::new(Cell::new(false));
  {
    let mut fut = pin!(trampoline.run(stall_at_depth(
      trampoline.clone(),
      10_500,
      Rc::clone(&leaf_dropped),
    )));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert!(trampoline.is_active());
    assert_eq!(trampoline.depth(), 10_500);
  }

  assert!(leaf_dropped.get());
  assert!(!trampoline.is_active());
  assert_eq!(trampoline.depth(), 0);

  // Trampoline remains reusable after deep cancellation.
  let out = block_on(trampoline.run(async { 99_u32 }));
  assert_eq!(out, 99);
}

#[test]
fn trampoline_handles_branching_children_and_child_cancellation() {
  let trampoline = Trampoline::new();
  let child_polled_after_cancel = Rc::new(Cell::new(false));
  let flag = Rc::clone(&child_polled_after_cancel);

  let root = trampoline.clone();
  let out = block_on(trampoline.run(async move {
    let t_left = root.clone();
    let t_right = root.clone();
    let left = t_left.run(async { 10_u32 });
    let right = t_right.run(async { 32_u32 });
    let (a, b) = join(left, right).await;

    // Poll a child once so it is queued, then drop it before completion.
    let child_fut = root.run(async move {
      poll_fn(|_cx| Poll::<()>::Pending).await;
      flag.set(true);
    });
    {
      let mut pinned = pin!(child_fut);
      let mut cx = Context::from_waker(Waker::noop());
      assert!(pinned.as_mut().poll(&mut cx).is_pending());
    }
    let after = root.run_lazy(|| async { 1_u32 }).await;
    a + b + after
  }));

  assert_eq!(out, 43);
  assert!(!child_polled_after_cancel.get());
}

struct CountingLeaf {
  poll_cnt: Rc<Cell<usize>>,
  waker_out: Option<Rc<RefCell<Option<Waker>>>>,
}

impl Future for CountingLeaf {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    self.poll_cnt.set(self.poll_cnt.get() + 1);
    if let Some(slot) = &self.waker_out {
      *slot.borrow_mut() = Some(cx.waker().clone());
    }
    Poll::Pending
  }
}

#[test]
fn trampoline_wakes_only_the_ready_sibling_frame() {
  type BoxedUnitFuture = Pin<Box<dyn Future<Output = ()>>>;
  const SIBLING_CNT: usize = 1_000;
  let trampoline = Trampoline::new();
  {
    let driver = trampoline.clone();
    let poll_cnt = Rc::new(Cell::new(0_usize));
    let first_waker = Rc::new(RefCell::new(None::<Waker>));
    let root_trampoline = trampoline.clone();
    let root_polls = Rc::clone(&poll_cnt);
    let root_waker = Rc::clone(&first_waker);
    let fut = driver.run(async move {
      let mut child_li: Vec<BoxedUnitFuture> = Vec::with_capacity(SIBLING_CNT);
      for idx in 0..SIBLING_CNT {
        let child_t = root_trampoline.clone();
        let child_polls = Rc::clone(&root_polls);
        let waker_out = (idx == 0).then(|| Rc::clone(&root_waker));
        child_li.push(Box::pin(async move {
          child_t
            .run(CountingLeaf {
              poll_cnt: child_polls,
              waker_out,
            })
            .await;
        }));
      }
      poll_fn(move |cx| {
        for child in &mut child_li {
          let _ = child.as_mut().poll(cx);
        }
        Poll::<()>::Pending
      })
      .await;
    });

    let mut fut = pin!(fut);
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(trampoline.depth(), SIBLING_CNT);
    assert_eq!(poll_cnt.get(), SIBLING_CNT);

    let waker = first_waker.borrow_mut().take();
    assert!(waker.is_some(), "leaf waker was not captured");
    let Some(waker) = waker else {
      return;
    };
    waker.wake_by_ref();
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(poll_cnt.get(), SIBLING_CNT + 1);
  }
  assert_eq!(trampoline.depth(), 0);
}

#[test]
fn trampoline_sibling_frames_share_handle_without_starvation() {
  let trampoline = Trampoline::new();
  let driver = trampoline.clone();
  let (tx, rx) = oneshot::<u32>();
  let wake_count = Rc::new(Cell::new(0));
  let producer_waits = Rc::clone(&wake_count);
  let producer = trampoline.clone();
  let consumer = trampoline.clone();
  let fut = driver.run(async move {
    let a = producer.run(async move {
      YieldOnce::new(producer_waits).await;
      let _ = tx.send(7_u32);
    });
    let b = consumer.run(rx);
    let (_, got) = join(a, b).await;
    got
  });

  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  let mut rounds = 0_usize;
  let got = loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      break out;
    }
    rounds += 1;
    assert!(rounds < 64, "sibling trampoline frames starved");
  };
  assert_eq!(got, Ok(7_u32));
  assert_eq!(wake_count.get(), 1);
  assert!(!trampoline.is_active());
  assert_eq!(trampoline.depth(), 0);
}

#[test]
fn replay_buffer_handles_refill_savepoint_and_nested_eval_frames() {
  #[derive(Debug, Clone, PartialEq, Eq)]
  enum Op {
    Get(&'static str),
  }

  let mut buf: ReplayBuffer<Op, Result<&'static str, &'static str>> = ReplayBuffer::new();
  assert!(buf.is_idle());

  buf.begin_eval();
  assert!(buf.replay_next().is_none());
  buf.stage(Op::Get("k1"));
  assert!(buf.has_pending());
  assert_eq!(buf.take_pending(), vec![Op::Get("k1")]);
  buf.push_replies([Ok("v1")]);
  assert_eq!(buf.reply_len(), 1);

  // Rewind to frame base and replay buffered reply.
  buf.reset_eval_cursor();
  assert_eq!(buf.replay_next(), Some(&Ok("v1")));
  assert_eq!(buf.cursor(), 1);

  // Savepoint records uncommitted work and rolls it back cleanly.
  buf.push_savepoint();
  buf.stage(Op::Get("k2"));
  let _ = buf.take_pending();
  buf.push_replies([Ok("v2")]);
  assert_eq!(buf.replay_next(), Some(&Ok("v2")));
  buf.rollback_savepoint();
  assert_eq!(buf.reply_len(), 1);
  assert_eq!(buf.cursor(), 1);

  // Released savepoint keeps replies; nested eval frame isolates inner cursor.
  buf.push_savepoint();
  buf.stage(Op::Get("k3"));
  let _ = buf.take_pending();
  buf.push_replies([Ok("v3")]);
  buf.release_savepoint();

  buf.begin_eval();
  let mapped = buf.replay_or_stage(
    |r| match r {
      Ok(s) => Some(*s),
      Err(_) => None,
    },
    || Op::Get("unused"),
  );
  assert_eq!(mapped, Some("v3"));
  buf.rollback_eval_cursor();
  assert_eq!(buf.reply_len(), 1);
  assert_eq!(buf.cursor(), 1);
  buf.finish_eval();

  // Exiting outer eval frame releases all buffered state.
  buf.finish_eval();
  assert!(buf.is_idle());
}

#[cfg(feature = "std")]
#[test]
fn scoped_key_future_restores_previous_key_across_nested_polls_and_drop() {
  thread_local! {
    static TEST_SCOPE: Cell<u64> = const { Cell::new(0) };
  }

  let out = block_on(scoped_key_future(&TEST_SCOPE, 11, async {
    assert_eq!(TEST_SCOPE.with(Cell::get), 11);
    let inner = scoped_key_future(&TEST_SCOPE, 22, async {
      assert_eq!(TEST_SCOPE.with(Cell::get), 22);
      77_u32
    });
    let val = inner.await;
    assert_eq!(TEST_SCOPE.with(Cell::get), 11);
    val
  }));
  assert_eq!(out, 77);
  assert_eq!(TEST_SCOPE.with(Cell::get), 0);
}
