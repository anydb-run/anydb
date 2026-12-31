//! Regression tests for single-pass SETTINGS window updates and CONTINUATION timeouts (`HG1_31`).

#![cfg(not(miri))]

use core::{
  future::poll_fn,
  ops::Range,
  ptr::copy_nonoverlapping,
  task::{Context, Poll},
  time::Duration,
};
use std::rc::Rc;

use hio_buf::LocalBuf;
use hio_exec::{Executor, sleep};
use hio_h2::{
  frame::{
    CODE_FLOW, CODE_PROTOCOL, FLAG_END_HEADER, FRAME_CONTINUATION, FRAME_DATA, FRAME_GOAWAY,
    FRAME_HEADER, Frame, FrameReader, INITIAL_WINDOW, MAX_WINDOW, SETTING_INITIAL_WINDOW,
    SETTING_MAX_FRAME, frame_buf, frame_head, read_frame_bounded, read_frame_managed_bounded,
    read_u32, setting_frame,
  },
  mux::conn::{Conn, Fail, Role, Slot},
};
use hio_mock::MockDriver;
use hio_trait::{
  AsyncReadManaged, AsyncReadRent, BufResult, DriverCfg, ErrorKind, IoBufMut, IoResult,
};

struct TestRole;

impl Role<(), ()> for TestRole {
  const HEAD_OPENS_STREAM: bool = true;

  fn on_data(
    &mut self,
    _conn: &mut Conn<(), ()>,
    _frame: Frame,
    _full: i64,
    _range: Range<usize>,
  ) -> bool {
    true
  }

  fn on_head(&mut self, _conn: &mut Conn<(), ()>, _id: u32, _block: LocalBuf, _end: bool) -> bool {
    true
  }

  fn reset(
    &mut self,
    _conn: &mut Conn<(), ()>,
    _slot: &Rc<Slot<()>>,
    _code: u32,
    _detail: &'static str,
  ) -> bool {
    true
  }

  fn abort(&mut self, _conn: &mut Conn<(), ()>, _slot: &Rc<Slot<()>>, _code: u32) -> bool {
    true
  }

  fn fail_all(&mut self, _conn: &mut Conn<(), ()>, _fail: Fail) {}

  fn wake_send(&self) {}

  fn wake_write(&self) {}
}

fn open_slot(conn: &mut Conn<(), ()>, id: u32, win: i64) -> Rc<Slot<()>> {
  let slot = Rc::new(Slot::new(id, win, ()));
  conn.stream_map.insert(id, Rc::clone(&slot));
  slot
}

#[test]
fn settings_initial_window_updates_all_streams_in_single_pass_and_rejects_overflow() {
  let mut conn = Conn::<(), ()>::new(());
  let mut role = TestRole;
  let s1 = open_slot(&mut conn, 1, INITIAL_WINDOW);
  let s3 = open_slot(&mut conn, 3, INITIAL_WINDOW + 1024);

  let raw = setting_frame(&[(SETTING_INITIAL_WINDOW, (INITIAL_WINDOW + 4096) as u32)]);
  let payload = raw.slice(9..);
  let frame = Frame {
    kind: raw.as_slice()[3],
    flag: 0,
    id: 0,
    payload,
  };
  assert!(conn.handle_frame(frame, &mut role));
  assert_eq!(conn.peer_win, INITIAL_WINDOW + 4096);
  assert_eq!(s1.flow.send.get(), INITIAL_WINDOW + 4096);
  assert_eq!(s3.flow.send.get(), INITIAL_WINDOW + 5120);

  // Pushing stream 3 past 2^31-1 must reject with FLOW_CONTROL_ERROR and GOAWAY.
  let s5 = open_slot(&mut conn, 5, MAX_WINDOW - 10);
  let overflow_raw =
    setting_frame(&[(SETTING_INITIAL_WINDOW, (INITIAL_WINDOW + 4096 + 11) as u32)]);
  let overflow_frame = Frame {
    kind: overflow_raw.as_slice()[3],
    flag: 0,
    id: 0,
    payload: overflow_raw.slice(9..),
  };
  assert!(!conn.handle_frame(overflow_frame, &mut role));
  assert!(conn.closed);
  assert_eq!(conn.peer_win, INITIAL_WINDOW + 4096);
  assert_eq!(s5.flow.send.get(), MAX_WINDOW - 10);

  let mut saw_goaway = false;
  while let Some(queued) = conn.out.pop() {
    let bytes = queued.as_slice();
    if bytes[3] == FRAME_GOAWAY {
      saw_goaway = true;
      assert_eq!(read_u32(&bytes[13..17]), CODE_FLOW);
    }
  }
  assert!(saw_goaway);
}

#[test]
fn settings_coalesces_multiple_initial_window_pairs_and_checks_peak_overflow() {
  // Multiple SETTING_INITIAL_WINDOW pairs in one SETTINGS frame coalesce into a
  // single net update while still catching intermediate overflows.
  let mut conn = Conn::<(), ()>::new(());
  let mut role = TestRole;
  let s1 = open_slot(&mut conn, 1, INITIAL_WINDOW);
  let s3 = open_slot(&mut conn, 3, INITIAL_WINDOW + 512);

  let raw = setting_frame(&[
    (SETTING_INITIAL_WINDOW, (INITIAL_WINDOW + 2000) as u32),
    (SETTING_INITIAL_WINDOW, (INITIAL_WINDOW + 500) as u32),
    (SETTING_INITIAL_WINDOW, (INITIAL_WINDOW + 3000) as u32),
  ]);
  let frame = Frame {
    kind: raw.as_slice()[3],
    flag: 0,
    id: 0,
    payload: raw.slice(9..),
  };
  assert!(conn.handle_frame(frame, &mut role));
  assert_eq!(conn.peer_win, INITIAL_WINDOW + 3000);
  assert_eq!(s1.flow.send.get(), INITIAL_WINDOW + 3000);
  assert_eq!(s3.flow.send.get(), INITIAL_WINDOW + 3512);

  // Peak exceeds MAX_WINDOW on stream 5 even though the final pair returns to peer_win,
  // and precedes an invalid SETTING_MAX_FRAME so FLOW_CONTROL_ERROR wins.
  let s5 = open_slot(&mut conn, 5, MAX_WINDOW - 10);
  let peak_raw = setting_frame(&[
    (SETTING_INITIAL_WINDOW, (INITIAL_WINDOW + 3000 + 20) as u32),
    (SETTING_INITIAL_WINDOW, (INITIAL_WINDOW + 3000) as u32),
    (SETTING_MAX_FRAME, 0),
  ]);
  let peak_frame = Frame {
    kind: peak_raw.as_slice()[3],
    flag: 0,
    id: 0,
    payload: peak_raw.slice(9..),
  };
  assert!(!conn.handle_frame(peak_frame, &mut role));
  assert!(conn.closed);
  assert_eq!(s5.flow.send.get(), MAX_WINDOW - 10);

  let mut goaway_code = None;
  while let Some(queued) = conn.out.pop() {
    let bytes = queued.as_slice();
    if bytes[3] == FRAME_GOAWAY {
      goaway_code = Some(read_u32(&bytes[13..17]));
    }
  }
  assert_eq!(goaway_code, Some(CODE_FLOW));

  // Without a pending overflow, an invalid SETTING_MAX_FRAME still reports PROTOCOL_ERROR.
  let mut conn2 = Conn::<(), ()>::new(());
  let _s7 = open_slot(&mut conn2, 7, INITIAL_WINDOW);
  let bad_raw = setting_frame(&[
    (SETTING_INITIAL_WINDOW, (INITIAL_WINDOW + 100) as u32),
    (SETTING_MAX_FRAME, 0),
  ]);
  let bad_frame = Frame {
    kind: bad_raw.as_slice()[3],
    flag: 0,
    id: 0,
    payload: bad_raw.slice(9..),
  };
  assert!(!conn2.handle_frame(bad_frame, &mut role));
  assert_eq!(conn2.peer_win, INITIAL_WINDOW + 100);
  let goaway = conn2.out.pop().expect("GOAWAY");
  assert_eq!(goaway.as_slice()[3], FRAME_GOAWAY);
  assert_eq!(read_u32(&goaway.as_slice()[13..17]), CODE_PROTOCOL);
}

struct HeadersThenStallRent {
  headers: Vec<u8>,
  sent: bool,
}

impl AsyncReadRent for HeadersThenStallRent {
  async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
    if !self.sent {
      let take = buf.buf_cap().min(self.headers.len());
      // SAFETY: `take <= buf.buf_cap()` and `self.headers` has `take` bytes.
      unsafe {
        copy_nonoverlapping(self.headers.as_ptr(), buf.buf_mut_ptr(), take);
        buf.set_len(take);
      }
      self.sent = true;
      return (Ok(take), buf);
    }
    // Wait forever before emitting the first byte of CONTINUATION.
    poll_fn(|_cx: &mut Context<'_>| Poll::<()>::Pending).await;
    (Ok(0), buf)
  }
}

struct HeadersThenStallManaged {
  headers: Vec<u8>,
  sent: bool,
}

impl AsyncReadManaged for HeadersThenStallManaged {
  async fn fill_buf(&mut self) -> IoResult<&[u8]> {
    if !self.sent {
      self.sent = true;
      return Ok(&self.headers);
    }
    sleep(Duration::from_secs(60)).await;
    Ok(&[])
  }

  fn consume(&mut self, _amt: usize) {}
}

#[test]
fn read_frame_bounded_times_out_waiting_for_continuation_first_byte() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let head = frame_buf(FRAME_HEADER, 0, 1, b":method:get")
      .as_slice()
      .to_vec();
    let mut rx = HeadersThenStallRent {
      headers: head,
      sent: false,
    };
    let mut fr = FrameReader::new();
    let budget = Some(Duration::from_millis(30));

    let first = read_frame_bounded(&mut rx, &mut fr, budget)
      .await
      .expect("headers read")
      .expect("headers frame");
    assert_eq!(first.kind, FRAME_HEADER);
    assert_eq!(first.flag & FLAG_END_HEADER, 0);

    let err = read_frame_bounded(&mut rx, &mut fr, budget)
      .await
      .err()
      .expect("stalled CONTINUATION first byte must time out");
    assert_eq!(err.kind(), ErrorKind::TimedOut);
  }));
}

#[test]
fn read_frame_managed_bounded_times_out_waiting_for_continuation_first_byte() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let head = frame_buf(FRAME_HEADER, 0, 1, b":method:get")
      .as_slice()
      .to_vec();
    let mut rx = HeadersThenStallManaged {
      headers: head,
      sent: false,
    };
    let mut fr = FrameReader::new();
    let budget = Some(Duration::from_millis(30));

    let first = read_frame_managed_bounded(&mut rx, &mut fr, budget)
      .await
      .expect("headers managed read")
      .expect("headers frame");
    assert_eq!(first.kind, FRAME_HEADER);
    assert_eq!(first.flag & FLAG_END_HEADER, 0);

    let err = read_frame_managed_bounded(&mut rx, &mut fr, budget)
      .await
      .err()
      .expect("stalled managed CONTINUATION first byte must time out");
    assert_eq!(err.kind(), ErrorKind::TimedOut);

    // Ensure a subsequent END_HEADERS clears the active header budget.
    let mut ok_rx = HeadersThenStallManaged {
      headers: frame_buf(FRAME_CONTINUATION, FLAG_END_HEADER, 1, b"tail")
        .as_slice()
        .to_vec(),
      sent: false,
    };
    let mut ok_fr = FrameReader::new();
    let tail = read_frame_managed_bounded(&mut ok_rx, &mut ok_fr, budget)
      .await
      .expect("end_headers read")
      .expect("continuation frame");
    assert_eq!(tail.kind, FRAME_CONTINUATION);
    assert_ne!(tail.flag & FLAG_END_HEADER, 0);
  }));
}

struct ChunkScheduleRent {
  steps: Vec<(Duration, Vec<u8>)>,
  idx: usize,
}

impl AsyncReadRent for ChunkScheduleRent {
  async fn read<B: IoBufMut>(&mut self, mut buf: B) -> BufResult<usize, B> {
    if self.idx >= self.steps.len() {
      poll_fn(|_cx: &mut Context<'_>| Poll::<()>::Pending).await;
      return (Ok(0), buf);
    }
    let (delay, data) = &self.steps[self.idx];
    if !delay.is_zero() {
      sleep(*delay).await;
    }
    let take = buf.buf_cap().min(data.len());
    // SAFETY: `take <= buf.buf_cap()` and `data` has `take` bytes.
    unsafe {
      copy_nonoverlapping(data.as_ptr(), buf.buf_mut_ptr(), take);
      buf.set_len(take);
    }
    self.idx += 1;
    (Ok(take), buf)
  }
}

#[test]
fn continuation_chain_keeps_total_budget_and_interleaved_header_cannot_disarm() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let budget = Some(Duration::from_millis(40));

    // 1. HEADERS -> CONTINUATION #1 (at 15ms) -> stall before CONTINUATION #2 must time out.
    let mut chain_rx = ChunkScheduleRent {
      steps: vec![
        (
          Duration::ZERO,
          frame_buf(FRAME_HEADER, 0, 1, b":method:get")
            .as_slice()
            .to_vec(),
        ),
        (
          Duration::from_millis(15),
          frame_buf(FRAME_CONTINUATION, 0, 1, b":path:/a")
            .as_slice()
            .to_vec(),
        ),
      ],
      idx: 0,
    };
    let mut chain_fr = FrameReader::new();
    let f1 = read_frame_bounded(&mut chain_rx, &mut chain_fr, budget)
      .await
      .expect("headers")
      .expect("frame");
    assert_eq!(f1.kind, FRAME_HEADER);
    let f2 = read_frame_bounded(&mut chain_rx, &mut chain_fr, budget)
      .await
      .expect("cont1")
      .expect("frame");
    assert_eq!(f2.kind, FRAME_CONTINUATION);
    let err = read_frame_bounded(&mut chain_rx, &mut chain_fr, budget)
      .await
      .err()
      .expect("second continuation first byte must expire total header budget");
    assert_eq!(err.kind(), ErrorKind::TimedOut);

    // 2. Partial interleaved DATA frame header during open HEADERS cannot disarm budget.
    let mut interleave_rx = ChunkScheduleRent {
      steps: vec![
        (
          Duration::ZERO,
          frame_buf(FRAME_HEADER, 0, 1, b":method:get")
            .as_slice()
            .to_vec(),
        ),
        (
          Duration::from_millis(5),
          frame_head(1024, FRAME_DATA, 0, 1).to_vec(),
        ),
      ],
      idx: 0,
    };
    let mut interleave_fr = FrameReader::new();
    let head = read_frame_bounded(&mut interleave_rx, &mut interleave_fr, budget)
      .await
      .expect("headers")
      .expect("frame");
    assert_eq!(head.kind, FRAME_HEADER);
    let err = read_frame_bounded(&mut interleave_rx, &mut interleave_fr, budget)
      .await
      .err()
      .expect("stalled interleaved DATA must still time out");
    assert_eq!(err.kind(), ErrorKind::TimedOut);

    // 3. Completed END_HEADERS clears budget so an idle wait beyond `budget` still succeeds.
    let mut idle_rx = ChunkScheduleRent {
      steps: vec![
        (
          Duration::ZERO,
          frame_buf(FRAME_HEADER, 0, 1, b":method:get")
            .as_slice()
            .to_vec(),
        ),
        (
          Duration::from_millis(10),
          frame_buf(FRAME_CONTINUATION, FLAG_END_HEADER, 1, b"done")
            .as_slice()
            .to_vec(),
        ),
        (
          Duration::from_millis(80),
          frame_buf(FRAME_HEADER, FLAG_END_HEADER, 3, b"next")
            .as_slice()
            .to_vec(),
        ),
      ],
      idx: 0,
    };
    let mut idle_fr = FrameReader::new();
    let _ = read_frame_bounded(&mut idle_rx, &mut idle_fr, budget)
      .await
      .expect("h1")
      .expect("frame");
    let _ = read_frame_bounded(&mut idle_rx, &mut idle_fr, budget)
      .await
      .expect("c1")
      .expect("frame");
    let next = read_frame_bounded(&mut idle_rx, &mut idle_fr, budget)
      .await
      .expect("idle next request after END_HEADERS must not time out")
      .expect("next frame");
    assert_eq!(next.id, 3);
  }));
}
