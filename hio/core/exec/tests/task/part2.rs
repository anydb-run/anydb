use super::*;

#[test]
fn stress_mixed_remote_op() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let mut task_li = Vec::new();
  let mut waker_li = Vec::new();
  for _ in 0..TASK_CNT {
    let (task, waker) = pending_task(cnt, cell, &sink);
    task_li.push(task);
    waker_li.push(waker);
  }
  let remote_li = thread::scope(|scope| {
    let mut handle_li = Vec::new();
    for tid in 0..THREAD_CNT {
      let local_li = &waker_li;
      handle_li.push(scope.spawn(move || {
        let mut out = Vec::new();
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64 ^ (tid as u64 + 1);
        for waker in local_li {
          let remote = waker.clone();
          for _ in 0..OP_CNT {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            match seed & 3 {
              0 => remote.wake_by_ref(),
              1 => {
                let clone = remote.clone();
                clone.wake();
              }
              2 => {
                let clone = remote.clone();
                drop(clone);
              }
              _ => {
                let clone = remote.clone();
                clone.wake_by_ref();
                drop(clone);
              }
            }
          }
          out.push(remote);
        }
        out
      }));
    }
    handle_li
      .into_iter()
      .flat_map(|handle| handle.join().unwrap())
      .collect::<Vec<_>>()
  });
  run_ready(cell, &sink);
  for waker in remote_li {
    waker.wake();
  }
  for waker in waker_li {
    drop(waker);
  }
  run_ready(cell, &sink);
  for task in task_li {
    drop(task);
  }
  run_ready(cell, &sink);
  assert_eq!(cnt.get(), TASK_CNT);
  assert!(!sink.has_pending());
}

#[test]
fn remote_drop_before_sink_drop() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let mut task_li = Vec::new();
  let mut waker_li = Vec::new();
  for _ in 0..TASK_CNT {
    let (task, waker) = pending_task(cnt, cell, &sink);
    task_li.push(task);
    waker_li.push(waker);
  }
  let remote_li = clone_remote_li(&waker_li);
  for waker in waker_li {
    drop(waker);
  }
  for task in task_li {
    drop(task);
  }
  assert_eq!(cnt.get(), TASK_CNT);
  assert!(!sink.has_pending());
  drop_on_thread(remote_li);
  assert!(sink.has_pending());
  assert_eq!(drain(&sink), TASK_CNT);
  assert!(!sink.has_pending());
}

#[test]
fn remote_drop_after_sink_drop() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let mut task_li = Vec::new();
  let mut waker_li = Vec::new();
  for _ in 0..TASK_CNT {
    let (task, waker) = pending_task(cnt, cell, &sink);
    task_li.push(task);
    waker_li.push(waker);
  }
  let remote_li = clone_remote_li(&waker_li);
  for waker in waker_li {
    drop(waker);
  }
  for task in task_li {
    drop(task);
  }
  assert_eq!(cnt.get(), TASK_CNT);
  drop(sink);
  drop_on_thread(remote_li);
  assert_eq!(cnt.get(), TASK_CNT);
}

#[test]
fn owner_exit_with_live_remote_waker() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let (task, waker) = pending_task(cnt, cell, &sink);
  let waker_li = [waker];
  let remote_li = clone_remote_li(&waker_li);
  // Drop the owner references while a foreign thread still holds a remote one.
  drop(waker_li);
  drop(task);
  assert_eq!(cnt.get(), 1);
  // Close the inbox, then let the foreign threads release the remote wakers.
  drop(sink);
  drop_on_thread(remote_li);
  assert_eq!(cnt.get(), 1);
}

#[test]
fn owner_released_remote_waker_on_owner() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  for mode in 0..2 {
    let (task, waker) = pending_task(cnt, cell, &sink);
    let waker_li = [waker];
    let mut remote_li = clone_remote_li(&waker_li);
    drop(waker_li);
    drop(task);
    assert_eq!(cnt.get(), mode + 1);
    let remote = remote_li.pop().unwrap();
    if mode == 0 {
      remote.wake();
    } else {
      remote.wake_by_ref();
      drop(remote);
    }
  }
  // A released task must never re-enter the ready queue.
  assert_eq!(cell.schedule_cnt.get(), 0);
  run_ready(cell, &sink);
  assert_eq!(cnt.get(), 2);
}

#[test]
fn cancel_pending_with_awaiter() {
  let (cnt, _cnt) = leak_cnt();
  let (woke, _woke) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let open = Rc::new(Cell::new(false));
  let (run, join) = RawTask::new(
    GateFut {
      open: Rc::clone(&open),
      _drop: OwnerDrop::new(cnt),
    },
    sched(cell, &sink),
  );
  run.poll_once();
  let counter = count_waker(woke);
  let mut cx = Context::from_waker(&counter);
  assert_eq!(join.poll_output::<()>(&mut cx), Poll::Pending);
  join.cancel();
  run_ready(cell, &sink);
  assert_eq!(woke.get(), 1, "cancellation wakes the join awaiter");
  assert_eq!(
    join.poll_output::<()>(&mut cx),
    Poll::Ready(Err(ExecError::Cancelled))
  );
  drop(counter);
  drop(join);
  assert_eq!(cnt.get(), 1, "the !Send future drops on the owner core");
}

#[test]
fn join_drop_releases_output_while_waker_live() {
  let (cnt, _cnt) = leak_cnt();
  let (out_cnt, _out) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let (run, join) = RawTask::new(
    ReadyRcFut {
      out: Rc::new(OutProbe::new(out_cnt)),
      _drop: OwnerDrop::new(cnt),
    },
    sched(cell, &sink),
  );
  // Keeping this local waker alive holds `local_ref > 0` for the whole test.
  let waker = run.waker();
  run.schedule();
  run_ready(cell, &sink);
  assert_eq!(cell.schedule_cnt.get(), 1);
  assert_eq!(out_cnt.get(), 0, "the join handle retains the output");
  drop(join);
  assert_eq!(out_cnt.get(), 1, "the output drops with the join handle");
  drop(waker);
  assert_eq!(cnt.get(), 1);
  assert!(!sink.has_pending());
}

#[test]
fn drain_reentrant() {
  let (cnt, _cnt) = leak_cnt();
  let sink = WakeDrainQueue::new();
  let ret = sink.drop_return();
  assert!(ret.send_ticket(count_ticket_of(cnt)).is_ok());
  let mut reentered = false;
  let outer = sink.drain_ticket_li(|ticket| {
    // SAFETY: the sink lives on the owner thread that created it.
    unsafe { ticket.exec_on_owner() };
    if reentered {
      return;
    }
    reentered = true;
    assert!(ret.send_ticket(count_ticket_of(cnt)).is_ok());
    let inner = sink.drain_ticket_li(|inner| {
      // SAFETY: same owner-thread contract as the outer drain.
      unsafe { inner.exec_on_owner() };
    });
    assert_eq!(inner, 1, "the re-entrant drain runs the new ticket");
  });
  assert_eq!(outer, 1);
  assert_eq!(cnt.get(), 2, "no ticket was lost or run twice");
  assert!(!sink.has_pending());
  assert_eq!(drain(&sink), 0);
}

#[test]
fn boomerang_waker_on_live_task() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let open = Rc::new(Cell::new(false));
  let (run, join) = RawTask::new(
    GateFut {
      open: Rc::clone(&open),
      _drop: OwnerDrop::new(cnt),
    },
    sched(cell, &sink),
  );
  run.poll_once();
  let waker = join.waker();
  let (tx, rx) = mpsc::channel();
  thread::scope(|scope| {
    let local = &waker;
    scope.spawn(move || {
      let _ = tx.send(local.clone());
    });
  });
  let boomerang = rx.try_recv().expect("the remote waker must arrive");
  // Clone and wake the boomerang on the owner thread while the task is live.
  let clone = boomerang.clone();
  clone.wake();
  run_ready(cell, &sink);
  assert_eq!(cell.schedule_cnt.get(), 1);
  assert!(!join.is_done(), "the gate future is still pending");
  // Drop the boomerang on another thread and drain its ticket.
  drop_on_thread(vec![boomerang]);
  run_ready(cell, &sink);
  open.set(true);
  let owned = waker.clone();
  owned.wake();
  run_ready(cell, &sink);
  let mut cx = Context::from_waker(Waker::noop());
  assert_eq!(join.poll_output::<()>(&mut cx), Poll::Ready(Ok(())));
  drop(waker);
  drop(join);
  assert_eq!(cnt.get(), 1);
  assert!(!sink.has_pending());
}

#[test]
fn concurrent_remote_and_owner_loop() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let (done_tx, done_rx) = mpsc::channel::<()>();
  let mut task_li = Vec::new();
  let mut waker_li = Vec::new();
  for _ in 0..TASK_CNT {
    let (task, waker) = pending_task(cnt, cell, &sink);
    task_li.push(task);
    waker_li.push(waker);
  }
  thread::scope(|scope| {
    for tid in 0..THREAD_CNT {
      let local_li = &waker_li;
      let tx = done_tx.clone();
      scope.spawn(move || {
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64 ^ (tid as u64 + 1);
        for waker in local_li {
          let remote = waker.clone();
          for _ in 0..OP_CNT {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            match seed & 3 {
              0 => remote.wake_by_ref(),
              1 => {
                let owned = remote.clone();
                owned.wake();
              }
              2 => drop(remote.clone()),
              _ => {
                let clone = remote.clone();
                clone.wake_by_ref();
                drop(clone);
              }
            }
          }
        }
        let _ = tx.send(());
      });
    }
    drop(done_tx);
    // Interleave owner polling, cancellation and handle drops with the remote
    // threads still running.
    let mut done = 0;
    while done < THREAD_CNT {
      run_ready(cell, &sink);
      match done_rx.try_recv() {
        Ok(()) => done += 1,
        Err(mpsc::TryRecvError::Empty) => {}
        Err(mpsc::TryRecvError::Disconnected) => break,
      }
      if let Some(task) = task_li.pop() {
        if done % 2 == 0 {
          task.cancel();
        }
        drop(task);
      }
    }
  });
  run_ready(cell, &sink);
  for waker in waker_li {
    drop(waker);
  }
  for task in task_li {
    drop(task);
  }
  run_ready(cell, &sink);
  assert_eq!(cnt.get(), TASK_CNT, "every future drops exactly once");
  assert!(!sink.has_pending());
}

#[test]
fn sched_dealloc_probe_after_remote_drop() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();

  // The final remote waker drops while the sink is still alive.
  {
    let sink = WakeDrainQueue::new();
    let (tx, rx) = mpsc::channel();
    let task = RawTask::new_detached(
      PendingFut {
        _drop: OwnerDrop::new(cnt),
      },
      ProbeSched {
        sched: sched(cell, &sink),
        tx: Some(tx),
      },
    );
    let waker_li = [task.waker()];
    let remote_li = clone_remote_li(&waker_li);
    drop(waker_li);
    drop(task);
    assert!(rx.try_recv().is_err(), "the scheduler outlives the locals");
    drop_on_thread(remote_li);
    assert_eq!(drain(&sink), 1);
    assert_eq!(rx.try_recv(), Ok(()), "the cell scheduler drops once");
    assert!(rx.try_recv().is_err(), "exactly one dealloc token exists");
    assert!(!sink.has_pending());
  }

  // The sink is already gone when the final remote waker drops.
  {
    let sink = WakeDrainQueue::new();
    let (tx, rx) = mpsc::channel();
    let task = RawTask::new_detached(
      PendingFut {
        _drop: OwnerDrop::new(cnt),
      },
      ProbeSched {
        sched: sched(cell, &sink),
        tx: Some(tx),
      },
    );
    let waker_li = [task.waker()];
    let remote_li = clone_remote_li(&waker_li);
    drop(waker_li);
    drop(task);
    assert!(rx.try_recv().is_err(), "the scheduler outlives the locals");
    drop(sink);
    drop_on_thread(remote_li);
    assert_eq!(rx.try_recv(), Ok(()), "the closed inbox frees remotely");
    assert!(rx.try_recv().is_err(), "exactly one dealloc token exists");
  }

  assert_eq!(cnt.get(), 2);
}

#[test]
#[cfg(not(miri))]
fn local_waker_dropped_off_core_after_close_abandons_the_cell() {
  let (cnt, _cnt) = leak_cnt();
  let (cell, _cell) = leak_cell();
  let sink = WakeDrainQueue::new();
  let (tx, rx) = mpsc::channel();
  let task = RawTask::new_detached(
    PendingFut {
      _drop: OwnerDrop::new(cnt),
    },
    ProbeSched {
      sched: sched(cell, &sink),
      tx: Some(tx),
    },
  );
  // The waker is the only reference that outlives the owner.
  let waker = task.waker();
  // Cancelling on the owner thread consumes the stage, so the future is released
  // exactly once before the sink closes.
  task.cancel();
  drop(task);
  run_ready(cell, &sink);
  assert_eq!(cnt.get(), 1, "the owner releases the future once");
  drop(sink);

  // The closed inbox refuses the ticket of the foreign drop, and the local
  // reference that ticket was meant to consume is abandoned: only the owner may
  // touch the non-atomic count, so nothing here can release the cell.
  drop_on_thread(vec![waker]);
  assert_eq!(cnt.get(), 1, "the future is not dropped a second time");
  assert!(
    rx.try_recv().is_err(),
    "the abandoned cell keeps its allocation and its scheduler"
  );
}
