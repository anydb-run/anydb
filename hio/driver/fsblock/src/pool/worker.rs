#[cfg(target_os = "macos")]
use core::ptr;
#[cfg(miri)]
use core::sync::atomic::fence;

use super::{job::*, *};

/// Returns one finished buffer to its idle pool, dropping it when the pool is
/// already at [`IDLE_BUF_CAP`].
pub(super) fn recycle_box(state: &mut PoolState, boxed: RecycleBox) {
  match boxed {
    RecycleBox::Path(slot) => {
      if state.path_pool_li.len() < IDLE_BUF_CAP {
        state.path_pool_li.push(IdlePath(slot));
      }
    }
    RecycleBox::Iov(slot) => {
      if state.iov_pool_li.len() < IDLE_BUF_CAP {
        state.iov_pool_li.push(IdleIov(slot));
      }
    }
  }
}

/// Reserves a slot for `op` and hands it to the worker when a ring slot is free.
///
/// Returns the reserved key and whether the job reached the submission ring.
pub(super) fn stage_job(state: &mut PoolState, shared: &PoolShared, op: FsOp) -> (SlotKey, bool) {
  let key = state.slab.alloc(KIND_FS, 0);
  let idx = key.idx as usize;
  if state.outcome_li.len() <= idx {
    state.outcome_li.resize_with(idx + 1, || None);
    state.slot_ring_li.resize(idx + 1, None);
  }
  // A recycled slot index must start without the outcome of its last use.
  state.outcome_li[idx] = None;
  if let Some(entry) = state.orphan_li.get_mut(idx) {
    *entry = None;
  }
  let pushed = push_to_ring(state, shared, key, op, false);
  (key, pushed)
}

/// Hands `key` to the worker, staging it when no ring room is left.
///
/// `fallback_front` keeps the order of jobs pumped from the staging queue and
/// sends fresh submissions to its back. Returns whether the job reached the
/// submission ring.
pub(super) fn push_to_ring(
  state: &mut PoolState,
  shared: &PoolShared,
  key: SlotKey,
  op: FsOp,
  fallback_front: bool,
) -> bool {
  let idx = key.idx as usize;
  let Some(ring_id) = claim_ring(&mut state.ring_free) else {
    stage_back_or_front(state, StagedJob { key, op }, fallback_front);
    return false;
  };
  shared.cancel_li[ring_id as usize].store(false, Ordering::Relaxed);
  if let Some(ring) = state.slot_ring_li.get_mut(idx) {
    *ring = Some(ring_id);
  }
  state.in_flight_cnt += 1;
  // SAFETY: the core that owns this submission ring is its single producer.
  match unsafe { shared.sub_ring.try_push(SubJob { key, ring_id, op }) } {
    Ok(()) => true,
    Err(job) => {
      // A free ring slot always leaves a free ring entry, so this fallback only
      // keeps the job staged instead of losing it.
      release_ring(&mut state.ring_free, ring_id);
      state.in_flight_cnt -= 1;
      if let Some(ring) = state.slot_ring_li.get_mut(idx) {
        *ring = None;
      }
      stage_back_or_front(
        state,
        StagedJob {
          key: job.key,
          op: job.op,
        },
        fallback_front,
      );
      false
    }
  }
}

/// Appends a staged job, or prepends it to preserve the pump order.
pub(super) fn stage_back_or_front(state: &mut PoolState, job: StagedJob, front: bool) {
  let idx = job.key.idx as usize;
  state.staging.push(idx, job, front);
}

/// Moves staged jobs into every ring slot the completion drain freed.
pub(super) fn pump_staging(state: &mut PoolState, shared: &PoolShared) -> bool {
  let mut pushed = false;
  while let Some(staged) = state.staging.pop_front() {
    if !push_to_ring(state, shared, staged.key, staged.op, true) {
      // No ring room is left; the job went back to the front of the queue.
      break;
    }
    pushed = true;
  }
  pushed
}

/// Claims the lowest free ring slot.
pub(super) fn claim_ring(ring_free: &mut [u64; RING_WORD_CNT]) -> Option<u8> {
  let pos = ring_free.iter().position(|&word| word != 0)?;
  let word = ring_free[pos];
  ring_free[pos] = word & (word - 1);
  Some((pos * u64::BITS as usize + word.trailing_zeros() as usize) as u8)
}

/// Returns `ring_id` to the free bitmap.
pub(super) fn release_ring(ring_free: &mut [u64; RING_WORD_CNT], ring_id: u8) {
  let idx = ring_id as usize;
  ring_free[idx / u64::BITS as usize] |= 1u64 << (idx % u64::BITS as usize);
}

/// Runs until the pool shuts down: take a batch, answer it, park on the bell.
pub(super) fn worker_loop(shared: &PoolShared) {
  // The user-initiated class keeps the worker on the performance cores, so a
  // synchronous burst does not pay the cross-cluster wake latency of an
  // efficiency core and keeps the disk computation at full speed.
  #[cfg(target_os = "macos")]
  probe_worker_qos(shared);
  loop {
    let mut worked = false;
    // SAFETY: this worker is the single consumer of its submission ring.
    while let Some(job) = unsafe { shared.sub_ring.try_pop() } {
      worked = true;
      // A cancelled job never ran, and a panicking one cannot report its
      // buffer: both drop the box here on the worker without a leak.
      let (outcome, recycle) = if shared.cancel_li[job.ring_id as usize].load(Ordering::Acquire) {
        shared.skipped_cancel_cnt.fetch_add(1, Ordering::Relaxed);
        (FsOutcome::Cancelled, None)
      } else {
        // A panicking operation must still publish a completion: the core only
        // reclaims a ring slot from the completion ring, so losing this entry
        // would stall every later job of the loop.
        match catch_unwind(AssertUnwindSafe(|| exec_op(job.op))) {
          Ok(done) => done,
          Err(_) => (
            FsOutcome::Err(io::Error::other(TXT_WORKER_PANIC).into()),
            None,
          ),
        }
      };
      let done = DoneJob {
        key: job.key,
        ring_id: job.ring_id,
        outcome,
        recycle,
      };
      // SAFETY: this worker is the single producer of its completion ring.
      match unsafe { shared.done_ring.try_push(done) } {
        Ok(()) => {
          // The first completion of a batch reaches the loop at once; the rest
          // skip the syscall until the core drains and re-arms the flag. The
          // `SeqCst` swap closes the Dekker edge against the core's post-drain
          // recheck, so an entry that skips the wake is always seen there.
          // Miri models the abstract ordering without the StoreLoad barrier the
          // x86 LOCK RMW and the AArch64 RCsc rule provide in hardware, so it
          // needs the explicit fence; release builds keep the hot path free.
          #[cfg(miri)]
          fence(Ordering::SeqCst);
          if !shared.wake_armed.swap(true, Ordering::SeqCst) {
            let _ = shared.wake.wake();
          }
        }
        // A ring slot is only handed out while a completion slot is free, so
        // the completion ring never fills; a debug build rejects the loss.
        Err(_) => debug_assert!(false, "completion ring overflow"),
      }
    }
    if shared.shutdown.load(Ordering::SeqCst) {
      break;
    }
    if worked {
      // A low-depth synchronous burst often enqueues the next job while this
      // batch still runs, so a short bounded probe avoids a park/wake round
      // trip; the loop never spins while idle, keeping its CPU at zero.
      if spin_ready(shared) {
        continue;
      }
    }
    shared.doorbell.arm();
    // `park_until` evaluates its predicate before it sleeps, so a job that
    // arrived while the bell was armed is still picked up here.
    shared
      .doorbell
      .park_until(|| !shared.sub_ring.is_empty() || shared.shutdown.load(Ordering::SeqCst));
    shared.doorbell.disarm();
  }
}

/// Probes the submission ring for a bounded time after a finished batch.
///
/// Returns `true` when the next job or the shutdown signal already arrived, so
/// the caller loops instead of parking. The probe spends the default [`Backoff`]
/// budget, which bounds the cost when the producer stays quiet.
pub(super) fn spin_ready(shared: &PoolShared) -> bool {
  let mut backoff = Backoff::new();
  loop {
    if !shared.sub_ring.is_empty() || shared.shutdown.load(Ordering::Acquire) {
      return true;
    }
    if backoff.is_done() {
      return false;
    }
    backoff.snooze();
  }
}

/// Records the quality-of-service class the worker really runs with.
///
/// The class is a Darwin concept: Linux has no per-thread QoS, so the reported
/// value stays zero there and the field still exists for the shared API.
#[cfg(target_os = "macos")]
pub(super) fn probe_worker_qos(shared: &PoolShared) {
  const QOS_CLASS_USER_INITIATED: c_uint = 0x19;

  unsafe extern "C" {
    fn pthread_set_qos_class_self_np(qos_class: c_uint, relative_priority: c_int) -> c_int;
    fn pthread_get_qos_class_np(
      pthread: libc::pthread_t,
      qos_class: *mut c_uint,
      relative_priority: *mut c_int,
    ) -> c_int;
  }

  // SAFETY: the call only rewrites the QoS class of the calling thread and does
  // not touch caller memory.
  let _ = unsafe { pthread_set_qos_class_self_np(QOS_CLASS_USER_INITIATED, 0) };
  let mut qos: c_uint = 0;
  // SAFETY: the calling thread is queried, `qos` is writable, and the optional
  // relative-priority out-parameter accepts a null pointer.
  let rc = unsafe { pthread_get_qos_class_np(pthread_self(), &raw mut qos, ptr::null_mut()) };
  if rc == 0 {
    shared.worker_qos.store(qos, Ordering::Relaxed);
  }
}

/// Runs one operation on the worker thread.
///
/// The returned buffer is the box the operation held, so the core can put it
/// back into its idle pools instead of allocating on the next burst.
pub(super) fn exec_op(op: FsOp) -> (FsOutcome, Option<RecycleBox>) {
  match op.kind {
    FsOpKind::Task(f) => (f().map_or_else(FsOutcome::Err, FsOutcome::Ok), None),
    FsOpKind::Open {
      path,
      flag,
      mode,
      direct,
      no_cache,
    } => {
      // The duration rides with this open's own outcome, so concurrent opens
      // never read each other's latency and a failure carries no sample.
      let started = Instant::now();
      let outcome = match open_file(path.as_c_str(), flag, mode, direct, no_cache) {
        Ok(fd) => FsOutcome::Opened(fd, elapsed_ns(started)),
        Err(err) => FsOutcome::Err(err),
      };
      (outcome, Some(RecycleBox::Path(path)))
    }
    FsOpKind::Close(fd) => {
      // Dropping the descriptor runs the close here, where a release that
      // blocks on a network file system cannot stall the core.
      drop(fd);
      (FsOutcome::Ok(0), None)
    }
    FsOpKind::ReadAt { fd, ptr, len, off } => (
      pread_at(fd, ptr, len, off).map_or_else(FsOutcome::Err, FsOutcome::Ok),
      None,
    ),
    FsOpKind::WriteAt { fd, ptr, len, off } => (
      pwrite_at(fd, ptr, len, off).map_or_else(FsOutcome::Err, FsOutcome::Ok),
      None,
    ),
    FsOpKind::WriteAppend { fd, ptr, len } => (
      write_append_fd(fd, ptr, len).map_or_else(FsOutcome::Err, FsOutcome::Ok),
      None,
    ),
    FsOpKind::ReadvAt { fd, iov, off } => {
      let outcome = preadv_at(fd, &iov, off).map_or_else(FsOutcome::Err, FsOutcome::Ok);
      (outcome, Some(RecycleBox::Iov(iov)))
    }
    FsOpKind::WritevAt { fd, iov, off } => {
      let outcome = pwritev_at(fd, &iov, off).map_or_else(FsOutcome::Err, FsOutcome::Ok);
      (outcome, Some(RecycleBox::Iov(iov)))
    }
    FsOpKind::WritevAppend { fd, iov } => {
      let outcome = writev_append_fd(fd, &iov).map_or_else(FsOutcome::Err, FsOutcome::Ok);
      (outcome, Some(RecycleBox::Iov(iov)))
    }
  }
}

/// Positional read that retries a signal interruption.
pub(super) fn pread_at(fd: RawFd, dst: *mut u8, len: usize, off: u64) -> IoResult<usize> {
  let off = checked_off(off)?;
  retry_eintr_size(|| {
    // SAFETY: `fd` names the descriptor the caller submitted and `dst` names
    // `len` writable bytes kept alive by the owner of the in-flight slot.
    unsafe { pread(fd, dst.cast::<c_void>(), len, off) }
  })
}

/// Positional write that retries a signal interruption.
pub(super) fn pwrite_at(fd: RawFd, src: *const u8, len: usize, off: u64) -> IoResult<usize> {
  let off = checked_off(off)?;
  retry_eintr_size(|| {
    // SAFETY: `fd` names the descriptor the caller submitted and `src` names
    // `len` readable bytes kept alive by the owner of the in-flight slot.
    unsafe { pwrite(fd, src.cast::<c_void>(), len, off) }
  })
}

/// Positional scatter read that retries a signal interruption.
pub(super) fn preadv_at(fd: RawFd, iov: &IovSet, off: u64) -> IoResult<usize> {
  let off = checked_off(off)?;
  let cnt = segment_cnt(iov)?;
  retry_eintr_size(|| {
    // SAFETY: `fd` names the descriptor the caller submitted, every segment of
    // `iov` names writable bytes kept alive and unaliased by the owner of the
    // in-flight slot, and `cnt` is the length of that table.
    unsafe { preadv(fd, iov.as_ptr(), cnt, off) }
  })
}

/// Positional scatter write that retries a signal interruption.
pub(super) fn pwritev_at(fd: RawFd, iov: &IovSet, off: u64) -> IoResult<usize> {
  let off = checked_off(off)?;
  let cnt = segment_cnt(iov)?;
  retry_eintr_size(|| {
    // SAFETY: `fd` names the descriptor the caller submitted, every segment of
    // `iov` names readable bytes kept alive and unaliased by the owner of the
    // in-flight slot, and `cnt` is the length of that table.
    unsafe { pwritev(fd, iov.as_ptr(), cnt, off) }
  })
}

/// Narrows the segment count to the kernel argument type.
pub(super) fn segment_cnt(iov: &IovSet) -> IoResult<c_int> {
  c_int::try_from(iov.len()).map_err(|_| iov_limit_err())
}

/// Append write that retries a signal interruption.
///
/// The call uses the shared cursor and the `O_APPEND` flag of `fd`, so the
/// kernel places the bytes at the end of the file atomically.
pub(super) fn write_append_fd(fd: RawFd, src: *const u8, len: usize) -> IoResult<usize> {
  retry_eintr_size(|| {
    // SAFETY: `fd` names the descriptor the caller submitted and `src` names
    // `len` readable bytes kept alive by the owner of the in-flight slot.
    unsafe { write(fd, src.cast::<c_void>(), len) }
  })
}

/// Append scatter write that retries a signal interruption.
///
/// The call uses the shared cursor and the `O_APPEND` flag of `fd`, so the
/// kernel appends the whole vector atomically.
pub(super) fn writev_append_fd(fd: RawFd, iov: &IovSet) -> IoResult<usize> {
  let cnt = segment_cnt(iov)?;
  retry_eintr_size(|| {
    // SAFETY: `fd` names the descriptor the caller submitted, every segment of
    // `iov` names readable bytes kept alive and unaliased by the owner of the
    // in-flight slot, and `cnt` is the length of that table.
    unsafe { writev(fd, iov.as_ptr(), cnt) }
  })
}

/// Converts a byte offset the kernel can represent.
pub(super) fn checked_off(off: u64) -> IoResult<off_t> {
  if off > MAX_OFF {
    return Err(range_error());
  }
  Ok(off as off_t)
}

// The detach contract is a deliberate leak, so Miri's leak checker would reject
// this test even though it only exercises the intended behaviour.
