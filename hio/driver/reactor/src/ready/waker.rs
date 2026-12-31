//! Per-side parked-waiter list.

use std::{mem, ptr, task::Waker};

/// Side of a socket readiness wait.
#[derive(Clone, Copy)]
pub(crate) enum WaitSide {
  /// Readable side.
  Read,
  /// Writable side.
  Write,
}

/// One parked waiter and its registration generation.
struct Entry {
  /// Generation naming this entry, or zero for an untracked direct poll.
  generation: u64,
  /// Waker of the parked task.
  waker: Waker,
}

/// Waiters parked on one readiness side of a socket.
///
/// Two tasks may wait on the same side, for example concurrent accepts on one
/// listener or a split stream reader. The first waiter stays inline, so the
/// common single-waiter socket allocates nothing, and a second concurrent waiter
/// spills into the vector instead of overwriting the first and losing its wake.
///
/// A tracked wait owns a generation credential and removes its own entry when
/// it completes or is dropped, so a cancelled wait never leaves a waker behind
/// until the next kernel event. An untracked direct poll keeps the older
/// same-task merge, because it has no credential to remove later.
pub(crate) struct WakerLi {
  /// First parked waiter, stored without an allocation.
  first: Option<Entry>,
  /// Additional parked waiters; empty for the common single-waiter side.
  rest_li: Vec<Entry>,
  /// Next generation handed to a tracked wait; zero is reserved for untracked.
  next_gen: u64,
}

impl Default for WakerLi {
  fn default() -> Self {
    Self {
      first: None,
      rest_li: Vec::new(),
      next_gen: 1,
    }
  }
}

/// Whether two waker handles provably name one task.
///
/// Merging needs [`Waker::will_wake`], or an equal `data` payload under an
/// equal vtable pointer. The vtable guard keeps the payload meaningful: one
/// vtable gives `data` one interpretation, and under the executor's dedicated
/// poll vtable that interpretation is the task header. A bare `data` match
/// across different vtables proves nothing — a foreign executor may hand the
/// same static payload to unrelated tasks — so such handles never merge.
#[inline]
fn same_task(old: &Waker, waker: &Waker) -> bool {
  old.will_wake(waker) || (ptr::eq(old.vtable(), waker.vtable()) && old.data() == waker.data())
}

impl WakerLi {
  /// Registers `waker` unless this side already holds an untracked entry for
  /// its task.
  ///
  /// Two handles merge only when they provably name one task: either
  /// [`Waker::will_wake`] says so, or both handles were built under the same
  /// vtable and carry the same `data` payload. The vtable guard is what keeps
  /// `data` meaningful. The workspace executor polls every task with its
  /// `TaskHdr` pointer under one dedicated vtable, so the re-polls of one task
  /// collapse onto one entry and a single wake reaches the task once. A waker
  /// from another executor may attach any meaning to `data` — `Waker::noop`
  /// shares one static payload across every caller — so a bare `data` match
  /// across different vtables would merge unrelated tasks and lose their
  /// wakes.
  ///
  /// Only untracked entries merge: a tracked wait has its own credential and
  /// must stay independently removable. Tracked entries never drop a waker
  /// inside this method, because it runs under the `RefCell` borrow of the
  /// side's waiter list and a waker destructor that synchronously polls the same
  /// socket would re-enter that borrow.
  pub(super) fn park(&mut self, waker: &Waker) {
    if self
      .first
      .iter_mut()
      .chain(self.rest_li.iter_mut())
      .filter(|entry| entry.generation == 0)
      .any(|entry| same_task(&entry.waker, waker))
    {
      return;
    }
    self.push(0, waker.clone());
  }

  /// Registers a tracked wait or updates the live entry its credential names.
  ///
  /// A zero `generation` starts a new registration and stores its generation back.
  /// When the named entry survived, a re-poll only refreshes its waker and
  /// keeps the generation stable, so repeated polls never grow the list. An
  /// entry already released by a kernel event is gone, so the wait registers
  /// again under a fresh generation.
  ///
  /// A replaced waker is returned instead of dropped here, so its destructor
  /// runs after the `RefCell` borrow ends.
  pub(super) fn update_or_park(&mut self, generation: &mut u64, waker: &Waker) -> Option<Waker> {
    if *generation != 0
      && let Some(entry) = self
        .first
        .iter_mut()
        .chain(self.rest_li.iter_mut())
        .find(|entry| entry.generation == *generation)
    {
      if same_task(&entry.waker, waker) {
        return None;
      }
      let old = mem::replace(&mut entry.waker, waker.clone());
      return Some(old);
    }
    let next = self.next_gen;
    self.next_gen = next.checked_add(1).unwrap_or(1);
    self.push(next, waker.clone());
    *generation = next;
    None
  }

  /// Appends one entry, keeping the first inline.
  fn push(&mut self, generation: u64, waker: Waker) {
    let entry = Entry { generation, waker };
    match self.first {
      None => self.first = Some(entry),
      Some(_) => self.rest_li.push(entry),
    }
  }

  /// Removes the entry named by `generation` and returns its waker for release
  /// outside the borrow.
  pub(super) fn remove(&mut self, generation: u64) -> Option<Waker> {
    if generation == 0 {
      return None;
    }
    if let Some(entry) = self.first.take_if(|entry| entry.generation == generation) {
      if let Some(last) = self.rest_li.pop() {
        self.first = Some(last);
      }
      return Some(entry.waker);
    }
    let idx = self
      .rest_li
      .iter()
      .position(|entry| entry.generation == generation)?;
    Some(self.rest_li.swap_remove(idx).waker)
  }

  /// Moves every parked waker into `out`, leaving this side empty.
  pub(super) fn take_all(&mut self, out: &mut Vec<Waker>) {
    out.extend(self.first.take().map(|entry| entry.waker));
    out.extend(self.rest_li.drain(..).map(|entry| entry.waker));
  }
}
