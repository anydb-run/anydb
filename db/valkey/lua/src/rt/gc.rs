//! Call-scoped table tracking and cycle collection.
//!
//! Tables are strong `Rc` handles, so a reference cycle built inside a script
//! local would keep itself alive after the call returns. Every table created
//! while a call scope is active is recorded through a weak handle; when the
//! call ends, the collector marks the tables reachable from values that outlive
//! the call and clears the fields and metatables of the rest. Clearing breaks
//! the cycle without weakening ordinary field references at run time.

use core::cell::{Cell, RefCell};
use std::rc::{Rc, Weak};

use ihash::{HashSet, HashSetExt};

use super::{Closure, Key, Protect, Table, TableRef, Thread, UpCell, Value};

thread_local! {
  /// Tables released by call-scoped collection on the current thread.
  static RECYCLED_CNT: Cell<u64> = const { Cell::new(0) };
  /// Trackers temporarily active during a synchronous execution interval.
  ///
  /// An activation never crosses an `.await`, so an interleaved call on the
  /// same thread cannot observe or pop another call's tracker.
  static ACTIVE_LI: RefCell<Vec<Rc<TableTracker>>> =
    const { RefCell::new(Vec::new()) };
  /// Nesting depth of scopes that suspend table recording.
  static PAUSE_CNT: Cell<u32> = const { Cell::new(0) };
}

/// Number of unreachable tables released on the current thread.
///
/// Retention tests use this counter to assert a script call leaves no table
/// cycle behind instead of growing with the number of invocations.
#[must_use]
pub fn recycled_table_cnt() -> u64 {
  RECYCLED_CNT.with(Cell::get)
}

/// Suspends table recording while a shared prototype is installed.
///
/// Shared prototypes live for the whole core and outlast any single call, so
/// they must never be handed to a call-scoped collector.
pub(crate) struct TrackPause;

impl TrackPause {
  /// Stops recording new tables until the returned guard drops.
  #[must_use]
  pub(crate) fn new() -> Self {
    PAUSE_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
    Self
  }
}

impl Drop for TrackPause {
  fn drop(&mut self) {
    PAUSE_CNT.with(|cnt| cnt.set(cnt.get().saturating_sub(1)));
  }
}

/// RAII ownership of the table tracker for one script call.
///
/// The tracker lives on the guard rather than on a thread-local stack, so
/// concurrent calls on one thread each own their recorded tables. Dropping
/// releases only the tables this call left unreachable, on normal return, on
/// error and on a cancelled future alike.
pub(crate) struct TableScope {
  tracker: Rc<TableTracker>,
}

impl TableScope {
  /// Creates an inactive call-scoped tracker.
  #[must_use]
  pub(crate) fn enter() -> Self {
    Self {
      tracker: Rc::new(TableTracker::default()),
    }
  }

  /// Returns the tracker owned by this call.
  #[must_use]
  pub(crate) fn tracker(&self) -> Rc<TableTracker> {
    Rc::clone(&self.tracker)
  }
}

impl Drop for TableScope {
  fn drop(&mut self) {
    self.tracker.collect();
  }
}

/// RAII activation of one call tracker for a synchronous execution interval.
///
/// The guard must never be held across an `.await`; nested synchronous calls
/// push and pop the same tracker in LIFO order on the current thread.
pub(crate) struct ActiveGuard;

impl Drop for ActiveGuard {
  fn drop(&mut self) {
    ACTIVE_LI.with(|stack| {
      stack.borrow_mut().pop();
    });
  }
}

/// Records one table the current call created.
pub(crate) fn admit_table(table: &TableRef) {
  if PAUSE_CNT.with(Cell::get) > 0 {
    return;
  }
  ACTIVE_LI.with(|stack| {
    if let Some(tracker) = stack.borrow().last() {
      tracker.admit(table);
    }
  });
}

/// Weak handles and surviving roots of one script call.
#[derive(Default)]
pub(crate) struct TableTracker {
  /// Tables created or admitted while the call ran.
  slot_li: RefCell<Vec<Weak<RefCell<Table>>>>,
  /// Values that survive the call, such as registered function callbacks.
  root_li: RefCell<Vec<Value>>,
}

impl TableTracker {
  /// Activates this tracker for a synchronous execution interval.
  #[must_use]
  pub(crate) fn activate(self: &Rc<Self>) -> ActiveGuard {
    ACTIVE_LI.with(|stack| stack.borrow_mut().push(Rc::clone(self)));
    ActiveGuard
  }

  /// Keeps a value that outlives the call alive across collection.
  pub(crate) fn root(&self, value: Value) {
    self.root_li.borrow_mut().push(value);
  }

  fn admit(&self, table: &TableRef) {
    self.slot_li.borrow_mut().push(Rc::downgrade(table));
  }

  fn collect(&self) {
    let marked = {
      let root_li = self.root_li.borrow();
      MarkSet::scan(&root_li)
    };
    for weak in self.slot_li.borrow().iter() {
      let Some(table) = weak.upgrade() else {
        continue;
      };
      if marked.contains(&table) {
        continue;
      }
      let Ok(mut inner) = table.try_borrow_mut() else {
        continue;
      };
      if inner.field_cnt() == 0 && inner.meta().is_none() {
        continue;
      }
      inner.clear();
      drop(inner);
      RECYCLED_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
    }
  }
}

/// Objects reachable from the values that survive one call.
struct MarkSet {
  table_set: HashSet<usize>,
  closure_set: HashSet<usize>,
  cell_set: HashSet<usize>,
  thread_set: HashSet<usize>,
  work_li: Vec<Work>,
}

/// Pending traversal item of one mark pass.
enum Work {
  /// Table whose fields and metatable still need visiting.
  Table(TableRef),
  /// Closure whose upvalues still need visiting.
  Closure(Rc<Closure>),
  /// Upvalue cell whose content still needs visiting.
  Cell(UpCell),
  /// Coroutine or main thread whose state still needs visiting.
  Thread(Rc<RefCell<Thread>>),
}

impl MarkSet {
  fn scan(root_li: &[Value]) -> Self {
    let mut out = Self {
      table_set: HashSet::new(),
      closure_set: HashSet::new(),
      cell_set: HashSet::new(),
      thread_set: HashSet::new(),
      work_li: Vec::new(),
    };
    for value in root_li {
      out.push_value(value.clone());
    }
    while let Some(item) = out.work_li.pop() {
      match item {
        Work::Table(table) => out.visit_table(&table),
        Work::Closure(closure) => {
          for cell in &closure.up_li {
            out.push_cell(Rc::clone(cell));
          }
        }
        Work::Cell(cell) => {
          let value = cell.borrow().clone();
          out.push_value(value);
        }
        Work::Thread(thread) => out.visit_thread(&thread),
      }
    }
    out
  }

  fn contains(&self, table: &TableRef) -> bool {
    self.table_set.contains(&(Rc::as_ptr(table) as usize))
  }

  fn push_value(&mut self, value: Value) {
    match value {
      Value::Table(table) => {
        if self.table_set.insert(Rc::as_ptr(&table) as usize) {
          self.work_li.push(Work::Table(table));
        }
      }
      Value::Func(closure) => {
        if self.closure_set.insert(Rc::as_ptr(&closure) as usize) {
          self.work_li.push(Work::Closure(closure));
        }
      }
      Value::Thread(thread) => {
        if self.thread_set.insert(Rc::as_ptr(&thread) as usize) {
          self.work_li.push(Work::Thread(thread));
        }
      }
      Value::Nil | Value::Bool(_) | Value::Number(_) | Value::Str(_) | Value::Native(_) => {}
    }
  }

  fn push_cell(&mut self, cell: UpCell) {
    if self.cell_set.insert(Rc::as_ptr(&cell) as usize) {
      self.work_li.push(Work::Cell(cell));
    }
  }

  fn visit_table(&mut self, table: &TableRef) {
    let (meta, item_li) = {
      let Ok(inner) = table.try_borrow() else {
        return;
      };
      let meta = inner.meta();
      let mut item_li = Vec::new();
      for (key, value) in inner.entry_li() {
        match key {
          Key::Table(item) => item_li.push(Value::Table(Rc::clone(item))),
          Key::Func(item) => item_li.push(Value::Func(Rc::clone(item))),
          Key::Thread(item) => item_li.push(Value::Thread(Rc::clone(item))),
          Key::Bool(_) | Key::Number(_) | Key::Str(_) | Key::Native(_) => {}
        }
        item_li.push(value.clone());
      }
      (meta, item_li)
    };
    if let Some(meta) = meta {
      self.push_value(Value::Table(meta));
    }
    for item in item_li {
      self.push_value(item);
    }
  }

  fn visit_thread(&mut self, thread: &Rc<RefCell<Thread>>) {
    let (value_li, cell_li) = {
      let Ok(inner) = thread.try_borrow() else {
        return;
      };
      let mut value_li = Vec::new();
      let mut cell_li = Vec::new();
      value_li.extend(inner.yield_li.iter().cloned());
      value_li.extend(inner.ret_li.iter().cloned());
      value_li.extend(inner.entry.iter().cloned());
      for slot in &inner.capture_li {
        value_li.extend(slot.iter().cloned());
      }
      for protect in &inner.pending_protect_li {
        if let Protect::Xpcall(handler) = protect {
          value_li.push(handler.clone());
        }
      }
      for frame in &inner.frame_li {
        value_li.extend(frame.stack.iter().cloned());
        value_li.extend(frame.var_arg_li.iter().cloned());
        cell_li.extend(frame.up_li.iter().cloned());
        for cell in frame.open_up_li.iter().flatten() {
          cell_li.push(Rc::clone(cell));
        }
        for protect in &frame.protect_li {
          if let Protect::Xpcall(handler) = protect {
            value_li.push(handler.clone());
          }
        }
      }
      (value_li, cell_li)
    };
    for cell in cell_li {
      self.push_cell(cell);
    }
    for item in value_li {
      self.push_value(item);
    }
  }
}
