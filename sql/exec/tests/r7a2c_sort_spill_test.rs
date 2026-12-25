#![recursion_limit = "256"]

//! r7a2c: spilled sort falls back to in-place sorting when work_mem is exceeded.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  env, error, fs,
  mem::{align_of, size_of},
  process,
};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, Error as ExecError, ExecContext, HioSpillDevice, PhysExec, SortKeySpec, SortedExec,
  SpillBackend, SpillManager, ValuesExec,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;
type SpillSortOutcome = Result<(usize, Vec<DataRow>), Box<dyn error::Error>>;

const WATCH_ROW_CNT: usize = 997;
const WATCH_INDEX_BYTE: usize = WATCH_ROW_CNT * size_of::<usize>();

struct WatchAllocator;

#[derive(Clone, Copy)]
struct WatchState {
  target_byte: usize,
  hit_cnt: usize,
}

thread_local! {
  static WATCH: Cell<WatchState> = const {
    Cell::new(WatchState {
      target_byte: 0,
      hit_cnt: 0,
    })
  };
}

fn update_watch(update: impl FnOnce(&mut WatchState)) {
  match WATCH.try_with(|cell| {
    let mut state = cell.get();
    update(&mut state);
    cell.set(state);
  }) {
    Ok(()) => {}
    Err(_) => {
      // Thread-local state is unavailable during thread teardown; skip counting.
    }
  }
}

fn watch_hit_cnt() -> usize {
  let Ok(hit_cnt) = WATCH.try_with(|cell| cell.get().hit_cnt) else {
    return 0;
  };
  hit_cnt
}

fn watch_target_byte() -> usize {
  let Ok(target_byte) = WATCH.try_with(|cell| cell.get().target_byte) else {
    return 0;
  };
  target_byte
}

// SAFETY: every call is forwarded to the system allocator after updating a
// thread-local counter, so the global allocator contract is preserved.
unsafe impl GlobalAlloc for WatchAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    let target_byte = watch_target_byte();
    if target_byte != 0 && layout.size() == target_byte && layout.align() == align_of::<usize>() {
      update_watch(|state| state.hit_cnt += 1);
    }
    // SAFETY: forwards to the system allocator with the caller's layout.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the caller passes a pointer allocated with the same layout.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static ALLOCATOR: WatchAllocator = WatchAllocator;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn value_exec(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn run_spilled_sort(row_li: Vec<DataRow>) -> SpillSortOutcome {
  let root = env::temp_dir().join(format!("anydb-r7a2c-spill-{}", process::id()));
  fs::create_dir_all(&root)?;
  let spill = SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(root)), 64 * 1024);
  let sorted = SortedExec::new(
    value_exec(vec![SqlType::Int8], row_li),
    vec![SqlType::Int8],
    vec![SortKeySpec::asc(0)],
  )
  .with_work_mem(1)
  .with_spill(spill);
  let mut exec = PhysExec::Sort(Box::new(sorted));
  let rt = Runtime::new()?;
  update_watch(|state| {
    state.target_byte = WATCH_INDEX_BYTE;
    state.hit_cnt = 0;
  });
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
  let result = rt.block_on(Box::pin(async {
    let mut out = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      out.extend(chunk.row_iter());
    }
    Ok::<_, ExecError>(out)
  }));
  update_watch(|state| state.target_byte = 0);
  let out = match result {
    Ok(out) => out,
    Err(err) => return Err(format!("spilled sort failed: {err:?}").into()),
  };
  Ok((watch_hit_cnt(), out))
}

#[test]
fn spilled_sort_skips_temporary_index_buffers() -> TestResult {
  let sorted_row_li: Vec<DataRow> = (0..WATCH_ROW_CNT)
    .map(|value| vec![int(value as i64)])
    .collect();
  let (control_hit_cnt, _) = run_spilled_sort(sorted_row_li)?;
  let shuffled_row_li: Vec<DataRow> = (0..WATCH_ROW_CNT)
    .map(|value| vec![int(((value * 7_919) % WATCH_ROW_CNT) as i64)])
    .collect();
  let (shuffled_hit_cnt, out) = run_spilled_sort(shuffled_row_li)?;
  assert_eq!(out.len(), WATCH_ROW_CNT);
  assert!(out.windows(2).all(|pair| {
    matches!(
      (pair[0].first(), pair[1].first()),
      (Some(OwnedDatum::Int8(left)), Some(OwnedDatum::Int8(right))) if left <= right
    )
  }));
  assert_eq!(
    shuffled_hit_cnt, control_hit_cnt,
    "shuffled spilled sort allocated temporary merge index buffers above work_mem"
  );
  Ok(())
}
