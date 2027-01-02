//! Regression tests for `GV5_17`: statically typed guard pinning without `Rc<dyn Any>`.

use core::cell::Cell;
use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, DirectBypassReason, DirectTransferProbe, GuardedPinnedSource, PinnedClone,
  PinnedDirectFile, PinnedSource, UnsupportedPinned,
};

struct StaticSource {
  id: u64,
  dropped: Rc<Cell<bool>>,
}

impl Drop for StaticSource {
  fn drop(&mut self) {
    self.dropped.set(true);
  }
}

impl PinnedSource for StaticSource {
  type Duplicate = u64;

  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    PinnedClone::Duplicated(self.id)
  }
}

struct DropCounter(Rc<Cell<usize>>);

impl Drop for DropCounter {
  fn drop(&mut self) {
    self.0.set(self.0.get() + 1);
  }
}

#[test]
fn gv5_17_pinned_direct_file_keeps_concrete_guards_until_last_clone_drops() {
  let src_dropped = Rc::new(Cell::new(false));
  let guard_drops = Rc::new(Cell::new(0_usize));
  let extra_drops = Rc::new(Cell::new(0_usize));

  let base = PinnedDirectFile::new(Rc::new(StaticSource {
    id: 42,
    dropped: Rc::clone(&src_dropped),
  }));
  let with_guard = base.with_guard(DropCounter(Rc::clone(&guard_drops)));
  let wrapped = GuardedPinnedSource::new(with_guard, DropCounter(Rc::clone(&extra_drops)));
  let cloned = wrapped.clone();

  assert!(matches!(
    wrapped.clone_pinned(),
    PinnedClone::Duplicated(42)
  ));
  assert!(matches!(cloned.clone_pinned(), PinnedClone::Duplicated(42)));
  assert!(!src_dropped.get());
  assert_eq!(guard_drops.get(), 0);
  assert_eq!(extra_drops.get(), 0);

  drop(wrapped);
  assert!(!src_dropped.get());
  assert_eq!(guard_drops.get(), 0);
  assert_eq!(extra_drops.get(), 0);

  drop(cloned);
  assert!(src_dropped.get());
  assert_eq!(guard_drops.get(), 1);
  assert_eq!(extra_drops.get(), 1);

  let probe = DirectTransferProbe::Direct {
    file: PinnedDirectFile::new(Rc::new(StaticSource {
      id: 7,
      dropped: Rc::new(Cell::new(false)),
    })),
    file_offset: 0,
    len: 10,
    checksum: Checksum::new(ChecksumAlg::Crc32c, 0),
    bitrot: None,
  };
  let retyped: DirectTransferProbe<UnsupportedPinned> = probe.retype_stream();
  assert!(matches!(
    retyped,
    DirectTransferProbe::StreamTransform {
      reason: DirectBypassReason::Unsupported,
      len: 10,
      ..
    }
  ));
}
