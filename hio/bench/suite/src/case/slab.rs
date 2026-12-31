//! Slot table scenarios: the three `hio_slab` tables against the `slab` crate.
//!
//! `Slab` is the plain dense index table, `GenSlab` adds a generation to every
//! handle and `PagedSlab` hands out an in-flight slot with a reclamation-safe
//! key. Each scene compares the same allocate/free or hot lookup operation, so
//! the extra guard of the generation and page layers stays visible instead of
//! being averaged with the plain table.

use std::hint::black_box;

use hio_slab::{GenSlab, PagedGenSlab, PagedSlab, ReadyKey, Slab, SlabKey, SlotKey};

use crate::{
  Registry, RowMeta,
  base::{SyncCase, Work},
  lib_meta::META_HIO_SLAB,
};

/// `slab` crate rows.
#[cfg(feature = "bench-slab")]
const META_SLAB: RowMeta = RowMeta::new("slab 0.4", "bench-slab", 0, "none", false);
/// `slotmap` generational arena rows.
#[cfg(feature = "bench-slotmap")]
const META_SLOTMAP: RowMeta = RowMeta::new("slotmap 1.1", "bench-slotmap", 0, "none", false);
/// Number of live keys the hot lookup scene resolves.
const KEY_CNT: usize = 1024;

/// `slab::Slab` insert and remove of one u64 value.
#[cfg(feature = "bench-slab")]
struct SlabInsertRemove(slab::Slab<u64>);

#[cfg(feature = "bench-slab")]
impl SyncCase for SlabInsertRemove {
  const NAME: &'static str = "slab";
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.0.insert(i);
      black_box(self.0.remove(key));
    }
    iter
  }
}

/// `hio_slab::PagedSlab` allocate and free of one in-flight slot.
struct PagedInsertRemove(PagedSlab);

impl SyncCase for PagedInsertRemove {
  const NAME: &'static str = "hio-slab";
  fn run(&mut self, iter: u64) -> u64 {
    for _ in 0..iter {
      let key: SlotKey = self.0.alloc(0, 0);
      black_box(self.0.free(key));
    }
    iter
  }
}

/// `slab::Slab` hot lookup over pre-inserted keys.
#[cfg(feature = "bench-slab")]
struct SlabLookup(slab::Slab<u64>, Vec<usize>);

#[cfg(feature = "bench-slab")]
impl SyncCase for SlabLookup {
  const NAME: &'static str = "slab";
  fn prep(&mut self) {
    if self.1.is_empty() {
      self.1 = (0..KEY_CNT).map(|_| self.0.insert(7)).collect();
    }
  }
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.1[(i % KEY_CNT as u64) as usize];
      black_box(self.0.get(key));
    }
    iter
  }
}

/// `slotmap::SlotMap` insert and remove of one u64 value.
///
/// `slotmap` keys carry a generation like [`GenSlab`] and [`PagedSlab`], so
/// this row is the fair rival of the guarded tables instead of a plain
/// `slab::Slab` that pays no stale-handle check.
#[cfg(feature = "bench-slotmap")]
struct SlotMapInsertRemove(slotmap::SlotMap<slotmap::DefaultKey, u64>);

#[cfg(feature = "bench-slotmap")]
impl SyncCase for SlotMapInsertRemove {
  const NAME: &'static str = "slotmap";
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.0.insert(i);
      black_box(self.0.remove(key));
    }
    iter
  }
}

/// `slotmap::SlotMap` hot lookup over pre-inserted guarded keys.
#[cfg(feature = "bench-slotmap")]
struct SlotMapLookup(
  slotmap::SlotMap<slotmap::DefaultKey, u64>,
  Vec<slotmap::DefaultKey>,
);

#[cfg(feature = "bench-slotmap")]
impl SyncCase for SlotMapLookup {
  const NAME: &'static str = "slotmap";
  fn prep(&mut self) {
    if self.1.is_empty() {
      self.1 = (0..KEY_CNT).map(|_| self.0.insert(7)).collect();
    }
  }
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.1[(i % KEY_CNT as u64) as usize];
      black_box(self.0.get(key));
    }
    iter
  }
}

/// `hio_slab::PagedSlab` guarded lookup over live keyed slots.
struct PagedLookup(PagedSlab, Vec<SlotKey>);

impl SyncCase for PagedLookup {
  const NAME: &'static str = "hio-slab";
  fn prep(&mut self) {
    if self.1.is_empty() {
      self.1 = (0..KEY_CNT).map(|_| self.0.alloc(0, 0)).collect();
    }
  }
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.1[(i % KEY_CNT as u64) as usize];
      black_box(self.0.get_checked(key));
    }
    iter
  }
}

/// `hio_slab::Slab` dense insert and remove of one u64 value.
struct DenseInsertRemove(Slab<u64>);

impl SyncCase for DenseInsertRemove {
  const NAME: &'static str = "hio-dense";
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.0.insert(i);
      black_box(self.0.remove(key));
    }
    iter
  }
}

/// `hio_slab::Slab` hot lookup over pre-inserted indexes.
struct DenseLookup(Slab<u64>, Vec<u32>);

impl SyncCase for DenseLookup {
  const NAME: &'static str = "hio-dense";
  fn prep(&mut self) {
    if self.1.is_empty() {
      self.1 = (0..KEY_CNT).map(|_| self.0.insert(7)).collect();
    }
  }
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.1[(i % KEY_CNT as u64) as usize];
      black_box(self.0.get(key));
    }
    iter
  }
}

/// `hio_slab::GenSlab` generation-guarded insert and remove.
struct GenInsertRemove(GenSlab<u64>);

impl SyncCase for GenInsertRemove {
  const NAME: &'static str = "hio-gen";
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.0.insert(i);
      black_box(self.0.remove(key));
    }
    iter
  }
}

/// `hio_slab::GenSlab` hot lookup over pre-inserted guarded keys.
struct GenLookup(GenSlab<u64>, Vec<ReadyKey>);

impl SyncCase for GenLookup {
  const NAME: &'static str = "hio-gen";
  fn prep(&mut self) {
    if self.1.is_empty() {
      self.1 = (0..KEY_CNT).map(|_| self.0.insert(7)).collect();
    }
  }
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.1[(i % KEY_CNT as u64) as usize];
      black_box(self.0.get(key));
    }
    iter
  }
}

/// `hio_slab::PagedGenSlab` reclaimable generation-guarded insert and remove.
struct PagedGenInsertRemove(PagedGenSlab<u64>);

impl SyncCase for PagedGenInsertRemove {
  const NAME: &'static str = "hio-paged-gen";
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.0.insert(i);
      black_box(self.0.remove(key));
    }
    iter
  }
}

/// `hio_slab::PagedGenSlab` hot lookup over pre-inserted guarded keys.
struct PagedGenLookup(PagedGenSlab<u64>, Vec<SlabKey>);

impl SyncCase for PagedGenLookup {
  const NAME: &'static str = "hio-paged-gen";
  fn prep(&mut self) {
    if self.1.is_empty() {
      self.1 = (0..KEY_CNT).map(|_| self.0.insert(7)).collect();
    }
  }
  fn run(&mut self, iter: u64) -> u64 {
    for i in 0..iter {
      let key = self.1[(i % KEY_CNT as u64) as usize];
      black_box(self.0.get(key));
    }
    iter
  }
}

/// Registers the slot table scenes.
pub fn reg(reg: &mut Registry) {
  #[cfg(feature = "bench-slab")]
  {
    reg.set_meta(META_SLAB);
    reg.sync("slab/insert_remove", Work::Op, Vec::new(), || {
      SlabInsertRemove(slab::Slab::new())
    });
  }
  #[cfg(feature = "bench-slotmap")]
  {
    reg.set_meta(META_SLOTMAP);
    reg.sync("slab/insert_remove", Work::Op, Vec::new(), || {
      SlotMapInsertRemove(slotmap::SlotMap::new())
    });
  }
  reg.set_meta(META_HIO_SLAB);
  reg.sync("slab/insert_remove", Work::Op, Vec::new(), || {
    PagedInsertRemove(PagedSlab::new())
  });

  let unit = vec![("key_cnt", KEY_CNT as u64)];
  #[cfg(feature = "bench-slab")]
  {
    reg.set_meta(META_SLAB);
    reg.sync("slab/lookup_hot", Work::Op, unit.clone(), || {
      SlabLookup(slab::Slab::new(), Vec::new())
    });
  }
  #[cfg(feature = "bench-slotmap")]
  {
    reg.set_meta(META_SLOTMAP);
    reg.sync("slab/lookup_hot", Work::Op, unit.clone(), || {
      SlotMapLookup(slotmap::SlotMap::new(), Vec::new())
    });
  }
  reg.set_meta(META_HIO_SLAB);
  reg.sync("slab/lookup_hot", Work::Op, unit, || {
    PagedLookup(PagedSlab::new(), Vec::new())
  });

  // Dense index table: the plainest slot table, compared with the same
  // `slab::Slab` baseline as the paged rows above.
  #[cfg(feature = "bench-slab")]
  {
    reg.set_meta(META_SLAB);
    reg.sync("slab/dense_insert_remove", Work::Op, Vec::new(), || {
      SlabInsertRemove(slab::Slab::new())
    });
  }
  reg.set_meta(META_HIO_SLAB);
  reg.sync("slab/dense_insert_remove", Work::Op, Vec::new(), || {
    DenseInsertRemove(Slab::new())
  });

  let unit = vec![("key_cnt", KEY_CNT as u64)];
  #[cfg(feature = "bench-slab")]
  {
    reg.set_meta(META_SLAB);
    reg.sync("slab/dense_lookup_hot", Work::Op, unit.clone(), || {
      SlabLookup(slab::Slab::new(), Vec::new())
    });
  }
  reg.set_meta(META_HIO_SLAB);
  reg.sync("slab/dense_lookup_hot", Work::Op, unit.clone(), || {
    DenseLookup(Slab::new(), Vec::new())
  });

  // Generation-guarded table: the same operations pay the stale-handle guard.
  #[cfg(feature = "bench-slab")]
  {
    reg.set_meta(META_SLAB);
    reg.sync("slab/gen_insert_remove", Work::Op, Vec::new(), || {
      SlabInsertRemove(slab::Slab::new())
    });
  }
  #[cfg(feature = "bench-slotmap")]
  {
    reg.set_meta(META_SLOTMAP);
    reg.sync("slab/gen_insert_remove", Work::Op, Vec::new(), || {
      SlotMapInsertRemove(slotmap::SlotMap::new())
    });
  }
  reg.set_meta(META_HIO_SLAB);
  reg.sync("slab/gen_insert_remove", Work::Op, Vec::new(), || {
    GenInsertRemove(GenSlab::new())
  });

  #[cfg(feature = "bench-slab")]
  {
    reg.set_meta(META_SLAB);
    reg.sync("slab/gen_lookup_hot", Work::Op, unit.clone(), || {
      SlabLookup(slab::Slab::new(), Vec::new())
    });
  }
  #[cfg(feature = "bench-slotmap")]
  {
    reg.set_meta(META_SLOTMAP);
    reg.sync("slab/gen_lookup_hot", Work::Op, unit.clone(), || {
      SlotMapLookup(slotmap::SlotMap::new(), Vec::new())
    });
  }
  reg.set_meta(META_HIO_SLAB);
  reg.sync("slab/gen_lookup_hot", Work::Op, unit.clone(), || {
    GenLookup(GenSlab::new(), Vec::new())
  });

  // Reclaimable paged generation-guarded table: compares page-level reclaimable
  // storage with `slotmap` and `slab::Slab`.
  #[cfg(feature = "bench-slab")]
  {
    reg.set_meta(META_SLAB);
    reg.sync("slab/paged_gen_insert_remove", Work::Op, Vec::new(), || {
      SlabInsertRemove(slab::Slab::new())
    });
  }
  #[cfg(feature = "bench-slotmap")]
  {
    reg.set_meta(META_SLOTMAP);
    reg.sync("slab/paged_gen_insert_remove", Work::Op, Vec::new(), || {
      SlotMapInsertRemove(slotmap::SlotMap::new())
    });
  }
  reg.set_meta(META_HIO_SLAB);
  reg.sync("slab/paged_gen_insert_remove", Work::Op, Vec::new(), || {
    PagedGenInsertRemove(PagedGenSlab::new())
  });

  #[cfg(feature = "bench-slab")]
  {
    reg.set_meta(META_SLAB);
    reg.sync("slab/paged_gen_lookup_hot", Work::Op, unit.clone(), || {
      SlabLookup(slab::Slab::new(), Vec::new())
    });
  }
  #[cfg(feature = "bench-slotmap")]
  {
    reg.set_meta(META_SLOTMAP);
    reg.sync("slab/paged_gen_lookup_hot", Work::Op, unit.clone(), || {
      SlotMapLookup(slotmap::SlotMap::new(), Vec::new())
    });
  }
  reg.set_meta(META_HIO_SLAB);
  reg.sync("slab/paged_gen_lookup_hot", Work::Op, unit, || {
    PagedGenLookup(PagedGenSlab::new(), Vec::new())
  });
  reg.set_meta(RowMeta::default());
}
