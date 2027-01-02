//! Case registry and its registration helpers.

use super::*;
use crate::rt::io_uring_ok;

/// One measurable entry held by the [`Registry`].
pub struct CaseEntry {
  /// Scenario identity shared by every implementation, as `group/name`.
  pub scene: &'static str,
  /// Implementation name of the measured library or runtime.
  pub imp: &'static str,
  /// Unit of the secondary work amount.
  pub work: Work,
  /// Machine readable parameter stamps recorded beside the row.
  pub unit_li: Vec<(&'static str, u64)>,
  /// Conditions this row was measured under.
  pub meta: RowMeta,
  /// Resets long-lived state before a timed batch.
  pub prep: Box<dyn FnMut()>,
  /// Runs `iter` rounds and returns the secondary work amount.
  pub run: Box<dyn FnMut(u64) -> u64>,
  /// Upper bound of the calibration loop; virtual-clock scenes need a far
  /// smaller one, or one batch would grow into millions of spawned tasks.
  pub iter_max: u64,
  /// `false` when the host cannot run this case (its runtime is missing). The
  /// entry still counts for [`Registry::parity`], but the runner reports it as
  /// skipped with its `meta.skip_reason` instead of measuring it, so a host
  /// with fewer kernel facilities reports a marked subset of the case list.
  pub available: bool,
}

/// Static description of a registered case.
pub struct CaseSpec {
  /// Scenario identity shared by every implementation, as `group/name`.
  pub scene: &'static str,
  /// Unit of the secondary work amount.
  pub work: Work,
  /// Machine readable parameter stamps recorded beside the row.
  pub unit_li: Vec<(&'static str, u64)>,
  /// Upper bound of the calibration loop.
  pub iter_max: u64,
}

/// Ordered collection of every registered case.
pub struct Registry {
  /// Entry list, in registration order.
  pub entry_li: Vec<CaseEntry>,
  /// Availability stamped into cases registered while set.
  avail: bool,
  /// Conditions stamped into cases registered while set.
  meta: RowMeta,
  /// Skip reason stamped into unavailable cases registered while set.
  skip_reason: &'static str,
}

impl Registry {
  /// Creates an empty registry.
  pub fn new() -> Self {
    Self {
      entry_li: Vec::new(),
      avail: true,
      meta: RowMeta::default(),
      skip_reason: "",
    }
  }

  /// Whether cases registered now are measured on this host.
  #[inline]
  pub(crate) fn is_available(&self) -> bool {
    self.avail
  }

  /// Reason stamped into cases registered while unavailable.
  #[inline]
  pub(crate) fn skip_reason(&self) -> &'static str {
    self.skip_reason
  }

  /// Marks the cases registered from now on as available on this host or not.
  ///
  /// A case registered while unavailable is recorded for [`Self::parity`] but
  /// its constructor is never called, so a host whose kernel lacks a facility
  /// (such as `io_uring` before Linux 5.1) does not abort the whole run while
  /// the registry is built.
  pub(crate) fn set_available(&mut self, available: bool) {
    self.set_avail(
      available,
      if available { "" } else { "runtime unavailable" },
    );
  }

  /// Like [`Self::set_available`], recording why the cases are unavailable.
  pub(crate) fn set_avail(&mut self, available: bool, reason: &'static str) {
    self.avail = available;
    self.skip_reason = if available { "" } else { reason };
  }

  /// Marks the cases registered by `f` as available, or as skipped when
  /// `io_uring` is missing.
  pub(crate) fn uring_group(&mut self, f: impl FnOnce(&mut Self)) {
    let ok = io_uring_ok();
    self.set_avail(ok, "io_uring unavailable");
    f(self);
    self.set_available(true);
  }

  /// Stamps the conditions of the cases registered from now on.
  pub fn set_meta(&mut self, meta: RowMeta) {
    self.meta = meta;
  }

  /// Meta of one entry, falling back to the implementation name so no row is
  /// published without a version tag and a worker count.
  fn meta_of(&self, imp: &'static str) -> RowMeta {
    if self.meta.version.is_empty() {
      RowMeta::new(imp, "", 1, "none", false)
    } else {
      self.meta.clone()
    }
  }

  /// Records a case that this host cannot run, without constructing its runtime.
  fn stub(
    &mut self,
    scene: &'static str,
    imp: &'static str,
    work: Work,
    unit_li: Vec<(&'static str, u64)>,
  ) {
    self.skip(scene, imp, work, unit_li, self.skip_reason);
  }

  /// Registers a case this host cannot run, using the current metadata or
  /// falling back to `imp` with reason shown in the report.
  pub(crate) fn skip(
    &mut self,
    scene: &'static str,
    imp: &'static str,
    work: Work,
    unit_li: Vec<(&'static str, u64)>,
    reason: &'static str,
  ) {
    let meta = self.meta_of(imp);
    self.entry_li.push(CaseEntry {
      scene,
      imp,
      work,
      unit_li,
      meta: meta.skipped(reason),
      prep: Box::new(|| {}),
      run: Box::new(|_| 0),
      iter_max: 1,
      available: false,
    });
  }

  /// Adds one synchronous case built by `mk`.
  pub fn sync<C, F>(
    &mut self,
    scene: &'static str,
    work: Work,
    unit_li: Vec<(&'static str, u64)>,
    mk: F,
  ) where
    C: SyncCase + 'static,
    F: FnOnce() -> C,
  {
    self.sync_capped(scene, work, unit_li, CAL_MAX, mk);
  }

  /// Adds one fixed-work synchronous case that always measures `iter = 1` per sample.
  pub fn sync_once<C, F>(
    &mut self,
    scene: &'static str,
    work: Work,
    unit_li: Vec<(&'static str, u64)>,
    mk: F,
  ) where
    C: SyncCase + 'static,
    F: FnOnce() -> C,
  {
    self.sync_capped(scene, work, unit_li, 1, mk);
  }

  /// Adds one synchronous case with an explicit calibration ceiling `iter_max`.
  pub fn sync_capped<C, F>(
    &mut self,
    scene: &'static str,
    work: Work,
    unit_li: Vec<(&'static str, u64)>,
    iter_max: u64,
    mk: F,
  ) where
    C: SyncCase + 'static,
    F: FnOnce() -> C,
  {
    if !self.avail {
      self.stub(scene, C::NAME, work, unit_li);
      return;
    }
    let case = Rc::new(RefCell::new(mk()));
    let mut meta = self.meta_of(C::NAME);
    if let Some(profile) = case.borrow().profile_meta() {
      meta = meta.with_profile(profile);
    }
    let prep_case = Rc::clone(&case);
    self.entry_li.push(CaseEntry {
      scene,
      imp: C::NAME,
      work,
      unit_li,
      meta,
      prep: Box::new(move || prep_case.borrow_mut().prep()),
      run: Box::new(move |iter| {
        let work = case.borrow_mut().run(black_box(iter));
        #[cfg(feature = "spin-stats")]
        RUN_WORK.fetch_add(work, AtomicOrdering::Relaxed);
        work
      }),
      iter_max,
      available: true,
    });
  }

  /// Adds one runtime-generic scenario instantiated on adapter `D`.
  ///
  /// The scenario body is a plain function pointer, so one scenario written
  /// against [`Drive`] measures every adapter without duplication.
  pub fn r#async<D, F, M>(&mut self, spec: CaseSpec, f: F, mk: M)
  where
    D: Drive,
    F: Fn(&mut D, u64) -> u64 + 'static,
    M: FnOnce() -> D,
  {
    if !self.avail {
      self.stub(spec.scene, D::NAME, spec.work, spec.unit_li);
      return;
    }
    let mut rt = Box::new(mk());
    self.entry_li.push(CaseEntry {
      scene: spec.scene,
      imp: D::NAME,
      work: spec.work,
      unit_li: spec.unit_li,
      meta: self.meta_of(D::NAME),
      prep: Box::new(|| {}),
      run: Box::new(move |iter| f(&mut *rt, black_box(iter))),
      iter_max: spec.iter_max,
      available: true,
    });
  }

  /// Deterministic fingerprint of the registered case set.
  ///
  /// Hosts merged into one report must agree on it, so a partial re-run
  /// against cached results of a different build fails loudly. The row identity
  /// alone is not enough: a scene whose work unit or unit stamps changed
  /// measures something else under the same `scene/imp` name, so those fields
  /// join the hash and a semantic change cannot be merged with an older result
  /// silently.
  ///
  /// Only names join the hash, never values or the iteration cap. A unit stamp
  /// such as the detected mesh core count legitimately differs between hosts,
  /// and a capability difference (NAPI, io_uring, a platform-only scene) turns
  /// an available case into a stub with a different cap; hashing either would
  /// make two hosts of the same build disagree.
  pub fn parity(&self) -> String {
    let mut id_li: Vec<String> = self
      .entry_li
      .iter()
      .map(|e| {
        let unit = e
          .unit_li
          .iter()
          .map(|(name, _)| *name)
          .collect::<Vec<_>>()
          .join(",");
        format!("{}/{}#{}#{unit}", e.scene, e.imp, e.work.tag())
      })
      .collect();
    id_li.sort_unstable();
    let joined = id_li.join("\n");
    format!("{:016x}", ihash::hash64(joined.as_bytes()))
  }
}

impl Default for Registry {
  fn default() -> Self {
    Self::new()
  }
}

/// Builds the registry with every case the current features provide.
pub fn registry() -> Registry {
  let mut reg = Registry::new();
  case::reg(&mut reg);
  reg
}

/// Builds a registry containing only the `std::net` network scenes.
pub fn std_net_registry() -> Registry {
  let mut reg = Registry::new();
  case::net::std_net_reg(&mut reg);
  reg
}
