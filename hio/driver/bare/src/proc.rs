//! Isolated task and address-space control over a board hook.
//!
//! A unikernel binds a lightweight task to one core; a hand-written kernel
//! creates a slot with its own page tables. Both cases name the slot by pid and
//! keep the real state behind [`BareProcHook`], so this module only validates
//! the request and maps board failures onto [`BareError`].
//!
//! Standard-stream pipes are board handles: the hook returns them on
//! [`SpawnedProc`], and the driver never invents a pipe it cannot back.

use hio_trait::{IoResult, PathView, ProcSignal, ProcSpawnDriver, SpawnOpt, SpawnedProc};

use crate::{driver::BareDriver, error::BareError};

impl ProcSpawnDriver for BareDriver {
  type RawHandle = u64;

  fn proc_spawn(
    &self,
    program: PathView<'_>,
    opt: &SpawnOpt<'_>,
    inherit_li: &[Self::RawHandle],
  ) -> IoResult<SpawnedProc<Self::RawHandle>> {
    if program.is_empty() {
      return Err(BareError::InvalidInput.into());
    }
    let Some(hook) = self.ext_hook().proc_task else {
      return Err(BareError::Unsupported.into());
    };
    hook.spawn(program.as_bytes(), opt, inherit_li)
  }

  fn proc_kill(&self, pid: u32, sig: ProcSignal) -> IoResult<()> {
    if pid == 0 {
      return Err(BareError::InvalidInput.into());
    }
    let Some(hook) = self.ext_hook().proc_task else {
      return Err(BareError::Unsupported.into());
    };
    hook.signal(pid, sig)
  }
}
