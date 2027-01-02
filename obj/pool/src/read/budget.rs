//! Single-core lock-free read memory budget shared across concurrent pool readers.

use std::rc::Rc;

use anydb_spi_obj::ObjErr;
use hio_sync::{MAX_PERMIT, OwnedSemaphorePermit, Semaphore};

use crate::{
  error::{PoolErr, PoolResult},
  types::DEFAULT_CORE_READ_BUDGET_BYTES,
};

thread_local! {
  static CORE_READ_BUDGET: Rc<Semaphore> =
    Rc::new(Semaphore::new(DEFAULT_CORE_READ_BUDGET_BYTES.min(MAX_PERMIT)));
}

pub(crate) fn new_read_budget(override_bytes: Option<usize>) -> Rc<Semaphore> {
  match override_bytes {
    Some(limit) => Rc::new(Semaphore::new(limit.clamp(1, MAX_PERMIT))),
    None => match CORE_READ_BUDGET.try_with(Rc::clone) {
      Ok(sem) => sem,
      Err(_err) => Rc::new(Semaphore::new(
        DEFAULT_CORE_READ_BUDGET_BYTES.min(MAX_PERMIT),
      )),
    },
  }
}

pub(crate) fn budget_usage(sem: &Semaphore) -> (usize, usize) {
  let limit = sem.limit();
  let avail = sem.available_permit().min(limit);
  (limit.saturating_sub(avail), limit)
}

pub(crate) async fn acquire_read_budget(
  sem: &Rc<Semaphore>,
  bytes: usize,
) -> PoolResult<OwnedSemaphorePermit> {
  let limit = sem.limit();
  if bytes > limit {
    return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
      limit,
      actual: bytes,
    }));
  }
  sem
    .acquire_owned(bytes)
    .await
    .map_err(|_| PoolErr::Obj(ObjErr::Backend("read budget semaphore closed".into())))
}
