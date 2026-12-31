//! Idempotency lifecycle helpers shielding in-flight mutations from stream cancellation.

use hio_exec::{Either, select, try_spawn_local};
use hio_rpc::{CallCtx, IdemGuard, IdemOutcome};

use crate::{
  proto::{KvRpcErr, encode_err},
  server::{KvLocalStore, dispatch},
};

/// Records a terminal mutation outcome in `guard`, or drops it on transient errors
/// so subsequent retries can re-execute cleanly.
fn commit_idem_outcome(guard: IdemGuard, res: &Result<Vec<u8>, KvRpcErr>) {
  match res {
    Ok(payload) => guard.commit(IdemOutcome::Ok(payload.clone())),
    Err(
      KvRpcErr::StaleEpoch { .. }
      | KvRpcErr::NotHeld(_)
      | KvRpcErr::KeyLocked
      | KvRpcErr::Timeout
      | KvRpcErr::Unavailable(_),
    ) => {
      // Do not cache transient routing, timeout, or lock-contention errors.
      drop(guard);
    }
    Err(err) => {
      let (code, msg) = encode_err(err);
      guard.commit(IdemOutcome::Err {
        code,
        msg: msg.into_boxed_str(),
      });
    }
  }
}

/// Runs an idempotent mutation in a detached local task so RPC stream cancellation
/// never drops `LeaderGuard` mid-WAL-upload or abandons `guard` before commit.
///
/// Returns `None` when `ctx.cancelled()` fires first; the spawned task keeps running
/// and commits or drops `guard` on completion.
pub(super) async fn dispatch_shielded<S: KvLocalStore + Clone + 'static>(
  store: &S,
  ctx: &CallCtx,
  method_id: u32,
  payload: Vec<u8>,
  guard: IdemGuard,
) -> Option<Result<Vec<u8>, KvRpcErr>> {
  let task_store = store.clone();
  let task_ctx = ctx.clone();
  let handle = match try_spawn_local(async move {
    let res = dispatch(&task_store, &task_ctx, method_id, &payload).await;
    commit_idem_outcome(guard, &res);
    res
  }) {
    Ok(handle) => handle,
    Err(err) => {
      return Some(Err(KvRpcErr::Unavailable(
        format!("idempotent dispatch unavailable: {err}").into(),
      )));
    }
  };
  match select(handle, ctx.cancelled()).await {
    Either::Left(Ok(res)) => Some(res),
    Either::Left(Err(err)) => Some(Err(KvRpcErr::Internal(
      format!("idempotent dispatch task aborted: {err}").into(),
    ))),
    Either::Right(()) => None,
  }
}
