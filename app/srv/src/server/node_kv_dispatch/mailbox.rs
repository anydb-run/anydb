//! Per-core bounded concurrent KV/Lock/Rel mailbox servers (`IF87` + `IF148`).

use core::{cell::Cell, future::Future};
use std::rc::Rc;

use anydb_kv_rpc::{KvLocalStore, KvRpcErr, ShardKvStore};
use anydb_net::Shutdown;
use hio::{Either, PlatDriver, select, try_spawn_local_in};
use hio_chan::{MAsyncRx, mpmc};
use hio_sync::{AbortSource, AbortToken, Notify, Semaphore};

use super::super::{
  bootstrap::ListenerHandle, obj_adapter::NodeObjStore, sched::BACKGROUND_GROUP,
};
use super::dispatch::{CoreKvCmd, CoreRelCmd};
use crate::error::{Error, Result};

const MAILBOX_GENERAL_CONCURRENCY: usize = 64;
const MAILBOX_LOCK_CONCURRENCY: usize = 4096;
const MAILBOX_UNBOUNDED_LOCK_CONCURRENCY: usize = 2048;
const MAILBOX_REL_CONCURRENCY: usize = 128;

async fn serve_core_kv_cmd(store: &ShardKvStore<NodeObjStore, PlatDriver>, cmd: CoreKvCmd) {
  match cmd {
    CoreKvCmd::Get {
      shard,
      epoch,
      key,
      reply,
    } => {
      let _ = reply.try_send(store.get(shard, epoch, &key).await);
    }
    CoreKvCmd::Put {
      shard,
      epoch,
      key,
      val,
      reply,
    } => {
      let _ = reply.try_send(store.put(shard, epoch, key, val).await);
    }
    CoreKvCmd::Delete {
      shard,
      epoch,
      key,
      reply,
    } => {
      let _ = reply.try_send(store.delete(shard, epoch, key).await);
    }
    CoreKvCmd::Scan {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.scan(shard, epoch, &req).await);
    }
    CoreKvCmd::TxnGet {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_get(shard, epoch, req).await);
    }
    CoreKvCmd::TxnScan {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_scan(shard, epoch, req).await);
    }
    CoreKvCmd::TxnPrepare {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_prepare(shard, epoch, req).await);
    }
    CoreKvCmd::TxnSingleCommit {
      shard,
      epoch,
      req,
      commit_ts,
      reply,
    } => {
      let _ = reply.try_send(store.txn_single_commit(shard, epoch, req, commit_ts).await);
    }
    CoreKvCmd::TxnStatus {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_status(shard, epoch, req).await);
    }
    CoreKvCmd::TxnDeleteRange {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_delete_range(shard, epoch, req).await);
    }
    CoreKvCmd::TxnLock {
      shard,
      epoch,
      req,
      deadline,
      reply,
    } => {
      let _ = reply.try_send(store.txn_lock(shard, epoch, req, deadline).await);
    }
    CoreKvCmd::PollCdc {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.poll_cdc(shard, epoch, req).await);
    }
  }
}

async fn serve_core_rel_cmd(store: &ShardKvStore<NodeObjStore, PlatDriver>, cmd: CoreRelCmd) {
  match cmd {
    CoreRelCmd::Commit {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_commit(shard, epoch, req).await);
    }
    CoreRelCmd::Abort {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_abort(shard, epoch, req).await);
    }
    CoreRelCmd::Unlock {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_unlock(shard, epoch, req).await);
    }
    CoreRelCmd::UnlockPess {
      shard,
      epoch,
      req,
      reply,
    } => {
      let _ = reply.try_send(store.txn_unlock_pess(shard, epoch, req).await);
    }
  }
}

pub(super) struct OwnedSemPermit {
  sem: Rc<Semaphore>,
}
impl OwnedSemPermit {
  pub(super) fn from_permit(sem: &Rc<Semaphore>, permit: hio_sync::SemaphorePermit<'_>) -> Self {
    permit.forget();
    Self {
      sem: Rc::clone(sem),
    }
  }
}
impl Drop for OwnedSemPermit {
  fn drop(&mut self) {
    self.sem.add_permit(1);
  }
}

struct InFlightGuard {
  cnt: Rc<Cell<usize>>,
  done: Rc<Notify>,
}
impl InFlightGuard {
  fn enter(cnt: &Rc<Cell<usize>>, done: &Rc<Notify>) -> Self {
    cnt.set(cnt.get().saturating_add(1));
    Self {
      cnt: Rc::clone(cnt),
      done: Rc::clone(done),
    }
  }
}
impl Drop for InFlightGuard {
  fn drop(&mut self) {
    let left = self.cnt.get().saturating_sub(1);
    self.cnt.set(left);
    if left == 0 {
      self.done.notify_one();
    }
  }
}

#[derive(Clone)]
struct MailboxLoopCtx {
  store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>,
  stop: Shutdown,
  tok: AbortToken,
  cnt: Rc<Cell<usize>>,
  done: Rc<Notify>,
}

fn spawn_sem_mailbox<C: Send + 'static, F, Fut>(
  ctx: MailboxLoopCtx,
  rx: MAsyncRx<mpmc::Ring<C>>,
  sem: Rc<Semaphore>,
  serve: F,
  label: &str,
) -> Result<ListenerHandle>
where
  F: Fn(Rc<ShardKvStore<NodeObjStore, PlatDriver>>, C) -> Fut + 'static,
  Fut: Future<Output = ()> + 'static,
{
  let serve = Rc::new(serve);
  try_spawn_local_in(BACKGROUND_GROUP, async move {
    while let Either::Right(Ok(cmd)) = select(ctx.stop.wait(), rx.recv()).await {
      let Either::Right(Ok(permit)) = select(ctx.stop.wait(), sem.acquire(1)).await else {
        break;
      };
      let (p, inflight, st, tok, sv) = (
        OwnedSemPermit::from_permit(&sem, permit),
        InFlightGuard::enter(&ctx.cnt, &ctx.done),
        Rc::clone(&ctx.store),
        ctx.tok.clone(),
        Rc::clone(&serve),
      );
      let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
        let (_p, _inflight) = (p, inflight);
        let _ = select(tok.aborted(), sv(st, cmd)).await;
      });
    }
    while let Ok(cmd) = rx.try_recv() {
      drop(cmd);
    }
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn kv {label} mailbox: {err}")))
}

/// Spawns isolated release, lock-wait, and general bounded concurrent KV mailboxes (`IF148`).
pub fn spawn_core_kv_mailbox_loop(
  store: Rc<ShardKvStore<NodeObjStore, PlatDriver>>,
  kv_rx: MAsyncRx<mpmc::Ring<CoreKvCmd>>,
  kv_lock_rx: MAsyncRx<mpmc::Ring<CoreKvCmd>>,
  kv_rel_rx: MAsyncRx<mpmc::Ring<CoreRelCmd>>,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let (general_sem, lock_sem, unbounded_lock_sem, rel_sem) = (
    Rc::new(Semaphore::new(MAILBOX_GENERAL_CONCURRENCY)),
    Rc::new(Semaphore::new(MAILBOX_LOCK_CONCURRENCY)),
    Rc::new(Semaphore::new(MAILBOX_UNBOUNDED_LOCK_CONCURRENCY)),
    Rc::new(Semaphore::new(MAILBOX_REL_CONCURRENCY)),
  );
  let abort_src = AbortSource::new();
  let ctx = MailboxLoopCtx {
    store,
    stop: stop.clone(),
    tok: abort_src.token(),
    cnt: Rc::new(Cell::new(0)),
    done: Rc::new(Notify::new()),
  };
  let rel_h = spawn_sem_mailbox(
    ctx.clone(),
    kv_rel_rx,
    Rc::clone(&rel_sem),
    |s, c| async move { serve_core_rel_cmd(&s, c).await },
    "release",
  )?;
  let gen_h = spawn_sem_mailbox(
    ctx.clone(),
    kv_rx,
    Rc::clone(&general_sem),
    |s, c| async move { serve_core_kv_cmd(&s, c).await },
    "general",
  )?;
  let (lctx, lsem, ulsem) = (
    ctx.clone(),
    Rc::clone(&lock_sem),
    Rc::clone(&unbounded_lock_sem),
  );
  let lock_h = try_spawn_local_in(BACKGROUND_GROUP, async move {
    while let Either::Right(Ok(mut cmd)) = select(lctx.stop.wait(), kv_lock_rx.recv()).await {
      let up = if matches!(&cmd, CoreKvCmd::TxnLock { deadline: None, .. }) {
        match ulsem.try_acquire(1) {
          Ok(p) => Some(OwnedSemPermit::from_permit(&ulsem, p)),
          Err(_) => {
            if let CoreKvCmd::TxnLock { reply, .. } = &mut cmd {
              let _ = reply.try_send(Err(KvRpcErr::Timeout));
            }
            continue;
          }
        }
      } else {
        None
      };
      let lp = if let Ok(p) = lsem.try_acquire(1) {
        OwnedSemPermit::from_permit(&lsem, p)
      } else {
        let Either::Right(Ok(p)) = select(lctx.stop.wait(), lsem.acquire(1)).await else {
          break;
        };
        OwnedSemPermit::from_permit(&lsem, p)
      };
      let (inflight, st, tok) = (
        InFlightGuard::enter(&lctx.cnt, &lctx.done),
        Rc::clone(&lctx.store),
        lctx.tok.clone(),
      );
      let _ = try_spawn_local_in(BACKGROUND_GROUP, async move {
        let (_up, _lp, _inflight) = (up, lp, inflight);
        let _ = select(tok.aborted(), serve_core_kv_cmd(&st, cmd)).await;
      });
    }
    while let Ok(cmd) = kv_lock_rx.try_recv() {
      drop(cmd);
    }
    Ok::<(), Error>(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn kv lock mailbox: {err}")))?;

  try_spawn_local_in(BACKGROUND_GROUP, async move {
    ctx.stop.wait().await;
    abort_src.abort();
    rel_sem.close();
    lock_sem.close();
    unbounded_lock_sem.close();
    general_sem.close();
    let _ = (rel_h.await, lock_h.await, gen_h.await);
    while ctx.cnt.get() > 0 {
      ctx.done.notified().await;
    }
    Ok(())
  })
  .map_err(|err| Error::Server(format!("failed to spawn core kv mailbox loop: {err}")))
}

