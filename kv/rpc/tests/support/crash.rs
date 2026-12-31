//! Test-only storage-layer crash injector replacing removed production `CoordFault` hooks.

use core::{
  cell::RefCell,
  future::poll_fn,
  mem,
  pin::pin,
  task::{Poll, Waker},
};
use std::rc::Rc;

use anydb_kv_rpc::{
  ClusterTxnCoord, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease, KvReaderRegReq,
  KvReaderReleaseReq, KvReaderRenewReq, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp, KvTxnBatchGetReq, KvTxnBatchGetResp,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetLeasedReq,
  KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp,
  KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, TxnCommitCtx,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio::PlatDriver;
use hio_exec::{Either, select};
use hlc_clock::{HlcTs, WallClock};

/// Coordinator crash plan configured onto a `CrashGate` for a single `txn_id`.
#[derive(Clone, Copy, Debug)]
pub struct CrashPlan {
  pub allow_commits: usize,
  pub post_commit_park: bool,
}

struct GateInner {
  txn_id: u64,
  plan: CrashPlan,
  armed: bool,
  started: usize,
  finished: usize,
  entered: bool,
  released: bool,
  entered_waker: Option<Waker>,
  done_wakers: Vec<Waker>,
  release_wakers: Vec<Waker>,
}

/// Shared gate coordinating storage-level `txn_commit` interception with coordinator drop.
#[derive(Clone)]
pub struct CrashGate(Rc<RefCell<GateInner>>);

impl CrashGate {
  /// Creates an unarmed gate passing all storage calls directly through.
  pub fn new() -> Self {
    Self(Rc::new(RefCell::new(GateInner {
      txn_id: 0,
      plan: CrashPlan {
        allow_commits: 0,
        post_commit_park: false,
      },
      armed: false,
      started: 0,
      finished: 0,
      entered: false,
      released: false,
      entered_waker: None,
      done_wakers: Vec::new(),
      release_wakers: Vec::new(),
    })))
  }

  fn arm(&self, txn_id: u64, plan: CrashPlan) {
    let mut g = self.0.borrow_mut();
    g.txn_id = txn_id;
    g.plan = plan;
    g.armed = true;
    g.started = 0;
    g.finished = 0;
    g.entered = false;
    g.released = false;
    g.entered_waker = None;
    g.done_wakers.clear();
    g.release_wakers.clear();
  }

  async fn wait_entered(&self) {
    poll_fn(|cx| {
      let mut g = self.0.borrow_mut();
      if g.entered {
        Poll::Ready(())
      } else {
        g.entered_waker = Some(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }

  async fn wait_finished_at_least(&self, target: usize) {
    poll_fn(|cx| {
      let mut g = self.0.borrow_mut();
      if g.finished >= target || g.released {
        Poll::Ready(())
      } else {
        g.done_wakers.push(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }

  async fn wait_release(&self) {
    poll_fn(|cx| {
      let mut g = self.0.borrow_mut();
      if g.released {
        Poll::Ready(())
      } else {
        g.release_wakers.push(cx.waker().clone());
        Poll::Pending
      }
    })
    .await;
  }

  fn release_and_disarm(&self) {
    let (done_wakers, release_wakers) = {
      let mut g = self.0.borrow_mut();
      g.armed = false;
      g.released = true;
      (
        mem::take(&mut g.done_wakers),
        mem::take(&mut g.release_wakers),
      )
    };
    for w in done_wakers {
      w.wake();
    }
    for w in release_wakers {
      w.wake();
    }
  }
}

/// `KvLocalStore` wrapper that simulates coordinator crashes at deterministic `txn_commit` steps.
#[derive(Clone)]
pub struct CrashStore<S> {
  inner: S,
  gate: CrashGate,
}

impl<S> CrashStore<S> {
  /// Wraps `inner` with commit-stage crash interception controlled by `gate`.
  pub fn new(inner: S, gate: CrashGate) -> Self {
    Self { inner, gate }
  }

  async fn signal_entered_and_park(&self) {
    let waker = {
      let mut g = self.gate.0.borrow_mut();
      g.entered = true;
      g.entered_waker.take()
    };
    if let Some(w) = waker {
      w.wake();
    }
    self.gate.wait_release().await;
  }
}

impl<S: KvLocalStore> KvLocalStore for CrashStore<S> {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.inner.get(shard, epoch, key).await
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.put(shard, epoch, key, val).await
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.inner.delete(shard, epoch, key).await
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    self.inner.scan(shard, epoch, req).await
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    self.inner.txn_prepare(shard, epoch, req).await
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    enum Action {
      Pass,
      CommitAndCount,
      CommitThenPark,
      WaitDoneThenPark(usize),
      ParkSilent,
    }

    let action = {
      let mut g = self.gate.0.borrow_mut();
      if g.armed && req.txn_id == g.txn_id {
        let seq = g.started;
        g.started += 1;
        if seq < g.plan.allow_commits {
          if g.plan.post_commit_park && seq + 1 == g.plan.allow_commits {
            Action::CommitThenPark
          } else {
            Action::CommitAndCount
          }
        } else if seq == g.plan.allow_commits {
          Action::WaitDoneThenPark(g.plan.allow_commits)
        } else {
          Action::ParkSilent
        }
      } else {
        Action::Pass
      }
    };

    match action {
      Action::Pass => self.inner.txn_commit(shard, epoch, req).await,
      Action::CommitAndCount => {
        let res = self.inner.txn_commit(shard, epoch, req).await;
        let waiters = {
          let mut g = self.gate.0.borrow_mut();
          g.finished += 1;
          mem::take(&mut g.done_wakers)
        };
        for w in waiters {
          w.wake();
        }
        res
      }
      Action::CommitThenPark => {
        let res = self.inner.txn_commit(shard, epoch, req).await?;
        self.signal_entered_and_park().await;
        Ok(res)
      }
      Action::WaitDoneThenPark(target) => {
        self.gate.wait_finished_at_least(target).await;
        self.signal_entered_and_park().await;
        Err(KvRpcErr::Internal("simulated coordinator crash".into()))
      }
      Action::ParkSilent => {
        self.gate.wait_release().await;
        Err(KvRpcErr::Internal("simulated coordinator crash".into()))
      }
    }
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_abort(shard, epoch, req).await
  }

  async fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    self.inner.txn_status(shard, epoch, req).await
  }

  async fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_unlock(shard, epoch, req).await
  }

  async fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.inner.txn_get(shard, epoch, req).await
  }

  async fn txn_batch_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    self.inner.txn_batch_get(shard, epoch, req).await
  }

  async fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    self
      .inner
      .txn_single_commit(shard, epoch, req, commit_ts)
      .await
  }

  async fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.inner.txn_scan(shard, epoch, req).await
  }

  async fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    self.inner.txn_lock(shard, epoch, req, deadline).await
  }

  async fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.txn_unlock_pess(shard, epoch, req).await
  }

  async fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    self.inner.txn_delete_range(shard, epoch, req).await
  }

  async fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    self.inner.poll_cdc(shard, epoch, req).await
  }

  async fn reader_register(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.inner.reader_register(shard, epoch, req).await
  }

  async fn reader_renew(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    self.inner.reader_renew(shard, epoch, req).await
  }

  async fn reader_release(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    self.inner.reader_release(shard, epoch, req).await
  }

  async fn txn_get_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    self.inner.txn_get_leased(shard, epoch, req).await
  }

  async fn txn_batch_get_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    self.inner.txn_batch_get_leased(shard, epoch, req).await
  }

  async fn txn_scan_leased(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    self.inner.txn_scan_leased(shard, epoch, req).await
  }
}

/// Runs `coord.commit_items(ctx)` until `gate` trips `plan`, then drops the coordinator future.
pub async fn commit_until_crash<S: KvLocalStore + Clone + 'static, W: WallClock + 'static>(
  coord: &ClusterTxnCoord<PlatDriver, S, W>,
  ctx: TxnCommitCtx,
  gate: &CrashGate,
  plan: CrashPlan,
) -> KvRpcErr {
  gate.arm(ctx.txn_id, plan);
  let res = {
    let commit_fut = pin!(coord.commit_items(ctx));
    let crash_fut = pin!(gate.wait_entered());
    select(commit_fut, crash_fut).await
  };
  gate.release_and_disarm();
  match res {
    Either::Left(Ok(_)) => {
      panic!("commit completed unexpectedly before reaching {plan:?}");
    }
    Either::Left(Err(err)) => {
      panic!("commit failed unexpectedly before reaching {plan:?}: {err:?}");
    }
    Either::Right(()) => KvRpcErr::Internal(format!("simulated crash {plan:?}").into()),
  }
}
