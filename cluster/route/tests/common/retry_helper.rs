//! Shared sync/async retry drivers built directly over [`RetryState`] and [`RetrySelector`].

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_cluster_route::{
  ClusterRouter, RetrySelector, RetryState, RouteErr, RouteResult, RouteTarget, StaleInfo,
  StaleStep,
};
use anydb_cluster_topo::TopoDelta;
use anydb_spi_type::{DeadlineMs, ShardId};

pub fn block_on_ready<F: Future>(fut: F) -> F::Output {
  let mut pinned = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(val) = pinned.as_mut().poll(&mut cx) {
      return val;
    }
  }
}

pub async fn retry_async<T, F, Fut, R, RFut>(
  router: &mut ClusterRouter,
  key: &[u8],
  now_ms: DeadlineMs,
  max_retry: u32,
  mut exec: F,
  mut refresh: R,
) -> RouteResult<T>
where
  F: FnMut(RouteTarget) -> Fut,
  Fut: Future<Output = RouteResult<T>>,
  R: FnMut(ShardId) -> RFut,
  RFut: Future<Output = Option<TopoDelta>>,
{
  let mut state = RetryState::new();
  let mut sel = RetrySelector::Key(key);
  loop {
    let target = state.resolve(router, &mut sel, now_ms)?;
    match exec(target).await {
      Ok(val) => return Ok(val),
      Err(RouteErr::StaleEpoch {
        shard,
        expected,
        hint_owner,
      }) => {
        let stale = StaleInfo {
          target,
          shard,
          expected,
          hint_owner,
        };
        if state.prepare_stale(router, &mut sel, stale, now_ms, max_retry)?
          == StaleStep::NeedRefresh
        {
          let applied = match refresh(shard).await {
            Some(d) => state.apply_delta(router, stale.shard, now_ms, d)?,
            None => false,
          };
          state.finish_stale(router, &mut sel, stale, now_ms, applied)?;
        }
      }
      Err(err) => return Err(err),
    }
  }
}

pub fn retry_sync<T, F, R>(
  router: &mut ClusterRouter,
  key: &[u8],
  now_ms: DeadlineMs,
  max_retry: u32,
  mut exec: F,
  mut refresh: R,
) -> RouteResult<T>
where
  F: FnMut(RouteTarget) -> RouteResult<T>,
  R: FnMut(ShardId) -> Option<TopoDelta>,
{
  block_on_ready(retry_async(
    router,
    key,
    now_ms,
    max_retry,
    |target| {
      let res = exec(target);
      async move { res }
    },
    |shard| {
      let d = refresh(shard);
      async move { d }
    },
  ))
}
