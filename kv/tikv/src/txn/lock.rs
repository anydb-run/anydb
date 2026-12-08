//! Pessimistic lock acquisition, waiting and lock-only rollback.

use std::time::{Duration, Instant};

use anydb_base::{TimeoutBudget, TimeoutKind};
use hio::time::sleep;

use super::{MAX_WAIT_PER_ATTEMPT_MS, TiKvTxn};
use crate::{
  backend::{ForceLockResult, KvClient, PessimisticReq, RollbackReq},
  error::{KvError, KvResult},
};

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Acquires pessimistic locks with the bounded `wait_timeout` retry loop.
  pub async fn lock(&mut self, key_li: &[Vec<u8>], nowait: bool) -> KvResult<()> {
    let _ = self.lock_inner(key_li, nowait, false, false).await?;
    Ok(())
  }

  /// Acquires TiKV 9 shared pessimistic locks with the bounded wait loop.
  ///
  /// Shared locks coexist with other shared locks and exclude exclusive ones,
  /// which implements `FOR KEY SHARE` foreign-key protection.
  pub async fn lock_shared(&mut self, key_li: &[Vec<u8>], nowait: bool) -> KvResult<()> {
    let _ = self.lock_inner(key_li, nowait, false, true).await?;
    Ok(())
  }

  /// Acquires pessimistic locks and returns the existing storage value for every key.
  ///
  /// `is_shared` selects a TiKV 9 shared lock, which coexists with other shared
  /// holders and excludes exclusive writers.
  pub async fn lock_and_fetch_li(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
    is_shared: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.lock_inner(key_li, nowait, true, is_shared).await
  }

  async fn lock_inner(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
    return_all: bool,
    is_shared: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.assert_keyspace(self.client.keyspace().id())?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("pessimistic lock without primary"))?;
    let first_lock = self.state.lock_li.is_empty();
    let mut conflict_retry = 0_u32;
    loop {
      let now = Instant::now();
      if let Some(kind) = self.budget.expired_kind(now) {
        return Err(KvError::Timeout(kind));
      }
      let remaining = self.budget.remaining_ms(now);
      let cap = remaining.map_or(MAX_WAIT_PER_ATTEMPT_MS, |ms| {
        ms.min(MAX_WAIT_PER_ATTEMPT_MS)
      });
      let wait_timeout = if nowait || remaining == Some(0) {
        -1
      } else {
        i64::try_from(cap).unwrap_or(1_000)
      };
      // Shared locks never force-lock: they either coexist or wait for the
      // exclusive holder, so the wake-up mode stays normal.
      let force_single =
        !is_shared && key_li.len() == 1 && (!nowait || self.state.wait_on_active_lock);
      let req = PessimisticReq {
        key_li: key_li.to_vec(),
        primary: primary.clone(),
        start_ts: self.state.start_ts,
        lock_ttl: self.state.lock_ttl_ms,
        for_update_ts: self.state.for_update_ts,
        wait_timeout,
        force_single,
        return_value: return_all || force_single,
        first_lock,
        is_shared,
        wait_on_active: self.state.wait_on_active_lock,
        budget: self.budget,
        now,
        request_source: self.request_source.clone(),
      };
      match self.client.pessimistic_lock(req).await {
        Ok(resp) => {
          if !resp.force_li.is_empty() {
            for force in &resp.force_li {
              self.state.for_update_ts = self
                .state
                .for_update_ts
                .max(force.conflict_ts.saturating_add(1));
            }
            self.remember_lock(key_li, is_shared);
            self.start_heartbeat();
            return Ok(if return_all {
              force_value_for_li(key_li, &resp.force_li, &resp.value_li)
            } else {
              Vec::new()
            });
          }
          if resp.conflict_li.is_empty() {
            self.remember_lock(key_li, is_shared);
            self.start_heartbeat();
            return Ok(if return_all {
              resp.value_li
            } else {
              Vec::new()
            });
          }
          if nowait {
            // `NOWAIT` / `SKIP LOCKED` probe one key and never release locks
            // that other statements of this transaction already hold.
            return Err(KvError::KeyLocked(Box::new(resp.conflict_li[0].clone())));
          }
          if remaining == Some(0) {
            return Err(KvError::Timeout(
              self
                .budget
                .expired_kind_or_default(Instant::now(), TimeoutKind::Lock),
            ));
          }
        }
        Err(KvError::KeyLocked(locked)) => {
          if nowait {
            // A failed no-wait probe leaves existing locks untouched.
            return Err(KvError::KeyLocked(locked));
          }
          if remaining == Some(0) {
            return Err(KvError::Timeout(
              self
                .budget
                .expired_kind_or_default(Instant::now(), TimeoutKind::Lock),
            ));
          }
        }
        Err(KvError::Conflict) if self.state.wait_on_active_lock && conflict_retry < 64 => {
          if remaining == Some(0) {
            return Err(KvError::Timeout(
              self
                .budget
                .expired_kind_or_default(Instant::now(), TimeoutKind::Lock),
            ));
          }
          conflict_retry += 1;
          match self.client.tso().await {
            Ok(ts) => self.state.for_update_ts = ts,
            Err(err) => {
              return Err(err);
            }
          }
        }
        Err(err @ (KvError::Deadlock | KvError::Timeout(_))) => {
          return Err(err);
        }
        Err(err) => {
          return Err(err);
        }
      }
      sleep(Duration::from_millis(1)).await;
    }
  }

  /// Releases a subset of held pessimistic locks.
  ///
  /// `ROLLBACK TO SAVEPOINT` uses this to drop only the locks acquired inside
  /// the subtransaction while keeping outer locks alive.
  pub async fn pessimistic_rollback(&mut self, key_li: &[Vec<u8>]) -> KvResult<()> {
    self.assert_keyspace(self.client.keyspace().id())?;
    if key_li.is_empty() {
      return Ok(());
    }
    self
      .client
      .pessimistic_rollback(RollbackReq {
        key_li: key_li.to_vec(),
        start_ts: self.state.start_ts,
        for_update_ts: self.state.for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    self.state.forget_lock_li(key_li);
    self.sync_primary();
    Ok(())
  }

  /// Records successfully acquired locks.
  fn remember_lock(&mut self, key_li: &[Vec<u8>], shared: bool) {
    self.state.remember_lock_li(key_li, shared);
  }
}

/// Maps force-locked values back into `key_li` request order.
fn force_value_for_li(
  key_li: &[Vec<u8>],
  force_li: &[ForceLockResult],
  fallback_li: &[Option<Vec<u8>>],
) -> Vec<Option<Vec<u8>>> {
  key_li
    .iter()
    .enumerate()
    .map(|(idx, key)| {
      force_li.iter().find(|entry| entry.key == *key).map_or_else(
        || fallback_li.get(idx).cloned().flatten(),
        |entry| entry.value.clone(),
      )
    })
    .collect()
}
