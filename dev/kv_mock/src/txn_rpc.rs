//! Two-phase-commit RPC implementations of the mock client.

use anydb_base::TSO_LOGICAL_BIT;
use anydb_kv::{
  KvError, KvResult, MutOp,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_proto::kvrpcpb;

use super::{
  MockLock, MockTiKvClient, ValueLi, insert_holder, mutation_lock_type, mutation_write_li,
};

impl MockTiKvClient {
  /// Records the lock table written by one prewrite round.
  ///
  /// Prewrite replaces the pessimistic lock of every mutated key and publishes
  /// lock-only and shared-lock mutations, so a concurrent request observes the
  /// same conflict surface as on a real TiKV.
  fn store_prewrite_lock_li(&self, req: &PrewriteReq, min_commit_ts: u64, async_commit: bool) {
    let primary = self.keyspace.pack_key(&req.primary);
    let secondary_li: Vec<Vec<u8>> = req
      .secondary_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut state = self.cluster.state.borrow_mut();
    for entry in req.mutation_li.iter() {
      let physical = self.keyspace.pack_key(&entry.key);
      let value = match entry.op {
        MutOp::Put => Some(entry.value.clone()),
        MutOp::Delete | MutOp::Lock | MutOp::SharedLock => None,
      };
      insert_holder(
        state.lock.entry(physical).or_default(),
        MockLock {
          start_ts: req.start_ts,
          primary: primary.clone(),
          ttl_ms: req.lock_ttl,
          for_update_ts: req.for_update_ts,
          value,
          lock_type: mutation_lock_type(entry.op),
          min_commit_ts,
          use_async_commit: async_commit,
          secondary_li: secondary_li.clone(),
          txn_size: req.txn_size,
        },
      );
    }
  }
}

impl KvTxnRpc for MockTiKvClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.yield_point().await;
    let one_pc = {
      let mut state = self.cluster.state.borrow_mut();
      state.prewrite_call_cnt = state.prewrite_call_cnt.saturating_add(1);
      if let Some(err) = state.prewrite_error_li.pop() {
        return Err(err);
      }
      if state.conflict_once {
        state.conflict_once = false;
        return Err(KvError::Conflict);
      }
      state.one_pc_enabled && req.try_one_pc
    };
    for entry in req.mutation_li.iter() {
      let physical = self.keyspace.pack_key(&entry.key);
      // A pessimistic transaction that holds a lock checks at `for_update_ts`,
      // not at `start_ts`, so the assertions and the conflict probe observe
      // every version up to the effective check timestamp.
      let check_ts = if self.cluster.holds_lock(&physical, req.start_ts) {
        req.for_update_ts.max(req.start_ts)
      } else {
        req.start_ts
      };
      match entry.assertion {
        Some(kvrpcpb::Assertion::Exist) => {
          if self.cluster.get_value(&physical, check_ts).is_none() {
            return Err(KvError::Conflict);
          }
        }
        Some(kvrpcpb::Assertion::NotExist) => {
          if self.cluster.get_value(&physical, check_ts).is_some() {
            return Err(KvError::AlreadyExist);
          }
        }
        Some(kvrpcpb::Assertion::None) | None => {}
      }
      // A version committed after the effective check timestamp, or a lock
      // owned by another transaction, makes the prewrite fail exactly like
      // TiKV; shared lock mutations coexist with other shared holders.
      if self.cluster.has_conflict_kind(
        &physical,
        req.start_ts,
        check_ts,
        entry.op == MutOp::SharedLock,
      ) {
        return Err(KvError::Conflict);
      }
    }
    let write_li = mutation_write_li(&self.keyspace, &req.mutation_li);
    // A server-side commit timestamp comes from TSO, so it must be newer than
    // every start timestamp allocated before the prewrite. An explicit start
    // timestamp outside this cluster's clock keeps the local `start_ts + 1`
    // fallback instead of jumping to the simulator's wall clock.
    let tso_ts = self.cluster.tso_one();
    let same_clock = req.start_ts >> TSO_LOGICAL_BIT == tso_ts >> TSO_LOGICAL_BIT;
    let base_ts = if same_clock {
      tso_ts.max(req.start_ts.saturating_add(1))
    } else {
      req.start_ts.saturating_add(1)
    };
    if one_pc {
      let commit_ts = req.min_commit_ts.max(base_ts);
      self
        .cluster
        .commit_write(write_li, req.start_ts, commit_ts, req.txn_source);
      self.cluster.drop_txn(req.start_ts);
      return Ok(PrewriteResp {
        min_commit_ts: commit_ts,
        one_pc_commit_ts: commit_ts,
        already_committed_ts: 0,
        region_cnt: 1,
      });
    }
    // An async commit is decided once every prewrite succeeds. The response
    // timestamp is what a reader resolves the surviving locks with, so the
    // locks must carry it; when it exceeds the client's upper bound the client
    // falls back to 2PC and the locks stay ordinary locks.
    let min_commit_ts = req.min_commit_ts.max(base_ts);
    let async_commit =
      req.use_async_commit && min_commit_ts != 0 && min_commit_ts <= req.max_commit_ts;
    self
      .cluster
      .prewrite_store_with_source(req.start_ts, write_li, req.txn_source);
    self.store_prewrite_lock_li(&req, min_commit_ts, async_commit);
    Ok(PrewriteResp {
      min_commit_ts,
      one_pc_commit_ts: 0,
      already_committed_ts: 0,
      region_cnt: 1,
    })
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.yield_point().await;
    let (txn_source, reply_loss) = {
      let mut state = self.cluster.state.borrow_mut();
      state.commit_call_cnt = state.commit_call_cnt.saturating_add(1);
      let mut txn_source = 0_u64;
      if let Some(&source) = state.prewrite_txn_source.get(&req.start_ts) {
        txn_source = source;
      }
      let reply_loss = state.commit_reply_loss_li.pop();
      (txn_source, reply_loss)
    };
    let write_li = self.cluster.take_txn_write_li(req.start_ts);
    self.cluster.drop_txn(req.start_ts);
    self
      .cluster
      .commit_write(write_li, req.start_ts, req.commit_ts, txn_source);
    if let Some(err) = reply_loss {
      return Err(err);
    }
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.cluster.drop_txn(req.start_ts);
    Ok(())
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let single = req.force_single && req.key_li.len() <= 1;
    self
      .cluster
      .pessimistic_lock(req, single, &self.keyspace)
      .await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    for key in &req.key_li {
      let physical = self.keyspace.pack_key(key);
      self
        .cluster
        .release_lock(&physical, req.start_ts, req.for_update_ts);
    }
    Ok(())
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    if let Some(commit_ts) = self.cluster.commit_ts_for(req.start_ts) {
      return Ok(CheckSecondaryResp {
        lock_li: Vec::new(),
        commit_ts,
      });
    }
    let lock_li = self
      .cluster
      .txn_lock_li(req.start_ts)
      .into_iter()
      .filter(|lock| req.key_li.is_empty() || req.key_li.contains(&lock.key))
      .collect();
    Ok(CheckSecondaryResp {
      lock_li,
      commit_ts: 0,
    })
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    if let Some(err) = self.cluster.state.borrow_mut().check_txn_error_li.pop() {
      return Err(err);
    }
    let primary = req.primary.clone();
    let (action, commit_ts, lock_ttl, lock) = self.cluster.check_txn_status(req.lock_ts, &primary);
    Ok(CheckTxnStatusResp {
      lock_ttl,
      commit_ts,
      action,
      lock,
    })
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.cluster.resolve_txn(req.start_ts, req.commit_ts);
    Ok(())
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let primary = self.keyspace.pack_key(&req.primary);
    Ok(self.cluster.heartbeat_lock(&primary, req.start_ts, req.ttl))
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    let primary = self.keyspace.pack_key(&req.primary);
    let mut entry_li = Vec::with_capacity(req.mutation_li.len());
    for entry in req.mutation_li.iter() {
      let physical = self.keyspace.pack_key(&entry.key);
      let is_shared = entry.op == MutOp::SharedLock;
      if self
        .cluster
        .has_conflict_kind(&physical, req.start_ts, req.start_ts, is_shared)
      {
        return Err(KvError::Conflict);
      }
      let value = match entry.op {
        MutOp::Put => Some(entry.value.clone()),
        MutOp::Delete | MutOp::Lock | MutOp::SharedLock => None,
      };
      entry_li.push((
        physical,
        value,
        mutation_lock_type(entry.op),
        entry.op != MutOp::Lock && entry.op != MutOp::SharedLock,
      ));
    }
    let mut txn_size = u64::MAX;
    if let Ok(cnt) = u64::try_from(req.mutation_li.len()) {
      txn_size = cnt;
    }
    let mut state = self.cluster.state.borrow_mut();
    for (physical, value, lock_type, writes_data) in entry_li {
      insert_holder(
        state.lock.entry(physical.clone()).or_default(),
        MockLock {
          start_ts: req.start_ts,
          primary: primary.clone(),
          ttl_ms: req.lock_ttl,
          for_update_ts: 0,
          value: value.clone(),
          lock_type,
          min_commit_ts: 0,
          use_async_commit: false,
          secondary_li: Vec::new(),
          txn_size,
        },
      );
      if writes_data {
        state
          .txn_buffer
          .entry(req.start_ts)
          .or_default()
          .insert(physical, value);
      }
    }
    Ok(())
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    Ok(
      req
        .key_li
        .iter()
        .map(|key| {
          let physical = self.keyspace.pack_key(key);
          self
            .cluster
            .txn_buffer_get(req.start_ts, &physical)
            .flatten()
        })
        .collect(),
    )
  }
}
