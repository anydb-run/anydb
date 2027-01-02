use core::cell::{Cell, RefCell};
use std::{collections::BTreeMap, rc::Rc};

use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvRpcErr, KvScanItem, KvScanReq, KvTxnAbortReq,
  KvTxnBatchGetItem, KvTxnBatchGetLock, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq,
  KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp,
  KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp,
  KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, TXN_GET_OK, TXN_SCAN_OK,
  TXN_STATUS_COMMITTED,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hlc_clock::{HlcTs, WallClock};

#[derive(Clone)]
pub(crate) struct SharedWallClock(pub(crate) Rc<Cell<u64>>);

impl WallClock for SharedWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) struct WireShardBatchGet {
  pub(crate) shard_id: u64,
  pub(crate) epoch: Option<u64>,
  pub(crate) key_li: Vec<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) struct WireMultiBatchGetReq {
  pub(crate) wire_ver: u16,
  pub(crate) read_ms: u64,
  pub(crate) read_log: u32,
  pub(crate) shard_li: Vec<WireShardBatchGet>,
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) struct WireShardBatchGetResp {
  pub(crate) shard_id: u64,
  pub(crate) err_code: u16,
  pub(crate) err_msg: String,
  pub(crate) item_li: Vec<KvTxnBatchGetItem>,
  pub(crate) lock_li: Vec<KvTxnBatchGetLock>,
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
pub(crate) struct WireMultiBatchGetResp {
  pub(crate) shard_li: Vec<WireShardBatchGetResp>,
}

pub(crate) enum ShardFault {
  StickyErr(KvRpcErr),
  OneShotErr(KvRpcErr),
  LockFirstKey { txn_id: u64, primary_key: Vec<u8> },
}

#[derive(Clone)]
pub(crate) struct BatchCall {
  pub(crate) shard: ShardId,
  pub(crate) keys: Vec<Vec<u8>>,
  pub(crate) ts: (u64, u32),
}

#[derive(Default)]
struct SpyState {
  data: BTreeMap<ShardId, BTreeMap<Vec<u8>, Vec<u8>>>,
  batch_calls: Vec<BatchCall>,
  faults: BTreeMap<ShardId, ShardFault>,
  unlocked_keys: Vec<(ShardId, Vec<Vec<u8>>)>,
}

#[derive(Clone, Default)]
pub(crate) struct SpyNodeStore(Rc<RefCell<SpyState>>);

impl SpyNodeStore {
  pub(crate) fn seed(&self, shard: ShardId, key: &[u8], val: &[u8]) {
    self
      .0
      .borrow_mut()
      .data
      .entry(shard)
      .or_default()
      .insert(key.to_vec(), val.to_vec());
  }

  pub(crate) fn set_fault(&self, shard: ShardId, fault: ShardFault) {
    self.0.borrow_mut().faults.insert(shard, fault);
  }

  pub(crate) fn calls_for(&self, shard: ShardId) -> Vec<BatchCall> {
    self
      .0
      .borrow()
      .batch_calls
      .iter()
      .filter(|call| call.shard == shard)
      .cloned()
      .collect()
  }

  pub(crate) fn reset_calls(&self) {
    let mut st = self.0.borrow_mut();
    st.batch_calls.clear();
    st.unlocked_keys.clear();
  }
}

macro_rules! spy_stub_methods {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty => $body:expr);+ $(;)?) => {$(
    async fn $name(&self, $($arg: $ty),*) -> Result<$ret, KvRpcErr> { $body }
  )+};
}

impl KvLocalStore for SpyNodeStore {
  spy_stub_methods!(
    get(_shard: ShardId, _epoch: Option<Epoch>, _key: &[u8]) -> Option<Vec<u8>> => Ok(None);
    delete(_shard: ShardId, _epoch: Option<Epoch>, _key: Vec<u8>) -> () => Ok(());
    scan(_shard: ShardId, _epoch: Option<Epoch>, _req: &KvScanReq) -> Vec<KvScanItem> => Ok(Vec::new());
    txn_prepare(_s: ShardId, _e: Option<Epoch>, r: KvTxnPrepareReq) -> KvTxnPrepareResp =>
      Ok(KvTxnPrepareResp { observed_ms: r.start_ms, observed_log: r.start_log });
    txn_commit(_s: ShardId, _e: Option<Epoch>, r: KvTxnCommitReq) -> KvTxnCommitResp =>
      Ok(KvTxnCommitResp { commit_ms: r.commit_ms, commit_log: r.commit_log });
    txn_abort(_s: ShardId, _e: Option<Epoch>, _r: KvTxnAbortReq) -> () => Ok(());
    txn_single_commit(_s: ShardId, _e: Option<Epoch>, _r: KvTxnPrepareReq, ts: HlcTs) -> KvTxnCommitResp =>
      Ok(KvTxnCommitResp { commit_ms: ts.physical_ms, commit_log: ts.logical });
    txn_lock(_s: ShardId, _e: Option<Epoch>, _r: KvTxnLockReq, _d: Option<DeadlineMs>) -> KvTxnLockResp =>
      Ok(KvTxnLockResp { lock_ms: 1, lock_log: 0 });
    txn_unlock_pess(_s: ShardId, _e: Option<Epoch>, _r: KvTxnUnlockPessReq) -> () => Ok(());
    txn_delete_range(_s: ShardId, _e: Option<Epoch>, _r: KvTxnDeleteRangeReq) -> KvTxnDeleteRangeResp =>
      Ok(KvTxnDeleteRangeResp { deleted: 0 });
    poll_cdc(_s: ShardId, _e: Option<Epoch>, _r: KvPollCdcReq) -> KvPollCdcResp =>
      Ok(KvPollCdcResp {
        event_li: Vec::new(), next_ms: 0, next_log: 0, next_seq: 0,
        has_more: false, resolved_ms: 0, resolved_log: 0,
      });
  );

  async fn put(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.seed(shard, &key, &val);
    Ok(())
  }

  async fn txn_status(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Ok(KvTxnStatusResp {
      status: TXN_STATUS_COMMITTED,
      commit_ms: 50,
      commit_log: 0,
      expire_ms: 0,
      hlc_now_ms: 100,
      primary_key: Vec::new(),
    })
  }

  async fn txn_unlock(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    self.0.borrow_mut().unlocked_keys.push((shard, req.key_li));
    Ok(())
  }

  async fn txn_get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Ok(KvTxnGetResp {
      state: TXN_GET_OK,
      found: false,
      val: Vec::new(),
      ver_ms: 0,
      ver_log: 0,
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }

  async fn txn_scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: Vec::new(),
      has_more: false,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }

  async fn txn_batch_get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    let mut st = self.0.borrow_mut();
    st.batch_calls.push(BatchCall {
      shard,
      keys: req.key_li.clone(),
      ts: (req.read_ms, req.read_log),
    });
    if let Some(fault) = st.faults.remove(&shard) {
      match fault {
        ShardFault::StickyErr(err) => {
          st.faults.insert(shard, ShardFault::StickyErr(err.clone()));
          return Err(err);
        }
        ShardFault::OneShotErr(err) => return Err(err),
        ShardFault::LockFirstKey {
          txn_id,
          primary_key,
        } => {
          let (mut item_li, mut lock_li) = (Vec::new(), Vec::new());
          for (idx, key) in req.key_li.iter().enumerate() {
            let slot = u32::try_from(idx).map_err(|_| KvRpcErr::Internal("idx overflow".into()))?;
            if idx == 0 {
              lock_li.push(KvTxnBatchGetLock {
                idx: slot,
                key: key.clone(),
                txn_id,
                start_ms: 10,
                start_log: 0,
                primary_key: primary_key.clone(),
                expire_ms: 9_999,
              });
            } else {
              let val = st.data.get(&shard).and_then(|m| m.get(key).cloned());
              item_li.push(KvTxnBatchGetItem {
                idx: slot,
                found: val.is_some(),
                val: val.unwrap_or_default(),
                ver_ms: 1,
                ver_log: 0,
              });
            }
          }
          return Ok(KvTxnBatchGetResp { item_li, lock_li });
        }
      }
    }
    let mut item_li = Vec::with_capacity(req.key_li.len());
    for (idx, key) in req.key_li.iter().enumerate() {
      let slot = u32::try_from(idx).map_err(|_| KvRpcErr::Internal("idx overflow".into()))?;
      let val = st.data.get(&shard).and_then(|m| m.get(key).cloned());
      item_li.push(KvTxnBatchGetItem {
        idx: slot,
        found: val.is_some(),
        val: val.unwrap_or_default(),
        ver_ms: 1,
        ver_log: 0,
      });
    }
    Ok(KvTxnBatchGetResp {
      item_li,
      lock_li: Vec::new(),
    })
  }
}
