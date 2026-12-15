//! Shared H2 mock-store harness and overload fault helpers for r7k2 tests.

use std::{
  cell::RefCell,
  error::Error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{FlowError, KeyspaceId, TimeoutBudget};
use anydb_kv::{
  GetReq, KeyspaceCodec, KvError, LocalRegionCache, ReadMode, RetryCfg, TiKvClient, TiKvTransport,
};
use anydb_kv_proto::{
  errorpb::{Error as RegionError, ServerIsBusy, UndeterminedResult},
  kvrpcpb::{
    BatchRollbackResponse, CheckSecondaryLocksResponse, CheckTxnStatusResponse, CommitResponse,
    FlushResponse, GetResponse, PessimisticLockResponse, PessimisticRollbackResponse,
    PrewriteResponse, ResolveLockResponse,
  },
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use hio::{IoResult, JoinHandle, chan::oneshot::OneshotTx};

use crate::{
  batch_h2::{
    MockBatchPd, MockBatchStore, StoreHandler, seed_region_cache, spawn_batch_pd, spawn_batch_store,
  },
  support::bootstrap_channel,
};

/// Maximum attempts configured by the overload tests.
pub const MAX_ATTEMPT: u32 = 3;

/// Keyspace codec shared by the overload tests.
pub fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(8).expect("valid keyspace"), "ks_r7k2")
}

/// Fast retry policy used by the fault-injection tests.
pub fn retry_cfg(max_attempt: u32) -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(1),
    max_delay: Duration::from_millis(4),
    max_attempt,
    jitter_pct: 0,
  }
}

/// Retry policy with an explicit backoff ceiling for deadline and abort tests.
pub fn busy_backoff_cfg(max_attempt: u32, max_delay_ms: u64) -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(1),
    max_delay: Duration::from_millis(max_delay_ms),
    max_attempt,
    jitter_pct: 0,
  }
}

fn busy_err(backoff_ms: u64) -> Option<Box<RegionError>> {
  Some(Box::new(RegionError {
    server_is_busy: Some(Box::new(ServerIsBusy {
      reason: String::from("resource control rejected"),
      backoff_ms,
      estimated_wait_ms: 0,
      applied_index: 0,
    })),
    ..RegionError::default()
  }))
}

/// Builds an apply-result-undetermined region error for a lost commit reply.
pub fn undetermined_err() -> Option<Box<RegionError>> {
  Some(Box::new(RegionError {
    undetermined_result: Some(Box::new(UndeterminedResult {
      message: String::from("apply result lost"),
    })),
    ..RegionError::default()
  }))
}

/// Builds the matching `ServerIsBusy` response for any batch command.
pub fn busy_batch_resp(req: &BatchReq, backoff_ms: u64) -> BatchResp {
  let err = busy_err(backoff_ms);
  let cmd = match req.cmd.as_ref() {
    Some(batch_req::Cmd::Get(_)) => batch_resp::Cmd::Get(GetResponse {
      region_error: err,
      ..GetResponse::default()
    }),
    Some(batch_req::Cmd::Prewrite(_)) => batch_resp::Cmd::Prewrite(PrewriteResponse {
      region_error: err,
      ..PrewriteResponse::default()
    }),
    Some(batch_req::Cmd::Commit(_)) => batch_resp::Cmd::Commit(CommitResponse {
      region_error: err,
      ..CommitResponse::default()
    }),
    Some(batch_req::Cmd::PessimisticLock(_)) => {
      batch_resp::Cmd::PessimisticLock(PessimisticLockResponse {
        region_error: err,
        ..PessimisticLockResponse::default()
      })
    }
    Some(batch_req::Cmd::Flush(_)) => batch_resp::Cmd::Flush(FlushResponse {
      region_error: err,
      ..FlushResponse::default()
    }),
    Some(batch_req::Cmd::BatchRollback(_)) => {
      batch_resp::Cmd::BatchRollback(BatchRollbackResponse {
        region_error: err,
        ..BatchRollbackResponse::default()
      })
    }
    Some(batch_req::Cmd::PessimisticRollback(_)) => {
      batch_resp::Cmd::PessimisticRollback(PessimisticRollbackResponse {
        region_error: err,
        ..PessimisticRollbackResponse::default()
      })
    }
    Some(batch_req::Cmd::ResolveLock(_)) => batch_resp::Cmd::ResolveLock(ResolveLockResponse {
      region_error: err,
      ..ResolveLockResponse::default()
    }),
    Some(batch_req::Cmd::CheckSecondaryLocks(_)) => {
      batch_resp::Cmd::CheckSecondaryLocks(CheckSecondaryLocksResponse {
        region_error: err,
        ..CheckSecondaryLocksResponse::default()
      })
    }
    Some(batch_req::Cmd::CheckTxnStatus(_)) => {
      batch_resp::Cmd::CheckTxnStatus(CheckTxnStatusResponse {
        region_error: err,
        ..CheckTxnStatusResponse::default()
      })
    }
    _ => batch_resp::Cmd::Empty(Default::default()),
  };
  BatchResp { cmd: Some(cmd) }
}

/// H2 mock store, scripted PD and a client seeded with the test route.
pub struct Harness {
  pub store: MockBatchStore,
  pd: MockBatchPd,
  boot_stop: OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
  pub client: TiKvClient,
  pub codec: KeyspaceCodec,
}

impl Harness {
  /// Starts the mock peers and seeds the cache with one region per key.
  pub async fn start(
    handler: StoreHandler,
    key_li: &[Vec<u8>],
    cfg: RetryCfg,
  ) -> Result<Self, Box<dyn Error>> {
    let codec = test_codec();
    let store = spawn_batch_store(handler)?;
    // No regions in PD: any cache eviction forces a refresh miss instead of
    // silently reseeding the same route.
    let pd_region_li = Rc::new(RefCell::new(Vec::new()));
    let pd = spawn_batch_pd(store.addr.clone(), pd_region_li).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(codec.clone()).with_retry_cfg(cfg);
    let harness = Self {
      store,
      pd,
      boot_stop,
      boot_task,
      client: client.clone(),
      codec,
    };
    harness.reseed(key_li);
    Ok(harness)
  }

  /// Replaces and reseeds the region cache for `key_li`.
  pub fn reseed(&self, key_li: &[Vec<u8>]) {
    let mut cache = self.client.cache().borrow_mut();
    *cache = LocalRegionCache::new(64);
    seed_region_cache(&mut cache, &self.codec, key_li, 1);
  }

  /// Whether every region of `key_li` is still resident with its key inside.
  pub fn cache_has(&self, key_li: &[Vec<u8>]) -> bool {
    let cache = self.client.cache().borrow();
    key_li.iter().enumerate().all(|(idx, key)| {
      let region_id = (idx + 1) as u64;
      cache
        .by_id(region_id)
        .is_some_and(|meta| meta.contains(&self.codec.pack_key(key)))
    })
  }

  /// Request count observed for one region.
  pub fn region_cnt(&self, region_id: u64) -> usize {
    self
      .store
      .stat
      .region_li
      .borrow()
      .iter()
      .filter(|id| **id == region_id)
      .count()
  }

  /// Stops the mock peers and bootstrap channel.
  pub async fn shutdown(self) {
    // Shutdown is best-effort; the peer or bootstrap task may already be gone.
    let _stop_sent = self.boot_stop.send(());
    let _task_joined = self.boot_task.await;
    self.pd.shutdown().await;
    self.store.shutdown().await;
  }
}

/// Builds a point-read request for one logical key.
pub fn get_req(key: &[u8]) -> GetReq {
  GetReq {
    key_li: vec![key.to_vec()],
    ts: 100,
    mode: ReadMode::Leader,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
    request_source: None,
  }
}

/// Asserts overload exhaustion surfaced without a regroupable region error.
pub fn assert_busy_exhausted(err: &KvError) {
  assert!(
    matches!(err, KvError::Flow(FlowError::RetryExhausted)),
    "overload exhaustion must not surface as a regroupable region error: {err:?}"
  );
}
