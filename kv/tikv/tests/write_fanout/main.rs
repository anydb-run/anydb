#![recursion_limit = "256"]
//! Shared TiKV write fan-out fixture. Each test owns its servers and cache.

#[path = "../support/batch_h2.rs"]
mod batch_h2;
#[path = "../support/mod.rs"]
pub mod support;

mod bounded;
mod regroup;
mod scale;

use std::{cell::RefCell, error::Error, rc::Rc};

use anydb_base::KeyspaceId;
use anydb_kv::{KeyspaceCodec, MutationEntry, TiKvClient, TiKvTransport};
use anydb_kv_proto::{
  errorpb::Error as RegionError,
  kvrpcpb::{BatchRollbackResponse, PessimisticRollbackResponse},
  pdpb::PdRegion,
  tikvpb::{BatchReq, BatchResp, batch_req, batch_resp},
};
use batch_h2::{MockBatchPd, MockBatchStore, StoreHandler, spawn_batch_pd, spawn_batch_store};
use hio::{IoResult, JoinHandle, chan::oneshot::OneshotTx};
use support::{bootstrap_channel, encode, region, seed_region_cache};

fn test_codec() -> KeyspaceCodec {
  KeyspaceCodec::new(KeyspaceId::new(7).expect("valid keyspace"), "ks_7")
}

fn make_key_li(prefix: char, count: usize) -> Vec<Vec<u8>> {
  (0..count)
    .map(|idx| format!("{prefix}{idx:05}").into_bytes())
    .collect()
}

fn make_mutation_li(key_li: &[Vec<u8>], value: &[u8]) -> Vec<MutationEntry> {
  key_li
    .iter()
    .map(|key| MutationEntry::put(key, value))
    .collect()
}

fn rollback_err_batch_resp(req: &BatchReq, region_error: RegionError) -> BatchResp {
  let err = Some(Box::new(region_error));
  let cmd = match req.cmd.as_ref() {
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
    _ => batch_resp::Cmd::Empty(Default::default()),
  };
  BatchResp { cmd: Some(cmd) }
}

fn pd_region(id: u64, start_phys: &[u8], end_phys: &[u8], store_id: u64, version: u64) -> PdRegion {
  // An empty range endpoint is unbounded, not an encoded empty key.
  let bound = |raw: &[u8]| {
    if raw.is_empty() {
      Vec::new()
    } else {
      encode(raw)
    }
  };
  let mut pd = region(id, bound(start_phys), bound(end_phys), store_id);
  pd.region
    .as_mut()
    .and_then(|r| r.region_epoch.as_mut())
    .expect("fixture region has an epoch")
    .version = version;
  pd
}

struct FanoutHarness {
  store: MockBatchStore,
  pd: MockBatchPd,
  pd_region_li: Rc<RefCell<Vec<PdRegion>>>,
  boot_stop: OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
  client: TiKvClient,
  codec: KeyspaceCodec,
}

impl FanoutHarness {
  async fn start(handler: StoreHandler) -> Result<Self, Box<dyn Error>> {
    let codec = test_codec();
    let store = spawn_batch_store(handler)?;
    let pd_region_li = Rc::new(RefCell::new(Vec::new()));
    let pd = spawn_batch_pd(store.addr.clone(), Rc::clone(&pd_region_li)).await?;
    let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
    let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
    let client = transport.client_for(codec.clone());
    Ok(Self {
      store,
      pd,
      pd_region_li,
      boot_stop,
      boot_task,
      client,
      codec,
    })
  }

  fn seed_cache(&self, key_li: &[Vec<u8>]) {
    seed_region_cache(
      &mut self.client.cache().borrow_mut(),
      &self.codec,
      key_li,
      1,
    );
  }

  fn seed(&self, key_li: &[Vec<u8>]) {
    self.seed_cache(key_li);
    let mut pd_li = Vec::with_capacity(key_li.len());
    for (idx, logical_key) in key_li.iter().enumerate() {
      let region_id = u64::try_from(idx + 1).unwrap_or(1);
      let start = if idx == 0 {
        Vec::new()
      } else {
        self.codec.pack_key(logical_key)
      };
      let end = match key_li.get(idx + 1) {
        Some(next) => self.codec.pack_key(next),
        None => Vec::new(),
      };
      pd_li.push(pd_region(region_id, &start, &end, 1, 1));
    }
    *self.pd_region_li.borrow_mut() = pd_li;
  }

  async fn shutdown(self) {
    let _ = self.boot_stop.send(());
    let _ = self.boot_task.await;
    self.pd.shutdown().await;
    self.store.shutdown().await;
  }
}
