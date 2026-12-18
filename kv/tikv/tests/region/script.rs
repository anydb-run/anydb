//! Scripted PD scans and per-command replies for route and retry faults.

use std::{cell::Cell, error::Error, rc::Rc, time::Duration};

use anydb_kv::{RetryCfg, TiKvTransport};
use anydb_kv_proto::{
  metapb::{Peer, Region, RegionEpoch},
  pdpb::PdRegion,
};
use hio::{IoResult, JoinHandle, chan::oneshot::OneshotTx};

pub(super) use super::batch_h2::spawn_batch_store;
use super::{
  batch_h2::{MockBatchPd, MockBatchStore, PdScanHandler, spawn_batch_pd_with},
  support::{bootstrap_channel, encode},
};

pub(super) type TestResult = Result<(), Box<dyn Error>>;

pub(super) fn fast_retry_cfg(max_attempt: u32, max_delay_ms: u64) -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(2),
    max_delay: Duration::from_millis(max_delay_ms),
    max_attempt,
    jitter_pct: 0,
  }
}

pub(super) fn make_pd_region(
  id: u64,
  start_phys: &[u8],
  end_phys: &[u8],
  version: u64,
  leader_peer: Option<Peer>,
) -> PdRegion {
  let start_key = if start_phys.is_empty() {
    Vec::new()
  } else {
    encode(start_phys)
  };
  let end_key = if end_phys.is_empty() {
    Vec::new()
  } else {
    encode(end_phys)
  };
  let voter = Peer {
    id: 1,
    store_id: 1,
    role: 0,
    is_witness: false,
  };
  PdRegion {
    region: Some(Region {
      id,
      start_key,
      end_key,
      region_epoch: Some(RegionEpoch {
        conf_ver: 1,
        version,
      }),
      peer_li: vec![voter],
      ..Default::default()
    }),
    leader: leader_peer,
    ..Default::default()
  }
}

pub(super) fn ready_pd_region(
  id: u64,
  start_phys: &[u8],
  end_phys: &[u8],
  version: u64,
) -> PdRegion {
  make_pd_region(
    id,
    start_phys,
    end_phys,
    version,
    Some(Peer {
      id: 1,
      store_id: 1,
      role: 0,
      is_witness: false,
    }),
  )
}

pub(super) struct ScriptedPd {
  pub transport: TiKvTransport,
  pub scan_cnt: Rc<Cell<usize>>,
  boot_stop: OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
  pd: MockBatchPd,
  store: MockBatchStore,
}

impl ScriptedPd {
  pub async fn shutdown(self) {
    let _ = self.boot_stop.send(());
    let _ = self.boot_task.await;
    self.pd.shutdown().await;
    self.store.shutdown().await;
  }
}

pub(super) async fn spawn_scripted_pd(
  store: MockBatchStore,
  handler: PdScanHandler,
) -> Result<ScriptedPd, Box<dyn Error>> {
  let (pd, scan_cnt) = spawn_batch_pd_with(store.addr.clone(), handler).await?;
  let (boot_stop, boot_task);
  let (boot_ch, stop, task) = bootstrap_channel().await?;
  boot_stop = stop;
  boot_task = task;
  let transport = TiKvTransport::from_pd(Rc::clone(&pd.pd), Rc::new(boot_ch), None);
  Ok(ScriptedPd {
    transport,
    scan_cnt,
    boot_stop,
    boot_task,
    pd,
    store,
  })
}
