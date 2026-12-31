//! Multi-node object harness for `SR1_02` integration tests.

use core::{error::Error as CoreError, time::Duration};
use std::{
  sync::mpsc::{Receiver, Sender, TryRecvError, channel},
  thread::{Builder as ThreadBuilder, JoinHandle},
};

use anydb_net::Shutdown;
use anydb_obj_pool::DriveHealth;
use anydb_spi_obj::{CodecKind, ObjKey, ObjStore, PutCond};
use anydb_srv::{
  config::DaemonCfg,
  role::{CompiledRoleMask, validate_node_roles},
  server::{node_obj::boot_node_obj, obj_adapter::NodeObjStore},
};
use hio::Runtime;
use hio_exec::{sleep, timeout};

type TestResult<T = ()> = Result<T, Box<dyn CoreError>>;

fn raw_overwrite() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

enum NodeCmd {
  Put(String, Vec<u8>, Sender<Result<(), String>>),
  Get(String, Sender<Result<Vec<u8>, String>>),
  HealthLi(Sender<Vec<DriveHealth>>),
  AllShardsPresent(String, Sender<Result<bool, String>>),
  Stop,
}

pub(super) struct NodeHandle {
  cmd_tx: Sender<NodeCmd>,
  thread: JoinHandle<Result<(), String>>,
}

impl NodeHandle {
  fn call<T>(&self, build: impl FnOnce(Sender<T>) -> NodeCmd) -> TestResult<T> {
    let (rtx, rrx) = channel();
    self
      .cmd_tx
      .send(build(rtx))
      .map_err(|_| "send cmd failed")?;
    Ok(rrx.recv().map_err(|_| "recv cmd reply failed")?)
  }

  pub(super) fn put(&self, key: &str, data: Vec<u8>) -> TestResult {
    self
      .call(|r| NodeCmd::Put(key.to_owned(), data, r))?
      .map_err(Into::into)
  }

  pub(super) fn get(&self, key: &str) -> TestResult<Vec<u8>> {
    self
      .call(|r| NodeCmd::Get(key.to_owned(), r))?
      .map_err(Into::into)
  }

  pub(super) fn health_li(&self) -> TestResult<Vec<DriveHealth>> {
    self.call(NodeCmd::HealthLi)
  }

  pub(super) fn all_shards_present(&self, key: &str) -> TestResult<bool> {
    self
      .call(|r| NodeCmd::AllShardsPresent(key.to_owned(), r))?
      .map_err(Into::into)
  }

  pub(super) fn stop(self) -> TestResult {
    let _ = self.cmd_tx.send(NodeCmd::Stop);
    self
      .thread
      .join()
      .map_err(|_| "node thread panicked")?
      .map_err(Into::into)
  }
}

fn start_obj_node(
  cfg: DaemonCfg,
  missing_endpoints: Vec<String>,
) -> TestResult<(Receiver<Result<(), String>>, NodeHandle)> {
  let (ready_tx, ready_rx) = channel::<Result<(), String>>();
  let (cmd_tx, cmd_rx) = channel::<NodeCmd>();
  let thread = ThreadBuilder::new()
    .name(format!(
      "sr1-02-n{}",
      cfg.engine.shared.node_id.unwrap_or(0)
    ))
    .spawn(move || {
      let rt = Runtime::new().map_err(|e| e.to_string())?;
      rt.block_on(Box::pin(async move {
        let roles =
          validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).map_err(|e| e.to_string())?;
        let stop = Shutdown::new();
        let (store_opt, handles) = match boot_node_obj(&cfg, roles, 0, &stop).await {
          Ok(res) => res,
          Err(err) => {
            let _ = ready_tx.send(Err(err.to_string()));
            return Err(err.to_string());
          }
        };
        let Some(store) = store_opt else {
          let _ = ready_tx.send(Err(String::from("boot_node_obj returned None")));
          return Err(String::from("boot_node_obj returned None"));
        };
        let _ = ready_tx.send(Ok(()));

        loop {
          match cmd_rx.try_recv() {
            Ok(NodeCmd::Put(key, data, reply)) => {
              let res = match ObjKey::parse(&key) {
                Ok(k) => store
                  .put(&k, &data, raw_overwrite())
                  .await
                  .map(|_| ())
                  .map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
              };
              let _ = reply.send(res);
            }
            Ok(NodeCmd::Get(key, reply)) => {
              let res = match ObjKey::parse(&key) {
                Ok(k) => store
                  .get(&k)
                  .await
                  .map(|o| o.data)
                  .map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
              };
              let _ = reply.send(res);
            }
            Ok(NodeCmd::HealthLi(reply)) => {
              let out = match &store {
                NodeObjStore::Pool(pool, _) => missing_endpoints
                  .iter()
                  .map(|ep| pool.drive_health(ep))
                  .collect(),
                _ => Vec::new(),
              };
              let _ = reply.send(out);
            }
            Ok(NodeCmd::AllShardsPresent(key, reply)) => {
              let _ = reply.send(all_shards_present_on(&store, &key).await);
            }
            Ok(NodeCmd::Stop) | Err(TryRecvError::Disconnected) => break,
            Err(TryRecvError::Empty) => sleep(Duration::from_millis(10)).await,
          }
        }
        stop.trigger();
        for mut h in handles {
          if timeout(Duration::from_secs(2), &mut h).await.is_err() {
            h.abort();
          }
        }
        Ok(())
      }))
    })?;
  Ok((ready_rx, NodeHandle { cmd_tx, thread }))
}

pub(super) fn spawn_obj_node(
  cfg: DaemonCfg,
  missing_endpoints: Vec<String>,
) -> TestResult<NodeHandle> {
  let (ready_rx, handle) = start_obj_node(cfg, missing_endpoints)?;
  match ready_rx.recv().map_err(|_| "node ready chan closed")? {
    Ok(()) => Ok(handle),
    Err(err) => {
      let _ = handle.stop();
      Err(err.into())
    }
  }
}

pub(super) fn spawn_obj_nodes_parallel(
  items: Vec<(DaemonCfg, Vec<String>)>,
) -> TestResult<Vec<NodeHandle>> {
  let started = items
    .into_iter()
    .map(|(cfg, missing)| start_obj_node(cfg, missing))
    .collect::<TestResult<Vec<_>>>()?;
  let mut ready = Vec::with_capacity(started.len());
  let mut first_err: Option<Box<dyn CoreError>> = None;
  for (ready_rx, handle) in started {
    match ready_rx.recv().map_err(|_| "node ready chan closed") {
      Ok(Ok(())) => ready.push(handle),
      Ok(Err(err)) => {
        first_err.get_or_insert_with(|| err.into());
        let _ = handle.stop();
      }
      Err(err) => {
        first_err.get_or_insert_with(|| err.into());
        let _ = handle.stop();
      }
    }
  }
  if let Some(err) = first_err {
    for h in ready {
      let _ = h.stop();
    }
    return Err(err);
  }
  Ok(ready)
}

async fn all_shards_present_on(store: &NodeObjStore, key: &str) -> Result<bool, String> {
  let k = ObjKey::parse(key).map_err(|e| e.to_string())?;
  let NodeObjStore::Pool(pool, _) = store else {
    return Ok(false);
  };
  let Some(plan) = pool
    .inspect_ec_heal_plan(&k)
    .await
    .map_err(|e| e.to_string())?
  else {
    return Ok(false);
  };
  for chunk in &plan.chunks {
    for (drv, sk) in plan.drive_li.iter().zip(&chunk.shard_key_li) {
      if drv.head(sk).await.is_err() {
        return Ok(false);
      }
    }
  }
  Ok(!plan.chunks.is_empty())
}
