//! A test client keeps the same driver and executor across all three phases.

use anydb_net::Shutdown;
#[cfg(feature = "worker_workerd")]
use anydb_srv::server::node::boot_node_obj;
use anydb_srv::{
  DaemonCfg,
  role::ResolvedRoles,
  server::{
    ListenerHandle, bootstrap::await_listener_li, kv_adapter::NodeKvBackend, node_kv::boot_node_kv,
    obj_adapter::NodeObjStore,
  },
};
use hio::Runtime;

use crate::common::{TestResult, test_ctx, test_err};

pub(super) struct Client {
  pub(super) rt: hio::Runtime,
  stop: Shutdown,
  handle_li: Vec<ListenerHandle>,
}

impl Client {
  pub(super) fn new(label: &str) -> TestResult<Self> {
    let rt = Runtime::new().map_err(|err| test_err(label, err))?;
    Ok(Self {
      rt,
      stop: Shutdown::new(),
      handle_li: Vec::new(),
    })
  }

  #[cfg(feature = "worker_workerd")]
  pub(super) fn obj(&mut self, cfg: &DaemonCfg, roles: ResolvedRoles) -> TestResult<NodeObjStore> {
    let (obj, obj_li) = test_ctx(
      self
        .rt
        .block_on(Box::pin(boot_node_obj(cfg, roles, 0, &self.stop))),
      "obj",
    )?;
    self.handle_li.extend(obj_li);
    let Some(obj) = obj else {
      return Err(test_err("obj store", "missing object store"));
    };
    Ok(obj)
  }

  pub(super) fn kv(
    &mut self,
    cfg: &DaemonCfg,
    roles: ResolvedRoles,
    node_id: u32,
    obj: Option<NodeObjStore>,
  ) -> TestResult<NodeKvBackend> {
    let (kv, kv_li) = test_ctx(
      self.rt.block_on(Box::pin(boot_node_kv(
        cfg, roles, node_id, 0, obj, &self.stop,
      ))),
      "kv",
    )?;
    self.handle_li.extend(kv_li);
    let Some(kv) = kv else {
      return Err(test_err("kv", "missing kv backend"));
    };
    Ok(kv)
  }

  // Retain the stores until the last listener exits and release them on the same driver.
  pub(super) fn drain<T>(self, stores: T) -> TestResult {
    let Self {
      rt,
      stop,
      handle_li,
    } = self;
    let result = rt.block_on(Box::pin(async move {
      stop.trigger();
      let result = await_listener_li(&stop, handle_li).await;
      drop(stores);
      result
    }));
    test_ctx(result, "client listener shutdown")?;
    Ok(())
  }
}
