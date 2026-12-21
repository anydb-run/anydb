//! Peer object-storage client with zero-serialization local short-circuit.

use std::{cell::Cell, time::Duration};

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutMode, RangeSpec};
use hio_rpc::{RpcClient, RpcErr};
use hio_trait::UdpDriver;

use crate::proto::{
  BytesResp, DeleteResp, FenceReq, FenceResp, KeyReq, ListReq, ListResp, M_DELETE, M_FENCE_EPOCH,
  M_GET, M_HEAD, M_LIST_PREFIX, M_PUT, M_RANGE_READ, MetaMsg, PutReq, RangeReq, SVC_OBJ,
  decode_obj_err,
};

enum Target<D: UdpDriver, S> {
  Local(S),
  Remote {
    client: RpcClient<D>,
    timeout: Duration,
  },
}

/// [`ObjStore`] client routing local nodes directly without `icode` or network I/O.
pub struct PeerObjClient<D: UdpDriver, S> {
  target: Target<D, S>,
  short_circuit_cnt: Cell<u64>,
  remote_rpc_cnt: Cell<u64>,
}

impl<D: UdpDriver + 'static, S: ObjStore> PeerObjClient<D, S> {
  /// Creates a local short-circuit client bypassing `hio_rpc` and `icode`.
  pub fn local(store: S) -> Self {
    Self {
      target: Target::Local(store),
      short_circuit_cnt: Cell::new(0),
      remote_rpc_cnt: Cell::new(0),
    }
  }

  /// Creates a remote client communicating over `hio_rpc`.
  pub fn remote(client: RpcClient<D>, timeout: Duration) -> Self {
    Self {
      target: Target::Remote { client, timeout },
      short_circuit_cnt: Cell::new(0),
      remote_rpc_cnt: Cell::new(0),
    }
  }

  /// Number of operations served directly on the local node without serialization.
  pub fn short_circuit_cnt(&self) -> u64 {
    self.short_circuit_cnt.get()
  }

  /// Number of operations dispatched over remote `hio_rpc`.
  pub fn remote_rpc_cnt(&self) -> u64 {
    self.remote_rpc_cnt.get()
  }
}

impl<D: UdpDriver + 'static, S: ObjStore> ObjStore for PeerObjClient<D, S> {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.put(key, data, mode).await
      }
      Target::Remote { client, timeout } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = PutReq::from_args(key, data, &mode);
        let meta: MetaMsg = client
          .unary(SVC_OBJ, M_PUT, &req, Some(*timeout))
          .await
          .map_err(map_err)?;
        meta.into_meta()
      }
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.get(key).await
      }
      Target::Remote { client, timeout } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = KeyReq {
          key: key.as_str().to_owned(),
        };
        let resp: BytesResp = client
          .unary(SVC_OBJ, M_GET, &req, Some(*timeout))
          .await
          .map_err(map_err)?;
        Ok(resp.data)
      }
    }
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.range_read(key, range).await
      }
      Target::Remote { client, timeout } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = RangeReq {
          key: key.as_str().to_owned(),
          off: range.off,
          len: range.len,
        };
        let resp: BytesResp = client
          .unary(SVC_OBJ, M_RANGE_READ, &req, Some(*timeout))
          .await
          .map_err(map_err)?;
        Ok(resp.data)
      }
    }
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.head(key).await
      }
      Target::Remote { client, timeout } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = KeyReq {
          key: key.as_str().to_owned(),
        };
        let meta: MetaMsg = client
          .unary(SVC_OBJ, M_HEAD, &req, Some(*timeout))
          .await
          .map_err(map_err)?;
        meta.into_meta()
      }
    }
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.delete(key).await
      }
      Target::Remote { client, timeout } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = KeyReq {
          key: key.as_str().to_owned(),
        };
        let resp: DeleteResp = client
          .unary(SVC_OBJ, M_DELETE, &req, Some(*timeout))
          .await
          .map_err(map_err)?;
        Ok(resp.deleted)
      }
    }
  }

  async fn list_prefix(&self, prefix: &str, limit: usize) -> ObjResult<Vec<ObjMeta>> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.list_prefix(prefix, limit).await
      }
      Target::Remote { client, timeout } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = ListReq {
          prefix: prefix.to_owned(),
          limit: limit as u32,
        };
        let resp: ListResp = client
          .unary(SVC_OBJ, M_LIST_PREFIX, &req, Some(*timeout))
          .await
          .map_err(map_err)?;
        let mut out = Vec::with_capacity(resp.item_li.len());
        for m in resp.item_li {
          out.push(m.into_meta()?);
        }
        Ok(out)
      }
    }
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.fence_epoch(scope, epoch).await
      }
      Target::Remote { client, timeout } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = FenceReq {
          scope: scope.to_owned(),
          epoch: epoch.0,
        };
        let resp: FenceResp = client
          .unary(SVC_OBJ, M_FENCE_EPOCH, &req, Some(*timeout))
          .await
          .map_err(map_err)?;
        Ok(Epoch(resp.epoch))
      }
    }
  }
}

fn map_err(err: RpcErr) -> ObjErr {
  match err {
    RpcErr::Status { code, msg } => decode_obj_err(code, &msg),
    other => ObjErr::Backend(other.to_string().into()),
  }
}
