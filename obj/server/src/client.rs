//! Peer object-storage client with zero-serialization local short-circuit and remote-only mode.

use core::future::Future;
use std::{
  cell::Cell,
  process, ptr,
  rc::Rc,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_spi_obj::{
  ListCursor, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey, ObjMeta,
  ObjResult, ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio_rpc::{CallOpts, RpcClient, RpcResult};
use hio_trait::UdpDriver;

use crate::{
  client_stream::map_err,
  conn::{ObjPeerConn, RemoteEndpoint, is_reconnectable_err},
  proto::{
    BytesResp, DeleteResp, DescribeDrivesResp, DriveInfoMsg, FenceReq, FenceResp, IDEM_UNKNOWN,
    KeyReq, ListPageReqMsg, ListPageRespMsg, M_DELETE, M_DESCRIBE_DRIVES, M_FENCE_EPOCH, M_GET,
    M_HEAD, M_LIST_PAGE, M_PUT, M_QUERY_IDEM, M_RANGE_READ, MetaMsg, OBJ_WIRE_VERSION, ObjDataResp,
    ObjIdemQueryReq, ObjIdemQueryResp, POOL_DRIVE_ID, PutReq, RangeReq, SVC_OBJ,
    check_wire_version,
  },
};

/// Uninhabited marker type for remote-only [`PeerObjClient`] instances with no local store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteOnly {}

pub(crate) struct RemoteTarget<'a, D: UdpDriver> {
  pub(crate) endpoint: &'a RemoteEndpoint<D>,
  pub(crate) drive_id: u16,
  pub(crate) timeout: Duration,
}

pub(crate) enum Target<D: UdpDriver, S> {
  Local(S),
  Remote {
    endpoint: RemoteEndpoint<D>,
    drive_id: u16,
    timeout: Duration,
  },
}

/// Object-storage client routing local nodes directly without `icode` or network I/O.
pub struct PeerObjClient<D: UdpDriver, S = RemoteOnly> {
  pub(crate) target: Target<D, S>,
  pub(crate) short_circuit_cnt: Cell<u64>,
  pub(crate) remote_rpc_cnt: Cell<u64>,
  pub(crate) peak_inflight: Cell<usize>,
  idem_salt: u64,
  next_idem: Cell<u64>,
}

thread_local! {
  static CLIENT_INSTANCE_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn splitmix64(mut x: u64) -> u64 {
  x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
  x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
  x ^ (x >> 31)
}

fn new_idem_salt() -> u64 {
  let seq = CLIENT_INSTANCE_SEQ.with(|cell| {
    let next = cell.get().wrapping_add(1);
    cell.set(next);
    next
  });
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u64, |dur| {
      u64::try_from(dur.as_nanos()).unwrap_or_else(|_| dur.as_secs().wrapping_mul(1_000_000_007))
    });
  let stack_marker = 0_u8;
  let addr = ptr::addr_of!(stack_marker) as usize as u64;
  let pid = u64::from(process::id());
  let mixed = splitmix64(nanos ^ seq.rotate_left(17)) ^ splitmix64(addr ^ pid.rotate_left(33));
  mixed.max(1)
}

async fn call_with_reconnect<D: UdpDriver + 'static, T, F, Fut>(
  endpoint: &RemoteEndpoint<D>,
  remote_rpc_cnt: &Cell<u64>,
  mut call: F,
) -> ObjResult<T>
where
  F: FnMut(RpcClient<D>) -> Fut,
  Fut: Future<Output = RpcResult<T>>,
{
  let (gen_id, client) = match endpoint.try_cached() {
    Some(hit) => hit,
    None => endpoint.reconnect().await?,
  };
  remote_rpc_cnt.set(remote_rpc_cnt.get() + 1);
  match call(client).await {
    Ok(val) => Ok(val),
    Err(err) if is_reconnectable_err(&err) && endpoint.can_reconnect() => {
      Box::pin(async move {
        endpoint.invalidate(gen_id);
        let (retry_gen, retry_client) = endpoint.reconnect().await?;
        remote_rpc_cnt.set(remote_rpc_cnt.get() + 1);
        match call(retry_client).await {
          Ok(val) => Ok(val),
          Err(retry_err) => {
            if is_reconnectable_err(&retry_err) {
              endpoint.invalidate(retry_gen);
            }
            Err(map_err(retry_err))
          }
        }
      })
      .await
    }
    Err(err) => Err(map_err(err)),
  }
}

impl<D: UdpDriver + 'static, S> PeerObjClient<D, S> {
  fn from_endpoint(endpoint: RemoteEndpoint<D>, drive_id: u16, timeout: Duration) -> Self {
    Self {
      target: Target::Remote {
        endpoint,
        drive_id,
        timeout,
      },
      short_circuit_cnt: Cell::new(0),
      remote_rpc_cnt: Cell::new(0),
      peak_inflight: Cell::new(0),
      idem_salt: new_idem_salt(),
      next_idem: Cell::new(0),
    }
  }

  /// Creates a remote client communicating over `hio_rpc` targeting `drive_id = 0`.
  pub fn remote(client: RpcClient<D>, timeout: Duration) -> Self {
    Self::remote_drive(client, 0, timeout)
  }

  /// Creates a remote client targeting the server's logical object pool (`POOL_DRIVE_ID`).
  pub fn remote_pool(client: RpcClient<D>, timeout: Duration) -> Self {
    Self::remote_drive(client, POOL_DRIVE_ID, timeout)
  }

  /// Creates a remote client communicating over `hio_rpc` targeting an explicit `drive_id`.
  pub fn remote_drive(client: RpcClient<D>, drive_id: u16, timeout: Duration) -> Self {
    Self::from_endpoint(RemoteEndpoint::Static(client), drive_id, timeout)
  }

  /// Creates an auto-reconnecting remote client targeting an explicit `drive_id`.
  pub fn remote_reconnect(conn: Rc<ObjPeerConn<D>>, drive_id: u16, timeout: Duration) -> Self {
    Self::from_endpoint(RemoteEndpoint::Reconnect(conn), drive_id, timeout)
  }

  /// Creates an auto-reconnecting remote client targeting the server's logical object pool (`POOL_DRIVE_ID`).
  pub fn remote_pool_reconnect(conn: Rc<ObjPeerConn<D>>, timeout: Duration) -> Self {
    Self::remote_reconnect(conn, POOL_DRIVE_ID, timeout)
  }

  /// Queries mounted physical drives, their volume UUIDs, and logical pool readiness.
  pub async fn describe_drives(&self) -> ObjResult<DescribeDrivesResp> {
    match &self.target {
      Target::Local(_) => Ok(DescribeDrivesResp {
        wire_ver: OBJ_WIRE_VERSION,
        pool_ready: true,
        drive_li: vec![DriveInfoMsg {
          drive_id: 0,
          vol_uuid: [0; 16],
        }],
      }),
      Target::Remote {
        endpoint, timeout, ..
      } => {
        let resp: DescribeDrivesResp =
          call_with_reconnect(endpoint, &self.remote_rpc_cnt, |client| {
            let dur = *timeout;
            async move {
              client
                .unary(SVC_OBJ, M_DESCRIBE_DRIVES, &(), Some(dur))
                .await
            }
          })
          .await?;
        check_wire_version(resp.wire_ver)?;
        Ok(resp)
      }
    }
  }

  /// Target remote drive identifier (`0` for local or single-drive remote clients).
  #[must_use]
  pub const fn drive_id(&self) -> u16 {
    match &self.target {
      Target::Local(_) => 0,
      Target::Remote { drive_id, .. } => *drive_id,
    }
  }

  fn alloc_idem_key(&self) -> u64 {
    let seq = self.next_idem.get();
    self.next_idem.set(seq.wrapping_add(1));
    splitmix64(self.idem_salt ^ seq).max(1)
  }

  /// Queries the terminal outcome of a previously submitted idempotent write.
  pub async fn query_idem(&self, idem_key: u64) -> ObjResult<ObjIdemQueryResp> {
    match &self.target {
      Target::Local(_) => Ok(ObjIdemQueryResp {
        state: IDEM_UNKNOWN,
        err_code: 0,
        err_msg: String::new(),
      }),
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        call_with_reconnect(endpoint, &self.remote_rpc_cnt, |client| {
          let req = ObjIdemQueryReq {
            drive_id: *drive_id,
            idem_key,
          };
          let dur = *timeout;
          async move { client.unary(SVC_OBJ, M_QUERY_IDEM, &req, Some(dur)).await }
        })
        .await
      }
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

  /// Peak simultaneously in-flight chunks observed on streaming calls.
  pub fn peak_inflight(&self) -> usize {
    self.peak_inflight.get()
  }

  async fn remote_put_with_idem(
    &self,
    remote: RemoteTarget<'_, D>,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    idem_key: u64,
  ) -> ObjResult<ObjMeta> {
    let req = PutReq::from_drive_args(remote.drive_id, key, data, &cond);
    let meta: MetaMsg = call_with_reconnect(remote.endpoint, &self.remote_rpc_cnt, |client| {
      let opts = CallOpts::default()
        .with_timeout(remote.timeout)
        .with_idem_key(idem_key);
      let req_ref = &req;
      async move { client.unary_with_opts(SVC_OBJ, M_PUT, req_ref, opts).await }
    })
    .await?;
    meta.into_meta()
  }

  async fn remote_get(&self, remote: RemoteTarget<'_, D>, key: &ObjKey) -> ObjResult<ObjData> {
    let req = KeyReq {
      drive_id: remote.drive_id,
      key: key.as_str().to_owned(),
    };
    let resp: ObjDataResp = call_with_reconnect(remote.endpoint, &self.remote_rpc_cnt, |client| {
      let req_ref = &req;
      let dur = remote.timeout;
      async move { client.unary(SVC_OBJ, M_GET, req_ref, Some(dur)).await }
    })
    .await?;
    let meta = resp.meta.into_meta()?;
    if meta.size_byte != resp.data.len() as u64 {
      return Err(ObjErr::Protocol("get response size_byte mismatch".into()));
    }
    meta.checksum.verify(&resp.data)?;
    Ok(ObjData {
      meta,
      data: resp.data,
    })
  }

  async fn remote_range_read(
    &self,
    remote: RemoteTarget<'_, D>,
    key: &ObjKey,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let req = RangeReq {
      drive_id: remote.drive_id,
      key: key.as_str().to_owned(),
      off: range.off,
      len: range.len,
    };
    let resp: BytesResp = call_with_reconnect(remote.endpoint, &self.remote_rpc_cnt, |client| {
      let req_ref = &req;
      let dur = remote.timeout;
      async move {
        client
          .unary(SVC_OBJ, M_RANGE_READ, req_ref, Some(dur))
          .await
      }
    })
    .await?;
    Ok(resp.data)
  }

  async fn remote_head(&self, remote: RemoteTarget<'_, D>, key: &ObjKey) -> ObjResult<ObjMeta> {
    let req = KeyReq {
      drive_id: remote.drive_id,
      key: key.as_str().to_owned(),
    };
    let meta: MetaMsg = call_with_reconnect(remote.endpoint, &self.remote_rpc_cnt, |client| {
      let req_ref = &req;
      let dur = remote.timeout;
      async move { client.unary(SVC_OBJ, M_HEAD, req_ref, Some(dur)).await }
    })
    .await?;
    meta.into_meta()
  }

  async fn remote_delete(&self, remote: RemoteTarget<'_, D>, key: &ObjKey) -> ObjResult<bool> {
    let idem_key = self.alloc_idem_key();
    let req = KeyReq {
      drive_id: remote.drive_id,
      key: key.as_str().to_owned(),
    };
    let resp: DeleteResp = call_with_reconnect(remote.endpoint, &self.remote_rpc_cnt, |client| {
      let opts = CallOpts::default()
        .with_timeout(remote.timeout)
        .with_idem_key(idem_key);
      let req_ref = &req;
      async move {
        client
          .unary_with_opts(SVC_OBJ, M_DELETE, req_ref, opts)
          .await
      }
    })
    .await?;
    Ok(resp.deleted)
  }

  async fn remote_fence_epoch(
    &self,
    remote: RemoteTarget<'_, D>,
    scope: &str,
    epoch: Epoch,
  ) -> ObjResult<Epoch> {
    let idem_key = self.alloc_idem_key();
    let req = FenceReq {
      drive_id: remote.drive_id,
      scope: scope.to_owned(),
      epoch: epoch.0,
    };
    let resp: FenceResp = call_with_reconnect(remote.endpoint, &self.remote_rpc_cnt, |client| {
      let opts = CallOpts::default()
        .with_timeout(remote.timeout)
        .with_idem_key(idem_key);
      let req_ref = &req;
      async move {
        client
          .unary_with_opts(SVC_OBJ, M_FENCE_EPOCH, req_ref, opts)
          .await
      }
    })
    .await?;
    Ok(Epoch(resp.epoch))
  }

  async fn remote_list_page(
    &self,
    remote: RemoteTarget<'_, D>,
    req: &ListPageReq,
  ) -> ObjResult<ListPage> {
    let msg = ListPageReqMsg {
      drive_id: remote.drive_id,
      prefix: req.prefix.as_ref().to_owned(),
      start_after: req.start_after.as_ref().map(|c| c.as_str().to_owned()),
      limit: req.limit as u32,
    };
    let resp: ListPageRespMsg =
      call_with_reconnect(remote.endpoint, &self.remote_rpc_cnt, |client| {
        let msg_ref = &msg;
        let dur = remote.timeout;
        async move { client.unary(SVC_OBJ, M_LIST_PAGE, msg_ref, Some(dur)).await }
      })
      .await?;
    let mut item_li = Vec::with_capacity(resp.item_li.len());
    for m in resp.item_li {
      item_li.push(m.into_meta()?);
    }
    Ok(ListPage {
      item_li,
      next_cursor: resp.next_cursor.map(ListCursor::new),
      truncated: resp.truncated,
    })
  }
}

impl<D: UdpDriver + 'static, S: ObjStore> PeerObjClient<D, S> {
  /// Creates a local short-circuit client bypassing `hio_rpc` and `icode`.
  pub fn local(store: S) -> Self {
    Self {
      target: Target::Local(store),
      short_circuit_cnt: Cell::new(0),
      remote_rpc_cnt: Cell::new(0),
      peak_inflight: Cell::new(0),
      idem_salt: new_idem_salt(),
      next_idem: Cell::new(0),
    }
  }

  /// Writes an object using an explicit idempotency key for safe deduplication.
  pub async fn put_with_idem(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    idem_key: u64,
  ) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.put(key, data, cond).await
      }
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_put_with_idem(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
            data,
            cond,
            idem_key,
          )
          .await
      }
    }
  }
}

impl<D: UdpDriver + 'static> PeerObjClient<D, RemoteOnly> {
  /// Writes an object using an explicit idempotency key for safe deduplication.
  pub async fn put_with_idem(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    idem_key: u64,
  ) -> ObjResult<ObjMeta> {
    if data.len() > MAX_SMALL_OBJ_BYTE {
      return Err(ObjErr::PayloadTooLarge {
        limit: MAX_SMALL_OBJ_BYTE,
        actual: data.len(),
      });
    }
    match &self.target {
      Target::Local(never) => match *never {},
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_put_with_idem(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
            data,
            cond,
            idem_key,
          )
          .await
      }
    }
  }
}

impl<D: UdpDriver + 'static, S: ObjStore> ObjStore for PeerObjClient<D, S> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self
      .put_with_idem(key, data, cond, self.alloc_idem_key())
      .await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.get(key).await
      }
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_get(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
          )
          .await
      }
    }
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.range_read(key, range).await
      }
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_range_read(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
            range,
          )
          .await
      }
    }
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.head(key).await
      }
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_head(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
          )
          .await
      }
    }
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.delete(key).await
      }
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_delete(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
          )
          .await
      }
    }
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.fence_epoch(scope, epoch).await
      }
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_fence_epoch(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            scope,
            epoch,
          )
          .await
      }
    }
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.list_page(req).await
      }
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_list_page(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            req,
          )
          .await
      }
    }
  }
}

impl<D: UdpDriver + 'static> ObjStore for PeerObjClient<D, RemoteOnly> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self
      .put_with_idem(key, data, cond, self.alloc_idem_key())
      .await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    match &self.target {
      Target::Local(never) => match *never {},
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_get(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
          )
          .await
      }
    }
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match &self.target {
      Target::Local(never) => match *never {},
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_range_read(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
            range,
          )
          .await
      }
    }
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    match &self.target {
      Target::Local(never) => match *never {},
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_head(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
          )
          .await
      }
    }
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    match &self.target {
      Target::Local(never) => match *never {},
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_delete(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            key,
          )
          .await
      }
    }
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    match &self.target {
      Target::Local(never) => match *never {},
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_fence_epoch(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            scope,
            epoch,
          )
          .await
      }
    }
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    match &self.target {
      Target::Local(never) => match *never {},
      Target::Remote {
        endpoint,
        drive_id,
        timeout,
      } => {
        self
          .remote_list_page(
            RemoteTarget {
              endpoint,
              drive_id: *drive_id,
              timeout: *timeout,
            },
            req,
          )
          .await
      }
    }
  }
}
