//! Peer object-storage client with zero-serialization local short-circuit and remote-only mode.

use std::{
  cell::{Cell, RefCell},
  net::SocketAddr,
  rc::Rc,
  time::Duration,
};

use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::Epoch;
use hio_exec::salt::splitmix64;
use hio_quic_plain::PlainConn;
use hio_rpc::{CallOpts, MultiPathRpcClient, RpcConn, RpcErr, RpcResult};
use hio_sync::Notify;
use hio_trait::UdpDriver;

use crate::{
  client_pack::new_idem_salt,
  client_stream::map_err,
  conn::{BulkClient, ObjPeerConn, RemoteEndpoint, is_reconnectable_err},
  proto::{
    BytesResp, DeleteReq, DeleteResp, DescribeDrivesResp, DriveInfoMsg, FenceReq, FenceResp,
    FreshGroup, IDEM_UNKNOWN, KeyReq, ListPageReqMsg, ListPageRespMsg, M_CLUSTER_ID, M_DELETE,
    M_DESCRIBE_DRIVES, M_FENCE_EPOCH, M_FRESH_DRIVES, M_GET, M_HEAD, M_LIST_PAGE, M_PUT,
    M_QUERY_IDEM, M_RANGE_READ, M_READ_PAGE, MetaMsg, OBJ_WIRE_VERSION, ObjDataResp,
    ObjIdemQueryReq, ObjIdemQueryResp, POOL_DRIVE_ID, PutReq, RangeReq, ReadPageMsg, ReadPageResp,
    SVC_OBJ, validate_wire_version,
  },
};

/// Uninhabited marker type for remote-only [`PeerObjClient`] instances with no local store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemoteOnly {}

impl ObjStore for RemoteOnly {
  async fn put(&self, _key: &ObjKey, _data: &[u8], _cond: PutCond) -> ObjResult<ObjMeta> {
    match *self {}
  }

  async fn get(&self, _key: &ObjKey) -> ObjResult<ObjData> {
    match *self {}
  }

  async fn range_read(&self, _key: &ObjKey, _range: RangeSpec) -> ObjResult<Vec<u8>> {
    match *self {}
  }

  async fn head(&self, _key: &ObjKey) -> ObjResult<ObjMeta> {
    match *self {}
  }

  async fn delete(&self, _key: &ObjKey, _cond: DeleteCond) -> ObjResult<bool> {
    match *self {}
  }

  async fn fence_epoch(&self, _scope: &str, _epoch: Epoch) -> ObjResult<Epoch> {
    match *self {}
  }

  async fn list_page(&self, _req: &ListPageReq) -> ObjResult<ListPage> {
    match *self {}
  }
}

pub(crate) struct RemoteTarget<'a, D: UdpDriver, C: RpcConn = PlainConn<D>> {
  pub(crate) endpoint: &'a RemoteEndpoint<D, C>,
  pub(crate) timeout: Duration,
}

pub(crate) enum Target<D: UdpDriver, S, C: RpcConn = PlainConn<D>> {
  Local(S),
  Remote {
    endpoint: RemoteEndpoint<D, C>,
    timeout: Duration,
  },
}

impl<D: UdpDriver, S, C: RpcConn> Target<D, S, C> {
  pub(crate) fn resolve(&self) -> Result<&S, RemoteTarget<'_, D, C>> {
    match self {
      Self::Local(s) => Ok(s),
      Self::Remote { endpoint, timeout } => Err(RemoteTarget {
        endpoint,
        timeout: *timeout,
      }),
    }
  }
}

#[derive(Default)]
pub(crate) struct StatSyncState {
  pub(crate) pack_total_delta: i64,
  pub(crate) pack_live_delta: i64,
  pub(crate) dedup_logical_delta: i64,
  pub(crate) dedup_unique_delta: i64,
  pub(crate) flushing: bool,
}

/// Object-storage client routing local nodes directly without `icode` or network I/O.
pub struct PeerObjClient<D: UdpDriver, S = RemoteOnly, C: RpcConn = PlainConn<D>> {
  pub(crate) target: Target<D, S, C>,
  pub(crate) short_circuit_cnt: Cell<u64>,
  pub(crate) remote_rpc_cnt: Cell<u64>,
  pub(crate) peak_inflight: Cell<usize>,
  idem_salt: u64,
  next_idem: Cell<u64>,
  pub(crate) stat_sync: RefCell<StatSyncState>,
  pub(crate) stat_flush_notify: Notify,
}

pub(crate) async fn call_with_reconnect<D: UdpDriver + 'static, C: RpcConn + 'static, T, F>(
  endpoint: &RemoteEndpoint<D, C>,
  remote_rpc_cnt: &Cell<u64>,
  mut call: F,
) -> ObjResult<T>
where
  F: AsyncFnMut(BulkClient<C>, u16) -> RpcResult<T>,
{
  let (gen_id, client) = match endpoint.try_cached() {
    Some(hit) => hit,
    None => endpoint.reconnect().await?,
  };
  let slot = endpoint.slot(gen_id)?;
  remote_rpc_cnt.set(remote_rpc_cnt.get() + 1);
  match call(client, slot).await {
    Ok(val) => {
      endpoint.note_call_success(gen_id);
      Ok(val)
    }
    Err(err) if endpoint.can_reconnect() && retryable_err(endpoint, gen_id, &err) => {
      Box::pin(async move {
        endpoint.invalidate(gen_id);
        let (retry_gen, retry_client) = endpoint.reconnect().await?;
        let slot = endpoint.slot(retry_gen)?;
        remote_rpc_cnt.set(remote_rpc_cnt.get() + 1);
        match call(retry_client, slot).await {
          Ok(val) => {
            endpoint.note_call_success(retry_gen);
            Ok(val)
          }
          Err(retry_err) => {
            if retryable_err(endpoint, retry_gen, &retry_err) {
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

fn retryable_err<D: UdpDriver + 'static, C: RpcConn + 'static>(
  endpoint: &RemoteEndpoint<D, C>,
  gen_id: u64,
  err: &RpcErr,
) -> bool {
  is_reconnectable_err(err)
    || (matches!(err, RpcErr::StreamLimit) && endpoint.should_evict_stream_limit(gen_id))
}

impl<D: UdpDriver + 'static, S> PeerObjClient<D, S, PlainConn<D>> {
  /// Creates a multi-path `BULK`-plane remote client targeting `drive_id = 0`.
  pub fn remote_multipath(
    mp: Rc<MultiPathRpcClient<PlainConn<D>>>,
    conns: Vec<(SocketAddr, PlainConn<D>)>,
    timeout: Duration,
  ) -> ObjResult<Self> {
    Self::remote_conn_multipath(mp, conns, timeout)
  }

  /// Binds a reconnecting physical client to a volume, never to a transient slot.
  pub fn remote_reconnect(conn: Rc<ObjPeerConn<D>>, vol_uuid: [u8; 16], timeout: Duration) -> Self {
    Self::remote_conn_reconnect(conn, vol_uuid, timeout)
  }

  /// Creates an auto-reconnecting remote client targeting the server's logical object pool (`POOL_DRIVE_ID`).
  pub fn remote_pool_reconnect(conn: Rc<ObjPeerConn<D>>, timeout: Duration) -> Self {
    Self::remote_conn_pool_reconnect(conn, timeout)
  }
}

impl<D: UdpDriver + 'static, S, C: RpcConn + 'static> PeerObjClient<D, S, C> {
  fn from_endpoint(endpoint: RemoteEndpoint<D, C>, timeout: Duration) -> Self {
    Self {
      target: Target::Remote { endpoint, timeout },
      short_circuit_cnt: Cell::new(0),
      remote_rpc_cnt: Cell::new(0),
      peak_inflight: Cell::new(0),
      idem_salt: new_idem_salt(),
      next_idem: Cell::new(0),
      stat_sync: RefCell::new(StatSyncState::default()),
      stat_flush_notify: Notify::new(),
    }
  }

  pub(crate) async fn wait_stat_flush_idle(&self) {
    loop {
      {
        let st = self.stat_sync.borrow();
        if !st.flushing {
          return;
        }
      }
      self.stat_flush_notify.notified().await;
    }
  }

  /// Creates a multi-path `BULK`-plane remote client targeting `drive_id = 0` for any `RpcConn`.
  pub fn remote_conn_multipath(
    mp: Rc<MultiPathRpcClient<C>>,
    conns: Vec<(SocketAddr, C)>,
    timeout: Duration,
  ) -> ObjResult<Self> {
    Self::remote_conn_drive_multipath(mp, conns, 0, timeout)
  }

  /// Creates a multi-path `BULK`-plane remote client targeting `POOL_DRIVE_ID` for any `RpcConn`.
  pub fn remote_conn_pool_multipath(
    mp: Rc<MultiPathRpcClient<C>>,
    conns: Vec<(SocketAddr, C)>,
    timeout: Duration,
  ) -> ObjResult<Self> {
    Self::remote_conn_drive_multipath(mp, conns, POOL_DRIVE_ID, timeout)
  }

  /// Creates a multi-path `BULK`-plane remote client targeting `drive_id` for any `RpcConn`.
  pub fn remote_conn_drive_multipath(
    mp: Rc<MultiPathRpcClient<C>>,
    conns: Vec<(SocketAddr, C)>,
    drive_id: u16,
    timeout: Duration,
  ) -> ObjResult<Self> {
    let bulk = BulkClient::from_multipath(mp, conns)?;
    Ok(Self::from_endpoint(
      RemoteEndpoint::Static(bulk, drive_id),
      timeout,
    ))
  }

  /// Binds a reconnecting physical client to a volume over any [`ObjPeerConn<D, C>`].
  pub fn remote_conn_reconnect(
    conn: Rc<ObjPeerConn<D, C>>,
    vol_uuid: [u8; 16],
    timeout: Duration,
  ) -> Self {
    Self::from_endpoint(RemoteEndpoint::Volume(conn, vol_uuid, timeout), timeout)
  }

  /// Creates an auto-reconnecting pool client over any [`ObjPeerConn<D, C>`].
  pub fn remote_conn_pool_reconnect(conn: Rc<ObjPeerConn<D, C>>, timeout: Duration) -> Self {
    Self::from_endpoint(RemoteEndpoint::Pool(conn), timeout)
  }

  /// Queries the mounted drives. Physical clients share the generation snapshot.
  /// Use a pool client to query current logical pool readiness.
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
        endpoint: RemoteEndpoint::Volume(conn, ..),
        timeout,
      } => conn.mounted_drives(*timeout).await,
      Target::Remote { endpoint, timeout } => {
        let resp: DescribeDrivesResp =
          call_with_reconnect(endpoint, &self.remote_rpc_cnt, async |client, _| {
            client
              .unary(SVC_OBJ, M_DESCRIBE_DRIVES, &(), Some(*timeout))
              .await
          })
          .await?;
        validate_wire_version(resp.wire_ver)?;
        Ok(resp)
      }
    }
  }

  /// Queries first-mount evidence separately from the cached drive table.
  pub async fn freshly_mounted_volumes(&self, expected: &FreshGroup) -> ObjResult<Vec<[u8; 16]>> {
    let Target::Remote { endpoint, timeout } = &self.target else {
      return Err(ObjErr::InvalidArg("expected remote drive".into()));
    };
    call_with_reconnect(endpoint, &self.remote_rpc_cnt, async |client, _| {
      client
        .unary(SVC_OBJ, M_FRESH_DRIVES, expected, Some(*timeout))
        .await
    })
    .await
  }

  /// Returns the current slot, if known. Physical slots can change on reconnect.
  #[must_use]
  pub fn drive_id(&self) -> Option<u16> {
    match &self.target {
      Target::Local(_) => Some(0),
      Target::Remote { endpoint, .. } => match endpoint {
        RemoteEndpoint::Pool(_) => Some(POOL_DRIVE_ID),
        RemoteEndpoint::Static(_, id) => Some(*id),
        RemoteEndpoint::Volume(..) => endpoint.slot(endpoint.try_cached()?.0).ok(),
      },
    }
  }

  pub(crate) fn alloc_idem_key(&self) -> u64 {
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
      Target::Remote { endpoint, timeout } => {
        call_with_reconnect(endpoint, &self.remote_rpc_cnt, async |client, drive_id| {
          let req = ObjIdemQueryReq { drive_id, idem_key };
          client
            .unary(SVC_OBJ, M_QUERY_IDEM, &req, Some(*timeout))
            .await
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
    remote: RemoteTarget<'_, D, C>,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    idem_key: u64,
  ) -> ObjResult<ObjMeta> {
    let mut req = PutReq::from_drive_args(0, key, data, &cond);
    let meta: MetaMsg = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        req.drive_id = drive_id;
        let opts = CallOpts::default()
          .with_timeout(remote.timeout)
          .with_idem_key(idem_key);
        client.unary_with_opts(SVC_OBJ, M_PUT, &req, opts).await
      },
    )
    .await?;
    meta.into_meta()
  }

  async fn remote_get(&self, remote: RemoteTarget<'_, D, C>, key: &ObjKey) -> ObjResult<ObjData> {
    let mut req = KeyReq {
      drive_id: 0,
      key: key.as_str().to_owned(),
    };
    let resp: ObjDataResp = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        req.drive_id = drive_id;
        client
          .unary_read(SVC_OBJ, M_GET, &req, Some(remote.timeout))
          .await
      },
    )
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
    remote: RemoteTarget<'_, D, C>,
    key: &ObjKey,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let mut req = RangeReq {
      drive_id: 0,
      key: key.as_str().to_owned(),
      off: range.off,
      len: range.len,
    };
    let resp: BytesResp = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        req.drive_id = drive_id;
        client
          .unary_read(SVC_OBJ, M_RANGE_READ, &req, Some(remote.timeout))
          .await
      },
    )
    .await?;
    Ok(resp.data)
  }

  async fn remote_head(&self, remote: RemoteTarget<'_, D, C>, key: &ObjKey) -> ObjResult<ObjMeta> {
    let mut req = KeyReq {
      drive_id: 0,
      key: key.as_str().to_owned(),
    };
    let meta: MetaMsg = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        req.drive_id = drive_id;
        client
          .unary_read(SVC_OBJ, M_HEAD, &req, Some(remote.timeout))
          .await
      },
    )
    .await?;
    meta.into_meta()
  }

  async fn remote_delete(
    &self,
    remote: RemoteTarget<'_, D, C>,
    key: &ObjKey,
    cond: &DeleteCond,
  ) -> ObjResult<bool> {
    let idem_key = self.alloc_idem_key();
    self
      .remote_delete_with_idem(remote, key, cond, idem_key)
      .await
  }

  async fn remote_delete_with_idem(
    &self,
    remote: RemoteTarget<'_, D, C>,
    key: &ObjKey,
    cond: &DeleteCond,
    idem_key: u64,
  ) -> ObjResult<bool> {
    let mut req = DeleteReq::from_cond(0, key, cond);
    let resp: DeleteResp = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        req.drive_id = drive_id;
        let opts = CallOpts::default()
          .with_timeout(remote.timeout)
          .with_idem_key(idem_key);
        client.unary_with_opts(SVC_OBJ, M_DELETE, &req, opts).await
      },
    )
    .await?;
    Ok(resp.deleted)
  }

  async fn remote_fence_epoch(
    &self,
    remote: RemoteTarget<'_, D, C>,
    scope: &str,
    epoch: Epoch,
  ) -> ObjResult<Epoch> {
    let idem_key = self.alloc_idem_key();
    let mut req = FenceReq {
      drive_id: 0,
      scope: scope.to_owned(),
      epoch: epoch.0,
    };
    let resp: FenceResp = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        req.drive_id = drive_id;
        let opts = CallOpts::default()
          .with_timeout(remote.timeout)
          .with_idem_key(idem_key);
        client
          .unary_with_opts(SVC_OBJ, M_FENCE_EPOCH, &req, opts)
          .await
      },
    )
    .await?;
    Ok(Epoch(resp.epoch))
  }

  async fn remote_read_page(
    &self,
    remote: RemoteTarget<'_, D, C>,
    req: ReadPageReq<'_>,
  ) -> ObjResult<ReadPage> {
    let limit = req.limit()?;
    let (prefix, start_after, key_li) = match req {
      ReadPageReq::Scan(scan) => (
        Some(scan.prefix.to_string()),
        scan.start_after.as_ref().map(|c| c.as_str().to_owned()),
        Vec::new(),
      ),
      ReadPageReq::KeyList(keys) => (
        None,
        None,
        keys.iter().map(|k| k.as_str().to_owned()).collect(),
      ),
    };
    let mut msg = ReadPageMsg {
      drive_id: 0,
      prefix,
      start_after,
      limit: limit as u32,
      key_li,
    };
    let resp: ReadPageResp = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        msg.drive_id = drive_id;
        client
          .unary_read(SVC_OBJ, M_READ_PAGE, &msg, Some(remote.timeout))
          .await
      },
    )
    .await?;
    if resp.item_li.len() > limit || (msg.prefix.is_none() && resp.next_cursor.is_some()) {
      return Err(ObjErr::Protocol("invalid catalog batch response".into()));
    }
    let mut item_li = Vec::with_capacity(resp.item_li.len());
    for row in resp.item_li {
      let meta = row.meta.into_meta()?;
      if row.data.len() as u64 != meta.size_byte {
        return Err(ObjErr::Protocol("catalog object size mismatch".into()));
      }
      meta.checksum.verify(&row.data)?;
      item_li.push(ObjData {
        meta,
        data: row.data,
      });
    }
    Ok(ReadPage {
      item_li,
      next_cursor: resp.next_cursor.map(ListCursor::new),
    })
  }

  async fn remote_list_page(
    &self,
    remote: RemoteTarget<'_, D, C>,
    req: &ListPageReq,
  ) -> ObjResult<ListPage> {
    let limit = u32::try_from(req.limit).map_err(|_| {
      ObjErr::InvalidArg(format!("list_page limit {} exceeds u32::MAX", req.limit).into())
    })?;
    let mut msg = ListPageReqMsg {
      drive_id: 0,
      prefix: req.prefix.as_ref().to_owned(),
      start_after: req.start_after.as_ref().map(|c| c.as_str().to_owned()),
      limit,
    };
    let resp: ListPageRespMsg = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        msg.drive_id = drive_id;
        client
          .unary_read(SVC_OBJ, M_LIST_PAGE, &msg, Some(remote.timeout))
          .await
      },
    )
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

impl<D: UdpDriver + 'static, S: ObjStore, C: RpcConn + 'static> PeerObjClient<D, S, C> {
  /// Creates a local short-circuit client bypassing `hio_rpc` and `icode`.
  pub fn local(store: S) -> Self {
    Self {
      target: Target::Local(store),
      short_circuit_cnt: Cell::new(0),
      remote_rpc_cnt: Cell::new(0),
      peak_inflight: Cell::new(0),
      idem_salt: new_idem_salt(),
      next_idem: Cell::new(0),
      stat_sync: RefCell::new(StatSyncState::default()),
      stat_flush_notify: Notify::new(),
    }
  }

  /// Queries canonical 16-byte cluster/volume identity from the target slot or local store.
  pub async fn query_cluster_identity(&self) -> ObjResult<Option<[u8; 16]>> {
    match &self.target {
      Target::Local(store) => Ok(store.cluster_identity()),
      Target::Remote { endpoint, timeout } => {
        let id: Option<[u8; 16]> =
          call_with_reconnect(endpoint, &self.remote_rpc_cnt, async |client, drive_id| {
            client
              .unary(SVC_OBJ, M_CLUSTER_ID, &drive_id, Some(*timeout))
              .await
          })
          .await?;
        Ok(id.filter(|v| *v != [0; 16]))
      }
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
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.put(key, data, cond).await
      }
      Err(remote) => {
        self
          .remote_put_with_idem(remote, key, data, cond, idem_key)
          .await
      }
    }
  }

  /// Deletes an object using an explicit idempotency key for safe deduplication.
  pub async fn delete_with_idem(
    &self,
    key: &ObjKey,
    cond: DeleteCond,
    idem_key: u64,
  ) -> ObjResult<bool> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.delete(key, cond).await
      }
      Err(remote) => {
        self
          .remote_delete_with_idem(remote, key, &cond, idem_key)
          .await
      }
    }
  }
}

mod extra;
