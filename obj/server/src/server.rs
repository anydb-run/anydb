//! `hio_rpc` server adapter exposing local object storage over unary and streaming RPCs.

use std::{cell::Cell, future::poll_fn, pin::pin, rc::Rc, task::Poll, time::Duration};

use anydb_spi_obj::{
  ListCursor, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjResult, ObjStore,
  ObjStreamStore, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio_quic_plain::{PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, IdemBegin,
  IdemOutcome, IdemTable, MsgKind, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer,
  ServerLimits, ServerMetrics, decode_msg, encode_msg, send_err, write_frame,
};
use hio_trait::UdpDriver;

use crate::{
  proto::{
    BytesResp, DeleteResp, ERR_BACKEND, FenceReq, FenceResp, KeyReq, ListPageReqMsg,
    ListPageRespMsg, ListReq, ListResp, M_DELETE, M_FENCE_EPOCH, M_GET, M_GET_STREAM, M_HEAD,
    M_LIST_PAGE, M_LIST_PREFIX, M_PUT, M_PUT_STREAM, M_QUERY_IDEM, M_RANGE_READ, MetaMsg,
    ObjDataResp, ObjIdemQueryReq, ObjIdemQueryResp, PutReq, RangeReq, SVC_OBJ, encode_obj_err,
  },
  stream::{handle_get_stream, handle_put_stream, map_rpc_err},
};

#[derive(Clone)]
pub(crate) struct DriveSlot<S> {
  pub(crate) store: S,
  pub(crate) idem: IdemTable,
}

/// `hio_rpc` handler dispatching object-storage calls to one or more local drive stores by `drive_id`.
#[derive(Clone)]
pub struct ObjRpcHandler<S> {
  drive0: DriveSlot<S>,
  extra_drive_li: Rc<[DriveSlot<S>]>,
}

impl<S: ObjStore + ObjStreamStore + Clone + 'static> ObjRpcHandler<S> {
  /// Wraps a single local object storage backend (`drive_id = 0`) with a default [`IdemTable`].
  pub fn new(store: S) -> Self {
    Self::with_idem(store, IdemTable::new(DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL))
  }

  /// Wraps a single local object storage backend (`drive_id = 0`) with an explicit [`IdemTable`].
  pub fn with_idem(store: S, idem: IdemTable) -> Self {
    Self {
      drive0: DriveSlot { store, idem },
      extra_drive_li: Rc::from([]),
    }
  }

  /// Wraps multiple local drive stores (`drive_id = 0..n`), each with an isolated [`IdemTable`].
  pub fn new_multi(store_li: Vec<S>) -> ObjResult<Self> {
    Self::with_idem_multi(store_li, DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL)
  }

  /// Wraps multiple local drive stores with explicit per-drive idempotency table capacity and TTL.
  pub fn with_idem_multi(store_li: Vec<S>, idem_cap: usize, idem_ttl: Duration) -> ObjResult<Self> {
    let mut iter = store_li.into_iter();
    let Some(first) = iter.next() else {
      return Err(ObjErr::InvalidArg(
        "at least one drive store is required".into(),
      ));
    };
    let drive0 = DriveSlot {
      store: first,
      idem: IdemTable::new(idem_cap, idem_ttl),
    };
    let extra: Vec<DriveSlot<S>> = iter
      .map(|store| DriveSlot {
        store,
        idem: IdemTable::new(idem_cap, idem_ttl),
      })
      .collect();
    if extra.len() > usize::from(u16::MAX) {
      return Err(ObjErr::InvalidArg("drive count exceeds u16::MAX".into()));
    }
    Ok(Self {
      drive0,
      extra_drive_li: Rc::from(extra),
    })
  }

  /// Number of mounted local drive slots (`>= 1`).
  #[must_use]
  pub fn drive_cnt(&self) -> usize {
    1 + self.extra_drive_li.len()
  }

  /// Returns the server-side idempotency table for `drive_id = 0`.
  pub fn idem_table(&self) -> &IdemTable {
    &self.drive0.idem
  }

  /// Returns the server-side idempotency table for `drive_id`, if mounted.
  #[must_use]
  pub fn drive_idem_table(&self, drive_id: u16) -> Option<&IdemTable> {
    self.slot(drive_id).map(|slot| &slot.idem)
  }

  pub(crate) fn slot(&self, drive_id: u16) -> Option<&DriveSlot<S>> {
    if drive_id == 0 {
      Some(&self.drive0)
    } else {
      self.extra_drive_li.get(usize::from(drive_id - 1))
    }
  }
}

impl<D: UdpDriver + 'static, S: ObjStore + ObjStreamStore + Clone + 'static> RpcHandler<D>
  for ObjRpcHandler<S>
{
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<D>,
  ) -> RpcResult<()> {
    if first.service_id != SVC_OBJ {
      return send_err(
        &mut stream,
        first.service_id,
        first.method_id,
        404,
        "unknown service",
      )
      .await;
    }
    if let Err(err) = ctx.check() {
      let (code, msg) = match err {
        RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
        _ => (ERR_CANCELED, "request canceled"),
      };
      return send_err(&mut stream, SVC_OBJ, first.method_id, code, msg).await;
    }
    match first.method_id {
      M_QUERY_IDEM => {
        let req: ObjIdemQueryReq = match decode_msg(&first.payload) {
          Ok(r) => r,
          Err(err) => {
            return send_err(&mut stream, SVC_OBJ, M_QUERY_IDEM, 400, &err.to_string()).await;
          }
        };
        let Some(slot) = self.slot(req.drive_id) else {
          let (code, msg) = encode_obj_err(&unknown_drive_err(req.drive_id));
          return send_err(&mut stream, SVC_OBJ, M_QUERY_IDEM, code, &msg).await;
        };
        let status = slot.idem.query_status(req.idem_key);
        let resp = ObjIdemQueryResp {
          state: status.state,
          err_code: status.err_code,
          err_msg: status.err_msg,
        };
        let payload = encode_msg(&resp)?;
        return write_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, M_QUERY_IDEM, payload),
          true,
        )
        .await;
      }
      M_PUT_STREAM => {
        let cell = Rc::new(Cell::new(Some(stream)));
        if let Err(err) = handle_put_stream(self, &ctx, &first, &cell).await
          && let Some(mut s) = cell.take()
        {
          let (code, msg) = encode_obj_err(&err);
          let _ = send_err(&mut s, SVC_OBJ, M_PUT_STREAM, code, &msg).await;
        }
        return Ok(());
      }
      M_GET_STREAM => {
        let cell = Rc::new(Cell::new(Some(stream)));
        if let Err(err) = handle_get_stream(self, &ctx, &first, &cell).await
          && let Some(mut s) = cell.take()
        {
          let (code, msg) = encode_obj_err(&err);
          let _ = send_err(&mut s, SVC_OBJ, M_GET_STREAM, code, &msg).await;
        }
        return Ok(());
      }
      _ => {}
    }

    let decoded = match decode_unary(first.method_id, &first.payload) {
      Ok(req) => req,
      Err(err) => {
        let (code, msg) = encode_obj_err(&err);
        return send_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await;
      }
    };
    let drive_id = decoded.drive_id();
    let Some(slot) = self.slot(drive_id) else {
      let (code, msg) = encode_obj_err(&unknown_drive_err(drive_id));
      return send_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await;
    };

    let res = if decoded.is_mutation()
      && let Some(idem_key) = ctx.idem_key()
    {
      match slot.idem.begin(idem_key) {
        IdemBegin::Cached(IdemOutcome::Ok(payload)) => Ok(payload),
        IdemBegin::Cached(IdemOutcome::Err { code, msg }) => {
          return send_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await;
        }
        IdemBegin::InFlight(waiter) => {
          let mut w = pin!(waiter);
          let mut c = pin!(ctx.cancelled());
          let waited = poll_fn(|cx| {
            if let Poll::Ready(out) = w.as_mut().poll(cx) {
              return Poll::Ready(Some(out));
            }
            if c.as_mut().poll(cx).is_ready() {
              return Poll::Ready(None);
            }
            Poll::Pending
          })
          .await;
          match waited {
            Some(Some(IdemOutcome::Ok(payload))) => Ok(payload),
            Some(Some(IdemOutcome::Err { code, msg })) => {
              return send_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await;
            }
            Some(None) => {
              return send_err(
                &mut stream,
                SVC_OBJ,
                first.method_id,
                ERR_BACKEND,
                "in-flight aborted",
              )
              .await;
            }
            None => {
              return send_err(
                &mut stream,
                SVC_OBJ,
                first.method_id,
                ERR_CANCELED,
                "request canceled",
              )
              .await;
            }
          }
        }
        IdemBegin::Execute(guard) => {
          if let Err(err) = ctx.check() {
            let (code, msg) = match err {
              RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
              _ => (ERR_CANCELED, "request canceled"),
            };
            return send_err(&mut stream, SVC_OBJ, first.method_id, code, msg).await;
          }
          let out = execute_unary(&slot.store, decoded).await;
          match &out {
            Ok(payload) => guard.commit(IdemOutcome::Ok(payload.clone())),
            Err(ObjErr::StaleEpoch { .. } | ObjErr::VersionConflict { .. }) => {
              // Do not cache transient fencing or CAS version conflicts as permanent outcomes.
              drop(guard);
            }
            Err(err) => {
              let (code, msg) = encode_obj_err(err);
              guard.commit(IdemOutcome::Err {
                code,
                msg: msg.into_boxed_str(),
              });
            }
          }
          out
        }
      }
    } else {
      execute_unary(&slot.store, decoded).await
    };

    match res {
      Ok(payload) => {
        write_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, first.method_id, payload),
          true,
        )
        .await
      }
      Err(err) => {
        let (code, msg) = encode_obj_err(&err);
        send_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await
      }
    }
  }
}

pub(crate) fn unknown_drive_err(drive_id: u16) -> ObjErr {
  ObjErr::InvalidArg(format!("unknown obj drive_id {drive_id}").into())
}

enum DecodedUnary {
  Put(PutReq),
  Get(KeyReq),
  RangeRead(RangeReq),
  Head(KeyReq),
  Delete(KeyReq),
  ListPrefix(ListReq),
  ListPage(ListPageReqMsg),
  FenceEpoch(FenceReq),
}

impl DecodedUnary {
  const fn drive_id(&self) -> u16 {
    match self {
      Self::Put(r) => r.drive_id,
      Self::Get(r) | Self::Head(r) | Self::Delete(r) => r.drive_id,
      Self::RangeRead(r) => r.drive_id,
      Self::ListPrefix(r) => r.drive_id,
      Self::ListPage(r) => r.drive_id,
      Self::FenceEpoch(r) => r.drive_id,
    }
  }

  const fn is_mutation(&self) -> bool {
    matches!(self, Self::Put(_) | Self::Delete(_) | Self::FenceEpoch(_))
  }
}

fn decode_unary(method_id: u32, payload: &[u8]) -> Result<DecodedUnary, ObjErr> {
  match method_id {
    M_PUT => decode_msg(payload).map(DecodedUnary::Put).map_err(map_rpc_err),
    M_GET => decode_msg(payload).map(DecodedUnary::Get).map_err(map_rpc_err),
    M_RANGE_READ => decode_msg(payload)
      .map(DecodedUnary::RangeRead)
      .map_err(map_rpc_err),
    M_HEAD => decode_msg(payload).map(DecodedUnary::Head).map_err(map_rpc_err),
    M_DELETE => decode_msg(payload)
      .map(DecodedUnary::Delete)
      .map_err(map_rpc_err),
    M_LIST_PREFIX => decode_msg(payload)
      .map(DecodedUnary::ListPrefix)
      .map_err(map_rpc_err),
    M_LIST_PAGE => decode_msg(payload)
      .map(DecodedUnary::ListPage)
      .map_err(map_rpc_err),
    M_FENCE_EPOCH => decode_msg(payload)
      .map(DecodedUnary::FenceEpoch)
      .map_err(map_rpc_err),
    _ => Err(ObjErr::Protocol(
      format!("unknown obj method {method_id}").into(),
    )),
  }
}

async fn execute_unary<S: ObjStore>(store: &S, decoded: DecodedUnary) -> Result<Vec<u8>, ObjErr> {
  match decoded {
    DecodedUnary::Put(req) => {
      if req.data.len() > MAX_SMALL_OBJ_BYTE {
        return Err(ObjErr::PayloadTooLarge {
          limit: MAX_SMALL_OBJ_BYTE,
          actual: req.data.len(),
        });
      }
      let key = ObjKey::parse(&req.key)?;
      let cond = req.to_cond()?;
      let _ = req.validate_wire_and_checksum()?;
      let meta = store.put(&key, &req.data, cond).await?;
      encode_msg(&MetaMsg::from_meta(&meta)).map_err(map_rpc_err)
    }
    DecodedUnary::Get(req) => {
      let key = ObjKey::parse(&req.key)?;
      let obj = store.get(&key).await?;
      encode_msg(&ObjDataResp {
        meta: MetaMsg::from_meta(&obj.meta),
        data: obj.data,
      })
      .map_err(map_rpc_err)
    }
    DecodedUnary::RangeRead(req) => {
      let key = ObjKey::parse(&req.key)?;
      let data = store
        .range_read(
          &key,
          RangeSpec {
            off: req.off,
            len: req.len,
          },
        )
        .await?;
      encode_msg(&BytesResp { data }).map_err(map_rpc_err)
    }
    DecodedUnary::Head(req) => {
      let key = ObjKey::parse(&req.key)?;
      let meta = store.head(&key).await?;
      encode_msg(&MetaMsg::from_meta(&meta)).map_err(map_rpc_err)
    }
    DecodedUnary::Delete(req) => {
      let key = ObjKey::parse(&req.key)?;
      let deleted = store.delete(&key).await?;
      encode_msg(&DeleteResp { deleted }).map_err(map_rpc_err)
    }
    DecodedUnary::ListPrefix(req) => {
      let page = store
        .list_page(&ListPageReq::prefix(&req.prefix, req.limit as usize))
        .await?;
      let item_li = page.item_li.iter().map(MetaMsg::from_meta).collect();
      encode_msg(&ListResp { item_li }).map_err(map_rpc_err)
    }
    DecodedUnary::ListPage(req) => {
      let page = store
        .list_page(&ListPageReq {
          prefix: req.prefix.into(),
          start_after: req.start_after.map(ListCursor::new),
          limit: req.limit as usize,
        })
        .await?;
      let item_li = page.item_li.iter().map(MetaMsg::from_meta).collect();
      encode_msg(&ListPageRespMsg {
        item_li,
        next_cursor: page.next_cursor.map(|c| c.as_str().to_owned()),
        truncated: page.truncated,
      })
      .map_err(map_rpc_err)
    }
    DecodedUnary::FenceEpoch(req) => {
      let epoch = store.fence_epoch(&req.scope, Epoch(req.epoch)).await?;
      encode_msg(&FenceResp { epoch: epoch.0 }).map_err(map_rpc_err)
    }
  }
}

/// Convenience wrapper running [`ObjRpcHandler`] on a [`PlainEndpoint`].
pub struct ObjRpcServer<D: UdpDriver, S> {
  server: RpcServer<D>,
  handler: ObjRpcHandler<S>,
}

impl<D: UdpDriver + 'static, S: ObjStore + ObjStreamStore + Clone + 'static>
  ObjRpcServer<D, S>
{
  /// Constructs a peer object server backed by `store` with default limits and idempotency table.
  pub fn new(endpoint: PlainEndpoint<D>, store: S) -> Self {
    Self::with_limits(endpoint, store, ServerLimits::default())
  }

  /// Constructs a peer object server with explicit [`ServerLimits`].
  pub fn with_limits(endpoint: PlainEndpoint<D>, store: S, limits: ServerLimits) -> Self {
    Self {
      server: RpcServer::with_limits(endpoint, limits),
      handler: ObjRpcHandler::new(store),
    }
  }

  /// Constructs a peer object server backed by `store` (`drive_id = 0`) with explicit [`ServerLimits`] and [`IdemTable`].
  pub fn with_limits_and_idem(
    endpoint: PlainEndpoint<D>,
    store: S,
    limits: ServerLimits,
    idem: IdemTable,
  ) -> Self {
    Self {
      server: RpcServer::with_limits(endpoint, limits),
      handler: ObjRpcHandler::with_idem(store, idem),
    }
  }

  /// Constructs a multi-drive peer object server (`drive_id = 0..n`) with default limits.
  pub fn new_multi(endpoint: PlainEndpoint<D>, store_li: Vec<S>) -> ObjResult<Self> {
    Self::with_limits_multi(endpoint, store_li, ServerLimits::default())
  }

  /// Constructs a multi-drive peer object server (`drive_id = 0..n`) with explicit [`ServerLimits`].
  pub fn with_limits_multi(
    endpoint: PlainEndpoint<D>,
    store_li: Vec<S>,
    limits: ServerLimits,
  ) -> ObjResult<Self> {
    Ok(Self {
      server: RpcServer::with_limits(endpoint, limits),
      handler: ObjRpcHandler::new_multi(store_li)?,
    })
  }

  /// Number of mounted local drive slots.
  #[must_use]
  pub fn drive_cnt(&self) -> usize {
    self.handler.drive_cnt()
  }

  /// Returns live admission, cancellation, and connection task counters.
  pub fn metrics(&self) -> ServerMetrics {
    self.server.metrics()
  }

  /// Returns the server-side idempotency table for `drive_id = 0`.
  pub fn idem_table(&self) -> &IdemTable {
    self.handler.idem_table()
  }

  /// Returns the server-side idempotency table for `drive_id`, if mounted.
  #[must_use]
  pub fn drive_idem_table(&self, drive_id: u16) -> Option<&IdemTable> {
    self.handler.drive_idem_table(drive_id)
  }

  /// Begins graceful hot-restart draining.
  pub fn begin_drain(&self) {
    self.server.begin_drain();
  }

  /// Serves incoming peer RPCs until draining or closure.
  pub async fn serve(&self) -> RpcResult<()> {
    self.server.serve(self.handler.clone()).await
  }
}
