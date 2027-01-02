//! `hio_rpc` server adapter exposing local object storage over unary and streaming RPCs.

use std::{cell::Cell, rc::Rc, time::Duration};

use anydb_spi_obj::{
  ListCursor, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjResult, ObjStore, ObjStreamStore,
  PinnedSource, RangeSpec, ReadPageReq,
};
use anydb_spi_type::Epoch;
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallCtx, DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, IdemBegin,
  IdemOutcome, IdemTable, MsgKind, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcStream,
  StreamRpcHandler, decode_msg, encode_msg, idem_wait_error, send_rpc_err, write_rpc_frame,
};
use hio_trait::UdpDriver;

use crate::{
  proto::{
    BytesResp, DeleteReq, DeleteResp, DescribeDrivesResp, DriveInfoMsg, ERR_BACKEND, FenceReq,
    FenceResp, FreshGroup, KeyReq, ListPageReqMsg, ListPageRespMsg, M_CLUSTER_ID, M_DELETE,
    M_DESCRIBE_DRIVES, M_FENCE_EPOCH, M_FRESH_DRIVES, M_GET, M_GET_STREAM, M_HEAD, M_LIST_PAGE,
    M_PREFIX_EMPTY, M_PUT, M_PUT_STREAM, M_QUERY_IDEM, M_RANGE_READ, M_READ_PAGE, MetaMsg,
    OBJ_WIRE_VERSION, ObjDataResp, ObjIdemQueryReq, ObjIdemQueryResp, POOL_DRIVE_ID, PutReq,
    RangeReq, ReadPageMsg, ReadPageResp, SVC_OBJ, encode_obj_err,
  },
  proto_pack::{
    M_COMPACT_PACKED_VOLUME, M_DELETE_EMPTY_PACK, M_GET_PACKED_NEEDLE, M_PUT_PACKED_BATCH,
    M_PUT_PACKED_STREAM, M_RANGE_READ_PACKED_NEEDLE, M_RECORD_STAT_DELTA,
  },
  server_pack::{PackedUnary, execute_packed_unary, handle_put_packed_stream},
  slot::{DriveSlot, PoolSlotHandle, ResolvedSlot, SlotStore},
  stream::{handle_get_stream, handle_put_stream, map_rpc_err},
};

/// Returns `true` for transient fencing, CAS, quorum, cancellation, or transport errors
/// that must not be cached in the idempotency table.
pub(crate) fn is_non_cacheable_idem_err(err: &ObjErr) -> bool {
  matches!(
    err,
    ObjErr::StaleEpoch { .. }
      | ObjErr::VersionConflict { .. }
      | ObjErr::QuorumUnavailable(_)
      | ObjErr::UnresolvedPrepare(_)
      | ObjErr::RpcTransient(_)
      | ObjErr::PeerDraining
      | ObjErr::RpcTransport(_)
      | ObjErr::Cancelled
  )
}

/// `hio_rpc` handler dispatching object-storage calls to physical drive slots and an optional logical pool (`IF131` + `IF187`).
#[derive(Clone)]
pub struct ObjRpcHandler<S, P = S> {
  drive0: DriveSlot<S>,
  extra_drive_li: Rc<[DriveSlot<S>]>,
  pool_slot: Option<PoolSlotHandle<P>>,
  fresh_mount: Option<FreshGroup>,
}

impl<S: ObjStore + ObjStreamStore + Clone + 'static> ObjRpcHandler<S, S> {
  /// Wraps a single local object storage backend (`drive_id = 0`) with a default [`IdemTable`].
  pub fn new(store: S) -> Self {
    Self::with_idem(store, IdemTable::new(DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL))
  }

  /// Wraps a single local object storage backend (`drive_id = 0`) with an explicit [`IdemTable`].
  pub fn with_idem(store: S, idem: IdemTable) -> Self {
    Self {
      drive0: DriveSlot {
        store,
        idem,
        vol_uuid: [0; 16],
      },
      extra_drive_li: Rc::from([]),
      pool_slot: None,
      fresh_mount: None,
    }
  }

  /// Wraps multiple local drive stores (`drive_id = 0..n`), each with an isolated [`IdemTable`].
  pub fn new_multi(store_li: Vec<S>) -> ObjResult<Self> {
    Self::with_idem_multi(store_li, DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL)
  }

  /// Wraps multiple local drive stores with explicit per-drive idempotency table capacity and TTL.
  pub fn with_idem_multi(store_li: Vec<S>, idem_cap: usize, idem_ttl: Duration) -> ObjResult<Self> {
    let drive_li = store_li.into_iter().map(|store| (store, [0; 16])).collect();
    Self::build_multi(drive_li, None, idem_cap, idem_ttl)
  }
}

impl<S: ObjStore + ObjStreamStore + Clone + 'static, P: ObjStore + ObjStreamStore + Clone + 'static>
  ObjRpcHandler<S, P>
where
  P::PinnedFile: PinnedSource<Duplicate = <S::PinnedFile as PinnedSource>::Duplicate>,
{
  /// Wraps physical drives with explicit volume UUIDs and a deferred logical pool handle (`IF131` + `IF184` + `IF187`).
  pub fn new_multi_with_pool_handle(
    drive_li: Vec<(S, [u8; 16])>,
    pool_handle: PoolSlotHandle<P>,
  ) -> ObjResult<Self> {
    Self::build_multi(
      drive_li,
      Some(pool_handle),
      DEFAULT_IDEM_CAP,
      DEFAULT_IDEM_TTL,
    )
  }

  fn build_multi(
    drive_li: Vec<(S, [u8; 16])>,
    pool_slot: Option<PoolSlotHandle<P>>,
    idem_cap: usize,
    idem_ttl: Duration,
  ) -> ObjResult<Self> {
    let mut iter = drive_li.into_iter();
    let Some((first, first_uuid)) = iter.next() else {
      return Err(ObjErr::InvalidArg(
        "at least one drive store is required".into(),
      ));
    };
    let drive0 = DriveSlot {
      store: first,
      idem: IdemTable::new(idem_cap, idem_ttl),
      vol_uuid: first_uuid,
    };
    let extra: Vec<DriveSlot<S>> = iter
      .map(|(store, vol_uuid)| DriveSlot {
        store,
        idem: IdemTable::new(idem_cap, idem_ttl),
        vol_uuid,
      })
      .collect();
    // Reserve `POOL_DRIVE_ID = u16::MAX` for the logical pool target.
    if extra.len() >= usize::from(u16::MAX) {
      return Err(ObjErr::InvalidArg(
        "drive count exceeds u16::MAX - 1".into(),
      ));
    }
    Ok(Self {
      drive0,
      extra_drive_li: Rc::from(extra),
      pool_slot,
      fresh_mount: None,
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
    self.drive_slot(drive_id).map(|slot| &slot.idem)
  }

  /// Advertise a fresh group only if every drive was formatted at this mount.
  #[must_use]
  pub fn with_fresh_mount(mut self, fresh: Option<FreshGroup>) -> Self {
    self.fresh_mount = fresh;
    self
  }

  fn drive_slot(&self, drive_id: u16) -> Option<&DriveSlot<S>> {
    if drive_id == 0 {
      Some(&self.drive0)
    } else {
      self.extra_drive_li.get(usize::from(drive_id - 1))
    }
  }

  pub(crate) fn resolve_slot(&self, drive_id: u16) -> ObjResult<ResolvedSlot<S, P>> {
    if drive_id == POOL_DRIVE_ID {
      if let Some(pool) = &self.pool_slot {
        let guard = pool.slot.borrow();
        let Some(slot) = guard.as_ref() else {
          return Err(ObjErr::Backend("object pool is not ready".into()));
        };
        return Ok((SlotStore::Pool(slot.store.clone()), slot.idem.clone()));
      }
      if self.extra_drive_li.is_empty() {
        return Ok((
          SlotStore::Drive(self.drive0.store.clone()),
          self.drive0.idem.clone(),
        ));
      }
      return Err(unknown_drive_err(drive_id));
    }
    let slot = self
      .drive_slot(drive_id)
      .ok_or_else(|| unknown_drive_err(drive_id))?;
    Ok((SlotStore::Drive(slot.store.clone()), slot.idem.clone()))
  }

  fn describe_drives_resp(&self) -> DescribeDrivesResp {
    let pool_ready = match &self.pool_slot {
      Some(pool) => pool.is_ready(),
      None => self.extra_drive_li.is_empty(),
    };
    let mut drive_li = Vec::with_capacity(self.drive_cnt());
    drive_li.push(DriveInfoMsg {
      drive_id: 0,
      vol_uuid: self.drive0.vol_uuid,
    });
    for (idx, slot) in self.extra_drive_li.iter().enumerate() {
      let drive_id = u16::try_from(idx + 1).unwrap_or(0);
      drive_li.push(DriveInfoMsg {
        drive_id,
        vol_uuid: slot.vol_uuid,
      });
    }
    DescribeDrivesResp {
      wire_ver: OBJ_WIRE_VERSION,
      pool_ready,
      drive_li,
    }
  }

  fn resolve_cluster_identity(&self, drive_id: u16) -> ObjResult<Option<[u8; 16]>> {
    if drive_id == POOL_DRIVE_ID {
      if let Some(pool) = &self.pool_slot {
        let guard = pool.slot.borrow();
        let Some(slot) = guard.as_ref() else {
          return Err(ObjErr::Backend("object pool is not ready".into()));
        };
        return Ok(
          slot
            .store
            .cluster_identity()
            .or_else(|| (slot.vol_uuid != [0; 16]).then_some(slot.vol_uuid)),
        );
      }
      if self.extra_drive_li.is_empty() {
        return Ok(
          self
            .drive0
            .store
            .cluster_identity()
            .or_else(|| (self.drive0.vol_uuid != [0; 16]).then_some(self.drive0.vol_uuid)),
        );
      }
      return Err(unknown_drive_err(drive_id));
    }
    let slot = self
      .drive_slot(drive_id)
      .ok_or_else(|| unknown_drive_err(drive_id))?;
    Ok(
      slot
        .store
        .cluster_identity()
        .or_else(|| (slot.vol_uuid != [0; 16]).then_some(slot.vol_uuid)),
    )
  }
}

impl<
  St: RpcStream + 'static,
  S: ObjStore + ObjStreamStore + Clone + 'static,
  P: ObjStore + ObjStreamStore + Clone + 'static,
> StreamRpcHandler<St> for ObjRpcHandler<S, P>
where
  P::PinnedFile: PinnedSource<Duplicate = <S::PinnedFile as PinnedSource>::Duplicate>,
{
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, mut stream: St) -> RpcResult<()> {
    if first.service_id != SVC_OBJ {
      return send_rpc_err(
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
      return send_rpc_err(&mut stream, SVC_OBJ, first.method_id, code, msg).await;
    }
    match first.method_id {
      M_FRESH_DRIVES => {
        let mut ids = Vec::new();
        let requested: FreshGroup = match decode_msg(&first.payload) {
          Ok(group) => group,
          Err(err) => {
            return send_rpc_err(&mut stream, SVC_OBJ, M_FRESH_DRIVES, 400, &err.to_string()).await;
          }
        };
        if self.fresh_mount.as_ref() == Some(&requested)
          && self.pool_slot.as_ref().is_some_and(|p| !p.is_ready())
        {
          ids.push(self.drive0.vol_uuid);
          ids.extend(self.extra_drive_li.iter().map(|d| d.vol_uuid));
        }
        return write_rpc_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, first.method_id, encode_msg(&ids)?),
          true,
        )
        .await;
      }
      M_DESCRIBE_DRIVES => {
        let resp = self.describe_drives_resp();
        let payload = encode_msg(&resp)?;
        return write_rpc_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, M_DESCRIBE_DRIVES, payload),
          true,
        )
        .await;
      }
      M_QUERY_IDEM => {
        let req: ObjIdemQueryReq = match decode_msg(&first.payload) {
          Ok(r) => r,
          Err(err) => {
            return send_rpc_err(&mut stream, SVC_OBJ, M_QUERY_IDEM, 400, &err.to_string()).await;
          }
        };
        let (_, idem) = match self.resolve_slot(req.drive_id) {
          Ok(found) => found,
          Err(err) => {
            let (code, msg) = encode_obj_err(&err);
            return send_rpc_err(&mut stream, SVC_OBJ, M_QUERY_IDEM, code, &msg).await;
          }
        };
        let status = idem.query_status(req.idem_key);
        let resp = ObjIdemQueryResp {
          state: status.state,
          err_code: status.err_code,
          err_msg: status.err_msg,
        };
        let payload = encode_msg(&resp)?;
        return write_rpc_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, M_QUERY_IDEM, payload),
          true,
        )
        .await;
      }
      M_CLUSTER_ID => {
        let drive_id: u16 = match decode_msg(&first.payload) {
          Ok(id) => id,
          Err(err) => {
            return send_rpc_err(&mut stream, SVC_OBJ, M_CLUSTER_ID, 400, &err.to_string()).await;
          }
        };
        let resp = match self.resolve_cluster_identity(drive_id) {
          Ok(id) => id,
          Err(err) => {
            let (code, msg) = encode_obj_err(&err);
            return send_rpc_err(&mut stream, SVC_OBJ, M_CLUSTER_ID, code, &msg).await;
          }
        };
        return write_rpc_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, M_CLUSTER_ID, encode_msg(&resp)?),
          true,
        )
        .await;
      }
      M_PUT_STREAM => {
        let cell = Rc::new(Cell::new(Some(stream)));
        if let Err(err) = Box::pin(handle_put_stream(self, &ctx, &first, &cell)).await
          && let Some(mut s) = cell.take()
        {
          let (code, msg) = encode_obj_err(&err);
          let _ = hio_exec::timeout(
            Duration::from_millis(100),
            send_rpc_err(&mut s, SVC_OBJ, M_PUT_STREAM, code, &msg),
          )
          .await;
        }
        return Ok(());
      }
      M_GET_STREAM => {
        let cell = Rc::new(Cell::new(Some(stream)));
        if let Err(err) = Box::pin(handle_get_stream(self, &ctx, &first, &cell)).await
          && let Some(mut s) = cell.take()
        {
          let (code, msg) = encode_obj_err(&err);
          let _ = hio_exec::timeout(
            Duration::from_millis(100),
            send_rpc_err(&mut s, SVC_OBJ, M_GET_STREAM, code, &msg),
          )
          .await;
        }
        return Ok(());
      }
      M_PUT_PACKED_STREAM => {
        let cell = Rc::new(Cell::new(Some(stream)));
        if let Err(err) = Box::pin(handle_put_packed_stream(self, &ctx, &first, &cell)).await
          && let Some(mut s) = cell.take()
        {
          let (code, msg) = err.encode();
          let _ = hio_exec::timeout(
            Duration::from_millis(100),
            send_rpc_err(&mut s, SVC_OBJ, M_PUT_PACKED_STREAM, code, &msg),
          )
          .await;
        }
        return Ok(());
      }
      _ => {}
    }

    let decoded = match decode_unary(first.method_id, &first.payload) {
      Ok(req) => req,
      Err(err) => {
        let (code, msg) = encode_obj_err(&err);
        return send_rpc_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await;
      }
    };
    let drive_id = decoded.drive_id();
    let (store, idem) = match self.resolve_slot(drive_id) {
      Ok(found) => found,
      Err(err) => {
        let (code, msg) = encode_obj_err(&err);
        return send_rpc_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await;
      }
    };

    let res = if decoded.is_mutation()
      && let Some(idem_key) = ctx.idem_key()
    {
      loop {
        if let Err(err) = ctx.check() {
          let (code, msg) = match err {
            RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
            _ => (ERR_CANCELED, "request canceled"),
          };
          return send_rpc_err(&mut stream, SVC_OBJ, first.method_id, code, msg).await;
        }
        match idem.begin(idem_key) {
          IdemBegin::Cached(IdemOutcome::Ok(payload)) => break Ok(payload),
          IdemBegin::Cached(IdemOutcome::Err { code, msg }) => {
            return send_rpc_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await;
          }
          IdemBegin::InFlight(waiter) => match waiter.wait_cancellable(&ctx).await {
            Ok(Some(IdemOutcome::Ok(payload))) => break Ok(payload),
            Ok(Some(IdemOutcome::Err { code, msg })) => {
              return send_rpc_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await;
            }
            // Prior executor aborted without committing; re-check budget and re-acquire slot.
            Ok(None) => continue,
            Err(err) => {
              let (code, msg) = idem_wait_error(err);
              return send_rpc_err(&mut stream, SVC_OBJ, first.method_id, code, msg).await;
            }
          },
          IdemBegin::Execute(guard) => {
            let out = Box::pin(execute_unary(&store, decoded)).await;
            match &out {
              Ok(payload) => guard.commit(IdemOutcome::Ok(payload.clone())),
              Err(err) if is_non_cacheable_idem_err(err) => {
                // Do not cache transient fencing, CAS, quorum, or RPC transport errors.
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
            break out;
          }
          IdemBegin::Full => {
            return send_rpc_err(
              &mut stream,
              SVC_OBJ,
              first.method_id,
              ERR_BACKEND,
              "idempotency table full",
            )
            .await;
          }
        }
      }
    } else {
      Box::pin(execute_unary(&store, decoded)).await
    };

    match res {
      Ok(payload) => {
        write_rpc_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, first.method_id, payload),
          true,
        )
        .await
      }
      Err(err) => {
        let (code, msg) = encode_obj_err(&err);
        send_rpc_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await
      }
    }
  }
}

impl<
  D: UdpDriver + 'static,
  S: ObjStore + ObjStreamStore + Clone + 'static,
  P: ObjStore + ObjStreamStore + Clone + 'static,
> RpcHandler<D> for ObjRpcHandler<S, P>
where
  P::PinnedFile: PinnedSource<Duplicate = <S::PinnedFile as PinnedSource>::Duplicate>,
{
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, stream: PlainStream<D>) -> RpcResult<()> {
    <Self as StreamRpcHandler<PlainStream<D>>>::handle(self, ctx, first, stream).await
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
  Delete(DeleteReq),
  ListPage(ListPageReqMsg),
  ReadPage(ReadPageMsg),
  PrefixEmpty(ListPageReqMsg),
  FenceEpoch(FenceReq),
  Packed(PackedUnary),
}

impl DecodedUnary {
  const fn drive_id(&self) -> u16 {
    match self {
      Self::Put(r) => r.drive_id,
      Self::Get(r) | Self::Head(r) => r.drive_id,
      Self::Delete(r) => r.drive_id,
      Self::RangeRead(r) => r.drive_id,
      Self::ListPage(r) | Self::PrefixEmpty(r) => r.drive_id,
      Self::ReadPage(r) => r.drive_id,
      Self::FenceEpoch(r) => r.drive_id,
      Self::Packed(r) => r.drive_id(),
    }
  }

  const fn is_mutation(&self) -> bool {
    match self {
      Self::Put(_) | Self::Delete(_) | Self::FenceEpoch(_) => true,
      Self::Packed(r) => r.is_mutation(),
      _ => false,
    }
  }
}

fn decode_unary(method_id: u32, payload: &[u8]) -> Result<DecodedUnary, ObjErr> {
  match method_id {
    M_PUT => decode_msg(payload)
      .map(DecodedUnary::Put)
      .map_err(map_rpc_err),
    M_GET => decode_msg(payload)
      .map(DecodedUnary::Get)
      .map_err(map_rpc_err),
    M_RANGE_READ => decode_msg(payload)
      .map(DecodedUnary::RangeRead)
      .map_err(map_rpc_err),
    M_HEAD => decode_msg(payload)
      .map(DecodedUnary::Head)
      .map_err(map_rpc_err),
    M_DELETE => decode_msg(payload)
      .map(DecodedUnary::Delete)
      .map_err(map_rpc_err),
    M_READ_PAGE => decode_msg(payload)
      .map(DecodedUnary::ReadPage)
      .map_err(map_rpc_err),
    M_PREFIX_EMPTY => decode_msg(payload)
      .map(DecodedUnary::PrefixEmpty)
      .map_err(map_rpc_err),
    M_LIST_PAGE => decode_msg(payload)
      .map(DecodedUnary::ListPage)
      .map_err(map_rpc_err),
    M_FENCE_EPOCH => decode_msg(payload)
      .map(DecodedUnary::FenceEpoch)
      .map_err(map_rpc_err),
    M_PUT_PACKED_BATCH => decode_msg(payload)
      .map(|r| DecodedUnary::Packed(PackedUnary::PutPackedBatch(r)))
      .map_err(map_rpc_err),
    M_GET_PACKED_NEEDLE => decode_msg(payload)
      .map(|r| DecodedUnary::Packed(PackedUnary::GetPackedNeedle(r)))
      .map_err(map_rpc_err),
    M_RANGE_READ_PACKED_NEEDLE => decode_msg(payload)
      .map(|r| DecodedUnary::Packed(PackedUnary::RangeReadPackedNeedle(r)))
      .map_err(map_rpc_err),
    M_COMPACT_PACKED_VOLUME => decode_msg(payload)
      .map(|r| DecodedUnary::Packed(PackedUnary::CompactPackedVolume(r)))
      .map_err(map_rpc_err),
    M_RECORD_STAT_DELTA => decode_msg(payload)
      .map(|r| DecodedUnary::Packed(PackedUnary::RecordStatDelta(r)))
      .map_err(map_rpc_err),
    M_DELETE_EMPTY_PACK => decode_msg(payload)
      .map(|r| DecodedUnary::Packed(PackedUnary::DeleteEmptyPack(r)))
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
      let cond = req.to_cond()?;
      let deleted = store.delete(&key, cond).await?;
      encode_msg(&DeleteResp { deleted }).map_err(map_rpc_err)
    }
    DecodedUnary::PrefixEmpty(req) => {
      let cursor = req.start_after.map(ListCursor::new);
      let empty = store.prefix_empty(&req.prefix, cursor.as_ref()).await?;
      encode_msg(&empty).map_err(map_rpc_err)
    }
    DecodedUnary::ReadPage(req) => {
      let limit = req.limit as usize;
      if limit > ReadPageReq::MAX_ITEM {
        return Err(ObjErr::InvalidArg("catalog batch limit exceeded".into()));
      }
      let page = match req.prefix {
        Some(prefix) if req.key_li.is_empty() => {
          let scan = ListPageReq {
            prefix: prefix.into(),
            start_after: req.start_after.map(ListCursor::new),
            limit,
          };
          store.read_page(ReadPageReq::Scan(&scan)).await?
        }
        None if req.start_after.is_none() && req.key_li.len() == limit => {
          let keys = req
            .key_li
            .iter()
            .map(|k| ObjKey::parse(k))
            .collect::<ObjResult<Vec<_>>>()?;
          store.read_page(ReadPageReq::KeyList(&keys)).await?
        }
        _ => return Err(ObjErr::InvalidArg("invalid catalog batch".into())),
      };
      let item_li = page
        .item_li
        .into_iter()
        .map(|row| ObjDataResp {
          meta: MetaMsg::from_meta(&row.meta),
          data: row.data,
        })
        .collect();
      encode_msg(&ReadPageResp {
        item_li,
        next_cursor: page.next_cursor.map(|c| c.as_str().to_owned()),
      })
      .map_err(map_rpc_err)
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
    DecodedUnary::Packed(req) => execute_packed_unary(store, req).await,
  }
}
