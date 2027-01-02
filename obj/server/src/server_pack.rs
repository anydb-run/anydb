//! Server RPC dispatch and streamed batch handler for `blob_pack` operations.

use anydb_spi_obj::{
  MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjStore, ObjStreamStore, PackWriteItem, PinnedSource,
  RangeSpec,
};
use hio_rpc::{
  CallCtx, IdemBegin, IdemOutcome, MsgKind, RpcFrame, RpcStream, decode_msg, encode_msg,
  idem_wait_error,
};

use crate::{
  proto::{
    BytesResp, DeleteReq, DeleteResp, SVC_OBJ, decode_obj_err, encode_obj_err,
    validate_wire_version,
  },
  proto_pack::{
    CompactPackedVolumeReq, CompactPackedVolumeResp, GetPackedNeedleReq, M_PUT_PACKED_STREAM,
    PackSealResp, PutPackedBatchReq, PutPackedStreamInitMsg, PutPackedStreamItemMsg,
    RangeReadPackedNeedleReq, RecordStatDeltaReq,
  },
  server::ObjRpcHandler,
  stream::{StreamCell, map_rpc_err, read_frame_ctx, write_frame_ctx},
};

pub(crate) enum PackedUnary {
  PutPackedBatch(PutPackedBatchReq),
  GetPackedNeedle(GetPackedNeedleReq),
  RangeReadPackedNeedle(RangeReadPackedNeedleReq),
  CompactPackedVolume(CompactPackedVolumeReq),
  RecordStatDelta(RecordStatDeltaReq),
  DeleteEmptyPack(DeleteReq),
}

impl PackedUnary {
  pub(crate) const fn drive_id(&self) -> u16 {
    match self {
      Self::PutPackedBatch(r) => r.drive_id,
      Self::GetPackedNeedle(r) => r.drive_id,
      Self::RangeReadPackedNeedle(r) => r.drive_id,
      Self::CompactPackedVolume(r) => r.drive_id,
      Self::RecordStatDelta(r) => r.drive_id,
      Self::DeleteEmptyPack(r) => r.drive_id,
    }
  }

  pub(crate) const fn is_mutation(&self) -> bool {
    matches!(
      self,
      Self::PutPackedBatch(_)
        | Self::CompactPackedVolume(_)
        | Self::RecordStatDelta(_)
        | Self::DeleteEmptyPack(_)
    )
  }
}

pub(crate) async fn execute_packed_unary<S: ObjStore>(
  store: &S,
  req: PackedUnary,
) -> Result<Vec<u8>, ObjErr> {
  match req {
    PackedUnary::PutPackedBatch(req) => {
      validate_wire_version(req.wire_ver)?;
      for it in &req.items {
        if it.data.len() > MAX_SMALL_OBJ_BYTE {
          return Err(ObjErr::PayloadTooLarge {
            limit: MAX_SMALL_OBJ_BYTE,
            actual: it.data.len(),
          });
        }
      }
      let pack_key = ObjKey::parse(&req.pack_key)?;
      let cond = req.cond.to_cond()?;
      let refs: Vec<PackWriteItem<'_>> = req
        .items
        .iter()
        .map(|it| PackWriteItem {
          blob_id: it.blob_id,
          data: &it.data,
        })
        .collect();
      let sealed = store
        .put_packed_batch(&pack_key, req.pack_id, &refs, cond)
        .await?;
      encode_msg(&PackSealResp::from_result(&sealed)).map_err(map_rpc_err)
    }
    PackedUnary::GetPackedNeedle(req) => {
      req.validate_wire()?;
      let pack_key = ObjKey::parse(&req.pack_key)?;
      let data = store
        .get_packed_needle_at(&pack_key, req.needle.into_spi())
        .await?;
      encode_msg(&BytesResp { data }).map_err(map_rpc_err)
    }
    PackedUnary::RangeReadPackedNeedle(req) => {
      req.validate_wire()?;
      let pack_key = ObjKey::parse(&req.pack_key)?;
      let data = store
        .range_read_packed_needle_at(
          &pack_key,
          req.needle.into_spi(),
          RangeSpec {
            off: req.off,
            len: req.len,
          },
        )
        .await?;
      encode_msg(&BytesResp { data }).map_err(map_rpc_err)
    }
    PackedUnary::CompactPackedVolume(req) => {
      req.validate_wire()?;
      let old_key = ObjKey::parse(&req.old_pack_key)?;
      let new_key = ObjKey::parse(&req.new_pack_key)?;
      let cond = req.cond.to_cond()?;
      let out = store
        .compact_packed_volume(
          &old_key,
          &new_key,
          req.new_pack_id,
          &req.live_blob_ids,
          cond,
        )
        .await?;
      let resp = CompactPackedVolumeResp {
        sealed: out.as_ref().map(PackSealResp::from_result),
      };
      encode_msg(&resp).map_err(map_rpc_err)
    }
    PackedUnary::RecordStatDelta(req) => {
      validate_wire_version(req.wire_ver)?;
      if req.pack_total_delta != 0 || req.pack_live_delta != 0 {
        store.record_pack_stat_delta(req.pack_total_delta, req.pack_live_delta);
      }
      if req.dedup_logical_delta != 0 || req.dedup_unique_delta != 0 {
        store.record_blob_ref_delta(req.dedup_logical_delta, req.dedup_unique_delta);
      }
      encode_msg(&()).map_err(map_rpc_err)
    }
    PackedUnary::DeleteEmptyPack(req) => {
      let key = ObjKey::parse(&req.key)?;
      let cond = req.to_cond()?;
      let deleted = store.delete_empty_pack(&key, cond).await?;
      encode_msg(&DeleteResp { deleted }).map_err(map_rpc_err)
    }
  }
}

/// Error returned by packed-stream handlers while preserving direct wire status codes.
pub(crate) enum PackStreamErr {
  Obj(ObjErr),
  Wire(u16, &'static str),
}

impl From<ObjErr> for PackStreamErr {
  fn from(err: ObjErr) -> Self {
    Self::Obj(err)
  }
}

impl PackStreamErr {
  pub(crate) fn encode(self) -> (u16, String) {
    match self {
      Self::Obj(err) => encode_obj_err(&err),
      Self::Wire(code, msg) => (code, msg.to_owned()),
    }
  }
}

async fn send_stream_ok<St: RpcStream + 'static>(
  ctx: &CallCtx,
  stream_cell: &StreamCell<St>,
  payload: Vec<u8>,
) -> Result<(), PackStreamErr> {
  let mut s = stream_cell
    .take()
    .ok_or_else(|| ObjErr::Protocol("put_packed_stream missing stream handle".into()))?;
  let res = write_frame_ctx(
    &mut s,
    ctx,
    &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, M_PUT_PACKED_STREAM, payload),
    true,
  )
  .await
  .map_err(PackStreamErr::from);
  if res.is_err() {
    stream_cell.set(Some(s));
  }
  res
}

pub(crate) async fn handle_put_packed_stream<
  St: RpcStream + 'static,
  S: ObjStore + ObjStreamStore + Clone + 'static,
  P: ObjStore + ObjStreamStore + Clone + 'static,
>(
  handler: &ObjRpcHandler<S, P>,
  ctx: &CallCtx,
  first: &RpcFrame,
  stream_cell: &StreamCell<St>,
) -> Result<(), PackStreamErr>
where
  P::PinnedFile: PinnedSource<Duplicate = <S::PinnedFile as PinnedSource>::Duplicate>,
{
  if first.kind != MsgKind::StreamItem {
    return Err(ObjErr::Protocol("put_packed_stream expects StreamItem init frame".into()).into());
  }
  let init: PutPackedStreamInitMsg = decode_msg(&first.payload).map_err(map_rpc_err)?;
  validate_wire_version(init.wire_ver)?;
  if init.idem_key == 0 {
    return Err(ObjErr::Protocol("put_packed_stream requires non-zero idem_key".into()).into());
  }
  let pack_key = ObjKey::parse(&init.pack_key)?;
  let cond = init.cond.to_cond()?;
  let (store, idem) = handler.resolve_slot(init.drive_id)?;

  loop {
    if let Err(err) = ctx.check() {
      let (code, msg) = idem_wait_error(err);
      return Err(PackStreamErr::Wire(code, msg));
    }
    match idem.begin(init.idem_key) {
      IdemBegin::Cached(IdemOutcome::Ok(payload)) => {
        return send_stream_ok(ctx, stream_cell, payload).await;
      }
      IdemBegin::Cached(IdemOutcome::Err { code, msg }) => {
        return Err(decode_obj_err(code, &msg).into());
      }
      IdemBegin::InFlight(waiter) => match waiter.wait_cancellable(ctx).await {
        Ok(Some(IdemOutcome::Ok(payload))) => {
          return send_stream_ok(ctx, stream_cell, payload).await;
        }
        Ok(Some(IdemOutcome::Err { code, msg })) => {
          return Err(decode_obj_err(code, &msg).into());
        }
        // Prior executor aborted without committing; re-check budget and re-acquire slot.
        Ok(None) => continue,
        Err(err) => {
          let (code, msg) = idem_wait_error(err);
          return Err(PackStreamErr::Wire(code, msg));
        }
      },
      IdemBegin::Full => return Err(ObjErr::Backend("idempotency table full".into()).into()),
      IdemBegin::Execute(guard) => {
        let cap = (init.item_cnt as usize).min(1024);
        let mut items: Vec<(u64, Vec<u8>)> = Vec::with_capacity(cap);
        for expected_seq in 0..init.item_cnt {
          let mut s = stream_cell
            .take()
            .ok_or_else(|| ObjErr::Protocol("put_packed_stream missing stream handle".into()))?;
          let frame_res = read_frame_ctx(&mut s, ctx).await;
          stream_cell.set(Some(s));
          let Some(frame) = frame_res? else {
            return Err(ObjErr::Protocol("put_packed_stream truncated before end".into()).into());
          };
          match frame.kind {
            MsgKind::Cancel => return Err(ObjErr::Cancelled.into()),
            MsgKind::StreamItem => {
              let item: PutPackedStreamItemMsg = decode_msg(&frame.payload).map_err(map_rpc_err)?;
              if item.seq != expected_seq {
                return Err(
                  ObjErr::Protocol(
                    format!(
                      "put_packed_stream seq mismatch: expected {expected_seq}, got {}",
                      item.seq
                    )
                    .into(),
                  )
                  .into(),
                );
              }
              if item.data.len() > MAX_SMALL_OBJ_BYTE {
                return Err(
                  ObjErr::PayloadTooLarge {
                    limit: MAX_SMALL_OBJ_BYTE,
                    actual: item.data.len(),
                  }
                  .into(),
                );
              }
              items.push((item.blob_id, item.data));
            }
            _ => {
              return Err(
                ObjErr::Protocol("unexpected frame kind in put_packed_stream".into()).into(),
              );
            }
          }
        }
        if let Err(err) = ctx.check() {
          let (code, msg) = idem_wait_error(err);
          return Err(PackStreamErr::Wire(code, msg));
        }
        let refs: Vec<PackWriteItem<'_>> = items
          .iter()
          .map(|(blob_id, data)| PackWriteItem {
            blob_id: *blob_id,
            data: data.as_slice(),
          })
          .collect();
        let res = store
          .put_packed_batch(&pack_key, init.pack_id, &refs, cond)
          .await;
        return match res {
          Ok(sealed) => {
            let payload = encode_msg(&PackSealResp::from_result(&sealed)).map_err(map_rpc_err)?;
            guard.commit(IdemOutcome::Ok(payload.clone()));
            send_stream_ok(ctx, stream_cell, payload).await
          }
          Err(err) if super::server::is_non_cacheable_idem_err(&err) => {
            drop(guard);
            Err(err.into())
          }
          Err(err) => {
            let (code, msg) = encode_obj_err(&err);
            guard.commit(IdemOutcome::Err {
              code,
              msg: msg.into_boxed_str(),
            });
            Err(err.into())
          }
        };
      }
    }
  }
}
