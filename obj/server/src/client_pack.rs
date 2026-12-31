//! Packed batch, needle read, and compaction client implementation for [`PeerObjClient`].

use std::cell::{Cell, RefCell};

use anydb_spi_obj::{
  DeleteCond, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjResult, ObjStorageStats, ObjStore,
  PackSealResult, PackWriteItem, PackedNeedleRef, PutCond, RangeSpec,
};
use hio_exec::salt::instance_salt;
use hio_rpc::{CallBudget, CallOpts, MsgKind, RpcConn, RpcErr, RpcFrame, decode_msg, encode_msg};
use hio_sync::Notify;
use hio_trait::UdpDriver;

use crate::{
  client::{PeerObjClient, RemoteTarget, StatSyncState, call_with_reconnect},
  client_stream::{
    RetryDecision, StreamRetry, attempt_budget_for, cancel_best_effort, map_err, open_stream_once,
    read_frame_budget, write_frame_budget,
  },
  proto::{
    BytesResp, DeleteReq, DeleteResp, OBJ_WIRE_VERSION, SVC_OBJ, decode_obj_err, encode_cond_fields,
  },
  proto_pack::{
    CompactPackedVolumeReq, CompactPackedVolumeResp, GetPackedNeedleReq, M_COMPACT_PACKED_VOLUME,
    M_DELETE_EMPTY_PACK, M_GET_PACKED_NEEDLE, M_PUT_PACKED_BATCH, M_PUT_PACKED_STREAM,
    M_RANGE_READ_PACKED_NEEDLE, M_RECORD_STAT_DELTA, PackSealResp, PutPackedBatchReq,
    PutPackedStreamInitMsg, PutPackedStreamItemMsg, RangeReadPackedNeedleReq, RecordStatDeltaReq,
  },
};

/// Arguments for [`PeerObjClient::compact_packed_volume_with_idem`].
#[derive(Debug, Clone)]
#[must_use]
pub struct CompactVolumeArgs<'a> {
  /// Source pack object key to compact from.
  pub old_pack_key: &'a ObjKey,
  /// Destination pack object key to seal live needles into.
  pub new_pack_key: &'a ObjKey,
  /// Numeric identifier assigned to the destination pack.
  pub new_pack_id: u64,
  /// Blob identifiers to preserve in the destination pack.
  pub live_blob_ids: &'a [u64],
  /// Write precondition enforced when sealing the destination pack.
  pub cond: PutCond,
  /// Caller-supplied idempotency key for safe retry deduplication.
  pub idem_key: u64,
}

struct PutPackedBatchArgs<'a> {
  pack_key: &'a ObjKey,
  pack_id: u64,
  items: &'a [PackWriteItem<'a>],
  cond: &'a PutCond,
  idem_key: u64,
}

struct StatFlushGuard<'a> {
  state: &'a RefCell<StatSyncState>,
  notify: &'a Notify,
}

impl Drop for StatFlushGuard<'_> {
  fn drop(&mut self) {
    {
      let mut st = self.state.borrow_mut();
      st.flushing = false;
    }
    self.notify.notify_waiter_li();
  }
}

const MAX_UNARY_PACKED_ITEMS: usize = 4096;

thread_local! {
  static CLIENT_INSTANCE_SEQ: Cell<u64> = const { Cell::new(0) };
}

pub(crate) fn new_idem_salt() -> u64 {
  let seq = CLIENT_INSTANCE_SEQ.with(|cell| {
    let next = cell.get().wrapping_add(1);
    cell.set(next);
    next
  });
  instance_salt(seq)
}

impl<D: UdpDriver + 'static, S: ObjStore, C: RpcConn + 'static> PeerObjClient<D, S, C> {
  /// Packs `items` using an explicit idempotency key for safe retry deduplication.
  pub async fn put_packed_batch_with_idem(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
    idem_key: u64,
  ) -> ObjResult<PackSealResult> {
    self
      .packed_put_batch_with_idem_impl(pack_key, pack_id, items, cond, idem_key)
      .await
  }

  /// Compacts a packed volume using an explicit idempotency key for safe retry deduplication.
  pub async fn compact_packed_volume_with_idem(
    &self,
    args: CompactVolumeArgs<'_>,
  ) -> ObjResult<Option<PackSealResult>> {
    self.packed_compact_volume_with_idem_impl(args).await
  }

  pub(crate) async fn packed_put_batch_impl(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    self
      .packed_put_batch_with_idem_impl(pack_key, pack_id, items, cond, self.alloc_idem_key())
      .await
  }

  async fn packed_put_batch_with_idem_impl(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
    idem_key: u64,
  ) -> ObjResult<PackSealResult> {
    for it in items {
      if it.data.len() > MAX_SMALL_OBJ_BYTE {
        return Err(ObjErr::PayloadTooLarge {
          limit: MAX_SMALL_OBJ_BYTE,
          actual: it.data.len(),
        });
      }
    }
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.put_packed_batch(pack_key, pack_id, items, cond).await
      }
      Err(remote) => {
        let total_bytes = items
          .iter()
          .fold(0_usize, |acc, it| acc.saturating_add(it.data.len()));
        let args = PutPackedBatchArgs {
          pack_key,
          pack_id,
          items,
          cond: &cond,
          idem_key,
        };
        if total_bytes <= MAX_SMALL_OBJ_BYTE && items.len() <= MAX_UNARY_PACKED_ITEMS {
          self.remote_put_packed_batch_unary(remote, args).await
        } else {
          self.remote_put_packed_batch_stream(remote, args).await
        }
      }
    }
  }

  pub(crate) async fn packed_get_needle_at_impl(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.get_packed_needle_at(pack_key, needle).await
      }
      Err(remote) => {
        let mut req = GetPackedNeedleReq::from_args(0, pack_key, needle);
        let resp: BytesResp = call_with_reconnect(
          remote.endpoint,
          &self.remote_rpc_cnt,
          async |client, drive_id| {
            req.drive_id = drive_id;
            client
              .unary(SVC_OBJ, M_GET_PACKED_NEEDLE, &req, Some(remote.timeout))
              .await
          },
        )
        .await?;
        Ok(resp.data)
      }
    }
  }

  pub(crate) async fn packed_range_read_needle_at_impl(
    &self,
    pack_key: &ObjKey,
    needle: PackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.range_read_packed_needle_at(pack_key, needle, range).await
      }
      Err(remote) => {
        let mut req = RangeReadPackedNeedleReq::from_args(0, pack_key, needle, range);
        let resp: BytesResp = call_with_reconnect(
          remote.endpoint,
          &self.remote_rpc_cnt,
          async |client, drive_id| {
            req.drive_id = drive_id;
            client
              .unary(
                SVC_OBJ,
                M_RANGE_READ_PACKED_NEEDLE,
                &req,
                Some(remote.timeout),
              )
              .await
          },
        )
        .await?;
        Ok(resp.data)
      }
    }
  }

  pub(crate) async fn packed_compact_volume_impl(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    self
      .packed_compact_volume_with_idem_impl(CompactVolumeArgs {
        old_pack_key,
        new_pack_key,
        new_pack_id,
        live_blob_ids,
        cond,
        idem_key: self.alloc_idem_key(),
      })
      .await
  }

  async fn packed_compact_volume_with_idem_impl(
    &self,
    args: CompactVolumeArgs<'_>,
  ) -> ObjResult<Option<PackSealResult>> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.compact_packed_volume(
          args.old_pack_key,
          args.new_pack_key,
          args.new_pack_id,
          args.live_blob_ids,
          args.cond,
        )
        .await
      }
      Err(remote) => {
        self.flush_stat_deltas_impl().await;
        let mut req = CompactPackedVolumeReq::from_args(
          0,
          args.old_pack_key,
          args.new_pack_key,
          args.new_pack_id,
          args.live_blob_ids,
          &args.cond,
        );
        let resp: CompactPackedVolumeResp = call_with_reconnect(
          remote.endpoint,
          &self.remote_rpc_cnt,
          async |client, drive_id| {
            req.drive_id = drive_id;
            let opts = CallOpts::default()
              .with_timeout(remote.timeout)
              .with_idem_key(args.idem_key);
            client
              .unary_with_opts(SVC_OBJ, M_COMPACT_PACKED_VOLUME, &req, opts)
              .await
          },
        )
        .await?;
        resp.sealed.map(PackSealResp::into_result).transpose()
      }
    }
  }

  async fn remote_put_packed_batch_unary(
    &self,
    remote: RemoteTarget<'_, D, C>,
    args: PutPackedBatchArgs<'_>,
  ) -> ObjResult<PackSealResult> {
    let mut req =
      PutPackedBatchReq::from_args(0, args.pack_key, args.pack_id, args.items, args.cond);
    let resp: PackSealResp = call_with_reconnect(
      remote.endpoint,
      &self.remote_rpc_cnt,
      async |client, drive_id| {
        req.drive_id = drive_id;
        let opts = CallOpts::default()
          .with_timeout(remote.timeout)
          .with_idem_key(args.idem_key);
        client
          .unary_with_opts(SVC_OBJ, M_PUT_PACKED_BATCH, &req, opts)
          .await
      },
    )
    .await?;
    resp.into_result()
  }

  async fn remote_put_packed_batch_stream(
    &self,
    remote: RemoteTarget<'_, D, C>,
    args: PutPackedBatchArgs<'_>,
  ) -> ObjResult<PackSealResult> {
    let item_cnt = u32::try_from(args.items.len())
      .map_err(|_| ObjErr::InvalidArg("packed batch item count exceeds u32::MAX".into()))?;
    let budget = CallBudget::from_timeout(remote.timeout);
    let mut retry = StreamRetry::new();
    self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);

    loop {
      let mut bs = open_stream_once(remote.endpoint, &budget, &mut retry).await?;
      let attempt_budget = attempt_budget_for(&budget, &bs.client, retry.excluded_mask());
      let init_msg = PutPackedStreamInitMsg {
        drive_id: bs.drive_slot,
        wire_ver: OBJ_WIRE_VERSION,
        idem_key: args.idem_key,
        pack_key: args.pack_key.as_str().to_owned(),
        pack_id: args.pack_id,
        item_cnt,
        cond: encode_cond_fields(args.cond),
      };
      let init_payload = encode_msg(&init_msg).map_err(map_err)?;
      let Some(rem_ms) = attempt_budget.remaining_ms() else {
        return Err(map_err(RpcErr::Timeout));
      };
      let init_frame = RpcFrame::new(
        MsgKind::StreamItem,
        SVC_OBJ,
        M_PUT_PACKED_STREAM,
        init_payload,
      )
      .with_timeout_ms(Some(rem_ms));
      let mut early_write_err = None;
      if let Err(err) = write_frame_budget(
        &mut bs.stream,
        &init_frame,
        args.items.is_empty(),
        &attempt_budget,
      )
      .await
      {
        if matches!(err, RpcErr::Canceled | RpcErr::Closed) {
          early_write_err = Some(err);
        } else {
          if matches!(err, RpcErr::Timeout) {
            cancel_best_effort(&mut bs.stream, M_PUT_PACKED_STREAM).await;
          }
          match retry.on_stream_failure(remote.endpoint, &bs, err, &budget) {
            RetryDecision::Retry => continue,
            RetryDecision::Fail(obj_err) => return Err(obj_err),
          }
        }
      }

      if early_write_err.is_none() {
        for (idx, item) in args.items.iter().enumerate() {
          let Some(rem_ms) = budget.remaining_ms() else {
            early_write_err = Some(RpcErr::Timeout);
            break;
          };
          let msg = PutPackedStreamItemMsg {
            seq: idx as u32,
            blob_id: item.blob_id,
            data: item.data.to_vec(),
          };
          let payload = encode_msg(&msg).map_err(map_err)?;
          let frame = RpcFrame::new(MsgKind::StreamItem, SVC_OBJ, M_PUT_PACKED_STREAM, payload)
            .with_timeout_ms(Some(rem_ms));
          let is_last = idx + 1 == args.items.len();
          if let Err(err) = write_frame_budget(&mut bs.stream, &frame, is_last, &budget).await {
            early_write_err = Some(err);
            break;
          }
        }
      }
      let early_write_err = match early_write_err {
        Some(err) if !matches!(err, RpcErr::Canceled | RpcErr::Closed) => {
          if matches!(err, RpcErr::Timeout) {
            cancel_best_effort(&mut bs.stream, M_PUT_PACKED_STREAM).await;
          }
          match retry.on_stream_failure(remote.endpoint, &bs, err, &budget) {
            RetryDecision::Retry => continue,
            RetryDecision::Fail(obj_err) => return Err(obj_err),
          }
        }
        other => other,
      };

      let resp_budget = if args.items.is_empty() {
        attempt_budget
      } else {
        budget
      };
      match read_frame_budget(&mut bs.stream, &resp_budget).await {
        Ok(Some(frame)) => match frame.kind {
          MsgKind::RespOk => {
            bs.client.record_stream_success(bs.path_slot);
            let resp: PackSealResp = decode_msg(&frame.payload).map_err(map_err)?;
            return resp.into_result();
          }
          MsgKind::RespErr => {
            return Err(decode_obj_err(
              frame.err_code,
              &String::from_utf8_lossy(&frame.payload),
            ));
          }
          _ => {
            return Err(ObjErr::Protocol(
              "unexpected put_packed_stream response frame".into(),
            ));
          }
        },
        Ok(None) => {
          let had_early = early_write_err.is_some();
          let err = early_write_err.unwrap_or(RpcErr::Closed);
          match retry.on_stream_failure(remote.endpoint, &bs, err, &budget) {
            RetryDecision::Retry => continue,
            RetryDecision::Fail(obj_err) => {
              if had_early {
                return Err(obj_err);
              }
              return Err(ObjErr::Protocol(
                "put_packed_stream closed awaiting response".into(),
              ));
            }
          }
        }
        Err(err) => {
          let report_err = early_write_err.unwrap_or(err);
          if matches!(report_err, RpcErr::Timeout) {
            cancel_best_effort(&mut bs.stream, M_PUT_PACKED_STREAM).await;
          }
          match retry.on_stream_failure(remote.endpoint, &bs, report_err, &budget) {
            RetryDecision::Retry => continue,
            RetryDecision::Fail(obj_err) => return Err(obj_err),
          }
        }
      }
    }
  }

  pub(crate) fn record_pack_stat_delta_impl(&self, total_delta: i64, live_delta: i64) {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.record_pack_stat_delta(total_delta, live_delta);
      }
      Err(_) => {
        let mut st = self.stat_sync.borrow_mut();
        st.pack_total_delta = st.pack_total_delta.saturating_add(total_delta);
        st.pack_live_delta = st.pack_live_delta.saturating_add(live_delta);
      }
    }
  }

  pub(crate) fn record_blob_ref_delta_impl(&self, logical_delta: i64, unique_delta: i64) {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.record_blob_ref_delta(logical_delta, unique_delta);
      }
      Err(_) => {
        let mut st = self.stat_sync.borrow_mut();
        st.dedup_logical_delta = st.dedup_logical_delta.saturating_add(logical_delta);
        st.dedup_unique_delta = st.dedup_unique_delta.saturating_add(unique_delta);
      }
    }
  }

  pub(crate) async fn flush_stat_deltas_impl(&self) {
    let remote = match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.flush_stat_deltas().await;
        return;
      }
      Err(remote) => remote,
    };
    loop {
      self.wait_stat_flush_idle().await;
      let (pt, pl, dl, du) = {
        let mut st = self.stat_sync.borrow_mut();
        let deltas = (
          st.pack_total_delta,
          st.pack_live_delta,
          st.dedup_logical_delta,
          st.dedup_unique_delta,
        );
        if deltas == (0, 0, 0, 0) {
          return;
        }
        st.pack_total_delta = 0;
        st.pack_live_delta = 0;
        st.dedup_logical_delta = 0;
        st.dedup_unique_delta = 0;
        st.flushing = true;
        deltas
      };
      let _guard = StatFlushGuard {
        state: &self.stat_sync,
        notify: &self.stat_flush_notify,
      };
      let idem_key = self.alloc_idem_key();
      let mut req = RecordStatDeltaReq::new(0, pt, pl, dl, du);
      let res: ObjResult<()> = call_with_reconnect(
        remote.endpoint,
        &self.remote_rpc_cnt,
        async |client, drive_id| {
          req.drive_id = drive_id;
          let opts = CallOpts::default()
            .with_timeout(remote.timeout)
            .with_idem_key(idem_key);
          client
            .unary_with_opts(SVC_OBJ, M_RECORD_STAT_DELTA, &req, opts)
            .await
        },
      )
      .await;
      if res.is_err() {
        let mut st = self.stat_sync.borrow_mut();
        st.pack_total_delta = st.pack_total_delta.saturating_add(pt);
        st.pack_live_delta = st.pack_live_delta.saturating_add(pl);
        st.dedup_logical_delta = st.dedup_logical_delta.saturating_add(dl);
        st.dedup_unique_delta = st.dedup_unique_delta.saturating_add(du);
        return;
      }
    }
  }

  pub(crate) async fn packed_delete_empty_pack_impl(
    &self,
    key: &ObjKey,
    cond: DeleteCond,
  ) -> ObjResult<bool> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.delete_empty_pack(key, cond).await
      }
      Err(remote) => {
        self.flush_stat_deltas_impl().await;
        let idem_key = self.alloc_idem_key();
        let mut req = DeleteReq::from_cond(0, key, &cond);
        let resp: DeleteResp = call_with_reconnect(
          remote.endpoint,
          &self.remote_rpc_cnt,
          async |client, drive_id| {
            req.drive_id = drive_id;
            let opts = CallOpts::default()
              .with_timeout(remote.timeout)
              .with_idem_key(idem_key);
            client
              .unary_with_opts(SVC_OBJ, M_DELETE_EMPTY_PACK, &req, opts)
              .await
          },
        )
        .await?;
        Ok(resp.deleted)
      }
    }
  }

  pub(crate) fn storage_stats_impl(&self) -> ObjStorageStats {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.storage_stats()
      }
      Err(_) => ObjStorageStats::default(),
    }
  }
}
