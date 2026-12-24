//! Peer object-storage client with zero-serialization local short-circuit.

use std::{
  cell::Cell,
  future::Future,
  process, ptr,
  time::{Duration, SystemTime, UNIX_EPOCH},
};

use anydb_spi_obj::{
  ChecksumHasher, ListCursor, ListPage, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallBudget, CallOpts, MsgKind, RpcClient, RpcErr, RpcFrame, decode_msg, encode_msg, read_frame,
  write_frame,
};
use hio_trait::UdpDriver;

use crate::proto::{
  BytesResp, DeleteResp, FenceReq, FenceResp, GetChunkMsg, GetEndMsg, GetStreamInitMsg,
  IDEM_UNKNOWN, KeyReq, ListPageReqMsg, ListPageRespMsg, M_DELETE, M_FENCE_EPOCH, M_GET,
  M_GET_STREAM, M_HEAD, M_LIST_PAGE, M_PUT, M_PUT_STREAM, M_QUERY_IDEM, M_RANGE_READ, MetaMsg,
  OBJ_WIRE_VERSION, ObjDataResp, ObjIdemQueryReq, ObjIdemQueryResp, PutChunkMsg, PutCommitMsg,
  PutReq, PutStreamInitMsg, RangeReq, SVC_OBJ, StreamCreditMsg, decode_obj_err,
};

enum Target<D: UdpDriver, S> {
  Local(S),
  Remote {
    client: RpcClient<D>,
    drive_id: u16,
    timeout: Duration,
  },
}

/// Object-storage client routing local nodes directly without `icode` or network I/O.
pub struct PeerObjClient<D: UdpDriver, S> {
  target: Target<D, S>,
  short_circuit_cnt: Cell<u64>,
  remote_rpc_cnt: Cell<u64>,
  peak_inflight: Cell<usize>,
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
  let mixed = splitmix64(nanos ^ seq.rotate_left(17))
    ^ splitmix64(addr ^ pid.rotate_left(33));
  mixed.max(1)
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

  /// Creates a remote client communicating over `hio_rpc` targeting `drive_id = 0`.
  pub fn remote(client: RpcClient<D>, timeout: Duration) -> Self {
    Self::remote_drive(client, 0, timeout)
  }

  /// Creates a remote client communicating over `hio_rpc` targeting an explicit `drive_id`.
  pub fn remote_drive(client: RpcClient<D>, drive_id: u16, timeout: Duration) -> Self {
    Self {
      target: Target::Remote {
        client,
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
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = PutReq::from_drive_args(*drive_id, key, data, &cond);
        let meta: MetaMsg = client
          .unary_with_opts(
            SVC_OBJ,
            M_PUT,
            &req,
            CallOpts::default()
              .with_timeout(*timeout)
              .with_idem_key(idem_key),
          )
          .await
          .map_err(map_err)?;
        meta.into_meta()
      }
    }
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
        client,
        drive_id,
        timeout,
      } => client
        .unary(
          SVC_OBJ,
          M_QUERY_IDEM,
          &ObjIdemQueryReq {
            drive_id: *drive_id,
            idem_key,
          },
          Some(*timeout),
        )
        .await
        .map_err(map_err),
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
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = KeyReq {
          drive_id: *drive_id,
          key: key.as_str().to_owned(),
        };
        let resp: ObjDataResp = client
          .unary(SVC_OBJ, M_GET, &req, Some(*timeout))
          .await
          .map_err(map_err)?;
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
    }
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.range_read(key, range).await
      }
      Target::Remote {
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = RangeReq {
          drive_id: *drive_id,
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
      Target::Remote {
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = KeyReq {
          drive_id: *drive_id,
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
      Target::Remote {
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = KeyReq {
          drive_id: *drive_id,
          key: key.as_str().to_owned(),
        };
        let resp: DeleteResp = client
          .unary_with_opts(
            SVC_OBJ,
            M_DELETE,
            &req,
            CallOpts::default()
              .with_timeout(*timeout)
              .with_idem_key(self.alloc_idem_key()),
          )
          .await
          .map_err(map_err)?;
        Ok(resp.deleted)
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
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let req = FenceReq {
          drive_id: *drive_id,
          scope: scope.to_owned(),
          epoch: epoch.0,
        };
        let resp: FenceResp = client
          .unary_with_opts(
            SVC_OBJ,
            M_FENCE_EPOCH,
            &req,
            CallOpts::default()
              .with_timeout(*timeout)
              .with_idem_key(self.alloc_idem_key()),
          )
          .await
          .map_err(map_err)?;
        Ok(Epoch(resp.epoch))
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
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let msg = ListPageReqMsg {
          drive_id: *drive_id,
          prefix: req.prefix.as_ref().to_owned(),
          start_after: req.start_after.as_ref().map(|c| c.as_str().to_owned()),
          limit: req.limit as u32,
        };
        let resp: ListPageRespMsg = client
          .unary(SVC_OBJ, M_LIST_PAGE, &msg, Some(*timeout))
          .await
          .map_err(map_err)?;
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
  }
}

impl<D: UdpDriver + 'static, S: ObjStreamStore> ObjStreamStore for PeerObjClient<D, S> {
  async fn put_stream<F, Fut>(
    &self,
    init: StreamPutInit,
    mut next_chunk: F,
  ) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.put_stream(init, next_chunk).await
      }
      Target::Remote {
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let budget = CallBudget::from_timeout(*timeout);
        let Some(rem_ms) = budget.remaining_ms() else {
          return Err(ObjErr::Backend("rpc timeout".into()));
        };
        let mut stream = client.open_stream().map_err(map_err)?;
        let init_msg = PutStreamInitMsg::from_drive_args(
          *drive_id,
          &init.key,
          &init.cond,
          init.chunk_byte,
          init.max_inflight,
          init.checksum_alg,
        );
        write_item_with_timeout(&mut stream, M_PUT_STREAM, &init_msg, false, Some(rem_ms)).await?;

        let first = read_frame(&mut stream)
          .await
          .map_err(map_err)?
          .ok_or_else(|| ObjErr::Protocol("put_stream closed awaiting initial credit".into()))?;
        let mut credit = match first.kind {
          MsgKind::RespErr => {
            return Err(decode_obj_err(
              first.err_code,
              &String::from_utf8_lossy(&first.payload),
            ));
          }
          MsgKind::StreamItem => {
            let msg: StreamCreditMsg = decode_msg(&first.payload).map_err(map_err)?;
            let granted = (msg.grant as usize).min(init.max_inflight);
            if granted == 0 {
              return Err(ObjErr::Protocol("zero initial credit in put_stream".into()));
            }
            granted
          }
          _ => return Err(ObjErr::Protocol("unexpected put_stream init response".into())),
        };

        let mut inflight = 0_usize;
        let mut seq = 0_u64;
        let mut total_bytes = 0_u64;
        let mut hasher = ChecksumHasher::new(init.checksum_alg);

        loop {
          if budget.is_expired() {
            let _ = client.cancel(&mut stream, SVC_OBJ, M_PUT_STREAM).await;
            return Err(ObjErr::Backend("rpc timeout".into()));
          }
          while credit == 0 {
            if budget.is_expired() {
              let _ = client.cancel(&mut stream, SVC_OBJ, M_PUT_STREAM).await;
              return Err(ObjErr::Backend("rpc timeout".into()));
            }
            let ctrl = read_frame(&mut stream)
              .await
              .map_err(map_err)?
              .ok_or_else(|| ObjErr::Protocol("put_stream closed awaiting credit".into()))?;
            match ctrl.kind {
              MsgKind::RespErr => {
                return Err(decode_obj_err(
                  ctrl.err_code,
                  &String::from_utf8_lossy(&ctrl.payload),
                ));
              }
              MsgKind::StreamItem => {
                let msg: StreamCreditMsg = decode_msg(&ctrl.payload).map_err(map_err)?;
                if msg.grant == 0 {
                  return Err(ObjErr::Protocol("zero credit grant in put_stream".into()));
                }
                let g = msg.grant as usize;
                inflight = inflight.saturating_sub(g);
                credit = (credit + g).min(init.max_inflight);
              }
              _ => return Err(ObjErr::Protocol("unexpected put_stream control frame".into())),
            }
          }

          match next_chunk().await {
            Ok(Some(data)) => {
              if data.len() > init.chunk_byte {
                let _ = client.cancel(&mut stream, SVC_OBJ, M_PUT_STREAM).await;
                return Err(ObjErr::InvalidArg(
                  format!(
                    "chunk len {} exceeds chunk_byte {}",
                    data.len(),
                    init.chunk_byte
                  )
                  .into(),
                ));
              }
              total_bytes += data.len() as u64;
              hasher.update(&data);
              write_item(
                &mut stream,
                M_PUT_STREAM,
                &PutChunkMsg { seq, data },
                false,
              )
              .await?;
              seq += 1;
              credit -= 1;
              inflight += 1;
              if inflight > self.peak_inflight.get() {
                self.peak_inflight.set(inflight);
              }
            }
            Ok(None) => {
              let digest = hasher.finalize();
              let commit = PutCommitMsg {
                wire_ver: OBJ_WIRE_VERSION,
                total_bytes,
                chunk_cnt: seq,
                checksum_alg: digest.alg.tag(),
                checksum_val: digest.value,
              };
              let payload = encode_msg(&commit).map_err(map_err)?;
              write_frame(
                &mut stream,
                &RpcFrame::new(MsgKind::StreamEnd, SVC_OBJ, M_PUT_STREAM, payload),
                true,
              )
              .await
              .map_err(map_err)?;
              break;
            }
            Err(err) => {
              let _ = client.cancel(&mut stream, SVC_OBJ, M_PUT_STREAM).await;
              return Err(err);
            }
          }
        }

        loop {
          let resp = read_frame(&mut stream)
            .await
            .map_err(map_err)?
            .ok_or_else(|| ObjErr::Protocol("put_stream closed awaiting commit ack".into()))?;
          match resp.kind {
            MsgKind::StreamItem => {
              // Drain credit frames already in flight before the final commit response.
              let msg: StreamCreditMsg = decode_msg(&resp.payload).map_err(map_err)?;
              if msg.grant == 0 {
                return Err(ObjErr::Protocol("zero credit grant in put_stream".into()));
              }
              inflight = inflight.saturating_sub(msg.grant as usize);
            }
            MsgKind::RespOk => {
              let meta: MetaMsg = decode_msg(&resp.payload).map_err(map_err)?;
              return meta.into_meta();
            }
            MsgKind::RespErr => {
              return Err(decode_obj_err(
                resp.err_code,
                &String::from_utf8_lossy(&resp.payload),
              ));
            }
            _ => {
              return Err(ObjErr::Protocol(
                "unexpected put_stream commit response".into(),
              ));
            }
          }
        }
      }
    }
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, mut on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    match &self.target {
      Target::Local(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.get_stream(req, on_chunk).await
      }
      Target::Remote {
        client,
        drive_id,
        timeout,
      } => {
        self.remote_rpc_cnt.set(self.remote_rpc_cnt.get() + 1);
        let budget = CallBudget::from_timeout(*timeout);
        let Some(rem_ms) = budget.remaining_ms() else {
          return Err(ObjErr::Backend("rpc timeout".into()));
        };
        let mut stream = client.open_stream().map_err(map_err)?;
        let (has_range, off, len) = match req.range {
          Some(r) => (true, r.off, r.len),
          None => (false, 0, 0),
        };
        let init_msg = GetStreamInitMsg {
          drive_id: *drive_id,
          key: req.key.as_str().to_owned(),
          has_range,
          off,
          len,
          chunk_byte: req.chunk_byte as u32,
          max_inflight: req.max_inflight as u8,
        };
        write_item_with_timeout(&mut stream, M_GET_STREAM, &init_msg, false, Some(rem_ms)).await?;

        let credit_batch = (req.max_inflight / 2).max(1);
        let mut expected_seq = 0_u64;
        let mut total_bytes = 0_u64;
        let mut unacked = 0_usize;

        loop {
          if budget.is_expired() {
            let _ = client.cancel(&mut stream, SVC_OBJ, M_GET_STREAM).await;
            return Err(ObjErr::Backend("rpc timeout".into()));
          }
          let frame = read_frame(&mut stream)
            .await
            .map_err(map_err)?
            .ok_or_else(|| ObjErr::Protocol("get_stream closed before end".into()))?;
          match frame.kind {
            MsgKind::RespErr => {
              return Err(decode_obj_err(
                frame.err_code,
                &String::from_utf8_lossy(&frame.payload),
              ));
            }
            MsgKind::StreamItem => {
              let msg: GetChunkMsg = decode_msg(&frame.payload).map_err(map_err)?;
              if msg.seq != expected_seq {
                let _ = client.cancel(&mut stream, SVC_OBJ, M_GET_STREAM).await;
                return Err(ObjErr::Protocol(
                  format!("get_stream seq mismatch: expected {expected_seq}, got {}", msg.seq)
                    .into(),
                ));
              }
              expected_seq += 1;
              total_bytes += msg.data.len() as u64;
              if let Err(err) = on_chunk(msg.data).await {
                let _ = client.cancel(&mut stream, SVC_OBJ, M_GET_STREAM).await;
                return Err(err);
              }
              unacked += 1;
              if unacked >= credit_batch {
                // Server may finish sending all chunks and close its receive half
                // before the final credit grant arrives; keep reading to observe
                // `StreamEnd` or `RespErr`.
                if let Err(err) = write_item(
                  &mut stream,
                  M_GET_STREAM,
                  &StreamCreditMsg {
                    grant: unacked as u32,
                  },
                  false,
                )
                .await
                  && !matches!(err, ObjErr::Cancelled)
                {
                  return Err(err);
                }
                unacked = 0;
              }
            }
            MsgKind::StreamEnd => {
              let end: GetEndMsg = decode_msg(&frame.payload).map_err(map_err)?;
              if end.total_bytes != total_bytes || end.chunk_cnt != expected_seq {
                return Err(ObjErr::Protocol("get_stream end integrity mismatch".into()));
              }
              return Ok(total_bytes);
            }
            _ => return Err(ObjErr::Protocol("unexpected get_stream frame kind".into())),
          }
        }
      }
    }
  }
}

async fn write_item<D: UdpDriver + 'static, T: icode::Encode>(
  stream: &mut PlainStream<D>,
  method_id: u32,
  msg: &T,
  finish: bool,
) -> ObjResult<()> {
  write_item_with_timeout(stream, method_id, msg, finish, None).await
}

async fn write_item_with_timeout<D: UdpDriver + 'static, T: icode::Encode>(
  stream: &mut PlainStream<D>,
  method_id: u32,
  msg: &T,
  finish: bool,
  timeout_ms: Option<u64>,
) -> ObjResult<()> {
  let payload = encode_msg(msg).map_err(map_err)?;
  write_frame(
    stream,
    &RpcFrame::new(MsgKind::StreamItem, SVC_OBJ, method_id, payload).with_timeout_ms(timeout_ms),
    finish,
  )
  .await
  .map_err(map_err)
}

fn map_err(err: RpcErr) -> ObjErr {
  match err {
    RpcErr::Canceled => ObjErr::Cancelled,
    RpcErr::Status { code, msg } => decode_obj_err(code, &msg),
    other => ObjErr::Backend(other.to_string().into()),
  }
}
