//! In-process HTTP/2 PD and TiKV mock peers with `:path` routing for destroy tests.

use std::{
  cell::{Cell, RefCell},
  net::Ipv4Addr,
  rc::Rc,
  time::Duration,
};

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KvError, PdClient};
use anydb_kv_proto::{
  errorpb,
  kvrpcpb::{UnsafeDestroyRangeRequest, UnsafeDestroyRangeResponse},
  metapb::{Store, StoreLabel, StoreState},
  pdpb::{GetAllStoresResponse, GetStoreRequest, GetStoreResponse, ResponseHeader},
};
use hio::{
  Either, IoError, IoResult, JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  chan::oneshot,
  select,
  tcp::listen,
  time::sleep,
};
use hio_trait::ErrorKind;
use ihash::{HashMap, HashMapExt};
use prost::Message;

const CLUSTER_ID: u64 = 9;
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;

type HeaderRef<'a> = (&'a [u8], &'a [u8]);

/// Minimal RFC 7541 HPACK decoder extracting header pairs for test routing.
struct HpackDecoder {
  dyn_table: Vec<DecodedField>,
}

struct DecodedField {
  name: Vec<u8>,
  val: Vec<u8>,
}

struct DecodedBlock {
  field_li: Vec<DecodedField>,
}

impl HpackDecoder {
  fn new() -> Self {
    Self {
      dyn_table: Vec::new(),
    }
  }

  fn lookup(&self, idx: usize) -> Option<HeaderRef<'_>> {
    if idx == 0 {
      return None;
    }
    if idx <= 61 {
      let (name, val) = match idx {
        1 => (":authority", ""),
        2 => (":method", "GET"),
        3 => (":method", "POST"),
        4 => (":path", "/"),
        5 => (":path", "/index.html"),
        6 => (":scheme", "http"),
        7 => (":scheme", "https"),
        8 => (":status", "200"),
        9 => (":status", "204"),
        10 => (":status", "206"),
        11 => (":status", "304"),
        12 => (":status", "400"),
        13 => (":status", "404"),
        14 => (":status", "500"),
        16 => ("accept-encoding", "gzip, deflate"),
        31 => ("content-type", ""),
        58 => ("user-agent", ""),
        _ => ("", ""),
      };
      return Some((name.as_bytes(), val.as_bytes()));
    }
    let rel = idx - 62;
    self
      .dyn_table
      .get(rel)
      .map(|entry| (entry.name.as_slice(), entry.val.as_slice()))
  }

  fn decode(&mut self, raw: &[u8], _max_list: usize, _max_cnt: usize) -> Result<DecodedBlock, ()> {
    let mut pos = 0_usize;
    let mut field_li = Vec::new();
    while pos < raw.len() {
      let first = raw[pos];
      if first & 0x80 != 0 {
        let idx = decode_hpack_int(raw, &mut pos, 7)?;
        let (name, val) = self.lookup(idx).ok_or(())?;
        field_li.push(DecodedField {
          name: name.to_vec(),
          val: val.to_vec(),
        });
      } else if first & 0x40 != 0 {
        let name_idx = decode_hpack_int(raw, &mut pos, 6)?;
        let name = if name_idx == 0 {
          decode_hpack_str(raw, &mut pos)?
        } else {
          self.lookup(name_idx).ok_or(())?.0.to_vec()
        };
        let val = decode_hpack_str(raw, &mut pos)?;
        self.dyn_table.insert(
          0,
          DecodedField {
            name: name.clone(),
            val: val.clone(),
          },
        );
        field_li.push(DecodedField { name, val });
      } else if first & 0x20 != 0 {
        let _new_max = decode_hpack_int(raw, &mut pos, 5)?;
      } else {
        let name_idx = decode_hpack_int(raw, &mut pos, 4)?;
        let name = if name_idx == 0 {
          decode_hpack_str(raw, &mut pos)?
        } else {
          self.lookup(name_idx).ok_or(())?.0.to_vec()
        };
        let val = decode_hpack_str(raw, &mut pos)?;
        field_li.push(DecodedField { name, val });
      }
    }
    Ok(DecodedBlock { field_li })
  }
}

fn decode_hpack_int(raw: &[u8], pos: &mut usize, prefix_bits: u8) -> Result<usize, ()> {
  let first = *raw.get(*pos).ok_or(())?;
  *pos += 1;
  let mask = (1_u8 << prefix_bits) - 1;
  let mut val = usize::from(first & mask);
  if val < usize::from(mask) {
    return Ok(val);
  }
  let mut shift = 0_u32;
  loop {
    let byte = *raw.get(*pos).ok_or(())?;
    *pos += 1;
    val = val
      .checked_add(usize::from(byte & 0x7f).checked_shl(shift).ok_or(())?)
      .ok_or(())?;
    if byte & 0x80 == 0 {
      return Ok(val);
    }
    shift += 7;
  }
}

fn decode_hpack_str(raw: &[u8], pos: &mut usize) -> Result<Vec<u8>, ()> {
  let first = *raw.get(*pos).ok_or(())?;
  let huffman = first & 0x80 != 0;
  let len = decode_hpack_int(raw, pos, 7)?;
  let end = pos.checked_add(len).ok_or(())?;
  let slice = raw.get(*pos..end).ok_or(())?;
  *pos = end;
  if !huffman {
    return Ok(slice.to_vec());
  }
  decode_huffman_ascii(slice)
}

/// RFC 7541 Appendix B Huffman codes for ASCII symbols 32..=126 plus EOS.
fn decode_huffman_ascii(src: &[u8]) -> Result<Vec<u8>, ()> {
  const CODE_LI: [(u8, u8, u32); 95] = [
    (32, 6, 0x14),
    (33, 10, 0x3f8),
    (34, 10, 0x3f9),
    (35, 12, 0xffa),
    (36, 13, 0x1ff9),
    (37, 6, 0x15),
    (38, 8, 0xf8),
    (39, 11, 0x7fa),
    (40, 10, 0x3fa),
    (41, 10, 0x3fb),
    (42, 8, 0xf9),
    (43, 11, 0x7fb),
    (44, 8, 0xfa),
    (45, 6, 0x16),
    (46, 6, 0x17),
    (47, 6, 0x18),
    (48, 5, 0x0),
    (49, 5, 0x1),
    (50, 5, 0x2),
    (51, 6, 0x19),
    (52, 6, 0x1a),
    (53, 6, 0x1b),
    (54, 6, 0x1c),
    (55, 6, 0x1d),
    (56, 6, 0x1e),
    (57, 6, 0x1f),
    (58, 7, 0x5c),
    (59, 8, 0xfb),
    (60, 15, 0x7ffc),
    (61, 6, 0x20),
    (62, 12, 0xffb),
    (63, 10, 0x3fc),
    (64, 13, 0x1ffa),
    (65, 6, 0x21),
    (66, 7, 0x5d),
    (67, 7, 0x5e),
    (68, 7, 0x5f),
    (69, 7, 0x60),
    (70, 7, 0x61),
    (71, 7, 0x62),
    (72, 7, 0x63),
    (73, 7, 0x64),
    (74, 7, 0x65),
    (75, 7, 0x66),
    (76, 7, 0x67),
    (77, 7, 0x68),
    (78, 7, 0x69),
    (79, 7, 0x6a),
    (80, 7, 0x6b),
    (81, 7, 0x6c),
    (82, 7, 0x6d),
    (83, 7, 0x6e),
    (84, 7, 0x6f),
    (85, 7, 0x70),
    (86, 7, 0x71),
    (87, 7, 0x72),
    (88, 8, 0xfc),
    (89, 7, 0x73),
    (90, 8, 0xfd),
    (91, 13, 0x1ffb),
    (92, 19, 0x7fff0),
    (93, 13, 0x1ffc),
    (94, 14, 0x3ffc),
    (95, 6, 0x22),
    (96, 15, 0x7ffd),
    (97, 5, 0x3),
    (98, 6, 0x23),
    (99, 5, 0x4),
    (100, 6, 0x24),
    (101, 5, 0x5),
    (102, 6, 0x25),
    (103, 6, 0x26),
    (104, 6, 0x27),
    (105, 5, 0x6),
    (106, 7, 0x74),
    (107, 7, 0x75),
    (108, 6, 0x28),
    (109, 6, 0x29),
    (110, 6, 0x2a),
    (111, 5, 0x7),
    (112, 6, 0x2b),
    (113, 7, 0x76),
    (114, 6, 0x2c),
    (115, 5, 0x8),
    (116, 5, 0x9),
    (117, 6, 0x2d),
    (118, 7, 0x77),
    (119, 7, 0x78),
    (120, 7, 0x79),
    (121, 7, 0x7a),
    (122, 7, 0x7b),
    (123, 15, 0x7ffe),
    (124, 11, 0x7fc),
    (125, 14, 0x3ffd),
    (126, 13, 0x1ffd),
  ];
  let mut out = Vec::new();
  let mut acc = 0_u64;
  let mut bits = 0_u8;
  for &byte in src {
    acc = (acc << 8) | u64::from(byte);
    bits += 8;
    loop {
      let mut matched = None;
      for &(sym, len, code) in &CODE_LI {
        if bits >= len && ((acc >> (bits - len)) as u32) == code {
          matched = Some((sym, len));
          break;
        }
      }
      let Some((sym, len)) = matched else {
        break;
      };
      out.push(sym);
      bits -= len;
      acc &= (1_u64 << bits).saturating_sub(1);
    }
  }
  if bits > 7 || (bits > 0 && acc != (1_u64 << bits) - 1) {
    return Err(());
  }
  Ok(out)
}

/// Decoded inbound gRPC unary call with its HTTP/2 `:path`.
struct InboundCall {
  stream_id: u32,
  path: String,
  body: Vec<u8>,
}

/// Minimal HTTP/2 server that captures `:path` per stream via HPACK.
struct PathH2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
  decoder: HpackDecoder,
  path_map: HashMap<u32, String>,
  head_buf_map: HashMap<u32, Vec<u8>>,
  data_buf_map: HashMap<u32, Vec<u8>>,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> PathH2Server<Rx, Tx> {
  fn new(rx: Rx, tx: Tx) -> Self {
    Self {
      rx,
      tx,
      decoder: HpackDecoder::new(),
      path_map: HashMap::new(),
      head_buf_map: HashMap::new(),
      data_buf_map: HashMap::new(),
    }
  }

  async fn read_exact(&mut self, n: usize) -> IoResult<Vec<u8>> {
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
      let mut buf = LocalBufMut::with_shared_cap(n - out.len());
      let (res, view) = self.rx.read(buf.slice_mut(0..n - out.len())).await;
      let cnt = res?;
      if cnt == 0 {
        return Err(IoError::new(ErrorKind::UnexpectedEof));
      }
      buf = view.into_inner();
      out.extend_from_slice(buf.as_slice());
    }
    Ok(out)
  }

  async fn read_frame(&mut self) -> IoResult<(u8, u8, u32, Vec<u8>)> {
    let head = self.read_exact(HEAD_LEN).await?;
    let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
    let payload = self.read_exact(len).await?;
    let id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff;
    Ok((head[3], head[4], id, payload))
  }

  async fn write_raw(&mut self, raw: &[u8]) -> IoResult<()> {
    let mut pos = 0;
    while pos < raw.len() {
      let buf = LocalBuf::copy_from_slice(&raw[pos..]);
      let total = buf.len();
      let (res, _) = self.tx.write(buf).await;
      let written = res?;
      pos += written;
      if written >= total {
        break;
      }
    }
    Ok(())
  }

  fn frame(kind: u8, flag: u8, id: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEAD_LEN + payload.len());
    let len = payload.len();
    out.push((len >> 16) as u8);
    out.push((len >> 8) as u8);
    out.push(len as u8);
    out.push(kind);
    out.push(flag);
    out.extend_from_slice(&(id & 0x7fff_ffff).to_be_bytes());
    out.extend_from_slice(payload);
    out
  }

  async fn handshake(&mut self) -> IoResult<()> {
    let preface = self.read_exact(PREFACE.len()).await?;
    if preface != PREFACE {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    loop {
      let (kind, flag, ..) = self.read_frame().await?;
      if kind == FRAME_SETTINGS && flag & FLAG_ACK == 0 {
        self
          .write_raw(&Self::frame(FRAME_SETTINGS, FLAG_ACK, 0, &[]))
          .await?;
        self
          .write_raw(&Self::frame(FRAME_SETTINGS, 0, 0, &[]))
          .await?;
        return Ok(());
      }
    }
  }

  async fn next_call(&mut self) -> IoResult<InboundCall> {
    loop {
      let ready_id = self.data_buf_map.iter().find_map(|(&id, buf)| {
        if buf.len() >= 5 {
          let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
          (buf.len() >= 5 + len).then_some((id, len))
        } else {
          None
        }
      });
      if let Some((id, msg_len)) = ready_id {
        let buf = self
          .data_buf_map
          .get_mut(&id)
          .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
        let body = buf[5..5 + msg_len].to_vec();
        buf.drain(..5 + msg_len);
        let path = self.path_map.remove(&id).unwrap_or_default();
        return Ok(InboundCall {
          stream_id: id,
          path,
          body,
        });
      }
      let (kind, flag, id, payload) = self.read_frame().await?;
      match kind {
        FRAME_HEADERS => {
          let block = self.head_buf_map.entry(id).or_default();
          block.extend_from_slice(&payload);
          if flag & FLAG_END_HEADERS != 0 {
            let raw = self.head_buf_map.remove(&id).unwrap_or_default();
            if let Ok(decoded) = self.decoder.decode(&raw, 65_536, 128) {
              for field in decoded.field_li {
                if field.name.as_slice() == b":path"
                  && let Ok(path) = String::from_utf8(field.val.to_vec())
                {
                  self.path_map.insert(id, path);
                }
              }
            }
          }
        }
        FRAME_DATA => {
          self
            .data_buf_map
            .entry(id)
            .or_default()
            .extend_from_slice(&payload);
        }
        FRAME_PING if flag & FLAG_ACK == 0 => {
          self
            .write_raw(&Self::frame(FRAME_PING, FLAG_ACK, 0, &payload))
            .await?;
        }
        _ => {}
      }
    }
  }

  async fn send_unary<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let mut head = Vec::new();
    head.push(0x88);
    encode_hpack_literal(&mut head, b"content-type", b"application/grpc");
    self
      .write_raw(&Self::frame(FRAME_HEADERS, FLAG_END_HEADERS, id, &head))
      .await?;

    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    self
      .write_raw(&Self::frame(FRAME_DATA, 0, id, &payload))
      .await?;

    let mut trailer = Vec::new();
    encode_hpack_literal(&mut trailer, b"grpc-status", b"0");
    self
      .write_raw(&Self::frame(
        FRAME_HEADERS,
        FLAG_END_HEADERS | FLAG_END_STREAM,
        id,
        &trailer,
      ))
      .await
  }
}

fn encode_hpack_literal(out: &mut Vec<u8>, name: &[u8], val: &[u8]) {
  out.push(0x00);
  out.push(name.len() as u8);
  out.extend_from_slice(name);
  out.push(val.len() as u8);
  out.extend_from_slice(val);
}

#[derive(Clone)]
pub(crate) enum StoreReply {
  Ok,
  StoreError(String),
  RegionError,
  IncompatibleError,
  CloseConnection,
}

pub(crate) struct MockStoreHandle {
  pub(crate) addr: String,
  pub(crate) req_li: Rc<RefCell<Vec<UnsafeDestroyRangeRequest>>>,
  stop_tx: Option<oneshot::OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
}

impl MockStoreHandle {
  pub(crate) async fn shutdown(mut self) {
    if let Some(stop_tx) = self.stop_tx.take() {
      let _ = stop_tx.send(());
    }
    let _ = self.task.await;
  }
}

pub(crate) fn spawn_mock_store(
  reply: StoreReply,
  delay: Duration,
  active_cnt: Option<Rc<Cell<usize>>>,
  max_active_cnt: Option<Rc<Cell<usize>>>,
) -> Result<MockStoreHandle, KvError> {
  let listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("store listen failed"))?;
  let addr = listener
    .local_addr()
    .map_err(|_| KvError::RegionError("store address unavailable"))?
    .to_string();
  let req_li = Rc::new(RefCell::new(Vec::new()));
  let req_li_ref = Rc::clone(&req_li);
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = hio::try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    loop {
      let stream = match select(listener.accept(), &mut stop_rx).await {
        Either::Left(res) => res?.0,
        Either::Right(_) => return Ok::<(), IoError>(()),
      };
      let (rx, tx) = stream.into_split();
      let mut srv = PathH2Server::new(rx, tx);
      if srv.handshake().await.is_err() {
        continue;
      }
      let reply = reply.clone();
      let req_li_ref = Rc::clone(&req_li_ref);
      let active_cnt = active_cnt.clone();
      let max_active_cnt = max_active_cnt.clone();
      loop {
        let call = match select(srv.next_call(), &mut stop_rx).await {
          Either::Left(Ok(call)) => call,
          Either::Left(Err(_)) => break,
          Either::Right(_) => return Ok(()),
        };
        if call.path == "/tikvpb.Tikv/UnsafeDestroyRange" {
          let req = UnsafeDestroyRangeRequest::decode(call.body.as_slice())
            .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
          req_li_ref.borrow_mut().push(req);
          if let Some(active) = &active_cnt {
            let now_active = active.get() + 1;
            active.set(now_active);
            if let Some(max_active) = &max_active_cnt
              && now_active > max_active.get()
            {
              max_active.set(now_active);
            }
          }
          if !delay.is_zero()
            && matches!(select(sleep(delay), &mut stop_rx).await, Either::Right(_))
          {
            return Ok(());
          }
          if let Some(active) = &active_cnt {
            active.set(active.get().saturating_sub(1));
          }
          match &reply {
            StoreReply::Ok => {
              let resp = UnsafeDestroyRangeResponse::default();
              srv.send_unary(call.stream_id, &resp).await?;
            }
            StoreReply::StoreError(msg) => {
              let resp = UnsafeDestroyRangeResponse {
                region_error: None,
                error: msg.clone(),
              };
              srv.send_unary(call.stream_id, &resp).await?;
            }
            StoreReply::RegionError => {
              let resp = UnsafeDestroyRangeResponse {
                region_error: Some(Box::new(errorpb::Error {
                  message: String::from("store region failure"),
                  ..Default::default()
                })),
                error: String::new(),
              };
              srv.send_unary(call.stream_id, &resp).await?;
            }
            StoreReply::IncompatibleError => {
              let resp = UnsafeDestroyRangeResponse {
                region_error: Some(Box::new(errorpb::Error {
                  incompatible_request: Some(Box::new(errorpb::IncompatibleRequest {
                    reason: 1,
                    message: String::from("protocol unsupported"),
                    provided_txn_protocol_version: 1,
                    min_compatible_txn_protocol_version: 2,
                    max_compatible_txn_protocol_version: 3,
                  })),
                  ..Default::default()
                })),
                error: String::new(),
              };
              srv.send_unary(call.stream_id, &resp).await?;
            }
            StoreReply::CloseConnection => {
              return Ok(());
            }
          }
        }
      }
    }
  })
  .map_err(|_| KvError::RegionError("spawn mock store failed"))?;

  Ok(MockStoreHandle {
    addr,
    req_li,
    stop_tx: Some(stop_tx),
    task,
  })
}

pub(crate) struct MockPdHandle {
  pub(crate) pd: Rc<PdClient>,
  pub(crate) store_li: Rc<RefCell<Vec<Store>>>,
  stop_tx: Option<oneshot::OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
}

impl MockPdHandle {
  pub(crate) async fn shutdown(mut self) {
    if let Some(stop_tx) = self.stop_tx.take() {
      let _ = stop_tx.send(());
    }
    let _ = self.task.await;
  }
}

pub(crate) async fn spawn_mock_pd(initial_li: Vec<Store>) -> Result<MockPdHandle, KvError> {
  let listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listen failed"))?;
  let sock_addr = listener
    .local_addr()
    .map_err(|_| KvError::RegionError("pd address unavailable"))?;
  let addr = sock_addr.to_string();
  let store_li = Rc::new(RefCell::new(initial_li));
  let store_li_ref = Rc::clone(&store_li);
  let (stop_tx, stop_rx) = oneshot::channel::<()>();

  let task = hio::try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    let stream = match select(listener.accept(), &mut stop_rx).await {
      Either::Left(res) => res?.0,
      Either::Right(_) => return Ok::<(), IoError>(()),
    };
    let (rx, tx) = stream.into_split();
    let mut srv = PathH2Server::new(rx, tx);
    srv.handshake().await?;
    loop {
      let call = match select(srv.next_call(), &mut stop_rx).await {
        Either::Left(Ok(call)) => call,
        Either::Left(Err(_)) => break,
        Either::Right(_) => break,
      };
      let header = Some(ResponseHeader {
        cluster_id: CLUSTER_ID,
        error: None,
      });
      if call.path == "/pdpb.PD/GetAllStores" {
        let resp = GetAllStoresResponse {
          header,
          store_li: store_li_ref.borrow().clone(),
        };
        srv.send_unary(call.stream_id, &resp).await?;
      } else if call.path == "/pdpb.PD/GetStore" {
        let req = GetStoreRequest::decode(call.body.as_slice())
          .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
        let found = store_li_ref
          .borrow()
          .iter()
          .find(|store| store.id == req.store_id)
          .cloned();
        let resp = GetStoreResponse {
          header,
          store: found,
        };
        srv.send_unary(call.stream_id, &resp).await?;
      }
    }
    Ok(())
  })
  .map_err(|_| KvError::RegionError("spawn mock pd failed"))?;

  let channel = GrpcChannel::connect("127.0.0.1", sock_addr.port(), H2Cfg::default()).await?;
  let pd = Rc::new(PdClient::with_channel(
    channel,
    CLUSTER_ID,
    addr.to_string(),
  ));
  Ok(MockPdHandle {
    pd,
    store_li,
    stop_tx: Some(stop_tx),
    task,
  })
}

pub(crate) fn make_store(id: u64, addr: &str, state: StoreState, engine: Option<&str>) -> Store {
  let label_li = engine
    .map(|value| {
      vec![StoreLabel {
        key: String::from("engine"),
        value: String::from(value),
      }]
    })
    .unwrap_or_default();
  Store {
    id,
    address: addr.to_owned(),
    state: state as i32,
    label_li,
    ..Store::default()
  }
}
