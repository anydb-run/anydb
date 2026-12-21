//! Minimal HTTP/2 peer and CDC event builders shared by the TiKV CDC tests.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  io,
  net::Ipv4Addr,
  rc::Rc,
  time::Duration,
};

use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg};
use anydb_kv::{KeyspaceCodec, KvError, LocalRegionCache, PdClient, RegionMeta, TiKvTransport};
use anydb_kv_proto::{
  cdcpb, coprocessor, errorpb, metapb, pdpb,
  tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchResp, batch_req, batch_resp},
};
use anydb_tuple::encode_memcmp;
use hio::{
  IoError, IoResult, JoinHandle,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut, WriteRentExt},
  chan::oneshot,
  tcp::listen,
  time::sleep,
};
use hio_trait::ErrorKind;
use prost::Message;

pub mod http;
pub mod tso;

pub type TestResult = Result<(), KvError>;

/// One MemComparable scan range captured from a PD request.
pub type RangePair = (Vec<u8>, Vec<u8>);

/// Scan ranges captured from every PD request of one test.
pub type ScanLi = Rc<RefCell<Vec<RangePair>>>;

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
pub(crate) const FRAME_DATA: u8 = 0x0;
pub(crate) const FRAME_HEADERS: u8 = 0x1;
const FRAME_RESET: u8 = 0x3;
const FRAME_SETTINGS: u8 = 0x4;
pub(crate) const FRAME_PING: u8 = 0x6;
pub(crate) const FLAG_END_STREAM: u8 = 0x1;
pub(crate) const FLAG_ACK: u8 = 0x1;
pub(crate) const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;

async fn read_exact<Rx: AsyncReadRent>(rx: &mut Rx, n: usize) -> IoResult<Vec<u8>> {
  let mut out = Vec::with_capacity(n);
  while out.len() < n {
    let mut buf = LocalBufMut::with_shared_cap(n - out.len());
    let (res, view) = rx.read(buf.slice_mut(0..n - out.len())).await;
    let cnt = res?;
    if cnt == 0 {
      return Err(IoError::new(ErrorKind::UnexpectedEof));
    }
    buf = view.into_inner();
    out.extend_from_slice(buf.as_slice());
  }
  Ok(out)
}

pub(crate) async fn read_frame<Rx: AsyncReadRent>(rx: &mut Rx) -> IoResult<(u8, u8, u32, Vec<u8>)> {
  let head = read_exact(rx, HEAD_LEN).await?;
  let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
  let payload = read_exact(rx, len).await?;
  let id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff;
  Ok((head[3], head[4], id, payload))
}

pub(crate) async fn write_raw<Tx: AsyncWriteRent>(tx: &mut Tx, raw: &[u8]) -> IoResult<()> {
  let mut pos = 0;
  while pos < raw.len() {
    let buf = LocalBuf::copy_from_slice(&raw[pos..]);
    let (res, _) = tx.write(buf).await;
    let written = res?;
    if written == 0 {
      return Err(IoError::from(io::Error::new(
        io::ErrorKind::WriteZero,
        "h2 peer made no write progress",
      )));
    }
    pos += written;
  }
  Ok(())
}

pub(crate) fn h2_frame(kind: u8, flag: u8, id: u32, payload: &[u8]) -> Vec<u8> {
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

pub(crate) async fn handshake_with_settings<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  rx: &mut Rx,
  tx: &mut Tx,
  settings: &[u8],
) -> IoResult<()> {
  let preface = read_exact(rx, PREFACE.len()).await?;
  if preface != PREFACE {
    return Err(IoError::new(ErrorKind::InvalidData));
  }
  loop {
    let (kind, flag, ..) = read_frame(rx).await?;
    if kind == FRAME_SETTINGS && flag & FLAG_ACK == 0 {
      write_raw(tx, &h2_frame(FRAME_SETTINGS, FLAG_ACK, 0, &[])).await?;
      write_raw(tx, &h2_frame(FRAME_SETTINGS, 0, 0, settings)).await?;
      return Ok(());
    }
  }
}

pub(crate) const MAX_DATA: usize = 16_384;

pub(crate) fn grpc_payload<M: Message>(msg: &M) -> Vec<u8> {
  let body = msg.encode_to_vec();
  let mut payload = Vec::with_capacity(5 + body.len());
  payload.push(0);
  payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
  payload.extend_from_slice(&body);
  payload
}

/// Minimal HTTP/2 peer used to script PD and store responses.
pub struct H2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
  buf_li: Vec<(u32, Vec<u8>)>,
  batch_stream_li: Vec<u32>,
  pub(crate) unary_stream_li: Vec<u32>,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  pub fn new(rx: Rx, tx: Tx) -> Self {
    Self {
      rx,
      tx,
      buf_li: Vec::new(),
      batch_stream_li: Vec::new(),
      unary_stream_li: Vec::new(),
    }
  }

  pub async fn handshake(&mut self) -> IoResult<()> {
    handshake_with_settings(&mut self.rx, &mut self.tx, &[]).await
  }

  pub async fn send_head(&mut self, id: u32, trailer: bool) -> IoResult<()> {
    let mut block = Vec::new();
    if trailer {
      encode_hpack_literal(&mut block, b"grpc-status", b"0");
    } else {
      block.push(0x88);
      encode_hpack_literal(&mut block, b"content-type", b"application/grpc");
    }
    let flag = FLAG_END_HEADERS | if trailer { FLAG_END_STREAM } else { 0 };
    write_raw(&mut self.tx, &h2_frame(FRAME_HEADERS, flag, id, &block)).await
  }

  /// Sends one non-OK gRPC trailer status for a unary response.
  pub async fn send_trailer_status(&mut self, id: u32, code: u32, message: &str) -> IoResult<()> {
    let mut block = Vec::new();
    encode_hpack_literal(&mut block, b"grpc-status", code.to_string().as_bytes());
    if !message.is_empty() {
      encode_hpack_literal(&mut block, b"grpc-message", message.as_bytes());
    }
    let flag = FLAG_END_HEADERS | FLAG_END_STREAM;
    write_raw(&mut self.tx, &h2_frame(FRAME_HEADERS, flag, id, &block)).await
  }

  pub async fn send_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let payload = grpc_payload(msg);
    write_raw(&mut self.tx, &h2_frame(FRAME_DATA, 0, id, &payload)).await
  }

  /// Sends one multiplexed `BatchCommands` response, opening response headers
  /// once per stream and keeping the stream open for later frames.
  pub async fn send_batch_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    if !self.batch_stream_li.contains(&id) {
      self.batch_stream_li.push(id);
      self.send_head(id, false).await?;
    }
    self.send_msg(id, msg).await
  }

  /// Sends one response head, body and OK trailer in a single write so the peer
  /// observes the stream half-close together with the message.
  pub async fn send_response_close<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let mut head_block = Vec::new();
    head_block.push(0x88);
    encode_hpack_literal(&mut head_block, b"content-type", b"application/grpc");
    let payload = grpc_payload(msg);
    let mut trailer_block = Vec::new();
    encode_hpack_literal(&mut trailer_block, b"grpc-status", b"0");
    let mut raw = h2_frame(FRAME_HEADERS, FLAG_END_HEADERS, id, &head_block);
    let data = h2_frame(FRAME_DATA, 0, id, &payload);
    raw.extend_from_slice(&data);
    let trailer = h2_frame(
      FRAME_HEADERS,
      FLAG_END_HEADERS | FLAG_END_STREAM,
      id,
      &trailer_block,
    );
    raw.extend_from_slice(&trailer);
    write_raw(&mut self.tx, &raw).await
  }

  /// Sends one gRPC message split across DATA frames within the frame limit.
  pub async fn send_msg_split<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let payload = grpc_payload(msg);
    for chunk in payload.chunks(MAX_DATA) {
      write_raw(&mut self.tx, &h2_frame(FRAME_DATA, 0, id, chunk)).await?;
    }
    Ok(())
  }

  pub async fn send_reset(&mut self, id: u32) -> IoResult<()> {
    write_raw(
      &mut self.tx,
      &h2_frame(FRAME_RESET, 0, id, &8_u32.to_be_bytes()),
    )
    .await
  }

  pub async fn next_grpc_msg(&mut self) -> IoResult<(u32, Vec<u8>)> {
    self.next_grpc_msg_with_head(|_, _, _| {}).await
  }

  /// Reports HEADERS fragments to peers that need per-stream routing.
  pub(crate) async fn next_grpc_msg_with_head(
    &mut self,
    mut on_head: impl FnMut(u32, bool, &[u8]),
  ) -> IoResult<(u32, Vec<u8>)> {
    loop {
      for (id, buf) in &mut self.buf_li {
        if buf.len() < 5 {
          continue;
        }
        let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
        if buf.len() >= 5 + msg_len {
          let msg = buf[5..5 + msg_len].to_vec();
          buf.drain(..5 + msg_len);
          return Ok((*id, msg));
        }
      }
      let (kind, flag, id, payload) = read_frame(&mut self.rx).await?;
      match kind {
        FRAME_HEADERS => {
          if flag & FLAG_END_STREAM != 0 && !self.unary_stream_li.contains(&id) {
            self.unary_stream_li.push(id);
          }
          on_head(id, flag & FLAG_END_HEADERS != 0, &payload);
        }
        FRAME_DATA => {
          if flag & FLAG_END_STREAM != 0 && !self.unary_stream_li.contains(&id) {
            self.unary_stream_li.push(id);
          }
          if let Some((_, buf)) = self.buf_li.iter_mut().find(|(sid, _)| *sid == id) {
            buf.extend_from_slice(&payload);
          } else {
            self.buf_li.push((id, payload));
          }
        }
        FRAME_PING if flag & FLAG_ACK == 0 => {
          write_raw(&mut self.tx, &h2_frame(FRAME_PING, FLAG_ACK, 0, &payload)).await?;
        }
        _ => {}
      }
    }
  }
}

pub(crate) fn encode_hpack_literal(out: &mut Vec<u8>, name: &[u8], val: &[u8]) {
  out.push(0x00);
  out.push(name.len() as u8);
  out.extend_from_slice(name);
  out.push(val.len() as u8);
  out.extend_from_slice(val);
}

/// Sends one unary response head, body and trailer on `id`.
pub async fn send_unary<Rx: AsyncReadRent, Tx: AsyncWriteRent, M: Message>(
  srv: &mut H2Server<Rx, Tx>,
  id: u32,
  msg: &M,
) -> IoResult<()> {
  srv.send_head(id, false).await?;
  srv.send_msg(id, msg).await?;
  srv.send_head(id, true).await
}

pub fn encode(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  encode_memcmp(raw, &mut out);
  out
}

/// Extracts every coprocessor command and its request id from one batch frame.
pub fn decode_batch_copr(raw: &[u8]) -> Option<Vec<(u64, coprocessor::Request)>> {
  let batch = BatchCommandsRequest::decode(raw).ok()?;
  if batch.request_li.len() != batch.request_id_li.len() {
    return None;
  }
  let mut out = Vec::with_capacity(batch.request_li.len());
  for (req, req_id) in batch.request_li.into_iter().zip(batch.request_id_li) {
    match req.cmd {
      Some(batch_req::Cmd::Coprocessor(req)) => out.push((req_id, req)),
      _ => return None,
    }
  }
  Some(out)
}

/// Wraps one batch command response with its echoed request id.
pub fn batch_response(req_id: u64, cmd: batch_resp::Cmd) -> BatchCommandsResponse {
  BatchCommandsResponse {
    response_li: vec![BatchResp { cmd: Some(cmd) }],
    request_id_li: vec![req_id],
    health_feedback: None,
    transport_layer_load: 0,
  }
}

/// Wraps one coprocessor response into a `BatchCommands` response frame.
pub fn batch_copr_response(req_id: u64, resp: coprocessor::Response) -> BatchCommandsResponse {
  batch_response(req_id, batch_resp::Cmd::Coprocessor(resp))
}

pub fn ok_header() -> pdpb::ResponseHeader {
  pdpb::ResponseHeader {
    cluster_id: 9,
    error: None,
  }
}

fn peer(store_id: u64) -> metapb::Peer {
  metapb::Peer {
    id: store_id,
    store_id,
    role: 0,
    is_witness: false,
  }
}

pub fn region(id: u64, start: Vec<u8>, end: Vec<u8>, store_id: u64) -> pdpb::PdRegion {
  pdpb::PdRegion {
    region: Some(metapb::Region {
      id,
      start_key: start,
      end_key: end,
      region_epoch: Some(metapb::RegionEpoch {
        conf_ver: 1,
        version: 1,
      }),
      peer_li: vec![peer(store_id)],
      ..Default::default()
    }),
    leader: Some(peer(store_id)),
    ..Default::default()
  }
}

/// Seeds `cache` with `key_li.len()` contiguous regions (`region_id = 1..=R`).
pub fn seed_region_cache(
  cache: &mut LocalRegionCache,
  codec: &KeyspaceCodec,
  key_li: &[Vec<u8>],
  store_id: u64,
) {
  for (idx, logical_key) in key_li.iter().enumerate() {
    let region_id = u64::try_from(idx + 1).unwrap_or(1);
    let start_key = if idx == 0 {
      Vec::new()
    } else {
      codec.pack_key(logical_key)
    };
    let end_key = match key_li.get(idx + 1) {
      Some(next) => codec.pack_key(next),
      None => Vec::new(),
    };
    let pd = region(region_id, start_key, end_key, store_id);
    cache.insert(RegionMeta::from_pd(
      pd.region.as_ref().expect("fixture has a region"),
      pd.leader.as_ref(),
    ));
  }
}

pub fn scan_resp(region_li: Vec<pdpb::PdRegion>) -> pdpb::BatchScanRegionsResponse {
  pdpb::BatchScanRegionsResponse {
    header: Some(ok_header()),
    region_li,
  }
}

/// Converts one scripted region fixture into a QueryRegion entry.
pub fn region_response(region: pdpb::PdRegion) -> pdpb::RegionResponse {
  pdpb::RegionResponse {
    region: region.region,
    leader: region.leader,
    down_peer_li: region.down_peer_li,
    pending_peer_li: region.pending_peer_li,
    bucket: region.bucket,
  }
}

/// Builds one `QueryRegionResponse` from scripted region fixtures.
///
/// Keys map to the region containing them and predecessor keys map to the
/// region immediately below the key, mirroring PD 9 semantics.
pub fn query_region_resp(
  req: &pdpb::QueryRegionRequest,
  region_li: Vec<pdpb::PdRegion>,
) -> pdpb::QueryRegionResponse {
  let region_li: Vec<_> = region_li
    .into_iter()
    .filter(|region| region.region.is_some())
    .collect();
  let mut key_id_map = Vec::with_capacity(req.key_li.len());
  let mut prev_key_id_map = Vec::with_capacity(req.prev_key_li.len());
  let mut regions_by_id = BTreeMap::new();
  let mut push_region = |region: &pdpb::PdRegion| -> u64 {
    let id = region.region.as_ref().map_or(0, |meta| meta.id);
    if id != 0 {
      regions_by_id
        .entry(id)
        .or_insert_with(|| region_response(region.clone()));
    }
    id
  };
  for key in &req.key_li {
    let found = region_li.iter().find(|region| {
      let Some(meta) = region.region.as_ref() else {
        return false;
      };
      key.as_slice() >= meta.start_key.as_slice()
        && (meta.end_key.is_empty() || key.as_slice() < meta.end_key.as_slice())
    });
    key_id_map.push(found.map_or(0, &mut push_region));
  }
  for key in &req.prev_key_li {
    let found = region_li
      .iter()
      .find(|region| {
        let Some(meta) = region.region.as_ref() else {
          return false;
        };
        meta.start_key.as_slice() < key.as_slice()
          && (meta.end_key.is_empty() || key.as_slice() <= meta.end_key.as_slice())
      })
      .or_else(|| {
        region_li.iter().find(|region| {
          let Some(meta) = region.region.as_ref() else {
            return false;
          };
          key.as_slice() >= meta.start_key.as_slice()
            && (meta.end_key.is_empty() || key.as_slice() < meta.end_key.as_slice())
        })
      });
    prev_key_id_map.push(found.map_or(0, &mut push_region));
  }
  for &id in &req.id_li {
    if let Some(region) = region_li
      .iter()
      .find(|region| region.region.as_ref().is_some_and(|meta| meta.id == id))
    {
      push_region(region);
    }
  }
  pdpb::QueryRegionResponse {
    header: Some(ok_header()),
    key_id_map,
    prev_key_id_map,
    regions_by_id,
  }
}

/// Decodes one `QueryRegionRequest` frame, rejecting unrelated unary messages.
pub fn decode_query_region(raw: &[u8]) -> Option<pdpb::QueryRegionRequest> {
  pdpb::QueryRegionRequest::decode(raw)
    .ok()
    .filter(|req| !req.key_li.is_empty() || !req.prev_key_li.is_empty() || !req.id_li.is_empty())
}

/// Sends one QueryRegion response on a persistent stream.
///
/// Response HEADERS are written once per stream identifier; subsequent frames
/// carry DATA only so the bidirectional stream stays open.
pub async fn send_query_reply<Rx, Tx>(
  srv: &mut H2Server<Rx, Tx>,
  id: u32,
  head_id: &mut Option<u32>,
  resp: &pdpb::QueryRegionResponse,
) -> IoResult<()>
where
  Rx: AsyncReadRent,
  Tx: AsyncWriteRent,
{
  if *head_id != Some(id) {
    srv.send_head(id, false).await?;
    *head_id = Some(id);
  }
  srv.send_msg(id, resp).await
}

pub fn store_resp(address: &str) -> pdpb::GetStoreResponse {
  pdpb::GetStoreResponse {
    header: Some(ok_header()),
    store: Some(metapb::Store {
      id: 1,
      address: address.to_owned(),
      state: metapb::StoreState::Up as i32,
      ..Default::default()
    }),
  }
}

/// Decodes the single scan range of one PD request.
pub fn scan_range(raw: &[u8]) -> IoResult<RangePair> {
  let req =
    pdpb::BatchScanRegionsRequest::decode(raw).map_err(|_| IoError::new(ErrorKind::InvalidData))?;
  let range = req
    .range_li
    .first()
    .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
  Ok((range.start_key.clone(), range.end_key.clone()))
}

pub fn resolved_event(ts: u64, region_li: &[u64]) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: Vec::new(),
    resolved_ts: Some(cdcpb::ResolvedTs {
      region_li: region_li.to_vec(),
      ts,
      request_id: 0,
    }),
  }
}

pub fn error_event(region_id: u64) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: vec![cdcpb::Event {
      region_id,
      body: Some(cdcpb::event::Body::Error(Box::default())),
      ..Default::default()
    }],
    resolved_ts: None,
  }
}

pub fn region_not_found_event(region_id: u64) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: vec![cdcpb::Event {
      region_id,
      body: Some(cdcpb::event::Body::Error(Box::new(cdcpb::Error {
        region_not_found: Some(Box::new(errorpb::RegionNotFound { region_id })),
        ..Default::default()
      }))),
      ..Default::default()
    }],
    resolved_ts: None,
  }
}

/// One committed row followed by a region error and a store watermark.
pub fn kept_event(region_id: u64, key: &[u8], value: &[u8]) -> cdcpb::ChangeDataEvent {
  cdcpb::ChangeDataEvent {
    event_li: vec![
      cdcpb::Event {
        region_id,
        body: Some(cdcpb::event::Body::Entries(cdcpb::EventEntries {
          entry_li: vec![cdcpb::EventRow {
            start_ts: 1,
            commit_ts: 10,
            r#type: cdcpb::EventType::Commit as i32,
            op_type: cdcpb::OpType::Put as i32,
            key: key.to_vec(),
            value: value.to_vec(),
            ..Default::default()
          }],
        })),
        ..Default::default()
      },
      cdcpb::Event {
        region_id,
        body: Some(cdcpb::event::Body::Error(Box::default())),
        ..Default::default()
      },
    ],
    resolved_ts: Some(cdcpb::ResolvedTs {
      region_li: vec![region_id],
      ts: 100,
      request_id: 0,
    }),
  }
}

fn feed_req(raw: &[u8]) -> Option<cdcpb::ChangeDataRequest> {
  let req = cdcpb::ChangeDataRequest::decode(raw).ok()?;
  matches!(
    req.request,
    Some(cdcpb::change_data_request::Request::Register(_))
      | Some(cdcpb::change_data_request::Request::Deregister(_))
  )
  .then_some(req)
}

pub async fn next_feed<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  srv: &mut H2Server<Rx, Tx>,
) -> IoResult<(u32, cdcpb::ChangeDataRequest)> {
  loop {
    let (id, raw) = srv.next_grpc_msg().await?;
    if let Some(req) = feed_req(&raw) {
      return Ok((id, req));
    }
  }
}

/// Builds a transport whose PD shares `channel` with the store endpoint.
pub fn shared_test_transport(channel: GrpcChannel, cluster_id: u64) -> TiKvTransport {
  let channel = Rc::new(channel);
  let addr = String::from("test://bootstrap");
  let pd = Rc::new(PdClient::with_shared_channel(
    Rc::clone(&channel),
    cluster_id,
    addr.clone(),
  ));
  TiKvTransport::from_pd(pd, channel, Some(addr))
}

/// Builds a live bootstrap channel whose peer only completes the handshake.
pub async fn bootstrap_channel() -> Result<
  (
    GrpcChannel,
    oneshot::OneshotTx<()>,
    hio::JoinHandle<IoResult<()>>,
  ),
  KvError,
> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))
    .map_err(|_| KvError::RegionError("bootstrap listener failed"))?;
  let addr = listener
    .local_addr()
    .map_err(|_| KvError::RegionError("bootstrap address unavailable"))?;
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = hio::try_spawn_local(async move {
    let (stream, _peer) = listener.accept().await?;
    let (rx, tx) = stream.into_split();
    H2Server::new(rx, tx).handshake().await?;
    let _ = stop_rx.await;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("bootstrap spawn failed"))?;
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("bootstrap connect failed"))?;
  Ok((channel, stop_tx, task))
}

/// One scripted HTTP/1.1 response for the keyspace creation tests.
pub struct HttpReply {
  pub status: u16,
  pub declared_len: u64,
  pub body: Vec<u8>,
  pub send_len: usize,
  pub delay: Duration,
}

impl HttpReply {
  pub fn json(status: u16, body: &[u8]) -> Self {
    Self {
      status,
      declared_len: body.len() as u64,
      body: body.to_vec(),
      send_len: body.len(),
      delay: Duration::ZERO,
    }
  }
}

/// Reads one HTTP/1.1 request head so the response is sent after the request.
async fn read_http_head(stream: &mut impl AsyncReadRent) -> IoResult<Vec<u8>> {
  let mut out = Vec::new();
  loop {
    let mut buf = LocalBufMut::with_shared_cap(1024);
    let (res, view) = stream.read(buf.slice_mut(0..1024)).await;
    let cnt = res?;
    if cnt == 0 {
      break;
    }
    buf = view.into_inner();
    out.extend_from_slice(&buf.as_slice()[..cnt]);
    if out.windows(4).any(|window| window == b"\r\n\r\n") {
      break;
    }
  }
  Ok(out)
}

/// Starts a minimal gRPC peer for the channel and one scripted HTTP response.
pub async fn pd_with_http(
  reply: HttpReply,
) -> Result<
  (
    PdClient,
    Rc<Cell<u32>>,
    oneshot::OneshotTx<()>,
    Vec<JoinHandle<IoResult<()>>>,
  ),
  KvError,
> {
  let grpc_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("grpc listen failed"))?;
  let grpc_addr = grpc_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("grpc address unavailable"))?;
  let http_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("http listen failed"))?;
  let http_addr = http_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("http address unavailable"))?;
  let (stop, stopped) = oneshot::channel::<()>();
  let grpc = hio::try_spawn_local(async move {
    let (stream, _) = grpc_listener.accept().await?;
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let _ = stopped.await;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("grpc peer spawn failed"))?;
  let request_cnt = Rc::new(Cell::new(0_u32));
  let server_cnt = Rc::clone(&request_cnt);
  let http = hio::try_spawn_local(async move {
    let (mut stream, _) = http_listener.accept().await?;
    let _head = read_http_head(&mut stream).await?;
    server_cnt.set(server_cnt.get().saturating_add(1));
    if !reply.delay.is_zero() {
      sleep(reply.delay).await;
    }
    let head = format!(
      "HTTP/1.1 {} test\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
      reply.status, reply.declared_len
    );
    let mut out = head.into_bytes();
    out.extend_from_slice(&reply.body[..reply.send_len]);
    stream
      .write_all(LocalBuf::copy_from_slice(&out))
      .await
      .0?;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("http peer spawn failed"))?;
  let channel = GrpcChannel::connect("127.0.0.1", grpc_addr.port(), H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("grpc connect failed"))?;
  let pd = PdClient::with_channel(channel, 9, format!("http://{http_addr}"));
  Ok((pd, request_cnt, stop, vec![grpc, http]))
}

/// Stops the scripted peers and reports their join results.
pub async fn finish_http(
  stop: oneshot::OneshotTx<()>,
  handles: Vec<JoinHandle<IoResult<()>>>,
) -> TestResult {
  stop
    .send(())
    .map_err(|_| KvError::RegionError("stop send failed"))?;
  for handle in handles {
    handle
      .await
      .map_err(|_| KvError::RegionError("peer join failed"))?
      .map_err(|err| KvError::Grpc(GrpcError::Io(err)))?;
  }
  Ok(())
}
