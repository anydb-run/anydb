//! Regression tests verifying TiKV coprocessor prefix-range splitting.
//!
//! TiKV's `RangesScanner` treats `[start, end)` where `end == prefix_next(start)`
//! (`strinc(start)`) as a single-key `PointRange(start)` lookup, skipping every
//! longer key sharing the prefix. Splitting at `start || 0x00` preserves exact
//! coverage without triggering `is_point`.

use core::future::Future;
use std::{cell::RefCell, error, rc::Rc, thread::Builder as ThreadBuilder, time::Instant};

use anydb_base::{KeyspaceId, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprReq, CoprTask, DagPlan, KeyspaceCodec, KvClient, PdClient, REQ_TYPE_DAG, ReadMode,
  RegionMeta, TiKvTransport,
};
use anydb_kv_proto::{
  coprocessor,
  metapb::{Peer, RegionEpoch, Store},
  pdpb,
};
use hio::{
  IoError, MockRuntime,
  buf::{
    AsyncReadRent, AsyncReadRentVec, AsyncWriteRent, AsyncWriteRentVec, BufResult, IoBuf, IoBufMut,
    IoBufMutExt, IoVecBuf, IoVecBufMut, LocalBuf, LocalBufMut,
  },
  net::Shutdown,
};
use hio_mock::{MockDriver, MockSock};
use hio_trait::{ErrorKind, IoResult, TcpDriver};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use prost::Message;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

/// Builds a transport whose PD is answered by the same mock server.
fn test_transport(channel: GrpcChannel, cluster_id: u64) -> TiKvTransport {
  let channel = Rc::new(channel);
  let addr = String::from("test://bootstrap");
  let pd = Rc::new(PdClient::with_shared_channel(
    Rc::clone(&channel),
    cluster_id,
    addr.clone(),
  ));
  TiKvTransport::from_pd(pd, channel, Some(addr))
}
type RecordedReq = (Vec<coprocessor::KeyRange>, Vec<Vec<coprocessor::KeyRange>>);
type CaptureServer = (TiKvTransport, Rc<RefCell<Vec<RecordedReq>>>);

const HEAD_LEN: usize = 9;
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

#[derive(Clone)]
struct MockIo {
  drv: Rc<MockDriver>,
  sock: Rc<MockSock>,
}

impl AsyncReadRent for MockIo {
  fn read<'a, B: IoBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_recv(&sock, buf).await }
  }
}

impl AsyncReadRentVec for MockIo {
  fn read_vec<'a, B: IoVecBufMut>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_recv_vec(&sock, buf).await }
  }
}

impl AsyncWriteRent for MockIo {
  fn write<'a, B: IoBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_send(&sock, buf).await }
  }

  async fn flush(&mut self) -> IoResult<()> {
    Ok(())
  }

  async fn shutdown(&mut self) -> IoResult<()> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    drv.tcp_shutdown(&sock, Shutdown::Both).await
  }
}

impl AsyncWriteRentVec for MockIo {
  fn write_vec<'a, B: IoVecBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_send_vec(&sock, buf).await }
  }
}

struct Frame {
  kind: u8,
  flag: u8,
  id: u32,
  payload: Vec<u8>,
}

struct H2Server<Rx, Tx> {
  rx: Rx,
  tx: Tx,
  buf_map: HashMap<u32, Vec<u8>>,
}

impl<Rx: AsyncReadRent, Tx: AsyncWriteRent> H2Server<Rx, Tx> {
  fn new(rx: Rx, tx: Tx) -> Self {
    Self {
      rx,
      tx,
      buf_map: HashMap::new(),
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

  async fn read_frame(&mut self) -> IoResult<Frame> {
    let head = self.read_exact(HEAD_LEN).await?;
    let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
    let payload = self.read_exact(len).await?;
    Ok(Frame {
      kind: head[3],
      flag: head[4],
      id: u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff,
      payload,
    })
  }

  async fn write_raw(&mut self, raw: &[u8]) -> IoResult<()> {
    let mut pos = 0;
    while pos < raw.len() {
      let buf = LocalBuf::copy_from_slice(&raw[pos..]);
      let (res, _) = self.tx.write(buf).await;
      pos += res?;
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
      let frame = self.read_frame().await?;
      if frame.kind == FRAME_SETTINGS && frame.flag & FLAG_ACK == 0 {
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

  async fn send_head(&mut self, id: u32, trailer: bool) -> IoResult<()> {
    let mut block = Vec::new();
    if trailer {
      encode_hpack_literal(&mut block, b"grpc-status", b"0");
    } else {
      block.push(0x88);
      encode_hpack_literal(&mut block, b"content-type", b"application/grpc");
    }
    let flag = FLAG_END_HEADERS | if trailer { FLAG_END_STREAM } else { 0 };
    self
      .write_raw(&Self::frame(FRAME_HEADERS, flag, id, &block))
      .await
  }

  async fn send_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    self
      .write_raw(&Self::frame(FRAME_DATA, 0, id, &payload))
      .await
  }

  async fn next_grpc_msg(&mut self) -> IoResult<(u32, Vec<u8>)> {
    loop {
      for (&stream_id, buf) in &mut self.buf_map {
        if buf.len() >= 5 {
          let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
          if buf.len() >= 5 + msg_len {
            let msg = buf[5..5 + msg_len].to_vec();
            buf.drain(..5 + msg_len);
            return Ok((stream_id, msg));
          }
        }
      }
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_DATA => {
          self
            .buf_map
            .entry(frame.id)
            .or_default()
            .extend_from_slice(&frame.payload);
        }
        FRAME_PING if frame.flag & FLAG_ACK == 0 => {
          self
            .write_raw(&Self::frame(FRAME_PING, FLAG_ACK, 0, &frame.payload))
            .await?;
        }
        _ => {}
      }
    }
  }
}

fn encode_hpack_literal(out: &mut Vec<u8>, name: &[u8], val: &[u8]) {
  out.push(0x00);
  out.push(name.len() as u8);
  out.extend_from_slice(name);
  out.push(val.len() as u8);
  out.extend_from_slice(val);
}

fn spawn_capture_server(rt: &MockRuntime) -> TestResult<CaptureServer> {
  let (a, b) = rt.driver().tcp_pair()?;
  let drv = Rc::clone(rt.driver());
  let client_io = MockIo {
    drv: Rc::clone(&drv),
    sock: Rc::new(a),
  };
  let server_io = MockIo {
    drv,
    sock: Rc::new(b),
  };
  let channel = GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
  let recorded = Rc::new(RefCell::new(Vec::new()));
  let srv_recorded = Rc::clone(&recorded);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    // The transport resolves its store through PD before the first
    // coprocessor request, and both share this mock channel.
    let Ok((store_stream_id, store_raw)) = srv.next_grpc_msg().await else {
      return;
    };
    let Ok(store_req) = pdpb::GetStoreRequest::decode(store_raw.as_slice()) else {
      return;
    };
    let store_resp = pdpb::GetStoreResponse {
      header: Some(pdpb::ResponseHeader {
        cluster_id: 7,
        error: None,
      }),
      store: Some(Store {
        id: store_req.store_id,
        address: String::from("test://bootstrap"),
        ..Store::default()
      }),
    };
    if srv.send_head(store_stream_id, false).await.is_err()
      || srv.send_msg(store_stream_id, &store_resp).await.is_err()
      || srv.send_head(store_stream_id, true).await.is_err()
    {
      return;
    }
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
        break;
      };
      let batch_range_li = req
        .task_li
        .iter()
        .map(|task| task.range_li.clone())
        .collect();
      srv_recorded
        .borrow_mut()
        .push((req.range_li.clone(), batch_range_li));
      let resp = coprocessor::Response {
        batch_response_li: req
          .task_li
          .iter()
          .map(|task| coprocessor::StoreBatchTaskResponse {
            task_id: task.task_id,
            ..coprocessor::StoreBatchTaskResponse::default()
          })
          .collect(),
        ..coprocessor::Response::default()
      };
      if srv.send_head(stream_id, false).await.is_err()
        || srv.send_msg(stream_id, &resp).await.is_err()
        || srv.send_head(stream_id, true).await.is_err()
      {
        break;
      }
    }
  })
  .map_err(|_| "spawn mock copr server failed")?;
  Ok((test_transport(channel, 7), recorded))
}

fn copr_req(task_li: Vec<CoprTask>, single_region: bool) -> CoprReq {
  let plan = DagPlan::table_scan(1024, Vec::new());
  CoprReq {
    dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
    out_field_li: Vec::new(),
    task_li,
    desc: false,
    start_ts: 1,
    paging_size: 0,
    is_cache_enabled: false,
    cache_if_match_version: 0,
    req_type: REQ_TYPE_DAG,
    single_region,
    single_page: false,
    read_mode: ReadMode::Leader,
    busy_threshold_ms: 0,
    not_fill_cache: false,
    request_source: LocalHipStr::from("external"),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn expected_split(start: Vec<u8>, end: Vec<u8>) -> Vec<coprocessor::KeyRange> {
  let mut mid = start.clone();
  mid.push(0x00);
  vec![
    coprocessor::KeyRange {
      start,
      end: mid.clone(),
    },
    coprocessor::KeyRange { start: mid, end },
  ]
}

fn prefix_range_split_body() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let codec = KeyspaceCodec::new(KeyspaceId::new(3)?, "anydb_pg");
    let (transport, recorded) = spawn_capture_server(&rt)?;
    let peer = Peer {
      id: 1,
      store_id: 1,
      role: 0,
      is_witness: false,
    };
    let region = RegionMeta {
      id: 10,
      start_key: codec.prefix().to_vec(),
      end_key: codec.end_key().to_vec(),
      epoch: RegionEpoch {
        conf_ver: 1,
        version: 1,
      },
      leader: Some(peer),
      peer_li: vec![peer],
      term: 1,
      store_id: 1,
      bucket: None,
    };
    transport.cache().borrow_mut().insert(region);
    let client = transport.client_for(codec.clone());

    // 1. Full table prefix `[t<tid>_r, t<tid>_s)` must split at `start || 0x00`.
    let table_start = codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r");
    let table_end = codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_s");
    // 2. Mode A scope prefix `[..._r\x04<u64>, ..._r\x04<u64+1>)` must split.
    let scope_start =
      codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x04\x00\x00\x00\x00\x00\x00\x00\x05");
    let scope_end =
      codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x04\x00\x00\x00\x00\x00\x00\x00\x06");
    // 3. Trailing 0xFF prefix `[..., 0x01, 0xFF]` .. `[..., 0x02]` must split.
    let ff_start = codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01\xff");
    let ff_end = codec.pack_key(b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x02");
    // 4. General non-prefix range `[a, z)` must remain a single range.
    let normal_start = codec.pack_key(b"a");
    let normal_end = codec.pack_key(b"z");
    // 5. Exact point range `[k, k || 0x00)` must remain a single range.
    let point_start = codec.pack_key(b"k");
    let mut point_end = point_start.clone();
    point_end.push(0x00);

    let cases = [
      (
        table_start.clone(),
        table_end.clone(),
        expected_split(table_start.clone(), table_end.clone()),
      ),
      (
        scope_start.clone(),
        scope_end.clone(),
        expected_split(scope_start.clone(), scope_end.clone()),
      ),
      (
        ff_start.clone(),
        ff_end.clone(),
        expected_split(ff_start, ff_end),
      ),
      (
        normal_start.clone(),
        normal_end.clone(),
        vec![coprocessor::KeyRange {
          start: normal_start,
          end: normal_end,
        }],
      ),
      (
        point_start.clone(),
        point_end.clone(),
        vec![coprocessor::KeyRange {
          start: point_start,
          end: point_end,
        }],
      ),
    ];

    for (start, end, want) in cases {
      let task = CoprTask {
        region_id: 10,
        store_id: 1,
        range: coprocessor::KeyRange { start, end },
      };
      client.coprocessor(copr_req(vec![task], true)).await?;
      let guard = recorded.borrow();
      let (wire_range_li, batch_li) = guard.last().ok_or("missing recorded single request")?;
      assert!(batch_li.is_empty());
      assert_eq!(wire_range_li, &want);
    }

    // StoreBatchTask path: both head task and task_li entries must split prefixes.
    let task0 = CoprTask {
      region_id: 10,
      store_id: 1,
      range: coprocessor::KeyRange {
        start: table_start.clone(),
        end: table_end.clone(),
      },
    };
    let task1 = CoprTask {
      region_id: 10,
      store_id: 1,
      range: coprocessor::KeyRange {
        start: scope_start.clone(),
        end: scope_end.clone(),
      },
    };
    client
      .coprocessor(copr_req(vec![task0, task1], false))
      .await?;
    let guard = recorded.borrow();
    let (head_li, batch_li) = guard.last().ok_or("missing recorded store batch request")?;
    assert_eq!(head_li, &expected_split(table_start, table_end));
    assert_eq!(batch_li.len(), 1);
    assert_eq!(batch_li[0], expected_split(scope_start, scope_end));

    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn coprocessor_splits_prefix_ranges_against_tikv_point_detection() -> TestResult {
  ThreadBuilder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(move || prefix_range_split_body().map_err(|err| err.to_string()))
    .map_err(|err| err.to_string())?
    .join()
    .map_err(|_| String::from("test thread panicked"))?
    .map_err(|msg| -> Box<dyn error::Error> { msg.into() })
}
