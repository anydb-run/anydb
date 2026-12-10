//! Chunked coprocessor routing over more regions than the local cache holds.

use core::future::Future;
use std::{cell::RefCell, error, rc::Rc, thread::Builder as ThreadBuilder, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprReq, CoprRow, CoprRun, CoprStream, CoprTask, CoprValue,
  DagPlan, ExecNode, KeyspaceCodec, KvClient, PdClient, REQ_TYPE_DAG, ReadMode, TiKvTransport,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::{
  coprocessor, errorpb,
  metapb::{self, Peer, RegionEpoch},
  tipb,
};
use anydb_tuple::{KeyDatum, encode_memcmp, encode_value};
use hio::{
  IoError, MockRuntime,
  buf::{
    AsyncReadRent, AsyncWriteRent, BufResult, IoBuf, IoBufMut, IoBufMutExt, IoVecBuf, IoVecBufMut,
    LocalBuf, LocalBufMut,
  },
  net::Shutdown,
};
use hio_mock::{MockDriver, MockSock};
use hio_trait::{ErrorKind, IoResult, TcpDriver};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Materializes one flat batch into owned rows for the assertions below.
fn batch_to_row_li(batch: &CoprBatch) -> Vec<CoprRow> {
  batch
    .row_li_iter()
    .map(|row| CoprRow {
      handle: row.handle.to_vec(),
      col_li: row.col_li.to_vec(),
    })
    .collect()
}

/// Builds a transport over one connected channel with a synthetic PD snapshot.
fn test_transport(channel: GrpcChannel, cluster_id: u64, store_id: u64) -> TiKvTransport {
  let channel = Rc::new(channel);
  let addr = String::from("test://bootstrap");
  let pd = Rc::new(PdClient::with_shared_channel(
    Rc::clone(&channel),
    cluster_id,
    addr.clone(),
  ));
  TiKvTransport::from_pd(
    pd,
    channel,
    vec![metapb::Store {
      id: store_id,
      address: addr.clone(),
      ..metapb::Store::default()
    }],
    Some(addr),
  )
}

/// Shared cluster plus the bounded-cache client under test.
type BoundedClient = (MockCluster, MockTiKvClient);

const TABLE_ID: i64 = 1024;
const ROW_CNT: usize = 40;
const CACHE_CAPACITY: usize = 16;

fn handle_of(index: usize) -> Vec<u8> {
  format!("k{index:03}").into_bytes()
}

fn row_li() -> Vec<CoprRow> {
  (0..ROW_CNT)
    .map(|index| CoprRow::new(handle_of(index), vec![CoprValue::Int(index as i64)]))
    .collect()
}

/// Builds a client whose cache spans far fewer regions than the scan.
fn bounded_client(capacity: usize) -> Result<BoundedClient, Box<dyn error::Error>> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  cluster.seed_table(TABLE_ID, row_li());
  for index in 1..ROW_CNT {
    let split = codec.pack_key(&handle_of(index));
    if cluster.split_region(&split).is_none() {
      return Err("split point missing from the region map".into());
    }
  }
  let client = MockTiKvClient::with_capacity(cluster.clone(), codec, capacity);
  Ok((cluster, client))
}

fn run<'a>(plan: &'a DagPlan, opt: CoprOpt) -> CoprRun<'a> {
  run_range(plan, opt, b"", b"")
}

fn run_range<'a>(plan: &'a DagPlan, opt: CoprOpt, begin: &'a [u8], end: &'a [u8]) -> CoprRun<'a> {
  CoprRun {
    plan,
    begin,
    end,
    start_ts: 1,
    opt,
    out_field_li: Vec::new(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

fn scan_opt() -> CoprOpt {
  CoprOpt {
    paging_size: 0,
    ..CoprOpt::new()
  }
}

fn descending_plan() -> DagPlan {
  let mut plan = DagPlan::index_scan(TABLE_ID, 7, Vec::new(), false, Vec::new());
  let ExecNode::IndexScan { desc, .. } = &mut plan.root else {
    return plan;
  };
  *desc = true;
  plan
}

fn assert_strictly_increasing(
  row_li: &[CoprRow],
  label: &str,
) -> Result<(), Box<dyn error::Error>> {
  if row_li.len() != ROW_CNT {
    return Err(format!("{label}: expected {ROW_CNT} rows, got {}", row_li.len()).into());
  }
  for pair in row_li.windows(2) {
    if pair[0].handle >= pair[1].handle {
      return Err(format!("{label}: rows are not strictly increasing").into());
    }
  }
  Ok(())
}

fn assert_strictly_decreasing(
  row_li: &[CoprRow],
  label: &str,
) -> Result<(), Box<dyn error::Error>> {
  if row_li.len() != ROW_CNT {
    return Err(format!("{label}: expected {ROW_CNT} rows, got {}", row_li.len()).into());
  }
  for pair in row_li.windows(2) {
    if pair[0].handle <= pair[1].handle {
      return Err(format!("{label}: rows are not strictly decreasing").into());
    }
  }
  Ok(())
}

#[test]
fn client_scan_crosses_more_than_the_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let batch = copr.execute(run(&plan, scan_opt())).await?;
    assert_strictly_increasing(&batch_to_row_li(&batch), "ascending client")?;
    // The cache holds 16 regions, so a 40-region scan must dispatch in chunks.
    if cluster.copr_call_li().len() < 3 {
      return Err("scan did not dispatch in bounded chunks".into());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn client_descending_scan_keeps_strict_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = descending_plan();
    let batch = copr.execute(run(&plan, scan_opt())).await?;
    // A descending client collects one region at a time from the highest key;
    // a stale sibling must never be replayed, so no row may repeat.
    let mut row_li = batch_to_row_li(&batch);
    assert_strictly_decreasing(&row_li, "descending client")?;
    row_li.sort_by(|left, right| left.handle.cmp(&right.handle));
    for pair in row_li.windows(2) {
      if pair[0].handle == pair[1].handle {
        return Err("descending client returned a duplicate row".into());
      }
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

async fn drain_stream<B: KvClient + 'static>(
  stream: &mut CoprStream<B>,
) -> anydb_kv::KvResult<Vec<CoprRow>> {
  let mut row_li = Vec::new();
  while let Some(batch) = stream
    .next_page(TimeoutBudget::empty(), Instant::now())
    .await?
  {
    row_li.extend(batch_to_row_li(&batch));
  }
  Ok(row_li)
}

#[test]
fn stream_scan_crosses_more_than_the_cache() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let mut stream = copr.open_stream(run(&plan, scan_opt()));
    let row_li = drain_stream(&mut stream).await?;
    assert_strictly_increasing(&row_li, "ascending stream")?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn stream_descending_scan_keeps_strict_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = bounded_client(CACHE_CAPACITY)?;
    let copr = CoprClient::new(client);
    let plan = descending_plan();
    let mut stream = copr.open_stream(run(&plan, scan_opt()));
    let row_li = drain_stream(&mut stream).await?;
    assert_strictly_decreasing(&row_li, "descending stream")?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn descending_paging_on_one_region() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(TABLE_ID, row_li());
    let copr = CoprClient::new(MockTiKvClient::new(cluster.clone(), codec));
    let plan = descending_plan();
    let opt = CoprOpt {
      paging_size: 5,
      ..CoprOpt::new()
    };
    let batch = copr.execute(run_range(&plan, opt, b"k000", b"z")).await?;
    assert_strictly_decreasing(&batch_to_row_li(&batch), "descending paged client")?;
    let mut stream = copr.open_stream(run_range(&plan, opt, b"k000", b"z"));
    let row_li = drain_stream(&mut stream).await?;
    assert_strictly_decreasing(&row_li, "descending paged stream")?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_PING: u8 = 0x6;
const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const HEAD_LEN: usize = 9;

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

  fn write_vec<'a, B: IoVecBuf>(
    &'a mut self,
    buf: B,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let drv = Rc::clone(&self.drv);
    let sock = Rc::clone(&self.sock);
    async move { drv.tcp_send_vec(&sock, buf).await }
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
      // Static table index 8 => `:status: 200`.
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

fn open_channel(rt: &MockRuntime) -> Result<ChannelPair, Box<dyn error::Error>> {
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
  Ok((channel, server_io))
}

/// Encodes one physical region bound as a memcmp key for an error payload.
fn encoded_region(start: &[u8], end: &[u8], id: u64, store_id: u64) -> metapb::Region {
  let mut start_key = Vec::new();
  encode_memcmp(start, &mut start_key);
  let mut end_key = Vec::new();
  if !end.is_empty() {
    encode_memcmp(end, &mut end_key);
  }
  metapb::Region {
    id,
    start_key,
    end_key,
    region_epoch: Some(RegionEpoch {
      conf_ver: 1,
      version: 1,
    }),
    peer_li: vec![Peer {
      id: 1,
      store_id,
      role: 0,
      is_witness: false,
    }],
    encryption_meta: Vec::new(),
    is_in_flashback: false,
    flashback_start_ts: 0,
  }
}

/// Builds the `EpochNotMatch` reply that splits `[A, C)` at `B`.
fn epoch_split_response(codec: &KeyspaceCodec) -> coprocessor::Response {
  let a = codec.pack_key(b"k000");
  let b = codec.pack_key(b"k020");
  let c = codec.pack_key(b"k040");
  coprocessor::Response {
    region_error: Some(Box::new(errorpb::Error {
      epoch_not_match: Some(Box::new(errorpb::EpochNotMatch {
        current_region_li: vec![encoded_region(&a, &b, 1, 1), encoded_region(&b, &c, 2, 1)],
      })),
      ..errorpb::Error::default()
    })),
    ..coprocessor::Response::default()
  }
}

/// Builds the descending row page covered by `range`.
fn descending_page(
  codec: &KeyspaceCodec,
  range: &coprocessor::KeyRange,
) -> Result<coprocessor::Response, IoError> {
  let mut index_li: Vec<usize> = (0..ROW_CNT)
    .filter(|index| {
      let physical = codec.pack_key(&handle_of(*index));
      physical.as_slice() >= range.start.as_slice()
        && (range.end.is_empty() || physical.as_slice() < range.end.as_slice())
    })
    .collect();
  index_li.reverse();
  let mut row_data = Vec::new();
  let mut row_meta_li = Vec::with_capacity(index_li.len());
  for index in index_li {
    encode_value(&KeyDatum::Int(index as i64), &mut row_data)
      .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
    row_meta_li.push(tipb::RowMeta {
      handle: index as i64,
      length: 0,
    });
  }
  let data = tipb::SelectResponse {
    chunk_li: vec![tipb::Chunk {
      row_data,
      row_meta_li,
    }],
    ..tipb::SelectResponse::default()
  }
  .encode_to_vec();
  Ok(coprocessor::Response {
    data,
    ..coprocessor::Response::default()
  })
}

type RecordedRange = (Vec<u8>, Vec<u8>);
type ChannelPair = (GrpcChannel, MockIo);
type DescSplitServer = (TiKvTransport, Rc<RefCell<Vec<RecordedRange>>>);
type StoreBusyServer = (TiKvTransport, Rc<RefCell<Vec<usize>>>);

fn spawn_desc_split_server(
  rt: &MockRuntime,
  codec: KeyspaceCodec,
) -> Result<DescSplitServer, Box<dyn error::Error>> {
  let (channel, server_io) = open_channel(rt)?;
  let recorded = Rc::new(RefCell::new(Vec::new()));
  let srv_recorded = Rc::clone(&recorded);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut split_sent = false;
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
        break;
      };
      let Some(range) = req.range_li.first().cloned() else {
        break;
      };
      srv_recorded
        .borrow_mut()
        .push((range.start.clone(), range.end.clone()));
      let resp = if split_sent {
        let Ok(resp) = descending_page(&codec, &range) else {
          break;
        };
        resp
      } else {
        split_sent = true;
        epoch_split_response(&codec)
      };
      if srv.send_head(stream_id, false).await.is_err()
        || srv.send_msg(stream_id, &resp).await.is_err()
        || srv.send_head(stream_id, true).await.is_err()
      {
        break;
      }
    }
  })
  .map_err(|_| "spawn desc split mock failed")?;
  let transport = test_transport(channel, 7, 1);
  Ok((transport, recorded))
}

fn desc_split_body(use_stream: bool) -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (transport, recorded) = spawn_desc_split_server(&rt, codec.clone())?;
    cluster.fill_cache(&mut transport.cache().borrow_mut());
    let copr = CoprClient::new(transport.client_for(codec.clone()));
    let plan = descending_plan();
    let opt = CoprOpt {
      paging_size: 0,
      ..CoprOpt::new()
    };
    let run = run_range(&plan, opt, b"k000", b"k040");
    let row_li = if use_stream {
      let mut stream = copr.open_stream(run);
      drain_stream(&mut stream).await?
    } else {
      batch_to_row_li(&copr.execute(run).await?)
    };
    assert_strictly_decreasing(
      &row_li,
      if use_stream {
        "split stream"
      } else {
        "split client"
      },
    )?;
    let recorded = recorded.borrow();
    let right = recorded.iter().position(|(start, end)| {
      start.as_slice() == codec.pack_key(b"k020").as_slice()
        && end.as_slice() == codec.pack_key(b"k040").as_slice()
    });
    let left = recorded.iter().position(|(start, end)| {
      start.as_slice() == codec.pack_key(b"k000").as_slice()
        && end.as_slice() == codec.pack_key(b"k020").as_slice()
    });
    if !matches!((right, left), (Some(right), Some(left)) if right < left) {
      return Err("the right split half was not executed before the left half".into());
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn large_stack(body: fn() -> TestResult) -> TestResult {
  ThreadBuilder::new()
    .stack_size(16 * 1024 * 1024)
    .spawn(move || body().map_err(|error| error.to_string()))
    .map_err(|error| error.to_string())?
    .join()
    .map_err(|_| String::from("test thread panicked"))?
    .map_err(|message| -> Box<dyn error::Error> { message.into() })
}

#[test]
fn client_descending_split_prefers_the_right_half() -> TestResult {
  large_stack(|| desc_split_body(false))
}

#[test]
fn stream_descending_split_prefers_the_right_half() -> TestResult {
  large_stack(|| desc_split_body(true))
}

fn spawn_store_busy_server(rt: &MockRuntime) -> Result<StoreBusyServer, Box<dyn error::Error>> {
  let (channel, server_io) = open_channel(rt)?;
  let task_cnt_li = Rc::new(RefCell::new(Vec::new()));
  let srv_task_cnt_li = Rc::clone(&task_cnt_li);
  let _srv = hio::try_spawn_local(async move {
    let mut srv = H2Server::new(server_io.clone(), server_io);
    if srv.handshake().await.is_err() {
      return;
    }
    let mut busy_sent = false;
    loop {
      let Ok((stream_id, raw)) = srv.next_grpc_msg().await else {
        break;
      };
      let Ok(req) = coprocessor::Request::decode(raw.as_slice()) else {
        break;
      };
      srv_task_cnt_li.borrow_mut().push(req.task_li.len());
      let resp = if busy_sent {
        coprocessor::Response {
          batch_response_li: req
            .task_li
            .iter()
            .map(|task| coprocessor::StoreBatchTaskResponse {
              task_id: task.task_id,
              ..coprocessor::StoreBatchTaskResponse::default()
            })
            .collect(),
          ..coprocessor::Response::default()
        }
      } else {
        busy_sent = true;
        coprocessor::Response {
          region_error: Some(Box::new(errorpb::Error {
            server_is_busy: Some(Box::new(errorpb::ServerIsBusy {
              reason: String::from("read pool busy"),
              ..errorpb::ServerIsBusy::default()
            })),
            ..errorpb::Error::default()
          })),
          ..coprocessor::Response::default()
        }
      };
      if srv.send_head(stream_id, false).await.is_err()
        || srv.send_msg(stream_id, &resp).await.is_err()
        || srv.send_head(stream_id, true).await.is_err()
      {
        break;
      }
    }
  })
  .map_err(|_| "spawn store busy mock failed")?;
  let transport = test_transport(channel, 7, 1);
  Ok((transport, task_cnt_li))
}

fn store_busy_body() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let region = cluster
      .region_li()
      .first()
      .cloned()
      .ok_or("missing mock region")?;
    let (transport, task_cnt_li) = spawn_store_busy_server(&rt)?;
    cluster.fill_cache(&mut transport.cache().borrow_mut());
    let client = transport.client_for(codec.clone());
    let full = codec.pack_range(b"k000", b"k040");
    let mid = codec.pack_key(b"k020");
    let plan = DagPlan::table_scan(TABLE_ID, Vec::new());
    let req = CoprReq {
      dag_data: plan.to_dag_request().encode_to_vec(),
      out_field_li: Vec::new(),
      task_li: vec![
        CoprTask {
          region_id: region.id,
          store_id: region.store_id,
          range: coprocessor::KeyRange {
            start: full.start.clone(),
            end: mid.clone(),
          },
        },
        CoprTask {
          region_id: region.id,
          store_id: region.store_id,
          range: coprocessor::KeyRange {
            start: mid,
            end: full.end,
          },
        },
      ],
      desc: false,
      start_ts: 1,
      paging_size: 0,
      is_cache_enabled: false,
      cache_if_match_version: 0,
      req_type: REQ_TYPE_DAG,
      single_region: false,
      single_page: false,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: LocalHipStr::from("external"),
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
    };
    client.coprocessor(req).await?;
    let task_cnt_li = task_cnt_li.borrow();
    assert_eq!(
      task_cnt_li.as_slice(),
      [1, 1],
      "an unconfirmed store-batch task was dropped on ServerIsBusy"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn store_batch_busy_replays_unconfirmed_task() -> TestResult {
  large_stack(store_busy_body)
}
