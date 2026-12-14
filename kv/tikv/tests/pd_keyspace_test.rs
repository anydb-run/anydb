//! `LoadKeyspace` maps a missing keyspace to `Ok(None)` while keeping real
//! PD rejections as errors.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{RootScope, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KeyspaceSource, KvError, PdClient, resolve_keyspace};
use anydb_kv_proto::{
  keyspacepb::{KeyspaceMeta, KeyspaceState, LoadKeyspaceRequest, LoadKeyspaceResponse},
  pdpb,
};
use hio::{
  Either, IoError, MockRuntime, Runtime,
  buf::{AsyncReadRent, AsyncWriteRent, IoBufMutExt, LocalBuf, LocalBufMut},
  chan::oneshot,
  time::timeout_at,
};
use hio_trait::{ErrorKind, IoResult};
use ihash::{HashMap, HashMapExt};
use prost::Message;

type TestResult = Result<(), KvError>;

/// A GC-mode mismatch keeps its PD code and is not retried.
#[test]
fn create_keyspace_keeps_the_gc_mode_mismatch() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let reply = HttpReply::json(400, br#"{"error":"ErrKeyspaceGCModeMismatch"}"#);
    let (pd, request_cnt, stop, handles) = pd_with_http(reply).await?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None);
    let error = pd
      .create_keyspace("scopecheck", budget)
      .await
      .expect_err("the GC mode mismatch is an error");
    assert!(
      error.to_string().contains("ErrKeyspaceGCModeMismatch"),
      "the PD reason must survive, got {error}"
    );
    assert_eq!(request_cnt.get(), 1, "a permanent rejection is not retried");
    finish_http(stop, handles).await?;
    Ok(())
  })
}

/// A duplicate name keeps its own code instead of a generic rejection.
#[test]
fn create_keyspace_keeps_the_duplicate_name() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let reply = HttpReply::json(409, br#"{"error":"ErrKeyspaceAlreadyExists"}"#);
    let (pd, request_cnt, stop, handles) = pd_with_http(reply).await?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None);
    let error = pd
      .create_keyspace("scopecheck", budget)
      .await
      .expect_err("a duplicate name is an error");
    assert!(
      matches!(
        error,
        KvError::KeyspaceCreateRejected { status: 409, ref code }
          if code.as_ref() == "ErrKeyspaceAlreadyExists"
      ),
      "got {error}"
    );
    assert_eq!(request_cnt.get(), 1, "a duplicate name is not retried");
    finish_http(stop, handles).await?;
    Ok(())
  })
}

/// A service rejection keeps its status and stays a generic code.
#[test]
fn create_keyspace_keeps_the_service_rejection() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let reply = HttpReply::json(503, br#"{"error":"server overloaded"}"#);
    let (pd, request_cnt, stop, handles) = pd_with_http(reply).await?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None);
    let error = pd
      .create_keyspace("scopecheck", budget)
      .await
      .expect_err("a service rejection is an error");
    assert!(
      matches!(
        error,
        KvError::KeyspaceCreateRejected { status: 503, ref code }
          if code.as_ref() == "pd keyspace creation rejected"
      ),
      "got {error}"
    );
    assert_eq!(request_cnt.get(), 1, "a service rejection is not retried");
    finish_http(stop, handles).await?;
    Ok(())
  })
}

/// A successful create consumes one request and reads no body.
#[test]
fn create_keyspace_succeeds_on_2xx() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let reply = HttpReply::json(200, b"{}");
    let (pd, request_cnt, stop, handles) = pd_with_http(reply).await?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None);
    pd.create_keyspace("scopecheck", budget).await?;
    assert_eq!(request_cnt.get(), 1);
    finish_http(stop, handles).await?;
    Ok(())
  })
}

/// An oversized error body is classified without being buffered.
#[test]
fn create_keyspace_reports_an_oversized_body() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let reply = HttpReply {
      status: 400,
      declared_len: 4097,
      body: b"ignored".to_vec(),
      send_len: 0,
      delay: Duration::ZERO,
    };
    let (pd, request_cnt, stop, handles) = pd_with_http(reply).await?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None);
    let error = pd
      .create_keyspace("scopecheck", budget)
      .await
      .expect_err("an oversized body is an error");
    assert!(
      matches!(
        error,
        KvError::KeyspaceCreateRejected { ref code, .. }
          if code.as_ref() == "pd keyspace error body too large"
      ),
      "got {error}"
    );
    assert_eq!(request_cnt.get(), 1);
    finish_http(stop, handles).await?;
    Ok(())
  })
}

/// A body cut by the peer is reported as truncated, not as a rejection code.
#[test]
fn create_keyspace_reports_a_truncated_body() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let reply = HttpReply {
      status: 400,
      declared_len: 100,
      body: vec![b'x'; 100],
      send_len: 10,
      delay: Duration::ZERO,
    };
    let (pd, request_cnt, stop, handles) = pd_with_http(reply).await?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None);
    let error = pd
      .create_keyspace("scopecheck", budget)
      .await
      .expect_err("a truncated body is an error");
    assert!(
      matches!(
        error,
        KvError::KeyspaceCreateRejected { ref code, .. }
          if code.as_ref() == "pd keyspace error body truncated"
      ),
      "got {error}"
    );
    assert_eq!(request_cnt.get(), 1);
    finish_http(stop, handles).await?;
    Ok(())
  })
}

/// The original budget still bounds the request while the peer stalls.
#[test]
fn create_keyspace_honors_the_original_deadline() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let reply = HttpReply {
      status: 200,
      declared_len: 0,
      body: Vec::new(),
      send_len: 0,
      delay: Duration::from_millis(300),
    };
    let (pd, request_cnt, stop, handles) = pd_with_http(reply).await?;
    let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(30)), None, None);
    let error = pd
      .create_keyspace("scopecheck", budget)
      .await
      .expect_err("the stalled response expires");
    assert!(error.timeout_kind().is_some(), "got {error}");
    assert_eq!(request_cnt.get(), 1);
    drop(stop);
    for handle in handles {
      handle.abort();
    }
    Ok(())
  })
}

/// A permanent mismatch is reported after the bounded re-read, not polled.
#[test]
fn resolve_keyspace_reports_the_permanent_create_error() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let reply = HttpReply::json(400, br#"{"error":"ErrKeyspaceGCModeMismatch"}"#);
    let (pd, request_cnt, stop, handles) = pd_with_http(reply).await?;
    struct CreateOnly {
      pd: PdClient,
      load_cnt: Cell<u32>,
    }
    impl KeyspaceSource for CreateOnly {
      async fn load_keyspace(&self, _name: &str) -> Result<Option<KeyspaceMeta>, KvError> {
        self.load_cnt.set(self.load_cnt.get().saturating_add(1));
        Ok(None)
      }

      async fn create_keyspace(&self, name: &str) -> Result<(), KvError> {
        let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None);
        self.pd.create_keyspace(name, budget).await
      }
    }
    let source = CreateOnly {
      pd,
      load_cnt: Cell::new(0),
    };
    let scope =
      RootScope::named("scopecheck").map_err(|_| KvError::InvalidKeyspace("bad scope"))?;
    let error = resolve_keyspace(&source, &scope, true)
      .await
      .expect_err("the mismatch is reported");
    assert!(
      matches!(
        error,
        KvError::KeyspaceCreateRejected { ref code, .. }
          if code.as_ref() == "ErrKeyspaceGCModeMismatch"
      ),
      "got {error}"
    );
    assert_eq!(request_cnt.get(), 1);
    assert_eq!(source.load_cnt.get(), 2, "only the race re-read runs");
    finish_http(stop, handles).await?;
    Ok(())
  })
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

#[allow(dead_code)]
mod support;
use support::{HttpReply, finish_http, pd_with_http};

#[path = "../../../dev/kv_mock/tests/support/mock_io.rs"]
mod mock_io;
use mock_io::MockIo;

struct Frame {
  kind: u8,
  flag: u8,
  id: u32,
  payload: Vec<u8>,
}

/// Minimal HTTP/2 peer replying to unary `LoadKeyspace` calls.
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
      let frame = self.read_frame().await?;
      if frame.kind == FRAME_SETTINGS && frame.flag & FLAG_ACK == 0 {
        let ack = Self::frame(FRAME_SETTINGS, FLAG_ACK, 0, &[]);
        self.write_raw(&ack).await?;
        let srv_settings = Self::frame(FRAME_SETTINGS, 0, 0, &[]);
        self.write_raw(&srv_settings).await?;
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
    let frame = Self::frame(FRAME_HEADERS, flag, id, &block);
    self.write_raw(&frame).await
  }

  async fn send_msg<M: Message>(&mut self, id: u32, msg: &M) -> IoResult<()> {
    let body = msg.encode_to_vec();
    let mut payload = Vec::with_capacity(5 + body.len());
    payload.push(0);
    payload.extend_from_slice(&(body.len() as u32).to_be_bytes());
    payload.extend_from_slice(&body);
    let frame = Self::frame(FRAME_DATA, 0, id, &payload);
    self.write_raw(&frame).await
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
          let ack = Self::frame(FRAME_PING, FLAG_ACK, 0, &frame.payload);
          self.write_raw(&ack).await?;
        }
        FRAME_HEADERS | FRAME_SETTINGS | FRAME_PING => {}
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

fn open_channel(rt: &MockRuntime) -> Result<(GrpcChannel, MockIo), KvError> {
  let (a, b) = rt
    .driver()
    .tcp_pair()
    .map_err(|_| KvError::RegionError("tcp pair failed"))?;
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

#[test]
fn load_keyspace_maps_a_missing_keyspace_to_none() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (pd_channel, server_io) = open_channel(&rt)?;
    let (done_tx, done_rx) = oneshot::channel::<()>();
    let srv = hio::try_spawn_local(async move {
      let mut srv = H2Server::new(server_io.clone(), server_io);
      srv.handshake().await?;
      let mut done_rx = done_rx;
      loop {
        let frame_fut = srv.next_grpc_msg();
        let wait = hio::select(
          &mut done_rx,
          timeout_at(Instant::now() + Duration::from_secs(2), frame_fut),
        )
        .await;
        match wait {
          Either::Left(_) => break,
          Either::Right(Ok(Ok((stream_id, raw)))) => {
            let req = LoadKeyspaceRequest::decode(raw.as_slice())
              .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
            let (kind, message) = match req.name.as_str() {
              "entry_not_found" => (pdpb::ErrorType::EntryNotFound, String::new()),
              "text_missing" => (
                pdpb::ErrorType::InvalidValue,
                String::from("ErrKeyspaceNotFound"),
              ),
              _ => (
                pdpb::ErrorType::DuplicatedEntry,
                String::from("real rejection"),
              ),
            };
            let resp = LoadKeyspaceResponse {
              header: Some(pdpb::ResponseHeader {
                cluster_id: 42,
                error: Some(pdpb::Error {
                  r#type: kind as i32,
                  message,
                }),
              }),
              keyspace: None,
            };
            srv.send_head(stream_id, false).await?;
            srv.send_msg(stream_id, &resp).await?;
            srv.send_head(stream_id, true).await?;
          }
          Either::Right(_) => break,
        }
      }
      Ok::<(), IoError>(())
    })
    .map_err(|_| KvError::RegionError("spawn pd mock failed"))?;

    let pd = PdClient::with_channel(pd_channel, 42, String::from("127.0.0.1:2379"));
    assert!(pd.load_keyspace("entry_not_found").await?.is_none());
    assert!(pd.load_keyspace("text_missing").await?.is_none());
    assert!(pd.load_keyspace("real_error").await.is_err());

    let _ = done_tx.send(());
    let _ = srv.await;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Keyspace source whose create call loses a race to another core.
struct RacingKeyspace {
  created: Cell<bool>,
}

impl RacingKeyspace {
  fn new() -> Self {
    Self {
      created: Cell::new(false),
    }
  }
}

impl KeyspaceSource for RacingKeyspace {
  async fn load_keyspace(&self, name: &str) -> Result<Option<KeyspaceMeta>, KvError> {
    if self.created.get() {
      Ok(Some(KeyspaceMeta {
        id: Some(9),
        name: name.to_owned(),
        state: KeyspaceState::Enabled as i32,
        created_at: 0,
        state_changed_at: 0,
        config: Default::default(),
      }))
    } else {
      Ok(None)
    }
  }

  async fn create_keyspace(&self, _name: &str) -> Result<(), KvError> {
    // The concurrent creator committed first, so this call observes the
    // duplicate and returns an error even though the keyspace now exists.
    self.created.set(true);
    Err(KvError::Conflict)
  }
}

#[test]
fn resolve_keyspace_recovers_from_a_concurrent_create_race() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let source = RacingKeyspace::new();
    let scope = RootScope::named("race").map_err(|_| KvError::InvalidKeyspace("bad scope"))?;
    let codec = resolve_keyspace(&source, &scope, true).await?;
    assert_eq!(codec.id().get(), 9);
    assert_eq!(codec.name(), "race");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

fn keyspace_meta(name: &str, state: KeyspaceState) -> KeyspaceMeta {
  KeyspaceMeta {
    id: Some(9),
    name: name.to_owned(),
    state: state as i32,
    created_at: 0,
    state_changed_at: 0,
    config: Default::default(),
  }
}

/// Keyspace source that is already `DISABLED` and flips to `ENABLED`.
struct EnablingKeyspace {
  load_cnt: Cell<u32>,
  create_cnt: Cell<u32>,
}

impl EnablingKeyspace {
  fn new() -> Self {
    Self {
      load_cnt: Cell::new(0),
      create_cnt: Cell::new(0),
    }
  }
}

impl KeyspaceSource for EnablingKeyspace {
  async fn load_keyspace(&self, name: &str) -> Result<Option<KeyspaceMeta>, KvError> {
    let seen = self.load_cnt.get();
    self.load_cnt.set(seen + 1);
    let state = if seen == 0 {
      KeyspaceState::Disabled
    } else {
      KeyspaceState::Enabled
    };
    Ok(Some(keyspace_meta(name, state)))
  }

  async fn create_keyspace(&self, _name: &str) -> Result<(), KvError> {
    self.create_cnt.set(self.create_cnt.get() + 1);
    Err(KvError::Conflict)
  }
}

#[test]
fn resolve_keyspace_waits_for_a_disabled_keyspace_to_enable() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let source = EnablingKeyspace::new();
    let scope = RootScope::named("split").map_err(|_| KvError::InvalidKeyspace("bad scope"))?;
    let codec = resolve_keyspace(&source, &scope, true).await?;
    assert_eq!(codec.id().get(), 9);
    assert_eq!(codec.name(), "split");
    assert_eq!(source.create_cnt.get(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

/// Keyspace source that loses the create race and enables asynchronously.
struct SplitKeyspace {
  load_cnt: Cell<u32>,
}

impl SplitKeyspace {
  fn new() -> Self {
    Self {
      load_cnt: Cell::new(0),
    }
  }
}

impl KeyspaceSource for SplitKeyspace {
  async fn load_keyspace(&self, name: &str) -> Result<Option<KeyspaceMeta>, KvError> {
    let seen = self.load_cnt.get();
    self.load_cnt.set(seen + 1);
    let meta = match seen {
      0 | 1 => None,
      2 => Some(keyspace_meta(name, KeyspaceState::Disabled)),
      _ => Some(keyspace_meta(name, KeyspaceState::Enabled)),
    };
    Ok(meta)
  }

  async fn create_keyspace(&self, _name: &str) -> Result<(), KvError> {
    Err(KvError::Conflict)
  }
}

#[test]
fn resolve_keyspace_waits_after_a_concurrent_create_lost_the_race() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let source = SplitKeyspace::new();
    let scope = RootScope::named("split").map_err(|_| KvError::InvalidKeyspace("bad scope"))?;
    let codec = resolve_keyspace(&source, &scope, true).await?;
    assert_eq!(codec.id().get(), 9);
    assert_eq!(codec.name(), "split");
    assert_eq!(source.load_cnt.get(), 4);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn resolve_keyspace_rejects_a_disabled_keyspace_without_auto_create() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    struct DisabledKeyspace {
      create_cnt: Cell<u32>,
    }
    impl KeyspaceSource for DisabledKeyspace {
      async fn load_keyspace(&self, name: &str) -> Result<Option<KeyspaceMeta>, KvError> {
        Ok(Some(keyspace_meta(name, KeyspaceState::Disabled)))
      }
      async fn create_keyspace(&self, _name: &str) -> Result<(), KvError> {
        self.create_cnt.set(self.create_cnt.get() + 1);
        Ok(())
      }
    }
    let source = DisabledKeyspace {
      create_cnt: Cell::new(0),
    };
    let scope = RootScope::named("split").map_err(|_| KvError::InvalidKeyspace("bad scope"))?;
    let err = resolve_keyspace(&source, &scope, false).await;
    assert!(matches!(
      err,
      Err(KvError::InvalidKeyspace("keyspace is not enabled"))
    ));
    assert_eq!(source.create_cnt.get(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn resolve_keyspace_keeps_the_create_error_without_metadata() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    struct FailingCreate;
    impl KeyspaceSource for FailingCreate {
      async fn load_keyspace(&self, _name: &str) -> Result<Option<KeyspaceMeta>, KvError> {
        Ok(None)
      }
      async fn create_keyspace(&self, _name: &str) -> Result<(), KvError> {
        Err(KvError::InvalidKeyspace("create rejected"))
      }
    }
    let scope = RootScope::named("race").map_err(|_| KvError::InvalidKeyspace("bad scope"))?;
    let err = resolve_keyspace(&FailingCreate, &scope, true).await;
    assert!(matches!(
      err,
      Err(KvError::InvalidKeyspace("create rejected"))
    ));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
