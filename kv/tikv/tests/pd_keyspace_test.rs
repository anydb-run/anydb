//! `LoadKeyspace` maps a missing keyspace to `Ok(None)` while keeping real
//! PD rejections as errors.

use std::future::pending;
#[path = "../../../dev/kv_mock/tests/support/mock_pair.rs"]
mod mock;
pub mod support;

use std::{
  cell::Cell,
  time::{Duration, Instant},
};

use anydb_base::{RootScope, TimeoutBudget};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KeyspaceSource, KvError, PdClient, resolve_keyspace};
use anydb_kv_proto::{
  keyspacepb::{KeyspaceMeta, KeyspaceState, LoadKeyspaceRequest, LoadKeyspaceResponse},
  pdpb,
};
use hio::{Either, IoError, MockRuntime, Runtime, chan::oneshot, time::timeout_at};
use hio_trait::ErrorKind;
use mock::mock_pair;
use prost::Message;
use support::{H2Server, HttpReply, TestResult, finish_http, pd_with_http, send_unary};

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

/// A permanent rejection cannot be masked by a failed re-read.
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
    assert_eq!(source.load_cnt.get(), 1, "no race re-read");
    finish_http(stop, handles).await?;
    Ok(())
  })
}

#[test]
fn load_keyspace_maps_a_missing_keyspace_to_none() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let (client_io, server_io) =
      mock_pair(&rt).map_err(|_| KvError::RegionError("tcp pair failed"))?;
    let pd_channel =
      GrpcChannel::from_split("mock", client_io.clone(), client_io, H2Cfg::default())?;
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
            send_unary(&mut srv, stream_id, &resp).await?;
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
      Ok(Some(keyspace_meta(name, KeyspaceState::Enabled)))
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

#[test]
fn create_classifies_pd_transaction_and_duplicate_codes() -> TestResult {
  let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    for (status, body, expected) in [
      (409, &br#""[PD:etcd:ErrEtcdTxnConflict]etcd transaction failed, conflicted and rolled back""#[..], "ErrEtcdTxnConflict"),
      (500, &br#""[PD:keyspace:ErrKeyspaceExists]keyspace already exists""#[..], "ErrKeyspaceAlreadyExists"),
      (409, &br#"{"error":"other","detail":"ErrEtcdTxnConflict"}"#[..], "pd keyspace creation rejected"),
      (409, &br#"{"error":"ErrKeyspaceAlreadyExistsExtra"}"#[..], "pd keyspace creation rejected"),
      (409, &br#"{ "error": "ErrEtcdTxnConflict" }"#[..], "ErrEtcdTxnConflict"),
      (409, &br#"{"error":"unrelated name already exists"}"#[..], "pd keyspace creation rejected"),
    ] {
      let (pd, count, stop, handles) = pd_with_http(HttpReply::json(status, body)).await?;
      let budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(1)), None, None);
      let err = pd.create_keyspace("race", budget).await.expect_err("rejected");
      assert!(matches!(err, KvError::KeyspaceCreateRejected { code, .. } if code.as_ref() == expected));
      assert_eq!(count.get(), 1);
      finish_http(stop, handles).await?;
    }
    Ok(())
  })
}

struct ConflictSource {
  code: &'static str,
  status: u16,
  visible: u32,
  attempts: Cell<u32>,
}

impl KeyspaceSource for ConflictSource {
  async fn load_keyspace(&self, name: &str) -> Result<Option<KeyspaceMeta>, KvError> {
    Ok((self.attempts.get() >= self.visible).then(|| keyspace_meta(name, KeyspaceState::Enabled)))
  }
  async fn create_keyspace(&self, _: &str) -> Result<(), KvError> {
    self.attempts.set(self.attempts.get() + 1);
    Err(KvError::KeyspaceCreateRejected {
      status: self.status,
      code: self.code.into(),
    })
  }
}

#[test]
fn only_a_confirmed_rollback_can_repeat_the_post() -> TestResult {
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let scope = RootScope::named("race")?;
    for (code, status, visible, count, ok) in [
      ("ErrEtcdTxnConflict", 409, 1, 1, true),
      ("ErrEtcdTxnConflict", 409, 3, 3, true),
      ("ErrEtcdTxnConflict", 409, 99, 6, false),
      ("ErrKeyspaceAlreadyExists", 500, 1, 1, true),
      ("ErrEtcdTxnConflict", 403, 1, 1, false),
      ("unknown", 409, 1, 1, false),
    ] {
      let source = ConflictSource { code, status, visible, attempts: Cell::new(0) };
      let result = resolve_keyspace(&source, &scope, true).await;
      assert_eq!(source.attempts.get(), count);
      if ok {
        assert_eq!(result?.id().get(), 9);
      } else {
        assert!(matches!(result, Err(KvError::KeyspaceCreateRejected {code: actual, ..}) if actual.as_ref() == code));
      }
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn creation_rejects_a_foreign_or_replaced_mapping() -> TestResult {
  struct Replaced(Cell<u32>);
  impl KeyspaceSource for Replaced {
    async fn load_keyspace(&self, name: &str) -> Result<Option<KeyspaceMeta>, KvError> {
      let id = self.0.get();
      self.0.set(id + 1);
      let mut meta = keyspace_meta(
        if id == 0 { "foreign" } else { name },
        if id == 1 {
          KeyspaceState::Disabled
        } else {
          KeyspaceState::Enabled
        },
      );
      meta.id = Some(id);
      Ok(Some(meta))
    }
    async fn create_keyspace(&self, _: &str) -> Result<(), KvError> {
      unreachable!("existing keyspace")
    }
  }
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let scope = RootScope::named("race")?;
    for id in [0, 1] {
      assert!(matches!(
        resolve_keyspace(&Replaced(Cell::new(id)), &scope, true).await,
        Err(KvError::InvalidKeyspace(_))
      ));
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn creation_deadline_includes_the_race_read() -> TestResult {
  struct Stalled(Cell<bool>);
  impl KeyspaceSource for Stalled {
    async fn load_keyspace(&self, _: &str) -> Result<Option<KeyspaceMeta>, KvError> {
      if self.0.get() {
        return pending().await;
      }
      Ok(None)
    }
    async fn create_keyspace(&self, _: &str) -> Result<(), KvError> {
      self.0.set(true);
      Err(KvError::KeyspaceCreateRejected {
        status: 409,
        code: "ErrEtcdTxnConflict".into(),
      })
    }
  }
  let rt = MockRuntime::new().map_err(|_| KvError::RegionError("runtime init failed"))?;
  rt.block_on(async {
    let source = Stalled(Cell::new(false));
    let err = resolve_keyspace(&source, &RootScope::named("race")?, true).await;
    assert!(source.0.get());
    assert!(matches!(err, Err(KvError::Timeout(_))));
    Ok(())
  })
}
