//! SY1_44 wire protocol tests for structured `QuorumUnavailable` and `UnresolvedPrepare` errors.

mod support;

use std::{
  cell::Cell,
  error::Error,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{ObjRpcServer, PeerObjClient, decode_obj_err, encode_obj_err};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use support::bulk_peer;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone, Copy)]
enum InjectedPutErr {
  Quorum(&'static str),
  Unresolved(&'static str),
  Backend(&'static str),
}

#[derive(Clone)]
struct ErrInjectStore {
  inner: MemObjStore,
  put_err: Rc<Cell<Option<InjectedPutErr>>>,
}

impl ErrInjectStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      put_err: Rc::new(Cell::new(None)),
    }
  }
}

impl ObjStore for ErrInjectStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self.put_err.get() {
      Some(InjectedPutErr::Quorum(msg)) => Err(ObjErr::QuorumUnavailable(msg)),
      Some(InjectedPutErr::Unresolved(msg)) => Err(ObjErr::UnresolvedPrepare(msg)),
      Some(InjectedPutErr::Backend(msg)) => Err(ObjErr::Backend(msg.into())),
      None => self.inner.put(key, data, cond).await,
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for ErrInjectStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[test]
fn quorum_unavailable_and_unresolved_prepare_codec_roundtrip() {
  let (backend_code, _) = encode_obj_err(&ObjErr::Backend("backend failure".into()));

  for msg in [
    "wal quorum unreachable",
    "wal quorum read failed",
    "wal quorum commit failed",
    "wal quorum prepare failed",
    "catalog page quorum unavailable",
  ] {
    let err = ObjErr::QuorumUnavailable(msg);
    let (code, detail) = encode_obj_err(&err);
    assert_ne!(code, backend_code);
    let decoded = decode_obj_err(code, &detail);
    assert!(
      matches!(decoded, ObjErr::QuorumUnavailable(got) if got == msg),
      "expected exact QuorumUnavailable({msg:?}), got {decoded:?}"
    );
    assert!(decoded.is_transient_conflict());
  }

  let (q_custom_code, q_custom_detail) =
    encode_obj_err(&ObjErr::QuorumUnavailable("custom quorum detail"));
  assert_ne!(q_custom_code, backend_code);
  let q_custom_decoded = decode_obj_err(q_custom_code, &q_custom_detail);
  assert!(matches!(q_custom_decoded, ObjErr::QuorumUnavailable(_)));
  assert!(q_custom_decoded.is_transient_conflict());

  for msg in [
    "wal unresolved prepare pending timeout",
    "wal unresolved prepare pending error",
    "wal prepared slot clear retry exhausted",
    "catalog prepare not resolved by available pages",
  ] {
    let err = ObjErr::UnresolvedPrepare(msg);
    let (code, detail) = encode_obj_err(&err);
    assert_ne!(code, backend_code);
    let decoded = decode_obj_err(code, &detail);
    assert!(
      matches!(decoded, ObjErr::UnresolvedPrepare(got) if got == msg),
      "expected exact UnresolvedPrepare({msg:?}), got {decoded:?}"
    );
    assert!(decoded.is_transient_conflict());
  }

  let (u_custom_code, u_custom_detail) =
    encode_obj_err(&ObjErr::UnresolvedPrepare("custom prepare detail"));
  assert_ne!(u_custom_code, backend_code);
  let u_custom_decoded = decode_obj_err(u_custom_code, &u_custom_detail);
  assert!(matches!(u_custom_decoded, ObjErr::UnresolvedPrepare(_)));
  assert!(u_custom_decoded.is_transient_conflict());

  let (b_code, b_detail) = encode_obj_err(&ObjErr::Backend("quorum unavailable".into()));
  let b_decoded = decode_obj_err(b_code, &b_detail);
  assert!(matches!(b_decoded, ObjErr::Backend(_)));
  assert!(!b_decoded.is_transient_conflict());
}

#[hio::test]
async fn rpc_preserves_quorum_unavailable_and_unresolved_prepare_variants()
-> Result<(), Box<dyn Error>> {
  let backing = ErrInjectStore::new();
  let put_err = Rc::clone(&backing.put_err);

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 44)).with_mode(PlainMode::Crc32c),
  )?;
  let addr = ep.local_addr()?;
  let srv = ObjRpcServer::new(ep, backing);
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 45)).with_mode(PlainMode::Crc32c),
  )?;
  let conn = cli_ep.connect(addr).await?;
  let remote: PeerObjClient<PlatDriver, ErrInjectStore> =
    bulk_peer(conn, 0, Duration::from_secs(2));

  let key = ObjKey::parse("sy1_44/wire/err")?;

  put_err.set(Some(InjectedPutErr::Quorum("wal quorum commit failed")));
  let q_err = match remote.put(&key, b"payload", PutCond::if_absent()).await {
    Ok(_) => return Err("expected quorum error, got Ok".into()),
    Err(err) => err,
  };
  assert!(
    matches!(q_err, ObjErr::QuorumUnavailable("wal quorum commit failed")),
    "got {q_err:?}"
  );
  assert!(q_err.is_transient_conflict());

  put_err.set(Some(InjectedPutErr::Unresolved(
    "wal unresolved prepare pending timeout",
  )));
  let u_err = match remote.put(&key, b"payload", PutCond::if_absent()).await {
    Ok(_) => return Err("expected unresolved error, got Ok".into()),
    Err(err) => err,
  };
  assert!(
    matches!(
      u_err,
      ObjErr::UnresolvedPrepare("wal unresolved prepare pending timeout")
    ),
    "got {u_err:?}"
  );
  assert!(u_err.is_transient_conflict());

  put_err.set(Some(InjectedPutErr::Backend("terminal disk failure")));
  let b_err = match remote.put(&key, b"payload", PutCond::if_absent()).await {
    Ok(_) => return Err("expected backend error, got Ok".into()),
    Err(err) => err,
  };
  assert!(matches!(b_err, ObjErr::Backend(_)), "got {b_err:?}");
  assert!(!b_err.is_transient_conflict());
  Ok(())
}

#[test]
fn peer_draining_and_transient_rpc_codes_roundtrip() {
  let (backend_code, _) = encode_obj_err(&ObjErr::Backend("backend failure".into()));

  let (drain_code, drain_detail) = encode_obj_err(&ObjErr::PeerDraining);
  assert_ne!(drain_code, backend_code);
  let drain_decoded = decode_obj_err(drain_code, &drain_detail);
  assert!(
    matches!(drain_decoded, ObjErr::PeerDraining),
    "expected PeerDraining, got {drain_decoded:?}"
  );
  assert!(drain_decoded.is_retryable());

  let (transport_code, transport_detail) =
    encode_obj_err(&ObjErr::RpcTransport("connection reset".into()));
  assert_ne!(transport_code, backend_code);
  let transport_decoded = decode_obj_err(transport_code, &transport_detail);
  assert!(
    matches!(transport_decoded, ObjErr::RpcTransport(ref msg) if &**msg == "connection reset"),
    "expected exact RpcTransport, got {transport_decoded:?}"
  );
  assert!(transport_decoded.is_retryable());

  for msg in ["rpc timeout", "rpc overloaded"] {
    let (code, detail) = encode_obj_err(&ObjErr::RpcTransient(msg));
    assert_ne!(code, backend_code);
    let decoded = decode_obj_err(code, &detail);
    assert!(
      matches!(decoded, ObjErr::RpcTransient(got) if got == msg),
      "expected exact RpcTransient({msg:?}), got {decoded:?}"
    );
    assert!(decoded.is_retryable());
  }

  let (custom_code, custom_detail) = encode_obj_err(&ObjErr::RpcTransient("custom overload"));
  let custom_decoded = decode_obj_err(custom_code, &custom_detail);
  assert!(
    matches!(custom_decoded, ObjErr::RpcTransient(_)),
    "expected RpcTransient variant, got {custom_decoded:?}"
  );
  assert!(custom_decoded.is_retryable());
}

#[test]
fn fixed_width_numeric_error_payloads_roundtrip_and_reject_colon_text() {
  use anydb_obj_server::{
    ERR_CORRUPT, ERR_PAYLOAD_TOO_LARGE, ERR_STALE_EPOCH, ERR_VERSION_CONFLICT,
  };
  use anydb_spi_obj::ChecksumAlg;

  let cases = [
    ObjErr::VersionConflict {
      expected: 7,
      actual: 42,
    },
    ObjErr::StaleEpoch {
      expected: Epoch(19),
      actual: Epoch(3),
    },
    ObjErr::Corrupt {
      expected: 0xdead_beef,
      actual: 0x0102_0304,
    },
    ObjErr::ChecksumAlgMismatch {
      expected: ChecksumAlg::Crc32c,
      actual: ChecksumAlg::Crc32,
    },
    ObjErr::UnknownChecksumAlg { tag: 77 },
    ObjErr::PayloadTooLarge {
      limit: 65_536,
      actual: 131_072,
    },
  ];
  for err in cases {
    let (code, detail) = encode_obj_err(&err);
    assert!(!detail.contains(':'), "legacy delimiter leaked: {detail}");
    let decoded = decode_obj_err(code, &detail);
    assert_eq!(format!("{decoded:?}"), format!("{err:?}"));
  }
  for (code, legacy) in [
    (ERR_VERSION_CONFLICT, "7:42"),
    (ERR_STALE_EPOCH, "19:3"),
    (ERR_CORRUPT, "100:200"),
    (ERR_PAYLOAD_TOO_LARGE, "65536:131072"),
  ] {
    assert!(matches!(decode_obj_err(code, legacy), ObjErr::Protocol(_)));
  }
}
