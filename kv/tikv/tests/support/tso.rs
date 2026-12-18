//! Shared PD TSO stream mock helpers for the TiKV tests.

use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_grpc::GrpcError;
use anydb_kv::{KvError, KvResult, PdClient, TsoAlloc};
use anydb_kv_proto::pdpb;
use hio::{
  IoError, IoResult,
  buf::{AsyncReadRent, AsyncWriteRent},
  tcp::TcpListener,
  time::{timeout_at, try_now_ns},
};
use hio_trait::ErrorKind;
use prost::Message;

use super::{H2Server, ok_header};

/// Monotonic mock runtime clock in nanoseconds.
pub fn now_ns() -> Option<u64> {
  try_now_ns().ok()
}

/// Error reported when a spawned test task disappears.
pub fn join_err() -> KvError {
  KvError::RegionError("test task join failed")
}

/// Converts one mock transport error into the crate error.
pub fn io_err(err: IoError) -> KvError {
  KvError::Grpc(GrpcError::Io(err))
}

/// Accepts one PD connection and returns its server and split socket.
pub async fn accept_pd(
  listener: &TcpListener,
) -> IoResult<H2Server<impl AsyncReadRent + use<>, impl AsyncWriteRent + use<>>> {
  let (stream, _peer) = listener.accept().await?;
  let (rx, tx) = stream.into_split();
  let mut srv = H2Server::new(rx, tx);
  srv.handshake().await?;
  Ok(srv)
}

/// Decodes one TSO request frame.
pub fn decode_tso(raw: &[u8]) -> IoResult<pdpb::TsoRequest> {
  pdpb::TsoRequest::decode(raw).map_err(|_| IoError::new(ErrorKind::InvalidData))
}

/// Builds one TSO response with a valid header.
pub fn tso_resp(count: u32, physical: i64, logical: i64) -> pdpb::TsoResponse {
  pdpb::TsoResponse {
    header: Some(ok_header()),
    count,
    timestamp: Some(pdpb::Timestamp {
      physical,
      logical,
      suffix_bit: 0,
    }),
  }
}

/// Builds one PD member advertising `addr`.
pub fn member(addr: &str) -> pdpb::Member {
  pdpb::Member {
    name: String::from("pd"),
    member_id: 1,
    peer_url_li: Vec::new(),
    client_url_li: vec![format!("http://{addr}")],
    leader_priority: 0,
    deploy_path: String::new(),
    binary_version: String::new(),
    git_hash: String::new(),
    dc_location: String::new(),
  }
}

/// Builds one member discovery response whose leader is `addr`.
pub fn member_resp(addr: &str) -> pdpb::GetMembersResponse {
  pdpb::GetMembersResponse {
    header: Some(ok_header()),
    member_li: vec![member(addr)],
    leader: Some(member(addr)),
    etcd_leader: None,
    tso_allocator_leader: Default::default(),
  }
}

/// Runs one TSO call bounded by the test deadline.
pub async fn timed_tso(pd: &Rc<PdClient>, count: u32) -> KvResult<TsoAlloc> {
  let deadline = Instant::now() + Duration::from_secs(2);
  match timeout_at(deadline, pd.tso_batch(count)).await {
    Ok(result) => result,
    Err(_) => Err(KvError::RegionError("test timed out waiting for TSO")),
  }
}

/// Serves TSO batches on one stream from a shared logical allocator.
pub async fn serve_tso_stream<Rx: AsyncReadRent, Tx: AsyncWriteRent>(
  mut srv: H2Server<Rx, Tx>,
  logical: Rc<Cell<u64>>,
) -> IoResult<()> {
  let mut head_sent = false;
  loop {
    let (id, raw) = srv.next_grpc_msg().await?;
    let req = decode_tso(&raw)?;
    if !head_sent {
      srv.send_head(id, false).await?;
      head_sent = true;
    }
    let end = logical.get().saturating_add(u64::from(req.count));
    logical.set(end);
    let resp = tso_resp(
      req.count,
      100,
      i64::try_from(end).map_err(|_| IoError::new(ErrorKind::InvalidData))?,
    );
    srv.send_msg(id, &resp).await?;
  }
}
