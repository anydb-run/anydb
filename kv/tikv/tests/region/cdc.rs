//! Each feed gets its own PD connection and keyspace client.

use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::KeyspaceId;
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{
  CdcPollReq, GrpcCdcSource, KeyspaceCodec, KvError, PdClient, TiKvClient, TiKvTransport,
};
use hio::{
  IoResult, JoinHandle,
  chan::oneshot::OneshotTx,
  tcp::{TcpListener, listen},
};

type PeerTask = (OneshotTx<()>, JoinHandle<IoResult<()>>);

type ListenerPair = ((TcpListener, SocketAddr), (TcpListener, String));

pub(super) fn listen_pair() -> Result<ListenerPair, KvError> {
  let pd_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("pd listener failed"))?;
  let pd_addr = pd_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("pd address unavailable"))?;
  let store_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("store listener failed"))?;
  let store_addr = store_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("store address unavailable"))?
    .to_string();
  Ok(((pd_listener, pd_addr), (store_listener, store_addr)))
}

pub(super) async fn shutdown(
  (store_stop_tx, store_server): PeerTask,
  (pd_stop_tx, pd_server): PeerTask,
  (boot_stop_tx, boot): PeerTask,
) -> Result<(), KvError> {
  let _ = store_stop_tx.send(());
  let _ = pd_stop_tx.send(());
  let _ = boot_stop_tx.send(());
  store_server
    .await
    .map_err(|_| KvError::RegionError("store server join failed"))?
    .map_err(|_| KvError::RegionError("store server io failed"))?;
  pd_server
    .await
    .map_err(|_| KvError::RegionError("pd server join failed"))?
    .map_err(|_| KvError::RegionError("pd server io failed"))?;
  boot
    .await
    .map_err(|_| KvError::RegionError("bootstrap join failed"))?
    .map_err(|_| KvError::RegionError("bootstrap io failed"))?;

  Ok(())
}

pub(super) async fn connect_pd(addr: SocketAddr) -> Result<PdClient, KvError> {
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("pd connect failed"))?;
  Ok(PdClient::with_channel(channel, 9, addr.to_string()))
}

pub(super) fn source(pd: PdClient, bootstrap: GrpcChannel) -> Result<GrpcCdcSource, KvError> {
  let transport = TiKvTransport::from_pd(Rc::new(pd), Rc::new(bootstrap), None);
  let codec = KeyspaceCodec::new(
    KeyspaceId::new(7).map_err(|_| KvError::Cdc("keyspace id rejected"))?,
    "anydb",
  );
  let client = TiKvClient::from_transport(transport.clone(), codec);
  Ok(GrpcCdcSource::new(transport.grpc_channel(), 9).with_kv(client))
}

pub(super) fn poll_req(observed_start: Vec<u8>, observed_end: Vec<u8>) -> CdcPollReq {
  CdcPollReq {
    observed_start,
    observed_end,
    checkpoint_ts: 0,
    filter_loop: false,
    extra_op_old_value: false,
  }
}
