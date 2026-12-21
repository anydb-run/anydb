//! Routing and PD service fixture for the r11k5 scan budget tests.

use std::{error::Error, future::Future, net::Ipv4Addr, pin::Pin, rc::Rc};

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KeyspaceCodec, PdClient, TiKvClient, TiKvTransport};
use anydb_kv_proto::{
  metapb::{Peer, Region, RegionEpoch, Store, StoreState},
  pdpb::{
    BatchScanRegionsRequest, BatchScanRegionsResponse, GetRegionRequest, GetRegionResponse,
    GetStoreRequest, GetStoreResponse, PdRegion,
  },
};
use hio::{Either, IoResult, JoinHandle, chan::oneshot, select, tcp::listen, try_spawn_local};
use prost::Message;

use super::{
  batch_h2::MockBatchStore,
  fast_retry_cfg,
  support::{
    H2Server, bootstrap_channel, decode_query_region, encode, ok_header, query_region_resp,
    send_query_reply, send_unary,
  },
};

pub(super) type PdFuture = Pin<Box<dyn Future<Output = PdReply>>>;
pub(super) type PdHandler = Rc<dyn Fn(PdRequest) -> PdFuture>;

pub(super) enum PdRequest {
  Region(GetRegionRequest),
  Scan,
}

pub(super) enum PdReply {
  Region(Option<Box<PdRegion>>),
  Scan(Vec<PdRegion>),
}

pub(super) struct RoutePd {
  pub(super) transport: TiKvTransport,
  stop: Option<oneshot::OneshotTx<()>>,
  task: JoinHandle<IoResult<()>>,
  boot_stop: oneshot::OneshotTx<()>,
  boot_task: JoinHandle<IoResult<()>>,
}

impl RoutePd {
  pub(super) async fn shutdown(mut self) {
    if let Some(stop) = self.stop.take() {
      let _ = stop.send(());
    }
    let _ = self.task.await;
    let _ = self.boot_stop.send(());
    let _ = self.boot_task.await;
  }
}

pub(super) async fn spawn_route_pd(
  store_addr: String,
  handler: PdHandler,
) -> Result<RoutePd, Box<dyn Error>> {
  let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
  let sock_addr = listener.local_addr()?;
  let (stop_tx, stop_rx) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let mut stop_rx = stop_rx;
    let (stream, _) = match select(listener.accept(), &mut stop_rx).await {
      Either::Left(Ok(pair)) => pair,
      Either::Left(Err(err)) => return Err(err),
      Either::Right(_) => return Ok(()),
    };
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let mut query_head: Option<u32> = None;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stop_rx).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => break,
      };
      let header = Some(ok_header());

      if let Some(qreq) = decode_query_region(raw.as_slice()) {
        let region_key = qreq
          .key_li
          .first()
          .or_else(|| qreq.prev_key_li.first())
          .cloned()
          .unwrap_or_default();
        let get_req = GetRegionRequest {
          header: None,
          region_key,
          need_bucket: qreq.need_bucket,
        };
        let region_li = match handler(PdRequest::Region(get_req)).await {
          PdReply::Region(region) => region.map(|region| *region).into_iter().collect(),
          PdReply::Scan(region_li) => region_li,
        };
        let resp = query_region_resp(&qreq, region_li);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
        continue;
      }
      if let Ok(scan) = BatchScanRegionsRequest::decode(raw.as_slice())
        && !scan.range_li.is_empty()
      {
        let region_li = match handler(PdRequest::Scan).await {
          PdReply::Scan(region_li) => region_li,
          PdReply::Region(_) => Vec::new(),
        };
        let resp = BatchScanRegionsResponse { header, region_li };
        send_unary(&mut srv, id, &resp).await?;
      } else if let Ok(req) = GetRegionRequest::decode(raw.as_slice()) {
        let pd_region = match handler(PdRequest::Region(req)).await {
          PdReply::Region(region) => region.map(|region| *region),
          PdReply::Scan(_) => None,
        };
        let (region, leader) = match pd_region {
          Some(region) => (region.region, region.leader),
          None => (None, None),
        };
        let resp = GetRegionResponse {
          header,
          region,
          leader,
          ..GetRegionResponse::default()
        };
        send_unary(&mut srv, id, &resp).await?;
      } else if let Ok(req) = GetStoreRequest::decode(raw.as_slice()) {
        let resp = GetStoreResponse {
          header,
          store: Some(Store {
            id: req.store_id,
            address: store_addr.clone(),
            state: StoreState::Up as i32,
            ..Store::default()
          }),
        };
        send_unary(&mut srv, id, &resp).await?;
      }
    }
    Ok(())
  })
  .map_err(|_| "spawn route pd failed")?;
  let channel = GrpcChannel::connect("127.0.0.1", sock_addr.port(), H2Cfg::default()).await?;
  let pd = PdClient::with_channel(channel, 9, sock_addr.to_string());
  let (boot_ch, boot_stop, boot_task) = bootstrap_channel().await?;
  let transport = TiKvTransport::from_pd(Rc::new(pd), Rc::new(boot_ch), None);
  Ok(RoutePd {
    transport,
    stop: Some(stop_tx),
    task,
    boot_stop,
    boot_task,
  })
}

fn pd_peer() -> Peer {
  Peer {
    id: 1,
    store_id: 1,
    role: 0,
    is_witness: false,
  }
}

pub(super) fn pd_region(id: u64, start_phys: &[u8], end_phys: &[u8], version: u64) -> PdRegion {
  let start_key = if start_phys.is_empty() {
    Vec::new()
  } else {
    encode(start_phys)
  };
  let end_key = if end_phys.is_empty() {
    Vec::new()
  } else {
    encode(end_phys)
  };
  PdRegion {
    region: Some(Region {
      id,
      start_key,
      end_key,
      region_epoch: Some(RegionEpoch {
        conf_ver: 1,
        version,
      }),
      peer_li: vec![pd_peer()],
      ..Region::default()
    }),
    leader: Some(pd_peer()),
    ..PdRegion::default()
  }
}

pub(super) fn pb_region(id: u64, start_phys: &[u8], end_phys: &[u8], version: u64) -> Region {
  let start_key = if start_phys.is_empty() {
    Vec::new()
  } else {
    encode(start_phys)
  };
  let end_key = if end_phys.is_empty() {
    Vec::new()
  } else {
    encode(end_phys)
  };
  Region {
    id,
    start_key,
    end_key,
    region_epoch: Some(RegionEpoch {
      conf_ver: 1,
      version,
    }),
    peer_li: vec![pd_peer()],
    ..Region::default()
  }
}

pub(super) async fn single_region_client(
  codec: KeyspaceCodec,
  store: MockBatchStore,
  region_id: u64,
) -> Result<(TiKvClient, RoutePd, MockBatchStore), Box<dyn Error>> {
  let region = pd_region(region_id, &[], &[], 1);
  let pd = spawn_route_pd(
    store.addr.clone(),
    Rc::new(move |req| {
      let region = region.clone();
      match req {
        PdRequest::Region(_) => Box::pin(async move { PdReply::Region(Some(Box::new(region))) }),
        PdRequest::Scan => Box::pin(async move { PdReply::Scan(vec![region]) }),
      }
    }),
  )
  .await?;
  let client = pd
    .transport
    .client_for(codec)
    .with_retry_cfg(fast_retry_cfg(3));
  Ok((client, pd, store))
}
