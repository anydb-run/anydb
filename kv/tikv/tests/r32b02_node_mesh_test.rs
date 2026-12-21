//! r32b02: node-level SPSC TSO aggregation and sharded Region route mesh.

pub mod support;

use std::{
  cell::Cell,
  error::Error,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, Tso};
use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{PdClient, TiKvTransport};
use anydb_kv_proto::pdpb;
use hio::{
  Either,
  chan::{MAsyncRx, MAsyncTx, mpmc},
  select,
  sync::{AbortSource, AbortToken},
  tcp::{TcpListener, listen},
  time::sleep,
  topo::Placement,
  try_spawn_local,
};
use support::{
  H2Server, decode_query_region, encode, query_region_resp, region, send_query_reply,
  tso::{decode_tso, tso_resp},
};

type Starter = Box<dyn FnOnce(Rc<PdClient>, AbortToken) + Send>;
type Installer = Box<dyn FnOnce() + Send>;
type StarterSlotRx = MAsyncRx<mpmc::One<Starter>>;
type InstallerSlotRx = MAsyncRx<mpmc::One<Installer>>;
type CoreOut = Result<(Option<(u32, u32)>, Vec<u64>), String>;
type TestResult = Result<(), Box<dyn Error>>;

#[derive(Clone, Copy)]
enum PdKind {
  Tso,
  Region,
}

fn spawn_fake_pd_server(
  listener: TcpListener,
  kind: PdKind,
  streams: Rc<Cell<u32>>,
  requests: Rc<Cell<u32>>,
  logical: Rc<Cell<u64>>,
  abort: AbortToken,
) {
  let spawned = try_spawn_local(async move {
    loop {
      match select(listener.accept(), abort.aborted()).await {
        Either::Left(Ok((stream, _))) => {
          let (rx, tx) = stream.into_split();
          let streams = Rc::clone(&streams);
          let requests = Rc::clone(&requests);
          let logical = Rc::clone(&logical);
          if let Ok(handle) = try_spawn_local(async move {
            let mut srv = H2Server::new(rx, tx);
            if srv.handshake().await.is_err() {
              return;
            }
            let mut head_id = None;
            let mut saw_stream = false;
            loop {
              let (id, raw) = match srv.next_grpc_msg().await {
                Ok(pair) => pair,
                Err(_) => break,
              };
              match kind {
                PdKind::Tso => {
                  let Ok(req) = decode_tso(raw.as_slice()) else {
                    continue;
                  };
                  if !saw_stream {
                    saw_stream = true;
                    streams.set(streams.get().saturating_add(1));
                  }
                  requests.set(requests.get().saturating_add(1));
                  let end = logical.get().saturating_add(u64::from(req.count));
                  logical.set(end);
                  let resp = tso_resp(req.count, 100, i64::try_from(end).unwrap_or(i64::MAX));
                  if head_id != Some(id) {
                    if srv.send_head(id, false).await.is_err() {
                      break;
                    }
                    head_id = Some(id);
                  }
                  if srv.send_msg(id, &resp).await.is_err() {
                    break;
                  }
                }
                PdKind::Region => {
                  let Some(req) = decode_query_region(raw.as_slice()) else {
                    continue;
                  };
                  if !saw_stream {
                    saw_stream = true;
                    streams.set(streams.get().saturating_add(1));
                  }
                  requests.set(requests.get().saturating_add(1));
                  // Hold the reply so every worker joins the same shard flight.
                  sleep(Duration::from_millis(20)).await;
                  let resp = query_region_resp(&req, vec![region(9, Vec::new(), Vec::new(), 1)]);
                  if send_query_reply(&mut srv, id, &mut head_id, &resp)
                    .await
                    .is_err()
                  {
                    break;
                  }
                }
              }
            }
          }) {
            handle.detach();
          }
        }
        Either::Left(Err(_)) | Either::Right(()) => break,
      }
    }
  });
  if let Ok(handle) = spawned {
    handle.detach();
  }
}

fn route_starter(starter: Starter) -> Result<StarterSlotRx, String> {
  let (tx, rx) = mpmc::one_async::<Starter>();
  tx.try_send(starter)
    .map_err(|_| String::from("starter route failed"))?;
  Ok(rx)
}

fn route_installers(installer_li: Vec<Installer>) -> Result<Vec<InstallerSlotRx>, String> {
  let mut out = Vec::with_capacity(installer_li.len());
  for installer in installer_li {
    let (tx, rx) = mpmc::one_async::<Installer>();
    tx.try_send(installer)
      .map_err(|_| String::from("installer route failed"))?;
    out.push(rx);
  }
  Ok(out)
}

async fn connect_pd(addr: SocketAddr) -> Result<Rc<PdClient>, String> {
  let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
    .await
    .map_err(|err| format!("pd connect failed: {err}"))?;
  Ok(Rc::new(PdClient::with_channel(channel, 9, addr.to_string())))
}

async fn wait_addr(rx: &MAsyncRx<mpmc::One<SocketAddr>>) -> Result<SocketAddr, String> {
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    if let Ok(addr) = rx.try_recv() {
      return Ok(addr);
    }
    if Instant::now() >= deadline {
      return Err(String::from("worker did not receive PD address"));
    }
    sleep(Duration::from_millis(1)).await;
  }
}

async fn wait_done(
  rx_li: &[MAsyncRx<mpmc::One<()>>],
  worker_cnt: usize,
) -> Result<(), String> {
  let mut done = vec![false; worker_cnt];
  let deadline = Instant::now() + Duration::from_secs(5);
  loop {
    let mut done_cnt = 0_usize;
    for (idx, rx) in rx_li.iter().enumerate() {
      if let Some(flag) = done.get_mut(idx)
        && !*flag
        && rx.try_recv().is_ok()
      {
        *flag = true;
      }
      if done.get(idx).copied().unwrap_or(false) {
        done_cnt = done_cnt.saturating_add(1);
      }
    }
    if done_cnt == worker_cnt {
      return Ok(());
    }
    if Instant::now() >= deadline {
      return Err(String::from("workers did not finish in time"));
    }
    sleep(Duration::from_millis(1)).await;
  }
}

fn send_addr_li(
  tx_li: &[MAsyncTx<mpmc::One<SocketAddr>>],
  addr: SocketAddr,
) -> Result<(), String> {
  for tx in tx_li {
    tx.try_send(addr)
      .map_err(|_| String::from("PD address routing failed"))?;
  }
  Ok(())
}

#[test]
fn node_tso_mesh_four_sql_cores_use_one_pd_stream() -> TestResult {
  const WORKER_CNT: usize = 4;
  let (starter, installer_li) =
    TiKvTransport::build_tso_mesh(WORKER_CNT, TiKvTransport::tso_mesh_ring_cap())?;
  let starter_rx = route_starter(starter)?;
  let slot_li = route_installers(installer_li)?;
  let mut addr_tx_li = Vec::with_capacity(WORKER_CNT);
  let mut addr_rx_li = Vec::with_capacity(WORKER_CNT);
  let mut done_tx_li = Vec::with_capacity(WORKER_CNT);
  let mut done_rx_li = Vec::with_capacity(WORKER_CNT);
  for _ in 0..WORKER_CNT {
    let (tx, rx) = mpmc::one_async::<SocketAddr>();
    addr_tx_li.push(tx);
    addr_rx_li.push(rx);
    let (tx, rx) = mpmc::one_async::<()>();
    done_tx_li.push(tx);
    done_rx_li.push(rx);
  }
  let results = hio::run_each::<_, _, CoreOut>(WORKER_CNT + 1, Placement::Auto, |ctx| {
    let starter_rx = &starter_rx;
    let slot_li = &slot_li;
    let addr_tx_li = &addr_tx_li;
    let addr_rx_li = &addr_rx_li;
    let done_tx_li = &done_tx_li;
    let done_rx_li = &done_rx_li;
    async move {
      if ctx.core_idx == 0 {
        let listener = listen((Ipv4Addr::LOCALHOST, 0))
          .map_err(|err| format!("listen failed: {err}"))?;
        let addr = listener
          .local_addr()
          .map_err(|err| format!("local addr failed: {err}"))?;
        send_addr_li(addr_tx_li, addr)?;
        let streams = Rc::new(Cell::new(0_u32));
        let requests = Rc::new(Cell::new(0_u32));
        let logical = Rc::new(Cell::new(0_u64));
        let server_abort = AbortSource::new();
        spawn_fake_pd_server(
          listener,
          PdKind::Tso,
          Rc::clone(&streams),
          Rc::clone(&requests),
          Rc::clone(&logical),
          server_abort.token(),
        );
        let pd = connect_pd(addr).await?;
        let starter = starter_rx
          .try_recv()
          .map_err(|_| String::from("missing tso starter"))?;
        let mesh_abort = AbortSource::new();
        starter(pd, mesh_abort.token());
        wait_done(done_rx_li, WORKER_CNT).await?;
        mesh_abort.abort();
        server_abort.abort();
        return Ok((Some((streams.get(), requests.get())), Vec::new()));
      }
      let slot_idx = ctx.core_idx - 1;
      let addr = wait_addr(&addr_rx_li[slot_idx]).await?;
      let installer = slot_li
        .get(slot_idx)
        .and_then(|rx| rx.try_recv().ok())
        .ok_or_else(|| String::from("missing tso installer"))?;
      installer();
      let pd = connect_pd(addr).await?;
      let channel = Rc::new(
        GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
          .await
          .map_err(|err| format!("channel connect failed: {err}"))?,
      );
      let transport = TiKvTransport::from_pd(pd, channel, None);
      let mut task_li = Vec::new();
      for _ in 0..250 {
        let transport = transport.clone();
        task_li.push(
          try_spawn_local(async move { transport.tso().await })
            .map_err(|_| String::from("spawn tso task failed"))?,
        );
      }
      let mut ts_li = Vec::with_capacity(250);
      for task in task_li {
        let ts = task
          .await
          .map_err(|_| String::from("join tso task failed"))?
          .map_err(|err| format!("tso failed: {err}"))?;
        ts_li.push(ts);
      }
      TiKvTransport::clear_node_meshes();
      if let Some(tx) = done_tx_li.get(slot_idx) {
        let _ = tx.try_send(());
      }
      Ok((None, ts_li))
    }
  })?;
  let mut all = Vec::new();
  let mut infra = None;
  for out in results {
    let (counts, mut ts_li) = out?;
    if counts.is_some() {
      infra = counts;
    }
    all.append(&mut ts_li);
  }
  all.sort_unstable();
  assert_eq!(all.len(), 1000);
  let expected = (1..=1000_u64)
    .map(|logical| Tso::compose(100, logical).map(Tso::get).unwrap_or(u64::MAX))
    .collect::<Vec<_>>();
  assert_eq!(all, expected, "timestamps must be contiguous and monotonic");
  let (streams, requests) = infra.ok_or("missing infra result")?;
  assert_eq!(streams, 1);
  assert!(requests >= 1);
  Ok(())
}

#[test]
fn node_region_mesh_four_sql_cores_share_one_query_region() -> TestResult {
  const WORKER_CNT: usize = 4;
  let (starter, installer_li) = TiKvTransport::build_region_mesh(WORKER_CNT)?;
  let starter_rx = route_starter(starter)?;
  let slot_li = route_installers(installer_li)?;
  let mut addr_tx_li = Vec::with_capacity(WORKER_CNT);
  let mut addr_rx_li = Vec::with_capacity(WORKER_CNT);
  let mut done_tx_li = Vec::with_capacity(WORKER_CNT);
  let mut done_rx_li = Vec::with_capacity(WORKER_CNT);
  for _ in 0..WORKER_CNT {
    let (tx, rx) = mpmc::one_async::<SocketAddr>();
    addr_tx_li.push(tx);
    addr_rx_li.push(rx);
    let (tx, rx) = mpmc::one_async::<()>();
    done_tx_li.push(tx);
    done_rx_li.push(rx);
  }
  let results = hio::run_each::<_, _, CoreOut>(WORKER_CNT + 1, Placement::Auto, |ctx| {
    let starter_rx = &starter_rx;
    let slot_li = &slot_li;
    let addr_tx_li = &addr_tx_li;
    let addr_rx_li = &addr_rx_li;
    let done_tx_li = &done_tx_li;
    let done_rx_li = &done_rx_li;
    async move {
      if ctx.core_idx == 0 {
        let listener = listen((Ipv4Addr::LOCALHOST, 0))
          .map_err(|err| format!("listen failed: {err}"))?;
        let addr = listener
          .local_addr()
          .map_err(|err| format!("local addr failed: {err}"))?;
        send_addr_li(addr_tx_li, addr)?;
        let streams = Rc::new(Cell::new(0_u32));
        let requests = Rc::new(Cell::new(0_u32));
        let logical = Rc::new(Cell::new(0_u64));
        let server_abort = AbortSource::new();
        spawn_fake_pd_server(
          listener,
          PdKind::Region,
          Rc::clone(&streams),
          Rc::clone(&requests),
          Rc::clone(&logical),
          server_abort.token(),
        );
        let pd = connect_pd(addr).await?;
        let starter = starter_rx
          .try_recv()
          .map_err(|_| String::from("missing region starter"))?;
        let mesh_abort = AbortSource::new();
        starter(pd, mesh_abort.token());
        wait_done(done_rx_li, WORKER_CNT).await?;
        mesh_abort.abort();
        server_abort.abort();
        return Ok((Some((streams.get(), requests.get())), Vec::new()));
      }
      let slot_idx = ctx.core_idx - 1;
      let addr = wait_addr(&addr_rx_li[slot_idx]).await?;
      let installer = slot_li
        .get(slot_idx)
        .and_then(|rx| rx.try_recv().ok())
        .ok_or_else(|| String::from("missing region installer"))?;
      installer();
      let pd = connect_pd(addr).await?;
      let channel = Rc::new(
        GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default())
          .await
          .map_err(|err| format!("channel connect failed: {err}"))?,
      );
      let transport = TiKvTransport::from_pd(pd, channel, None);
      let req = pdpb::QueryRegionRequest {
        header: None,
        need_bucket: true,
        id_li: Vec::new(),
        key_li: vec![encode(b"r32b02_shared_key")],
        prev_key_li: Vec::new(),
      };
      let resp = transport
        .pd()
        .query_region_with(req, TimeoutBudget::empty())
        .await
        .map_err(|err| format!("query region failed: {err}"))?;
      let id = resp.key_id_map.first().copied().unwrap_or(0);
      TiKvTransport::clear_node_meshes();
      if let Some(tx) = done_tx_li.get(slot_idx) {
        let _ = tx.try_send(());
      }
      Ok((None, vec![id]))
    }
  })?;
  let mut ids = Vec::new();
  let mut infra = None;
  for out in results {
    let (counts, mut id_li) = out?;
    if counts.is_some() {
      infra = counts;
    }
    ids.append(&mut id_li);
  }
  assert_eq!(ids, vec![9, 9, 9, 9]);
  let (streams, requests) = infra.ok_or("missing infra result")?;
  assert_eq!(requests, 1, "cold same-key batch must reach PD once");
  assert_eq!(streams, 1);
  Ok(())
}
