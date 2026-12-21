//! r36b11: QueryRegion deadline isolation, leader-only PD queries, and router cooldown.

pub mod support;

use std::{
  cell::{Cell, RefCell},
  error::Error,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_grpc::{GrpcChannel, GrpcError, H2Cfg};
use anydb_kv::{KvError, PdClient};
use anydb_kv_proto::{
  metapb,
  pdpb::{
    GetClusterInfoResponse, GetMembersResponse, QueryRegionRequest, ResponseHeader, ServiceMode,
  },
};
use hio::{
  Either, IoError, IoResult, JoinHandle, Runtime,
  chan::oneshot,
  join, select,
  tcp::{TcpListener, listen},
  time::sleep,
  try_spawn_local,
};
use support::{
  H2Server, decode_query_region, query_region_resp, region, send_query_reply, send_unary,
  tso::member,
};

type TestResult = Result<(), Box<dyn Error>>;
type Stop = oneshot::OneshotTx<()>;
type TaskPair = (Stop, JoinHandle<IoResult<()>>);

fn budget(remain: Duration) -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + remain), None, None)
}

fn request(key: &[u8]) -> QueryRegionRequest {
  QueryRegionRequest {
    header: None,
    need_bucket: true,
    id_li: Vec::new(),
    key_li: vec![key.to_vec()],
    prev_key_li: Vec::new(),
  }
}

fn ok_header() -> ResponseHeader {
  ResponseHeader {
    cluster_id: 9,
    error: None,
  }
}

async fn finish_task(stop: Stop, task: JoinHandle<IoResult<()>>) -> KvErrorResult<()> {
  let _ = stop.send(());
  task
    .await
    .map_err(|_| KvError::RegionError("test task join failed"))?
    .map_err(|error| KvError::Grpc(GrpcError::Io(error)))
}

type KvErrorResult<T> = Result<T, KvError>;

struct LeaderSpec {
  member_addr_li: Vec<String>,
  service_mode: ServiceMode,
  tso_url_li: Vec<String>,
  region_id: u64,
  bucket: bool,
}

fn spawn_leader(
  listener: TcpListener,
  spec: LeaderSpec,
  query_cnt: Rc<Cell<u32>>,
) -> KvErrorResult<TaskPair> {
  let (stop, mut stopped) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let (stream, _) = match select(listener.accept(), &mut stopped).await {
      Either::Left(Ok(pair)) => pair,
      Either::Left(Err(error)) => return Err(error),
      Either::Right(_) => return Ok(()),
    };
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let mut unary_cnt = 0_u32;
    let mut query_head = None;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stopped).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => return Ok(()),
      };
      if let Some(req) = decode_query_region(raw.as_slice()) {
        query_cnt.set(query_cnt.get().saturating_add(1));
        let mut pd_region = region(spec.region_id, Vec::new(), Vec::new(), 1);
        if spec.bucket {
          pd_region.bucket = Some(metapb::Buckets {
            region_id: spec.region_id,
            version: 1,
            key_li: Vec::new(),
            stat: None,
            period_in_ms: 0,
          });
        }
        let resp = query_region_resp(&req, vec![pd_region]);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
        continue;
      }
      unary_cnt = unary_cnt.saturating_add(1);
      if unary_cnt == 1 {
        send_unary(
          &mut srv,
          id,
          &GetClusterInfoResponse {
            header: Some(ok_header()),
            service_mode_li: vec![spec.service_mode as i32],
            tso_url_li: spec.tso_url_li.clone(),
          },
        )
        .await?;
      } else {
        let member_li: Vec<_> = spec.member_addr_li.iter().map(|addr| member(addr)).collect();
        let leader = spec.member_addr_li.first().map(|addr| member(addr));
        send_unary(
          &mut srv,
          id,
          &GetMembersResponse {
            header: Some(ok_header()),
            member_li,
            leader,
            etcd_leader: None,
            tso_allocator_leader: Default::default(),
          },
        )
        .await?;
      }
    }
  })
  .map_err(|_| KvError::RegionError("leader spawn failed"))?;
  Ok((stop, task))
}

fn spawn_follower(
  listener: TcpListener,
  query_cnt: Rc<Cell<u32>>,
) -> KvErrorResult<TaskPair> {
  let (stop, mut stopped) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let (stream, _) = match select(listener.accept(), &mut stopped).await {
      Either::Left(Ok(pair)) => pair,
      Either::Left(Err(error)) => return Err(error),
      Either::Right(_) => return Ok(()),
    };
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let mut query_head = None;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stopped).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => return Ok(()),
      };
      if let Some(req) = decode_query_region(raw.as_slice()) {
        query_cnt.set(query_cnt.get().saturating_add(1));
        let resp = query_region_resp(&req, vec![region(77, Vec::new(), Vec::new(), 1)]);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
      }
    }
  })
  .map_err(|_| KvError::RegionError("follower spawn failed"))?;
  Ok((stop, task))
}

fn spawn_router(
  listener: TcpListener,
  query_cnt: Rc<Cell<u32>>,
  region_id: u64,
  reset: bool,
) -> KvErrorResult<TaskPair> {
  let (stop, mut stopped) = oneshot::channel::<()>();
  let task = try_spawn_local(async move {
    let (stream, _) = match select(listener.accept(), &mut stopped).await {
      Either::Left(Ok(pair)) => pair,
      Either::Left(Err(error)) => return Err(error),
      Either::Right(_) => return Ok(()),
    };
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let mut query_head = None;
    loop {
      let (id, raw) = match select(srv.next_grpc_msg(), &mut stopped).await {
        Either::Left(Ok(pair)) => pair,
        Either::Left(Err(_)) | Either::Right(_) => return Ok(()),
      };
      if let Some(req) = decode_query_region(raw.as_slice()) {
        query_cnt.set(query_cnt.get().saturating_add(1));
        if reset {
          srv.send_reset(id).await?;
          continue;
        }
        let resp = query_region_resp(&req, vec![region(region_id, Vec::new(), Vec::new(), 1)]);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
      }
    }
  })
  .map_err(|_| KvError::RegionError("router spawn failed"))?;
  Ok((stop, task))
}

#[test]
fn query_region_isolates_expired_and_short_deadlines() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let addr = listener.local_addr()?;
    let key_cnt_li = Rc::new(RefCell::new(Vec::new()));
    let server_cnt = Rc::clone(&key_cnt_li);
    let (stop, mut stopped) = oneshot::channel::<()>();
    let server = try_spawn_local(async move {
      let (stream, _) = listener.accept().await?;
      let (rx, tx) = stream.into_split();
      let mut srv = H2Server::new(rx, tx);
      srv.handshake().await?;
      let mut query_head = None;
      loop {
        let (id, raw) = match select(srv.next_grpc_msg(), &mut stopped).await {
          Either::Left(Ok(pair)) => pair,
          Either::Left(Err(_)) | Either::Right(_) => break,
        };
        let Some(req) = decode_query_region(raw.as_slice()) else {
          continue;
        };
        server_cnt.borrow_mut().push(req.key_li.len());
        sleep(Duration::from_millis(120)).await;
        let resp = query_region_resp(&req, vec![region(9, Vec::new(), Vec::new(), 1)]);
        send_query_reply(&mut srv, id, &mut query_head, &resp).await?;
      }
      Ok::<(), IoError>(())
    })?;
    let channel = GrpcChannel::connect("127.0.0.1", addr.port(), H2Cfg::default()).await?;
    let pd = Rc::new(PdClient::with_channel(channel, 9, addr.to_string()));

    // An already expired request must fail before enqueueing and leave the
    // healthy request on its own frame.
    let expired_budget = TimeoutBudget::new(
      Some(Instant::now() - Duration::from_millis(1)),
      None,
      None,
    );
    let (healthy_res, expired_res) = join(
      pd.query_region_with(request(b"a"), budget(Duration::from_secs(5))),
      pd.query_region_with(request(b"b"), expired_budget),
    )
    .await;
    let healthy_resp = healthy_res?;
    assert_eq!(healthy_resp.key_id_map, vec![9]);
    assert!(matches!(expired_res, Err(KvError::Timeout(_))));

    // A short request batched with a healthy one must not shorten the frame
    // timeout for the healthy request or tear down the shared stream.
    let (healthy_res, short_res) = join(
      pd.query_region_with(request(b"c"), budget(Duration::from_secs(5))),
      pd.query_region_with(request(b"d"), budget(Duration::from_millis(50))),
    )
    .await;
    let healthy_resp = healthy_res?;
    assert_eq!(healthy_resp.key_id_map, vec![9]);
    assert!(matches!(
      short_res,
      Err(KvError::Timeout(TimeoutKind::Statement))
    ));
    assert_eq!(key_cnt_li.borrow().as_slice(), &[1, 2]);
    let _ = stop.send(());
    server.await??;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn single_pd_queries_only_the_leader_and_keeps_buckets() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let leader_listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let leader_addr = leader_listener.local_addr()?.to_string();
    let mut follower_listener_li = Vec::new();
    let mut member_addr_li = vec![leader_addr.clone()];
    for _ in 0..4 {
      let listener = listen((Ipv4Addr::LOCALHOST, 0))?;
      member_addr_li.push(listener.local_addr()?.to_string());
      follower_listener_li.push(listener);
    }
    let follower_cnt = Rc::new(Cell::new(0_u32));
    let mut follower_task_li = Vec::new();
    for listener in follower_listener_li {
      follower_task_li.push(spawn_follower(listener, Rc::clone(&follower_cnt))?);
    }
    let leader_cnt = Rc::new(Cell::new(0_u32));
    let (leader_stop, leader_task) = spawn_leader(
      leader_listener,
      LeaderSpec {
        member_addr_li,
        service_mode: ServiceMode::PdSvcMode,
        tso_url_li: Vec::new(),
        region_id: 9,
        bucket: true,
      },
      Rc::clone(&leader_cnt),
    )?;
    let pd = PdClient::connect(&leader_addr, H2Cfg::default()).await?;
    for _ in 0..5 {
      let resp = pd.query_region(request(b"key")).await?;
      assert_eq!(resp.key_id_map, vec![9]);
      assert!(
        resp
          .regions_by_id
          .get(&9)
          .and_then(|entry| entry.bucket.as_ref())
          .is_some(),
        "QueryRegion must preserve returned buckets"
      );
    }
    assert_eq!(leader_cnt.get(), 5);
    assert_eq!(
      follower_cnt.get(),
      0,
      "single-node PD mode must never poll follower members"
    );
    for (stop, task) in follower_task_li {
      finish_task(stop, task).await?;
    }
    finish_task(leader_stop, leader_task).await?;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}

#[test]
fn api_service_router_endpoint_cools_after_failure() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let bad_listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let bad_addr = bad_listener.local_addr()?.to_string();
    let good_listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let good_addr = good_listener.local_addr()?.to_string();
    let bad_cnt = Rc::new(Cell::new(0_u32));
    let good_cnt = Rc::new(Cell::new(0_u32));
    let (bad_stop, bad_task) = spawn_router(
      bad_listener,
      Rc::clone(&bad_cnt),
      10,
      true,
    )?;
    let (good_stop, good_task) = spawn_router(
      good_listener,
      Rc::clone(&good_cnt),
      11,
      false,
    )?;
    let (channel, boot_stop, boot_task) = support::bootstrap_channel().await?;
    let pd = PdClient::with_router_pool_for_test(
      channel,
      9,
      "127.0.0.1:1".to_owned(),
      vec![bad_addr, good_addr],
    )
    .await?;
    for _ in 0..4 {
      let resp = pd.query_region(request(b"key")).await?;
      assert_eq!(resp.key_id_map, vec![11]);
    }
    assert_eq!(bad_cnt.get(), 1, "the failed router must stay cooled down");
    assert_eq!(good_cnt.get(), 4, "healthy router must serve every query");
    finish_task(bad_stop, bad_task).await?;
    finish_task(good_stop, good_task).await?;
    finish_task(boot_stop, boot_task).await?;
    Ok::<(), Box<dyn Error>>(())
  })?;
  Ok(())
}
