//! LA5_22 regression tests: in-flight calls settle by connection generation across
//! hot path updates (slot deletion, reordering, and same-address re-dial).

use hio_rpc::{AbortSource, encode_msg};

use super::*;

#[derive(Clone)]
enum GateOutcome {
  Ok(Vec<u8>),
  Err(RpcErr),
}

struct GateState {
  calls: Cell<u32>,
  released: Cell<bool>,
  outcome: RefCell<GateOutcome>,
}

/// Connection whose streams block until the test releases them, then either
/// answer with a pre-encoded frame or fail with a fixed error.
#[derive(Clone)]
struct GatedConn {
  peer: SocketAddr,
  telem: PathTelemetry,
  state: Rc<GateState>,
}

impl GatedConn {
  fn calls(&self) -> u32 {
    self.state.calls.get()
  }

  fn set_ok(&self, response: Vec<u8>) {
    self.state.outcome.replace(GateOutcome::Ok(response));
  }

  fn set_err(&self, err: RpcErr) {
    self.state.outcome.replace(GateOutcome::Err(err));
  }

  fn release(&self) {
    self.state.released.set(true);
  }
}

struct GatedStream {
  state: Rc<GateState>,
  outcome: GateOutcome,
  pos: usize,
}

impl RpcStream for GatedStream {
  fn id(&self) -> u64 {
    1
  }

  async fn send_pair(&mut self, _head: &[u8], _body: &[u8], _finish: bool) -> RpcResult<()> {
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    while !self.state.released.get() {
      sleep(Duration::from_millis(1)).await;
    }
    match &self.outcome {
      GateOutcome::Err(err) => Err(err.clone()),
      GateOutcome::Ok(bytes) => {
        let n = bytes.len().saturating_sub(self.pos).min(dst.len());
        dst[..n].copy_from_slice(&bytes[self.pos..self.pos + n]);
        self.pos += n;
        Ok(n)
      }
    }
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    let mut buf = vec![0_u8; len];
    let mut filled = 0;
    while filled < len {
      let n = self.recv_chunk_into(&mut buf[filled..]).await?;
      if n == 0 {
        return Err(RpcErr::Closed);
      }
      filled += n;
    }
    Ok(buf)
  }
}

impl RpcConn for GatedConn {
  type Stream = GatedStream;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    self.state.calls.set(self.state.calls.get() + 1);
    Ok(GatedStream {
      state: Rc::clone(&self.state),
      outcome: self.state.outcome.borrow().clone(),
      pos: 0,
    })
  }

  fn is_peer_draining(&self) -> bool {
    false
  }

  fn is_closed(&self) -> bool {
    false
  }

  fn peer_addr(&self) -> SocketAddr {
    self.peer
  }

  fn telemetry(&self) -> PathTelemetry {
    self.telem
  }
}

fn gated_path(port: u16, srtt_us: u32, nic_group: u8) -> (GatedConn, PathMeta) {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let conn = GatedConn {
    peer: addr,
    telem: PathTelemetry {
      srtt_us,
      min_rtt_us: srtt_us,
      bw_bps: 1_000_000_000,
      cwnd_avail: 65_536,
      inflight_byte: 0,
      loss_ppm: 0,
    },
    state: Rc::new(GateState {
      calls: Cell::new(0),
      released: Cell::new(false),
      outcome: RefCell::new(GateOutcome::Ok(Vec::new())),
    }),
  };
  let meta = PathMeta::new(addr)
    .with_planes(PlaneMask::DATA)
    .with_nic_group(nic_group);
  (conn, meta)
}

fn echo_ok_frame(seq: u32, data: Vec<u8>) -> Vec<u8> {
  let payload = encode_msg(&EchoReq { seq, data }).expect("encode echo payload");
  RpcFrame::new(MsgKind::RespOk, SVC, M_ECHO, payload)
    .encode()
    .expect("encode rpc frame")
}

fn encoded_len(seq: u32, data_len: usize) -> u64 {
  encode_msg(&EchoReq {
    seq,
    data: vec![0_u8; data_len],
  })
  .expect("encode echo request")
  .len() as u64
}

async fn wait_for(cond: impl Fn() -> bool, what: &str) {
  for _ in 0..3_000 {
    if cond() {
      return;
    }
    sleep(Duration::from_millis(1)).await;
  }
  panic!("timed out waiting for {what}");
}

fn hot_update_cfg() -> MultiPathCfg {
  MultiPathCfg {
    fail_threshold: 1,
    circuit_base_backoff: Duration::from_secs(5),
    ..MultiPathCfg::default()
  }
}

fn hot_update_selector() -> EcfBlestPathSelector {
  EcfBlestPathSelector::new().with_cold_probe_interval(1_000)
}

#[test]
fn la5_22_delete_and_reorder_settle_inflight_by_generation() {
  run(async {
    // Subcase A: removing the first slot while its call is in flight must settle
    // the late failure on the removed generation and keep the shifted slot intact.
    let mp = Rc::new(MultiPathRpcClient::new(
      hot_update_cfg(),
      hot_update_selector(),
    ));
    let (a, meta_a) = gated_path(9500, 1_000, 1);
    let (b, meta_b) = gated_path(9501, 5_000, 2);
    mp.add_path(meta_a, a.clone()).unwrap();
    mp.add_path(meta_b, b.clone()).unwrap();
    a.set_err(RpcErr::Closed);
    b.set_ok(echo_ok_frame(7, vec![8_u8; 32]));
    let payload_len = encoded_len(7, 32);
    let mp1 = Rc::clone(&mp);
    let call = spawn_local(async move {
      mp1
        .unary_with_plan::<EchoReq, EchoReq>(
          CallPlan::new(Plane::Data).with_mode(SchedMode::LowestRtt),
          SVC,
          M_ECHO,
          &EchoReq {
            seq: 7,
            data: vec![8_u8; 32],
          },
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
    });
    wait_for(|| a.calls() == 1, "call pinned to path a").await;
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views.len(), 2);
    assert_eq!(views[0].inflight_rpcs, 1);
    assert_eq!(views[0].queued_bytes, payload_len);

    assert!(mp.remove_path(meta_a.addr));
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].meta.addr, meta_b.addr);
    assert_eq!(views[0].inflight_rpcs, 0);
    assert_eq!(views[0].queued_bytes, 0);

    a.release();
    wait_for(|| b.calls() == 1, "failover to path b after removal").await;
    let views = mp.slot_views(Plane::Data);
    assert_ne!(
      views[0].state,
      PathState::CircuitOpen,
      "removed path failure must not trip the shifted path"
    );
    assert_eq!(views[0].inflight_rpcs, 1);
    assert_eq!(views[0].queued_bytes, payload_len);

    b.release();
    let resp = call.await.unwrap().expect("call must succeed on path b");
    assert_eq!(resp.seq, 7);
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views[0].inflight_rpcs, 0);
    assert_eq!(views[0].queued_bytes, 0);

    // Subcase B: reordering healthy slots keeps generation identities and settles
    // the late failure on path a instead of the path now occupying position zero.
    let mp = Rc::new(MultiPathRpcClient::new(
      hot_update_cfg(),
      hot_update_selector(),
    ));
    let (a, meta_a) = gated_path(9510, 1_000, 1);
    let (b, meta_b) = gated_path(9511, 5_000, 2);
    mp.add_path(meta_a, a.clone()).unwrap();
    mp.add_path(meta_b, b.clone()).unwrap();
    a.set_err(RpcErr::Closed);
    b.set_ok(echo_ok_frame(9, vec![4_u8; 16]));
    let payload_len = encoded_len(9, 16);
    let mp2 = Rc::clone(&mp);
    let call = spawn_local(async move {
      mp2
        .unary_with_plan::<EchoReq, EchoReq>(
          CallPlan::new(Plane::Data).with_mode(SchedMode::LowestRtt),
          SVC,
          M_ECHO,
          &EchoReq {
            seq: 9,
            data: vec![4_u8; 16],
          },
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
    });
    wait_for(|| a.calls() == 1, "call pinned to path a before reorder").await;
    let before = mp.slot_views(Plane::Data);
    let id_a = before[0].id;
    let id_b = before[1].id;
    mp.sync_paths(&[meta_b, meta_a], |_| {
      unreachable!("healthy slots must be reused across reorder")
    })
    .unwrap();
    let after = mp.slot_views(Plane::Data);
    assert_eq!(after.len(), 2);
    assert_eq!(after[0].id, id_b);
    assert_eq!(after[1].id, id_a);
    assert_eq!(after[0].meta.addr, meta_b.addr);
    assert_eq!(after[1].meta.addr, meta_a.addr);
    assert_eq!(after[1].inflight_rpcs, 1);
    assert_eq!(after[1].queued_bytes, payload_len);

    a.release();
    wait_for(|| b.calls() == 1, "failover to path b after reorder").await;
    let views = mp.slot_views(Plane::Data);
    assert_ne!(
      views[0].state,
      PathState::CircuitOpen,
      "reordered path b must not be tripped by path a failure"
    );
    assert_eq!(views[0].inflight_rpcs, 1);
    assert_eq!(views[0].queued_bytes, payload_len);
    assert_eq!(views[1].inflight_rpcs, 0);
    assert_eq!(views[1].queued_bytes, 0);
    assert_eq!(
      views[1].state,
      PathState::CircuitOpen,
      "path a must keep its own breaker state after the reorder"
    );

    b.release();
    let resp = call.await.unwrap().expect("call must succeed on path b");
    assert_eq!(resp.seq, 9);
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views[0].inflight_rpcs, 0);
    assert_eq!(views[0].queued_bytes, 0);
    assert_eq!(views[1].state, PathState::CircuitOpen);
  });
}

#[test]
fn la5_22_cancel_after_delete_keeps_other_path_inflight_accurate() {
  run(async {
    let mp = Rc::new(MultiPathRpcClient::new(
      hot_update_cfg(),
      hot_update_selector(),
    ));
    // Equal RTT so the first call lands on the first slot and the second call,
    // seeing one in-flight RPC on it, moves to the sibling path.
    let (a, meta_a) = gated_path(9520, 1_000, 1);
    let (b, meta_b) = gated_path(9521, 1_000, 2);
    mp.add_path(meta_a, a.clone()).unwrap();
    mp.add_path(meta_b, b.clone()).unwrap();
    a.set_err(RpcErr::Closed);
    b.set_ok(echo_ok_frame(12, vec![6_u8; 24]));
    let len_a = encoded_len(11, 16);
    let len_b = encoded_len(12, 24);

    let cancel_src = AbortSource::new();
    let opts_a = CallOpts::default()
      .with_timeout(Duration::from_secs(5))
      .with_cancel(cancel_src.token());
    let mp1 = Rc::clone(&mp);
    let call_a = spawn_local(async move {
      mp1
        .unary_with_plan::<EchoReq, EchoReq>(
          CallPlan::new(Plane::Data).with_mode(SchedMode::LowestRtt),
          SVC,
          M_ECHO,
          &EchoReq {
            seq: 11,
            data: vec![5_u8; 16],
          },
          opts_a,
        )
        .await
    });
    wait_for(|| a.calls() == 1, "first call pinned to path a").await;

    let mp2 = Rc::clone(&mp);
    let call_b = spawn_local(async move {
      mp2
        .unary_with_plan::<EchoReq, EchoReq>(
          CallPlan::new(Plane::Data).with_mode(SchedMode::LowestRtt),
          SVC,
          M_ECHO,
          &EchoReq {
            seq: 12,
            data: vec![6_u8; 24],
          },
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
    });
    wait_for(|| b.calls() == 1, "second call lands on path b").await;
    let views = mp.slot_views(Plane::Data);
    let id_b = views[1].id;
    assert_eq!(views[0].inflight_rpcs, 1);
    assert_eq!(views[0].queued_bytes, len_a);
    assert_eq!(views[1].inflight_rpcs, 1);
    assert_eq!(views[1].queued_bytes, len_b);

    assert!(mp.remove_path(meta_a.addr));
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views.len(), 1);
    assert_eq!(views[0].id, id_b);
    assert_eq!(views[0].inflight_rpcs, 1);
    assert_eq!(views[0].queued_bytes, len_b);

    cancel_src.abort();
    assert_eq!(call_a.await.unwrap(), Err(RpcErr::Canceled));
    let views = mp.slot_views(Plane::Data);
    assert_eq!(
      views[0].inflight_rpcs, 1,
      "cancelled path a must not settle path b accounting"
    );
    assert_eq!(views[0].queued_bytes, len_b);

    b.release();
    let resp = call_b.await.unwrap().expect("second call must succeed");
    assert_eq!(resp.seq, 12);
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views[0].inflight_rpcs, 0);
    assert_eq!(views[0].queued_bytes, 0);
  });
}

#[test]
fn la5_22_same_addr_redial_trips_only_old_generation_and_tries_each_once() {
  run(async {
    let cfg = MultiPathCfg {
      fail_threshold: 2,
      circuit_base_backoff: Duration::from_secs(5),
      ..MultiPathCfg::default()
    };
    let mp = Rc::new(MultiPathRpcClient::new(cfg, hot_update_selector()));
    let (a, meta_a) = gated_path(9530, 1_000, 1);
    let (b, meta_b) = gated_path(9531, 5_000, 2);
    let (d, meta_d) = gated_path(9532, 9_000, 3);
    mp.add_path(meta_a, a.clone()).unwrap();
    mp.add_path(meta_b, b.clone()).unwrap();
    mp.add_path(meta_d, d.clone()).unwrap();
    a.set_err(RpcErr::Closed);
    b.set_ok(echo_ok_frame(21, vec![1_u8; 24]));
    let payload_len = encoded_len(20, 24);
    let mp1 = Rc::clone(&mp);
    let call = spawn_local(async move {
      mp1
        .unary_with_plan::<EchoReq, EchoReq>(
          CallPlan::new(Plane::Data).with_mode(SchedMode::LowestRtt),
          SVC,
          M_ECHO,
          &EchoReq {
            seq: 20,
            data: vec![2_u8; 24],
          },
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
    });
    wait_for(|| a.calls() == 1, "call pinned to path a").await;
    let views = mp.slot_views(Plane::Data);
    let old_id_a = views[0].id;
    let id_b = views[1].id;
    let id_d = views[2].id;

    // Re-dialing the same address allocates a fresh generation in the same position.
    let (c, meta_c) = gated_path(9530, 1_500, 1);
    assert_eq!(meta_c.addr, meta_a.addr);
    c.set_err(RpcErr::Overloaded);
    mp.add_path(meta_c, c.clone()).unwrap();
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views.len(), 3);
    assert_ne!(
      views[0].id, old_id_a,
      "same-address re-dial must allocate a new generation"
    );
    assert_eq!(views[1].id, id_b);
    assert_eq!(views[2].id, id_d);
    assert_eq!(views[0].inflight_rpcs, 0);
    assert_eq!(views[0].queued_bytes, 0);

    a.release();
    wait_for(|| c.calls() == 1, "new generation tried once within budget").await;
    let views = mp.slot_views(Plane::Data);
    assert_ne!(
      views[0].state,
      PathState::CircuitOpen,
      "old generation failure must not trip the new connection"
    );
    assert_eq!(views[0].inflight_rpcs, 1);
    assert_eq!(views[0].queued_bytes, payload_len);
    assert_eq!(views[1].inflight_rpcs, 0);
    assert_eq!(views[2].inflight_rpcs, 0);

    c.release();
    wait_for(|| b.calls() == 1, "remaining budget reaches path b").await;
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views[0].inflight_rpcs, 0);
    assert_eq!(views[0].queued_bytes, 0);
    assert_eq!(views[1].inflight_rpcs, 1);
    assert_eq!(views[1].queued_bytes, payload_len);
    assert_ne!(views[1].state, PathState::CircuitOpen);
    assert_eq!(d.calls(), 0);

    b.release();
    let resp = call.await.unwrap().expect("call must fall over to path b");
    assert_eq!(resp.seq, 21);
    assert_eq!(a.calls(), 1);
    assert_eq!(c.calls(), 1);
    assert_eq!(b.calls(), 1);
    assert_eq!(d.calls(), 0);
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views[1].inflight_rpcs, 0);
    assert_eq!(views[1].queued_bytes, 0);
  });
}

#[test]
fn la5_22_hedged_round_settles_primary_and_hedge_by_generation() {
  run(async {
    let cfg = MultiPathCfg {
      fail_threshold: 1,
      hedge_delay: Duration::from_millis(5),
      circuit_base_backoff: Duration::from_secs(5),
      ..MultiPathCfg::default()
    };
    let mp = Rc::new(MultiPathRpcClient::new(cfg, hot_update_selector()));
    let (a, meta_a) = gated_path(9540, 1_000, 1);
    let (b, meta_b) = gated_path(9541, 5_000, 2);
    mp.add_path(meta_a, a.clone()).unwrap();
    mp.add_path(meta_b, b.clone()).unwrap();
    a.set_err(RpcErr::Closed);
    b.set_ok(echo_ok_frame(31, vec![3_u8; 16]));
    let payload_len = encoded_len(30, 16);
    let mp1 = Rc::clone(&mp);
    let call = spawn_local(async move {
      mp1
        .unary_with_plan::<EchoReq, EchoReq>(
          CallPlan::new(Plane::Data).with_mode(SchedMode::Hedged),
          SVC,
          M_ECHO,
          &EchoReq {
            seq: 30,
            data: vec![3_u8; 16],
          },
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
    });
    wait_for(
      || a.calls() == 1 && b.calls() == 1,
      "hedged primary and secondary in flight",
    )
    .await;
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views[0].inflight_rpcs, 1);
    assert_eq!(views[0].queued_bytes, payload_len);
    assert_eq!(views[1].inflight_rpcs, 1);
    assert_eq!(views[1].queued_bytes, payload_len);

    assert!(mp.remove_path(meta_a.addr));
    a.release();
    sleep(Duration::from_millis(20)).await;
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views.len(), 1);
    assert_eq!(
      views[0].inflight_rpcs, 1,
      "hedged secondary must stay in flight after the primary is removed"
    );
    assert_eq!(views[0].queued_bytes, payload_len);

    b.release();
    let resp = call.await.unwrap().expect("hedged secondary must win");
    assert_eq!(resp.seq, 31);
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views[0].inflight_rpcs, 0);
    assert_eq!(views[0].queued_bytes, 0);
  });
}

#[test]
fn gv5_23_hedged_and_fallback_share_large_payload_without_cloning() {
  run(async {
    let cfg = MultiPathCfg {
      fail_threshold: 1,
      hedge_delay: Duration::from_millis(5),
      circuit_base_backoff: Duration::from_secs(5),
      ..MultiPathCfg::default()
    };
    let mp = Rc::new(MultiPathRpcClient::new(cfg, hot_update_selector()));
    let (a, meta_a) = gated_path(9550, 1_000, 1);
    let (b, meta_b) = gated_path(9551, 5_000, 2);
    let (c, meta_c) = gated_path(9552, 10_000, 3);
    mp.add_path(meta_a, a.clone()).unwrap();
    mp.add_path(meta_b, b.clone()).unwrap();
    mp.add_path(meta_c, c.clone()).unwrap();
    a.set_err(RpcErr::Closed);
    b.set_err(RpcErr::Closed);
    c.set_ok(echo_ok_frame(41, vec![7_u8; 64]));

    let large = vec![9_u8; 256 * 1024];
    let payload_len = encoded_len(40, large.len());
    let mp1 = Rc::clone(&mp);
    let call = spawn_local(async move {
      mp1
        .unary_with_plan::<EchoReq, EchoReq>(
          CallPlan::new(Plane::Data).with_mode(SchedMode::Hedged),
          SVC,
          M_ECHO,
          &EchoReq {
            seq: 40,
            data: large,
          },
          CallOpts::default().with_timeout(Duration::from_secs(5)),
        )
        .await
    });

    wait_for(
      || a.calls() == 1 && b.calls() == 1,
      "hedged primary and secondary share one payload",
    )
    .await;
    let views = mp.slot_views(Plane::Data);
    assert_eq!(views[0].queued_bytes, payload_len);
    assert_eq!(views[1].queued_bytes, payload_len);

    a.release();
    b.release();
    wait_for(
      || c.calls() == 1,
      "fallback path retries with shared payload",
    )
    .await;
    c.release();

    let resp = call.await.unwrap().expect("fallback path wins");
    assert_eq!(resp.seq, 41);
    assert_eq!(a.calls(), 1);
    assert_eq!(b.calls(), 1);
    assert_eq!(c.calls(), 1);
  });
}
