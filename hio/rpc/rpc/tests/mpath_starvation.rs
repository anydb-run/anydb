//! Regression tests for CPU-contention path starvation, sub-microsecond RTT
//! telemetry clamping, and `try_hedged_round` `cold_probes` accounting.

use std::{
  cell::Cell,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use hio_exec::{Executor, sleep};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_quic_core::{
  frame::AckRange,
  packet::SPACE_DATA,
  recovery::{CcMode, PathTelemetry, Recovery, SentPacket},
};
use hio_rpc::{
  CallOpts, CallPlan, EcfBlestPathSelector, MsgKind, MultiPathCfg, MultiPathRpcClient, PathId,
  PathMeta, PathSelector, PathSlotView, PathState, Plane, PlaneMask, RpcConn, RpcErr, RpcFrame,
  RpcResult, RpcStream, SchedMode, encode_msg,
};
use hio_trait::DriverCfg;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

const SVC: u32 = 88;
const M_ECHO: u32 = 1;

#[derive(Debug, PartialEq, icode::Encode, icode::Decode)]
struct EchoReq {
  seq: u32,
  data: Vec<u8>,
}

fn run<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  Executor::new(driver).block_on(fut)
}

fn addr(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

fn ok_frame(seq: u32, data: Vec<u8>) -> Vec<u8> {
  let payload = encode_msg(&EchoReq { seq, data }).expect("encode payload");
  RpcFrame::new(MsgKind::RespOk, SVC, M_ECHO, payload)
    .encode()
    .expect("encode frame")
}

#[derive(Clone)]
struct MockConn {
  peer: SocketAddr,
  telem: PathTelemetry,
  delay: Duration,
  fail_open: Rc<Cell<bool>>,
  calls: Rc<Cell<u32>>,
  resp: Vec<u8>,
}

struct MockStream {
  delay: Duration,
  bytes: Vec<u8>,
  pos: usize,
}

impl RpcStream for MockStream {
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
    if !self.delay.is_zero() {
      sleep(self.delay).await;
    }
    let n = self.bytes.len().saturating_sub(self.pos).min(dst.len());
    dst[..n].copy_from_slice(&self.bytes[self.pos..self.pos + n]);
    self.pos += n;
    Ok(n)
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

impl RpcConn for MockConn {
  type Stream = MockStream;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    self.calls.set(self.calls.get() + 1);
    if self.fail_open.get() {
      return Err(RpcErr::Transport("injected path fault".into()));
    }
    Ok(MockStream {
      delay: self.delay,
      bytes: self.resp.clone(),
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

fn slot_view(index: usize, port: u16, weight: u16, srtt_us: u32) -> PathSlotView {
  PathSlotView {
    id: PathId::from_raw(index as u64 + 1),
    index,
    meta: PathMeta::new(addr(port))
      .with_planes(PlaneMask::BULK)
      .with_nic_group(index as u8)
      .with_weight(weight),
    state: PathState::ActiveFresh,
    telemetry: PathTelemetry {
      srtt_us,
      min_rtt_us: srtt_us,
      bw_bps: 1_000_000_000,
      cwnd_avail: 256 * 1024,
      inflight_byte: 0,
      loss_ppm: 0,
    },
    inflight_rpcs: 0,
    queued_bytes: 0,
    cold_probes: 1,
    last_sample_age_ms: 0,
  }
}

#[test]
fn sub_microsecond_rtt_sample_never_reports_zero_telemetry() {
  let t0 = Instant::now();
  let mut rec = Recovery::new_with_mode(t0, Duration::from_millis(5), CcMode::IntraDcCubic);
  rec.confirm_handshake();

  // Before any RTT sample, telemetry reports 0 so the selector detects an unprobed path.
  let unprobed = rec.telemetry();
  assert_eq!(unprobed.srtt_us, 0);
  assert_eq!(unprobed.min_rtt_us, 0);

  // A sub-microsecond loopback ACK sample must clamp to >= 1us instead of truncating to 0.
  rec.on_sent(
    t0,
    SPACE_DATA,
    SentPacket {
      pn: 0,
      time: t0,
      size: 512,
      ack_eliciting: true,
      in_flight: true,
      frame_li: vec![],
    },
  );
  rec.on_ack(
    t0 + Duration::from_nanos(400),
    SPACE_DATA,
    &[AckRange {
      smallest: 0,
      largest: 0,
    }],
    Duration::ZERO,
  );

  let sampled = rec.telemetry();
  assert_eq!(sampled.srtt_us, 1);
  assert_eq!(sampled.min_rtt_us, 1);

  // Feeding that telemetry into BandwidthWeighted must stay comparable with a 200us sibling.
  let mut sel = EcfBlestPathSelector::new();
  let cands = [
    PathSlotView {
      telemetry: sampled,
      ..slot_view(0, 9000, u16::MAX, 1)
    },
    slot_view(1, 9001, 1, 200),
  ];
  let mut picks = [0_u32; 2];
  for _ in 0..8 {
    let idx = sel
      .select(&cands, SchedMode::BandwidthWeighted, 4096, true)
      .unwrap();
    picks[idx] += 1;
  }
  assert_eq!(picks[0], 8);
}

#[test]
fn ordered_bulk_blest_protects_fresh_heterogeneous_paths_and_refreshes_stale() {
  // Fresh 40ms cross-region path (weight = 200) vs 1us local path (weight = 50):
  // ordered_bulk=true must keep all 16 calls on the local path even with default interval=16.
  let wan_cands = [slot_view(0, 9010, 200, 40_000), slot_view(1, 9011, 50, 1)];
  let mut wan_sel = EcfBlestPathSelector::new();
  for _ in 0..16 {
    let idx = wan_sel
      .select(&wan_cands, SchedMode::BandwidthWeighted, 4096, true)
      .unwrap();
    assert_eq!(
      idx, 1,
      "BLEST must protect ordered_bulk from fresh 40ms WAN HoL"
    );
  }

  // Fresh high-weight (u16::MAX) 20ms path vs 200us path also stays on fast path for ordered_bulk.
  let fresh_cands = [
    slot_view(0, 9012, u16::MAX, 20_000),
    slot_view(1, 9013, 1, 200),
  ];
  let mut fresh_sel = EcfBlestPathSelector::new();
  for _ in 0..16 {
    let idx = fresh_sel
      .select(&fresh_cands, SchedMode::BandwidthWeighted, 4096, true)
      .unwrap();
    assert_eq!(idx, 1);
  }

  // Once a jittered path genuinely ages past fresh_ttl (500ms), periodic probing refreshes it.
  let aged_cands = [
    PathSlotView {
      last_sample_age_ms: 500,
      ..slot_view(0, 9014, 200, 20_000)
    },
    slot_view(1, 9015, 200, 200),
  ];
  let mut aged_sel = EcfBlestPathSelector::new();
  let mut aged_picks = [0_u32; 2];
  for _ in 0..16 {
    let idx = aged_sel
      .select(&aged_cands, SchedMode::BandwidthWeighted, 4096, true)
      .unwrap();
    aged_picks[idx] += 1;
  }
  assert!(
    aged_picks[0] >= 1 && aged_picks[1] >= 1,
    "aged path must refresh periodically: {aged_picks:?}"
  );

  // Unordered bulk (!ordered_bulk) has no HoL risk: idle higher-weight path gets bounded turns
  // only when `fast` is also idle.
  let mut unordered_sel = EcfBlestPathSelector::new();
  let mut unordered_picks = [0_u32; 2];
  for _ in 0..8 {
    let idx = unordered_sel
      .select(&fresh_cands, SchedMode::BandwidthWeighted, 4096, false)
      .unwrap();
    unordered_picks[idx] += 1;
  }
  assert!(
    unordered_picks[0] >= 2,
    "unordered idle higher-weight path must get bounded turns: {unordered_picks:?}"
  );

  let busy_fast_cands = [
    slot_view(0, 9016, u16::MAX, 20_000),
    PathSlotView {
      inflight_rpcs: 1,
      ..slot_view(1, 9017, 1, 200)
    },
  ];
  let mut busy_sel = EcfBlestPathSelector::new();
  for _ in 0..8 {
    let idx = busy_sel
      .select(&busy_fast_cands, SchedMode::BandwidthWeighted, 4096, false)
      .unwrap();
    assert_eq!(
      idx, 1,
      "active fast path must not trigger high_weight_probe"
    );
  }
}

#[test]
fn sub_microsecond_high_weight_faulty_slot_trips_circuit_within_8_bulk_calls() {
  run(async {
    let t0 = Instant::now();
    let mut rec_a = Recovery::new_with_mode(t0, Duration::from_millis(5), CcMode::IntraDcCubic);
    rec_a.confirm_handshake();
    rec_a.on_sent(
      t0,
      SPACE_DATA,
      SentPacket {
        pn: 0,
        time: t0,
        size: 512,
        ack_eliciting: true,
        in_flight: true,
        frame_li: vec![],
      },
    );
    rec_a.on_ack(
      t0 + Duration::from_nanos(400),
      SPACE_DATA,
      &[AckRange {
        smallest: 0,
        largest: 0,
      }],
      Duration::ZERO,
    );
    let telem_a = rec_a.telemetry();
    assert_eq!(telem_a.srtt_us, 1);

    let mp = MultiPathRpcClient::with_default();
    let fail_a = Rc::new(Cell::new(false));
    let calls_a = Rc::new(Cell::new(0));
    let calls_b = Rc::new(Cell::new(0));
    let resp = ok_frame(1, vec![7_u8; 32]);

    let conn_a = MockConn {
      peer: addr(9020),
      telem: telem_a,
      delay: Duration::ZERO,
      fail_open: Rc::clone(&fail_a),
      calls: Rc::clone(&calls_a),
      resp: resp.clone(),
    };
    let conn_b = MockConn {
      peer: addr(9021),
      telem: PathTelemetry {
        srtt_us: 200,
        min_rtt_us: 200,
        bw_bps: 100_000_000,
        cwnd_avail: 65_536,
        inflight_byte: 0,
        loss_ppm: 0,
      },
      delay: Duration::ZERO,
      fail_open: Rc::new(Cell::new(false)),
      calls: Rc::clone(&calls_b),
      resp,
    };

    mp.add_path(
      PathMeta::new(conn_a.peer)
        .with_planes(PlaneMask::BULK)
        .with_nic_group(0)
        .with_weight(u16::MAX),
      conn_a,
    )
    .unwrap();
    mp.add_path(
      PathMeta::new(conn_b.peer)
        .with_planes(PlaneMask::BULK)
        .with_nic_group(1)
        .with_weight(1),
      conn_b,
    )
    .unwrap();

    // Simulate warmup put + hedged get, then inject fault on slot A.
    let req = EchoReq {
      seq: 1,
      data: vec![7_u8; 32],
    };
    let _: EchoReq = mp
      .unary(
        Plane::Bulk,
        SVC,
        M_ECHO,
        &req,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    let _: EchoReq = mp
      .unary_with_plan(
        CallPlan::new(Plane::Bulk).with_mode(SchedMode::Hedged),
        SVC,
        M_ECHO,
        &req,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();

    fail_a.set(true);
    let mut tripped = false;
    for _ in 0..8_u32 {
      let _: EchoReq = mp
        .unary(
          Plane::Bulk,
          SVC,
          M_ECHO,
          &req,
          CallOpts::default().with_timeout(Duration::from_secs(1)),
        )
        .await
        .unwrap();
      tripped = mp
        .slot_views(Plane::Bulk)
        .into_iter()
        .any(|v| v.meta.addr == addr(9020) && v.state == PathState::CircuitOpen);
      if tripped {
        break;
      }
    }
    assert!(
      tripped,
      "high-weight ActiveFresh slot A must trip CircuitOpen within 8 bulk calls (calls_a={}, calls_b={})",
      calls_a.get(),
      calls_b.get()
    );
  });
}

#[test]
fn try_hedged_round_updates_cold_probes_only_for_dispatched_standby_slots() {
  run(async {
    let resp = ok_frame(9, vec![3_u8; 16]);
    let req = EchoReq {
      seq: 9,
      data: vec![3_u8; 16],
    };

    // Case A: fast Standby primary wins before hedge_delay -> primary cold_probes == 1, hedge == 0.
    let cfg_fast = MultiPathCfg {
      hedge_delay: Duration::from_millis(50),
      ..MultiPathCfg::default()
    };
    let mp_fast = MultiPathRpcClient::new(cfg_fast, EcfBlestPathSelector::new());
    let p_fast = MockConn {
      peer: addr(9030),
      telem: PathTelemetry::default(),
      delay: Duration::ZERO,
      fail_open: Rc::new(Cell::new(false)),
      calls: Rc::new(Cell::new(0)),
      resp: resp.clone(),
    };
    let h_fast = MockConn {
      peer: addr(9031),
      telem: PathTelemetry::default(),
      delay: Duration::ZERO,
      fail_open: Rc::new(Cell::new(false)),
      calls: Rc::new(Cell::new(0)),
      resp: resp.clone(),
    };
    mp_fast
      .add_path(
        PathMeta::new(p_fast.peer)
          .with_planes(PlaneMask::DATA)
          .with_nic_group(1),
        p_fast,
      )
      .unwrap();
    mp_fast
      .add_path(
        PathMeta::new(h_fast.peer)
          .with_planes(PlaneMask::DATA)
          .with_nic_group(2),
        h_fast,
      )
      .unwrap();
    let _: EchoReq = mp_fast
      .unary_with_plan(
        CallPlan::new(Plane::Data).with_mode(SchedMode::Hedged),
        SVC,
        M_ECHO,
        &req,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    let views = mp_fast.slot_views(Plane::Data);
    assert_eq!(views[0].cold_probes, 1);
    assert_eq!(views[1].cold_probes, 0);

    // Case B: slow Standby primary triggers hedge_delay -> both Standby slots record cold_probes == 1.
    let cfg_slow = MultiPathCfg {
      hedge_delay: Duration::from_millis(2),
      ..MultiPathCfg::default()
    };
    let mp_slow = MultiPathRpcClient::new(cfg_slow, EcfBlestPathSelector::new());
    let p_slow = MockConn {
      peer: addr(9032),
      telem: PathTelemetry::default(),
      delay: Duration::from_millis(40),
      fail_open: Rc::new(Cell::new(false)),
      calls: Rc::new(Cell::new(0)),
      resp: resp.clone(),
    };
    let h_slow = MockConn {
      peer: addr(9033),
      telem: PathTelemetry::default(),
      delay: Duration::ZERO,
      fail_open: Rc::new(Cell::new(false)),
      calls: Rc::new(Cell::new(0)),
      resp: resp.clone(),
    };
    mp_slow
      .add_path(
        PathMeta::new(p_slow.peer)
          .with_planes(PlaneMask::DATA)
          .with_nic_group(1),
        p_slow,
      )
      .unwrap();
    mp_slow
      .add_path(
        PathMeta::new(h_slow.peer)
          .with_planes(PlaneMask::DATA)
          .with_nic_group(2),
        h_slow,
      )
      .unwrap();
    let _: EchoReq = mp_slow
      .unary_with_plan(
        CallPlan::new(Plane::Data).with_mode(SchedMode::Hedged),
        SVC,
        M_ECHO,
        &req,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    let views = mp_slow.slot_views(Plane::Data);
    assert_eq!(views[0].cold_probes, 1);
    assert_eq!(views[1].cold_probes, 1);

    // Case C: single Standby slot (hedge skipped) increments cold_probes exactly once via fallback.
    let mp_single = MultiPathRpcClient::new(cfg_slow, EcfBlestPathSelector::new());
    let single = MockConn {
      peer: addr(9034),
      telem: PathTelemetry::default(),
      delay: Duration::ZERO,
      fail_open: Rc::new(Cell::new(false)),
      calls: Rc::new(Cell::new(0)),
      resp,
    };
    mp_single
      .add_path(
        PathMeta::new(single.peer)
          .with_planes(PlaneMask::DATA)
          .with_nic_group(1),
        single,
      )
      .unwrap();
    let _: EchoReq = mp_single
      .unary_with_plan(
        CallPlan::new(Plane::Data).with_mode(SchedMode::Hedged),
        SVC,
        M_ECHO,
        &req,
        CallOpts::default().with_timeout(Duration::from_secs(1)),
      )
      .await
      .unwrap();
    let views = mp_single.slot_views(Plane::Data);
    assert_eq!(views[0].cold_probes, 1);
  });
}
