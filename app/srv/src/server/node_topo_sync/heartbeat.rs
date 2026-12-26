//! Stack-allocated static-dispatch periodic topology heartbeats across witness seeds (`RV39_05`).

use core::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::Poll,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc, time::Instant};

use hio::{PlatDriver, time::timeout};
use hio_quic_plain::PlainEndpoint;
use hio_rpc::{CallOpts, RpcClient};
use ihash::HashMap;

use super::seeds::{SeedConnCache, cached_ep_for};
use crate::server::node_topo::{M_TOPO_HEARTBEAT, SVC_TOPO, WireHeartbeatReq, WireHeartbeatResp};

pub(super) const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(400);
const HEARTBEAT_RPC_TIMEOUT: Duration = Duration::from_millis(1_000);
const HEARTBEAT_FAIL_COOLDOWN: Duration = Duration::from_millis(600);

type HbOut = (SocketAddr, Option<Rc<RpcClient<PlatDriver>>>, bool);
type HbSlot = Option<(
  SocketAddr,
  Option<Rc<RpcClient<PlatDriver>>>,
  Option<Rc<PlainEndpoint<PlatDriver>>>,
)>;

async fn send_one_heartbeat(
  addr: SocketAddr,
  node_id: u64,
  inc: u64,
  cached: Option<Rc<RpcClient<PlatDriver>>>,
  ep_opt: Option<Rc<PlainEndpoint<PlatDriver>>>,
) -> HbOut {
  let rpc = match (cached, ep_opt) {
    (Some(r), _) => r,
    (None, Some(ep)) => match timeout(HEARTBEAT_RPC_TIMEOUT, ep.connect(addr)).await {
      Ok(Ok(conn)) => Rc::new(RpcClient::new(conn)),
      _ => return (addr, None, false),
    },
    (None, None) => return (addr, None, false),
  };
  let ok = matches!(
    timeout(
      HEARTBEAT_RPC_TIMEOUT,
      rpc.unary_with_opts::<WireHeartbeatReq, WireHeartbeatResp>(
        SVC_TOPO,
        M_TOPO_HEARTBEAT,
        &WireHeartbeatReq {
          node_id,
          incarnation: inc,
        },
        CallOpts::default().with_timeout(HEARTBEAT_RPC_TIMEOUT),
      )
    )
    .await,
    Ok(Ok(resp)) if resp.ok
  );
  (addr, ok.then_some(rpc), ok)
}

async fn poll_hb_quad<F: Future<Output = HbOut>>(
  mut f0: Option<Pin<&mut F>>,
  mut f1: Option<Pin<&mut F>>,
  mut f2: Option<Pin<&mut F>>,
  mut f3: Option<Pin<&mut F>>,
  out: &mut [Option<HbOut>; 4],
) {
  poll_fn(|cx| {
    let mut pending = false;
    let [o0, o1, o2, o3] = out;
    for (slot, dst) in [(&mut f0, o0), (&mut f1, o1), (&mut f2, o2), (&mut f3, o3)] {
      if let Some(fut) = slot.as_mut() {
        match fut.as_mut().poll(cx) {
          Poll::Ready(v) => {
            *dst = Some(v);
            *slot = None;
          }
          Poll::Pending => pending = true,
        }
      }
    }
    if pending {
      Poll::Pending
    } else {
      Poll::Ready(())
    }
  })
  .await;
}

fn prepare_hb_slot(cache: &mut SeedConnCache, core_idx: usize, addr: SocketAddr) -> HbSlot {
  let cached = cache
    .conn_map
    .get(&addr)
    .filter(|c| !c.is_peer_draining() && !c.is_closed())
    .cloned();
  let ep_opt = if cached.is_some() {
    None
  } else {
    cached_ep_for(core_idx, addr, &mut cache.v4_ep, &mut cache.v6_ep).ok()
  };
  Some((addr, cached, ep_opt))
}

pub(super) async fn send_heartbeats_to_seeds(
  cache: &mut SeedConnCache,
  backoff_map: &mut HashMap<SocketAddr, Instant>,
  core_idx: usize,
  seed_addr_li: &[SocketAddr],
  node_id: u64,
  inc: u64,
) {
  let now = Instant::now();
  let mut idx = 0_usize;
  while idx < seed_addr_li.len() {
    let mut batch: [HbSlot; 4] = [None, None, None, None];
    let mut count = 0_usize;
    while idx < seed_addr_li.len() && count < 4 {
      let addr = seed_addr_li[idx];
      idx += 1;
      if backoff_map.get(&addr).is_some_and(|&until| now < until) {
        continue;
      }
      batch[count] = prepare_hb_slot(cache, core_idx, addr);
      count += 1;
    }
    if count == 0 {
      continue;
    }
    let mut f0 = pin!(
      batch[0]
        .take()
        .map(|(a, c, e)| send_one_heartbeat(a, node_id, inc, c, e))
    );
    let mut f1 = pin!(
      batch[1]
        .take()
        .map(|(a, c, e)| send_one_heartbeat(a, node_id, inc, c, e))
    );
    let mut f2 = pin!(
      batch[2]
        .take()
        .map(|(a, c, e)| send_one_heartbeat(a, node_id, inc, c, e))
    );
    let mut f3 = pin!(
      batch[3]
        .take()
        .map(|(a, c, e)| send_one_heartbeat(a, node_id, inc, c, e))
    );
    let mut out = [None, None, None, None];
    poll_hb_quad(
      f0.as_mut().as_pin_mut(),
      f1.as_mut().as_pin_mut(),
      f2.as_mut().as_pin_mut(),
      f3.as_mut().as_pin_mut(),
      &mut out,
    )
    .await;
    for (addr, rpc_opt, ok) in out.into_iter().flatten() {
      if ok {
        backoff_map.remove(&addr);
        if let Some(rpc) = rpc_opt {
          cache.conn_map.insert(addr, rpc);
        }
      } else {
        cache.invalidate(addr);
        backoff_map.insert(addr, Instant::now() + HEARTBEAT_FAIL_COOLDOWN);
      }
    }
  }
}
