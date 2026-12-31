use core::time::Duration;
use std::{
  fs,
  io::ErrorKind,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream},
  thread::sleep as std_sleep,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::{EngineId, Epoch, NodeId, TenantId};
use anydb_spi_worker::{FnPath, TriggerEvent};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, ResolvedRoles, validate_node_roles},
  server::{
    kv_adapter::NodeKvBackend,
    node_topo::{
      M_SHARD_ACQUIRE, M_SHARD_DRAIN, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq,
    },
    obj_adapter::NodeObjStore,
  },
};
use anydb_worker_trigger::{KvTriggerOutbox, OutboxItem, TriggerOutbox};
use hio::current_net_core;
use hio_exec::sleep;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};
use hlc_clock::HlcTs;

use crate::{
  assembly::{b64_encode, client::Client, deploy_worker_http},
  common::{
    TestResult, free_tcp_port, http_req, join_thread, node_cfg, start_node_no_uds, test_ctx,
    test_err, test_some, try_start_node, unique_dir, with_isolated_test_env,
  },
};

fn if175_bundle_json(tenant_id: u64) -> String {
  const JS_CODE: &[u8] = b"export default {\n  async trigger(event, env) {\n    await env.ASSETS.put('evt-' + event.event_id + '.txt', event.payload);\n    return { status: 'ack' };\n  },\n};\n";
  let js_b64 = b64_encode(JS_CODE);
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":[],\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{js_b64}\"}}]}}",
    JS_CODE.len()
  )
}

fn now_unix_ms() -> u64 {
  let Ok(elapsed) = SystemTime::now().duration_since(UNIX_EPOCH) else {
    return 0;
  };
  match u64::try_from(elapsed.as_millis()) {
    Ok(ms) => ms,
    Err(_) => u64::MAX,
  }
}

fn outbox_probe_key(tid: TenantId) -> Vec<u8> {
  let mut probe = Vec::with_capacity(10);
  probe.push(b's');
  probe.push(8);
  probe.extend_from_slice(&tid.get().to_be_bytes());
  probe
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn parse_prometheus_counter(body: &str, metric: &str) -> Option<u64> {
  for line in body.lines() {
    let trimmed = line.trim();
    if trimmed.starts_with('#') || trimmed.is_empty() {
      continue;
    }
    if let Some(rest) = trimmed.strip_prefix(metric)
      && let Some(val) = rest.strip_prefix(' ')
    {
      return val.trim().parse::<u64>().ok();
    }
  }
  None
}

fn fetch_outbox_full_discovery_total(admin: SocketAddr) -> TestResult<u64> {
  let resp = test_ctx(
    http_req(
      admin,
      &format!("GET /metrics HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n"),
    ),
    "fetch /metrics",
  )?;
  assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
  let body = resp
    .split_once("\r\n\r\n")
    .map_or(resp.as_str(), |(_, b)| b);
  let Some(count) = parse_prometheus_counter(body, "anydb_worker_outbox_full_discovery_total")
  else {
    return Err(test_err(
      "metrics",
      format!("missing anydb_worker_outbox_full_discovery_total in:\n{resp}"),
    ));
  };
  Ok(count)
}

fn wait_outbox_full_discovery_growth(admin: SocketAddr, floor: u64) -> TestResult<u64> {
  for _ in 0..120 {
    let cur = fetch_outbox_full_discovery_total(admin)?;
    if cur > floor {
      return Ok(cur);
    }
    std_sleep(Duration::from_millis(50));
  }
  Err(test_err(
    "outbox discovery",
    format!("stayed at {floor} after commit notification"),
  ))
}

fn wait_discovery_settle(admin: SocketAddr, floor: u64) -> TestResult<u64> {
  let mut last = fetch_outbox_full_discovery_total(admin)?;
  // The stat reporter coalesces on a one-second window, so require a
  // stable HTTP sample across that window before treating the count settled.
  for _ in 0..12 {
    std_sleep(Duration::from_millis(1_100));
    let cur = fetch_outbox_full_discovery_total(admin)?;
    if cur == last && cur > floor {
      return Ok(cur);
    }
    last = cur;
  }
  Ok(last)
}

async fn submit_outbox_event(
  kv: &NodeKvBackend,
  tid: TenantId,
  event_id: u64,
  next_attempt_ms: u64,
  payload: &[u8],
) -> TestResult {
  let outbox = KvTriggerOutbox::new(kv.clone());
  let probe = outbox_probe_key(tid);
  let fence = test_ctx(kv.shard_fence(&probe), "fence")?;
  let mut txn = test_ctx(kv.begin(None).await, "txn")?;
  test_ctx(
    outbox.enqueue_in_txn(
      &mut txn,
      &OutboxItem {
        event: TriggerEvent {
          event_id,
          source: EngineId::WORKER,
          origin_tenant_id: tid,
          runner_tenant_id: tid,
          trace_id: event_id,
          hop_depth: 0,
          truncated: false,
          locator: None,
          source_path: Box::from("manual/if175"),
          event_kind: Box::from("test"),
          ts: HlcTs::new(next_attempt_ms, 0),
          attempt: 1,
          payload: payload.to_vec(),
        },
        tenant_id: tid,
        target_path: test_ctx(FnPath::parse_single(tid, "ops", None), "path")?,
        is_alert_rule: false,
        next_attempt_ms,
        max_attempts: 3,
        base_backoff_ms: 100,
      },
    ),
    "enqueue",
  )?;
  test_ctx(txn.commit(&[fence], None).await, "commit")?;
  Ok(())
}

async fn wait_obj_eq(obj: &NodeObjStore, key: &ObjKey, expected: &[u8], rounds: usize) -> bool {
  for _ in 0..rounds {
    if let Ok(found) = obj.get(key).await {
      assert_eq!(found.data, expected);
      return true;
    }
    sleep(Duration::from_millis(50)).await;
  }
  false
}

async fn shard_ctrl_rpc<Req: icode::Encode>(
  target_kv: SocketAddr,
  method_id: u32,
  req: &Req,
) -> TestResult<ShardCtrlResp> {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute {
      gen_id: 0,
      core_id: 12,
    }),
  )
  .map_err(|err| test_err("ep", err))?;
  let conn = test_ctx(ep.connect(target_kv).await, "connect rpc")?;
  let rpc = RpcClient::new(conn);
  test_ctx(
    rpc
      .unary_with_opts(
        SVC_TOPO,
        method_id,
        req,
        CallOpts::default().with_timeout(Duration::from_secs(12)),
      )
      .await,
    "shard ctrl rpc",
  )
}

async fn handoff_shard(
  owner_base: SocketAddr,
  owner: u64,
  expected_epoch: u64,
  target_base: SocketAddr,
  shard_id: u64,
) -> TestResult<u64> {
  let drain = shard_ctrl_rpc(
    owner_base,
    M_SHARD_DRAIN,
    &ShardDrainReq {
      shard_id,
      expected_owner: owner,
      expected_epoch,
    },
  )
  .await?;
  assert!(
    drain.ok,
    "drain shard {shard_id} from node {owner} failed: {drain:?}"
  );
  let acq = shard_ctrl_rpc(target_base, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id }).await?;
  assert!(
    acq.ok && acq.epoch > drain.epoch,
    "acquire shard {shard_id} on target failed: {acq:?}"
  );
  Ok(acq.epoch)
}

async fn wait_shard_owner(
  kv: &NodeKvBackend,
  probe: &[u8],
  expected_owner: NodeId,
  expected_epoch: Epoch,
) -> TestResult {
  for _ in 0..80 {
    let _ = kv.get(probe, None, None).await;
    if let Ok(fence) = kv.shard_fence(probe)
      && fence.owner == expected_owner
      && fence.epoch == expected_epoch
    {
      return Ok(());
    }
    sleep(Duration::from_millis(25)).await;
  }
  Err(test_err(
    "shard owner",
    format!("did not converge to {expected_owner}@{expected_epoch}"),
  ))
}

#[test]
fn if175_local_kv_obj_worker_idle_wakes_on_client_commit_and_runs_earlier_first() -> TestResult {
  with_isolated_test_env(
    "if175_wake::if175_local_kv_obj_worker_idle_wakes_on_client_commit_and_runs_earlier_first",
    || -> TestResult {
      let node_dir = unique_dir("if175_local_node")?;
      let unused_pg = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), free_tcp_port()?);
      let mut cfg = node_cfg(
        &node_dir,
        vec![
          NodeRole::Obj,
          NodeRole::Kv,
          NodeRole::Consensus,
          NodeRole::Worker,
        ],
      )?;
      let roles = test_ctx(
        validate_node_roles(&cfg, CompiledRoleMask::current(), &[]),
        "roles",
      )?;
      assert!(roles.obj && roles.kv && roles.consensus && roles.worker);
      assert!(!roles.sql && !roles.cron);

      let (kv_addr, obj_addr, admin, stop_tx, node_h, tok) = try_start_node(cfg)?;
      let err = match TcpStream::connect(unused_pg) {
        Ok(_) => {
          return Err(test_err("queryless node", "must not bind PG"));
        }
        Err(err) => err,
      };
      assert_eq!(err.kind(), ErrorKind::ConnectionRefused);

      let deploy_resp = deploy_worker_http(admin, &if175_bundle_json(7), &tok)?;
      assert!(deploy_resp.contains("\"etag\":\""), "{deploy_resp}");

      let seed_dir = unique_dir("if175_local_cli")?;
      let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3])?;
      cli_cfg.engine.shared.node_id = Some(91);
      cli_cfg.engine.shared.data_dir = None;
      cli_cfg.node.peer_listen = None;
      cli_cfg.node.kv_peer_li = vec![kv_addr];
      cli_cfg.node.obj_peer_li = vec![obj_addr];
      cli_cfg.node.s3_listen = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        free_tcp_port()?,
      ));
      let cli_roles = ResolvedRoles {
        s3: true,
        ..ResolvedRoles::default()
      };

      let mut client = Client::new("if175 client")?;
      let obj = client.obj(&cli_cfg, cli_roles)?;
      let kv = client.kv(&cli_cfg, cli_roles, 91, Some(obj.clone()))?;
      let t7 = test_some(TenantId::new(7), "t7")?;
      let k701 = test_ctx(ObjKey::parse("tenant/7/certs/evt-701.txt"), "k701")?;
      let outbox = KvTriggerOutbox::new(kv.clone());
      outbox.refresh_tenants();
      let pre_idle_pending = test_ctx(
        client
          .rt
          .block_on(Box::pin(outbox.poll_ready(u64::MAX, 16))),
        "poll before idle",
      )?;
      assert!(
        pre_idle_pending.is_empty(),
        "outbox must be empty before idle: {pre_idle_pending:?}"
      );
      assert!(matches!(
        client.rt.block_on(Box::pin(obj.get(&k701))),
        Err(ObjErr::NotFound)
      ));

      // Wait for post-deploy refresh and the 1s stat coalesce window to settle before sampling.
      std_sleep(Duration::from_millis(1_500));
      let before_idle_disc = fetch_outbox_full_discovery_total(admin)?;
      assert!(
        before_idle_disc >= 1,
        "expected initial/post-deploy outbox discovery before idle, got {before_idle_disc}"
      );

      // Idle 10s after deploy with an empty outbox before any client commit arrives.
      std_sleep(Duration::from_secs(10));
      let health = test_ctx(
        http_req(
          admin,
          &format!("GET /healthz HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n"),
        ),
        "healthz after idle",
      )?;
      assert!(health.starts_with("HTTP/1.1 200"), "{health}");
      let after_idle_disc = fetch_outbox_full_discovery_total(admin)?;
      assert_eq!(
        after_idle_disc - before_idle_disc,
        0,
        "10s idle period must incur zero full outbox discovery (before={before_idle_disc}, after={after_idle_disc})"
      );

      outbox.refresh_tenants();
      let post_idle_pending = test_ctx(
        client
          .rt
          .block_on(Box::pin(outbox.poll_ready(u64::MAX, 16))),
        "poll after idle",
      )?;
      assert!(
        post_idle_pending.is_empty(),
        "outbox must remain empty after 10s idle: {post_idle_pending:?}"
      );
      assert!(matches!(
        client.rt.block_on(Box::pin(obj.get(&k701))),
        Err(ObjErr::NotFound)
      ));

      // Another client submits the first due event without redeploying.
      let now_ms = now_unix_ms();
      client.rt.block_on(Box::pin(submit_outbox_event(
        &kv,
        t7,
        701,
        now_ms,
        b"first-due",
      )))?;
      let delivered_first =
        client
          .rt
          .block_on(Box::pin(wait_obj_eq(&obj, &k701, b"first-due", 80)));
      assert!(
        delivered_first,
        "local kv+obj+worker node must wake and execute first due event from remote client"
      );
      // The commit notification, not a redeploy, rebuilt the due view with one fresh discovery.
      let after_wake_disc = wait_outbox_full_discovery_growth(admin, after_idle_disc)?;
      assert!(
        after_wake_disc > after_idle_disc,
        "first due commit must wake the node and rebuild the due view"
      );
      outbox.refresh_tenants();
      let remaining = test_ctx(
        client
          .rt
          .block_on(Box::pin(outbox.poll_ready(u64::MAX, 16))),
        "poll",
      )?;
      assert!(
        remaining.is_empty(),
        "first due event must be claimed and acked once: {remaining:?}"
      );

      // Schedule a far-future event, then insert an earlier due event and verify it runs first.
      let k702 = test_ctx(ObjKey::parse("tenant/7/certs/evt-702.txt"), "k702")?;
      let k703 = test_ctx(ObjKey::parse("tenant/7/certs/evt-703.txt"), "k703")?;
      let base_ms = now_unix_ms();
      client.rt.block_on(Box::pin(submit_outbox_event(
        &kv,
        t7,
        702,
        base_ms + 3_000,
        b"late-3s",
      )))?;
      client
        .rt
        .block_on(Box::pin(sleep(Duration::from_millis(150))));
      assert!(matches!(
        client.rt.block_on(Box::pin(obj.get(&k702))),
        Err(ObjErr::NotFound)
      ));

      client.rt.block_on(Box::pin(submit_outbox_event(
        &kv,
        t7,
        703,
        base_ms,
        b"early-now",
      )))?;
      let delivered_early =
        client
          .rt
          .block_on(Box::pin(wait_obj_eq(&obj, &k703, b"early-now", 40)));
      assert!(
        delivered_early,
        "earlier event must wake far-future timer immediately"
      );
      assert!(
        matches!(
          client.rt.block_on(Box::pin(obj.get(&k702))),
          Err(ObjErr::NotFound)
        ),
        "far-future event must not execute before earlier event"
      );
      let delivered_late = client
        .rt
        .block_on(Box::pin(wait_obj_eq(&obj, &k702, b"late-3s", 100)));
      assert!(
        delivered_late,
        "far-future event must still execute at its scheduled deadline"
      );

      client.drain((outbox, kv, obj))?;
      drop(stop_tx);
      join_thread(node_h, "join node")??;
      for d in [node_dir, seed_dir] {
        let _ = fs::remove_dir_all(&d);
      }
      Ok(())
    },
  )
}

#[test]
fn if175_local_kv_obj_worker_handoff_zero_old_claims_and_reacquire_wakes() -> TestResult {
  with_isolated_test_env(
    "if175_wake::if175_local_kv_obj_worker_handoff_zero_old_claims_and_reacquire_wakes",
    || -> TestResult {
      let dir1 = unique_dir("if175_handoff_n1")?;
      let dir2 = unique_dir("if175_handoff_n2")?;
      let seed_dir = unique_dir("if175_handoff_cli")?;

      let mut cfg1 = node_cfg(
        &dir1,
        vec![
          NodeRole::Obj,
          NodeRole::Kv,
          NodeRole::Consensus,
          NodeRole::Worker,
        ],
      )?;
      let Some(p1) = cfg1.node.peer_listen else {
        return Err(test_err("p1", "missing peer_listen"));
      };
      let o1 = peer_offset(p1, 1);
      let w1 = peer_offset(p1, 2);
      cfg1.engine.shared.node_id = Some(1);
      cfg1.node.consensus_peer_li = vec![(1, w1)];
      cfg1.node.shard_count = Some(1);
      cfg1.node.init_shard_li = Some(vec![0]);

      let (kv1, obj1, admin1, stop1, h1, tok1) = try_start_node(cfg1)?;

      let mut cfg2 = node_cfg(&dir2, vec![NodeRole::Obj, NodeRole::Kv])?;
      cfg2.engine.shared.node_id = Some(2);
      cfg2.node.consensus_peer_li = vec![(1, w1)];
      cfg2.node.kv_peer_li = vec![w1, p1];
      cfg2.node.obj_peer_li = vec![o1];
      cfg2.node.shard_count = Some(1);
      cfg2.node.init_shard_li = Some(Vec::new());
      let (kv2, _obj2, _admin2, stop2, h2, _tok2) = start_node_no_uds(cfg2)?;

      let deploy_resp = deploy_worker_http(admin1, &if175_bundle_json(7), &tok1)?;
      assert!(deploy_resp.contains("\"etag\":\""), "{deploy_resp}");

      let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3])?;
      cli_cfg.engine.shared.node_id = Some(92);
      cli_cfg.engine.shared.data_dir = None;
      cli_cfg.node.peer_listen = None;
      cli_cfg.node.kv_peer_li = vec![kv1, kv2];
      cli_cfg.node.obj_peer_li = vec![obj1];
      cli_cfg.node.s3_listen = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        free_tcp_port()?,
      ));
      let cli_roles = ResolvedRoles {
        s3: true,
        ..ResolvedRoles::default()
      };

      let mut client = Client::new("if175 handoff client")?;
      let obj = client.obj(&cli_cfg, cli_roles)?;
      let kv = client.kv(&cli_cfg, cli_roles, 92, Some(obj.clone()))?;
      let t7 = test_some(TenantId::new(7), "t7")?;
      let probe = outbox_probe_key(t7);
      let now_ms = now_unix_ms();

      // Pre-handoff event executes on initial owner node 1.
      client.rt.block_on(Box::pin(submit_outbox_event(
        &kv,
        t7,
        801,
        now_ms,
        b"pre-handoff",
      )))?;
      let k801 = test_ctx(ObjKey::parse("tenant/7/certs/evt-801.txt"), "k801")?;
      assert!(
        client
          .rt
          .block_on(Box::pin(wait_obj_eq(&obj, &k801, b"pre-handoff", 80))),
        "node 1 must execute pre-handoff event"
      );

      // Hand off shard 0 from node 1 (with Worker) to node 2 (without Worker).
      let ep1 = test_ctx(kv.shard_fence(&probe), "probe fence")?.epoch.0;
      let ep2 = client
        .rt
        .block_on(Box::pin(handoff_shard(kv1, 1, ep1, kv2, 0)))?;
      client.rt.block_on(Box::pin(wait_shard_owner(
        &kv,
        &probe,
        NodeId::new(2),
        Epoch::new(ep2),
      )))?;

      // Submit event 802 after handoff: old owner node 1 must make zero claims.
      client.rt.block_on(Box::pin(submit_outbox_event(
        &kv,
        t7,
        802,
        now_unix_ms(),
        b"post-handoff",
      )))?;
      client
        .rt
        .block_on(Box::pin(sleep(Duration::from_millis(500))));
      let k802 = test_ctx(ObjKey::parse("tenant/7/certs/evt-802.txt"), "k802")?;
      assert!(
        matches!(
          client.rt.block_on(Box::pin(obj.get(&k802))),
          Err(ObjErr::NotFound)
        ),
        "old owner node 1 must not execute event after shard handoff"
      );
      let outbox = KvTriggerOutbox::new(kv.clone());
      outbox.refresh_tenants();
      let pending = test_ctx(
        client
          .rt
          .block_on(Box::pin(outbox.poll_ready(u64::MAX, 16))),
        "poll pending",
      )?;
      assert_eq!(pending.len(), 1);
      assert_eq!(pending[0].event.event_id, 802);

      // The previous owner must discover and claim nothing after the handoff.
      let old_outbox = KvTriggerOutbox::new(kv.clone()).with_owner_node(NodeId::new(1));
      old_outbox.refresh_tenants();
      let old_pending = test_ctx(
        client
          .rt
          .block_on(Box::pin(old_outbox.poll_ready(u64::MAX, 16))),
        "old owner poll",
      )?;
      assert!(
        old_pending.is_empty(),
        "old owner must discover zero ready events after handoff: {old_pending:?}"
      );
      assert_eq!(
        test_ctx(
          client.rt.block_on(Box::pin(old_outbox.next_due_ms())),
          "old owner due",
        )?,
        None,
        "old owner due view must be empty after handoff"
      );
      let old_claim = test_ctx(
        client.rt.block_on(Box::pin(old_outbox.claim(
          &pending[0],
          now_unix_ms(),
          1_000,
        ))),
        "old owner claim",
      )?;
      assert!(
        old_claim.is_none(),
        "old owner must make zero successful claims after handoff"
      );

      // Hand shard 0 back to node 1 and verify lease change wakes node 1 to drain event 802.
      let ep3 = client
        .rt
        .block_on(Box::pin(handoff_shard(kv2, 2, ep2, kv1, 0)))?;
      client.rt.block_on(Box::pin(wait_shard_owner(
        &kv,
        &probe,
        NodeId::new(1),
        Epoch::new(ep3),
      )))?;
      assert!(
        client
          .rt
          .block_on(Box::pin(wait_obj_eq(&obj, &k802, b"post-handoff", 80))),
        "re-acquiring shard 0 must wake node 1 to execute pending event 802"
      );

      client.drain((outbox, kv, obj))?;
      drop(stop2);
      join_thread(h2, "join node 2")??;
      drop(stop1);
      join_thread(h1, "join node 1")??;
      for d in [dir1, dir2, seed_dir] {
        let _ = fs::remove_dir_all(&d);
      }
      Ok(())
    },
  )
}

#[test]
fn if175_local_kv_obj_worker_repeated_idle_wake_stress() -> TestResult {
  with_isolated_test_env(
    "if175_wake::if175_local_kv_obj_worker_repeated_idle_wake_stress",
    || -> TestResult {
      let node_dir = unique_dir("if175_stress_node")?;
      let cfg = node_cfg(
        &node_dir,
        vec![
          NodeRole::Obj,
          NodeRole::Kv,
          NodeRole::Consensus,
          NodeRole::Worker,
        ],
      )?;
      let roles = test_ctx(
        validate_node_roles(&cfg, CompiledRoleMask::current(), &[]),
        "roles",
      )?;
      assert!(roles.obj && roles.kv && roles.consensus && roles.worker);
      assert!(!roles.sql && !roles.cron);

      let (kv_addr, obj_addr, admin, stop_tx, node_h, tok) = try_start_node(cfg)?;
      let deploy_resp = deploy_worker_http(admin, &if175_bundle_json(7), &tok)?;
      assert!(deploy_resp.contains("\"etag\":\""), "{deploy_resp}");

      let seed_dir = unique_dir("if175_stress_cli")?;
      let mut cli_cfg = node_cfg(&seed_dir, vec![NodeRole::S3])?;
      cli_cfg.engine.shared.node_id = Some(93);
      cli_cfg.engine.shared.data_dir = None;
      cli_cfg.node.peer_listen = None;
      cli_cfg.node.kv_peer_li = vec![kv_addr];
      cli_cfg.node.obj_peer_li = vec![obj_addr];
      cli_cfg.node.s3_listen = Some(SocketAddr::new(
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        free_tcp_port()?,
      ));
      let cli_roles = ResolvedRoles {
        s3: true,
        ..ResolvedRoles::default()
      };

      let mut client = Client::new("if175 stress client")?;
      let obj = client.obj(&cli_cfg, cli_roles)?;
      let kv = client.kv(&cli_cfg, cli_roles, 93, Some(obj.clone()))?;
      let t7 = test_some(TenantId::new(7), "t7")?;
      let outbox = KvTriggerOutbox::new(kv.clone());
      outbox.refresh_tenants();
      let pre_events = test_ctx(
        client
          .rt
          .block_on(Box::pin(outbox.poll_ready(u64::MAX, 16))),
        "pre-stress poll",
      )?;
      assert!(
        pre_events.is_empty(),
        "outbox must be empty: {pre_events:?}"
      );

      // Let the deploy refresh and the 1s stat coalesce window settle first.
      std_sleep(Duration::from_millis(1_500));
      let mut baseline = fetch_outbox_full_discovery_total(admin)?;
      assert!(baseline >= 1, "expected initial full discovery");

      const ROUNDS: u64 = 4;
      for round in 0..ROUNDS {
        // An idle empty queue must not trigger periodic full discovery.
        std_sleep(Duration::from_millis(1_200));
        let idle_disc = fetch_outbox_full_discovery_total(admin)?;
        assert_eq!(
          idle_disc, baseline,
          "idle round {round} must keep full discovery flat (baseline={baseline}, idle={idle_disc})"
        );

        let event_id = 900 + round;
        let key = test_ctx(
          ObjKey::parse(&format!("tenant/7/certs/evt-{event_id}.txt")),
          "stress key",
        )?;
        let payload = format!("stress-{round}");
        let now_ms = now_unix_ms();
        client.rt.block_on(Box::pin(submit_outbox_event(
          &kv,
          t7,
          event_id,
          now_ms,
          payload.as_bytes(),
        )))?;
        assert!(
          client
            .rt
            .block_on(Box::pin(wait_obj_eq(&obj, &key, payload.as_bytes(), 80))),
          "round {round} commit must wake the idle node without redeploy"
        );
        let woke_disc = wait_outbox_full_discovery_growth(admin, idle_disc)?;
        assert!(
          woke_disc > idle_disc,
          "round {round} commit must rebuild the due view"
        );
        let settled = wait_discovery_settle(admin, idle_disc)?;
        assert!(
          settled <= idle_disc.saturating_add(4),
          "round {round} wake discovery must stay bounded (idle={idle_disc}, settled={settled})"
        );
        outbox.refresh_tenants();
        let remaining = test_ctx(
          client
            .rt
            .block_on(Box::pin(outbox.poll_ready(u64::MAX, 16))),
          "post-wake poll",
        )?;
        assert!(remaining.is_empty(), "round {round} acked: {remaining:?}");
        baseline = settled;
      }

      client.drain((outbox, kv, obj))?;
      drop(stop_tx);
      join_thread(node_h, "join node")??;
      for d in [node_dir, seed_dir] {
        let _ = fs::remove_dir_all(&d);
      }
      Ok(())
    },
  )
}
