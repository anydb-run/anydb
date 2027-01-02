//! Regression tests for W3-A Batch-2 Valkey engine fixes (`GV6_*`, `GV7_*`).

use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvBatch, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_tenant::{ApiTokenIssueReq, CapMask, TenantPlaneSpi, VALKEY_ALL, ValkeyOp};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, TenantId};
use anydb_tenant::TenantPlane;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, ExpireReclaimCfg, Meter, PipelineOutcome, PipelineState, ReplySink, ScanCursors, Session,
  pubsub::{PubSubHub, PubSubLimits, PubSubScope},
  reclaim_db_expired,
  tracking::{KeyScope, ResourceScope, TrackingError, TrackingHub, TrackingLimits, parse_tracking},
  tx::{TxLimits, TxState},
  wire::{ServeCfg, serve},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::{CmdArg, RespDecoder, RespFrame, RespVersion};
use hio::{
  MockRuntime, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  join,
  tcp::{TcpStream, connect, listen},
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt, fnv1a64};

type TestResult = Result<(), Box<dyn Error>>;

fn new_session(org: u64, access: Access) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access,
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

fn rw_access(prefix: &[u8]) -> Access {
  Access {
    prefix: prefix.to_vec(),
    read: true,
    write: true,
    script: true,
    replica: false,
  }
}

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", parts.len()).into_bytes();
  for part in parts {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn run_cmd(
  store: &MemKvStore,
  sess: &mut Session,
  parts: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut cursors = ScanCursors::new();
  let mut tx = TxState::new();
  run_cmd_with_state(store, sess, &mut cursors, &mut tx, parts).await
}

async fn run_cmd_with_state(
  store: &MemKvStore,
  sess: &mut Session,
  cursors: &mut ScanCursors,
  tx: &mut TxState,
  parts: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let raw = resp_cmd(parts);
  let (u_tx, _u_rx) = channel_pair(4);
  let meter = Meter::new(u_tx.sink());
  let abort = AbortSource::new().token();
  let limits = TxLimits::default();
  let mut out = LocalBufMut::new();
  let mut sink = ReplySink {
    out: &mut out,
    max_output: usize::MAX,
  };
  let mut state = PipelineState {
    cursors,
    tx,
    limits: &limits,
    abort: &abort,
  };
  let outcome = sess
    .pipeline_with_state(store, &meter, &raw, &mut sink, &mut state)
    .await?;
  let PipelineOutcome::Consumed(used) = outcome else {
    return Err("unexpected oversize reply".into());
  };
  assert_eq!(used, raw.len());
  Ok(out.as_slice().to_vec())
}

type ScanPage = (Vec<u8>, Vec<Vec<u8>>);

fn parse_scan_frame(raw: &[u8]) -> Result<ScanPage, Box<dyn Error>> {
  let mut dec = RespDecoder::new(raw);
  let Some(RespFrame::Array(Some(top))) = dec.next_frame()? else {
    return Err("expected 2-element scan array".into());
  };
  if top.len() != 2 {
    return Err("expected 2-element scan array".into());
  }
  let RespFrame::Bulk(Some(cursor)) = top[0] else {
    return Err("expected bulk cursor".into());
  };
  let RespFrame::Array(Some(ref items)) = top[1] else {
    return Err("expected array items".into());
  };
  let mut vals = Vec::with_capacity(items.len());
  for item in items {
    let RespFrame::Bulk(Some(bytes)) = item else {
      return Err("expected bulk element".into());
    };
    vals.push(bytes.to_vec());
  }
  Ok((cursor.to_vec(), vals))
}

async fn read_until_contains(
  stream: &mut TcpStream,
  needle: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut acc = Vec::new();
  while !acc.windows(needle.len()).any(|w| w == needle) {
    let (res, chunk) = stream.read(vec![0_u8; 1024]).await;
    let n = res?;
    if n == 0 {
      return Err(
        format!(
          "unexpected EOF before {:?}",
          String::from_utf8_lossy(needle)
        )
        .into(),
      );
    }
    acc.extend_from_slice(&chunk[..n]);
  }
  Ok(acc)
}

#[test]
fn gv6_92_gv7_13_key_cursor_scans_more_than_ten_thousand_items() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = new_session(10, rw_access(b""));
    let total = 10_200_usize;

    let mut args_owned = Vec::with_capacity(500);
    let mut i = 0_usize;
    while i < total {
      let end = (i + 500).min(total);
      args_owned.clear();
      for idx in i..end {
        args_owned.push(format!("m:{idx:05}").into_bytes());
      }
      let mut cmd = Vec::with_capacity(2 + args_owned.len());
      cmd.push(b"SADD".as_slice());
      cmd.push(b"bigset".as_slice());
      for item in &args_owned {
        cmd.push(item.as_slice());
      }
      assert!(run_cmd(&store, &mut sess, &cmd).await?.starts_with(b":"));
      i = end;
    }

    let mut cursor = b"0".to_vec();
    let mut seen = HashSet::new();
    for _ in 0..64 {
      let raw = run_cmd(
        &store,
        &mut sess,
        &[b"SSCAN", b"bigset", &cursor, b"COUNT", b"500"],
      )
      .await?;
      let (next, items) = parse_scan_frame(&raw)?;
      for item in items {
        seen.insert(item);
      }
      if next == b"0" {
        cursor = next;
        break;
      }
      assert!(next.starts_with(b"c:"));
      cursor = next;
    }
    assert_eq!(cursor, b"0");
    assert_eq!(seen.len(), total);

    // Unprefixed numeric cursors >0 are rejected across HSCAN/SSCAN/PHSCAN.
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"HSCAN", b"h", b"999"]).await?,
      b"-ERR invalid cursor\r\n"
    );
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"PHSCAN", b"ph", b"/p", b"999999"]).await?,
      b"-ERR invalid cursor\r\n"
    );
    Ok(())
  })
}

#[test]
fn gv6_58_xgroup_destroy_reclaims_consumer_and_pel_subkeys() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = new_session(11, rw_access(b""));
    assert_eq!(
      run_cmd(
        &store,
        &mut sess,
        &[b"XGROUP", b"CREATE", b"st", b"g1", b"0", b"MKSTREAM"],
      )
      .await?,
      b"+OK\r\n"
    );
    assert!(
      run_cmd(&store, &mut sess, &[b"XADD", b"st", b"1-0", b"f", b"v"])
        .await?
        .starts_with(b"$")
    );
    assert!(
      run_cmd(
        &store,
        &mut sess,
        &[
          b"XREADGROUP",
          b"GROUP",
          b"g1",
          b"c1",
          b"STREAMS",
          b"st",
          b">"
        ],
      )
      .await?
      .starts_with(b"*")
    );
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"XGROUP", b"DESTROY", b"st", b"g1"]).await?,
      b":1\r\n"
    );
    let head = ValkeyDbHead::new(OrgId::new(11), 1, VALKEY_SPACE_IDENTITY, 0);
    let st_key = valkey_meta_key(head, fnv1a64(b"st").to_be_bytes(), b"st");
    let mut st_end = st_key.clone();
    st_end.push(0xFF);
    let mut batch = KvBatch::new();
    let _status = store
      .scan_into(
        &KeyRange::forward(st_key, st_end, 128),
        None,
        &mut batch,
        None,
      )
      .await?;
    assert_eq!(batch.len(), 2);
    Ok(())
  })
}

#[test]
fn gv7_41_empty_delete_reclaims_expire_index_cleanly() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = new_session(12, rw_access(b""));
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"SADD", b"s1", b"m1"]).await?,
      b":1\r\n"
    );
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"EXPIRE", b"s1", b"60"]).await?,
      b":1\r\n"
    );
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"SPOP", b"s1"]).await?,
      b"$2\r\nm1\r\n"
    );

    let head = ValkeyDbHead::new(OrgId::new(12), 1, VALKEY_SPACE_IDENTITY, 0);
    let outcome =
      reclaim_db_expired(&store, head, u64::MAX / 2, ExpireReclaimCfg::default()).await?;
    assert_eq!(outcome.stale_index, 0);
    assert_eq!(outcome.deleted_entities, 0);
    Ok(())
  })
}

#[test]
fn gv7_42_pfmerge_preserves_sparse_encoding() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = new_session(13, rw_access(b""));
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"PFADD", b"h1", b"a", b"b"]).await?,
      b":1\r\n"
    );
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"PFADD", b"h2", b"b", b"c"]).await?,
      b":1\r\n"
    );
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"PFMERGE", b"hm", b"h1", b"h2"]).await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run_cmd(&store, &mut sess, &[b"PFCOUNT", b"hm"]).await?,
      b":3\r\n"
    );

    let head = ValkeyDbHead::new(OrgId::new(13), 1, VALKEY_SPACE_IDENTITY, 0);
    let raw = store
      .get(
        &valkey_meta_key(head, fnv1a64(b"hm").to_be_bytes(), b"hm"),
        None,
        None,
      )
      .await?
      .ok_or("missing hm")?;
    assert!(
      raw.len() < 256,
      "expected sparse PFMERGE encoding, got {} bytes",
      raw.len()
    );
    Ok(())
  })
}

#[test]
fn gv7_63_gv7_64_multi_queue_and_command_getkeys() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut sess = new_session(14, rw_access(b""));
    let mut cursors = ScanCursors::new();
    let mut tx = TxState::new();

    assert_eq!(
      run_cmd_with_state(&store, &mut sess, &mut cursors, &mut tx, &[b"MULTI"]).await?,
      b"+OK\r\n"
    );
    let flush_res =
      run_cmd_with_state(&store, &mut sess, &mut cursors, &mut tx, &[b"FLUSHDB"]).await?;
    assert!(flush_res.starts_with(b"-ERR "));
    assert_eq!(
      run_cmd_with_state(&store, &mut sess, &mut cursors, &mut tx, &[b"DISCARD"]).await?,
      b"+OK\r\n"
    );

    assert_eq!(
      run_cmd_with_state(&store, &mut sess, &mut cursors, &mut tx, &[b"MULTI"]).await?,
      b"+OK\r\n"
    );
    for cmd in [
      &[b"DBSIZE".as_slice()][..],
      &[b"SCAN", b"0"],
      &[b"XREAD", b"STREAMS", b"nosuch", b"0"],
      &[b"BLPOP", b"nolist", b"5"],
    ] {
      assert_eq!(
        run_cmd_with_state(&store, &mut sess, &mut cursors, &mut tx, cmd).await?,
        b"+QUEUED\r\n"
      );
    }
    let exec_reply =
      run_cmd_with_state(&store, &mut sess, &mut cursors, &mut tx, &[b"EXEC"]).await?;
    assert!(exec_reply.starts_with(b"*4\r\n"));
    assert!(!exec_reply.windows(11).any(|w| w == b"unsupported"));

    let sort_keys = run_cmd(
      &store,
      &mut sess,
      &[
        b"COMMAND", b"GETKEYS", b"SORT", b"src", b"BY", b"w_*", b"GET", b"obj_*", b"STORE", b"dst",
      ],
    )
    .await?;
    assert_eq!(
      sort_keys,
      b"*4\r\n$3\r\nsrc\r\n$3\r\nw_*\r\n$5\r\nobj_*\r\n$3\r\ndst\r\n"
    );
    let odd_xread = run_cmd(
      &store,
      &mut sess,
      &[b"COMMAND", b"GETKEYS", b"XREAD", b"STREAMS", b"s1"],
    )
    .await?;
    assert!(odd_xread.starts_with(b"-ERR "));
    Ok(())
  })
}

#[test]
fn gv7_73_keyspace_scan_truncates_gracefully_above_limit() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let head = ValkeyDbHead::new(OrgId::new(15), 1, VALKEY_SPACE_IDENTITY, 0);
    let mut items = Vec::with_capacity(1024);
    for i in 0..65_600_usize {
      let rk = format!("k:{i:05}");
      let mk = valkey_meta_key(head, fnv1a64(rk.as_bytes()).to_be_bytes(), rk.as_bytes());
      let fence = store.shard_fence(&mk)?;
      let mut val = vec![0_u8; 9];
      val[8] = 1;
      items.push((
        fence,
        WriteItem {
          key: mk,
          op: WriteOp::Put(val),
          cond: WriteCond::None,
        },
      ));
      if items.len() == 1024 {
        let mut fences: Vec<_> = items.iter().map(|(f, _)| *f).collect();
        fences.sort_unstable_by_key(|f| f.shard);
        fences.dedup_by_key(|f| f.shard);
        let writes: Vec<_> = items.drain(..).map(|(_, w)| w).collect();
        store.write_batch(&fences, &writes, None).await?;
      }
    }
    if !items.is_empty() {
      let mut fences: Vec<_> = items.iter().map(|(f, _)| *f).collect();
      fences.sort_unstable_by_key(|f| f.shard);
      fences.dedup_by_key(|f| f.shard);
      let writes: Vec<_> = items.drain(..).map(|(_, w)| w).collect();
      store.write_batch(&fences, &writes, None).await?;
    }

    let mut sess = new_session(15, rw_access(b""));
    let reply = run_cmd(&store, &mut sess, &[b"INFO"]).await?;
    let text = str::from_utf8(&reply)?;
    assert!(
      text.contains("truncated=1"),
      "expected truncated=1 in INFO output"
    );
    Ok(())
  })
}

#[test]
fn gv6_112_tracking_rejects_dup_redirect_and_off_extras() {
  let hub = TrackingHub::new(TrackingLimits::default());
  let r = ResourceScope::new(1, 1);
  let s = KeyScope::from_head(ValkeyDbHead::new(
    OrgId::new(1),
    1,
    VALKEY_SPACE_IDENTITY,
    0,
  ));
  let handle = hub.register(r, s, &rw_access(b"")).unwrap();
  assert!(matches!(
    parse_tracking(&[
      CmdArg::Borrowed(b"ON"),
      CmdArg::Borrowed(b"REDIRECT"),
      CmdArg::Borrowed(b"1"),
      CmdArg::Borrowed(b"REDIRECT"),
      CmdArg::Borrowed(b"2"),
    ]),
    Err(TrackingError::Syntax)
  ));
  assert!(matches!(
    parse_tracking(&[CmdArg::Borrowed(b"OFF"), CmdArg::Borrowed(b"BCAST")]),
    Err(TrackingError::Syntax)
  ));
  assert_eq!(handle.pending_len(), 0);

  let phub = PubSubHub::new(PubSubLimits::default());
  let pscope = PubSubScope::new(1, 1);
  let sub = phub.register(pscope, &rw_access(b"app:")).unwrap();
  drop(sub.subscribe(&rw_access(b"app:"), &[b"app:ev"]).unwrap());
  sub.update_access(&Access {
    prefix: b"app:".to_vec(),
    read: false,
    write: true,
    script: false,
    replica: false,
  });
  assert_eq!(sub.subscription_count(), 0);
  assert_eq!(phub.publish(&pscope, b"app:ev", b"drop").receivers, 0);
}

#[test]
fn gv7_62_and_gv7_82_wire_tracking_and_resp2_subscribed_ping() -> TestResult {
  Runtime::new()?.block_on(async {
    let store = MemKvStore::new();
    let plane = Rc::new(TenantPlane::new(store.clone())?);
    plane.bootstrap_root(EngineMask::ALL).await?;
    let tenant = TenantId::ROOT;
    let admin = PrincipalId::new(1).ok_or("root")?;
    let id = plane
      .valkey_control(tenant, admin, ValkeyOp::Enable)
      .await?;
    plane
      .valkey_control(
        tenant,
        admin,
        ValkeyOp::AclSet {
          principal: admin,
          db: 0,
          prefix: b"p:".to_vec(),
          mask: VALKEY_ALL,
        },
      )
      .await?;
    let issued = plane
      .issue_api_token(ApiTokenIssueReq {
        tenant_id: tenant,
        caller_principal_id: admin,
        principal_id: None,
        caller_scope: None,
        caller_engine_mask: None,
        caller_resource_id: None,
        label: "gv7-b2",
        engine_mask: EngineMask::one(EngineId::VALKEY).ok_or("mask")?,
        cap_mask: CapMask::from_raw(VALKEY_ALL),
        resource_id: Some(id),
        expires_ms: None,
      })
      .await?;

    let listener = listen("127.0.0.1:0")?;
    let addr = listener.local_addr()?;
    let stop = AbortSource::new();
    let server = serve(
      listener,
      Rc::clone(&plane),
      store.clone(),
      store.clone(),
      ServeCfg::new(1, 1000),
      stop.token(),
    );

    let client = async {
      let mut r3 = connect(addr).await?;
      let mut w = connect(addr).await?;
      let mut r2 = connect(addr).await?;
      let hello3 = format!("HELLO 3 AUTH {} {}\r\n", id.get(), issued.token);
      let auth2 = format!("AUTH {} {}\r\n", id.get(), issued.token);
      r3.write_all(hello3.clone().into_bytes()).await.0?;
      w.write_all(hello3.into_bytes()).await.0?;
      r2.write_all(auth2.into_bytes()).await.0?;
      drop(read_until_contains(&mut r3, b"master\r\n").await?);
      drop(read_until_contains(&mut w, b"master\r\n").await?);
      drop(read_until_contains(&mut r2, b"+OK\r\n").await?);

      // Failed command under OPTIN + CACHING YES does not consume CACHING YES; SINTER tracks keys.
      r3.write_all(b"SET p:str v\r\nSADD p:s1 a\r\nSADD p:s2 a\r\n".to_vec())
        .await
        .0?;
      drop(read_until_contains(&mut r3, b"+OK\r\n:1\r\n:1\r\n").await?);
      r3.write_all(
        b"CLIENT TRACKING ON OPTIN\r\nCLIENT CACHING YES\r\nHGET p:str f\r\nSINTER p:s1 p:s2\r\n"
          .to_vec(),
      )
      .await
      .0?;
      drop(read_until_contains(&mut r3, b"~1\r\n$1\r\na\r\n").await?);

      w.write_all(b"SADD p:s1 b\r\n".to_vec()).await.0?;
      drop(read_until_contains(&mut w, b":1\r\n").await?);
      let inv = read_until_contains(&mut r3, b"p:s1\r\n").await?;
      assert!(inv.windows(b"invalidate".len()).any(|s| s == b"invalidate"));

      // RESP2 subscribed PING returns ["pong", payload] and rejects arity > 1.
      r2.write_all(b"SUBSCRIBE p:ch\r\nPING hi\r\nPING a b\r\n".to_vec())
        .await
        .0?;
      let sub_pong = read_until_contains(&mut r2, b"-ERR ").await?;
      assert!(
        sub_pong
          .windows(b"*2\r\n$4\r\npong\r\n$2\r\nhi\r\n".len())
          .any(|s| { s == b"*2\r\n$4\r\npong\r\n$2\r\nhi\r\n" })
      );

      stop.abort();
      TestResult::Ok(())
    };

    let (srv_res, cli_res) = join(server, client).await;
    cli_res?;
    srv_res?;
    Ok(())
  })
}
