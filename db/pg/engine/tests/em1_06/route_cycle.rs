#[path = "../support/probe_store.rs"]
mod probe_store;

use core::str::from_utf8;

use anydb_base::crypto::sha256;
use anydb_mock_kv::spi::MockKvCluster;
use anydb_pg_engine::EngineCtx;
use anydb_rel_sys::GlobalNameRow;
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{COLOCATED_TAG, ShardKey, ordkey::encode_u64_arr, row_prefix, table_prefix};
use anydb_spi_tenant::sys_table_id;
use probe_store::{ProbeMetric, ProbeStore};

use super::{
  mail_schema::{
    TestForwardDestRow, TestForwardDestRowKey, TestForwardTokenIdxRow, seed_mock_tenant_row,
  },
  *,
};

async fn seed_forward_token_on<B: KvStore + Clone + 'static>(
  engine: &EngineCtx<B, support::TestPlane>,
  tid: TenantId,
  dest_norm: &str,
  raw_token: &[u8],
  expires_ms: u64,
) -> TestResult {
  let known_hash = sha256(raw_token).to_vec();
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestForwardDestRow::TABLE,
    )
    .await?;
  let mut row = TestForwardDestRow::get(
    &txn,
    &TestForwardDestRowKey {
      tenant_id: tid.get(),
      dest_norm: dest_norm.to_owned(),
    },
  )
  .await?
  .ok_or("missing forward dest")?;
  assert_eq!(row.verify_state, 0);
  row.verify_token_hash = known_hash.clone();
  TestForwardDestRow::put(&mut txn, &row).await?;
  TestForwardTokenIdxRow::put(
    &mut txn,
    &TestForwardTokenIdxRow {
      token_hash: known_hash,
      tenant_id: tid.get(),
      dest_norm: dest_norm.to_owned(),
      token_kind: 1,
      expires_ms,
      used_ms: 0,
    },
  )
  .await?;
  txn.commit().await?;
  Ok(())
}

/// Constant mirror of `anydb_mail_core::FWD_DEST_VERIFIED`.
const FWD_DEST_VERIFIED: u8 = 1;

/// Directly seeds a verified destination row for an address whose domain is bound to the
/// tenant, since `anydb.mail_forward_dest_set` intentionally rejects self-loop destinations.
async fn seed_verified_dest_row<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B, support::TestPlane>>,
  tid: TenantId,
  email: &str,
) -> TestResult {
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestForwardDestRow::TABLE,
    )
    .await?;
  TestForwardDestRow::put(
    &mut txn,
    &TestForwardDestRow {
      tenant_id: tid.get(),
      dest_norm: email.to_owned(),
      dest_id: 1,
      verify_token_hash: Vec::new(),
      verify_state: FWD_DEST_VERIFIED,
      token_expires_ms: 0,
      verify_outbox_id: 0,
      resend_window_start_ms: 0,
      resend_cnt: 0,
      last_sent_ms: 0,
      verified_ms: 0,
      verified_ip: String::new(),
      revoked_reason: 0,
      optout_cooldown_until_ms: 0,
      admin_bypass: false,
      created_ms: 0,
      updated_ms: 0,
    },
  )
  .await?;
  txn.commit().await?;
  Ok(())
}

async fn add_verified_dest<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B, support::TestPlane>>,
  sess: &mut EmbedSqlSession<B, support::TestPlane>,
  tid: TenantId,
  email: &str,
  token: &[u8],
  expires_ms: u64,
) -> TestResult {
  exec(
    sess,
    &format!("SELECT anydb.mail_forward_dest_set('{email}')"),
  )
  .await?;
  seed_forward_token_on(engine, tid, email, token, expires_ms).await?;
  let tok_str = from_utf8(token)?;
  let res = exec(
    sess,
    &format!("SELECT anydb.mail_forward_dest_verify('{email}', '{tok_str}')::text"),
  )
  .await?;
  assert!(cell(&res, 0, 0).contains("\"verified\":true"));
  Ok(())
}

async fn setup_probe_engine() -> Result<
  (
    Rc<EngineCtx<ProbeStore, support::TestPlane>>,
    Rc<ProbeMetric>,
  ),
  Box<dyn error::Error>,
> {
  let cfg = AnyDbConfig::default();
  let cluster = MockKvCluster::new();
  let keyspace = support::resolve_keyspace(&cluster, &cfg)?;
  let (store, metric) = ProbeStore::new(cluster.scoped(keyspace.clone()));
  let engine = Rc::new(EngineCtx::from_backend_with_keyspace_and_plane(
    store,
    keyspace,
    Rc::new(support::TestPlane::new()),
    &cfg,
  )?);
  let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
  engine.register_static_schemas(&pg_schemas);
  engine.register_static_schemas(TEST_MAIL_TABLE_LI);
  Ok((engine, metric))
}

#[test]
fn mail_route_set_rejects_self_loop_wildcard_cycle_and_depth_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org, db, alice) = engine
      .seed("cycle_org", "cycle_db", "alice", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org, db, alice)?.identity,
    );

    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('dom-a.example', 'recv_only')",
    )
    .await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('dom-b.example', 'recv_only')",
    )
    .await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_domain_bind('dom-c.example', 'recv_only')",
    )
    .await?;

    let exp_ms = base_ms + 3_600_000;
    let bound_domains = ["dom-a.example", "dom-b.example", "dom-c.example"];
    for (idx, addr) in [
      "a@dom-a.example",
      "a+tag@dom-a.example",
      "wild@dom-a.example",
      "c@dom-a.example",
      "b@dom-b.example",
      "c@dom-c.example",
      "t3@dom-c.example",
      "ext@remote.example",
      "h1@dom-b.example",
      "h2@dom-b.example",
      "h3@dom-b.example",
      "h4@dom-b.example",
      "h5@dom-b.example",
      "h6@dom-b.example",
      "h7@dom-b.example",
      "h8@dom-b.example",
    ]
    .into_iter()
    .enumerate()
    {
      let domain = addr.rsplit_once('@').map_or("", |(_, domain)| domain);
      if bound_domains.contains(&domain) {
        seed_verified_dest_row(&engine, tid, addr).await?;
      } else {
        let tok = format!("cycle-tok-{idx}");
        add_verified_dest(&engine, &mut sess, tid, addr, tok.as_bytes(), exp_ms).await?;
      }
    }

    // 1. Direct exact, plus_prefix, and catch_all self-loops must be rejected with zero writes.
    let Err(err_self) = try_exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-a.example', 10, 'exact', 'a', 'forward', 'a@dom-a.example')",
    )
    .await
    else {
      return Err("expected direct self-loop rejection".into());
    };
    assert_eq!(err_self.sqlstate, "55000");

    let Err(err_plus) = try_exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-a.example', 10, 'plus_prefix', 'a', 'forward', 'a+tag@dom-a.example')",
    )
    .await
    else {
      return Err("expected plus_prefix self-loop rejection".into());
    };
    assert_eq!(err_plus.sqlstate, "55000");

    let Err(err_catch_all) = try_exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-a.example', 99, 'catch_all', '*', 'forward', 'wild@dom-a.example')",
    )
    .await
    else {
      return Err("expected catch_all self-loop rejection".into());
    };
    assert_eq!(err_catch_all.sqlstate, "55000");

    let routes_0 = exec(&mut sess, "SELECT count(*) FROM anydb.mail_route").await?;
    assert_eq!(cell(&routes_0, 0, 0), "0");

    // 2. Legitimate acyclic forwards succeed.
    exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-a.example', 10, 'exact', 'a', 'forward', 'b@dom-b.example')",
    )
    .await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-a.example', 20, 'exact', 'c', 'forward', 'ext@remote.example')",
    )
    .await?;
    let routes_2 = exec(&mut sess, "SELECT count(*) FROM anydb.mail_route").await?;
    assert_eq!(cell(&routes_2, 0, 0), "2");

    // 3. Closing a 2-hop cycle `b@dom-b -> a@dom-a -> b@dom-b` is rejected with zero writes.
    let Err(err_cycle) = try_exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-b.example', 10, 'exact', 'b', 'forward', 'a@dom-a.example')",
    )
    .await
    else {
      return Err("expected 2-hop cycle rejection".into());
    };
    assert_eq!(err_cycle.sqlstate, "55000");

    // 4. Closing a 3-hop cycle `a@dom-a -> b@dom-b -> t3@dom-c -> a@dom-a` is also rejected.
    exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-b.example', 15, 'exact', 'b', 'forward', 't3@dom-c.example')",
    )
    .await?;
    let Err(err_cycle3) = try_exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-c.example', 15, 'exact', 't3', 'forward', 'a@dom-a.example')",
    )
    .await
    else {
      return Err("expected 3-hop cycle rejection".into());
    };
    assert_eq!(err_cycle3.sqlstate, "55000");

    let routes_before_depth = exec(&mut sess, "SELECT count(*) FROM anydb.mail_route").await?;
    assert_eq!(cell(&routes_before_depth, 0, 0), "3");

    // 5. Chain up to 8 hops (`h8 -> h7 -> ... -> h1 -> ext`) succeeds; 9th hop (`h9 -> h8`) fails.
    exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-b.example', 30, 'exact', 'h1', 'forward', 'ext@remote.example')",
    )
    .await?;
    for step in 2_u32..=8 {
      let prev = step - 1;
      let prio = 30 + step;
      exec(
        &mut sess,
        &format!(
          "SELECT anydb.mail_route_set('dom-b.example', {prio}, 'exact', 'h{step}', 'forward', 'h{prev}@dom-b.example')"
        ),
      )
      .await?;
    }
    let Err(err_depth) = try_exec(
      &mut sess,
      "SELECT anydb.mail_route_set('dom-b.example', 40, 'exact', 'h9', 'forward', 'h8@dom-b.example')",
    )
    .await
    else {
      return Err("expected depth-limit rejection".into());
    };
    assert_eq!(err_depth.sqlstate, "55000");

    let routes_final = exec(&mut sess, "SELECT count(*) FROM anydb.mail_route").await?;
    assert_eq!(cell(&routes_final, 0, 0), "11");

    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn mail_route_set_isolates_cross_tenant_cycle_dfs_and_scopes_prefix_scan() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let (engine, metric) = setup_probe_engine().await?;

    let (org_b, db_b, bob) = engine
      .seed("iso_org_b", "iso_db_b", "bob", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org_b, base_ms).await?;
    let tid_b = TenantId::new(org_b.tenant_id).ok_or("missing tid_b")?;
    let mut sess_b = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_b, db_b, bob)?.identity,
    );

    exec(&mut sess_b, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut sess_b,
      "SELECT anydb.mail_domain_bind('dom-b.example', 'recv_only')",
    )
    .await?;
    exec(
      &mut sess_b,
      "SELECT anydb.mail_domain_bind('loop-b.example', 'recv_only')",
    )
    .await?;

    let exp_ms = base_ms + 3_600_000;
    let bound_domains_b = ["dom-b.example", "loop-b.example"];
    for (idx, addr) in [
      "victim@dom-b.example",
      "hop1@dom-b.example",
      "hop2@loop-b.example",
      "ext@remote.example",
      "d1@dom-b.example",
      "d2@dom-b.example",
      "d3@dom-b.example",
      "d4@dom-b.example",
      "d5@dom-b.example",
      "d6@dom-b.example",
      "d7@dom-b.example",
      "d8@dom-b.example",
    ]
    .into_iter()
    .enumerate()
    {
      let domain = addr.rsplit_once('@').map_or("", |(_, domain)| domain);
      if bound_domains_b.contains(&domain) {
        seed_verified_dest_row(&engine, tid_b, addr).await?;
      } else {
        let tok = format!("iso-b-tok-{idx}");
        add_verified_dest(&engine, &mut sess_b, tid_b, addr, tok.as_bytes(), exp_ms).await?;
      }
    }

    // Tenant B configures multi-hop routes and an 8-hop chain inside Tenant B's shard.
    exec(
      &mut sess_b,
      "SELECT anydb.mail_route_set('dom-b.example', 10, 'exact', 'victim', 'forward', 'hop1@dom-b.example')",
    )
    .await?;
    exec(
      &mut sess_b,
      "SELECT anydb.mail_route_set('dom-b.example', 11, 'exact', 'hop1', 'forward', 'hop2@loop-b.example')",
    )
    .await?;
    exec(
      &mut sess_b,
      "SELECT anydb.mail_route_set('loop-b.example', 12, 'exact', 'hop2', 'forward', 'ext@remote.example')",
    )
    .await?;
    exec(
      &mut sess_b,
      "SELECT anydb.mail_route_set('dom-b.example', 21, 'exact', 'd1', 'forward', 'ext@remote.example')",
    )
    .await?;
    for step in 2_u32..=8 {
      let prev = step - 1;
      let prio = 20 + step;
      exec(
        &mut sess_b,
        &format!(
          "SELECT anydb.mail_route_set('dom-b.example', {prio}, 'exact', 'd{step}', 'forward', 'd{prev}@dom-b.example')"
        ),
      )
      .await?;
    }

    let (org_a, db_a, alice) = engine
      .seed("iso_org_a", "iso_db_a", "alice", TimeoutCeiling::default())
      .await?;
    seed_mock_tenant_row(&engine, &org_a, base_ms).await?;
    let tid_a = TenantId::new(org_a.tenant_id).ok_or("missing tid_a")?;
    let mut sess_a = EmbedSqlSession::new(
      Rc::clone(&engine),
      try_auth_lookup(org_a, db_a, alice)?.identity,
    );

    exec(&mut sess_a, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_bind('dom-a.example', 'recv_only')",
    )
    .await?;
    exec(
      &mut sess_a,
      "SELECT anydb.mail_domain_bind('dom-a2.example', 'recv_only')",
    )
    .await?;
    let bound_domains_a = ["dom-a.example", "dom-a2.example"];
    for (idx, addr) in [
      "victim@dom-b.example",
      "d8@dom-b.example",
      "unruled@no-such-domain.example",
      "a2@dom-a2.example",
      "a1@dom-a.example",
    ]
    .into_iter()
    .enumerate()
    {
      let domain = addr.rsplit_once('@').map_or("", |(_, domain)| domain);
      if bound_domains_a.contains(&domain) {
        seed_verified_dest_row(&engine, tid_a, addr).await?;
      } else {
        let tok = format!("iso-a-tok-{idx}");
        add_verified_dest(&engine, &mut sess_a, tid_a, addr, tok.as_bytes(), exp_ms).await?;
      }
    }
    exec(
      &mut sess_a,
      "SELECT anydb.mail_route_set('dom-a2.example', 10, 'exact', 'a2', 'forward', 'a1@dom-a.example')",
    )
    .await?;

    let shard_a = ShardKey::from_u64(tid_a.get());
    let route_rule_row_prefix_a = row_prefix(true, shard_a.as_slice(), sys_table_id::MAIL_ROUTE_RULE)?;
    let dom_a_row = exec(
      &mut sess_a,
      "SELECT domain_id FROM anydb.mail_domain WHERE domain_norm = 'dom-a.example'",
    )
    .await?;
    let dom_a_id: u64 = cell(&dom_a_row, 0, 0).parse()?;
    let mut dom_a_rule_prefix = route_rule_row_prefix_a.clone();
    dom_a_rule_prefix.extend_from_slice(&encode_u64_arr(dom_a_id));

    let shard_b = ShardKey::from_u64(tid_b.get());
    let mut shard_b_prefix = Vec::with_capacity(2 + shard_b.len());
    shard_b_prefix.push(COLOCATED_TAG);
    shard_b_prefix.push(shard_b.len() as u8);
    shard_b_prefix.extend_from_slice(shard_b.as_slice());
    let global_name_prefix = table_prefix(false, &[], GlobalNameRow::TABLE)?;

    // Observe every KV read issued when Tenant A routes into Tenant B's domain.
    metric.reset();
    let foreign_out = exec(
      &mut sess_a,
      "SELECT anydb.mail_route_set('dom-a.example', 10, 'exact', 'in', 'forward', 'victim@dom-b.example')::text",
    )
    .await?;
    let deep_foreign_out = exec(
      &mut sess_a,
      "SELECT anydb.mail_route_set('dom-a.example', 11, 'exact', 'deep', 'forward', 'd8@dom-b.example')::text",
    )
    .await?;
    let get_keys = metric.get_key_li.borrow().clone();
    let scan_ranges = metric.scan_range_li.borrow().clone();

    assert!(
      !get_keys
        .iter()
        .any(|key| key.starts_with(&shard_b_prefix) || key.starts_with(&global_name_prefix)),
      "cross-tenant forward route must never point-read Tenant B's shard or global_name"
    );
    assert!(
      !scan_ranges.iter().any(|(start, end)| {
        start.starts_with(&shard_b_prefix)
          || end.starts_with(&shard_b_prefix)
          || start.starts_with(&global_name_prefix)
      }),
      "cross-tenant forward route must never scan Tenant B's shard or global_name"
    );

    let route_rule_scans: Vec<_> = scan_ranges
      .iter()
      .filter(|(start, _)| start.starts_with(&route_rule_row_prefix_a))
      .collect();
    assert!(
      !route_rule_scans.is_empty(),
      "expected at least one MAIL_ROUTE_RULE prefix scan for Tenant A's domain"
    );
    assert!(
      route_rule_scans
        .iter()
        .all(|(start, _)| start.starts_with(&dom_a_rule_prefix)),
      "MAIL_ROUTE_RULE scan must begin at dom-a's domain_id prefix instead of scanning the shard"
    );

    // Return payload matches forwarding to an external domain with no rules.
    let external_out = exec(
      &mut sess_a,
      "SELECT anydb.mail_route_set('dom-a.example', 10, 'exact', 'ext', 'forward', 'unruled@no-such-domain.example')::text",
    )
    .await?;
    let foreign_json = cell(&foreign_out, 0, 0);
    let deep_foreign_json = cell(&deep_foreign_out, 0, 0);
    let external_json = cell(&external_out, 0, 0);
    for body in [&foreign_json, &deep_foreign_json, &external_json] {
      assert!(body.contains(&format!("\"domain_id\":{dom_a_id}")));
      assert!(body.contains("\"match_kind\":0"));
      assert!(body.contains("\"action\":1"));
      assert!(body.contains("\"enabled\":true"));
    }

    // Intra-tenant cycle detection via dom-a2 -> dom-a -> dom-a2 stays intact.
    let Err(intra_cycle_err) = try_exec(
      &mut sess_a,
      "SELECT anydb.mail_route_set('dom-a.example', 12, 'exact', 'a1', 'forward', 'a2@dom-a2.example')",
    )
    .await
    else {
      return Err("expected intra-tenant cycle rejection".into());
    };
    assert_eq!(intra_cycle_err.sqlstate, "55000");

    Ok::<(), Box<dyn error::Error>>(())
  }))
}

#[test]
fn gv2_30_sha256_forward_token_cross_end_and_64hex_verify() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Verify NIST FIPS 180-4 SHA-256 test vector matches standard sha256.
    assert_eq!(
      sha256(b"abc"),
      [
        0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22,
        0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00,
        0x15, 0xad,
      ]
    );

    let base_ms: u64 = 1_750_000_000_000;
    let _ = try_set_wall_clock_us(base_ms * 1000);
    let engine = setup_engine().await?;
    let (org, db, role) = engine
      .seed(
        "gv230",
        "gv230_db",
        "gv230_admin",
        TimeoutCeiling::default(),
      )
      .await?;
    seed_mock_tenant_row(&engine, &org, base_ms).await?;
    let tid = TenantId::new(org.tenant_id).ok_or("missing tid")?;
    let mut sess =
      EmbedSqlSession::new(Rc::clone(&engine), try_auth_lookup(org, db, role)?.identity);
    exec(&mut sess, "SELECT anydb.mail_enable()").await?;
    exec(
      &mut sess,
      "SELECT anydb.mail_forward_dest_set('cross@ext.example')",
    )
    .await?;

    // Cross-end simulation: 32 random bytes stored as SHA-256 digest and verified via 64-hex token.
    let raw_tok: [u8; 32] = [0x4b; 32];
    let hex_tok: String = raw_tok.iter().map(|b| format!("{b:02x}")).collect();
    seed_forward_token_on(
      &engine,
      tid,
      "cross@ext.example",
      &raw_tok,
      base_ms + 3_600_000,
    )
    .await?;

    let wrong_hex: String = [0x4c_u8; 32].iter().map(|b| format!("{b:02x}")).collect();
    let Err(bad_err) = try_exec(
      &mut sess,
      &format!("SELECT anydb.mail_forward_dest_verify('cross@ext.example', '{wrong_hex}')"),
    )
    .await
    else {
      return Err("expected wrong-token rejection".into());
    };
    assert_eq!(bad_err.sqlstate, "42501");

    let ok = exec(
      &mut sess,
      &format!("SELECT anydb.mail_forward_dest_verify('cross@ext.example', '{hex_tok}')::text"),
    )
    .await?;
    assert!(cell(&ok, 0, 0).contains("\"verified\":true"));

    Ok(())
  }))
}
