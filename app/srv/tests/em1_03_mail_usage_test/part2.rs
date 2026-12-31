use super::*;

#[test]
fn em1_03_live_mail_bridge_ring_flushes_on_shutdown() -> TestResult {
  let smtp_port = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?
    .local_addr()?
    .port();
  let preloaded = PreloadedServices {
    dkim_keyring: Some(DkimKeyring::with_key(1, [0x5a_u8; 32])),
    mail: Some(MailServerConfig {
      hostname: String::from("mx.em103.example"),
      port_li: vec![smtp_port],
      bucket_resource_id: Some(11),
      ..MailServerConfig::default()
    }),
    ..PreloadedServices::default()
  };

  run_rt(async move {
    let (kv, obj) = (MemKvStore::new(), MemObjStore::new());
    let tp = TenantPlane::new(kv.clone())?;
    tp.bootstrap_root(EngineMask::ALL).await?;
    init_root_mail_base(kv.clone(), obj.clone(), "em103-base.example", 10).await?;
    let child = tp
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "live-org", None)
      .await?;
    let tid = TenantId::new(child.tenant_id).ok_or("tid")?;
    let mp = MailPlane::new(kv.clone(), obj.clone())?
      .with_dkim_keyring(preloaded.dkim_keyring.clone().ok_or("dkim")?);
    let base = mp
      .cname_base_by_name(TenantId::ROOT, "em103-base.example")
      .await?
      .ok_or("base")?
      .base_id;
    let _ = mp
      .create_ip_pool(TenantId::ROOT, "default", true, true, 11)
      .await?;
    let _ = seed_mail_domain_inbox(&mp, tid, "live.example", base, 0).await?;
    let stop = Shutdown::new();
    let opt = PreloadedSpawnOpt {
      preloaded: &preloaded,
      enable_dns: false,
      enable_mail: true,
      gate: None,
    };
    let handles = spawn_core_services_preloaded(kv.clone(), Some(obj), &stop, opt)?;
    spawn_blocking(move || {
      send_smtp_accept_and_reject(smtp_port, "inbox@live.example", "missing@live.example")
    })
    .await??;
    stop.trigger();
    for h in handles {
      h.await??;
    }
    let r = query_mail_usage_subtree(&kv, tid).await?;
    assert_eq!(r.total.req_cnt, 2);
    assert!(r.total.in_byte > 0 && r.by_domain.len() == 1 && r.by_domain[0].2.req_cnt == 2);
    Ok(())
  })
}

#[test]
fn em1_03_cross_db_snapshot_and_subtree_isolation() -> TestResult {
  run_rt(async {
    let cluster = MockKvCluster::new();
    let pg_cfg = AnyDbConfig::default();
    let sys_cfg = AnyDbConfig {
      shared: SharedEngineCfg {
        keyspace: String::from("anydb_sys_em103"),
        ..SharedEngineCfg::default()
      },
      ..AnyDbConfig::default()
    };
    let pg_ks = support::resolve_keyspace(&cluster, &pg_cfg)?;
    let sys_ks = support::resolve_keyspace(&cluster, &sys_cfg)?;
    let pg_client = cluster.scoped(pg_ks.clone());
    let sys_client = cluster.scoped(sys_ks.clone());
    let sys_plane = TenantPlane::new(sys_client.clone()).map_err(|e| e.to_string())?;
    let engine = Rc::new(EngineCtx::from_backends_with_keyspace_and_plane(
      pg_client,
      pg_ks,
      sys_client.clone(),
      sys_ks,
      Rc::new(sys_plane),
      &pg_cfg,
    )?);
    let pg_schemas: Vec<_> = PgModule.static_schema_li().iter().collect();
    engine.register_static_schemas(&pg_schemas);
    let root_meta = engine
      .tenant_plane()
      .bootstrap_root(EngineMask::ALL)
      .await?;
    let mut root_sess = mk_db_admin_sess(&engine, &root_meta, "sys_db", "root_admin").await?;
    let (parent_a, mut sess_a) = seed_sess(&engine, "parent_a", "db_a", "pa_admin").await?;
    let mut sess_b = mk_db_admin_sess(&engine, &parent_a, "db_b", "pa_admin_b").await?;
    let (parent_b, mut pb_sess) = seed_sess(&engine, "parent_b", "db_pb", "pb_admin").await?;
    let (tid_pa, tid_pb, tp) = (
      TenantId::new(parent_a.tenant_id).ok_or("pa")?,
      TenantId::new(parent_b.tenant_id).ok_or("pb")?,
      engine.tenant_plane(),
    );
    let (child_a1, tid_ca1) = mk_child(tp, tid_pa, "child_a1").await?;
    let (_, tid_ca2) = mk_child(tp, tid_pa, "child_a2").await?;
    let (_, tid_ga1) = mk_child(tp, tid_ca1, "grand_a1").await?;
    let (_, tid_cb1) = mk_child(tp, tid_pb, "child_b1").await?;
    let mut ca1_sess = mk_db_admin_sess(&engine, &child_a1, "db_ca1", "ca1_admin").await?;
    let mut b_old = MailUsageBatch::default();
    put_s(&mut b_old, tid_ca1, (21, 31), (4, 400, 100), 2);
    put_s(&mut b_old, tid_pa, (11, 30), (3, 900, 0), 3);
    flush_mail_usage_batch(&sys_client, &b_old).await?;
    assert_eq!(fold_mail_usage_to_rollup(&sys_client, 5).await?, 6);
    let mut b_live = MailUsageBatch::default();
    put_s(&mut b_live, tid_pa, (11, 30), (2, 0, 450), 8);
    put_s(&mut b_live, tid_ga1, (22, 31), (2, 0, 250), 8);
    put_s(&mut b_live, tid_ca2, (23, 32), (3, 300, 50), 8);
    put_s(&mut b_live, tid_pb, (41, 51), (9, 999, 999), 8);
    put_s(&mut b_live, tid_cb1, (42, 52), (7, 777, 777), 8);
    flush_mail_usage_batch(&sys_client, &b_live).await?;
    let d_sql = "SELECT req_cnt, in_byte, out_byte FROM anydb.usage_delta WHERE engine_id = 9 AND subject_kind = 3";
    let r_sql = "SELECT req_cnt, in_byte, out_byte FROM anydb.usage_rollup WHERE engine_id = 9 AND subject_kind = 3";
    assert_eq!(
      exec_ok(&mut sess_a, d_sql).await?,
      exec_ok(&mut sess_b, d_sql).await?
    );
    assert_eq!(
      exec_ok(&mut sess_a, r_sql).await?,
      exec_ok(&mut sess_b, r_sql).await?
    );
    let _ = exec_ok(&mut sess_a, "BEGIN ISOLATION LEVEL REPEATABLE READ").await?;
    let snap_before = exec_ok(&mut sess_a, d_sql).await?;
    let mut b_extra = MailUsageBatch::default();
    put_s(&mut b_extra, tid_pa, (11, 30), (1, 100, 0), 9);
    flush_mail_usage_batch(&sys_client, &b_extra).await?;
    assert_eq!(exec_ok(&mut sess_a, d_sql).await?, snap_before);
    let _ = exec_ok(&mut sess_a, "COMMIT").await?;
    assert_eq!(exec_ok(&mut sess_a, d_sql).await?.len(), 2);
    let sub = query_mail_usage_subtree(&sys_client, tid_pa).await?;
    assert_eq!(sub.tenant_ids, [tid_pa, tid_ca1, tid_ca2, tid_ga1]);
    let t = sub.total;
    assert_eq!(
      (
        t.req_cnt,
        t.delta_req_cnt,
        t.rollup_req_cnt,
        t.in_byte,
        t.out_byte
      ),
      (15, 8, 7, 1700, 850)
    );
    assert_eq!(
      collect_tenant_subtree(&sys_client, tid_ca1).await?,
      [tid_ca1, tid_ga1]
    );
    let sc = query_mail_usage_scoped(&sys_client, tid_pa, tid_ca1).await?;
    assert_eq!(sc.total.req_cnt, 6);
    for (c, t) in [
      (tid_ca1, tid_pa),
      (tid_ca1, tid_ca2),
      (tid_pa, tid_pb),
      (tid_ca1, tid_cb1),
    ] {
      assert!(matches!(
        query_mail_usage_scoped(&sys_client, c, t).await,
        Err(MailSrvErr::PermissionDenied)
      ));
    }
    let q_cnt =
      "SELECT DISTINCT tenant_id FROM anydb.usage_delta WHERE engine_id = 9 ORDER BY tenant_id";
    assert_eq!(exec_ok(&mut root_sess, q_cnt).await?.len(), 5);
    let q = format!(
      "SELECT req_cnt FROM anydb.usage_delta WHERE engine_id = 9 AND tenant_id = {}",
      tid_pb.get()
    );
    assert!(exec_ok(&mut sess_a, &q).await?.is_empty());
    for bad in [tid_pa, tid_ca2] {
      let q = format!(
        "SELECT req_cnt FROM anydb.usage_delta WHERE engine_id = 9 AND tenant_id = {}",
        bad.get()
      );
      assert!(exec_ok(&mut ca1_sess, &q).await?.is_empty());
    }
    assert_eq!(exec_ok(&mut ca1_sess, r_sql).await?[0], ["4", "400", "100"]);
    assert_eq!(exec_ok(&mut pb_sess, d_sql).await?[0], ["9", "999", "999"]);
    Ok(())
  })
}

#[test]
fn em1_03_mail_bridge_loop_folds_sealed_hour_to_rollup() -> TestResult {
  run_rt(async {
    let kv = MemKvStore::new();
    let tid = TenantId::new(7).ok_or("tid")?;
    let mut b = MailUsageBatch::default();
    put_s(&mut b, tid, (1, 2), (2, 30, 40), 4);
    flush_mail_usage_batch(&kv, &b).await?;
    let mut st = MailUsageFoldState::default();
    let h = MAIL_USAGE_HOUR_MS;
    assert_eq!(fold_sealed_mail_usage(&kv, &mut st, h * 5).await?, 3);
    assert_eq!(fold_sealed_mail_usage(&kv, &mut st, h * 5 + 1).await?, 0);
    assert_kv_mail(&kv, true, 0, tid, (1, 2), Some((2, 30, 40))).await?;
    Ok(())
  })
}
