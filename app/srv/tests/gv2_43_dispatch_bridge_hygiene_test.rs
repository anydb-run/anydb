//! Regression tests for `GV2_43`: `mail_bridge` single-ring bounded overflow,
//! `hot_refresh` explicit `NetClass::Public` rejection vs mTLS reconnect, and unified
//! `offset_peer_addr` / `resolve_peer_net_class` helpers.

#[cfg(feature = "mail_send")]
mod mail_bridge_hygiene {
  use core::cell::RefCell;
  use std::{error::Error as StdError, rc::Rc};

  use anydb_mail_server::{
    MAIL_USAGE_HOUR_MS, MAIL_USAGE_SUBJECT_TENANT, MailUsageBatch, MailUsageBucketKey,
    MailUsageDelta, MailUsagePoint, MailUsageSink,
  };
  use anydb_spi_type::TenantId;
  use anydb_srv::service::{MailBridgeUsageSink, fold_delta_into_bounded_overflow};
  use hio_chan::spsc;

  fn tenant_delta(
    tenant_id: u64,
    msg_cnt: u64,
    in_byte: u64,
    out_byte: u64,
    now_ms: u64,
  ) -> Result<MailUsageDelta, Box<dyn StdError>> {
    let tenant_id =
      TenantId::new(tenant_id).ok_or_else(|| Box::<dyn StdError>::from("non-zero tenant id"))?;
    Ok(MailUsageDelta {
      tenant_id,
      domain_id: 0,
      quota_group_id: 0,
      point: MailUsagePoint::InboundAccept,
      msg_cnt,
      in_byte,
      out_byte,
      now_ms,
    })
  }

  fn tenant_key(tenant_id: u64, now_ms: u64) -> MailUsageBucketKey {
    MailUsageBucketKey {
      tenant_id,
      subject_kind: MAIL_USAGE_SUBJECT_TENANT,
      subject_id: tenant_id,
      hour_ts: now_ms / MAIL_USAGE_HOUR_MS,
    }
  }

  #[test]
  fn bounded_overflow_drops_unseen_keys_and_preserves_existing_increments()
  -> Result<(), Box<dyn StdError>> {
    let ts = MAIL_USAGE_HOUR_MS;
    let (tx, rx) = spsc::bounded_local_async::<MailUsageDelta>(2);
    let overflow = Rc::new(RefCell::new(MailUsageBatch::default()));
    let sink = MailBridgeUsageSink::new(tx, Rc::clone(&overflow), 2);

    // Fill the single sender ring first; no intermediate local ring exists.
    sink.record(tenant_delta(1, 1, 10, 0, ts)?);
    sink.record(tenant_delta(2, 1, 20, 0, ts)?);
    assert!(overflow.borrow().is_empty());

    // Overflow up to cap = 2 accepts two distinct tenant buckets.
    sink.record(tenant_delta(1, 2, 200, 5, ts)?);
    sink.record(tenant_delta(2, 1, 100, 0, ts)?);
    assert_eq!(overflow.borrow().len(), 2);

    // Unseen tenant 3 is rejected once overflow hits cap, without dropping existing updates.
    sink.record(tenant_delta(3, 9, 999, 99, ts)?);
    assert_eq!(overflow.borrow().len(), 2);
    assert!(!overflow.borrow().contains_key(&tenant_key(3, ts)));

    // Existing tenant 1 must still accumulate in-place while overflow is at cap.
    sink.record(tenant_delta(1, 5, 555, 77, ts)?);
    let guard = overflow.borrow();
    assert_eq!(guard.len(), 2);
    let t1 = guard
      .get(&tenant_key(1, ts))
      .ok_or_else(|| Box::<dyn StdError>::from("existing tenant 1 bucket preserved"))?;
    assert_eq!(t1.req_cnt, 7);
    assert_eq!(t1.in_byte, 755);
    assert_eq!(t1.out_byte, 82);
    drop(guard);

    // Direct bounded-helper check mirrors the exact invariant when capacity is reached.
    let mut batch = MailUsageBatch::default();
    fold_delta_into_bounded_overflow(&mut batch, &tenant_delta(10, 1, 1, 0, ts)?, 1);
    assert_eq!(batch.len(), 1);
    fold_delta_into_bounded_overflow(&mut batch, &tenant_delta(11, 2, 2, 0, ts)?, 1);
    assert_eq!(batch.len(), 1);
    assert!(!batch.contains_key(&tenant_key(11, ts)));
    fold_delta_into_bounded_overflow(&mut batch, &tenant_delta(10, 3, 4, 5, ts)?, 1);
    let b10 = batch
      .get(&tenant_key(10, ts))
      .ok_or_else(|| Box::<dyn StdError>::from("tenant 10 present"))?;
    assert_eq!((b10.req_cnt, b10.in_byte, b10.out_byte), (4, 5, 5));

    // Single SPSC ring still holds the first two queued deltas in FIFO order.
    let first = rx
      .try_recv()
      .map_err(|_| Box::<dyn StdError>::from("first queued delta"))?;
    let second = rx
      .try_recv()
      .map_err(|_| Box::<dyn StdError>::from("second queued delta"))?;
    let t1 = TenantId::new(1).ok_or("t1")?;
    let t2 = TenantId::new(2).ok_or("t2")?;
    assert_eq!(first.tenant_id, t1);
    assert_eq!(second.tenant_id, t2);
    assert!(rx.try_recv().is_err());
    Ok(())
  }
}

#[cfg(feature = "quic-mtls")]
mod net_class_helper_hygiene {
  use std::{
    error::Error as StdError,
    net::{IpAddr, Ipv4Addr, SocketAddr},
  };

  use anydb_spi_type::{NetClass, NodeEndpoint, NodeEndpointSet, PlaneMask, offset_peer_addr};
  use anydb_srv::server::peer_mtls::resolve_peer_net_class;

  #[test]
  fn resolve_peer_net_class_matches_advertised_public_endpoint_with_offset()
  -> Result<(), Box<dyn StdError>> {
    let base = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 41_000);
    let other_base = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 42_000);
    let ep = NodeEndpoint::new(base, NetClass::Public, PlaneMask::BULK, 0, 100)?;
    let ep_set = NodeEndpointSet::single(ep)?;

    let obj_addr = offset_peer_addr(base, 1);
    assert_eq!(obj_addr.port(), 41_001);
    assert_eq!(
      resolve_peer_net_class(obj_addr, Some(&ep_set), 1),
      NetClass::Public
    );
    assert_eq!(
      resolve_peer_net_class(offset_peer_addr(other_base, 1), Some(&ep_set), 1),
      NetClass::Private
    );
    Ok(())
  }
}

#[cfg(all(
  feature = "role-obj",
  any(feature = "role-consensus", feature = "role-kv")
))]
mod hot_refresh_hygiene {
  use std::{
    error::Error as StdError,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    rc::Rc,
  };

  use anydb_cluster_topo::TopoSnapshot;
  use anydb_mock_obj::MemObjStore;
  use anydb_obj_server::{ObjPeerConn, ObjRpcServer};
  use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
  use anydb_spi_type::{
    DeadlineMs, Locality, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, NodeId,
    PlaneMask as SpiPlaneMask, TopoVer, offset_peer_addr,
  };
  use anydb_srv::{error::Error as SrvError, server::node_obj::ObjPeerHotRefresher};
  use hio::{PlatDriver, Runtime, current_net_core, spawn_local};
  use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
  use hio_rpc::{PathMeta, PlaneMask};
  use memento_hash::{NodeRing, NodeRingSnapshot};

  fn v4_loopback() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
  }

  fn plain_ep(route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn StdError>> {
    Ok(PlainEndpoint::bind(
      current_net_core(),
      v4_loopback(),
      PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
    )?)
  }

  fn make_snap(
    ver: u64,
    base_addr: SocketAddr,
    net_class: SpiNetClass,
  ) -> Result<TopoSnapshot, Box<dyn StdError>> {
    let ep = NodeEndpoint::new(
      base_addr,
      net_class,
      SpiPlaneMask::DATA | SpiPlaneMask::BULK,
      0,
      100,
    )?;
    let member = MemberInfo {
      id: NodeId::new(1),
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: NodeEndpointSet::single(ep)?,
      state: MemberState::Active,
      roles: NodeRoleMask::DATA,
      ready_roles: NodeRoleMask::DATA,
      ver: TopoVer(ver),
      last_seen_ms: DeadlineMs(1),
    };
    let member_li = vec![member];
    let ring = ring_for(&member_li)?;
    Ok(TopoSnapshot {
      ver: TopoVer(ver),
      tombstone_gc_ver: TopoVer(0),
      ring,
      member_li,
      shard_override_li: Vec::new(),
      shard_tombstone_li: Vec::new(),
      prefix_override_li: Vec::new(),
      prefix_tombstone_li: Vec::new(),
      shard_max_epoch_li: Vec::new(),
    })
  }

  /// Builds the ring snapshot that `TopoView::install_snapshot` requires for the
  /// active `DATA`-ready members of a synthetic snapshot.
  fn ring_for(member_li: &[MemberInfo]) -> Result<Option<NodeRingSnapshot>, Box<dyn StdError>> {
    let mut id_li: Vec<memento_hash::NodeId> = member_li
      .iter()
      .filter(|m| m.is_role_routable(NodeRoleMask::DATA))
      .map(|m| memento_hash::NodeId(m.id.0))
      .collect();
    if id_li.is_empty() {
      return Ok(None);
    }
    id_li.sort_unstable();
    Ok(Some(NodeRing::new(&id_li)?.snapshot()))
  }

  #[test]
  fn plain_refresher_rejects_public_endpoint_explicitly() -> Result<(), Box<dyn StdError>> {
    let rt = Runtime::new()?;
    rt.block_on(Box::pin(async {
      let ep_a = plain_ep(10)?;
      let addr_a = ep_a.local_addr()?;
      let srv_a = Rc::new(ObjRpcServer::new(ep_a, MemObjStore::new()));
      let srv_a_run = Rc::clone(&srv_a);
      let _task_a = spawn_local(async move {
        let _ = srv_a_run.serve().await;
      });

      let cli_ep = Rc::new(plain_ep(11)?);
      let conn_a = cli_ep.connect(addr_a).await?;
      let peer_conn = Rc::new(ObjPeerConn::with_bulk_conns(
        Rc::clone(&cli_ep),
        vec![(
          PathMeta::new(addr_a)
            .with_planes(PlaneMask::BULK)
            .with_weight(100),
          conn_a,
        )],
      )?);

      let mut refresher = ObjPeerHotRefresher::new(0, vec![(vec![addr_a], Rc::clone(&peer_conn))]);
      let base_a = SocketAddr::new(addr_a.ip(), addr_a.port() - 1);
      assert_eq!(offset_peer_addr(base_a, 1), addr_a);

      // First bind member 1 on a Private endpoint cleanly.
      let bind_cnt = refresher.install_snapshot(&make_snap(1, base_a, SpiNetClass::Private)?)?;
      assert_eq!(bind_cnt, 1);

      // Transitioning Plain ObjPeerConn to a Public endpoint must fail explicitly.
      let base_pub = SocketAddr::new(addr_a.ip(), 45_000);
      let err = refresher
        .install_snapshot(&make_snap(2, base_pub, SpiNetClass::Public)?)
        .err()
        .ok_or_else(|| Box::<dyn StdError>::from("plain refresher must reject Public endpoint"))?;
      assert!(matches!(err, SrvError::Invalid(_)));
      assert_eq!(peer_conn.bulk_slot_views()[0].meta.addr, addr_a);

      srv_a.begin_drain();
      Ok::<(), Box<dyn StdError>>(())
    }))?;
    Ok(())
  }

  #[cfg(feature = "quic-mtls")]
  mod mtls_upgrade {
    use core::time::Duration;
    use std::{
      env::temp_dir,
      error::Error as StdError,
      fs,
      net::{IpAddr, Ipv4Addr, SocketAddr},
      path::PathBuf,
      process::id as proc_id,
      rc::Rc,
      time::{SystemTime, UNIX_EPOCH},
    };

    use anydb_obj_server::ObjPeerConn;
    use anydb_runtime_meta::ResolvedPeerMtlsCfg;
    use anydb_spi_type::{
      NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, PlaneMask as SpiPlaneMask,
    };
    use anydb_srv::{
      error::Error as SrvError,
      server::{
        node_obj::ObjPeerHotRefresher,
        peer_mtls::{
          DEFAULT_PEER_ALPN, PeerClientDialer, PeerClientEndpoint, PeerListenSplit,
          PeerTransportCfg,
        },
      },
    };
    use hio::{PlatDriver, Runtime, current_net_core, spawn_local};
    use hio_exec::timeout;
    use hio_quic::EndpointCfg;
    use hio_rpc::{
      CallCtx, MsgKind, NetClass as RpcNetClass, PathMeta, PeerRpcStream, PlaneMask, RpcFrame,
      RpcResult, ServerLimits, StreamRpcHandler, write_rpc_frame,
    };

    use super::{make_snap, v4_loopback};

    #[derive(Clone)]
    struct EchoPeerHandler;

    impl StreamRpcHandler<PeerRpcStream<PlatDriver>> for EchoPeerHandler {
      async fn handle(
        &self,
        _ctx: CallCtx,
        first: RpcFrame,
        mut stream: PeerRpcStream<PlatDriver>,
      ) -> RpcResult<()> {
        write_rpc_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::RespOk,
            first.service_id,
            first.method_id,
            first.payload,
          ),
          true,
        )
        .await
      }
    }

    struct TempDirGuard(PathBuf);

    impl Drop for TempDirGuard {
      fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
      }
    }

    fn temp_pem_creds() -> Result<(TempDirGuard, ResolvedPeerMtlsCfg), Box<dyn StdError>> {
      let nanos = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
      let dir = temp_dir().join(format!("gv2_43_mtls_{}_{}", proc_id(), nanos));
      fs::create_dir_all(&dir)?;
      let ca = dir.join("ca.pem");
      let cert = dir.join("cert.pem");
      let key = dir.join("key.pem");
      fs::write(&ca, hio_fixture::LOCALHOST_CERT_PEM)?;
      fs::write(&cert, hio_fixture::LOCALHOST_CERT_PEM)?;
      fs::write(&key, hio_fixture::KEY_PEM)?;
      Ok((
        TempDirGuard(dir),
        ResolvedPeerMtlsCfg {
          peer_ca_cert: ca,
          peer_cert: cert,
          peer_key: key,
        },
      ))
    }

    #[test]
    fn peer_refresher_switches_private_to_public_mtls_and_rejects_without_creds()
    -> Result<(), Box<dyn StdError>> {
      let (_guard, creds) = temp_pem_creds()?;
      let rt = Runtime::new()?;
      rt.block_on(Box::pin(async {
        let transport = PeerTransportCfg::from_resolved(0, Some(&creds), DEFAULT_PEER_ALPN)?
          .with_endpoint_cfg(EndpointCfg::default().with_drain_ms(50));

        let loopback = v4_loopback();
        let split = PeerListenSplit {
          plain_addrs: vec![loopback],
          mtls_addrs: vec![loopback],
        };
        let srv = Rc::new(transport.bind_peer_server(
          current_net_core(),
          &split,
          ServerLimits::default(),
        )?);
        let plain_srv_addr = srv.plain_addr_li()?[0];
        let mtls_srv_addr = srv.mtls_addr_li()?[0];
        let plain_base = SocketAddr::new(plain_srv_addr.ip(), plain_srv_addr.port() - 1);
        let public_base =
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), mtls_srv_addr.port() - 1);

        let srv_run = Rc::clone(&srv);
        let _srv_task = spawn_local(async move {
          let _ = srv_run.serve(EchoPeerHandler).await;
        });

        let client_ep = Rc::new(PeerClientEndpoint::new(current_net_core(), transport));
        let plain_conn = timeout(
          Duration::from_secs(3),
          client_ep.connect(plain_srv_addr, SpiNetClass::Private, "localhost", true),
        )
        .await
        .map_err(|_| Box::<dyn StdError>::from("connect timeout"))?
        .map_err(|_| Box::<dyn StdError>::from("connect plain"))?;
        assert!(plain_conn.is_plain());

        let dialer = Rc::new(PeerClientDialer::new(Rc::clone(&client_ep), true));
        let peer_conn = Rc::new(ObjPeerConn::with_dialer_bulk_conns(
          dialer,
          vec![(
            PathMeta::new(plain_srv_addr)
              .with_net_class(RpcNetClass::Private)
              .with_planes(PlaneMask::BULK)
              .with_weight(100),
            plain_conn,
          )],
        )?);

        // Missing peer_mtls credentials must reject transition to Public explicitly.
        let mut no_creds_refresher = ObjPeerHotRefresher::new_peer(
          0,
          None,
          None,
          vec![(vec![plain_srv_addr], Rc::clone(&peer_conn))],
        );
        let bind =
          no_creds_refresher.install_snapshot(&make_snap(1, plain_base, SpiNetClass::Private)?)?;
        assert_eq!(bind, 1);
        let reject_err = no_creds_refresher
          .install_snapshot(&make_snap(2, public_base, SpiNetClass::Public)?)
          .err()
          .ok_or_else(|| {
            Box::<dyn StdError>::from("missing peer_mtls must reject Public transition")
          })?;
        assert!(matches!(reject_err, SrvError::Invalid(_)));

        // Configured peer_mtls must switch Private -> Public onto the mTLS endpoint.
        let adv_ep = NodeEndpoint::new(
          public_base,
          SpiNetClass::Public,
          SpiPlaneMask::DATA | SpiPlaneMask::BULK,
          0,
          100,
        )?;
        let adv_set = NodeEndpointSet::single(adv_ep)?;
        let mut mtls_refresher = ObjPeerHotRefresher::new_peer(
          0,
          Some(creds),
          Some(adv_set),
          vec![(vec![plain_srv_addr], Rc::clone(&peer_conn))],
        );
        let bind =
          mtls_refresher.install_snapshot(&make_snap(1, plain_base, SpiNetClass::Private)?)?;
        assert_eq!(bind, 1);
        let updated =
          mtls_refresher.install_snapshot(&make_snap(2, public_base, SpiNetClass::Public)?)?;
        assert_eq!(updated, 1);
        assert_eq!(peer_conn.addr(), mtls_srv_addr);
        assert!(peer_conn.needs_reconnect());

        srv.shutdown().await;
        Ok::<(), Box<dyn StdError>>(())
      }))?;
      Ok(())
    }
  }
}
