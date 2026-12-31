//! Loopback UDP/TCP runtime tests exercising truncation and TCP upgrade.

use core::time::Duration;
use std::{net::SocketAddr, rc::Rc};

use anydb_dns_core::{DnsPlane, RecordReq};
use anydb_dns_server::{AuthorityService, DnsServerConfig, NoDynamic, serve_tcp, serve_udp};
use anydb_mock_kv::MemKvStore;
use anydb_spi_type::TenantId;
use dns_wire::{QType, RData};
use hio_dns::{DnsClient, QueryMode};
use hio_exec::{Executor, spawn_local};
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_sync::AbortSource;
use hio_tcp::TcpListener;
use hio_trait::DriverCfg;
use hio_udp::UdpSock;

type MockExec = Executor<MockDriver, Rc<MockDriver>>;

fn txt_rdata(text: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  dns_wire::encode_txt(text, &mut out).expect("txt wire");
  out
}

#[test]
fn udp_answers_and_truncated_txt_upgrades_to_tcp() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec: MockExec = Executor::with_driver_clock(Rc::clone(&driver));
  let core = NetCore::new(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let store = MemKvStore::new();
    let setup = DnsPlane::new(store.clone()).expect("plane");
    let tenant_id = TenantId::new(2).expect("tenant");
    let zone = setup
      .create_zone(tenant_id, "runtime.example", false, 1)
      .await
      .expect("zone");
    setup
      .put_record(&RecordReq {
        tenant_id,
        zone_id: zone.zone_id,
        owner_name: "a.runtime.example",
        rtype: 1,
        ttl: 60,
        rdata_wire: &[198, 51, 100, 77],
        now_ms: 2,
      })
      .await
      .expect("A record");
    let mut chunk_li = Vec::new();
    for index in 0..12u8 {
      let body = format!("chunk-{index:02}-{}", "x".repeat(300));
      chunk_li.push(txt_rdata(body.as_bytes()));
    }
    for (index, chunk) in chunk_li.iter().enumerate() {
      setup
        .put_record(&RecordReq {
          tenant_id,
          zone_id: zone.zone_id,
          owner_name: "big.runtime.example",
          rtype: 16,
          ttl: 60,
          rdata_wire: chunk,
          now_ms: 10 + index as u64,
        })
        .await
        .expect("TXT record");
    }

    let cfg = DnsServerConfig::default();
    let addr = SocketAddr::from(([127, 0, 0, 1], 53053));
    let udp_sock = UdpSock::bind(core.clone(), addr).expect("bind udp");
    let tcp_listener = TcpListener::bind(core.clone(), addr).expect("bind tcp");
    let udp_service = AuthorityService::new(
      DnsPlane::new(store.clone()).expect("udp plane"),
      NoDynamic,
      cfg.clone(),
    );
    let tcp_service = AuthorityService::new(
      DnsPlane::new(store.clone()).expect("tcp plane"),
      NoDynamic,
      cfg.clone(),
    );
    let abort = AbortSource::new();
    let udp_token = abort.token();
    let tcp_token = abort.token();
    let udp_cfg = cfg.clone();
    let _udp_task = spawn_local(async move {
      let _ = serve_udp(udp_sock, &udp_service, &udp_cfg, &udp_token).await;
    });
    let tcp_cfg = cfg.clone();
    let _tcp_task = spawn_local(async move {
      let _ = serve_tcp(tcp_listener, &tcp_service, &tcp_cfg, &tcp_token).await;
    });

    let client = DnsClient::new(core.clone(), Duration::from_secs(1));
    let a = client
      .query_at(
        addr,
        "a.runtime.example",
        QType::A,
        QueryMode::DirectNoCache,
      )
      .await
      .expect("udp A");
    assert_eq!(a.answer_li[0].rdata, RData::A([198, 51, 100, 77]));

    let big = client
      .query_at(
        addr,
        "big.runtime.example",
        QType::Txt,
        QueryMode::DirectNoCache,
      )
      .await
      .expect("tcp upgrade");
    assert!(!big.header.is_tc());
    assert_eq!(big.answer_li.len(), 12);
  }));
}
