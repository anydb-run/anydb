//! Non-PostgreSQL engine listener assembly across the enabled protocol modules.

#![cfg(all(
  not(feature = "pg"),
  any(feature = "mariadb", feature = "oracle", feature = "valkey")
))]

use std::{error, net::TcpStream, time::Duration};

use anydb::{module_addr, module_li};
use anydb_net::Shutdown;
use anydb_srv::{config, server};
use clap_args::clap::Command;
use hio::{Runtime, spawn_local, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn enabled_engine_li_listen_on_protocol_ports_and_stop() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
      "--worker-core-cnt",
      "2",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let base = cfg.plain_listen;
    let desc_li = module_li();
    assert!(
      !desc_li.is_empty(),
      "at least one engine feature must be enabled"
    );
    let addr_li: Vec<_> = desc_li
      .iter()
      .map(|desc| module_addr(base, *desc))
      .collect();
    let stop = Shutdown::new();
    let trigger = stop.clone();
    spawn_local(async move {
      for addr in addr_li {
        let mut ready = false;
        for _ in 0..80 {
          if TcpStream::connect_timeout(&addr, Duration::from_millis(50)).is_ok() {
            ready = true;
            break;
          }
          sleep(Duration::from_millis(10)).await;
        }
        assert!(ready, "{addr} did not accept a connection");
      }
      trigger.trigger();
    });
    server::serve(cfg, stop).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
