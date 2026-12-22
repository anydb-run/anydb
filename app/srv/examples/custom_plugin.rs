//! Example custom Rust `PgPlugin` wired in `main.rs` via `ServerApp` ("Rust-as-config").
//!
//! `ServerApp::new()` already composes every Cargo-feature-enabled built-in extension,
//! so the binary only adds its own plugins on top of the standard set.

use std::{cell::Cell, process::ExitCode, rc::Rc};

use anydb_base::{OwnedDatum, SqlType};
use anydb_engine_spi::{PluginFuncDef, PluginHost, PluginVolatility, Result as PluginResult};
use anydb_plugin_spi::{PgPlugin, PluginManifest, PluginSpec};
use anydb_srv::app::{PgServerModule, ServerApp};

/// Stateless extension preinstalled on every worker core.
#[derive(Clone, Default)]
struct HelloPlugin;

impl PgPlugin for HelloPlugin {
  fn spec(&self) -> PluginSpec {
    PluginSpec::new(PluginManifest::simple(
      "hello_ext",
      "1.0",
      "Custom Rust plugin example",
    ))
    .with_func_li(vec![PluginFuncDef::scalar_fn(
      "hello_ext",
      vec![SqlType::Text],
      SqlType::Text,
      greet,
    )])
  }
}

fn greet(arg_li: &[OwnedDatum], _ctx: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let who = match arg_li.first() {
    Some(OwnedDatum::Text(text)) => text.as_str(),
    _ => "world",
  };
  Ok(OwnedDatum::Text(format!("hello, {who}!").into()))
}

/// Per-core counter holding `Rc`/`Cell` state; the factory rebuilds it on every worker core.
struct TickPlugin {
  next: Rc<Cell<i64>>,
}

impl PgPlugin for TickPlugin {
  fn spec(&self) -> PluginSpec {
    let next = Rc::clone(&self.next);
    PluginSpec::new(PluginManifest::simple(
      "tick_ext",
      "1.0",
      "Custom per-core state plugin example",
    ))
    .with_func_li(vec![
      PluginFuncDef::scalar(
        "tick_ext",
        Vec::new(),
        SqlType::Int8,
        Rc::new(move |_args, _ctx| {
          let value = next.get() + 1;
          next.set(value);
          Ok(OwnedDatum::Int8(value))
        }),
      )
      .with_volatility(PluginVolatility::Volatile),
    ])
  }
}

fn main() -> ExitCode {
  ServerApp::new()
    .with_module(PgServerModule)
    .with_auto_plugin(HelloPlugin)
    .with_auto_plugin_factory(|| TickPlugin {
      next: Rc::new(Cell::new(0)),
    })
    .run_cli()
}
