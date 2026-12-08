//! Example custom Rust `PgPlugin` wired in `main.rs` via `ServerApp` ("Rust-as-config").
//!
//! `ServerApp::new()` already composes every Cargo-feature-enabled built-in extension,
//! so the binary only adds its own plugins on top of the standard set.

use std::{cell::Cell, process::ExitCode, rc::Rc};

use anydb_base::{OwnedDatum, SqlType};
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginHost, PluginManifest, PluginVolatility, Result as PluginResult,
};
use anydb_srv::app::ServerApp;

/// Stateless extension auto-installed on every worker core.
#[derive(Clone, Default)]
struct HelloPlugin;

impl PgPlugin for HelloPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest::simple("hello_ext", "1.0", "Custom Rust plugin example")
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    Box::leak(
      vec![PluginFuncDef::scalar_fn(
        "hello_ext",
        vec![SqlType::Text],
        SqlType::Text,
        greet,
      )]
      .into_boxed_slice(),
    )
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
  fn manifest(&self) -> PluginManifest {
    PluginManifest::simple("tick_ext", "1.0", "Custom per-core state plugin example")
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    let next = Rc::clone(&self.next);
    Box::leak(
      vec![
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
      ]
      .into_boxed_slice(),
    )
  }
}

fn main() -> ExitCode {
  ServerApp::new()
    .with_auto_plugin(HelloPlugin)
    .with_auto_plugin_factory(|| TickPlugin {
      next: Rc::new(Cell::new(0)),
    })
    .run_cli()
}
