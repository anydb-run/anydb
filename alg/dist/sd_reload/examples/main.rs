use std::path::Path;

use sd_reload::{DrainGate, GracefulReload, Result, Signal, platform};

fn main() -> Result<()> {
  let reload = platform();
  reload.install_signals()?;
  let gate = DrainGate::new();
  let _ = reload.notify_ready()?;

  if let Some(guard) = gate.enter() {
    drop(guard);
  }

  if let Some(sig) = reload.take_signal() {
    match sig {
      Signal::Reload => {
        let _ = reload.reload_with_drain(&gate, Path::new("/opt/bin/app"), &[], || Ok(()));
      }
      Signal::Shutdown => {
        reload.shutdown_with_drain(&gate)?;
      }
    }
  }
  Ok(())
}
