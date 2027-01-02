//! Regression tests for `GV5_17`: statically typed `CancelFlag` on `ComputeHost`.

use core::cell::Cell;
use std::rc::Rc;

use anydb_spi_plugin::{CancelFlag, ComputeHost, NeverCancel, PluginHost, PluginScope};
use anydb_spi_type::{DatabaseId, TenantId};

struct CellCancelFlag(Rc<Cell<bool>>);

impl CancelFlag for CellCancelFlag {
  fn is_canceled(&self) -> bool {
    self.0.get()
  }
}

#[test]
fn gv5_17_compute_host_observes_static_cancel_flag_via_dyn_plugin_host() {
  let scope = PluginScope::new(TenantId::new(3).expect("tenant"), DatabaseId::new(9));
  let flag = Rc::new(Cell::new(false));
  let mut host = ComputeHost::new(
    scope,
    CellCancelFlag(Rc::clone(&flag)),
    vec![(Box::from("ext.mode"), Box::from("fast"))],
  );
  let dyn_host: &mut dyn PluginHost = &mut host;
  assert!(!dyn_host.is_aborted());
  assert_eq!(dyn_host.get_guc("ext.mode").as_deref(), Some("fast"));

  flag.set(true);
  assert!(dyn_host.is_aborted());

  let never = ComputeHost::new(scope, NeverCancel, Vec::new());
  assert!(!never.is_aborted());
}
