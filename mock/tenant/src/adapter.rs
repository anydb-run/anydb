//! Deterministic in-memory [`EngineAdapterSpi`] double for static `EngineHub` tests.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_tenant::{
  CredentialMode, CredentialPayload, EngineAdapterSpi, ProvisionReq, ProvisionRes, RetireReq,
  TenantErr, TenantResult,
};
use anydb_spi_type::{EngineId, ResourceId, TenantId};
use ihash::HashMap;

const MAX_RESOURCE_NAME_LEN: usize = 128;
const INVALID_CONFIG_TAG: u8 = 0xff;

#[derive(Default)]
struct AdapterState {
  resource_map: HashMap<(TenantId, ResourceId), u64>,
  retired_li: Vec<RetireReq>,
  fail_provision_cnt: u64,
  fail_retire_cnt: u64,
}

/// Configurable mock engine adapter parameterized by a compile-time engine ID.
///
/// Cloning shares the same per-core state handle so tests can inspect
/// provisioned and retired records after moving an adapter into `EngineHub`.
#[derive(Clone)]
pub struct MockEngineAdapter<const ID: u16> {
  state: Rc<RefCell<AdapterState>>,
}

impl<const ID: u16> Default for MockEngineAdapter<ID> {
  fn default() -> Self {
    Self::new()
  }
}

impl<const ID: u16> MockEngineAdapter<ID> {
  /// Creates an empty mock adapter for engine `ID`.
  pub fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(AdapterState::default())),
    }
  }

  /// Injects a single failure on the next `provision` call.
  pub fn fail_next_provision(&self) {
    let mut state = self.state.borrow_mut();
    state.fail_provision_cnt = state.fail_provision_cnt.saturating_add(1);
  }

  /// Injects a single failure on the next `retire` call.
  pub fn fail_next_retire(&self) {
    let mut state = self.state.borrow_mut();
    state.fail_retire_cnt = state.fail_retire_cnt.saturating_add(1);
  }

  /// Returns whether `(tenant_id, resource_id)` is currently provisioned.
  pub fn has_resource(&self, tenant_id: TenantId, resource_id: ResourceId) -> bool {
    self
      .state
      .borrow()
      .resource_map
      .contains_key(&(tenant_id, resource_id))
  }

  /// Returns the number of live provisioned resources.
  pub fn provisioned_cnt(&self) -> usize {
    self.state.borrow().resource_map.len()
  }

  /// Returns a snapshot of all completed retirement requests.
  pub fn retired_li(&self) -> Vec<RetireReq> {
    self.state.borrow().retired_li.clone()
  }
}

impl<const ID: u16> EngineAdapterSpi for MockEngineAdapter<ID> {
  const ENGINE_ID: EngineId = EngineId::new(ID);
  const ENGINE_NAME: &'static str = "mock_engine";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if name.is_empty() || name.len() > MAX_RESOURCE_NAME_LEN {
      return Err(TenantErr::InvalidResourceName(name.into()));
    }
    if name.trim() != name {
      return Err(TenantErr::InvalidResourceName(name.into()));
    }
    let valid = name
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'));
    if !valid {
      return Err(TenantErr::InvalidResourceName(name.into()));
    }
    Ok(())
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    if bytes.first() == Some(&INVALID_CONFIG_TAG) {
      return Err(TenantErr::InvalidConfig(
        "rejected mock config tag 0xff".into(),
      ));
    }
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    if bytes.is_empty() {
      return Err(TenantErr::InvalidCredential);
    }
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    {
      let mut state = self.state.borrow_mut();
      if state.fail_provision_cnt > 0 {
        state.fail_provision_cnt -= 1;
        return Err(TenantErr::Backend("injected provision failure".into()));
      }
    }
    Self::validate_resource_name(req.name)?;
    let _ = Self::parse_config(req.config)?;
    let key = (req.tenant_id, req.resource_id);
    let mut state = self.state.borrow_mut();
    if let Some(&existing) = state.resource_map.get(&key)
      && req.incarnation <= existing
    {
      return Err(TenantErr::Conflict);
    }
    state.resource_map.insert(key, req.incarnation);
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, req: &RetireReq) -> TenantResult<()> {
    let mut state = self.state.borrow_mut();
    if state.fail_retire_cnt > 0 {
      state.fail_retire_cnt -= 1;
      return Err(TenantErr::Backend("injected retire failure".into()));
    }
    let key = (req.tenant_id, req.resource_id);
    let Some(&existing) = state.resource_map.get(&key) else {
      return Err(TenantErr::NotFound);
    };
    if existing != req.incarnation && !req.force {
      return Err(TenantErr::Conflict);
    }
    state.resource_map.remove(&key);
    state.retired_li.push(*req);
    Ok(())
  }
}
