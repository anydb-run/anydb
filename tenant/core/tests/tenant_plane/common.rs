//! Shared harness for `tenant_plane` integration tests.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{OutboxEntry, OutboxEnvelope, TriggerErrorRecord};
use anydb_spi_kv::{CdcCursor, CdcSource};
use anydb_spi_proto::{EventTxnSink, ProtoResult};
use anydb_spi_rel::{RelRow, SpiRowCodec};
use anydb_spi_tenant::{
  AuthSession, CapMask, CredentialMode, CredentialPayload, EngineAdapterSpi, EngineEnd, EngineHub,
  EngineLink, ProvisionReq, ProvisionRes, RetireReq, TenantErr, TenantResult, TriggerCtx,
  sys_table_id,
};
use anydb_spi_type::{EngineId, PrincipalId, RowCodec, RowScratch, TenantId};

pub(crate) fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct PgAdapter;

impl EngineAdapterSpi for PgAdapter {
  const ENGINE_ID: EngineId = EngineId::PG;
  const ENGINE_NAME: &'static str = "pg";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Required
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if !name.is_empty()
      && name
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
      Ok(())
    } else {
      Err(TenantErr::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    if bytes.is_empty() {
      return Err(TenantErr::InvalidConfig("empty pg config".into()));
    }
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    Ok(CredentialPayload::new(kind, bytes.to_vec()))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct S3Adapter;

impl EngineAdapterSpi for S3Adapter {
  const ENGINE_ID: EngineId = EngineId::S3;
  const ENGINE_NAME: &'static str = "s3";

  fn credential_mode() -> CredentialMode {
    CredentialMode::Optional
  }

  fn validate_resource_name(name: &str) -> TenantResult<()> {
    if !name.is_empty()
      && name
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    {
      Ok(())
    } else {
      Err(TenantErr::InvalidResourceName(name.into()))
    }
  }

  fn parse_config(bytes: &[u8]) -> TenantResult<Vec<u8>> {
    if bytes.is_empty() {
      return Err(TenantErr::InvalidConfig("empty s3 config".into()));
    }
    Ok(bytes.to_vec())
  }

  fn encode_credential(kind: u8, bytes: &[u8]) -> TenantResult<CredentialPayload> {
    let mut out = b"s3:".to_vec();
    out.extend_from_slice(bytes);
    Ok(CredentialPayload::new(kind, out))
  }

  async fn provision(&self, req: &ProvisionReq<'_>) -> TenantResult<ProvisionRes> {
    Ok(ProvisionRes {
      resource_id: req.resource_id,
      incarnation: req.incarnation,
    })
  }

  async fn retire(&self, _req: &RetireReq) -> TenantResult<()> {
    Ok(())
  }
}

pub(crate) type TestChain = EngineLink<S3Adapter, EngineLink<PgAdapter, EngineEnd>>;

pub(crate) fn hub() -> EngineHub<TestChain> {
  EngineHub::new(PgAdapter).with(S3Adapter)
}

pub(crate) fn session(
  tenant_id: TenantId,
  principal_id: u64,
  engine_id: EngineId,
  cap_mask: CapMask,
) -> AuthSession {
  AuthSession {
    tenant_id,
    principal_id: PrincipalId::new(principal_id).expect("non-zero principal"),
    engine_id,
    cap_mask,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  }
}

type PutPair = (Vec<u8>, Vec<u8>);

#[derive(Default)]
pub(crate) struct TestSink {
  pub(crate) puts: Vec<PutPair>,
  deletes: Vec<Vec<u8>>,
}

impl EventTxnSink for TestSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.puts.push((key, value));
    Ok(())
  }

  fn delete(&mut self, key: Vec<u8>) -> ProtoResult<()> {
    self.deletes.push(key);
    Ok(())
  }
}

pub(crate) fn key_table(key: &[u8]) -> Option<u64> {
  if key.len() < 19 || key[0] != b's' || key[1] != 8 {
    return None;
  }
  let bytes: [u8; 8] = key.get(10..18)?.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

pub(crate) fn is_r03_outbox_key(key: &[u8]) -> bool {
  key.len() == 35
    && key[0] == b's'
    && key[1] == 8
    && key[18] == b'r'
    && key_table(key) == Some(sys_table_id::OUTBOX.get())
}

pub(crate) fn decode_rel_row<R: RelRow>(raw: &[u8]) -> Option<R> {
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec.decode_row(&[], raw, &[], &mut scratch).ok()?;
  R::decode(&decoded).ok()
}

type OutboxProbe = (Vec<u8>, OutboxEntry, OutboxEnvelope);

pub(crate) fn outbox_entries(sink: &TestSink) -> Vec<OutboxProbe> {
  sink
    .puts
    .iter()
    .filter_map(|(key, value)| {
      if !is_r03_outbox_key(key) {
        return None;
      }
      let entry: OutboxEntry = decode_rel_row(value)?;
      let env = entry.decode_envelope().ok()?;
      Some((key.clone(), entry, env))
    })
    .collect()
}

pub(crate) fn trigger_errors(sink: &TestSink) -> Vec<TriggerErrorRecord> {
  sink
    .puts
    .iter()
    .filter_map(|(key, value)| {
      if key_table(key) != Some(sys_table_id::TRIGGER_ERROR.get()) {
        return None;
      }
      decode_rel_row::<TriggerErrorRecord>(value)
    })
    .collect()
}

pub(crate) async fn drain_cdc(store: &MemKvStore) -> CdcCursor {
  let page = store
    .poll_cdc(CdcCursor::ZERO, 1_000_000, None)
    .await
    .expect("poll cdc");
  page.next_cursor
}
