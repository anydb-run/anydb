//! Seed helpers shared by mail control-plane integration tests.

use std::error;

use anydb_base::crypto::sha256;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};

use super::mail_schema::{TestForwardDestRow, TestForwardDestRowKey, TestForwardTokenIdxRow};
use crate::support::MockEngine;

pub(super) async fn seed_forward_token(
  engine: &MockEngine,
  tid: TenantId,
  dest_norm: &str,
  raw_token: &[u8],
  expires_ms: u64,
) -> Result<(), Box<dyn error::Error>> {
  let known_hash = sha256(raw_token).to_vec();
  let mut txn = engine
    .rel_catalog()
    .begin(
      tid,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestForwardDestRow::TABLE,
    )
    .await?;
  let mut row = TestForwardDestRow::get(
    &txn,
    &TestForwardDestRowKey {
      tenant_id: tid.get(),
      dest_norm: dest_norm.to_owned(),
    },
  )
  .await?
  .ok_or("missing forward dest")?;
  assert_eq!(row.verify_state, 0);
  row.verify_token_hash = known_hash.clone();
  TestForwardDestRow::put(&mut txn, &row).await?;
  TestForwardTokenIdxRow::put(
    &mut txn,
    &TestForwardTokenIdxRow {
      token_hash: known_hash,
      tenant_id: tid.get(),
      dest_norm: dest_norm.to_owned(),
      token_kind: 1,
      expires_ms,
      used_ms: 0,
    },
  )
  .await?;
  txn.commit().await?;
  Ok(())
}
