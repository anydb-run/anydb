use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_rel::MemRelEngine;
use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, WORKER_SECRET_COL_CIPHERTEXT, WORKER_SECRET_SCHEMA, WorkerSecretRow,
  WorkerSecretRowKey, control_plane_schema, validate_worker_secret_row,
};
use anydb_spi_rel::{
  CdcMode, RelErr, RelKey, RelResult, RelRow, RelStaticTable, RelTxn, ShardKey, WritePolicy,
};
use anydb_spi_type::{ColId, DatabaseId, SchemaId, TableId, TenantId};

fn block_on<T, F: Future<Output = RelResult<T>>>(fut: F) -> RelResult<T> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => Err(RelErr::Internal(Box::from("unexpected Pending"))),
  }
}

fn sample_secret() -> WorkerSecretRow {
  WorkerSecretRow {
    tenant_id: 7,
    worker_name: String::from("ops"),
    secret_key: String::from("CF_TOKEN"),
    ciphertext: vec![9, 8, 7, 6],
    key_ver: 1,
    updated_ms: 1_750_000_000_000,
  }
}

#[test]
fn worker_secret_schema_and_validation() {
  assert_eq!(WORKER_SECRET_SCHEMA.table_id, TableId::new(60));
  assert_eq!(WORKER_SECRET_SCHEMA.cdc_mode, CdcMode::Row);
  assert_eq!(
    WORKER_SECRET_SCHEMA.write_policy,
    WritePolicy::ControlPlaneOnly
  );
  assert!(WORKER_SECRET_SCHEMA.is_hidden(WORKER_SECRET_COL_CIPHERTEXT));
  assert!(!WORKER_SECRET_SCHEMA.is_hidden(ColId::new(1)));
  assert_eq!(
    control_plane_schema(TableId::new(60)),
    Some(&WORKER_SECRET_SCHEMA)
  );

  let ok = sample_secret();
  assert!(validate_worker_secret_row(&ok).is_ok());
  assert!(
    validate_worker_secret_row(&WorkerSecretRow {
      worker_name: String::from("team/edge-worker"),
      secret_key: String::from("_API_KEY_2"),
      ..ok.clone()
    })
    .is_ok()
  );

  assert!(
    validate_worker_secret_row(&WorkerSecretRow {
      tenant_id: 0,
      ..ok.clone()
    })
    .is_err()
  );

  for bad_name in [
    "",
    " ",
    " ops",
    "ops ",
    "/ops",
    "ops/",
    "ops//v1",
    ".",
    "..",
    "../evil",
    "ops\\evil",
    "ops\n",
    "ops worker",
  ] {
    assert!(
      validate_worker_secret_row(&WorkerSecretRow {
        worker_name: String::from(bad_name),
        ..ok.clone()
      })
      .is_err(),
      "worker_name `{bad_name}` must be rejected"
    );
  }
  assert!(
    validate_worker_secret_row(&WorkerSecretRow {
      worker_name: "a".repeat(256),
      ..ok.clone()
    })
    .is_err()
  );

  for bad_key in [
    "",
    " ",
    " CF_TOKEN",
    "CF_TOKEN ",
    "1TOKEN",
    "CF-TOKEN",
    "CF.TOKEN",
    "CF/TOKEN",
  ] {
    assert!(
      validate_worker_secret_row(&WorkerSecretRow {
        secret_key: String::from(bad_key),
        ..ok.clone()
      })
      .is_err(),
      "secret_key `{bad_key}` must be rejected"
    );
  }
  assert!(
    validate_worker_secret_row(&WorkerSecretRow {
      secret_key: "K".repeat(129),
      ..ok.clone()
    })
    .is_err()
  );

  assert!(
    validate_worker_secret_row(&WorkerSecretRow {
      key_ver: 0,
      ..ok.clone()
    })
    .is_err()
  );
  assert!(
    validate_worker_secret_row(&WorkerSecretRow {
      ciphertext: Vec::new(),
      ..ok
    })
    .is_err()
  );
}

#[test]
fn worker_secret_crud_and_shard_isolation_over_mem_rel_engine() -> RelResult<()> {
  let engine = MemRelEngine::new();
  for schema in CONTROL_PLANE_SCHEMA_LI {
    engine.register_static_table(schema);
    engine.register_table(schema.to_table_meta());
  }

  block_on(Box::pin(async {
    let mut txn = engine
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        WorkerSecretRow::TABLE,
      )
      .await?;

    let row_a = sample_secret();
    let row_b = WorkerSecretRow {
      tenant_id: 8,
      ciphertext: vec![4, 5, 6],
      ..row_a.clone()
    };
    WorkerSecretRow::put(&mut txn, &row_a).await?;
    WorkerSecretRow::put(&mut txn, &row_b).await?;

    let mut row_a_rot = row_a.clone();
    row_a_rot.ciphertext = vec![10, 11, 12];
    row_a_rot.key_ver = 2;
    WorkerSecretRow::put(&mut txn, &row_a_rot).await?;

    assert_eq!(
      WorkerSecretRow::get(&txn, &row_a.key()).await?,
      Some(row_a_rot)
    );
    assert_eq!(WorkerSecretRow::get(&txn, &row_b.key()).await?, Some(row_b));
    assert_eq!(
      WorkerSecretRow::get(
        &txn,
        &WorkerSecretRowKey {
          tenant_id: 9,
          worker_name: String::from("ops"),
          secret_key: String::from("CF_TOKEN"),
        }
      )
      .await?,
      None
    );

    assert_eq!(row_a.key().shard_key(), ShardKey::from_u64(7));
    WorkerSecretRow::remove(&mut txn, &row_a.key()).await?;
    assert_eq!(WorkerSecretRow::get(&txn, &row_a.key()).await?, None);
    let _ = txn.commit().await?;
    Ok(())
  }))
}
